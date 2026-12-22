package com.vorix.contextservice.integration;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.vorix.contextservice.config.ContextSecurityProperties;
import com.vorix.contextservice.exception.VorixProblemException;
import com.vorix.contextservice.security.SecurityTestKeys;
import com.vorix.contextservice.security.jwt.JwksJwtVerifier;
import com.vorix.contextservice.security.jwt.RevocationBootstrapService;
import com.vorix.contextservice.security.jwt.RevocationBroadcastConsumer;
import com.vorix.contextservice.security.jwt.RevocationStateService;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.apache.kafka.common.serialization.StringSerializer;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.web.server.LocalServerPort;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.kafka.test.context.EmbeddedKafka;
import org.springframework.test.annotation.DirtiesContext;
import org.springframework.test.context.ActiveProfiles;
import org.springframework.test.context.TestPropertySource;

import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.security.KeyPair;
import java.security.interfaces.RSAPublicKey;
import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Section 14F: End-to-end PostgreSQL Testcontainers + EmbeddedKafka integration test verifying:
 * 1. Readiness remains DOWN while liveness is UP when requireBootstrap=true and unbootstrapped.
 * 2. Forged Kafka revocation broadcasts are cryptographically rejected.
 * 3. Root-signed Kafka revocation broadcasts flip readiness UP, persist monotonically in PostgreSQL
 *    jwt_revocation_state, and immediately reject revoked kids during JWT verification.
 * 4. Independent per-replica consumer groups (including late-joining replica with earliest reset)
 *    receive and enforce broadcast revocations independently.
 * 5. Restarted instance restores previously revoked keys from PostgreSQL without Kafka.
 */
@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT)
@ActiveProfiles("test")
@EmbeddedKafka(partitions = 1, topics = {"vorix.security.key-revocations"})
@TestPropertySource(properties = {
        "spring.kafka.bootstrap-servers=${spring.embedded.kafka.brokers}",
        "vorix.security.revocation.kafka-enabled=true",
        "vorix.security.revocation.require-bootstrap=true",
        "vorix.instance.id=replica-primary"
})
@DirtiesContext(classMode = DirtiesContext.ClassMode.AFTER_CLASS)
class RevocationPostgresAndKafkaBroadcastIntegrationTest extends PostgresTestSupport {

    private static final String TOPIC = "vorix.security.key-revocations";

    @LocalServerPort
    private int port;

    @Value("${spring.embedded.kafka.brokers}")
    private String embeddedBrokers;

    @Autowired
    private RevocationStateService revocationStateService;

    @Autowired
    private RevocationBroadcastConsumer broadcastConsumer;

    @Autowired
    private JwksJwtVerifier jwtVerifier;

    @Autowired
    private JdbcClient jdbcClient;

    @Autowired
    private ObjectMapper objectMapper;

    @AfterEach
    void resetRevocationTable() {
        jdbcClient.sql("""
                UPDATE jwt_revocation_state
                SET highest_revocation_seq = 0,
                    revoked_kids = '',
                    last_manifest_id = NULL,
                    last_signed_manifest = NULL,
                    updated_at = NOW()
                WHERE id = 1
                """).update();
    }

    @Test
    void shouldEnforceReadinessGateVerifyKafkaBroadcastPersistToPostgresAndReplicateAcrossIndependentGroups() throws Exception {
        HttpClient http = HttpClient.newHttpClient();

        // 1. Liveness UP while readiness DOWN prior to revocation bootstrap
        HttpResponse<String> liveness = http.send(
                HttpRequest.newBuilder(URI.create("http://localhost:" + port + "/actuator/health/liveness")).GET().build(),
                HttpResponse.BodyHandlers.ofString()
        );
        assertThat(liveness.statusCode()).isEqualTo(200);
        assertThat(liveness.body()).contains("\"status\":\"UP\"");

        HttpResponse<String> readinessBefore = http.send(
                HttpRequest.newBuilder(URI.create("http://localhost:" + port + "/actuator/health/readiness")).GET().build(),
                HttpResponse.BodyHandlers.ofString()
        );
        assertThat(readinessBefore.statusCode()).isEqualTo(503);
        assertThat(readinessBefore.body()).contains("\"status\":\"DOWN\"");

        // Configure test root public key and JWT signing keys
        KeyPair rootKeyPair = SecurityTestKeys.generateRsa2048();
        KeyPair attackerKeyPair = SecurityTestKeys.generateRsa2048();
        KeyPair compromisedJwtKeyPair = SecurityTestKeys.generateRsa2048();
        KeyPair activeJwtKeyPair = SecurityTestKeys.generateRsa2048();

        revocationStateService.registerRootPublicKeyForTest("root-k1", (RSAPublicKey) rootKeyPair.getPublic());
        jwtVerifier.registerVerificationKeyForTest("compromised-k1", (RSAPublicKey) compromisedJwtKeyPair.getPublic());
        jwtVerifier.registerVerificationKeyForTest("active-k2", (RSAPublicKey) activeJwtKeyPair.getPublic());

        String activeToken = SecurityTestKeys.mintAccessJwt(activeJwtKeyPair, "active-k2", UUID.randomUUID(), Instant.now());
        String compromisedToken = SecurityTestKeys.mintAccessJwt(compromisedJwtKeyPair, "compromised-k1", UUID.randomUUID(), Instant.now());

        // Fail closed while unbootstrapped
        assertThatThrownBy(() -> jwtVerifier.verify(activeToken))
                .isInstanceOf(VorixProblemException.class)
                .satisfies(ex -> assertThat(((VorixProblemException) ex).getErrorCode())
                        .isEqualTo("REVOCATION_BOOTSTRAP_UNAVAILABLE"));

        // 2. Publish forged revocation event -> must be rejected; readiness remains DOWN
        String forgedJws = SecurityTestKeys.signRevocationManifest(
                attackerKeyPair, "root-k1", 1L, List.of("active-k2"), "forged-1"
        );
        publishToKafka("forged", forgedJws);
        awaitCondition(() -> broadcastConsumer.getRejectedEvents() >= 1L, Duration.ofSeconds(10));

        assertThat(revocationStateService.isBootstrapped()).isFalse();
        assertThat(revocationStateService.isRevoked("active-k2")).isFalse();

        // 3. Publish valid root-signed seq=1 revoking compromised-k1
        String seq1Jws = SecurityTestKeys.signRevocationManifest(
                rootKeyPair, "root-k1", 1L, List.of("compromised-k1"), "manifest-seq-1"
        );
        publishToKafka("seq-1", seq1Jws);
        awaitCondition(() -> revocationStateService.getHighestAcceptedSeq() == 1L, Duration.ofSeconds(10));

        assertThat(revocationStateService.isBootstrapped()).isTrue();
        assertThat(revocationStateService.isRevoked("compromised-k1")).isTrue();

        // Readiness flips UP
        HttpResponse<String> readinessAfter = http.send(
                HttpRequest.newBuilder(URI.create("http://localhost:" + port + "/actuator/health/readiness")).GET().build(),
                HttpResponse.BodyHandlers.ofString()
        );
        assertThat(readinessAfter.statusCode()).isEqualTo(200);
        assertThat(readinessAfter.body()).contains("\"status\":\"UP\"");

        // Verify PostgreSQL jwt_revocation_state persistence
        Map<String, Object> dbRow = jdbcClient.sql(
                        "SELECT highest_revocation_seq, revoked_kids, last_manifest_id FROM jwt_revocation_state WHERE id = 1")
                .query()
                .singleRow();
        assertThat(((Number) dbRow.get("highest_revocation_seq")).longValue()).isEqualTo(1L);
        assertThat((String) dbRow.get("revoked_kids")).contains("compromised-k1");
        assertThat((String) dbRow.get("last_manifest_id")).isEqualTo("manifest-seq-1");

        // Compromised kid rejected; active kid accepted
        assertThatThrownBy(() -> jwtVerifier.verify(compromisedToken))
                .isInstanceOf(VorixProblemException.class)
                .satisfies(ex -> assertThat(((VorixProblemException) ex).getErrorCode()).isEqualTo("SIGNING_KEY_REVOKED"));
        assertThat(jwtVerifier.verify(activeToken).kid()).isEqualTo("active-k2");

        // 4. Multi-replica independent consumer groups (replica-b + late-joining replica-c)
        String seq2Jws = SecurityTestKeys.signRevocationManifest(
                rootKeyPair, "root-k1", 2L, List.of("compromised-k1", "compromised-k2"), "manifest-seq-2"
        );
        publishToKafka("seq-2", seq2Jws);
        awaitCondition(() -> revocationStateService.getHighestAcceptedSeq() == 2L, Duration.ofSeconds(10));

        RevocationStateService replicaB = consumeWithIndependentGroup("context-service-revocation-replica-b", rootKeyPair);
        RevocationStateService replicaC = consumeWithIndependentGroup("context-service-revocation-replica-c", rootKeyPair);

        assertThat(replicaB.getHighestAcceptedSeq()).isEqualTo(2L);
        assertThat(replicaB.isRevoked("compromised-k1")).isTrue();
        assertThat(replicaB.isRevoked("compromised-k2")).isTrue();

        assertThat(replicaC.getHighestAcceptedSeq()).isEqualTo(2L);
        assertThat(replicaC.isRevoked("compromised-k1")).isTrue();
        assertThat(replicaC.isRevoked("compromised-k2")).isTrue();

        // 5. AUDIT-04: Simulated restart with Kafka disabled and NO authoritative Channel 2 manifest:
        //    previously revoked keys stay enforced immediately in memory, AND readiness remains DOWN
        //    until an authoritative manifest (seq >= persistedSeq) confirms current freshness.
        ContextSecurityProperties restartProps = new ContextSecurityProperties();
        restartProps.getRevocation().setRequireBootstrap(true);
        restartProps.getRevocation().setKafkaEnabled(false);
        restartProps.getRevocation().setRootPublicKeysJson(
                objectMapper.writeValueAsString(Map.of("root-k1", SecurityTestKeys.toPublicPem((RSAPublicKey) rootKeyPair.getPublic())))
        );
        RevocationStateService restartedState = new RevocationStateService(
                restartProps, jdbcClient, objectMapper, new SimpleMeterRegistry()
        );
        RevocationBootstrapService restartedBootstrap = new RevocationBootstrapService(restartProps, restartedState);
        assertThat(restartedBootstrap.rebootstrap()).isFalse();
        assertThat(restartedState.getHighestAcceptedSeq()).isEqualTo(2L);
        assertThat(restartedState.isRevoked("compromised-k1")).isTrue();
        assertThat(restartedState.isRevoked("compromised-k2")).isTrue();

        // Once authoritative manifest (>= persistedSeq) is supplied, restart becomes ready UP
        restartProps.getRevocation().setSignedManifestJws(seq2Jws);
        assertThat(restartedBootstrap.rebootstrap()).isTrue();
        assertThat(restartedState.isBootstrapped()).isTrue();

        // 6. AUDIT-01: Restarting replica-b with the same stable consumer group ID resumes cleanly for seq=3
        String seq3Jws = SecurityTestKeys.signRevocationManifest(
                rootKeyPair, "root-k1", 3L, List.of("compromised-k1", "compromised-k2", "compromised-k3"), "manifest-seq-3"
        );
        publishToKafka("seq-3", seq3Jws);
        awaitCondition(() -> revocationStateService.getHighestAcceptedSeq() == 3L, Duration.ofSeconds(10));

        RevocationStateService replicaBRestarted = consumeWithIndependentGroup("context-service-revocation-replica-b", rootKeyPair, 3L);
        assertThat(replicaBRestarted.getHighestAcceptedSeq()).isEqualTo(3L);
        assertThat(replicaBRestarted.isRevoked("compromised-k3")).isTrue();
    }

    private RevocationStateService consumeWithIndependentGroup(String groupId, KeyPair rootKeyPair) {
        return consumeWithIndependentGroup(groupId, rootKeyPair, 2L);
    }

    private RevocationStateService consumeWithIndependentGroup(String groupId, KeyPair rootKeyPair, long targetSeq) {
        ContextSecurityProperties props = new ContextSecurityProperties();
        props.getRevocation().setRequireBootstrap(true);
        RevocationStateService replicaState = new RevocationStateService(
                props, jdbcClient, objectMapper, new SimpleMeterRegistry()
        );
        replicaState.registerRootPublicKeyForTest("root-k1", (RSAPublicKey) rootKeyPair.getPublic());

        Properties consumerProps = new Properties();
        consumerProps.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, embeddedBrokers);
        consumerProps.put(ConsumerConfig.GROUP_ID_CONFIG, groupId);
        consumerProps.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");
        consumerProps.put(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, "false");
        consumerProps.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());
        consumerProps.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());

        try (KafkaConsumer<String, String> consumer = new KafkaConsumer<>(consumerProps)) {
            consumer.subscribe(List.of(TOPIC));
            long deadline = System.currentTimeMillis() + 10_000L;
            while (System.currentTimeMillis() < deadline && replicaState.getHighestAcceptedSeq() < targetSeq) {
                ConsumerRecords<String, String> records = consumer.poll(Duration.ofMillis(250));
                for (ConsumerRecord<String, String> rec : records) {
                    replicaState.applySignedRevocationJws(rec.value(), "kafka-" + groupId);
                }
            }
        }
        return replicaState;
    }

    private void publishToKafka(String key, String value) throws Exception {
        Properties producerProps = new Properties();
        producerProps.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, embeddedBrokers);
        producerProps.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());
        producerProps.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());
        try (KafkaProducer<String, String> producer = new KafkaProducer<>(producerProps)) {
            producer.send(new ProducerRecord<>(TOPIC, key, value)).get();
        }
    }

    private static void awaitCondition(java.util.function.BooleanSupplier condition, Duration timeout) throws InterruptedException {
        long deadline = System.currentTimeMillis() + timeout.toMillis();
        while (System.currentTimeMillis() < deadline) {
            if (condition.getAsBoolean()) {
                return;
            }
            Thread.sleep(100);
        }
        assertThat(condition.getAsBoolean()).as("Condition was not met within " + timeout).isTrue();
    }
}
