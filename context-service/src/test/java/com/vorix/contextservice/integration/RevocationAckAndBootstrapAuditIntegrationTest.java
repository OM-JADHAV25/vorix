package com.vorix.contextservice.integration;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.vorix.contextservice.config.ContextInstanceIdentity;
import com.vorix.contextservice.config.ContextSecurityProperties;
import com.vorix.contextservice.security.SecurityTestKeys;
import com.vorix.contextservice.security.jwt.RevocationBootstrapService;
import com.vorix.contextservice.security.jwt.RevocationBroadcastConsumer;
import com.vorix.contextservice.security.jwt.RevocationStateService;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import org.apache.kafka.clients.admin.AdminClient;
import org.apache.kafka.clients.admin.AdminClientConfig;
import org.apache.kafka.clients.consumer.Consumer;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.consumer.OffsetAndMetadata;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.clients.producer.RecordMetadata;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.apache.kafka.common.serialization.StringSerializer;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.web.server.LocalServerPort;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.kafka.config.KafkaListenerEndpointRegistry;
import org.springframework.kafka.core.DefaultKafkaConsumerFactory;
import org.springframework.kafka.listener.AcknowledgingMessageListener;
import org.springframework.kafka.listener.ConsumerAwareRebalanceListener;
import org.springframework.kafka.listener.ContainerProperties;
import org.springframework.kafka.listener.KafkaMessageListenerContainer;
import org.springframework.kafka.listener.MessageListenerContainer;
import org.springframework.kafka.test.context.EmbeddedKafka;
import org.springframework.test.annotation.DirtiesContext;
import org.springframework.test.context.ActiveProfiles;
import org.springframework.test.context.TestPropertySource;
import org.springframework.transaction.PlatformTransactionManager;

import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.security.KeyPair;
import java.security.interfaces.RSAPublicKey;
import java.time.Clock;
import java.time.Duration;
import java.util.Collection;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Properties;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * AUDIT-02 & AUDIT-04 Real PostgreSQL Testcontainers + EmbeddedKafka Integration Tests:
 * - Proves failed PostgreSQL persistence NEVER silently acknowledges/commits the Kafka offset
 *   even after bounded retries are exhausted.
 * - Proves readiness immediately reports 503 DOWN on persistence failure/retry exhaustion.
 * - Proves automatic recovery once PostgreSQL returns redelivers, commits DB & Kafka offset,
 *   and restores readiness to 200 UP.
 * - Proves a process restart during failed persistence does not lose the uncommitted event.
 * - Proves invalid/poison events are rejected and acknowledged without blocking valid revocations.
 * - Proves a restarting replica with stale DB state (seq=1) stays NOT READY until Kafka HWM
 *   replay consumes and persists a newer offline revocation (seq=2).
 */
@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT)
@ActiveProfiles("test")
@EmbeddedKafka(partitions = 1, topics = {"vorix.security.key-revocations"})
@TestPropertySource(properties = {
        "spring.kafka.bootstrap-servers=${spring.embedded.kafka.brokers}",
        "vorix.security.revocation.kafka-enabled=true",
        "vorix.security.revocation.require-bootstrap=true",
        "vorix.security.revocation.persistence-retry-backoff=100ms",
        "vorix.security.revocation.persistence-max-retries=2",
        "vorix.security.revocation.recovery-probe-interval=250ms",
        "vorix.instance.id=audit02-replica-1"
})
@DirtiesContext(classMode = DirtiesContext.ClassMode.AFTER_CLASS)
class RevocationAckAndBootstrapAuditIntegrationTest extends PostgresTestSupport {

    private static final String TOPIC = "vorix.security.key-revocations";

    @LocalServerPort
    private int port;

    @Value("${spring.embedded.kafka.brokers}")
    private String embeddedBrokers;

    @Autowired
    private ContextInstanceIdentity instanceIdentity;

    @Autowired
    private RevocationStateService revocationStateService;

    @Autowired
    private RevocationBroadcastConsumer broadcastConsumer;

    @Autowired
    private KafkaListenerEndpointRegistry kafkaRegistry;

    @Autowired
    private JdbcClient jdbcClient;

    @Autowired
    private PlatformTransactionManager transactionManager;

    @Autowired
    private ObjectMapper objectMapper;

    @AfterEach
    void restoreTableAndResetState() {
        jdbcClient.sql("ALTER TABLE IF EXISTS jwt_revocation_state_offline RENAME TO jwt_revocation_state").update();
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
    void audit02_failedPersistenceDoesNotAckOffsetDegradesReadinessAndRecoversWithoutLoss() throws Exception {
        HttpClient http = HttpClient.newHttpClient();
        KeyPair rootKey = SecurityTestKeys.generateRsa2048();
        KeyPair rogueKey = SecurityTestKeys.generateRsa2048();
        revocationStateService.registerRootPublicKeyForTest("root-k1", (RSAPublicKey) rootKey.getPublic());

        // 1. Successful persistence of seq=1 commits PostgreSQL and acknowledges Kafka offset -> readiness UP
        String seq1Jws = SecurityTestKeys.signRevocationManifest(rootKey, "root-k1", 1L, List.of("revoked-k1"), "audit-m1");
        RecordMetadata seq1Meta = publishToKafka("seq-1", seq1Jws);
        awaitCondition(() -> revocationStateService.getHighestAcceptedSeq() == 1L, Duration.ofSeconds(10));
        awaitCondition(() -> committedOffsetForGroup(instanceIdentity.revocationConsumerGroupId()) >= seq1Meta.offset() + 1L, Duration.ofSeconds(10));

        HttpResponse<String> readyAfterSeq1 = http.send(
                HttpRequest.newBuilder(URI.create("http://localhost:" + port + "/actuator/health/readiness")).GET().build(),
                HttpResponse.BodyHandlers.ofString()
        );
        assertThat(readyAfterSeq1.statusCode()).isEqualTo(200);
        assertThat(readyAfterSeq1.body()).contains("\"status\":\"UP\"");

        // 2. Poison/forged JWS is rejected & acknowledged without wedging or pausing the consumer
        String forgedJws = SecurityTestKeys.signRevocationManifest(rogueKey, "root-k1", 2L, List.of("should-not-revoke"), "forged");
        RecordMetadata forgedMeta = publishToKafka("forged", forgedJws);
        awaitCondition(() -> broadcastConsumer.getRejectedEvents() >= 1L, Duration.ofSeconds(10));
        awaitCondition(() -> committedOffsetForGroup(instanceIdentity.revocationConsumerGroupId()) >= forgedMeta.offset() + 1L, Duration.ofSeconds(10));
        assertThat(broadcastConsumer.isPausedForPersistenceRecovery()).isFalse();

        // 3. Simulate total PostgreSQL revocation-table outage (both SELECT and UPDATE fail cleanly!)
        jdbcClient.sql("ALTER TABLE jwt_revocation_state RENAME TO jwt_revocation_state_offline").update();

        String seq2Jws = SecurityTestKeys.signRevocationManifest(
                rootKey, "root-k1", 2L, List.of("revoked-k1", "revoked-k2"), "audit-m2"
        );
        RecordMetadata seq2Meta = publishToKafka("seq-2", seq2Jws);

        // Wait until bounded retries (1 initial + 2 retries) exhaust and container pauses deterministically
        awaitCondition(() -> broadcastConsumer.getPersistenceRetryExhaustions() >= 1L, Duration.ofSeconds(10));
        awaitCondition(() -> broadcastConsumer.isPausedForPersistenceRecovery(), Duration.ofSeconds(5));

        // CRITICAL AUDIT-02 ASSERTIONS:
        // a) In-memory fail-safe still blocks compromised kid immediately
        assertThat(revocationStateService.isRevoked("revoked-k2")).isTrue();
        // b) Persistence degraded flag is active; DB table still at seq=1
        assertThat(revocationStateService.hasUnpersistedRevocationFailure()).isTrue();
        assertThat(revocationStateService.getHighestAcceptedSeq()).isEqualTo(1L);
        long dbSeqDuringOutage = jdbcClient.sql("SELECT highest_revocation_seq FROM jwt_revocation_state_offline WHERE id = 1")
                .query(Long.class).single();
        assertThat(dbSeqDuringOutage).isEqualTo(1L);
        // c) Kafka committed offset MUST NOT have advanced past seq=2's offset!
        long committedDuringOutage = committedOffsetForGroup(instanceIdentity.revocationConsumerGroupId());
        assertThat(committedDuringOutage).isLessThanOrEqualTo(seq2Meta.offset());
        // d) Readiness MUST report 503 DOWN (never UP while persistence failed!)
        HttpResponse<String> readyDuringOutage = http.send(
                HttpRequest.newBuilder(URI.create("http://localhost:" + port + "/actuator/health/readiness")).GET().build(),
                HttpResponse.BodyHandlers.ofString()
        );
        assertThat(readyDuringOutage.statusCode()).isEqualTo(503);
        assertThat(readyDuringOutage.body()).contains("\"status\":\"DOWN\"");

        // 4. Simulate process restart during failed persistence: stop container, verify a fresh consumer
        //    with the SAME stable group ID receives the preserved uncommitted seq=2 event!
        MessageListenerContainer container = kafkaRegistry.getListenerContainer(RevocationBroadcastConsumer.LISTENER_ID);
        assertThat(container).isNotNull();
        container.stop();

        Properties restartedConsumerProps = new Properties();
        restartedConsumerProps.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, embeddedBrokers);
        restartedConsumerProps.put(ConsumerConfig.GROUP_ID_CONFIG, instanceIdentity.revocationConsumerGroupId());
        restartedConsumerProps.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");
        restartedConsumerProps.put(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, "false");
        restartedConsumerProps.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());
        restartedConsumerProps.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());

        boolean redeliveredSeq2 = false;
        try (KafkaConsumer<String, String> restartedConsumer = new KafkaConsumer<>(restartedConsumerProps)) {
            restartedConsumer.subscribe(List.of(TOPIC));
            long deadline = System.currentTimeMillis() + 8_000L;
            while (System.currentTimeMillis() < deadline && !redeliveredSeq2) {
                ConsumerRecords<String, String> recs = restartedConsumer.poll(Duration.ofMillis(200));
                for (ConsumerRecord<String, String> rec : recs) {
                    if (rec.offset() == seq2Meta.offset() && seq2Jws.equals(rec.value())) {
                        redeliveredSeq2 = true;
                        break;
                    }
                }
            }
        }
        assertThat(redeliveredSeq2).isTrue();

        // 5. Restore PostgreSQL and restart live Spring container -> persists seq=2, commits offset, readiness UP!
        jdbcClient.sql("ALTER TABLE jwt_revocation_state_offline RENAME TO jwt_revocation_state").update();
        container.start();
        broadcastConsumer.attemptRecoveryIfHealthy();
        awaitCondition(() -> revocationStateService.getHighestAcceptedSeq() == 2L, Duration.ofSeconds(10));
        awaitCondition(() -> !revocationStateService.hasUnpersistedRevocationFailure(), Duration.ofSeconds(10));
        awaitCondition(() -> committedOffsetForGroup(instanceIdentity.revocationConsumerGroupId()) >= seq2Meta.offset() + 1L, Duration.ofSeconds(10));

        long dbSeqAfterRecovery = jdbcClient.sql("SELECT highest_revocation_seq FROM jwt_revocation_state WHERE id = 1")
                .query(Long.class).single();
        assertThat(dbSeqAfterRecovery).isEqualTo(2L);

        HttpResponse<String> readyAfterRecovery = http.send(
                HttpRequest.newBuilder(URI.create("http://localhost:" + port + "/actuator/health/readiness")).GET().build(),
                HttpResponse.BodyHandlers.ofString()
        );
        assertThat(readyAfterRecovery.statusCode()).isEqualTo(200);
        assertThat(readyAfterRecovery.body()).contains("\"status\":\"UP\"");
    }

    @Test
    void audit04_offlineRevocationOnKafkaKeepsRestartingReplicaDownUntilHighWatermarkReplayCompletes() throws Exception {
        KeyPair rootKey = SecurityTestKeys.generateRsa2048();
        String rootKeysJson = objectMapper.writeValueAsString(
                Map.of("root-k1", SecurityTestKeys.toPublicPem((RSAPublicKey) rootKey.getPublic()))
        );

        // Seed PostgreSQL with older verified state seq=10, while Kafka already holds newer seq=11 published offline
        String seq10Jws = SecurityTestKeys.signRevocationManifest(rootKey, "root-k1", 10L, List.of("offline-k10"), "audit04-m10");
        String seq11Jws = SecurityTestKeys.signRevocationManifest(rootKey, "root-k1", 11L, List.of("offline-k10", "offline-k11"), "audit04-m11");

        jdbcClient.sql("""
                UPDATE jwt_revocation_state
                SET highest_revocation_seq = 10,
                    revoked_kids = 'offline-k10',
                    last_manifest_id = 'audit04-m10',
                    last_signed_manifest = :manifest,
                    updated_at = NOW()
                WHERE id = 1
                """).param("manifest", seq10Jws).update();

        publishToKafka("offline-seq-10", seq10Jws);
        publishToKafka("offline-seq-11", seq11Jws);

        // Simulate restarting replica with kafkaEnabled=true and requireBootstrap=true
        ContextSecurityProperties replicaProps = new ContextSecurityProperties();
        replicaProps.getRevocation().setRequireBootstrap(true);
        replicaProps.getRevocation().setKafkaEnabled(true);
        replicaProps.getRevocation().setRootPublicKeysJson(rootKeysJson);

        RevocationStateService replicaState = new RevocationStateService(
                replicaProps, jdbcClient, transactionManager, objectMapper, new SimpleMeterRegistry(), Clock.systemUTC()
        );
        RevocationBootstrapService replicaBootstrap = new RevocationBootstrapService(replicaProps, replicaState);
        RevocationBroadcastConsumer replicaConsumer = new RevocationBroadcastConsumer(replicaState, replicaProps, null);

        // Before Kafka HWM replay: DB floor seq=10 is enforced in memory, but replica MUST stay NOT READY (DOWN)
        assertThat(replicaBootstrap.rebootstrap()).isFalse();
        assertThat(replicaState.getHighestAcceptedSeq()).isEqualTo(10L);
        assertThat(replicaState.isRevoked("offline-k10")).isTrue();
        assertThat(replicaState.isRevoked("offline-k11")).isFalse();
        assertThat(replicaState.isBootstrapped()).isFalse();

        // Start real Kafka listener container for this restarting replica's unique consumer group
        Map<String, Object> props = new HashMap<>();
        props.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, embeddedBrokers);
        props.put(ConsumerConfig.GROUP_ID_CONFIG, "context-service-revocation-audit04-offline-replica");
        props.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");
        props.put(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, false);
        props.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class);
        props.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class);

        ContainerProperties containerProps = new ContainerProperties(TOPIC);
        containerProps.setAckMode(ContainerProperties.AckMode.MANUAL_IMMEDIATE);
        containerProps.setMessageListener((AcknowledgingMessageListener<String, String>) replicaConsumer::onRevocationEvent);
        containerProps.setConsumerRebalanceListener(new ConsumerAwareRebalanceListener() {
            @Override
            public void onPartitionsAssigned(Consumer<?, ?> consumer, Collection<TopicPartition> partitions) {
                replicaConsumer.onPartitionsAssigned(consumer, partitions);
            }

            @Override
            public void onPartitionsRevoked(Collection<TopicPartition> partitions) {
                replicaConsumer.onPartitionsRevoked(partitions);
            }
        });

        KafkaMessageListenerContainer<String, String> replicaContainer = new KafkaMessageListenerContainer<>(
                new DefaultKafkaConsumerFactory<>(props), containerProps
        );
        replicaContainer.start();
        try {
            awaitCondition(() -> replicaState.isBootstrapped() && replicaState.getHighestAcceptedSeq() == 11L, Duration.ofSeconds(10));
            assertThat(replicaState.isKafkaCatchUpComplete()).isTrue();
            assertThat(replicaState.isRevoked("offline-k10")).isTrue();
            assertThat(replicaState.isRevoked("offline-k11")).isTrue();
        } finally {
            replicaContainer.stop();
        }
    }

    private long committedOffsetForGroup(String groupId) {
        Properties adminProps = new Properties();
        adminProps.put(AdminClientConfig.BOOTSTRAP_SERVERS_CONFIG, embeddedBrokers);
        try (AdminClient admin = AdminClient.create(adminProps)) {
            Map<TopicPartition, OffsetAndMetadata> offsets = admin.listConsumerGroupOffsets(groupId)
                    .partitionsToOffsetAndMetadata().get();
            OffsetAndMetadata oam = offsets.get(new TopicPartition(TOPIC, 0));
            return oam != null ? oam.offset() : -1L;
        } catch (Exception ex) {
            return -1L;
        }
    }

    private RecordMetadata publishToKafka(String key, String value) throws Exception {
        Properties producerProps = new Properties();
        producerProps.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, embeddedBrokers);
        producerProps.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());
        producerProps.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());
        try (KafkaProducer<String, String> producer = new KafkaProducer<>(producerProps)) {
            return producer.send(new ProducerRecord<>(TOPIC, key, value)).get();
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
        assertThat(condition.getAsBoolean()).as("Condition not met within " + timeout).isTrue();
    }
}
