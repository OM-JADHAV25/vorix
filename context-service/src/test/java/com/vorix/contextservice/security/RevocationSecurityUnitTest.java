package com.vorix.contextservice.security;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.sun.net.httpserver.HttpServer;
import com.vorix.contextservice.config.ContextInstanceIdentity;
import com.vorix.contextservice.config.ContextSecurityProperties;
import com.vorix.contextservice.exception.VorixProblemException;
import com.vorix.contextservice.infrastructure.health.RevocationSecurityHealthIndicator;
import com.vorix.contextservice.security.jwt.JwksJwtVerifier;
import com.vorix.contextservice.security.jwt.RevocationBootstrapService;
import com.vorix.contextservice.security.jwt.RevocationBroadcastConsumer;
import com.vorix.contextservice.security.jwt.RevocationStateService;
import com.vorix.contextservice.security.jwt.RevocationStateService.ApplyResult;
import io.jsonwebtoken.Jwts;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.boot.health.contributor.Status;
import org.springframework.dao.DataAccessResourceFailureException;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.kafka.config.KafkaListenerEndpointRegistry;
import org.springframework.transaction.support.TransactionOperations;

import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.KeyPair;
import java.security.interfaces.RSAPrivateKey;
import java.security.interfaces.RSAPublicKey;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.time.ZoneOffset;
import java.util.Date;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

class RevocationSecurityUnitTest {

    @Test
    void shouldVerifyRootSignedManifestEnforceMonotonicityAndRejectForgedOrRolledBackManifests() {
        KeyPair rootKey1 = SecurityTestKeys.generateRsa2048();
        KeyPair rootKey2 = SecurityTestKeys.generateRsa2048();
        KeyPair rogueKey = SecurityTestKeys.generateRsa2048();

        JdbcClient jdbc = mockStatefulJdbc(0L, "", null, 1);
        SimpleMeterRegistry meters = new SimpleMeterRegistry();
        ContextSecurityProperties props = new ContextSecurityProperties();
        props.getRevocation().setRequireBootstrap(true);

        RevocationStateService svc = new RevocationStateService(props, jdbc, new ObjectMapper(), meters);
        svc.registerRootPublicKeyForTest("root-k1", (RSAPublicKey) rootKey1.getPublic());
        svc.registerRootPublicKeyForTest("root-k2", (RSAPublicKey) rootKey2.getPublic());

        // Forged manifest signed by rogue key must be rejected
        String forged = SecurityTestKeys.signRevocationManifest(rogueKey, "root-k1", 1L, List.of("jwt-k1"), "m-forged");
        assertThat(svc.applySignedRevocationJws(forged, "test")).isEqualTo(ApplyResult.REJECTED_INVALID_SIGNATURE);
        assertThat(svc.isRevoked("jwt-k1")).isFalse();
        assertThat(meters.counter("vorix.security.revocation.invalid_manifests_total").count()).isEqualTo(1.0);

        // Valid seq=2 signed by root-k1 accepted
        String seq2 = SecurityTestKeys.signRevocationManifest(rootKey1, "root-k1", 2L, List.of("jwt-k1"), "m-2");
        assertThat(svc.applySignedRevocationJws(seq2, "test")).isEqualTo(ApplyResult.APPLIED);
        assertThat(svc.getHighestAcceptedSeq()).isEqualTo(2L);
        assertThat(svc.isRevoked("jwt-k1")).isTrue();

        // Duplicate replay of seq=2 is idempotent
        assertThat(svc.applySignedRevocationJws(seq2, "test")).isEqualTo(ApplyResult.IDEMPOTENT_DUPLICATE);

        // Conflicting equal seq=2 with different kid rejected
        String conflictingSeq2 = SecurityTestKeys.signRevocationManifest(rootKey1, "root-k1", 2L, List.of("jwt-other"), "m-2b");
        assertThat(svc.applySignedRevocationJws(conflictingSeq2, "test")).isEqualTo(ApplyResult.REJECTED_CONFLICTING_SAME_SEQ);

        // Lower sequence rollback seq=1 rejected
        String rollbackSeq1 = SecurityTestKeys.signRevocationManifest(rootKey1, "root-k1", 1L, List.of("jwt-k1"), "m-1");
        assertThat(svc.applySignedRevocationJws(rollbackSeq1, "test")).isEqualTo(ApplyResult.REJECTED_LOWER_SEQ);
        assertThat(meters.counter("vorix.security.revocation.stale_sequence_total").count()).isEqualTo(1.0);

        // Higher sequence seq=3 signed by rotated root-k2 unions revoked kids monotonically
        String seq3 = SecurityTestKeys.signRevocationManifest(rootKey2, "root-k2", 3L, List.of("jwt-k2"), "m-3");
        assertThat(svc.applySignedRevocationJws(seq3, "test")).isEqualTo(ApplyResult.APPLIED);
        assertThat(svc.getHighestAcceptedSeq()).isEqualTo(3L);
        assertThat(svc.isRevoked("jwt-k1")).isTrue();
        assertThat(svc.isRevoked("jwt-k2")).isTrue();
    }

    @Test
    void shouldHandlePersistenceFailureFailClosedAndRejectPrivateKeyInRootConfig() {
        KeyPair rootKey = SecurityTestKeys.generateRsa2048();
        JdbcClient failingJdbc = mock(JdbcClient.class);
        JdbcClient.StatementSpec spec = mock(JdbcClient.StatementSpec.class);
        when(failingJdbc.sql(anyString())).thenReturn(spec);
        when(spec.param(anyString(), any())).thenReturn(spec);
        when(spec.query(any(org.springframework.jdbc.core.RowMapper.class)))
                .thenThrow(new DataAccessResourceFailureException("DB down"));
        when(spec.update()).thenThrow(new DataAccessResourceFailureException("DB down"));

        ContextSecurityProperties props = new ContextSecurityProperties();
        props.getRevocation().setRequireBootstrap(true);
        RevocationStateService svc = new RevocationStateService(props, failingJdbc, new ObjectMapper(), new SimpleMeterRegistry());
        svc.registerRootPublicKeyForTest("root-k1", (RSAPublicKey) rootKey.getPublic());

        String seq1 = SecurityTestKeys.signRevocationManifest(rootKey, "root-k1", 1L, List.of("compromised-k1"), "m-1");
        assertThat(svc.applySignedRevocationJws(seq1, "test")).isEqualTo(ApplyResult.PERSISTENCE_FAILED);
        // Fail-safe in-memory protection still blocks the compromised key while sequence/bootstrap did not falsely advance
        assertThat(svc.isRevoked("compromised-k1")).isTrue();
        assertThat(svc.getHighestAcceptedSeq()).isZero();
        assertThat(svc.hasUnpersistedRevocationFailure()).isTrue();
        assertThat(svc.isBootstrapped()).isFalse();

        // Private key material in REVOCATION_ROOT_PUBLIC_KEYS must be rejected
        ContextSecurityProperties badProps = new ContextSecurityProperties();
        badProps.getRevocation().setRootPublicKeysJson("{\"root\":\"-----BEGIN PRIVATE KEY-----abc\"}");
        RevocationStateService badSvc = new RevocationStateService(badProps, failingJdbc, new ObjectMapper(), new SimpleMeterRegistry());
        assertThatThrownBy(badSvc::loadRootPublicKeysFromConfig)
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("REVOCATION_ROOT_KEY private material");
    }

    @Test
    void shouldKeepReadinessDownUntilRequiredBootstrapSucceedsAndSupportFileAndHttpFallback(@TempDir Path tempDir) throws Exception {
        KeyPair rootKey = SecurityTestKeys.generateRsa2048();
        KeyPair jwtKey = SecurityTestKeys.generateRsa2048();
        JdbcClient jdbc = mockStatefulJdbc(0L, "", null, 1);
        ObjectMapper mapper = new ObjectMapper();

        // 1. Unbootstrapped with requireBootstrap=true -> readiness DOWN & verifier returns 503 REVOCATION_BOOTSTRAP_UNAVAILABLE
        ContextSecurityProperties props = new ContextSecurityProperties();
        props.getRevocation().setRequireBootstrap(true);
        props.getRevocation().setKafkaEnabled(false);
        props.getRevocation().setStaticRevokedKids("emergency-k9");
        props.getRevocation().setRootPublicKeysJson(mapper.writeValueAsString(
                Map.of("root-k1", SecurityTestKeys.toPublicPem((RSAPublicKey) rootKey.getPublic()))
        ));

        RevocationStateService stateService = new RevocationStateService(props, jdbc, mapper, new SimpleMeterRegistry());
        RevocationBootstrapService bootstrapService = new RevocationBootstrapService(props, stateService);
        assertThat(bootstrapService.rebootstrap()).isFalse();
        assertThat(stateService.isRevoked("emergency-k9")).isTrue();

        @SuppressWarnings("unchecked")
        ObjectProvider<KafkaListenerEndpointRegistry> registryProvider = mock(ObjectProvider.class);
        RevocationSecurityHealthIndicator indicator = new RevocationSecurityHealthIndicator(
                props,
                new ContextInstanceIdentity("unit-test-replica-1"),
                stateService,
                new RevocationBroadcastConsumer(stateService),
                registryProvider
        );
        assertThat(indicator.health().getStatus()).isEqualTo(Status.DOWN);

        JwksJwtVerifier verifier = new JwksJwtVerifier(props, stateService, mapper, Clock.systemUTC());
        verifier.registerVerificationKeyForTest("jwt-k1", (RSAPublicKey) jwtKey.getPublic());
        String token = SecurityTestKeys.mintAccessJwt(jwtKey, "jwt-k1", UUID.randomUUID(), Instant.now());
        assertThatThrownBy(() -> verifier.verify(token))
                .isInstanceOf(VorixProblemException.class)
                .satisfies(ex -> {
                    VorixProblemException vpe = (VorixProblemException) ex;
                    assertThat(vpe.getStatus().value()).isEqualTo(503);
                    assertThat(vpe.getErrorCode()).isEqualTo("REVOCATION_BOOTSTRAP_UNAVAILABLE");
                });

        // 2. Signed manifest file fallback succeeds -> readiness flips UP
        String manifestJws = SecurityTestKeys.signRevocationManifest(rootKey, "root-k1", 4L, List.of("revoked-k4"), "m-4");
        Path manifestFile = tempDir.resolve("revocation.jws");
        Files.writeString(manifestFile, manifestJws, StandardCharsets.UTF_8);
        props.getRevocation().setSignedManifestPath(manifestFile.toString());

        assertThat(bootstrapService.rebootstrap()).isTrue();
        assertThat(indicator.health().getStatus()).isEqualTo(Status.UP);
        assertThat(stateService.isRevoked("revoked-k4")).isTrue();

        // 3. HTTP fallback endpoint when Kafka & file are absent
        HttpServer httpFallback = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        String manifestSeq5 = SecurityTestKeys.signRevocationManifest(rootKey, "root-k1", 5L, List.of("revoked-k5"), "m-5");
        httpFallback.createContext("/.well-known/revoked-keys.json", ex -> {
            byte[] b = ("{\"signedManifest\":\"" + manifestSeq5 + "\"}").getBytes(StandardCharsets.UTF_8);
            ex.sendResponseHeaders(200, b.length);
            ex.getResponseBody().write(b);
            ex.close();
        });
        httpFallback.start();
        try {
            props.getRevocation().setSignedManifestPath("");
            props.getRevocation().setFallbackManifestUri(
                    "http://127.0.0.1:" + httpFallback.getAddress().getPort() + "/.well-known/revoked-keys.json"
            );
            assertThat(bootstrapService.rebootstrap()).isTrue();
            assertThat(stateService.getHighestAcceptedSeq()).isEqualTo(5L);
            assertThat(stateService.isRevoked("revoked-k5")).isTrue();
        } finally {
            httpFallback.stop(0);
        }
    }

    @Test
    void audit04_shouldRejectStaleExpiredCorruptedAndPersistedOnlyBootstrapWhenAuthoritativeSourcesUnavailable() throws Exception {
        KeyPair rootKey = SecurityTestKeys.generateRsa2048();
        ObjectMapper mapper = new ObjectMapper();
        Instant fixedNow = Instant.parse("2026-12-22T12:00:00Z");
        Clock fixedClock = Clock.fixed(fixedNow, ZoneOffset.UTC);

        String rootKeysJson = mapper.writeValueAsString(
                Map.of("root-k1", SecurityTestKeys.toPublicPem((RSAPublicKey) rootKey.getPublic()))
        );

        // 1. Unsigned / corrupted DB row (seq=2, last_signed_manifest=NULL) MUST fail closed
        JdbcClient corruptedJdbc = mockStatefulJdbc(2L, "old-k1", null, 1);
        ContextSecurityProperties corruptedProps = new ContextSecurityProperties();
        corruptedProps.getRevocation().setRequireBootstrap(true);
        corruptedProps.getRevocation().setKafkaEnabled(false);
        corruptedProps.getRevocation().setRootPublicKeysJson(rootKeysJson);

        RevocationStateService corruptedState = new RevocationStateService(
                corruptedProps, corruptedJdbc, TransactionOperations.withoutTransaction(), mapper, new SimpleMeterRegistry(), fixedClock
        );
        RevocationBootstrapService corruptedBootstrap = new RevocationBootstrapService(corruptedProps, corruptedState);
        assertThat(corruptedBootstrap.rebootstrap()).isFalse();
        assertThat(corruptedState.isPersistedStateCorrupted()).isTrue();
        assertThat(corruptedState.isRevoked("old-k1")).isTrue(); // fail-safe still blocks persisted kid

        // 2. Old verified DB state (seq=2) while authoritative HTTP bootstrap is unavailable -> readiness MUST stay DOWN
        String signedSeq2 = signManifestWithTimestamps(
                rootKey, "root-k1", 2L, List.of("k-old-2"), fixedNow.minusSeconds(3600), null
        );
        JdbcClient oldDbJdbc = mockStatefulJdbc(2L, "k-old-2", signedSeq2, 1);
        ContextSecurityProperties staleDbProps = new ContextSecurityProperties();
        staleDbProps.getRevocation().setRequireBootstrap(true);
        staleDbProps.getRevocation().setKafkaEnabled(false);
        staleDbProps.getRevocation().setRootPublicKeysJson(rootKeysJson);
        staleDbProps.getRevocation().setFallbackManifestUri("http://127.0.0.1:1/unreachable");

        RevocationStateService staleDbState = new RevocationStateService(
                staleDbProps, oldDbJdbc, TransactionOperations.withoutTransaction(), mapper, new SimpleMeterRegistry(), fixedClock
        );
        RevocationBootstrapService staleDbBootstrap = new RevocationBootstrapService(staleDbProps, staleDbState);
        assertThat(staleDbBootstrap.rebootstrap()).isFalse();
        assertThat(staleDbState.isRevoked("k-old-2")).isTrue();
        assertThat(staleDbState.isBootstrapped()).isFalse();

        // 3. Lower sequence (seq=1) in static config CANNOT replace higher persisted sequence (seq=2)
        String signedSeq1 = signManifestWithTimestamps(
                rootKey, "root-k1", 1L, List.of("k-old-1"), fixedNow.minusSeconds(60), null
        );
        staleDbProps.getRevocation().setFallbackManifestUri("");
        staleDbProps.getRevocation().setSignedManifestJws(signedSeq1);
        assertThat(staleDbBootstrap.rebootstrap()).isFalse();
        assertThat(staleDbState.getHighestAcceptedSeq()).isEqualTo(2L);
        assertThat(staleDbState.isRevoked("k-old-2")).isTrue();

        // 4. Expired manifest (exp in past) and stale iat (> maxBootstrapManifestAge) MUST be rejected
        String expiredJws = signManifestWithTimestamps(
                rootKey, "root-k1", 3L, List.of("k-3"), fixedNow.minusSeconds(600), fixedNow.minusSeconds(120)
        );
        staleDbProps.getRevocation().setSignedManifestJws(expiredJws);
        assertThat(staleDbBootstrap.rebootstrap()).isFalse();
        assertThat(staleDbState.getHighestAcceptedSeq()).isEqualTo(2L);

        String staleIatJws = signManifestWithTimestamps(
                rootKey, "root-k1", 3L, List.of("k-3"), fixedNow.minusSeconds(1800), null
        );
        staleDbProps.getRevocation().setMaxBootstrapManifestAge(Duration.ofMinutes(15));
        staleDbProps.getRevocation().setSignedManifestJws(staleIatJws);
        assertThat(staleDbBootstrap.rebootstrap()).isFalse();
        assertThat(staleDbState.getHighestAcceptedSeq()).isEqualTo(2L);

        // 5. Kafka enabled & unavailable during startup: stale static manifest (iat > 15m) stays DOWN;
        //    fresh manifest (iat <= 15m, seq=3) succeeds
        ContextSecurityProperties kafkaDownProps = new ContextSecurityProperties();
        kafkaDownProps.getRevocation().setRequireBootstrap(true);
        kafkaDownProps.getRevocation().setKafkaEnabled(true);
        kafkaDownProps.getRevocation().setKafkaOutageFallbackMaxManifestAge(Duration.ofMinutes(15));
        kafkaDownProps.getRevocation().setRootPublicKeysJson(rootKeysJson);
        kafkaDownProps.getRevocation().setSignedManifestJws(staleIatJws);

        RevocationStateService kafkaDownState = new RevocationStateService(
                kafkaDownProps, mockStatefulJdbc(2L, "k-old-2", signedSeq2, 1),
                TransactionOperations.withoutTransaction(), mapper, new SimpleMeterRegistry(), fixedClock
        );
        RevocationBootstrapService kafkaDownBootstrap = new RevocationBootstrapService(kafkaDownProps, kafkaDownState);
        // Stale manifest (>15m) cannot substitute when Kafka is not caught up
        assertThat(kafkaDownBootstrap.rebootstrap()).isFalse();
        assertThat(kafkaDownState.isBootstrapped()).isFalse();

        // Fresh manifest (iat 60s ago, seq=3) satisfies Kafka-outage fallback freshness
        String freshSeq3 = signManifestWithTimestamps(
                rootKey, "root-k1", 3L, List.of("k-old-2", "k-3"), fixedNow.minusSeconds(60), null
        );
        kafkaDownProps.getRevocation().setSignedManifestJws(freshSeq3);
        assertThat(kafkaDownBootstrap.rebootstrap()).isTrue();
        assertThat(kafkaDownState.getHighestAcceptedSeq()).isEqualTo(3L);
        assertThat(kafkaDownState.isRevoked("k-3")).isTrue();
    }

    private static String signManifestWithTimestamps(
            KeyPair rootKeyPair,
            String rootKid,
            long seq,
            List<String> revokedKids,
            Instant iat,
            Instant exp
    ) {
        var builder = Jwts.builder()
                .header().keyId(rootKid).and()
                .claim("manifestId", "m-" + seq)
                .claim("revocationSeq", seq)
                .claim("revokedKids", revokedKids)
                .issuedAt(Date.from(iat));
        if (exp != null) {
            builder.expiration(Date.from(exp));
        }
        return builder.signWith((RSAPrivateKey) rootKeyPair.getPrivate(), Jwts.SIG.RS256).compact();
    }

    @SuppressWarnings({"unchecked", "rawtypes"})
    private static JdbcClient mockStatefulJdbc(long initialSeq, String initialKids, String initialManifest, int updateResult) {
        AtomicLong seqState = new AtomicLong(initialSeq);
        AtomicReference<String> kidsState = new AtomicReference<>(initialKids);
        AtomicReference<String> manifestState = new AtomicReference<>(initialManifest);

        JdbcClient jdbc = mock(JdbcClient.class);
        when(jdbc.sql(anyString())).thenAnswer(sqlInv -> {
            JdbcClient.StatementSpec spec = mock(JdbcClient.StatementSpec.class);
            AtomicReference<Long> pendingSeq = new AtomicReference<>();
            AtomicReference<String> pendingKids = new AtomicReference<>();
            AtomicReference<String> pendingManifest = new AtomicReference<>();

            when(spec.param(anyString(), any())).thenAnswer(paramInv -> {
                String name = paramInv.getArgument(0);
                Object val = paramInv.getArgument(1);
                if ("seq".equals(name) && val instanceof Number n) {
                    pendingSeq.set(n.longValue());
                } else if ("kids".equals(name) && val instanceof String s) {
                    pendingKids.set(s);
                } else if ("manifest".equals(name) && val instanceof String s) {
                    pendingManifest.set(s);
                }
                return spec;
            });

            when(spec.update()).thenAnswer(updInv -> {
                if (updateResult == 1 && pendingSeq.get() != null) {
                    seqState.set(pendingSeq.get());
                    if (pendingKids.get() != null) {
                        kidsState.set(pendingKids.get());
                    }
                    if (pendingManifest.get() != null) {
                        manifestState.set(pendingManifest.get());
                    }
                }
                return updateResult;
            });

            JdbcClient.MappedQuerySpec<Integer> intSpec = mock(JdbcClient.MappedQuerySpec.class);
            when(spec.query(Integer.class)).thenReturn(intSpec);
            when(intSpec.optional()).thenReturn(Optional.of(1));

            when(spec.query(any(org.springframework.jdbc.core.RowMapper.class))).thenAnswer(inv -> {
                org.springframework.jdbc.core.RowMapper<?> mapper = inv.getArgument(0);
                java.sql.ResultSet rs = mock(java.sql.ResultSet.class);
                when(rs.getLong("highest_revocation_seq")).thenReturn(seqState.get());
                when(rs.getString("revoked_kids")).thenReturn(kidsState.get());
                when(rs.getString("last_signed_manifest")).thenReturn(manifestState.get());
                Object mapped = mapper.mapRow(rs, 0);
                JdbcClient.MappedQuerySpec rowSpec = mock(JdbcClient.MappedQuerySpec.class);
                when(rowSpec.optional()).thenReturn(Optional.of(mapped));
                return rowSpec;
            });
            return spec;
        });
        return jdbc;
    }
}
