package com.vorix.contextservice.security.jwt;

import com.fasterxml.jackson.core.type.TypeReference;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.vorix.contextservice.config.ContextSecurityProperties;
import io.jsonwebtoken.Claims;
import io.jsonwebtoken.Jws;
import io.jsonwebtoken.JwsHeader;
import io.jsonwebtoken.Jwts;
import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.Gauge;
import io.micrometer.core.instrument.MeterRegistry;
import lombok.extern.slf4j.Slf4j;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.dao.DataAccessException;
import org.springframework.dao.EmptyResultDataAccessException;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.stereotype.Service;
import org.springframework.transaction.PlatformTransactionManager;
import org.springframework.transaction.TransactionException;
import org.springframework.transaction.support.TransactionOperations;
import org.springframework.transaction.support.TransactionTemplate;

import java.nio.charset.StandardCharsets;
import java.security.KeyFactory;
import java.security.interfaces.RSAPublicKey;
import java.security.spec.X509EncodedKeySpec;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.util.Arrays;
import java.util.Base64;
import java.util.Collection;
import java.util.Collections;
import java.util.Date;
import java.util.HashSet;
import java.util.LinkedHashSet;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.TreeSet;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;

/**
 * Independent emergency JWT signing-key revocation verifier and monotonic state store (CB01 Q-C1/Q-C3).
 *
 * Hardened invariants (AUDIT-02 / AUDIT-04):
 * - Verifies compact RS256 JWS revocation manifests strictly against pinned REVOCATION_ROOT_PUBLIC_KEYS.
 * - Executes PostgreSQL SELECT ... FOR UPDATE + UPDATE inside an explicit transaction that commits
 *   before applySignedRevocationJws returns APPLIED (commit-before-Kafka-ack).
 * - Tracks persistence degradation separately so readiness can NEVER report UP while an unpersisted
 *   revocation update is pending, while immediately enforcing revoked kids in memory fail-safe.
 * - Requires cryptographic signature verification of persisted jwt_revocation_state rows (never trusts
 *   unsigned DB rows) and separates persisted monotonic floor from live freshness proof.
 */
@Slf4j
@Service
public class RevocationStateService {

    private static final long MANIFEST_CLOCK_SKEW_SECONDS = 30L;

    public enum ApplyResult {
        APPLIED,
        IDEMPOTENT_DUPLICATE,
        REJECTED_LOWER_SEQ,
        REJECTED_CONFLICTING_SAME_SEQ,
        REJECTED_INVALID_SIGNATURE,
        REJECTED_STALE_OR_EXPIRED,
        PERSISTENCE_FAILED
    }

    private final ContextSecurityProperties securityProperties;
    private final JdbcClient jdbcClient;
    private final TransactionOperations transactionOperations;
    private final ObjectMapper objectMapper;
    private final Clock clock;

    private final Map<String, RSAPublicKey> rootPublicKeys = new ConcurrentHashMap<>();
    private final Set<String> staticDenylistKids = ConcurrentHashMap.newKeySet();
    private final Set<String> persistedRevokedKids = ConcurrentHashMap.newKeySet();
    private final Set<String> pendingInMemoryRevokedKids = ConcurrentHashMap.newKeySet();

    private final AtomicLong highestPersistedSeq = new AtomicLong(0L);
    private final AtomicLong pendingUnpersistedSeq = new AtomicLong(0L);
    private final AtomicBoolean persistenceDegraded = new AtomicBoolean(false);
    private final AtomicBoolean persistedStateCorrupted = new AtomicBoolean(false);
    private final AtomicBoolean verifiedBaselineLoaded = new AtomicBoolean(false);
    private final AtomicBoolean freshnessEstablished = new AtomicBoolean(false);
    private final AtomicBoolean kafkaCatchUpComplete = new AtomicBoolean(false);
    private final AtomicReference<String> latestSignedManifestJws = new AtomicReference<>();

    private final Counter invalidManifestCounter;
    private final Counter staleSequenceCounter;
    private final Counter appliedCounter;
    private final Counter bootstrapFailureCounter;
    private final Counter persistenceFailureCounter;
    private final Counter retryExhaustedCounter;

    @Autowired
    public RevocationStateService(
            ContextSecurityProperties securityProperties,
            JdbcClient jdbcClient,
            PlatformTransactionManager transactionManager,
            ObjectMapper objectMapper,
            MeterRegistry meterRegistry,
            Clock clock
    ) {
        this(
                securityProperties,
                jdbcClient,
                transactionManager != null ? new TransactionTemplate(transactionManager) : TransactionOperations.withoutTransaction(),
                objectMapper,
                meterRegistry,
                clock != null ? clock : Clock.systemUTC()
        );
    }

    public RevocationStateService(
            ContextSecurityProperties securityProperties,
            JdbcClient jdbcClient,
            ObjectMapper objectMapper,
            MeterRegistry meterRegistry
    ) {
        this(securityProperties, jdbcClient, TransactionOperations.withoutTransaction(), objectMapper, meterRegistry, Clock.systemUTC());
    }

    public RevocationStateService(
            ContextSecurityProperties securityProperties,
            JdbcClient jdbcClient,
            TransactionOperations transactionOperations,
            ObjectMapper objectMapper,
            MeterRegistry meterRegistry,
            Clock clock
    ) {
        this.securityProperties = securityProperties;
        this.jdbcClient = jdbcClient;
        this.transactionOperations = transactionOperations != null ? transactionOperations : TransactionOperations.withoutTransaction();
        this.objectMapper = objectMapper;
        this.clock = clock != null ? clock : Clock.systemUTC();

        this.invalidManifestCounter = Counter.builder("vorix.security.revocation.invalid_manifests_total")
                .description("Count of rejected revocation manifests with invalid signature, payload, or conflicting sequence")
                .register(meterRegistry);
        this.staleSequenceCounter = Counter.builder("vorix.security.revocation.stale_sequence_total")
                .description("Count of rejected revocation manifests with rolled-back sequence or expired/stale freshness")
                .register(meterRegistry);
        this.appliedCounter = Counter.builder("vorix.security.revocation.applied_total")
                .description("Count of accepted emergency revocation manifest updates")
                .register(meterRegistry);
        this.bootstrapFailureCounter = Counter.builder("vorix.security.revocation.bootstrap_failures_total")
                .description("Count of failed revocation bootstrap attempts")
                .register(meterRegistry);
        this.persistenceFailureCounter = Counter.builder("vorix.security.revocation.persistence_failures_total")
                .description("Count of failed PostgreSQL persistence attempts for verified revocation manifests")
                .register(meterRegistry);
        this.retryExhaustedCounter = Counter.builder("vorix.security.revocation.retry_exhausted_total")
                .description("Count of Kafka revocation persistence retry-exhaustion events")
                .register(meterRegistry);

        Gauge.builder("vorix.security.revocation.revoked_kids_count", this, svc -> svc.getRevokedKids().size())
                .description("Total distinct revoked JWT signing key identifiers enforced")
                .register(meterRegistry);
        Gauge.builder("vorix.security.revocation.highest_sequence", highestPersistedSeq, AtomicLong::get)
                .description("Highest durably persisted emergency revocation sequence number")
                .register(meterRegistry);
    }

    public synchronized void loadStaticDenylist() {
        String raw = securityProperties.getRevocation().getStaticRevokedKids();
        if (raw == null || raw.isBlank()) {
            return;
        }
        Arrays.stream(raw.split(","))
                .map(String::trim)
                .filter(s -> !s.isBlank())
                .forEach(staticDenylistKids::add);
    }

    public synchronized void loadRootPublicKeysFromConfig() {
        String json = securityProperties.getRevocation().getRootPublicKeysJson();
        if (json == null || json.isBlank()) {
            return;
        }
        if (json.contains("PRIVATE KEY")) {
            throw new IllegalStateException(
                    "Security violation: REVOCATION_ROOT_KEY private material must never be configured in context-service."
            );
        }
        try {
            Map<String, String> parsed = objectMapper.readValue(json, new TypeReference<>() {});
            for (Map.Entry<String, String> entry : parsed.entrySet()) {
                if (entry.getKey() == null || entry.getKey().isBlank()
                        || entry.getValue() == null || entry.getValue().isBlank()) {
                    continue;
                }
                RSAPublicKey pub = parseRsaPublicKey(entry.getValue());
                rootPublicKeys.put(entry.getKey().trim(), pub);
            }
        } catch (IllegalStateException ex) {
            throw ex;
        } catch (Exception ex) {
            throw new IllegalStateException("Failed to parse REVOCATION_ROOT_PUBLIC_KEYS configuration", ex);
        }
    }

    /**
     * Loads and cryptographically verifies persisted state from jwt_revocation_state (id = 1) as a
     * monotonic floor. Never establishes freshness by itself and never trusts unsigned non-empty rows.
     */
    public synchronized boolean loadAndVerifyPersistedState() {
        try {
            Optional<PersistedRow> rowOpt = jdbcClient.sql("""
                            SELECT highest_revocation_seq, revoked_kids, last_signed_manifest
                            FROM jwt_revocation_state
                            WHERE id = 1
                            """)
                    .query((rs, rowNum) -> new PersistedRow(
                            rs.getLong("highest_revocation_seq"),
                            rs.getString("revoked_kids"),
                            rs.getString("last_signed_manifest")
                    ))
                    .optional();

            if (rowOpt.isEmpty()) {
                return false;
            }
            PersistedRow persisted = rowOpt.get();
            long dbSeq = Math.max(0L, persisted.highestRevocationSeq());
            Set<String> dbKids = parseDelimitedKids(persisted.revokedKids());
            String dbManifest = persisted.lastSignedManifest();

            // Clean uninitialized singleton row (seq=0, no kids, no manifest)
            if (dbSeq == 0L && dbKids.isEmpty() && (dbManifest == null || dbManifest.isBlank())) {
                persistedStateCorrupted.set(false);
                return true;
            }

            // Fail-safe: immediately enforce persisted kids in memory so compromised keys cannot pass
            pendingInMemoryRevokedKids.addAll(dbKids);

            // Non-empty DB state MUST carry a cryptographically valid root-signed manifest matching dbSeq
            if (dbManifest == null || dbManifest.isBlank()) {
                log.error("Persisted jwt_revocation_state has seq={} without a signed manifest; failing closed.", dbSeq);
                persistedStateCorrupted.set(true);
                return false;
            }
            if (rootPublicKeys.isEmpty()) {
                log.error("Persisted jwt_revocation_state cannot be verified because no REVOCATION_ROOT_PUBLIC_KEYS are loaded.");
                persistedStateCorrupted.set(true);
                return false;
            }

            VerifiedManifest verified = verifySignedManifest(dbManifest, "persisted-db", null, false);
            if (verified == null || verified.revocationSeq() != dbSeq || !dbKids.containsAll(verified.revokedKids())) {
                log.error("Persisted jwt_revocation_state failed cryptographic verification or integrity check; failing closed.");
                persistedStateCorrupted.set(true);
                return false;
            }

            persistedStateCorrupted.set(false);
            if (dbSeq > highestPersistedSeq.get()) {
                highestPersistedSeq.set(dbSeq);
            }
            persistedRevokedKids.addAll(dbKids);
            persistedRevokedKids.addAll(verified.revokedKids());
            pendingInMemoryRevokedKids.removeAll(persistedRevokedKids);
            latestSignedManifestJws.set(verified.compactJws());
            verifiedBaselineLoaded.set(true);
            return true;
        } catch (Exception ex) {
            log.error("Failed to read persistent jwt_revocation_state: {}", ex.getMessage());
            return false;
        }
    }

    public boolean isPersistentStateHealthy() {
        try {
            Integer present = jdbcClient.sql("SELECT 1 FROM jwt_revocation_state WHERE id = 1")
                    .query(Integer.class)
                    .optional()
                    .orElse(0);
            return present == 1;
        } catch (Exception ex) {
            return false;
        }
    }

    /**
     * Checks whether a compact JWS carries a valid iat timestamp within maxAge of the current clock.
     */
    public boolean isManifestFreshWithin(String rawPayload, Duration maxAge) {
        if (maxAge == null || maxAge.isNegative()) {
            return true;
        }
        VerifiedManifest verified = verifySignedManifest(rawPayload, "freshness-check", maxAge, true);
        return verified != null;
    }

    public synchronized ApplyResult applySignedRevocationJws(String rawPayload, String source) {
        return applySignedRevocationJws(rawPayload, source, null);
    }

    /**
     * Verifies and atomically persists a root-signed compact RS256 JWS revocation manifest.
     * Transaction commits BEFORE ApplyResult.APPLIED is returned so callers (e.g. Kafka manual ack)
     * can never acknowledge an unpersisted revocation.
     */
    public synchronized ApplyResult applySignedRevocationJws(
            String rawPayload,
            String source,
            Duration requiredMaxIatAge
    ) {
        VerifiedManifest parsed = verifySignedManifest(rawPayload, source, requiredMaxIatAge, true);
        if (parsed == null) {
            return lastVerificationResult;
        }

        long incomingSeq = parsed.revocationSeq();
        Set<String> incomingKids = parsed.revokedKids();
        String manifestId = parsed.manifestId();
        String compactJws = parsed.compactJws();
        long currentSeq = highestPersistedSeq.get();

        if (incomingSeq < currentSeq) {
            staleSequenceCounter.increment();
            log.warn("Rejected stale/rolled-back revocation manifest from source={}: incomingSeq={} < currentSeq={}.",
                    source, incomingSeq, currentSeq);
            return ApplyResult.REJECTED_LOWER_SEQ;
        }

        if (incomingSeq == currentSeq && (currentSeq > 0L || verifiedBaselineLoaded.get())) {
            if (!persistenceDegraded.get() && persistedRevokedKids.containsAll(incomingKids)) {
                latestSignedManifestJws.compareAndSet(null, compactJws);
                verifiedBaselineLoaded.set(true);
                return ApplyResult.IDEMPOTENT_DUPLICATE;
            }
            if (!persistedRevokedKids.containsAll(incomingKids) && !persistenceDegraded.get()) {
                invalidManifestCounter.increment();
                log.error("Rejected conflicting equal-sequence revocation manifest from source={} at seq={}.",
                        source, incomingSeq);
                return ApplyResult.REJECTED_CONFLICTING_SAME_SEQ;
            }
        }

        if (currentSeq > 0L && incomingSeq > currentSeq + 1L) {
            log.warn("REVOCATION_SEQ_GAP_DETECTED from source={}: previousSeq={}, incomingSeq={}.",
                    source, currentSeq, incomingSeq);
        }

        // Fail-safe in-memory protection FIRST: once a root-signed manifest revokes a kid,
        // never permit tokens with that kid even if DB persistence subsequently fails.
        pendingInMemoryRevokedKids.addAll(incomingKids);

        final TxPersistOutcome txOutcome;
        try {
            txOutcome = transactionOperations.execute(status -> persistMonotonicallyInTx(
                    incomingSeq, incomingKids, manifestId, compactJws, source
            ));
        } catch (DataAccessException | TransactionException ex) {
            markPersistenceFailure(incomingSeq);
            log.error("Database transaction failed for revocation manifest seq={} from source={}: {}",
                    incomingSeq, source, ex.getMessage());
            return ApplyResult.PERSISTENCE_FAILED;
        } catch (RuntimeException ex) {
            markPersistenceFailure(incomingSeq);
            log.error("Unexpected persistence error for revocation manifest seq={} from source={}: {}",
                    incomingSeq, source, ex.getMessage());
            return ApplyResult.PERSISTENCE_FAILED;
        }

        if (txOutcome == null || txOutcome.result() == ApplyResult.PERSISTENCE_FAILED) {
            markPersistenceFailure(incomingSeq);
            return ApplyResult.PERSISTENCE_FAILED;
        }

        // Transaction has now durably committed: synchronize in-memory state safely
        if (txOutcome.dbSeq() > highestPersistedSeq.get()) {
            highestPersistedSeq.set(txOutcome.dbSeq());
        }
        if (txOutcome.persistedKids() != null) {
            persistedRevokedKids.addAll(txOutcome.persistedKids());
            pendingInMemoryRevokedKids.removeAll(persistedRevokedKids);
        }
        if (txOutcome.signedManifest() != null && !txOutcome.signedManifest().isBlank()) {
            latestSignedManifestJws.set(txOutcome.signedManifest());
        }

        ApplyResult result = txOutcome.result();
        if (result == ApplyResult.APPLIED) {
            verifiedBaselineLoaded.set(true);
            persistedStateCorrupted.set(false);
            if (txOutcome.dbSeq() >= pendingUnpersistedSeq.get()) {
                persistenceDegraded.set(false);
                pendingUnpersistedSeq.set(0L);
            }
            appliedCounter.increment();
            log.info("Durably persisted signed revocation manifest from source={}: seq={}, totalRevokedKids={}.",
                    source, incomingSeq, persistedRevokedKids.size());
        } else if (result == ApplyResult.IDEMPOTENT_DUPLICATE) {
            verifiedBaselineLoaded.set(true);
            if (txOutcome.dbSeq() >= pendingUnpersistedSeq.get()) {
                persistenceDegraded.set(false);
                pendingUnpersistedSeq.set(0L);
            }
        } else if (result == ApplyResult.REJECTED_LOWER_SEQ) {
            verifiedBaselineLoaded.set(true);
            staleSequenceCounter.increment();
        } else if (result == ApplyResult.REJECTED_CONFLICTING_SAME_SEQ) {
            invalidManifestCounter.increment();
        }
        return result;
    }

    private TxPersistOutcome persistMonotonicallyInTx(
            long incomingSeq,
            Set<String> incomingKids,
            String manifestId,
            String compactJws,
            String source
    ) {
        Optional<PersistedRow> lockedRowOpt = jdbcClient.sql("""
                        SELECT highest_revocation_seq, revoked_kids, last_signed_manifest
                        FROM jwt_revocation_state
                        WHERE id = 1
                        FOR UPDATE
                        """)
                .query((rs, rowNum) -> new PersistedRow(
                        rs.getLong("highest_revocation_seq"),
                        rs.getString("revoked_kids"),
                        rs.getString("last_signed_manifest")
                ))
                .optional();

        if (lockedRowOpt.isEmpty()) {
            log.error("jwt_revocation_state singleton row id=1 missing during persistence from source={}.", source);
            return new TxPersistOutcome(ApplyResult.PERSISTENCE_FAILED, highestPersistedSeq.get(), null, null);
        }

        PersistedRow row = lockedRowOpt.get();
        long dbSeq = Math.max(0L, row.highestRevocationSeq());
        Set<String> dbKids = parseDelimitedKids(row.revokedKids());
        String dbManifest = row.lastSignedManifest();

        if (incomingSeq < dbSeq) {
            return new TxPersistOutcome(ApplyResult.REJECTED_LOWER_SEQ, dbSeq, dbKids, dbManifest);
        }
        if (incomingSeq == dbSeq && (dbSeq > 0L || (dbManifest != null && !dbManifest.isBlank()))) {
            if (dbKids.containsAll(incomingKids)) {
                return new TxPersistOutcome(ApplyResult.IDEMPOTENT_DUPLICATE, dbSeq, dbKids, dbManifest);
            }
            return new TxPersistOutcome(ApplyResult.REJECTED_CONFLICTING_SAME_SEQ, dbSeq, dbKids, dbManifest);
        }

        Set<String> mergedKids = new TreeSet<>(dbKids);
        mergedKids.addAll(persistedRevokedKids);
        mergedKids.addAll(incomingKids);
        String serializedKids = String.join(",", mergedKids);

        int updated = jdbcClient.sql("""
                        UPDATE jwt_revocation_state
                        SET highest_revocation_seq = :seq,
                            revoked_kids = :kids,
                            last_manifest_id = :manifestId,
                            last_signed_manifest = :manifest,
                            updated_at = NOW()
                        WHERE id = 1
                          AND highest_revocation_seq <= :seq
                        """)
                .param("seq", incomingSeq)
                .param("kids", serializedKids)
                .param("manifestId", manifestId)
                .param("manifest", compactJws)
                .update();

        if (updated != 1) {
            throw new EmptyResultDataAccessException(1);
        }
        return new TxPersistOutcome(ApplyResult.APPLIED, incomingSeq, mergedKids, compactJws);
    }

    private volatile ApplyResult lastVerificationResult = ApplyResult.REJECTED_INVALID_SIGNATURE;

    private VerifiedManifest verifySignedManifest(
            String rawPayload,
            String source,
            Duration requiredMaxIatAge,
            boolean recordMetrics
    ) {
        String compactJws = unwrapCompactJws(rawPayload);
        if (compactJws == null || compactJws.isBlank() || rootPublicKeys.isEmpty()) {
            if (recordMetrics) {
                invalidManifestCounter.increment();
            }
            lastVerificationResult = ApplyResult.REJECTED_INVALID_SIGNATURE;
            return null;
        }
        String[] parts = compactJws.split("\\.", -1);
        if (parts.length != 3 || parts[0].isBlank() || parts[1].isBlank() || parts[2].isBlank()) {
            if (recordMetrics) {
                invalidManifestCounter.increment();
            }
            lastVerificationResult = ApplyResult.REJECTED_INVALID_SIGNATURE;
            return null;
        }

        final Jws<Claims> parsed;
        try {
            parsed = Jwts.parser()
                    .clock(() -> Date.from(clock.instant()))
                    .clockSkewSeconds(MANIFEST_CLOCK_SKEW_SECONDS)
                    .keyLocator(header -> {
                        if (!(header instanceof JwsHeader jwsHeader) || !"RS256".equals(jwsHeader.getAlgorithm())) {
                            throw new SecurityException("Unsupported revocation JWS algorithm");
                        }
                        String rootKid = jwsHeader.getKeyId();
                        if (rootKid == null || rootKid.isBlank()) {
                            throw new SecurityException("Missing revocation JWS kid");
                        }
                        RSAPublicKey rootKey = rootPublicKeys.get(rootKid);
                        if (rootKey == null) {
                            throw new SecurityException("Unknown revocation root kid");
                        }
                        return rootKey;
                    })
                    .build()
                    .parseSignedClaims(compactJws);
        } catch (io.jsonwebtoken.ExpiredJwtException ex) {
            if (recordMetrics) {
                staleSequenceCounter.increment();
            }
            log.warn("Rejected expired revocation manifest from source={}.", source);
            lastVerificationResult = ApplyResult.REJECTED_STALE_OR_EXPIRED;
            return null;
        } catch (Exception ex) {
            if (recordMetrics) {
                invalidManifestCounter.increment();
            }
            log.warn("Rejected revocation manifest from source={} due to invalid cryptographic signature.", source);
            lastVerificationResult = ApplyResult.REJECTED_INVALID_SIGNATURE;
            return null;
        }

        Claims claims = parsed.getPayload();
        Long incomingSeq = extractNonNegativeLong(claims.get("revocationSeq"));
        if (incomingSeq == null) {
            if (recordMetrics) {
                invalidManifestCounter.increment();
            }
            lastVerificationResult = ApplyResult.REJECTED_INVALID_SIGNATURE;
            return null;
        }

        Set<String> incomingKids = extractStrictRevokedKids(claims);
        if (incomingKids == null) {
            if (recordMetrics) {
                invalidManifestCounter.increment();
            }
            lastVerificationResult = ApplyResult.REJECTED_INVALID_SIGNATURE;
            return null;
        }

        Instant now = clock.instant();
        Date iatDate = claims.getIssuedAt();
        if (iatDate != null && iatDate.toInstant().isAfter(now.plusSeconds(MANIFEST_CLOCK_SKEW_SECONDS))) {
            if (recordMetrics) {
                invalidManifestCounter.increment();
            }
            log.warn("Rejected future-dated revocation manifest from source={}.", source);
            lastVerificationResult = ApplyResult.REJECTED_INVALID_SIGNATURE;
            return null;
        }
        if (requiredMaxIatAge != null && !requiredMaxIatAge.isNegative()) {
            if (iatDate == null || Duration.between(iatDate.toInstant(), now).compareTo(requiredMaxIatAge) > 0) {
                if (recordMetrics) {
                    staleSequenceCounter.increment();
                }
                log.warn("Rejected stale revocation manifest from source={} exceeding maxAge={}.", source, requiredMaxIatAge);
                lastVerificationResult = ApplyResult.REJECTED_STALE_OR_EXPIRED;
                return null;
            }
        }

        String manifestId = claims.get("manifestId", String.class);
        return new VerifiedManifest(compactJws, incomingSeq, incomingKids, manifestId);
    }

    public void assertDisjointFromJwksKeys(Map<String, RSAPublicKey> jwksKeys) {
        if (jwksKeys == null || jwksKeys.isEmpty() || rootPublicKeys.isEmpty()) {
            return;
        }
        for (Map.Entry<String, RSAPublicKey> rootEntry : rootPublicKeys.entrySet()) {
            for (Map.Entry<String, RSAPublicKey> jwksEntry : jwksKeys.entrySet()) {
                if (rootEntry.getValue().getModulus().equals(jwksEntry.getValue().getModulus())) {
                    throw new IllegalStateException(
                            "Security violation: REVOCATION_ROOT_KEY must be cryptographically independent of JWKS signing keys."
                    );
                }
            }
        }
    }

    public void markPersistenceFailure(long failedSeq) {
        persistenceDegraded.set(true);
        pendingUnpersistedSeq.accumulateAndGet(failedSeq, Math::max);
        persistenceFailureCounter.increment();
    }

    public void markPersistenceRetryExhausted() {
        persistenceDegraded.set(true);
        retryExhaustedCounter.increment();
    }

    public void markFreshnessEstablished(boolean established) {
        freshnessEstablished.set(established);
        if (!established) {
            bootstrapFailureCounter.increment();
        }
    }

    public void markKafkaCatchUpComplete(boolean caughtUp) {
        kafkaCatchUpComplete.set(caughtUp);
        if (caughtUp && verifiedBaselineLoaded.get() && !persistedStateCorrupted.get() && !persistenceDegraded.get()) {
            freshnessEstablished.set(true);
        }
    }

    public boolean isRevoked(String kid) {
        return kid != null && (staticDenylistKids.contains(kid)
                || persistedRevokedKids.contains(kid)
                || pendingInMemoryRevokedKids.contains(kid));
    }

    public Set<String> getRevokedKids() {
        Set<String> all = new LinkedHashSet<>(staticDenylistKids);
        all.addAll(persistedRevokedKids);
        all.addAll(pendingInMemoryRevokedKids);
        return Collections.unmodifiableSet(all);
    }

    public long getHighestAcceptedSeq() {
        return highestPersistedSeq.get();
    }

    public boolean hasVerifiedBaseline() {
        return verifiedBaselineLoaded.get() && !persistedStateCorrupted.get();
    }

    public boolean isFreshnessEstablished() {
        return freshnessEstablished.get();
    }

    public boolean isKafkaCatchUpComplete() {
        return kafkaCatchUpComplete.get();
    }

    public boolean hasUnpersistedRevocationFailure() {
        return persistenceDegraded.get();
    }

    public boolean isPersistedStateCorrupted() {
        return persistedStateCorrupted.get();
    }

    public boolean isBootstrapped() {
        return !persistedStateCorrupted.get()
                && !persistenceDegraded.get()
                && verifiedBaselineLoaded.get()
                && freshnessEstablished.get();
    }

    public boolean isVerificationAllowed() {
        if (persistedStateCorrupted.get()) {
            return false;
        }
        return !securityProperties.getRevocation().isRequireBootstrap() || isBootstrapped();
    }

    public boolean hasRootPublicKeys() {
        return !rootPublicKeys.isEmpty();
    }

    public Optional<String> getLatestSignedManifestJws() {
        return Optional.ofNullable(latestSignedManifestJws.get());
    }

    public void registerRootPublicKeyForTest(String rootKid, RSAPublicKey publicKey) {
        rootPublicKeys.put(rootKid, publicKey);
    }

    public void addStaticRevokedKidForTest(String kid) {
        if (kid != null && !kid.isBlank()) {
            staticDenylistKids.add(kid.trim());
        }
    }

    public void markBootstrappedForTest(boolean ready) {
        verifiedBaselineLoaded.set(ready);
        freshnessEstablished.set(ready);
        persistedStateCorrupted.set(false);
        persistenceDegraded.set(false);
    }

    public static RSAPublicKey parseRsaPublicKey(String pemOrBase64) throws Exception {
        String normalized = pemOrBase64.trim().replace("\\n", "\n");
        if (normalized.contains("PRIVATE KEY")) {
            throw new IllegalStateException("Private key material is forbidden in public key configuration.");
        }
        if (!normalized.contains("-----BEGIN ")) {
            normalized = new String(Base64.getMimeDecoder().decode(normalized), StandardCharsets.UTF_8);
        }
        String body = normalized
                .replace("-----BEGIN PUBLIC KEY-----", "")
                .replace("-----END PUBLIC KEY-----", "")
                .replaceAll("\\s+", "");
        byte[] der = Base64.getDecoder().decode(body);
        RSAPublicKey pub = (RSAPublicKey) KeyFactory.getInstance("RSA").generatePublic(new X509EncodedKeySpec(der));
        if (pub.getModulus().bitLength() < 2048) {
            throw new IllegalStateException("RSA public key must be at least 2048 bits.");
        }
        return pub;
    }

    private String unwrapCompactJws(String rawPayload) {
        if (rawPayload == null) {
            return null;
        }
        String trimmed = rawPayload.trim();
        if (trimmed.isEmpty()) {
            return null;
        }
        if (trimmed.startsWith("{")) {
            try {
                JsonNode node = objectMapper.readTree(trimmed);
                if (node.hasNonNull("signedManifest")) {
                    return node.get("signedManifest").asText().trim();
                }
                return null;
            } catch (Exception ex) {
                return null;
            }
        }
        return trimmed;
    }

    private static Set<String> parseDelimitedKids(String raw) {
        if (raw == null || raw.isBlank()) {
            return Set.of();
        }
        Set<String> result = new LinkedHashSet<>();
        Arrays.stream(raw.split(","))
                .map(String::trim)
                .filter(s -> !s.isBlank())
                .forEach(result::add);
        return result;
    }

    private static Long extractNonNegativeLong(Object raw) {
        if (raw instanceof Integer i && i >= 0) {
            return i.longValue();
        }
        if (raw instanceof Long l && l >= 0L) {
            return l;
        }
        return null;
    }

    private static Set<String> extractStrictRevokedKids(Claims claims) {
        Object listObj = claims.get("revokedKids");
        if (!(listObj instanceof Collection<?> col)) {
            return null;
        }
        Set<String> kids = new HashSet<>();
        for (Object item : col) {
            if (!(item instanceof String s) || s.isBlank()) {
                return null;
            }
            kids.add(s.trim());
        }
        return kids;
    }

    private record PersistedRow(long highestRevocationSeq, String revokedKids, String lastSignedManifest) {
    }

    private record VerifiedManifest(String compactJws, long revocationSeq, Set<String> revokedKids, String manifestId) {
    }

    private record TxPersistOutcome(ApplyResult result, long dbSeq, Set<String> persistedKids, String signedManifest) {
    }
}
