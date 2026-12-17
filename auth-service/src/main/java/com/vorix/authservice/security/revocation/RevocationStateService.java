package com.vorix.authservice.security.revocation;

import com.fasterxml.jackson.core.type.TypeReference;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.vorix.authservice.security.jwt.JwtKeyRegistry;
import io.jsonwebtoken.Claims;
import io.jsonwebtoken.Jws;
import io.jsonwebtoken.Jwts;
import jakarta.annotation.PostConstruct;
import lombok.extern.slf4j.Slf4j;
import org.springframework.boot.health.contributor.Health;
import org.springframework.boot.health.contributor.HealthIndicator;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.interfaces.RSAPublicKey;
import java.util.*;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;

/**
 * Independent emergency JWT revocation trust root verifier (Rev 1.3 Issue 4 / Q-C1 / Q-C3).
 * Verifies signed manifests/Kafka events strictly against pinned offline REVOCATION_ROOT_PUBLIC_KEYS.
 * Never accepts signatures from ordinary JWT signing keys and never holds the revocation root private key.
 */
@Slf4j
@Service
public class RevocationStateService implements HealthIndicator {

    public enum ApplyResult {
        APPLIED,
        IDEMPOTENT_DUPLICATE,
        REJECTED_LOWER_SEQ,
        REJECTED_CONFLICTING_SAME_SEQ,
        REJECTED_INVALID_SIGNATURE
    }

    private final RevocationProperties properties;
    private final JwtKeyRegistry jwtKeyRegistry;
    private final JdbcClient jdbcClient;
    private final ObjectMapper objectMapper = new ObjectMapper();

    private final Map<String, RSAPublicKey> rootPublicKeys = new ConcurrentHashMap<>();
    private final Set<String> revokedKids = ConcurrentHashMap.newKeySet();
    private final AtomicLong highestAcceptedSeq = new AtomicLong(0L);
    private final AtomicReference<String> latestSignedManifestJws = new AtomicReference<>();
    private final AtomicBoolean bootstrapped = new AtomicBoolean(false);

    public RevocationStateService(
            RevocationProperties properties,
            JwtKeyRegistry jwtKeyRegistry,
            JdbcClient jdbcClient
    ) {
        this.properties = properties;
        this.jwtKeyRegistry = jwtKeyRegistry;
        this.jdbcClient = jdbcClient;
    }

    @PostConstruct
    void initialize() {
        loadStaticDenylist();
        loadPersistedState();
        loadRootPublicKeys();

        boolean manifestLoaded = bootstrapFromSignedManifest();
        if (manifestLoaded || !properties.requireBootstrap()) {
            bootstrapped.set(true);
        } else if (!rootPublicKeys.isEmpty() && highestAcceptedSeq.get() > 0) {
            bootstrapped.set(true);
        } else {
            log.error("RevocationStateService failed closed: requireBootstrap=true but no verified revocation manifest/root key was loaded.");
            bootstrapped.set(false);
        }
    }

    private void loadStaticDenylist() {
        if (properties.staticRevokedKids() != null && !properties.staticRevokedKids().isBlank()) {
            Arrays.stream(properties.staticRevokedKids().split(","))
                    .map(kid -> kid.trim())
                    .filter(s -> !s.isBlank())
                    .forEach(revokedKids::add);
        }
    }

    private void loadPersistedState() {
        try {
            jdbcClient.sql("SELECT highest_revocation_seq, revoked_kids, last_signed_manifest FROM jwt_revocation_state WHERE id = 1")
                    .query((rs, rowNum) -> {
                        highestAcceptedSeq.set(rs.getLong("highest_revocation_seq"));
                        String kids = rs.getString("revoked_kids");
                        if (kids != null && !kids.isBlank()) {
                            Arrays.stream(kids.split(","))
                                    .map(kid -> kid.trim())
                                    .filter(s -> !s.isBlank())
                                    .forEach(revokedKids::add);
                        }
                        String manifest = rs.getString("last_signed_manifest");
                        if (manifest != null && !manifest.isBlank()) {
                            latestSignedManifestJws.set(manifest);
                        }
                        return null;
                    })
                    .list();
        } catch (Exception ex) {
            log.warn("Could not load persisted jwt_revocation_state: {}", ex.getMessage());
        }
    }

    private void loadRootPublicKeys() {
        if (properties.rootPublicKeysJson() == null || properties.rootPublicKeysJson().isBlank()) {
            return;
        }
        try {
            Map<String, String> parsed = objectMapper.readValue(
                    properties.rootPublicKeysJson(),
                    new TypeReference<>() {}
            );
            for (Map.Entry<String, String> entry : parsed.entrySet()) {
                if (entry.getKey() == null || entry.getKey().isBlank() || entry.getValue() == null || entry.getValue().isBlank()) {
                    continue;
                }
                RSAPublicKey rootPub = JwtKeyRegistry.parsePublicKey(entry.getValue());
                // Enforce strict independence: revocation root key MUST NOT equal any JWT signing key!
                for (RSAPublicKey jwtPub : jwtKeyRegistry.getAllVerificationKeys().values()) {
                    if (jwtPub.getModulus().equals(rootPub.getModulus())) {
                        throw new IllegalStateException(
                                "Security violation: REVOCATION_ROOT_KEY must be independent of JWT signing keys (kid=" + entry.getKey() + ")."
                        );
                    }
                }
                rootPublicKeys.put(entry.getKey(), rootPub);
            }
        } catch (IllegalStateException ex) {
            throw ex;
        } catch (Exception ex) {
            throw new IllegalStateException("Failed to parse REVOCATION_ROOT_PUBLIC_KEYS", ex);
        }
    }

    private boolean bootstrapFromSignedManifest() {
        try {
            String jws = properties.signedManifestJws();
            if ((jws == null || jws.isBlank()) && properties.signedManifestPath() != null && !properties.signedManifestPath().isBlank()) {
                Path p = Path.of(properties.signedManifestPath().trim());
                if (Files.isRegularFile(p)) {
                    jws = Files.readString(p, StandardCharsets.UTF_8).trim();
                }
            }
            if (jws == null || jws.isBlank()) {
                return false;
            }
            ApplyResult result = applySignedRevocationJws(jws);
            return result == ApplyResult.APPLIED || result == ApplyResult.IDEMPOTENT_DUPLICATE;
        } catch (Exception ex) {
            log.error("Failed to bootstrap revocation manifest: {}", ex.getMessage());
            return false;
        }
    }

    @KafkaListener(
            topics = "${vorix.security.revocation.topic:vorix.security.key-revocations}",
            groupId = "auth-service-revocation-verifier",
            autoStartup = "${vorix.security.revocation.kafka-enabled:false}"
    )
    public void onKafkaRevocationMessage(String signedJws) {
        ApplyResult result = applySignedRevocationJws(signedJws);
        if (result == ApplyResult.APPLIED || result == ApplyResult.IDEMPOTENT_DUPLICATE) {
            bootstrapped.set(true);
        }
    }

    @Transactional
    public synchronized ApplyResult applySignedRevocationJws(String signedJws) {
        if (signedJws == null || signedJws.isBlank() || rootPublicKeys.isEmpty()) {
            return ApplyResult.REJECTED_INVALID_SIGNATURE;
        }
        try {
            Jws<Claims> jws = Jwts.parser()
                    .keyLocator(header -> {
                        Object kidObj = header.get("kid");
                        if (kidObj == null) {
                            return null;
                        }
                        return rootPublicKeys.get(kidObj.toString());
                    })
                    .build()
                    .parseSignedClaims(signedJws);

            Claims claims = jws.getPayload();
            Number seqNum = claims.get("revocationSeq", Number.class);
            if (seqNum == null || seqNum.longValue() < 0) {
                log.error("Rejected revocation manifest missing valid revocationSeq.");
                return ApplyResult.REJECTED_INVALID_SIGNATURE;
            }
            long incomingSeq = seqNum.longValue();
            String manifestId = claims.get("manifestId", String.class);
            Set<String> incomingKids = extractRevokedKids(claims);

            long currentSeq = highestAcceptedSeq.get();
            if (incomingSeq < currentSeq) {
                log.warn("Rejected lower-sequence revocation manifest (incomingSeq={} < highestAcceptedSeq={}).",
                        incomingSeq, currentSeq);
                return ApplyResult.REJECTED_LOWER_SEQ;
            }
            if (incomingSeq == currentSeq) {
                if (revokedKids.containsAll(incomingKids)) {
                    latestSignedManifestJws.compareAndSet(null, signedJws);
                    bootstrapped.set(true);
                    return ApplyResult.IDEMPOTENT_DUPLICATE;
                }
                log.error("Rejected conflicting equal-sequence revocation manifest (seq={}).", incomingSeq);
                return ApplyResult.REJECTED_CONFLICTING_SAME_SEQ;
            }

            if (currentSeq > 0 && incomingSeq > currentSeq + 1) {
                log.warn("REVOCATION_SEQ_GAP_DETECTED: previousSeq={}, incomingSeq={}. Applying monotonic set-union.",
                        currentSeq, incomingSeq);
            }

            // Monotonic set union: once revoked, a kid is never un-revoked
            revokedKids.addAll(incomingKids);
            highestAcceptedSeq.set(incomingSeq);
            latestSignedManifestJws.set(signedJws);
            bootstrapped.set(true);

            String serializedKids = String.join(",", new TreeSet<>(revokedKids));
            jdbcClient.sql("""
                            UPDATE jwt_revocation_state
                            SET highest_revocation_seq = :seq,
                                revoked_kids = :kids,
                                last_manifest_id = :manifestId,
                                last_signed_manifest = :manifest,
                                updated_at = NOW()
                            WHERE id = 1 AND highest_revocation_seq < :seq
                            """)
                    .param("seq", incomingSeq)
                    .param("kids", serializedKids)
                    .param("manifestId", manifestId)
                    .param("manifest", signedJws)
                    .update();

            log.info("Accepted signed revocation manifest seq={}, totalRevokedKids={}.", incomingSeq, revokedKids.size());
            return ApplyResult.APPLIED;
        } catch (Exception ex) {
            log.error("Rejected invalid or forged revocation signature: {}", ex.getMessage());
            return ApplyResult.REJECTED_INVALID_SIGNATURE;
        }
    }

    public boolean isRevoked(String kid) {
        return kid != null && revokedKids.contains(kid);
    }

    public Set<String> getRevokedKids() {
        return Collections.unmodifiableSet(revokedKids);
    }

    public long getHighestAcceptedSeq() {
        return highestAcceptedSeq.get();
    }

    public boolean isBootstrapped() {
        return bootstrapped.get();
    }

    public Optional<String> getLatestSignedManifestJws() {
        return Optional.ofNullable(latestSignedManifestJws.get());
    }

    public void registerRootPublicKeyForTest(String rootKid, RSAPublicKey publicKey) {
        rootPublicKeys.put(rootKid, publicKey);
    }

    @Override
    public Health health() {
        if (!bootstrapped.get()) {
            return Health.down()
                    .withDetail("revocationBootstrap", "NOT_READY")
                    .withDetail("highestRevocationSeq", highestAcceptedSeq.get())
                    .build();
        }
        return Health.up()
                .withDetail("revocationBootstrap", "READY")
                .withDetail("highestRevocationSeq", highestAcceptedSeq.get())
                .withDetail("revokedKidsCount", revokedKids.size())
                .build();
    }

    private static Set<String> extractRevokedKids(Claims claims) {
        Set<String> kids = new HashSet<>();
        Object listObj = claims.get("revokedKids");
        if (listObj instanceof Collection<?> col) {
            for (Object item : col) {
                if (item != null && !item.toString().isBlank()) {
                    kids.add(item.toString().trim());
                }
            }
        }
        String single = claims.get("revokedKid", String.class);
        if (single != null && !single.isBlank()) {
            kids.add(single.trim());
        }
        return kids;
    }
}
