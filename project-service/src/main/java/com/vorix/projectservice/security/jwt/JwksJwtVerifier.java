package com.vorix.projectservice.security.jwt;

import com.fasterxml.jackson.core.type.TypeReference;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import io.jsonwebtoken.Claims;
import io.jsonwebtoken.Jws;
import io.jsonwebtoken.JwtException;
import io.jsonwebtoken.Jwts;
import jakarta.annotation.PostConstruct;
import lombok.extern.slf4j.Slf4j;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.health.contributor.Health;
import org.springframework.boot.health.contributor.HealthIndicator;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.stereotype.Service;

import java.math.BigInteger;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.security.KeyFactory;
import java.security.interfaces.RSAPublicKey;
import java.security.spec.RSAPublicKeySpec;
import java.security.spec.X509EncodedKeySpec;
import java.time.Duration;
import java.time.Instant;
import java.util.*;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;
import java.util.stream.Collectors;

@Slf4j
@Service
public class JwksJwtVerifier implements HealthIndicator {

    private final JdbcClient jdbcClient;
    private final ObjectMapper objectMapper = new ObjectMapper();
    private final HttpClient httpClient = HttpClient.newBuilder().connectTimeout(Duration.ofSeconds(3)).build();

    private final Map<String, RSAPublicKey> jwksCache = new ConcurrentHashMap<>();
    private final AtomicReference<Instant> lastJwksSuccess = new AtomicReference<>(null);
    private final AtomicLong lastUnknownKidRefreshMs = new AtomicLong(0L);

    private final Map<String, RSAPublicKey> revocationRootKeys = new ConcurrentHashMap<>();
    private final Set<String> revokedKids = ConcurrentHashMap.newKeySet();
    private final AtomicLong highestRevocationSeq = new AtomicLong(0L);
    private final AtomicBoolean bootstrapped = new AtomicBoolean(true);

    @Value("${vorix.security.jwt.issuer:https://auth.vorix.internal}")
    private String expectedIssuer;

    @Value("${vorix.security.jwt.jwks-uri:http://localhost:8081/.well-known/jwks.json}")
    private String jwksUri;

    @Value("${vorix.security.jwt.max-stale-age-ms:900000}")
    private long maxStaleAgeMs;

    @Value("${vorix.security.jwt.unknown-kid-cooldown-ms:15000}")
    private long unknownKidCooldownMs;

    @Value("${vorix.security.revocation.root-public-keys-json:{}}")
    private String rootPublicKeysJson;

    @Value("${vorix.security.revocation.signed-manifest-jws:}")
    private String signedManifestJws;

    @Value("${vorix.security.revocation.static-revoked-kids:}")
    private String staticRevokedKids;

    @Value("${vorix.security.revocation.require-bootstrap:false}")
    private boolean requireBootstrap;

    public JwksJwtVerifier(JdbcClient jdbcClient) {
        this.jdbcClient = jdbcClient;
    }

    @PostConstruct
    void initialize() {
        if (staticRevokedKids != null && !staticRevokedKids.isBlank()) {
            Arrays.stream(staticRevokedKids.split(",")).map(kid -> kid.trim()).filter(s -> !s.isBlank()).forEach(revokedKids::add);
        }
        loadPersistedRevocationState();
        loadRootPublicKeys();
        boolean manifestOk = applySignedRevocationJws(signedManifestJws);
        bootstrapped.set(!requireBootstrap || manifestOk || highestRevocationSeq.get() > 0);
        tryRefreshJwks(true);
    }

    public void registerVerificationKeyForTest(String kid, RSAPublicKey publicKey) {
        jwksCache.put(kid, publicKey);
        lastJwksSuccess.set(Instant.now());
    }

    public void registerRevocationRootKeyForTest(String rootKid, RSAPublicKey publicKey) {
        revocationRootKeys.put(rootKid, publicKey);
    }

    public synchronized boolean applySignedRevocationJws(String jwsCompact) {
        if (jwsCompact == null || jwsCompact.isBlank() || revocationRootKeys.isEmpty()) {
            return false;
        }
        try {
            Jws<Claims> parsed = Jwts.parser()
                    .keyLocator(header -> {
                        Object kid = header.get("kid");
                        return kid == null ? null : revocationRootKeys.get(kid.toString());
                    })
                    .build()
                    .parseSignedClaims(jwsCompact);
            Claims claims = parsed.getPayload();
            Number seqNum = claims.get("revocationSeq", Number.class);
            if (seqNum == null || seqNum.longValue() < highestRevocationSeq.get()) {
                return false;
            }
            Object listObj = claims.get("revokedKids");
            if (listObj instanceof Collection<?> col) {
                for (Object item : col) {
                    if (item != null && !item.toString().isBlank()) {
                        revokedKids.add(item.toString().trim());
                    }
                }
            }
            long seq = seqNum.longValue();
            highestRevocationSeq.set(seq);
            bootstrapped.set(true);
            try {
                jdbcClient.sql("""
                                UPDATE jwt_revocation_state
                                SET highest_revocation_seq = :seq,
                                    revoked_kids = :kids,
                                    last_manifest_id = :manifestId,
                                    updated_at = NOW()
                                WHERE id = 1 AND highest_revocation_seq < :seq
                                """)
                        .param("seq", seq)
                        .param("kids", String.join(",", new TreeSet<>(revokedKids)))
                        .param("manifestId", claims.get("manifestId", String.class))
                        .update();
            } catch (Exception ignored) {
            }
            return true;
        } catch (Exception ex) {
            log.warn("Rejected invalid revocation manifest: {}", ex.getMessage());
            return false;
        }
    }

    public VorixJwtPrincipal verify(String token) {
        if (!bootstrapped.get()) {
            throw new SecurityException("JWT revocation state not bootstrapped; failing closed");
        }
        Instant lastOk = lastJwksSuccess.get();
        if (lastOk == null || Duration.between(lastOk, Instant.now()).toMillis() > maxStaleAgeMs) {
            tryRefreshJwks(false);
            lastOk = lastJwksSuccess.get();
            if (lastOk == null || Duration.between(lastOk, Instant.now()).toMillis() > maxStaleAgeMs) {
                throw new SecurityException("JWKS cache unavailable or stale; failing closed");
            }
        }
        try {
            Jws<Claims> jws = Jwts.parser()
                    .requireIssuer(expectedIssuer)
                    .clockSkewSeconds(30L)
                    .keyLocator(header -> {
                        if (!"RS256".equals(header.getAlgorithm())) {
                            throw new SecurityException("Unsupported JWT algorithm");
                        }
                        Object kidObj = header.get("kid");
                        if (kidObj == null || kidObj.toString().isBlank()) {
                            throw new SecurityException("Missing JWT kid");
                        }
                        String kid = kidObj.toString();
                        if (revokedKids.contains(kid)) {
                            throw new SecurityException("JWT signing key revoked: " + kid);
                        }
                        RSAPublicKey pub = jwksCache.get(kid);
                        if (pub == null) {
                            tryRateLimitedUnknownKidRefresh();
                            pub = jwksCache.get(kid);
                        }
                        if (pub == null) {
                            throw new SecurityException("Unknown JWT kid: " + kid);
                        }
                        return pub;
                    })
                    .build()
                    .parseSignedClaims(token);

            Claims claims = jws.getPayload();
            String tokenType = claims.get("token_type", String.class);
            if (tokenType == null || tokenType.isBlank()) {
                throw new SecurityException("Missing token_type claim");
            }
            Set<String> audiences = claims.getAudience() != null ? Set.copyOf(claims.getAudience()) : Set.of();
            String actorSub = null;
            Object actObj = claims.get("act");
            if (actObj instanceof Map<?, ?> actMap) {
                Object sub = actMap.get("sub");
                if (sub != null) {
                    actorSub = sub.toString();
                }
            }
            String scopeClaim = claims.get("scope", String.class);
            Set<String> scopes = (scopeClaim == null || scopeClaim.isBlank())
                    ? Set.of()
                    : Arrays.stream(scopeClaim.trim().split("\\s+")).collect(Collectors.toUnmodifiableSet());
            Set<String> roles = Set.of();
            Object rolesObj = claims.get("roles");
            if (rolesObj instanceof Collection<?> col) {
                roles = col.stream().filter(String.class::isInstance).map(String.class::cast).collect(Collectors.toUnmodifiableSet());
            }
            String kid = jws.getHeader().getKeyId();
            return new VorixJwtPrincipal(claims.getSubject(), tokenType, audiences, actorSub, scopes, roles, claims.getId(), kid);
        } catch (SecurityException ex) {
            throw ex;
        } catch (JwtException | IllegalArgumentException ex) {
            throw new SecurityException("JWT verification failed", ex);
        }
    }

    @Override
    public Health health() {
        return bootstrapped.get()
                ? Health.up().withDetail("highestRevocationSeq", highestRevocationSeq.get()).build()
                : Health.down().withDetail("revocationBootstrap", "NOT_READY").build();
    }

    private void tryRateLimitedUnknownKidRefresh() {
        long now = System.currentTimeMillis();
        long prev = lastUnknownKidRefreshMs.get();
        if (now - prev >= unknownKidCooldownMs && lastUnknownKidRefreshMs.compareAndSet(prev, now)) {
            tryRefreshJwks(false);
        }
    }

    private void tryRefreshJwks(boolean startup) {
        if (jwksUri == null || jwksUri.isBlank()) {
            return;
        }
        try {
            HttpRequest req = HttpRequest.newBuilder(URI.create(jwksUri)).timeout(Duration.ofSeconds(3)).GET().build();
            HttpResponse<String> resp = httpClient.send(req, HttpResponse.BodyHandlers.ofString());
            if (resp.statusCode() == 200) {
                JsonNode keys = objectMapper.readTree(resp.body()).path("keys");
                if (keys.isArray()) {
                    Map<String, RSAPublicKey> refreshed = new HashMap<>();
                    for (JsonNode node : keys) {
                        if ("RSA".equals(node.path("kty").asText())) {
                            String kid = node.path("kid").asText();
                            BigInteger n = new BigInteger(1, Base64.getUrlDecoder().decode(node.path("n").asText()));
                            BigInteger e = new BigInteger(1, Base64.getUrlDecoder().decode(node.path("e").asText()));
                            RSAPublicKey pub = (RSAPublicKey) KeyFactory.getInstance("RSA")
                                    .generatePublic(new RSAPublicKeySpec(n, e));
                            refreshed.put(kid, pub);
                        }
                    }
                    if (!refreshed.isEmpty()) {
                        jwksCache.clear();
                        jwksCache.putAll(refreshed);
                        lastJwksSuccess.set(Instant.now());
                    }
                }
            }
        } catch (Exception ex) {
            if (!startup) {
                log.warn("JWKS refresh failed: {}", ex.getMessage());
            }
        }
    }

    private void loadPersistedRevocationState() {
        try {
            jdbcClient.sql("SELECT highest_revocation_seq, revoked_kids FROM jwt_revocation_state WHERE id = 1")
                    .query((rs, rowNum) -> {
                        highestRevocationSeq.set(rs.getLong("highest_revocation_seq"));
                        String kids = rs.getString("revoked_kids");
                        if (kids != null && !kids.isBlank()) {
                            Arrays.stream(kids.split(",")).map(kid -> kid.trim()).filter(s -> !s.isBlank()).forEach(revokedKids::add);
                        }
                        return null;
                    })
                    .list();
        } catch (Exception ignored) {
        }
    }

    private void loadRootPublicKeys() {
        if (rootPublicKeysJson == null || rootPublicKeysJson.isBlank()) {
            return;
        }
        try {
            Map<String, String> parsed = objectMapper.readValue(rootPublicKeysJson, new TypeReference<>() {});
            for (Map.Entry<String, String> entry : parsed.entrySet()) {
                String body = entry.getValue().replace("\\n", "\n")
                        .replace("-----BEGIN PUBLIC KEY-----", "")
                        .replace("-----END PUBLIC KEY-----", "")
                        .replaceAll("\\s+", "");
                byte[] der = Base64.getDecoder().decode(body);
                revocationRootKeys.put(entry.getKey(),
                        (RSAPublicKey) KeyFactory.getInstance("RSA").generatePublic(new X509EncodedKeySpec(der)));
            }
        } catch (Exception ex) {
            log.error("Failed to load revocation root public keys: {}", ex.getMessage());
        }
    }
}
