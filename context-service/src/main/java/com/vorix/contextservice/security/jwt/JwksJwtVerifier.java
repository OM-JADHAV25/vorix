package com.vorix.contextservice.security.jwt;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.vorix.contextservice.config.ContextSecurityProperties;
import com.vorix.contextservice.exception.VorixProblemException;
import io.jsonwebtoken.Claims;
import io.jsonwebtoken.ExpiredJwtException;
import io.jsonwebtoken.Jws;
import io.jsonwebtoken.JwsHeader;
import io.jsonwebtoken.JwtException;
import io.jsonwebtoken.Jwts;
import io.jsonwebtoken.PrematureJwtException;
import jakarta.annotation.PostConstruct;
import jakarta.annotation.PreDestroy;
import lombok.extern.slf4j.Slf4j;
import org.springframework.http.HttpStatus;
import org.springframework.stereotype.Service;

import java.math.BigInteger;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.security.KeyFactory;
import java.security.interfaces.RSAPublicKey;
import java.security.spec.RSAPublicKeySpec;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.util.Arrays;
import java.util.Base64;
import java.util.Collection;
import java.util.Date;
import java.util.HashMap;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;
import java.util.concurrent.locks.ReentrantLock;
import java.util.stream.Collectors;

/**
 * Strict RS256 / JWKS JWT verifier for Context Service (C2).
 *
 * Enforces:
 * - Explicit RS256 algorithm (rejects none, HS256, and all other algorithms).
 * - Issuer, 30s clock skew, exp, nbf, required kid/jti/sub/aud/token_type.
 * - Independent emergency signing-key revocation enforcement (fail-closed if unbootstrapped).
 * - 5-minute non-blocking background JWKS refresh, 15s unknown-kid refresh cooldown, 15m max stale age.
 * - Dual-key rotation overlap support.
 */
@Slf4j
@Service
public class JwksJwtVerifier {

    private static final Set<String> ALLOWED_TOKEN_TYPES = Set.of("ACCESS", "SERVICE", "DELEGATED");

    private final ContextSecurityProperties securityProperties;
    private final RevocationStateService revocationStateService;
    private final ObjectMapper objectMapper;
    private final Clock clock;
    private final HttpClient httpClient;

    private final AtomicReference<Map<String, RSAPublicKey>> jwksCache = new AtomicReference<>(Map.of());
    private final AtomicReference<Instant> lastJwksSuccess = new AtomicReference<>(null);
    private final AtomicLong lastUnknownKidRefreshMs = new AtomicLong(Long.MIN_VALUE / 2);
    private final ReentrantLock refreshLock = new ReentrantLock();

    private ScheduledExecutorService refreshScheduler;

    public JwksJwtVerifier(
            ContextSecurityProperties securityProperties,
            RevocationStateService revocationStateService,
            ObjectMapper objectMapper,
            Clock clock
    ) {
        this.securityProperties = securityProperties;
        this.revocationStateService = revocationStateService;
        this.objectMapper = objectMapper;
        this.clock = clock;
        this.httpClient = HttpClient.newBuilder()
                .connectTimeout(securityProperties.getJwt().getConnectTimeout())
                .build();
    }

    @PostConstruct
    void startBackgroundRefresh() {
        tryRefreshJwks(true);
        long intervalMs = Math.max(10_000L, securityProperties.getJwt().getRefreshInterval().toMillis());
        this.refreshScheduler = Executors.newSingleThreadScheduledExecutor(r -> {
            Thread t = new Thread(r, "context-jwks-refresh");
            t.setDaemon(true);
            return t;
        });
        this.refreshScheduler.scheduleAtFixedRate(
                () -> tryRefreshJwks(false),
                intervalMs,
                intervalMs,
                TimeUnit.MILLISECONDS
        );
    }

    @PreDestroy
    void stopBackgroundRefresh() {
        if (refreshScheduler != null) {
            refreshScheduler.shutdownNow();
        }
    }

    public VorixJwtPrincipal verify(String token) {
        if (!revocationStateService.isVerificationAllowed()) {
            throw VorixProblemException.revocationBootstrapUnavailable();
        }
        if (token == null || token.isBlank()) {
            throw VorixProblemException.invalidToken("Bearer authentication token is required.");
        }
        String trimmed = token.trim();
        String[] segments = trimmed.split("\\.", -1);
        if (segments.length != 3 || segments[0].isBlank() || segments[1].isBlank() || segments[2].isBlank()) {
            throw VorixProblemException.invalidToken("Malformed JWT structure.");
        }

        ensureFreshJwksAvailable();

        long clockSkewSeconds = Math.min(30L, Math.max(0L, securityProperties.getJwt().getClockSkew().toSeconds()));
        try {
            Jws<Claims> jws = Jwts.parser()
                    .clock(() -> Date.from(clock.instant()))
                    .requireIssuer(securityProperties.getJwt().getIssuer())
                    .clockSkewSeconds(clockSkewSeconds)
                    .keyLocator(header -> {
                        if (!(header instanceof JwsHeader jwsHeader) || !"RS256".equals(jwsHeader.getAlgorithm())) {
                            throw VorixProblemException.invalidToken("Unsupported JWT signing algorithm.");
                        }
                        String kid = jwsHeader.getKeyId();
                        if (kid == null || kid.isBlank()) {
                            throw VorixProblemException.invalidToken("Missing JWT key identifier.");
                        }
                        if (revocationStateService.isRevoked(kid)) {
                            throw VorixProblemException.signingKeyRevoked();
                        }
                        RSAPublicKey key = jwksCache.get().get(kid);
                        if (key == null) {
                            tryRateLimitedUnknownKidRefresh();
                            if (revocationStateService.isRevoked(kid)) {
                                throw VorixProblemException.signingKeyRevoked();
                            }
                            key = jwksCache.get().get(kid);
                        }
                        if (key == null) {
                            throw VorixProblemException.invalidToken("Unable to verify token signing key.");
                        }
                        return key;
                    })
                    .build()
                    .parseSignedClaims(trimmed);

            return extractAndValidatePrincipal(jws, trimmed);
        } catch (VorixProblemException ex) {
            throw ex;
        } catch (ExpiredJwtException ex) {
            throw VorixProblemException.tokenExpired();
        } catch (PrematureJwtException ex) {
            throw VorixProblemException.invalidToken("Authentication token is not yet valid.");
        } catch (JwtException | IllegalArgumentException ex) {
            throw VorixProblemException.invalidToken("Authentication token verification failed.");
        }
    }

    private VorixJwtPrincipal extractAndValidatePrincipal(Jws<Claims> jws, String rawToken) {
        Claims claims = jws.getPayload();
        String subject = claims.getSubject();
        if (subject == null || subject.isBlank()) {
            throw VorixProblemException.invalidToken("Missing JWT subject.");
        }
        String jti = claims.getId();
        if (jti == null || jti.isBlank()) {
            throw VorixProblemException.invalidToken("Missing JWT identifier (jti).");
        }
        Date exp = claims.getExpiration();
        if (exp == null) {
            throw VorixProblemException.invalidToken("Missing JWT expiration.");
        }
        Set<String> audiences = claims.getAudience() != null ? Set.copyOf(claims.getAudience()) : Set.of();
        if (audiences.isEmpty()) {
            throw VorixProblemException.invalidToken("Missing JWT audience.");
        }
        String tokenType = claims.get("token_type", String.class);
        if (tokenType == null || !ALLOWED_TOKEN_TYPES.contains(tokenType)) {
            throw VorixProblemException.invalidToken("Unsupported or missing token_type.");
        }

        String actorSub = null;
        Object actObj = claims.get("act");
        if (actObj != null) {
            if (!(actObj instanceof Map<?, ?> actMap) || actMap.get("sub") == null
                    || actMap.get("sub").toString().isBlank()) {
                throw VorixProblemException.invalidToken("Malformed actor (act) claim.");
            }
            actorSub = actMap.get("sub").toString().trim();
        }

        if ("ACCESS".equals(tokenType)) {
            requireUuidSubject(subject);
            if (actorSub != null) {
                throw VorixProblemException.invalidToken("ACCESS token must not carry an actor claim.");
            }
        } else if ("DELEGATED".equals(tokenType)) {
            requireUuidSubject(subject);
            if (actorSub == null || actorSub.isBlank()) {
                throw VorixProblemException.invalidToken("DELEGATED token requires act.sub.");
            }
        } else if ("SERVICE".equals(tokenType)) {
            if (actorSub != null) {
                throw VorixProblemException.invalidToken("SERVICE token must not carry an actor claim.");
            }
        }

        String scopeClaim = claims.get("scope", String.class);
        Set<String> scopes = (scopeClaim == null || scopeClaim.isBlank())
                ? Set.of()
                : Arrays.stream(scopeClaim.trim().split("\\s+"))
                        .filter(s -> !s.isBlank())
                        .collect(Collectors.toUnmodifiableSet());

        Set<String> roles = Set.of();
        Object rolesObj = claims.get("roles");
        if (rolesObj instanceof Collection<?> col) {
            roles = col.stream()
                    .filter(String.class::isInstance)
                    .map(String.class::cast)
                    .filter(s -> !s.isBlank())
                    .collect(Collectors.toUnmodifiableSet());
        }

        Instant issuedAt = claims.getIssuedAt() != null ? claims.getIssuedAt().toInstant() : null;
        return new VorixJwtPrincipal(
                subject.trim(),
                actorSub,
                tokenType,
                audiences,
                scopes,
                roles,
                jti.trim(),
                jws.getHeader().getKeyId(),
                issuedAt,
                exp.toInstant(),
                rawToken
        );
    }

    private static void requireUuidSubject(String subject) {
        try {
            UUID.fromString(subject.trim());
        } catch (IllegalArgumentException ex) {
            throw VorixProblemException.invalidToken("User token subject must be a valid UUID.");
        }
    }

    private void ensureFreshJwksAvailable() {
        Instant now = clock.instant();
        Instant lastOk = lastJwksSuccess.get();
        long maxStaleMs = securityProperties.getJwt().getMaxStaleAge().toMillis();

        if (lastOk == null || jwksCache.get().isEmpty() || Duration.between(lastOk, now).toMillis() > maxStaleMs) {
            tryRefreshJwks(false);
            lastOk = lastJwksSuccess.get();
            if (lastOk == null || jwksCache.get().isEmpty()
                    || Duration.between(lastOk, clock.instant()).toMillis() > maxStaleMs) {
                throw new VorixProblemException(
                        HttpStatus.SERVICE_UNAVAILABLE,
                        "AUTHORIZATION_DEPENDENCY_UNAVAILABLE",
                        "Service Unavailable",
                        "Authentication key authority is unavailable or stale; failing closed."
                );
            }
        }
    }

    private void tryRateLimitedUnknownKidRefresh() {
        long cooldownMs = securityProperties.getJwt().getUnknownKidCooldown().toMillis();
        long nowMs = clock.millis();
        if (nowMs - lastUnknownKidRefreshMs.get() < cooldownMs) {
            return;
        }
        refreshLock.lock();
        try {
            nowMs = clock.millis();
            if (nowMs - lastUnknownKidRefreshMs.get() >= cooldownMs) {
                lastUnknownKidRefreshMs.set(nowMs);
                tryRefreshJwksInternal(false);
            }
        } finally {
            refreshLock.unlock();
        }
    }

    public boolean tryRefreshJwks(boolean startup) {
        refreshLock.lock();
        try {
            return tryRefreshJwksInternal(startup);
        } finally {
            refreshLock.unlock();
        }
    }

    private boolean tryRefreshJwksInternal(boolean startup) {
        String jwksUri = securityProperties.getJwt().getJwksUri();
        if (jwksUri == null || jwksUri.isBlank()) {
            return false;
        }
        try {
            HttpRequest req = HttpRequest.newBuilder(URI.create(jwksUri.trim()))
                    .timeout(securityProperties.getJwt().getReadTimeout())
                    .header("Accept", "application/json")
                    .GET()
                    .build();
            HttpResponse<String> resp = httpClient.send(req, HttpResponse.BodyHandlers.ofString());
            if (resp.statusCode() != 200 || resp.body() == null || resp.body().isBlank()) {
                if (!startup) {
                    log.warn("JWKS refresh failed with HTTP status={}.", resp.statusCode());
                }
                return false;
            }
            Map<String, RSAPublicKey> refreshed = parseJwksDocument(resp.body());
            if (refreshed.isEmpty()) {
                log.warn("JWKS refresh returned zero valid RSA verification keys; preserving existing cache until stale deadline.");
                return false;
            }
            revocationStateService.assertDisjointFromJwksKeys(refreshed);
            jwksCache.set(Map.copyOf(refreshed));
            lastJwksSuccess.set(clock.instant());
            return true;
        } catch (IllegalStateException ex) {
            log.error("Security violation during JWKS refresh: {}", ex.getMessage());
            return false;
        } catch (Exception ex) {
            if (!startup) {
                log.warn("JWKS refresh failed: {}", ex.getClass().getSimpleName());
            }
            return false;
        }
    }

    private Map<String, RSAPublicKey> parseJwksDocument(String json) throws Exception {
        JsonNode root = objectMapper.readTree(json);
        JsonNode keys = root.path("keys");
        if (!keys.isArray()) {
            throw new IllegalArgumentException("JWKS document missing keys array");
        }
        Map<String, RSAPublicKey> parsed = new HashMap<>();
        KeyFactory rsaFactory = KeyFactory.getInstance("RSA");
        for (JsonNode node : keys) {
            if (!"RSA".equals(node.path("kty").asText())) {
                continue;
            }
            String alg = node.path("alg").asText("");
            if (!alg.isBlank() && !"RS256".equals(alg)) {
                continue;
            }
            String use = node.path("use").asText("");
            if (!use.isBlank() && !"sig".equals(use)) {
                continue;
            }
            String kid = node.path("kid").asText("").trim();
            String nStr = node.path("n").asText("").trim();
            String eStr = node.path("e").asText("").trim();
            if (kid.isBlank() || nStr.isBlank() || eStr.isBlank()) {
                continue;
            }
            if (revocationStateService.isRevoked(kid)) {
                continue;
            }
            BigInteger modulus = new BigInteger(1, Base64.getUrlDecoder().decode(nStr));
            BigInteger exponent = new BigInteger(1, Base64.getUrlDecoder().decode(eStr));
            if (modulus.bitLength() < 2048) {
                log.warn("Skipping weak RSA JWK (< 2048 bits).");
                continue;
            }
            RSAPublicKey pub = (RSAPublicKey) rsaFactory.generatePublic(new RSAPublicKeySpec(modulus, exponent));
            parsed.put(kid, pub);
        }
        return parsed;
    }

    public boolean isJwksLoaded() {
        return lastJwksSuccess.get() != null && !jwksCache.get().isEmpty();
    }

    public boolean isJwksStale() {
        Instant lastOk = lastJwksSuccess.get();
        if (lastOk == null) {
            return true;
        }
        return Duration.between(lastOk, clock.instant()).toMillis() > securityProperties.getJwt().getMaxStaleAge().toMillis();
    }

    public int getCachedKeyCount() {
        return jwksCache.get().size();
    }

    public void registerVerificationKeyForTest(String kid, RSAPublicKey publicKey) {
        Map<String, RSAPublicKey> next = new HashMap<>(jwksCache.get());
        next.put(kid, publicKey);
        jwksCache.set(Map.copyOf(next));
        lastJwksSuccess.set(clock.instant());
    }
}
