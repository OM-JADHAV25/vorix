package com.vorix.gatewayservice.security.jwt.impl;

import tools.jackson.core.type.TypeReference;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.ObjectMapper;
import com.vorix.gatewayservice.security.jwt.JwtProperties;
import com.vorix.gatewayservice.security.jwt.JwtService;
import com.vorix.gatewayservice.security.jwt.JwtTokenType;
import com.vorix.gatewayservice.security.jwt.exception.InvalidJwtTokenException;
import io.jsonwebtoken.Claims;
import io.jsonwebtoken.Jws;
import io.jsonwebtoken.JwtException;
import io.jsonwebtoken.Jwts;
import jakarta.annotation.PostConstruct;
import lombok.extern.slf4j.Slf4j;
import org.springframework.beans.factory.annotation.Value;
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
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;
import java.util.stream.Collectors;

@Slf4j
@Service
public class JwtServiceImpl implements JwtService {

    private final JwtProperties jwtProperties;
    private final ObjectMapper objectMapper = new ObjectMapper();
    private final HttpClient httpClient = HttpClient.newBuilder()
            .connectTimeout(Duration.ofSeconds(3))
            .build();

    private final Map<String, RSAPublicKey> jwksCache = new ConcurrentHashMap<>();
    private final AtomicReference<Instant> lastJwksSuccess = new AtomicReference<>(null);
    private final AtomicLong lastUnknownKidRefreshMs = new AtomicLong(0L);

    private final Map<String, RSAPublicKey> revocationRootKeys = new ConcurrentHashMap<>();
    private final Set<String> revokedKids = ConcurrentHashMap.newKeySet();
    private final AtomicLong highestRevocationSeq = new AtomicLong(0L);

    @Value("${vorix.security.revocation.root-public-keys-json:{}}")
    private String rootPublicKeysJson;

    @Value("${vorix.security.revocation.signed-manifest-jws:}")
    private String signedManifestJws;

    @Value("${vorix.security.revocation.static-revoked-kids:}")
    private String staticRevokedKids;

    public JwtServiceImpl(JwtProperties jwtProperties) {
        this.jwtProperties = jwtProperties;
    }

    @PostConstruct
    void initialize() {
        if (staticRevokedKids != null && !staticRevokedKids.isBlank()) {
            Arrays.stream(staticRevokedKids.split(","))
                    .map(kid -> kid.trim())
                    .filter(s -> !s.isBlank())
                    .forEach(revokedKids::add);
        }
        loadRevocationRootKeys();
        if (signedManifestJws != null && !signedManifestJws.isBlank()) {
            applySignedRevocationJws(signedManifestJws);
        }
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
            highestRevocationSeq.set(seqNum.longValue());
            return true;
        } catch (Exception ex) {
            log.warn("Rejected invalid revocation manifest in gateway: {}", ex.getMessage());
            return false;
        }
    }

    @Override
    public Claims extractAllClaims(String token) {
        Instant lastOk = lastJwksSuccess.get();
        if (lastOk == null || Duration.between(lastOk, Instant.now()).toMillis() > jwtProperties.effectiveMaxStaleAgeMs()) {
            tryRefreshJwks(false);
            lastOk = lastJwksSuccess.get();
            if (lastOk == null || Duration.between(lastOk, Instant.now()).toMillis() > jwtProperties.effectiveMaxStaleAgeMs()) {
                throw new InvalidJwtTokenException("JWKS cache unavailable or exceeded max stale age; failing closed");
            }
        }
        try {
            Jws<Claims> jws = Jwts.parser()
                    .requireIssuer(jwtProperties.effectiveIssuer())
                    .clockSkewSeconds(jwtProperties.effectiveClockSkewSeconds())
                    .keyLocator(header -> {
                        if (!"RS256".equals(header.getAlgorithm())) {
                            throw new InvalidJwtTokenException("Unsupported JWT algorithm");
                        }
                        Object kidObj = header.get("kid");
                        if (kidObj == null || kidObj.toString().isBlank()) {
                            throw new InvalidJwtTokenException("Missing kid header");
                        }
                        String kid = kidObj.toString();
                        if (revokedKids.contains(kid)) {
                            throw new InvalidJwtTokenException("Signing key has been revoked");
                        }
                        RSAPublicKey key = jwksCache.get(kid);
                        if (key == null) {
                            tryRateLimitedUnknownKidRefresh();
                            key = jwksCache.get(kid);
                        }
                        if (key == null) {
                            throw new InvalidJwtTokenException("Unknown JWT kid: " + kid);
                        }
                        return key;
                    })
                    .build()
                    .parseSignedClaims(token);

            Claims claims = jws.getPayload();
            if (claims.getAudience() == null || !claims.getAudience().contains(jwtProperties.effectiveAudience())) {
                throw new InvalidJwtTokenException("Invalid JWT audience");
            }
            return claims;
        } catch (InvalidJwtTokenException ex) {
            throw ex;
        } catch (JwtException | IllegalArgumentException ex) {
            throw new InvalidJwtTokenException("Invalid JWT token", ex);
        }
    }

    @Override
    public UUID extractUserId(String token) {
        try {
            return UUID.fromString(extractAllClaims(token).getSubject());
        } catch (Exception ex) {
            throw new InvalidJwtTokenException("Invalid user identifier in JWT", ex);
        }
    }

    @Override
    public String extractEmail(String token) {
        return extractAllClaims(token).get("email", String.class);
    }

    @Override
    public JwtTokenType extractTokenType(String token) {
        String tokenType = extractAllClaims(token).get("token_type", String.class);
        try {
            return JwtTokenType.valueOf(tokenType);
        } catch (Exception ex) {
            throw new InvalidJwtTokenException("Invalid token_type claim", ex);
        }
    }

    @Override
    public boolean isTokenValid(String token) {
        try {
            extractAllClaims(token);
            return true;
        } catch (RuntimeException ex) {
            return false;
        }
    }

    @Override
    public Set<String> extractRoles(String token) {
        Object roles = extractAllClaims(token).get("roles");
        if (roles == null) {
            return Set.of();
        }
        if (!(roles instanceof Collection<?> col)) {
            throw new InvalidJwtTokenException("Invalid roles claim");
        }
        return col.stream()
                .filter(String.class::isInstance)
                .map(String.class::cast)
                .collect(Collectors.toUnmodifiableSet());
    }

    private void tryRateLimitedUnknownKidRefresh() {
        long now = System.currentTimeMillis();
        long prev = lastUnknownKidRefreshMs.get();
        if (now - prev >= jwtProperties.effectiveUnknownKidCooldownMs()
                && lastUnknownKidRefreshMs.compareAndSet(prev, now)) {
            tryRefreshJwks(false);
        }
    }

    private void tryRefreshJwks(boolean startup) {
        String uri = jwtProperties.jwksUri();
        if (uri == null || uri.isBlank()) {
            return;
        }
        try {
            HttpRequest req = HttpRequest.newBuilder(URI.create(uri))
                    .timeout(Duration.ofSeconds(3))
                    .GET()
                    .build();
            HttpResponse<String> resp = httpClient.send(req, HttpResponse.BodyHandlers.ofString());
            if (resp.statusCode() == 200) {
                JsonNode root = objectMapper.readTree(resp.body());
                JsonNode keys = root.path("keys");
                if (keys.isArray()) {
                    Map<String, RSAPublicKey> refreshed = new HashMap<>();
                    for (JsonNode node : keys) {
                        if ("RSA".equals(node.path("kty").asString(""))) {
                            String kid = node.path("kid").asString("");
                            BigInteger n = new BigInteger(1, Base64.getUrlDecoder().decode(node.path("n").asString("")));
                            BigInteger e = new BigInteger(1, Base64.getUrlDecoder().decode(node.path("e").asString("")));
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
            if (startup) {
                log.debug("Initial JWKS fetch deferred (auth-service not reachable yet): {}", ex.getMessage());
            } else {
                log.warn("JWKS refresh failed: {}", ex.getMessage());
            }
        }
    }

    private void loadRevocationRootKeys() {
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
                RSAPublicKey pub = (RSAPublicKey) KeyFactory.getInstance("RSA").generatePublic(new X509EncodedKeySpec(der));
                revocationRootKeys.put(entry.getKey(), pub);
            }
        } catch (Exception ex) {
            log.error("Failed to load revocation root public keys in gateway: {}", ex.getMessage());
        }
    }
}
