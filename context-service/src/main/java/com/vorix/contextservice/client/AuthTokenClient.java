package com.vorix.contextservice.client;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.vorix.contextservice.config.ContextSecurityProperties;
import com.vorix.contextservice.exception.AuthorizationDependencyUnavailableException;
import com.vorix.contextservice.exception.VorixProblemException;
import com.vorix.contextservice.security.correlation.CorrelationIdFilter;
import com.vorix.contextservice.security.jwt.VorixJwtPrincipal;
import lombok.extern.slf4j.Slf4j;
import org.slf4j.MDC;
import org.springframework.http.HttpHeaders;
import org.springframework.http.MediaType;
import org.springframework.http.client.JdkClientHttpRequestFactory;
import org.springframework.stereotype.Service;
import org.springframework.web.client.RestClient;

import java.net.http.HttpClient;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.util.Base64;
import java.util.HexFormat;
import java.util.Map;
import java.util.Set;
import java.util.TreeSet;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.locks.ReentrantLock;

/**
 * Outbound Auth Service token client implementing CB01 OAuth2 client_credentials (SERVICE JWT)
 * and RFC 8693 Token Exchange (ACCESS -> DELEGATED JWT).
 *
 * Cache policy:
 * - SERVICE tokens: in-memory only, refreshed at 80% of actual TTL with per-key single-flight locking.
 * - DELEGATED tokens: in-memory only, keyed by sha256(subject_jti)|clientId|audience|sortedScopes,
 *   strictly capped at <= 45 seconds (and never exceeding 80% TTL or subject token expiry).
 * - Never persists tokens or logs client secrets / bearer tokens.
 */
@Slf4j
@Service
public class AuthTokenClient {

    public static final String GRANT_CLIENT_CREDENTIALS = "client_credentials";
    public static final String GRANT_TOKEN_EXCHANGE = "urn:ietf:params:oauth:grant-type:token-exchange";
    public static final String SUBJECT_TOKEN_TYPE_ACCESS = "urn:ietf:params:oauth:token-type:access_token";
    public static final long MAX_DELEGATED_CACHE_SECONDS = 45L;
    private static final int MAX_DELEGATED_CACHE_ENTRIES = 4096;

    private record CachedToken(String token, Instant refreshAfter) {
        boolean isValid(Instant now) {
            return now.isBefore(refreshAfter);
        }

        @Override
        public String toString() {
            return "CachedToken[token=[REDACTED], refreshAfter=" + refreshAfter + "]";
        }
    }

    private final ContextSecurityProperties securityProperties;
    private final Clock clock;
    private final ObjectMapper objectMapper;
    private final RestClient restClient;

    private final Map<String, CachedToken> serviceTokenCache = new ConcurrentHashMap<>();
    private final Map<String, CachedToken> delegatedTokenCache = new ConcurrentHashMap<>();
    private final Map<String, ReentrantLock> keyLocks = new ConcurrentHashMap<>();

    public AuthTokenClient(ContextSecurityProperties securityProperties, Clock clock) {
        this.securityProperties = securityProperties;
        this.clock = clock;
        this.objectMapper = new ObjectMapper();
        HttpClient jdkClient = HttpClient.newBuilder()
                .connectTimeout(securityProperties.getAuthClient().getConnectTimeout())
                .build();
        JdkClientHttpRequestFactory requestFactory = new JdkClientHttpRequestFactory(jdkClient);
        requestFactory.setReadTimeout(securityProperties.getAuthClient().getReadTimeout());
        this.restClient = RestClient.builder().requestFactory(requestFactory).build();
    }

    public String getServiceToken(String targetAudience, Set<String> scopes) {
        if (targetAudience == null || targetAudience.isBlank()) {
            throw new IllegalArgumentException("targetAudience must not be blank");
        }
        if (scopes == null || scopes.isEmpty()) {
            throw new IllegalArgumentException("scopes must not be empty");
        }
        String clientId = requireConfiguredClientId();
        String clientSecret = requireConfiguredClientSecret();
        String audience = targetAudience.trim();
        String sortedScopes = String.join(" ", new TreeSet<>(scopes));
        String cacheKey = clientId + "|" + audience + "|" + sortedScopes;

        CachedToken existing = serviceTokenCache.get(cacheKey);
        Instant now = clock.instant();
        if (existing != null && existing.isValid(now)) {
            return existing.token();
        }

        ReentrantLock lock = keyLocks.computeIfAbsent(cacheKey, k -> new ReentrantLock());
        lock.lock();
        try {
            now = clock.instant();
            existing = serviceTokenCache.get(cacheKey);
            if (existing != null && existing.isValid(now)) {
                return existing.token();
            }

            Map<String, Object> body = Map.of(
                    "grantType", GRANT_CLIENT_CREDENTIALS,
                    "clientId", clientId,
                    "clientSecret", clientSecret,
                    "audience", audience,
                    "scope", sortedScopes
            );
            JsonNode response = postAuthEndpoint("/internal/v1/auth/service-token", clientId, clientSecret, body);
            String token = extractValidatedJwt(response, "service-token");
            long expiresInSeconds = extractPositiveExpiresIn(response, "service-token");

            long cacheMillis = Math.max(1_000L, (long) (expiresInSeconds * 1000L * 0.80));
            serviceTokenCache.put(cacheKey, new CachedToken(token, clock.instant().plusMillis(cacheMillis)));
            return token;
        } finally {
            lock.unlock();
        }
    }

    public String exchangeForDelegatedToken(
            VorixJwtPrincipal subjectPrincipal,
            String targetAudience,
            Set<String> scopes
    ) {
        if (subjectPrincipal == null || !subjectPrincipal.isAccessToken()) {
            throw VorixProblemException.invalidCaller(
                    "RFC 8693 token exchange requires a verified user ACCESS token; DELEGATED/SERVICE chaining is forbidden."
            );
        }
        if (subjectPrincipal.rawToken() == null || subjectPrincipal.rawToken().isBlank()
                || subjectPrincipal.jti() == null || subjectPrincipal.jti().isBlank()) {
            throw VorixProblemException.invalidToken("Subject ACCESS token missing required exchange material.");
        }
        if (targetAudience == null || targetAudience.isBlank() || scopes == null || scopes.isEmpty()) {
            throw new IllegalArgumentException("targetAudience and scopes are required for token exchange");
        }

        String clientId = requireConfiguredClientId();
        String clientSecret = requireConfiguredClientSecret();
        String audience = targetAudience.trim();
        String sortedScopes = String.join(" ", new TreeSet<>(scopes));
        String cacheKey = sha256Hex(subjectPrincipal.jti()) + "|" + clientId + "|" + audience + "|" + sortedScopes;

        CachedToken existing = delegatedTokenCache.get(cacheKey);
        Instant now = clock.instant();
        if (existing != null && existing.isValid(now)) {
            return existing.token();
        }

        ReentrantLock lock = keyLocks.computeIfAbsent(cacheKey, k -> new ReentrantLock());
        lock.lock();
        try {
            now = clock.instant();
            existing = delegatedTokenCache.get(cacheKey);
            if (existing != null && existing.isValid(now)) {
                return existing.token();
            }

            Map<String, Object> body = Map.of(
                    "grantType", GRANT_TOKEN_EXCHANGE,
                    "clientId", clientId,
                    "clientSecret", clientSecret,
                    "subjectToken", subjectPrincipal.rawToken(),
                    "subjectTokenType", SUBJECT_TOKEN_TYPE_ACCESS,
                    "audience", audience,
                    "scope", sortedScopes
            );
            JsonNode response = postAuthEndpoint("/internal/v1/auth/token-exchange", clientId, clientSecret, body);
            String delegatedToken = extractValidatedJwt(response, "token-exchange");
            long expiresInSeconds = extractPositiveExpiresIn(response, "token-exchange");

            long eightyPercentMillis = (long) (expiresInSeconds * 1000L * 0.80);
            long capMillis = Math.min(MAX_DELEGATED_CACHE_SECONDS * 1000L, eightyPercentMillis);
            if (subjectPrincipal.expiresAt() != null) {
                long remainingSubjectMillis = Duration.between(clock.instant(), subjectPrincipal.expiresAt()).toMillis();
                capMillis = Math.min(capMillis, remainingSubjectMillis);
            }
            if (capMillis > 0L) {
                evictExpiredDelegatedTokensIfNeeded(clock.instant());
                delegatedTokenCache.put(cacheKey, new CachedToken(delegatedToken, clock.instant().plusMillis(capMillis)));
            }
            return delegatedToken;
        } finally {
            lock.unlock();
        }
    }

    private JsonNode postAuthEndpoint(
            String path,
            String clientId,
            String clientSecret,
            Map<String, Object> body
    ) {
        String baseUrl = securityProperties.getAuthClient().getBaseUrl();
        String basicAuth = "Basic " + Base64.getEncoder()
                .encodeToString((clientId + ":" + clientSecret).getBytes(StandardCharsets.UTF_8));
        try {
            RestClient.RequestBodySpec spec = restClient.post()
                    .uri(baseUrl + path)
                    .header(HttpHeaders.AUTHORIZATION, basicAuth)
                    .contentType(MediaType.APPLICATION_JSON)
                    .accept(MediaType.APPLICATION_JSON);

            String correlationId = MDC.get(CorrelationIdFilter.MDC_KEY);
            if (CorrelationIdFilter.isValid(correlationId)) {
                spec = spec.header(CorrelationIdFilter.CORRELATION_HEADER, correlationId);
            }

            String rawRequestJson = objectMapper.writeValueAsString(body);
            String rawResponseJson = spec.body(rawRequestJson).retrieve().body(String.class);
            if (rawResponseJson == null || rawResponseJson.isBlank()) {
                throw new AuthorizationDependencyUnavailableException("Auth service returned empty response for " + path);
            }
            JsonNode resp = objectMapper.readTree(rawResponseJson);
            if (resp == null || !resp.isObject()) {
                throw new AuthorizationDependencyUnavailableException("Auth service returned non-object response for " + path);
            }
            return resp;
        } catch (AuthorizationDependencyUnavailableException ex) {
            throw ex;
        } catch (Exception ex) {
            log.warn("Auth service request failed for path={} errorType={}", path, ex.getClass().getSimpleName());
            throw new AuthorizationDependencyUnavailableException("Auth service unavailable for " + path);
        }
    }

    private static String extractValidatedJwt(JsonNode resp, String operation) {
        JsonNode node = resp.get("accessToken");
        if (node == null || !node.isTextual()) {
            throw new AuthorizationDependencyUnavailableException("Auth service missing accessToken for " + operation);
        }
        String token = node.asText().trim();
        String[] segments = token.split("\\.", -1);
        if (segments.length != 3 || segments[0].isBlank() || segments[1].isBlank() || segments[2].isBlank()) {
            throw new AuthorizationDependencyUnavailableException("Auth service returned malformed JWT for " + operation);
        }
        return token;
    }

    private static long extractPositiveExpiresIn(JsonNode resp, String operation) {
        JsonNode node = resp.get("expiresIn");
        if (node == null || !node.isNumber()) {
            throw new AuthorizationDependencyUnavailableException("Auth service missing expiresIn for " + operation);
        }
        long expiresIn = node.asLong(-1L);
        if (expiresIn <= 0L) {
            throw new AuthorizationDependencyUnavailableException("Auth service returned non-positive expiresIn for " + operation);
        }
        return expiresIn;
    }

    private String requireConfiguredClientId() {
        String id = securityProperties.getAuthClient().getClientId();
        if (id == null || id.isBlank()) {
            throw new AuthorizationDependencyUnavailableException("Context service OAuth clientId is not configured");
        }
        return id.trim();
    }

    private String requireConfiguredClientSecret() {
        String secret = securityProperties.getAuthClient().getClientSecret();
        if (secret == null || secret.isBlank()) {
            throw new AuthorizationDependencyUnavailableException("Context service OAuth clientSecret is not configured");
        }
        return secret;
    }

    private void evictExpiredDelegatedTokensIfNeeded(Instant now) {
        if (delegatedTokenCache.size() < MAX_DELEGATED_CACHE_ENTRIES) {
            return;
        }
        delegatedTokenCache.entrySet().removeIf(entry -> !entry.getValue().isValid(now));
        if (delegatedTokenCache.size() >= MAX_DELEGATED_CACHE_ENTRIES) {
            delegatedTokenCache.clear();
        }
    }

    private static String sha256Hex(String input) {
        try {
            byte[] digest = MessageDigest.getInstance("SHA-256").digest(input.getBytes(StandardCharsets.UTF_8));
            return HexFormat.of().formatHex(digest);
        } catch (Exception ex) {
            throw new IllegalStateException("SHA-256 unavailable", ex);
        }
    }
}
