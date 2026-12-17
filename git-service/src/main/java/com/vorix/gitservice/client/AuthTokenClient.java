package com.vorix.gitservice.client;

import com.fasterxml.jackson.databind.JsonNode;
import com.vorix.gitservice.exception.AuthorizationDependencyUnavailableException;
import lombok.extern.slf4j.Slf4j;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.http.MediaType;
import org.springframework.http.client.SimpleClientHttpRequestFactory;
import org.springframework.stereotype.Service;
import org.springframework.web.client.RestClient;

import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.time.Instant;
import java.util.*;
import java.util.concurrent.ConcurrentHashMap;

/**
 * Manages OAuth 2.0 client_credentials SERVICE tokens (cached to 80% TTL)
 * and RFC 8693 DELEGATED tokens (cached strictly in-memory <= 45s keyed by sha256(subjectJti)).
 */
@Slf4j
@Service
public class AuthTokenClient {

    private record CachedToken(String token, Instant expiresAt) {
        boolean isValid() {
            return Instant.now().isBefore(expiresAt);
        }
    }

    private final RestClient restClient;
    private final Map<String, CachedToken> serviceTokenCache = new ConcurrentHashMap<>();
    private final Map<String, CachedToken> delegatedTokenCache = new ConcurrentHashMap<>();

    @Value("${vorix.auth.base-url:http://localhost:8081}")
    private String authBaseUrl;

    @Value("${vorix.auth.client-id:git-service}")
    private String clientId;

    @Value("${vorix.auth.client-secret:}")
    private String clientSecret;

    public AuthTokenClient() {
        SimpleClientHttpRequestFactory rf = new SimpleClientHttpRequestFactory();
        rf.setConnectTimeout(3000);
        rf.setReadTimeout(5000);
        this.restClient = RestClient.builder().requestFactory(rf).build();
    }

    public String getServiceToken(String targetAudience, Set<String> scopes) {
        String sortedScopes = String.join(" ", new TreeSet<>(scopes));
        String key = targetAudience + "|" + sortedScopes;
        CachedToken cached = serviceTokenCache.get(key);
        if (cached != null && cached.isValid()) {
            return cached.token();
        }
        try {
            Map<String, Object> body = Map.of(
                    "grantType", "client_credentials",
                    "clientId", clientId,
                    "clientSecret", clientSecret,
                    "audience", targetAudience,
                    "scope", sortedScopes
            );
            JsonNode resp = restClient.post()
                    .uri(authBaseUrl + "/internal/v1/auth/service-token")
                    .contentType(MediaType.APPLICATION_JSON)
                    .body(body)
                    .retrieve()
                    .body(JsonNode.class);
            if (resp == null || !resp.hasNonNull("accessToken")) {
                throw new AuthorizationDependencyUnavailableException("auth-service returned empty service token");
            }
            String token = resp.get("accessToken").asText();
            long expiresIn = Math.max(30L, resp.path("expiresIn").asLong(300L));
            long cacheSeconds = Math.max(10L, (long) (expiresIn * 0.80));
            serviceTokenCache.put(key, new CachedToken(token, Instant.now().plusSeconds(cacheSeconds)));
            return token;
        } catch (AuthorizationDependencyUnavailableException ex) {
            throw ex;
        } catch (Exception ex) {
            throw new AuthorizationDependencyUnavailableException("Failed to obtain SERVICE token from auth-service", ex);
        }
    }

    public String exchangeForDelegatedToken(String subjectAccessJwt, String subjectJti, String targetAudience, Set<String> scopes) {
        String sortedScopes = String.join(" ", new TreeSet<>(scopes));
        String cacheKey = sha256Hex(subjectJti != null ? subjectJti : subjectAccessJwt) + "|" + clientId + "|" + targetAudience + "|" + sortedScopes;
        CachedToken cached = delegatedTokenCache.get(cacheKey);
        if (cached != null && cached.isValid()) {
            return cached.token();
        }
        try {
            Map<String, Object> body = Map.of(
                    "grantType", "urn:ietf:params:oauth:grant-type:token-exchange",
                    "clientId", clientId,
                    "clientSecret", clientSecret,
                    "subjectToken", subjectAccessJwt,
                    "subjectTokenType", "urn:ietf:params:oauth:token-type:access_token",
                    "audience", targetAudience,
                    "scope", sortedScopes
            );
            JsonNode resp = restClient.post()
                    .uri(authBaseUrl + "/internal/v1/auth/token-exchange")
                    .contentType(MediaType.APPLICATION_JSON)
                    .body(body)
                    .retrieve()
                    .body(JsonNode.class);
            if (resp == null || !resp.hasNonNull("accessToken")) {
                throw new AuthorizationDependencyUnavailableException("auth-service returned empty delegated token");
            }
            String token = resp.get("accessToken").asText();
            long expiresIn = resp.path("expiresIn").asLong(90L);
            long cacheSeconds = Math.min(45L, Math.max(5L, expiresIn / 2));
            delegatedTokenCache.put(cacheKey, new CachedToken(token, Instant.now().plusSeconds(cacheSeconds)));
            return token;
        } catch (AuthorizationDependencyUnavailableException ex) {
            throw ex;
        } catch (Exception ex) {
            throw new AuthorizationDependencyUnavailableException("RFC 8693 token exchange failed against auth-service", ex);
        }
    }

    private static String sha256Hex(String input) {
        try {
            byte[] digest = MessageDigest.getInstance("SHA-256").digest(input.getBytes(StandardCharsets.UTF_8));
            return HexFormat.of().formatHex(digest);
        } catch (Exception ex) {
            throw new IllegalStateException(ex);
        }
    }
}
