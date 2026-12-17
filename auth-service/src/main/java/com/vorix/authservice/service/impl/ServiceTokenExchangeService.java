package com.vorix.authservice.service.impl;

import com.fasterxml.jackson.core.type.TypeReference;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.vorix.authservice.entity.ServiceClient;
import com.vorix.authservice.exception.AuthenticationException;
import com.vorix.authservice.repository.ServiceClientRepository;
import com.vorix.authservice.security.jwt.JwtProperties;
import com.vorix.authservice.security.jwt.JwtService;
import com.vorix.authservice.security.jwt.JwtTokenType;
import io.jsonwebtoken.Claims;
import io.jsonwebtoken.Jws;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.security.crypto.password.PasswordEncoder;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

import java.time.Instant;
import java.util.*;
import java.util.stream.Collectors;

@Slf4j
@Service
@RequiredArgsConstructor
public class ServiceTokenExchangeService {

    public static final String GRANT_CLIENT_CREDENTIALS = "client_credentials";
    public static final String GRANT_TOKEN_EXCHANGE = "urn:ietf:params:oauth:grant-type:token-exchange";
    public static final String SUBJECT_TOKEN_TYPE_ACCESS = "urn:ietf:params:oauth:token-type:access_token";

    public record ExchangeRule(String targetAudience, Set<String> allowedScopes) {
    }

    public record TokenResponse(
            String accessToken,
            String issuedTokenType,
            String tokenType,
            long expiresIn,
            String scope,
            String audience
    ) {
    }

    private final ServiceClientRepository serviceClientRepository;
    private final PasswordEncoder passwordEncoder;
    private final JwtService jwtService;
    private final JwtProperties jwtProperties;
    private final ObjectMapper objectMapper = new ObjectMapper();

    @Transactional(readOnly = true)
    public TokenResponse issueServiceToken(
            String clientId,
            String clientSecret,
            String grantType,
            String audience,
            String requestedScope
    ) {
        if (!GRANT_CLIENT_CREDENTIALS.equals(grantType)) {
            throw new IllegalArgumentException("Unsupported grant_type; expected client_credentials");
        }
        ServiceClient client = authenticateClient(clientId, clientSecret);

        Set<String> allowedAudiences = parseDelimited(client.getAllowedAudiences());
        if (audience == null || audience.isBlank() || !allowedAudiences.contains(audience.trim())) {
            throw new SecurityException("Client is not authorized for target audience: " + audience);
        }

        Set<String> allowedScopes = parseDelimited(client.getAllowedScopes());
        Set<String> requestedScopes = parseDelimited(requestedScope);
        if (requestedScopes.isEmpty() || !allowedScopes.containsAll(requestedScopes)) {
            throw new SecurityException("Requested scope is not permitted for client: " + client.getClientId());
        }

        String token = jwtService.generateServiceToken(client.getClientId(), audience.trim(), requestedScopes);
        return new TokenResponse(
                token,
                "urn:vorix:token-type:service-jwt",
                "Bearer",
                jwtProperties.effectiveServiceTokenExpiration() / 1000L,
                String.join(" ", new TreeSet<>(requestedScopes)),
                audience.trim()
        );
    }

    @Transactional(readOnly = true)
    public TokenResponse exchangeUserToken(
            String clientId,
            String clientSecret,
            String grantType,
            String subjectToken,
            String subjectTokenType,
            String targetAudience,
            String requestedScope
    ) {
        if (!GRANT_TOKEN_EXCHANGE.equals(grantType)) {
            throw new IllegalArgumentException("Unsupported grant_type for RFC 8693 token exchange");
        }
        if (!SUBJECT_TOKEN_TYPE_ACCESS.equals(subjectTokenType)) {
            throw new IllegalArgumentException("Unsupported subject_token_type; only access_token exchange is permitted");
        }
        if (subjectToken == null || subjectToken.isBlank()) {
            throw new AuthenticationException("Missing subject_token");
        }

        ServiceClient client = authenticateClient(clientId, clientSecret);

        // Cryptographically validate subject_token: MUST be a valid, non-expired, non-revoked RS256 ACCESS JWT
        Jws<Claims> parsed = jwtService.parseAndValidate(subjectToken);
        Claims claims = parsed.getPayload();
        String tokenTypeStr = claims.get("token_type", String.class);
        if (!JwtTokenType.ACCESS.name().equals(tokenTypeStr)) {
            throw new SecurityException("Only ACCESS tokens may be exchanged (rejected token_type=" + tokenTypeStr + ")");
        }
        if (claims.getAudience() == null || !claims.getAudience().contains(jwtProperties.effectiveAccessAudience())) {
            throw new SecurityException("Subject token audience mismatch");
        }

        UUID userId;
        try {
            userId = UUID.fromString(claims.getSubject());
        } catch (Exception ex) {
            throw new AuthenticationException("Invalid user subject in subject_token");
        }

        Set<String> requestedScopes = parseDelimited(requestedScope);
        if (targetAudience == null || targetAudience.isBlank() || requestedScopes.isEmpty()) {
            throw new IllegalArgumentException("Both audience and scope are required for token exchange");
        }

        List<ExchangeRule> rules = parseExchangeRules(client.getExchangeRules());
        boolean permitted = rules.stream().anyMatch(rule ->
                targetAudience.trim().equals(rule.targetAudience())
                        && rule.allowedScopes() != null
                        && rule.allowedScopes().containsAll(requestedScopes)
        );
        if (!permitted) {
            throw new SecurityException(
                    "Token exchange denied by allowlist for callingService=" + client.getClientId()
                            + ", targetAudience=" + targetAudience
            );
        }

        String delegatedJwt = jwtService.generateDelegatedToken(
                userId,
                client.getClientId(),
                targetAudience.trim(),
                requestedScopes
        );
        return new TokenResponse(
                delegatedJwt,
                "urn:vorix:token-type:delegated-jwt",
                "Bearer",
                jwtProperties.effectiveDelegatedTokenExpiration() / 1000L,
                String.join(" ", new TreeSet<>(requestedScopes)),
                targetAudience.trim()
        );
    }

    @Transactional
    public ServiceClient registerOrUpdateClient(
            String clientId,
            String rawSecretCurrent,
            String rawSecretPrevious,
            Set<String> allowedAudiences,
            Set<String> allowedScopes,
            List<ExchangeRule> exchangeRules
    ) {
        try {
            Instant now = Instant.now();
            ServiceClient existing = serviceClientRepository.findById(clientId).orElse(null);
            ServiceClient entity = ServiceClient.builder()
                    .clientId(clientId)
                    .secretHashCurrent(passwordEncoder.encode(rawSecretCurrent))
                    .secretHashPrevious(rawSecretPrevious != null && !rawSecretPrevious.isBlank()
                            ? passwordEncoder.encode(rawSecretPrevious) : null)
                    .allowedAudiences(String.join(" ", new TreeSet<>(allowedAudiences)))
                    .allowedScopes(String.join(" ", new TreeSet<>(allowedScopes)))
                    .exchangeRules(objectMapper.writeValueAsString(exchangeRules != null ? exchangeRules : List.of()))
                    .active(true)
                    .createdAt(existing != null ? existing.getCreatedAt() : now)
                    .updatedAt(now)
                    .build();
            return serviceClientRepository.save(entity);
        } catch (Exception ex) {
            throw new IllegalStateException("Failed to register service client: " + clientId, ex);
        }
    }

    private ServiceClient authenticateClient(String clientId, String clientSecret) {
        if (clientId == null || clientId.isBlank() || clientSecret == null || clientSecret.isBlank()) {
            throw new AuthenticationException("Missing service client credentials");
        }
        ServiceClient client = serviceClientRepository.findById(clientId.trim())
                .orElseThrow(() -> new AuthenticationException("Unknown service client"));
        if (!client.isActive()) {
            throw new AuthenticationException("Service client is inactive");
        }
        boolean matchesCurrent = passwordEncoder.matches(clientSecret, client.getSecretHashCurrent());
        boolean matchesPrevious = client.getSecretHashPrevious() != null
                && !client.getSecretHashPrevious().isBlank()
                && passwordEncoder.matches(clientSecret, client.getSecretHashPrevious());
        if (!matchesCurrent && !matchesPrevious) {
            throw new AuthenticationException("Invalid service client credentials");
        }
        return client;
    }

    private List<ExchangeRule> parseExchangeRules(String json) {
        if (json == null || json.isBlank()) {
            return List.of();
        }
        try {
            return objectMapper.readValue(json, new TypeReference<>() {});
        } catch (Exception ex) {
            log.error("Failed to parse exchange_rules JSON: {}", ex.getMessage());
            return List.of();
        }
    }

    private static Set<String> parseDelimited(String raw) {
        if (raw == null || raw.isBlank()) {
            return Set.of();
        }
        return Arrays.stream(raw.trim().split("[\\s,]+"))
                .filter(s -> !s.isBlank())
                .collect(Collectors.toSet());
    }
}
