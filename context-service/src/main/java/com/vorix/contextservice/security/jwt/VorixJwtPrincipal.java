package com.vorix.contextservice.security.jwt;

import com.fasterxml.jackson.annotation.JsonIgnore;

import java.time.Instant;
import java.util.Set;
import java.util.UUID;

/**
 * Immutable, cryptographically verified JWT principal.
 * rawToken is retained strictly for ACCESS tokens (needed for RFC 8693 exchange),
 * omitted for SERVICE/DELEGATED tokens, ignored during JSON serialization, and redacted in toString().
 */
public record VorixJwtPrincipal(
        String subject,
        String actorSub,
        String tokenType,
        Set<String> audiences,
        Set<String> scopes,
        Set<String> roles,
        String jti,
        String kid,
        Instant issuedAt,
        Instant expiresAt,
        @JsonIgnore String rawToken
) {
    public VorixJwtPrincipal {
        audiences = audiences != null ? Set.copyOf(audiences) : Set.of();
        scopes = scopes != null ? Set.copyOf(scopes) : Set.of();
        roles = roles != null ? Set.copyOf(roles) : Set.of();
        rawToken = "ACCESS".equals(tokenType) ? rawToken : null;
    }

    public UUID userId() {
        return UUID.fromString(subject);
    }

    public boolean isAccessToken() {
        return "ACCESS".equals(tokenType);
    }

    public boolean isServiceToken() {
        return "SERVICE".equals(tokenType);
    }

    public boolean isDelegatedToken() {
        return "DELEGATED".equals(tokenType);
    }

    public boolean hasAudience(String audience) {
        return audience != null && audiences.contains(audience);
    }

    public boolean hasScope(String scope) {
        return scope != null && scopes.contains(scope);
    }

    @Override
    public String toString() {
        return "VorixJwtPrincipal[subject=" + subject
                + ", actorSub=" + actorSub
                + ", tokenType=" + tokenType
                + ", audiences=" + audiences
                + ", scopes=" + scopes
                + ", jti=" + jti
                + ", kid=" + kid
                + ", issuedAt=" + issuedAt
                + ", expiresAt=" + expiresAt
                + ", rawToken=[REDACTED]]";
    }
}
