package com.vorix.gitservice.security.jwt;

import java.util.Set;
import java.util.UUID;

public record VorixJwtPrincipal(
        String subject,
        String tokenType,
        Set<String> audiences,
        String actorSub,
        Set<String> scopes,
        Set<String> roles,
        String jti,
        String kid,
        String rawToken
) {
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

    public boolean hasAudience(String aud) {
        return audiences != null && audiences.contains(aud);
    }

    public boolean hasScope(String scope) {
        return scopes != null && scopes.contains(scope);
    }
}
