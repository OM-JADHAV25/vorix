package com.vorix.authservice.security.jwt;

import org.springframework.boot.context.properties.ConfigurationProperties;

@ConfigurationProperties(prefix = "jwt")
public record JwtProperties(
        String issuer,
        String accessAudience,
        String activeKid,
        String privateKeyPem,
        String privateKeyPath,
        String publicKeyPem,
        String additionalPublicKeysJson,
        boolean allowEphemeralDevKey,
        long accessTokenExpiration,
        long refreshTokenExpiration,
        long serviceTokenExpiration,
        long delegatedTokenExpiration
) {
    public String effectiveIssuer() {
        return (issuer != null && !issuer.isBlank()) ? issuer : "https://auth.vorix.internal";
    }

    public String effectiveAccessAudience() {
        return (accessAudience != null && !accessAudience.isBlank()) ? accessAudience : "vorix-api";
    }

    public String effectiveActiveKid() {
        return (activeKid != null && !activeKid.isBlank()) ? activeKid : "vorix-rs256-k1";
    }

    public long effectiveServiceTokenExpiration() {
        return serviceTokenExpiration > 0 ? serviceTokenExpiration : 300_000L;
    }

    public long effectiveDelegatedTokenExpiration() {
        return delegatedTokenExpiration > 0 ? Math.min(delegatedTokenExpiration, 120_000L) : 90_000L;
    }
}
