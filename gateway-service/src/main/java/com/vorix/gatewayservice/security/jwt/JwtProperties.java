package com.vorix.gatewayservice.security.jwt;

import org.springframework.boot.context.properties.ConfigurationProperties;

@ConfigurationProperties(prefix = "vorix.security.jwt")
public record JwtProperties(
        String issuer,
        String audience,
        String jwksUri,
        long refreshIntervalMs,
        long unknownKidCooldownMs,
        long maxStaleAgeMs,
        long clockSkewSeconds
) {
    public String effectiveIssuer() {
        return (issuer != null && !issuer.isBlank()) ? issuer : "https://auth.vorix.internal";
    }

    public String effectiveAudience() {
        return (audience != null && !audience.isBlank()) ? audience : "vorix-api";
    }

    public long effectiveUnknownKidCooldownMs() {
        return unknownKidCooldownMs > 0 ? unknownKidCooldownMs : 15_000L;
    }

    public long effectiveMaxStaleAgeMs() {
        return maxStaleAgeMs > 0 ? maxStaleAgeMs : 900_000L;
    }

    public long effectiveClockSkewSeconds() {
        return clockSkewSeconds > 0 ? clockSkewSeconds : 30L;
    }
}
