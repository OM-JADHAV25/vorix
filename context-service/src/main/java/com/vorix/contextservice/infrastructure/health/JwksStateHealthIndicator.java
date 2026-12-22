package com.vorix.contextservice.infrastructure.health;

import com.vorix.contextservice.config.ContextSecurityProperties;
import com.vorix.contextservice.security.jwt.JwksJwtVerifier;
import lombok.RequiredArgsConstructor;
import org.springframework.boot.health.contributor.Health;
import org.springframework.boot.health.contributor.HealthIndicator;
import org.springframework.stereotype.Component;

import java.net.URI;

/**
 * Reports JWKS verification key cache readiness without exposing internal JWKS URIs or key material.
 */
@Component("jwksState")
@RequiredArgsConstructor
public class JwksStateHealthIndicator implements HealthIndicator {

    private final ContextSecurityProperties securityProperties;
    private final JwksJwtVerifier jwksJwtVerifier;

    @Override
    public Health health() {
        boolean uriValid = isValidUri(securityProperties.getJwt().getJwksUri());
        boolean loaded = jwksJwtVerifier.isJwksLoaded();
        boolean stale = jwksJwtVerifier.isJwksStale();
        boolean requireReady = securityProperties.getJwt().isRequireInitialJwksForReadiness();

        boolean up = uriValid && (!requireReady || (loaded && !stale));
        Health.Builder builder = up ? Health.up() : Health.down();
        return builder
                .withDetail("jwksConfigured", uriValid)
                .withDetail("jwksLoaded", loaded)
                .withDetail("jwksStale", stale)
                .withDetail("cachedKeyCount", jwksJwtVerifier.getCachedKeyCount())
                .build();
    }

    private static boolean isValidUri(String uri) {
        if (uri == null || uri.isBlank()) {
            return false;
        }
        try {
            URI parsed = URI.create(uri.trim());
            return parsed.getScheme() != null && parsed.getHost() != null;
        } catch (Exception ex) {
            return false;
        }
    }
}
