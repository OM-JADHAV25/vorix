package com.vorix.contextservice.config;

import jakarta.validation.Valid;
import jakarta.validation.constraints.Max;
import jakarta.validation.constraints.Min;
import jakarta.validation.constraints.NotBlank;
import jakarta.validation.constraints.NotEmpty;
import jakarta.validation.constraints.NotNull;
import lombok.Getter;
import lombok.Setter;
import lombok.ToString;
import org.springframework.boot.context.properties.ConfigurationProperties;
import org.springframework.validation.annotation.Validated;

import java.time.Duration;
import java.util.LinkedHashSet;
import java.util.Set;

/**
 * Strongly typed Zero-Trust security configuration for Context Service (C2).
 * Secrets are never logged or serialized.
 */
@Getter
@Setter
@Validated
@ConfigurationProperties(prefix = "vorix.security")
public class ContextSecurityProperties {

    @Valid
    @NotNull
    private JwtProperties jwt = new JwtProperties();

    @Valid
    @NotNull
    private RevocationProperties revocation = new RevocationProperties();

    @Valid
    @NotNull
    private AuthClientProperties authClient = new AuthClientProperties();

    @Valid
    @NotNull
    private AuthorityProperties authority = new AuthorityProperties();

    @Getter
    @Setter
    public static class JwtProperties {
        @NotBlank
        private String issuer = "https://auth.vorix.internal";

        @NotBlank
        private String jwksUri = "http://localhost:8081/.well-known/jwks.json";

        @NotBlank
        private String accessAudience = "vorix-api";

        @NotBlank
        private String serviceAudience = "context-service";

        @NotNull
        private Duration clockSkew = Duration.ofSeconds(30);

        @NotNull
        private Duration refreshInterval = Duration.ofMinutes(5);

        @NotNull
        private Duration unknownKidCooldown = Duration.ofSeconds(15);

        @NotNull
        private Duration maxStaleAge = Duration.ofMinutes(15);

        @NotNull
        private Duration connectTimeout = Duration.ofSeconds(2);

        @NotNull
        private Duration readTimeout = Duration.ofSeconds(3);

        private boolean requireInitialJwksForReadiness = false;
    }

    @Getter
    @Setter
    public static class RevocationProperties {
        private String rootPublicKeysJson = "{}";

        @ToString.Exclude
        private String signedManifestJws = "";

        private String signedManifestPath = "";

        private String fallbackManifestUri = "";

        private String staticRevokedKids = "";

        private boolean requireBootstrap = true;

        private boolean kafkaEnabled = true;

        @NotBlank
        private String topic = "vorix.security.key-revocations";

        @NotNull
        private Duration persistenceRetryBackoff = Duration.ofSeconds(1);

        @Min(0)
        @Max(20)
        private long persistenceMaxRetries = 3L;

        @NotNull
        private Duration recoveryProbeInterval = Duration.ofSeconds(2);

        /**
         * Optional maximum iat age for Channel 2 bootstrap manifests when explicitly configured.
         * Null means no static iat expiry beyond explicit JWS exp unless acting as a Kafka-outage fallback.
         */
        private Duration maxBootstrapManifestAge = null;

        /**
         * Maximum iat age permitted when a Channel 2 manifest substitutes for an unreachable
         * Kafka broker during startup while kafkaEnabled=true (aligned with CB01 15m stale boundary).
         */
        @NotNull
        private Duration kafkaOutageFallbackMaxManifestAge = Duration.ofMinutes(15);
    }

    @Getter
    @Setter
    @ToString(exclude = "clientSecret")
    public static class AuthClientProperties {
        @NotBlank
        private String baseUrl = "http://localhost:8081";

        @NotBlank
        private String clientId = "context-service";

        private String clientSecret = "";

        @NotNull
        private Duration connectTimeout = Duration.ofSeconds(2);

        @NotNull
        private Duration readTimeout = Duration.ofSeconds(3);
    }

    @Getter
    @Setter
    public static class AuthorityProperties {
        @NotBlank
        private String projectServiceBaseUrl = "http://localhost:8082";

        @NotBlank
        private String gitServiceBaseUrl = "http://localhost:8083";

        @NotNull
        private Duration connectTimeout = Duration.ofSeconds(2);

        @NotNull
        private Duration readTimeout = Duration.ofSeconds(3);

        @Min(1)
        @Max(256)
        private int maxConnections = 32;

        @NotEmpty
        private Set<String> allowedDelegatedActors = new LinkedHashSet<>(Set.of("agent-service"));

        @NotEmpty
        private Set<String> allowedServiceCallers = new LinkedHashSet<>(Set.of("agent-service"));
    }
}
