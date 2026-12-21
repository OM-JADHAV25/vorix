package com.vorix.contextservice.config;

import jakarta.validation.Valid;
import jakarta.validation.constraints.Max;
import jakarta.validation.constraints.Min;
import jakarta.validation.constraints.NotBlank;
import jakarta.validation.constraints.NotNull;
import lombok.Getter;
import lombok.Setter;
import org.springframework.boot.context.properties.ConfigurationProperties;
import org.springframework.validation.annotation.Validated;

import java.time.Duration;

/**
 * Strongly typed runtime configuration for the Context Service foundation.
 * Note: Q-F4 authorization decisions and active repository-version lookups are never cached;
 * no authorization cache properties are defined here.
 */
@Getter
@Setter
@Validated
@ConfigurationProperties(prefix = "vorix.context")
public class ContextProperties {

    @NotBlank
    private String instanceId = "context-service-local";

    @NotBlank
    private String stagingDir = System.getProperty("java.io.tmpdir") + "/vorix-context-staging";

    @Valid
    @NotNull
    private VectorProperties vector = new VectorProperties();

    @Valid
    @NotNull
    private WorkersProperties workers = new WorkersProperties();

    @Valid
    @NotNull
    private JobsProperties jobs = new JobsProperties();

    @Valid
    @NotNull
    private OutboxProperties outbox = new OutboxProperties();

    @Getter
    @Setter
    public static class VectorProperties {
        @Min(1)
        @Max(4096)
        private short defaultDimensions = 1024;
    }

    @Getter
    @Setter
    public static class WorkersProperties {
        @Min(1)
        @Max(64)
        private int concurrency = 4;
    }

    @Getter
    @Setter
    public static class JobsProperties {
        @NotNull
        private Duration leaseDuration = Duration.ofSeconds(90);

        @NotNull
        private Duration heartbeatInterval = Duration.ofSeconds(25);

        @NotNull
        private Duration maxJobDuration = Duration.ofMinutes(20);

        @Min(1)
        @Max(20)
        private int maxAttempts = 5;

        @NotNull
        private Duration recoveryInterval = Duration.ofSeconds(30);

        @Min(1)
        @Max(100)
        private int claimBatchSize = 4;
    }

    @Getter
    @Setter
    public static class OutboxProperties {
        private boolean relayEnabled = false;

        @NotNull
        private Duration leaseDuration = Duration.ofSeconds(45);

        @Min(1)
        @Max(200)
        private int batchSize = 20;

        @Min(1)
        @Max(50)
        private int maxAttempts = 10;

        @NotNull
        private Duration pollInterval = Duration.ofSeconds(5);
    }
}
