package com.vorix.contextservice.config;

import jakarta.validation.Valid;
import jakarta.validation.constraints.AssertTrue;
import jakarta.validation.constraints.DecimalMax;
import jakarta.validation.constraints.DecimalMin;
import jakarta.validation.constraints.Max;
import jakarta.validation.constraints.Min;
import jakarta.validation.constraints.NotBlank;
import jakarta.validation.constraints.NotNull;
import jakarta.validation.constraints.Pattern;
import lombok.Getter;
import lombok.Setter;
import org.springframework.boot.context.properties.ConfigurationProperties;
import org.springframework.validation.annotation.Validated;

import java.time.Duration;

/**
 * Strongly typed runtime configuration for Context Service (C1 + C3).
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
    private KafkaIngestionProperties kafka = new KafkaIngestionProperties();

    @Valid
    @NotNull
    private WorkersProperties workers = new WorkersProperties();

    @Valid
    @NotNull
    private JobsProperties jobs = new JobsProperties();

    @Valid
    @NotNull
    private OutboxProperties outbox = new OutboxProperties();

    @Valid
    @NotNull
    private StagingProperties staging = new StagingProperties();

    @Valid
    @NotNull
    private SnapshotProperties snapshot = new SnapshotProperties();

    @Getter
    @Setter
    public static class VectorProperties {
        @Min(1)
        @Max(4096)
        private short defaultDimensions = 1024;
    }

    @Getter
    @Setter
    public static class KafkaIngestionProperties {
        @NotBlank
        @Pattern(regexp = "\\A[A-Za-z0-9][A-Za-z0-9._-]{1,127}\\z")
        private String consumerGroup = "context-service-ingestion";

        private boolean consumersEnabled = false;

        @NotBlank
        private String repositoryEventsTopic = "vorix.git.repository.events";

        @NotBlank
        private String projectLifecycleTopic = "vorix.project.lifecycle";

        @Min(1)
        @Max(16)
        private int concurrency = 2;

        @NotBlank
        @Pattern(regexp = "\\A(earliest|latest)\\z")
        private String autoOffsetReset = "earliest";

        @Min(1)
        @Max(500)
        private int maxPollRecords = 50;

        @NotNull
        private Duration persistenceRetryBackoff = Duration.ofSeconds(1);

        @Min(0)
        @Max(20)
        private long persistenceMaxRetries = 3L;

        @NotNull
        private Duration recoveryProbeInterval = Duration.ofSeconds(2);

        private boolean dlqEnabled = true;

        @NotNull
        private Duration dlqSendTimeout = Duration.ofSeconds(5);
    }

    @Getter
    @Setter
    public static class WorkersProperties {
        @Min(1)
        @Max(64)
        private int concurrency = 4;

        private boolean pollEnabled = true;

        @NotNull
        private Duration pollInterval = Duration.ofSeconds(2);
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

        @NotNull
        private Duration retryInitialDelay = Duration.ofSeconds(5);

        @NotNull
        private Duration retryMaxDelay = Duration.ofMinutes(10);

        @DecimalMin("0.0")
        @DecimalMax("0.5")
        private double retryJitterFactor = 0.20;

        @NotNull
        private Duration deferredMaxWait = Duration.ofMinutes(15);

        private boolean requireLiveAuthorityPrecheck = true;

        @AssertTrue(message = "vorix.context.jobs.heartbeat-interval must be strictly shorter than lease-duration")
        public boolean isHeartbeatShorterThanLease() {
            return heartbeatInterval != null && leaseDuration != null
                    && !heartbeatInterval.isNegative() && !heartbeatInterval.isZero()
                    && heartbeatInterval.compareTo(leaseDuration) < 0;
        }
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

        @NotNull
        private Duration sendTimeout = Duration.ofSeconds(5);

        @NotNull
        private Duration retryInitialDelay = Duration.ofSeconds(2);

        @NotNull
        private Duration retryMaxDelay = Duration.ofMinutes(5);

        @DecimalMin("0.0")
        @DecimalMax("0.5")
        private double retryJitterFactor = 0.20;
    }

    @Getter
    @Setter
    public static class StagingProperties {
        @NotBlank
        private String root = System.getProperty("java.io.tmpdir") + "/vorix-context-staging";

        private boolean orphanCleanupEnabled = true;

        @NotNull
        private Duration orphanCleanupInterval = Duration.ofMinutes(15);

        @NotNull
        private Duration orphanMaxAge = Duration.ofMinutes(30);

        @NotNull
        private Duration snapshotTtl = Duration.ofHours(6);

        /**
         * True when all Context Service replicas mount a shared persistent volume (RWX PVC / NFS / EFS)
         * at staging.root. When false (independent per-replica local disks), a missing workspace on another
         * replica fails closed without invalidating the source replica's READY database record (AUDIT-06).
         */
        private boolean sharedFilesystem = true;
    }

    @Getter
    @Setter
    public static class SnapshotProperties {
        @Min(1)
        @Max(300)
        private int incrementalMaxChangedFiles = 150;

        @Min(1)
        @Max(50)
        private int blobBatchSize = 50;

        @NotNull
        private Duration connectTimeout = Duration.ofSeconds(3);

        @NotNull
        private Duration readTimeout = Duration.ofSeconds(60);

        @Min(1024)
        private long maxCompressedBytes = 262_144_000L; // 250 MB

        @Min(1024)
        private long maxUncompressedBytes = 536_870_912L; // 512 MB

        @Min(1024)
        private long maxSingleFileBytes = 1_048_576L; // 1 MB

        @Min(1)
        @Max(500_000)
        private int maxFileCount = 50_000;

        @DecimalMin("1.0")
        @DecimalMax("500.0")
        private double maxCompressionRatio = 30.0;

        @Min(1024)
        private long ratioCheckMinUncompressedBytes = 1_048_576L; // 1 MB

        @Min(1)
        @Max(128)
        private int maxDirectoryDepth = 32;

        @Min(32)
        @Max(1024)
        private int maxPathLength = 512;

        @Min(16)
        @Max(255)
        private int maxFilenameLength = 255;

        @NotNull
        private Duration maxExtractionDuration = Duration.ofMinutes(5);

        @Min(100)
        private int maxLineLengthChars = 10_000;

        private boolean rejectDuplicateEntries = true;

        private boolean rejectCaseCollisions = true;

        private boolean rejectSymlinks = true;

        private boolean stripSingleTopLevelDirectory = true;
    }
}
