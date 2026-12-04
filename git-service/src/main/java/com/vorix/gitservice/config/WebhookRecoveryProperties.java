package com.vorix.gitservice.config;

import jakarta.annotation.PostConstruct;
import lombok.Getter;
import lombok.Setter;
import org.springframework.boot.context.properties.ConfigurationProperties;

import java.net.InetAddress;
import java.time.Duration;
import java.util.UUID;

@Getter
@Setter
@ConfigurationProperties(prefix = "vorix.webhook")
public class WebhookRecoveryProperties {

    private final Recovery recovery = new Recovery();
    private final Outbox outbox = new Outbox();
    private final GithubHttp githubHttp = new GithubHttp();

    private transient String resolvedInstanceId;

    @PostConstruct
    public void validate() {
        if (recovery.getLeaseDuration() == null || recovery.getLeaseDuration().isZero() || recovery.getLeaseDuration().isNegative()) {
            throw new IllegalStateException("vorix.webhook.recovery.lease-duration must be positive");
        }
        if (recovery.getHeartbeatInterval() == null || recovery.getHeartbeatInterval().isZero() || recovery.getHeartbeatInterval().isNegative()) {
            throw new IllegalStateException("vorix.webhook.recovery.heartbeat-interval must be positive");
        }
        if (recovery.getHeartbeatInterval().compareTo(recovery.getLeaseDuration()) >= 0) {
            throw new IllegalStateException("vorix.webhook.recovery.heartbeat-interval must be strictly less than lease-duration");
        }
        if (recovery.getMaxAttempts() < 1) {
            throw new IllegalStateException("vorix.webhook.recovery.max-attempts must be >= 1");
        }
        if (recovery.getMaxProcessingDuration() == null
                || recovery.getMaxProcessingDuration().compareTo(recovery.getLeaseDuration()) < 0) {
            throw new IllegalStateException("vorix.webhook.recovery.max-processing-duration must be >= lease-duration");
        }
        if (recovery.getMaxConsecutiveRenewalFailures() < 1) {
            throw new IllegalStateException("vorix.webhook.recovery.max-consecutive-renewal-failures must be >= 1");
        }
        if (recovery.getFinalizationMaxRetries() < 1) {
            throw new IllegalStateException("vorix.webhook.recovery.finalization-max-retries must be >= 1");
        }

        if (outbox.getKafkaSendTimeout() == null || outbox.getKafkaSendTimeout().isZero() || outbox.getKafkaSendTimeout().isNegative()) {
            throw new IllegalStateException("vorix.webhook.outbox.kafka-send-timeout must be positive");
        }
        if (outbox.getLeaseSafetyMargin() == null || outbox.getLeaseSafetyMargin().isZero() || outbox.getLeaseSafetyMargin().isNegative()) {
            throw new IllegalStateException("vorix.webhook.outbox.lease-safety-margin must be positive");
        }
        if (outbox.getLeaseDuration() == null) {
            throw new IllegalStateException("vorix.webhook.outbox.lease-duration is required");
        }
        Duration minimumOutboxLease = outbox.getKafkaSendTimeout().plus(outbox.getLeaseSafetyMargin());
        if (outbox.getLeaseDuration().compareTo(minimumOutboxLease) <= 0) {
            throw new IllegalStateException(
                    "vorix.webhook.outbox.lease-duration (%s) must exceed kafka-send-timeout + lease-safety-margin (%s)"
                            .formatted(outbox.getLeaseDuration(), minimumOutboxLease)
            );
        }
        if (outbox.getMaxAttempts() < 1) {
            throw new IllegalStateException("vorix.webhook.outbox.max-attempts must be >= 1");
        }

        this.resolvedInstanceId = computeInstanceId(recovery.getInstanceId());
    }

    public String getEffectiveInstanceId() {
        if (resolvedInstanceId == null) {
            resolvedInstanceId = computeInstanceId(recovery.getInstanceId());
        }
        return resolvedInstanceId;
    }

    private static String computeInstanceId(String configured) {
        if (configured != null && !configured.isBlank()) {
            String trimmed = configured.trim();
            return trimmed.length() <= 128 ? trimmed : trimmed.substring(0, 128);
        }
        String host = "git-service";
        try {
            host = InetAddress.getLocalHost().getHostName();
        } catch (Exception ignored) {
            // Fallback to default host prefix
        }
        String id = host + "-" + UUID.randomUUID().toString().substring(0, 8);
        return id.length() <= 128 ? id : id.substring(0, 128);
    }

    @Getter
    @Setter
    public static class Recovery {
        private boolean sweeperEnabled = true;
        private boolean inlineReclaimEnabled = true;
        private Duration leaseDuration = Duration.ofSeconds(60);
        private Duration heartbeatInterval = Duration.ofSeconds(20);
        private Duration maxProcessingDuration = Duration.ofMinutes(5);
        private int maxAttempts = 5;
        private int maxConsecutiveRenewalFailures = 2;
        private int sweeperBatchSize = 20;
        private Duration sweeperInterval = Duration.ofSeconds(30);
        private int heartbeatPoolSize = 4;
        private int recoveryPoolSize = 2;
        private Duration finalizationRetryBaseDelay = Duration.ofMillis(100);
        private int finalizationMaxRetries = 3;
        private String instanceId;
    }

    @Getter
    @Setter
    public static class Outbox {
        private boolean relayEnabled = true;
        private Duration leaseDuration = Duration.ofSeconds(45);
        private Duration kafkaSendTimeout = Duration.ofSeconds(15);
        private Duration leaseSafetyMargin = Duration.ofSeconds(15);
        private int maxAttempts = 10;
        private int batchSize = 20;
        private Duration pollInterval = Duration.ofSeconds(5);
        private Duration retryBaseBackoff = Duration.ofSeconds(5);
        private Duration retryMaxBackoff = Duration.ofMinutes(5);
    }

    @Getter
    @Setter
    public static class GithubHttp {
        private Duration connectTimeout = Duration.ofSeconds(5);
        private Duration readTimeout = Duration.ofSeconds(15);
    }
}
