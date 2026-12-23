package com.vorix.contextservice.outbox;

import com.vorix.contextservice.config.ContextInstanceIdentity;
import com.vorix.contextservice.config.ContextProperties;
import com.vorix.contextservice.domain.enums.JobFenceResult;
import com.vorix.contextservice.infrastructure.observability.ContextIngestionAndJobMetrics;
import com.vorix.contextservice.job.RetryBackoffPolicy;
import com.vorix.contextservice.persistence.repository.ContextOutboxJdbcRepository;
import com.vorix.contextservice.persistence.repository.ContextOutboxJdbcRepository.ClaimedContextOutboxEvent;
import jakarta.annotation.PostConstruct;
import jakarta.annotation.PreDestroy;
import lombok.extern.slf4j.Slf4j;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.header.internals.RecordHeader;
import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Component;

import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;

/**
 * Multi-replica transactional outbox relay dispatcher (C3.6).
 *
 * Delivery semantics: at-least-once.
 * - Claims pending rows with FOR UPDATE SKIP LOCKED and increments fencing_token.
 * - Reclaims expired PUBLISHING leases left behind by crashed dispatchers.
 * - Marks PUBLISHED only after synchronous Kafka broker acknowledgment.
 * - Uses bounded exponential backoff + jitter on broker failures and terminal FAILED on exhaustion.
 */
@Slf4j
@Component
public class ContextOutboxRelayScheduler {

    public record RelayCycleSummary(
            int reclaimedCount,
            int claimedCount,
            int publishedCount,
            int retriedCount,
            int failedCount,
            int staleFenceCount
    ) {
    }

    private final ContextProperties contextProperties;
    private final ContextInstanceIdentity instanceIdentity;
    private final ContextOutboxJdbcRepository outboxRepository;
    private final KafkaTemplate<String, String> kafkaTemplate;
    private final ContextIngestionAndJobMetrics metrics;

    private final AtomicBoolean degraded = new AtomicBoolean(false);
    private final AtomicInteger consecutiveCycleFailures = new AtomicInteger(0);
    private ScheduledExecutorService scheduler;

    public ContextOutboxRelayScheduler(
            ContextProperties contextProperties,
            ContextInstanceIdentity instanceIdentity,
            ContextOutboxJdbcRepository outboxRepository,
            @Qualifier("contextKafkaTemplate") KafkaTemplate<String, String> kafkaTemplate,
            ContextIngestionAndJobMetrics metrics
    ) {
        this.contextProperties = contextProperties;
        this.instanceIdentity = instanceIdentity;
        this.outboxRepository = outboxRepository;
        this.kafkaTemplate = kafkaTemplate;
        this.metrics = metrics;
    }

    @PostConstruct
    void startRelayScheduler() {
        if (!contextProperties.getOutbox().isRelayEnabled()) {
            return;
        }
        long intervalMs = Math.max(200L, contextProperties.getOutbox().getPollInterval().toMillis());
        this.scheduler = Executors.newSingleThreadScheduledExecutor(r -> {
            Thread t = new Thread(r, "context-outbox-relay-" + instanceIdentity.instanceId());
            t.setDaemon(true);
            return t;
        });
        this.scheduler.scheduleWithFixedDelay(this::runScheduledCycle, intervalMs, intervalMs, TimeUnit.MILLISECONDS);
    }

    @PreDestroy
    void stopRelayScheduler() {
        if (scheduler != null) {
            scheduler.shutdownNow();
        }
    }

    public boolean isDegraded() {
        return degraded.get();
    }

    public boolean isRelayEnabled() {
        return contextProperties.getOutbox().isRelayEnabled();
    }

    public RelayCycleSummary relayOutboxBatch() {
        return relayOutboxBatch(instanceIdentity.instanceId());
    }

    public RelayCycleSummary relayOutboxBatch(String workerInstanceId) {
        ContextProperties.OutboxProperties cfg = contextProperties.getOutbox();
        long leaseSeconds = Math.max(1L, cfg.getLeaseDuration().toSeconds());
        int batchSize = cfg.getBatchSize();
        int maxAttempts = cfg.getMaxAttempts();
        long sendTimeoutMs = Math.max(250L, cfg.getSendTimeout().toMillis());

        int exhausted = outboxRepository.exhaustExpiredPublishing(maxAttempts, batchSize);
        if (exhausted > 0) {
            metrics.recordOutboxTerminalFailed(exhausted);
        }

        List<ClaimedContextOutboxEvent> reclaimed = outboxRepository.reclaimExpiredPublishing(
                workerInstanceId, leaseSeconds, maxAttempts, batchSize);
        List<ClaimedContextOutboxEvent> claimed = outboxRepository.claimPendingForPublish(
                workerInstanceId, leaseSeconds, maxAttempts, batchSize);

        List<ClaimedContextOutboxEvent> toPublish = new ArrayList<>(reclaimed.size() + claimed.size());
        toPublish.addAll(reclaimed);
        toPublish.addAll(claimed);

        int published = 0;
        int retried = 0;
        int failed = exhausted;
        int stale = 0;

        for (ClaimedContextOutboxEvent event : toPublish) {
            try {
                ProducerRecord<String, String> record = buildProducerRecord(event);
                kafkaTemplate.send(record).get(sendTimeoutMs, TimeUnit.MILLISECONDS);

                JobFenceResult fence = outboxRepository.markPublishedFenced(
                        event.id(), event.fencingToken(), workerInstanceId);
                if (fence == JobFenceResult.TRANSITIONED) {
                    published++;
                    metrics.recordOutboxPublished(1);
                } else if (fence == JobFenceResult.STALE_FENCING_TOKEN_OR_LEASE_LOST) {
                    stale++;
                    metrics.recordStaleFenceRejection("outbox_publish");
                    log.warn("Outbox event {} published to Kafka but lost DB lease before markPublished (fencingToken={})",
                            event.id(), event.fencingToken());
                }
            } catch (Exception ex) {
                if (ex instanceof InterruptedException) {
                    Thread.currentThread().interrupt();
                }
                metrics.recordOutboxPublishFailure();
                String sanitizedError = RetryBackoffPolicy.sanitizeDiagnosticDetail(ex);
                if (event.attemptCount() >= maxAttempts) {
                    JobFenceResult fence = outboxRepository.markTerminalFailedFenced(
                            event.id(), event.fencingToken(), workerInstanceId, sanitizedError);
                    if (fence == JobFenceResult.TRANSITIONED) {
                        failed++;
                        metrics.recordOutboxTerminalFailed(1);
                    } else if (fence == JobFenceResult.STALE_FENCING_TOKEN_OR_LEASE_LOST) {
                        stale++;
                        metrics.recordStaleFenceRejection("outbox_fail");
                    }
                    log.error("Outbox event {} exhausted {} attempts and transitioned to FAILED: {}",
                            event.id(), maxAttempts, sanitizedError);
                } else {
                    double backoffSec = RetryBackoffPolicy.computeDelaySeconds(
                            event.attemptCount(),
                            cfg.getRetryInitialDelay(),
                            cfg.getRetryMaxDelay(),
                            cfg.getRetryJitterFactor(),
                            null
                    );
                    JobFenceResult fence = outboxRepository.scheduleRetryFenced(
                            event.id(), event.fencingToken(), workerInstanceId, backoffSec, sanitizedError);
                    if (fence == JobFenceResult.TRANSITIONED) {
                        retried++;
                        metrics.recordOutboxRetry();
                    } else if (fence == JobFenceResult.STALE_FENCING_TOKEN_OR_LEASE_LOST) {
                        stale++;
                        metrics.recordStaleFenceRejection("outbox_retry");
                    }
                    log.warn("Outbox event {} publish attempt {} failed; scheduled retry in {}s: {}",
                            event.id(), event.attemptCount(), String.format("%.2f", backoffSec), sanitizedError);
                }
            }
        }

        if (published > 0 || (retried == 0 && failed == 0)) {
            consecutiveCycleFailures.set(0);
            degraded.set(false);
        } else if (retried > 0 && published == 0) {
            if (consecutiveCycleFailures.incrementAndGet() >= 3) {
                degraded.set(true);
            }
        }

        return new RelayCycleSummary(reclaimed.size(), claimed.size(), published, retried, failed, stale);
    }

    private void runScheduledCycle() {
        try {
            relayOutboxBatch();
        } catch (Exception ex) {
            int failures = consecutiveCycleFailures.incrementAndGet();
            if (failures >= 2) {
                degraded.set(true);
            }
            log.error("Outbox relay cycle failed (consecutiveFailures={}): {}",
                    failures, RetryBackoffPolicy.sanitizeDiagnosticDetail(ex));
        }
    }

    private static ProducerRecord<String, String> buildProducerRecord(ClaimedContextOutboxEvent event) {
        ProducerRecord<String, String> record = new ProducerRecord<>(
                event.topic(),
                null,
                event.partitionKey(),
                event.payload()
        );
        record.headers().add(new RecordHeader("X-Vorix-Event-Id",
                event.eventId().toString().getBytes(StandardCharsets.UTF_8)));
        record.headers().add(new RecordHeader("X-Vorix-Event-Type",
                event.eventType().getBytes(StandardCharsets.UTF_8)));
        record.headers().add(new RecordHeader("X-Vorix-Event-Version",
                event.eventVersion().getBytes(StandardCharsets.UTF_8)));
        if (event.correlationId() != null && !event.correlationId().isBlank()) {
            record.headers().add(new RecordHeader("X-Correlation-Id",
                    event.correlationId().getBytes(StandardCharsets.UTF_8)));
        }
        return record;
    }
}
