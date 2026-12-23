package com.vorix.contextservice.infrastructure.observability;

import com.vorix.contextservice.domain.enums.IndexingJobStatus;
import com.vorix.contextservice.domain.enums.JobExecutionStage;
import com.vorix.contextservice.domain.enums.OutboxEventStatus;
import com.vorix.contextservice.persistence.repository.ContextOutboxJdbcRepository;
import com.vorix.contextservice.persistence.repository.IndexingJobJdbcRepository;
import io.micrometer.core.instrument.Gauge;
import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.Timer;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.stereotype.Component;

import java.util.EnumMap;
import java.util.Map;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;

/**
 * Low-cardinality Micrometer observability for C3 Kafka ingestion, leased job engine, and outbox.
 * Never attaches unbounded identifiers (projectId, repositoryId, eventId, userId, raw errors) to tags.
 */
@Component
public class ContextIngestionAndJobMetrics {

    private final MeterRegistry meterRegistry;
    private final AtomicLong maxObservedConsumerLag = new AtomicLong(0L);
    private final Map<IndexingJobStatus, AtomicLong> cachedJobCounts = new EnumMap<>(IndexingJobStatus.class);
    private final AtomicLong cachedPendingOutboxCount = new AtomicLong(0L);
    private final AtomicLong cachedOldestPendingOutboxSeconds = new AtomicLong(0L);

    public ContextIngestionAndJobMetrics(
            MeterRegistry meterRegistry,
            ObjectProvider<IndexingJobJdbcRepository> jobRepositoryProvider,
            ObjectProvider<ContextOutboxJdbcRepository> outboxRepositoryProvider
    ) {
        this.meterRegistry = meterRegistry;

        Gauge.builder("vorix.context.ingestion.consumer_lag", maxObservedConsumerLag, AtomicLong::get)
                .description("Max observed Kafka consumer lag across assigned business-event partitions")
                .register(meterRegistry);

        for (IndexingJobStatus status : IndexingJobStatus.values()) {
            AtomicLong holder = new AtomicLong(0L);
            cachedJobCounts.put(status, holder);
            Gauge.builder("vorix.context.jobs.count", holder, AtomicLong::get)
                    .tag("status", status.name())
                    .description("Count of context indexing jobs by lifecycle status")
                    .register(meterRegistry);
        }

        Gauge.builder("vorix.context.outbox.pending_count", cachedPendingOutboxCount, AtomicLong::get)
                .description("Count of pending context outbox records")
                .register(meterRegistry);

        Gauge.builder("vorix.context.outbox.oldest_pending_age_seconds", cachedOldestPendingOutboxSeconds, AtomicLong::get)
                .description("Age in seconds of the oldest pending context outbox record")
                .register(meterRegistry);
    }

    // --- Kafka Ingestion Metrics ---

    public void recordEventReceived(String channel, String eventType) {
        meterRegistry.counter("vorix.context.ingestion.events_received_total",
                "channel", safeTag(channel),
                "event_type", safeTag(eventType)).increment();
    }

    public void recordEventPersisted(String channel, String eventType) {
        meterRegistry.counter("vorix.context.ingestion.events_persisted_total",
                "channel", safeTag(channel),
                "event_type", safeTag(eventType)).increment();
    }

    public void recordEventDuplicate(String channel, String duplicateKind) {
        meterRegistry.counter("vorix.context.ingestion.events_duplicate_total",
                "channel", safeTag(channel),
                "duplicate_kind", safeTag(duplicateKind)).increment();
    }

    public void recordEventInvalid(String channel, String reason) {
        meterRegistry.counter("vorix.context.ingestion.events_invalid_total",
                "channel", safeTag(channel),
                "reason", safeTag(reason)).increment();
    }

    public void recordIngestionPersistenceFailure(String channel) {
        meterRegistry.counter("vorix.context.ingestion.persistence_failures_total",
                "channel", safeTag(channel)).increment();
    }

    public void recordDlqPublished(String channel) {
        meterRegistry.counter("vorix.context.ingestion.dlq_published_total",
                "channel", safeTag(channel)).increment();
    }

    public void recordDlqPublicationFailure(String channel) {
        meterRegistry.counter("vorix.context.ingestion.dlq_failures_total",
                "channel", safeTag(channel)).increment();
    }

    public void updateObservedConsumerLag(long lag) {
        maxObservedConsumerLag.set(Math.max(0L, lag));
    }

    public void recordIngestionLatency(String channel, String outcome, long durationNanos) {
        Timer.builder("vorix.context.ingestion.processing.duration")
                .tag("channel", safeTag(channel))
                .tag("outcome", safeTag(outcome))
                .register(meterRegistry)
                .record(Math.max(0L, durationNanos), TimeUnit.NANOSECONDS);
    }

    // --- Job Engine Metrics ---

    public void recordJobsClaimed(int count) {
        if (count > 0) {
            meterRegistry.counter("vorix.context.jobs.claimed_total").increment(count);
        }
    }

    public void recordJobSucceeded() {
        meterRegistry.counter("vorix.context.jobs.succeeded_total").increment();
    }

    public void recordJobRetryScheduled(JobExecutionStage stage) {
        meterRegistry.counter("vorix.context.jobs.retry_scheduled_total",
                "stage", stage != null ? stage.name() : "UNKNOWN").increment();
    }

    public void recordJobDeadLettered(JobExecutionStage stage) {
        meterRegistry.counter("vorix.context.jobs.dead_letter_total",
                "stage", stage != null ? stage.name() : "UNKNOWN").increment();
    }

    public void recordLeaseExpirations(int expiredCount, int recoveredCount, int deadLetteredCount) {
        if (expiredCount > 0) {
            meterRegistry.counter("vorix.context.jobs.lease_expirations_total").increment(expiredCount);
        }
        if (recoveredCount > 0) {
            meterRegistry.counter("vorix.context.jobs.lease_recoveries_total").increment(recoveredCount);
        }
        if (deadLetteredCount > 0) {
            meterRegistry.counter("vorix.context.jobs.dead_letter_total", "stage", "AUTHORITY_CHECK")
                    .increment(deadLetteredCount);
        }
    }

    public void recordStaleFenceRejection(String operation) {
        meterRegistry.counter("vorix.context.jobs.stale_fence_rejections_total",
                "operation", safeTag(operation)).increment();
    }

    public void recordJobExecutionDuration(String triggerType, String outcome, long durationNanos) {
        Timer.builder("vorix.context.jobs.execution.duration")
                .tag("trigger_type", safeTag(triggerType))
                .tag("outcome", safeTag(outcome))
                .register(meterRegistry)
                .record(Math.max(0L, durationNanos), TimeUnit.NANOSECONDS);
    }

    // --- Outbox Metrics ---

    public void recordOutboxPublished(int count) {
        if (count > 0) {
            meterRegistry.counter("vorix.context.outbox.published_total").increment(count);
        }
    }

    public void recordOutboxPublishFailure() {
        meterRegistry.counter("vorix.context.outbox.publish_failures_total").increment();
    }

    public void recordOutboxRetry() {
        meterRegistry.counter("vorix.context.outbox.retries_total").increment();
    }

    public void recordOutboxTerminalFailed(int count) {
        if (count > 0) {
            meterRegistry.counter("vorix.context.outbox.terminal_failed_total").increment(count);
        }
    }

    public void refreshGauges(
            IndexingJobJdbcRepository jobRepository,
            ContextOutboxJdbcRepository outboxRepository
    ) {
        try {
            Map<IndexingJobStatus, Long> counts = jobRepository.countByStatus();
            for (IndexingJobStatus status : IndexingJobStatus.values()) {
                cachedJobCounts.get(status).set(counts.getOrDefault(status, 0L));
            }
            cachedPendingOutboxCount.set(outboxRepository.countByStatus(OutboxEventStatus.PENDING));
            cachedOldestPendingOutboxSeconds.set((long) Math.max(0.0, outboxRepository.findOldestPendingAgeSeconds()));
        } catch (Exception ignored) {
            // Best-effort gauge refresh; health indicator surfaces DB unavailability directly
        }
    }

    private static String safeTag(String raw) {
        return (raw == null || raw.isBlank()) ? "UNKNOWN" : raw.trim();
    }
}
