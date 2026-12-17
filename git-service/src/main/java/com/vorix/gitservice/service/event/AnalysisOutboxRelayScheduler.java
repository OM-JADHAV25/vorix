package com.vorix.gitservice.service.event;

import com.vorix.gitservice.config.WebhookRecoveryProperties;
import com.vorix.gitservice.domain.enums.FinalizeResult;
import com.vorix.gitservice.domain.repository.AnalysisOutboxJdbcRepository;
import com.vorix.gitservice.domain.repository.AnalysisOutboxJdbcRepository.ClaimedOutboxEvent;
import io.micrometer.core.instrument.MeterRegistry;
import lombok.extern.slf4j.Slf4j;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.header.internals.RecordHeader;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.dao.DataAccessException;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.support.SendResult;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;

import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.ThreadLocalRandom;
import java.util.concurrent.TimeUnit;

@Component
@Slf4j
public class AnalysisOutboxRelayScheduler {

    private static final int MAX_ERROR_LENGTH = 2000;

    private final AnalysisOutboxJdbcRepository outboxJdbcRepository;
    private final KafkaTemplate<String, String> kafkaTemplate;
    private final WebhookRecoveryProperties properties;
    private final MeterRegistry meterRegistry;

    public AnalysisOutboxRelayScheduler(
            AnalysisOutboxJdbcRepository outboxJdbcRepository,
            KafkaTemplate<String, String> kafkaTemplate,
            WebhookRecoveryProperties properties,
            ObjectProvider<MeterRegistry> meterRegistryProvider
    ) {
        this.outboxJdbcRepository = outboxJdbcRepository;
        this.kafkaTemplate = kafkaTemplate;
        this.properties = properties;
        this.meterRegistry = meterRegistryProvider != null ? meterRegistryProvider.getIfAvailable() : null;
    }

    @Scheduled(
            fixedDelayString = "${vorix.webhook.outbox.poll-interval:PT5S}",
            scheduler = "webhookRecoveryTaskScheduler"
    )
    public void scheduledRelayOutboxBatch() {
        if (!properties.getOutbox().isRelayEnabled()) {
            return;
        }
        relayOutboxBatch();
    }

    public int relayOutboxBatch() {
        String instanceId = properties.getEffectiveInstanceId();
        long outboxLeaseSeconds = Math.max(1L, properties.getOutbox().getLeaseDuration().toSeconds());
        int maxAttempts = properties.getOutbox().getMaxAttempts();
        int batchSize = properties.getOutbox().getBatchSize();

        int exhausted = outboxJdbcRepository.exhaustExpiredPublishing(maxAttempts, batchSize);
        if (exhausted > 0) {
            incrementMetric("vorix.outbox.terminal_failed", exhausted);
            log.error("Marked {} expired PUBLISHING outbox events as terminal FAILED after exhausting max attempts.", exhausted);
        }

        List<ClaimedOutboxEvent> toPublish = new ArrayList<>();
        toPublish.addAll(outboxJdbcRepository.reclaimExpiredPublishing(instanceId, outboxLeaseSeconds, maxAttempts, batchSize));
        toPublish.addAll(outboxJdbcRepository.claimPendingForPublish(instanceId, outboxLeaseSeconds, maxAttempts, batchSize));

        if (toPublish.isEmpty()) {
            return 0;
        }

        int publishedCount = 0;
        long sendTimeoutMs = properties.getOutbox().getKafkaSendTimeout().toMillis();

        // Kafka network I/O runs strictly outside any DB transaction; raw pre-serialized JSON is published directly
        for (ClaimedOutboxEvent claimed : toPublish) {
            try {
                ProducerRecord<String, String> record = buildProducerRecord(claimed);

                SendResult<String, String> sendResult = kafkaTemplate
                        .send(record)
                        .get(sendTimeoutMs, TimeUnit.MILLISECONDS);

                FinalizeResult finalizeResult = markPublishedWithRetry(claimed, instanceId);
                if (finalizeResult == FinalizeResult.OWNERSHIP_LOST) {
                    incrementMetric("vorix.outbox.ownership_lost", 1);
                    log.warn("Kafka send acknowledged but outbox lease was lost before markPublished. OutboxId={}, EventId={}, EventType={}",
                            claimed.id(), claimed.eventId(), claimed.eventType());
                } else {
                    publishedCount++;
                    incrementMetric("vorix.outbox.published", 1);
                    log.info("Published outbox event. OutboxId={}, EventId={}, EventType={}, Topic={}, Partition={}, Offset={}",
                            claimed.id(),
                            claimed.eventId(),
                            claimed.eventType(),
                            sendResult != null && sendResult.getRecordMetadata() != null
                                    ? sendResult.getRecordMetadata().topic() : claimed.topic(),
                            sendResult != null && sendResult.getRecordMetadata() != null
                                    ? sendResult.getRecordMetadata().partition() : -1,
                            sendResult != null && sendResult.getRecordMetadata() != null
                                    ? sendResult.getRecordMetadata().offset() : -1L);
                }
            } catch (Exception ex) {
                if (ex instanceof InterruptedException) {
                    Thread.currentThread().interrupt();
                }
                handlePublishFailure(claimed, instanceId, maxAttempts, ex);
            }
        }

        return publishedCount;
    }

    private FinalizeResult markPublishedWithRetry(ClaimedOutboxEvent claimed, String instanceId) {
        int maxRetries = Math.max(1, properties.getRecovery().getFinalizationMaxRetries());
        long baseDelayMs = Math.max(1L, properties.getRecovery().getFinalizationRetryBaseDelay().toMillis());
        DataAccessException lastEx = null;

        for (int attempt = 1; attempt <= maxRetries; attempt++) {
            try {
                return outboxJdbcRepository.markPublishedFenced(claimed.id(), claimed.fencingToken(), instanceId);
            } catch (DataAccessException ex) {
                lastEx = ex;
                log.warn("Transient DB error marking outbox PUBLISHED (attempt {}/{}). OutboxId={}, EventId={}",
                        attempt, maxRetries, claimed.id(), claimed.eventId(), ex);
                if (attempt < maxRetries) {
                    sleepQuietly(baseDelayMs * (1L << (attempt - 1)));
                }
            }
        }
        if (lastEx != null) {
            throw lastEx;
        }
        throw new IllegalStateException("Outbox finalization failed without a captured database exception");
    }

    private void handlePublishFailure(
            ClaimedOutboxEvent claimed,
            String instanceId,
            int maxAttempts,
            Exception ex
    ) {
        String errorMessage = sanitizeError(ex);
        try {
            if (claimed.attemptCount() >= maxAttempts) {
                FinalizeResult result = outboxJdbcRepository.markTerminalFailedFenced(
                        claimed.id(), claimed.fencingToken(), instanceId, errorMessage
                );
                if (result != FinalizeResult.OWNERSHIP_LOST) {
                    incrementMetric("vorix.outbox.terminal_failed", 1);
                    log.error("Outbox event exhausted max attempts ({}) and is now terminal FAILED. OutboxId={}, EventId={}, EventType={}",
                            maxAttempts, claimed.id(), claimed.eventId(), claimed.eventType(), ex);
                }
            } else {
                double backoffSeconds = computeBackoffWithJitterSeconds(claimed.attemptCount());
                FinalizeResult result = outboxJdbcRepository.scheduleRetryFenced(
                        claimed.id(), claimed.fencingToken(), instanceId, backoffSeconds, errorMessage
                );
                if (result != FinalizeResult.OWNERSHIP_LOST) {
                    incrementMetric("vorix.outbox.publish_failed", 1);
                    log.warn("Outbox Kafka publish failed (attempt {}/{}). Scheduled retry in {}s. OutboxId={}, EventId={}, EventType={}",
                            claimed.attemptCount(), maxAttempts, String.format("%.2f", backoffSeconds),
                            claimed.id(), claimed.eventId(), claimed.eventType(), ex);
                }
            }
        } catch (Exception dbEx) {
            log.error("Failed to record outbox publish failure; lease expiry will recover it. OutboxId={}, EventId={}",
                    claimed.id(), claimed.eventId(), dbEx);
        }
    }

    private double computeBackoffWithJitterSeconds(int attemptCount) {
        double baseSec = Math.max(1.0, properties.getOutbox().getRetryBaseBackoff().toMillis() / 1000.0);
        double maxSec = Math.max(baseSec, properties.getOutbox().getRetryMaxBackoff().toMillis() / 1000.0);
        int exponent = Math.max(0, Math.min(attemptCount - 1, 16));
        double delay = Math.min(baseSec * Math.pow(2.0, exponent), maxSec);
        double jitterFactor = 1.0 + ThreadLocalRandom.current().nextDouble(0.0, 0.20);
        return delay * jitterFactor;
    }

    public static ProducerRecord<String, String> buildProducerRecord(ClaimedOutboxEvent claimed) {
        ProducerRecord<String, String> record = new ProducerRecord<>(
                claimed.topic(),
                claimed.partitionKey(),
                claimed.payload()
        );
        addHeader(record, "X-Vorix-Event-Id", claimed.eventId().toString());
        addHeader(record, "X-Vorix-Event-Type", claimed.eventType());
        addHeader(record, "X-Vorix-Event-Version", claimed.eventVersion());
        addHeader(record, "X-Vorix-Idempotency-Key", claimed.idempotencyKey());
        addHeader(record, "X-Correlation-Id", claimed.correlationId());
        addHeader(record, "X-Causation-Id", claimed.causationId());
        addHeader(record, "X-GitHub-Delivery", claimed.deliveryId());
        return record;
    }

    private static void addHeader(ProducerRecord<String, String> record, String key, String value) {
        if (value != null && !value.isBlank()) {
            record.headers().add(new RecordHeader(key, value.getBytes(StandardCharsets.UTF_8)));
        }
    }

    private void incrementMetric(String name, int amount) {
        if (meterRegistry != null && amount > 0) {
            meterRegistry.counter(name).increment(amount);
        }
    }

    private static void sleepQuietly(long millis) {
        try {
            Thread.sleep(millis);
        } catch (InterruptedException ie) {
            Thread.currentThread().interrupt();
        }
    }

    private static String sanitizeError(Exception ex) {
        String msg = ex.getMessage();
        String combined = (msg == null || msg.isBlank())
                ? ex.getClass().getSimpleName()
                : ex.getClass().getSimpleName() + ": " + msg.trim();
        return combined.length() <= MAX_ERROR_LENGTH ? combined : combined.substring(0, MAX_ERROR_LENGTH);
    }
}
