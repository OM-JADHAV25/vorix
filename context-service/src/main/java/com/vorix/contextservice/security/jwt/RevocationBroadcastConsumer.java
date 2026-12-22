package com.vorix.contextservice.security.jwt;

import com.vorix.contextservice.config.ContextSecurityProperties;
import com.vorix.contextservice.security.jwt.RevocationStateService.ApplyResult;
import jakarta.annotation.PostConstruct;
import jakarta.annotation.PreDestroy;
import lombok.extern.slf4j.Slf4j;
import org.apache.kafka.clients.consumer.Consumer;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.common.TopicPartition;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.config.KafkaListenerEndpointRegistry;
import org.springframework.kafka.listener.MessageListenerContainer;
import org.springframework.kafka.support.Acknowledgment;
import org.springframework.stereotype.Component;

import java.time.Duration;
import java.time.Instant;
import java.util.Collection;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;

/**
 * Per-replica emergency signing-key revocation consumer on vorix.security.key-revocations (AUDIT-01/02/04).
 *
 * Guarantees:
 * - Uses validated unique per-replica consumer group from ContextInstanceIdentity (zero shared fallback).
 * - Uses AckMode.MANUAL_IMMEDIATE: acknowledges a Kafka record ONLY AFTER PostgreSQL persistence
 *   commits (or after deterministic rejection of an invalid/forged/stale JWS poison record).
 * - On persistence retry exhaustion, never commits the offset; rewinds & pauses the listener container
 *   and automatically resumes once PostgreSQL recovers.
 * - Tracks partition high-watermarks on assignment so startup readiness waits until all revocation
 *   events published while offline have been replayed and durably persisted.
 */
@Slf4j
@Component
public class RevocationBroadcastConsumer {

    public static final String LISTENER_ID = "contextRevocationBroadcastListener";

    private final RevocationStateService revocationStateService;
    private final ContextSecurityProperties securityProperties;
    private final ObjectProvider<KafkaListenerEndpointRegistry> kafkaRegistryProvider;

    private final AtomicLong acceptedEvents = new AtomicLong(0L);
    private final AtomicLong rejectedEvents = new AtomicLong(0L);
    private final AtomicLong persistenceRetryExhaustions = new AtomicLong(0L);
    private final AtomicBoolean pausedForPersistenceRecovery = new AtomicBoolean(false);
    private final AtomicReference<Instant> lastProcessedAt = new AtomicReference<>();
    private final AtomicReference<String> lastError = new AtomicReference<>();

    private final Map<TopicPartition, Long> startupTargetEndOffsets = new ConcurrentHashMap<>();
    private final Map<TopicPartition, Long> processedNextOffsets = new ConcurrentHashMap<>();

    private ScheduledExecutorService recoveryScheduler;

    @Autowired
    public RevocationBroadcastConsumer(
            RevocationStateService revocationStateService,
            ContextSecurityProperties securityProperties,
            ObjectProvider<KafkaListenerEndpointRegistry> kafkaRegistryProvider
    ) {
        this.revocationStateService = revocationStateService;
        this.securityProperties = securityProperties;
        this.kafkaRegistryProvider = kafkaRegistryProvider;
    }

    public RevocationBroadcastConsumer(RevocationStateService revocationStateService) {
        this(revocationStateService, new ContextSecurityProperties(), null);
    }

    @PostConstruct
    void startRecoveryProbe() {
        if (!securityProperties.getRevocation().isKafkaEnabled()) {
            return;
        }
        long intervalMs = Math.max(200L, securityProperties.getRevocation().getRecoveryProbeInterval().toMillis());
        this.recoveryScheduler = Executors.newSingleThreadScheduledExecutor(r -> {
            Thread t = new Thread(r, "context-revocation-recovery");
            t.setDaemon(true);
            return t;
        });
        this.recoveryScheduler.scheduleAtFixedRate(
                this::attemptRecoveryIfHealthy,
                intervalMs,
                intervalMs,
                TimeUnit.MILLISECONDS
        );
    }

    @PreDestroy
    void stopRecoveryProbe() {
        if (recoveryScheduler != null) {
            recoveryScheduler.shutdownNow();
        }
    }

    @KafkaListener(
            id = LISTENER_ID,
            topics = "${vorix.security.revocation.topic:vorix.security.key-revocations}",
            groupId = "#{@contextInstanceIdentity.revocationConsumerGroupId()}",
            containerFactory = "revocationKafkaListenerContainerFactory",
            autoStartup = "${vorix.security.revocation.kafka-enabled:true}"
    )
    public void onRevocationEvent(ConsumerRecord<String, String> record, Acknowledgment acknowledgment) {
        lastProcessedAt.set(Instant.now());
        ApplyResult result = revocationStateService.applySignedRevocationJws(record.value(), "kafka-broadcast");
        if (result == ApplyResult.PERSISTENCE_FAILED) {
            lastError.set("PERSISTENCE_FAILED");
            // NEVER acknowledge before durable PostgreSQL persistence commits!
            throw new RevocationPersistenceException(
                    "Failed to durably persist verified revocation manifest at topic=" + record.topic()
                            + " partition=" + record.partition() + " offset=" + record.offset()
            );
        }

        if (result == ApplyResult.APPLIED || result == ApplyResult.IDEMPOTENT_DUPLICATE) {
            acceptedEvents.incrementAndGet();
            lastError.set(null);
        } else {
            // Poison / forged / stale / conflicting JWS: record metric/error and ack so consumer does not wedge
            rejectedEvents.incrementAndGet();
            lastError.set(result.name());
        }

        // Durable persistence (or deterministic rejection) completed -> acknowledge offset immediately
        if (acknowledgment != null) {
            acknowledgment.acknowledge();
        }
        recordProcessedOffset(new TopicPartition(record.topic(), record.partition()), record.offset() + 1L);
    }

    /**
     * Called from ConsumerAwareRebalanceListener on the Kafka consumer poll thread when partitions
     * are assigned. Captures broker endOffsets (high watermark) to guarantee offline revocations
     * are replayed before readiness transitions to UP.
     */
    public void onPartitionsAssigned(Consumer<?, ?> consumer, Collection<TopicPartition> partitions) {
        if (partitions == null || partitions.isEmpty()) {
            return;
        }
        try {
            Map<TopicPartition, Long> endOffsets = consumer.endOffsets(partitions, Duration.ofSeconds(5));
            boolean allCaughtUp = true;
            for (TopicPartition tp : partitions) {
                long hwm = endOffsets.getOrDefault(tp, 0L);
                long pos = consumer.position(tp, Duration.ofSeconds(5));
                if (!revocationStateService.hasVerifiedBaseline() && hwm > 0L && pos > 0L) {
                    consumer.seekToBeginning(List.of(tp));
                    pos = 0L;
                }
                startupTargetEndOffsets.put(tp, hwm);
                processedNextOffsets.put(tp, pos);
                if (pos < hwm) {
                    allCaughtUp = false;
                }
            }
            revocationStateService.markKafkaCatchUpComplete(allCaughtUp);
        } catch (Exception ex) {
            log.warn("Unable to inspect Kafka revocation partition endOffsets on assignment: {}", ex.getMessage());
            revocationStateService.markKafkaCatchUpComplete(false);
        }
    }

    public void onPartitionsRevoked(Collection<TopicPartition> partitions) {
        if (partitions == null) {
            return;
        }
        for (TopicPartition tp : partitions) {
            startupTargetEndOffsets.remove(tp);
            processedNextOffsets.remove(tp);
        }
    }

    /**
     * Invoked by ConsumerAwareRecordRecoverer after bounded persistence retries are exhausted.
     * Offset is rewound and NEVER committed; container pauses until PostgreSQL recovers.
     */
    public void onPersistenceRetriesExhausted(String topic, int partition, long offset) {
        persistenceRetryExhaustions.incrementAndGet();
        pausedForPersistenceRecovery.set(true);
        lastError.set("PERSISTENCE_RETRY_EXHAUSTED");
        revocationStateService.markPersistenceRetryExhausted();
        log.error("CRITICAL: Revocation persistence retries exhausted for topic={} partition={} offset={}. "
                + "Offset NOT committed; pausing revocation consumer until PostgreSQL recovers.", topic, partition, offset);
        MessageListenerContainer container = getListenerContainer();
        if (container != null && !container.isContainerPaused()) {
            container.pause();
        }
    }

    /**
     * Probes PostgreSQL health while paused for persistence recovery and resumes the consumer
     * container at the rewound unacknowledged offset once PostgreSQL is healthy again.
     */
    public boolean attemptRecoveryIfHealthy() {
        MessageListenerContainer container = getListenerContainer();
        if (container == null) {
            return false;
        }
        boolean needsResume = pausedForPersistenceRecovery.get()
                || container.isContainerPaused()
                || container.isPauseRequested();
        if (!needsResume || !revocationStateService.isPersistentStateHealthy()) {
            return false;
        }
        pausedForPersistenceRecovery.set(false);
        log.info("PostgreSQL revocation store healthy again; resuming paused revocation consumer at uncommitted offset.");
        container.resume();
        return true;
    }

    private void recordProcessedOffset(TopicPartition tp, long nextOffset) {
        processedNextOffsets.merge(tp, nextOffset, Math::max);
        if (startupTargetEndOffsets.isEmpty()) {
            revocationStateService.markKafkaCatchUpComplete(true);
            return;
        }
        boolean allCaughtUp = true;
        for (Map.Entry<TopicPartition, Long> entry : startupTargetEndOffsets.entrySet()) {
            long processed = processedNextOffsets.getOrDefault(entry.getKey(), 0L);
            if (processed < entry.getValue()) {
                allCaughtUp = false;
                break;
            }
        }
        if (allCaughtUp) {
            revocationStateService.markKafkaCatchUpComplete(true);
        }
    }

    private MessageListenerContainer getListenerContainer() {
        if (kafkaRegistryProvider == null) {
            return null;
        }
        KafkaListenerEndpointRegistry registry = kafkaRegistryProvider.getIfAvailable();
        return registry != null ? registry.getListenerContainer(LISTENER_ID) : null;
    }

    public long getAcceptedEvents() {
        return acceptedEvents.get();
    }

    public long getRejectedEvents() {
        return rejectedEvents.get();
    }

    public long getPersistenceRetryExhaustions() {
        return persistenceRetryExhaustions.get();
    }

    public boolean isPausedForPersistenceRecovery() {
        return pausedForPersistenceRecovery.get();
    }

    public Instant getLastProcessedAt() {
        return lastProcessedAt.get();
    }

    public String getLastError() {
        return lastError.get();
    }
}
