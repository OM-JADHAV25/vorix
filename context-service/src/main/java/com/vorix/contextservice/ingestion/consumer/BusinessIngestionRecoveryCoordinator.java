package com.vorix.contextservice.ingestion.consumer;

import com.vorix.contextservice.config.ContextProperties;
import com.vorix.contextservice.infrastructure.observability.ContextIngestionAndJobMetrics;
import jakarta.annotation.PostConstruct;
import jakarta.annotation.PreDestroy;
import lombok.extern.slf4j.Slf4j;
import org.apache.kafka.common.PartitionInfo;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.kafka.config.KafkaListenerEndpointRegistry;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.listener.MessageListenerContainer;
import org.springframework.stereotype.Component;

import java.util.List;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;

/**
 * Coordinates pause-on-failure and automatic recovery for C3 business-event Kafka consumers,
 * completely isolated from C2's per-instance revocation consumer.
 *
 * Handles both:
 * 1. Transient PostgreSQL persistence outages (PAUSED_AWAITING_DB_RECOVERY).
 * 2. Failed/timed-out Kafka DLQ publication for permanent poison events (PAUSED_AWAITING_DLQ_RECOVERY).
 */
@Slf4j
@Component
public class BusinessIngestionRecoveryCoordinator {

    public static final String REPO_LISTENER_ID = "contextRepositoryEventsListener";
    public static final String PROJECT_LISTENER_ID = "contextProjectLifecycleListener";

    private static final Set<String> BUSINESS_LISTENER_IDS = Set.of(REPO_LISTENER_ID, PROJECT_LISTENER_ID);

    private final ContextProperties contextProperties;
    private final JdbcClient jdbcClient;
    private final ObjectProvider<KafkaListenerEndpointRegistry> kafkaRegistryProvider;
    private final ObjectProvider<KafkaTemplate<String, String>> kafkaTemplateProvider;
    private final ContextIngestionAndJobMetrics metrics;

    private final Set<String> pausedListenerIds = ConcurrentHashMap.newKeySet();
    private final Set<String> failedDlqTopics = ConcurrentHashMap.newKeySet();
    private final AtomicBoolean dbRecoveryPending = new AtomicBoolean(false);
    private final AtomicBoolean dlqRecoveryPending = new AtomicBoolean(false);
    private ScheduledExecutorService recoveryScheduler;

    public BusinessIngestionRecoveryCoordinator(
            ContextProperties contextProperties,
            JdbcClient jdbcClient,
            ObjectProvider<KafkaListenerEndpointRegistry> kafkaRegistryProvider,
            @Qualifier("contextKafkaTemplate") ObjectProvider<KafkaTemplate<String, String>> kafkaTemplateProvider,
            ContextIngestionAndJobMetrics metrics
    ) {
        this.contextProperties = contextProperties;
        this.jdbcClient = jdbcClient;
        this.kafkaRegistryProvider = kafkaRegistryProvider;
        this.kafkaTemplateProvider = kafkaTemplateProvider;
        this.metrics = metrics;
    }

    @PostConstruct
    void startRecoveryProbe() {
        if (!contextProperties.getKafka().isConsumersEnabled()) {
            return;
        }
        long intervalMs = Math.max(200L, contextProperties.getKafka().getRecoveryProbeInterval().toMillis());
        this.recoveryScheduler = Executors.newSingleThreadScheduledExecutor(r -> {
            Thread t = new Thread(r, "context-business-ingestion-recovery");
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

    public void onPersistenceRetriesExhausted(String topic, int partition, long offset) {
        dbRecoveryPending.set(true);
        String listenerId = resolveListenerIdForTopic(topic);
        pausedListenerIds.add(listenerId);
        log.error("Business ingestion persistence retries exhausted for topic={} partition={} offset={}. "
                + "Offset NOT committed; pausing listener {} until PostgreSQL recovers.", topic, partition, offset, listenerId);
        pauseContainer(listenerId);
    }

    public void onDlqPublicationFailed(String topic, int partition, long offset, String sanitizedReason) {
        dlqRecoveryPending.set(true);
        failedDlqTopics.add(topic + ".dlq");
        String listenerId = resolveListenerIdForTopic(topic);
        pausedListenerIds.add(listenerId);
        log.error("Business ingestion DLQ publication failed for topic={} partition={} offset={} reason={}. "
                + "Offset NOT committed; pausing listener {} until Kafka DLQ recovers.",
                topic, partition, offset, sanitizedReason, listenerId);
        pauseContainer(listenerId);
    }

    public boolean attemptRecoveryIfDatabaseHealthy() {
        return attemptRecoveryIfHealthy();
    }

    public boolean attemptRecoveryIfHealthy() {
        if (pausedListenerIds.isEmpty() && !dbRecoveryPending.get() && !dlqRecoveryPending.get()) {
            return false;
        }
        if (dbRecoveryPending.get() && !isDatabaseHealthy()) {
            return false;
        }
        if (dlqRecoveryPending.get() && !isKafkaDlqHealthy()) {
            return false;
        }
        boolean resumedAny = false;
        for (String listenerId : BUSINESS_LISTENER_IDS) {
            MessageListenerContainer container = getContainer(listenerId);
            if (container != null && (pausedListenerIds.remove(listenerId) || container.isContainerPaused() || container.isPauseRequested())) {
                log.info("Dependencies healthy again; resuming paused business ingestion listener {}.", listenerId);
                container.resume();
                resumedAny = true;
            }
        }
        if (pausedListenerIds.isEmpty()) {
            dbRecoveryPending.set(false);
            dlqRecoveryPending.set(false);
            failedDlqTopics.clear();
        }
        return resumedAny;
    }

    public boolean isPausedForDatabaseRecovery() {
        return dbRecoveryPending.get();
    }

    public boolean isPausedForDlqRecovery() {
        return dlqRecoveryPending.get();
    }

    public boolean isPausedForAnyRecovery() {
        return dbRecoveryPending.get() || dlqRecoveryPending.get() || !pausedListenerIds.isEmpty();
    }

    public boolean isDatabaseHealthy() {
        try {
            Integer ok = jdbcClient.sql("SELECT 1").query(Integer.class).optional().orElse(0);
            return ok == 1;
        } catch (Exception ex) {
            return false;
        }
    }

    public boolean isKafkaDlqHealthy() {
        if (!contextProperties.getKafka().isDlqEnabled()) {
            return false;
        }
        KafkaTemplate<String, String> template = kafkaTemplateProvider != null ? kafkaTemplateProvider.getIfAvailable() : null;
        if (template == null) {
            return false;
        }
        Set<String> topicsToCheck = failedDlqTopics.isEmpty()
                ? Set.of(contextProperties.getKafka().getRepositoryEventsTopic() + ".dlq")
                : Set.copyOf(failedDlqTopics);
        try {
            for (String dlqTopic : topicsToCheck) {
                List<PartitionInfo> partitions = template.partitionsFor(dlqTopic);
                if (partitions == null || partitions.isEmpty()) {
                    return false;
                }
            }
            return true;
        } catch (Exception ex) {
            return false;
        }
    }

    public boolean areEnabledConsumersRunning() {
        if (!contextProperties.getKafka().isConsumersEnabled()) {
            return true;
        }
        if (isPausedForAnyRecovery()) {
            return false;
        }
        KafkaListenerEndpointRegistry registry = kafkaRegistryProvider != null ? kafkaRegistryProvider.getIfAvailable() : null;
        if (registry == null) {
            return false;
        }
        for (String id : BUSINESS_LISTENER_IDS) {
            MessageListenerContainer c = registry.getListenerContainer(id);
            if (c == null || !c.isRunning() || c.isContainerPaused()) {
                return false;
            }
        }
        return true;
    }

    public void updateObservedLag(long lag) {
        metrics.updateObservedConsumerLag(lag);
    }

    private void pauseContainer(String listenerId) {
        MessageListenerContainer container = getContainer(listenerId);
        if (container != null && !container.isContainerPaused()) {
            container.pause();
        }
    }

    private MessageListenerContainer getContainer(String listenerId) {
        KafkaListenerEndpointRegistry registry = kafkaRegistryProvider != null ? kafkaRegistryProvider.getIfAvailable() : null;
        return registry != null ? registry.getListenerContainer(listenerId) : null;
    }

    private String resolveListenerIdForTopic(String topic) {
        if (contextProperties.getKafka().getProjectLifecycleTopic().equals(topic)) {
            return PROJECT_LISTENER_ID;
        }
        return REPO_LISTENER_ID;
    }
}
