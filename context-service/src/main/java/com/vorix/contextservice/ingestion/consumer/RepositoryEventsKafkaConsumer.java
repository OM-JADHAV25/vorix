package com.vorix.contextservice.ingestion.consumer;

import com.vorix.contextservice.ingestion.service.BusinessEventIngestionService;
import com.vorix.contextservice.security.correlation.CorrelationIdFilter;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.apache.kafka.clients.consumer.Consumer;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.header.Header;
import org.slf4j.MDC;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.support.Acknowledgment;
import org.springframework.stereotype.Component;

import java.nio.charset.StandardCharsets;
import java.util.List;
import java.util.Map;

/**
 * Shared-group Kafka consumer for vorix.git.repository.events (REPOSITORY_LINKED,
 * REPOSITORY_UNLINKED, PUSH_ANALYSIS_REQUESTED, PR_ANALYSIS_REQUESTED).
 * Acknowledges Kafka offset strictly AFTER durable PostgreSQL inbox + job commit.
 */
@Slf4j
@Component
@RequiredArgsConstructor
public class RepositoryEventsKafkaConsumer {

    private final BusinessEventIngestionService ingestionService;
    private final BusinessIngestionRecoveryCoordinator recoveryCoordinator;

    @KafkaListener(
            id = BusinessIngestionRecoveryCoordinator.REPO_LISTENER_ID,
            topics = "${vorix.context.kafka.repository-events-topic:vorix.git.repository.events}",
            groupId = "${vorix.context.kafka.consumer-group:context-service-ingestion}",
            containerFactory = "businessManualAckKafkaListenerContainerFactory",
            autoStartup = "${vorix.context.kafka.consumers-enabled:false}"
    )
    public void onRepositoryEvent(
            ConsumerRecord<String, String> record,
            Acknowledgment acknowledgment,
            Consumer<?, ?> consumer
    ) {
        String corr = extractSafeCorrelationId(record);
        if (corr != null) {
            MDC.put(CorrelationIdFilter.MDC_KEY, corr);
        }
        try {
            ingestionService.ingestRepositoryEvent(record.value());
            // Durable PostgreSQL commit succeeded -> acknowledge offset immediately
            if (acknowledgment != null) {
                acknowledgment.acknowledge();
            }
            updateLagBestEffort(record, consumer);
        } finally {
            MDC.remove(CorrelationIdFilter.MDC_KEY);
        }
    }

    private void updateLagBestEffort(ConsumerRecord<String, String> record, Consumer<?, ?> consumer) {
        if (consumer == null) {
            return;
        }
        try {
            TopicPartition tp = new TopicPartition(record.topic(), record.partition());
            Map<TopicPartition, Long> endOffsets = consumer.endOffsets(List.of(tp));
            long end = endOffsets.getOrDefault(tp, record.offset() + 1L);
            recoveryCoordinator.updateObservedLag(Math.max(0L, end - (record.offset() + 1L)));
        } catch (Exception ignored) {
        }
    }

    private static String extractSafeCorrelationId(ConsumerRecord<String, String> record) {
        if (record == null || record.headers() == null) {
            return null;
        }
        Header h = record.headers().lastHeader(CorrelationIdFilter.CORRELATION_HEADER);
        if (h == null || h.value() == null) {
            return null;
        }
        String candidate = new String(h.value(), StandardCharsets.UTF_8).trim();
        return CorrelationIdFilter.isValid(candidate) ? candidate : null;
    }
}
