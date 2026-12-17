package com.vorix.gitservice.service.event.impl;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.vorix.gitservice.config.KafkaTopicProperties;
import com.vorix.gitservice.domain.enums.OutboxEnqueueResult;
import com.vorix.gitservice.domain.model.event.VorixEventEnvelope;
import com.vorix.gitservice.domain.repository.AnalysisOutboxJdbcRepository;
import com.vorix.gitservice.domain.repository.AnalysisOutboxJdbcRepository.OutboxEnqueueCommand;
import com.vorix.gitservice.service.WebhookExecutionContext;
import com.vorix.gitservice.service.WebhookLeaseHandle;
import com.vorix.gitservice.service.event.AnalysisEventPublisher;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.stereotype.Service;

import java.util.UUID;

@Service
@RequiredArgsConstructor
@Slf4j
public class AnalysisEventPublisherImpl implements AnalysisEventPublisher {

    private final AnalysisOutboxJdbcRepository outboxJdbcRepository;
    private final KafkaTopicProperties kafkaTopicProperties;
    private final ObjectMapper objectMapper;

    @Override
    public void publish(VorixEventEnvelope<?> event) {
        String topic = kafkaTopicProperties.getEffectiveRepositoryEventsTopic();
        String payloadJson = serializeEvent(event);

        WebhookLeaseHandle leaseHandle = WebhookExecutionContext.current();
        String deliveryId = leaseHandle != null ? leaseHandle.getDeliveryId() : null;

        OutboxEnqueueCommand command = new OutboxEnqueueCommand(
                UUID.randomUUID(),
                deliveryId,
                event.idempotencyKey(),
                event.eventId(),
                event.eventType(),
                event.eventVersion(),
                event.correlationId(),
                event.causationId(),
                "REPOSITORY",
                event.aggregateId(),
                topic,
                event.partitionKey(),
                payloadJson
        );

        OutboxEnqueueResult result;
        if (leaseHandle != null) {
            leaseHandle.assertOwnership();
            result = outboxJdbcRepository.enqueueFenced(
                    command,
                    leaseHandle.getFencingToken(),
                    leaseHandle.getOwnerInstanceId()
            );
        } else {
            result = outboxJdbcRepository.enqueueDirect(command);
        }

        logEnqueueResult(event, topic, result);
    }

    @Override
    public void publishInCurrentTransaction(VorixEventEnvelope<?> event) {
        String topic = kafkaTopicProperties.getEffectiveRepositoryEventsTopic();
        String payloadJson = serializeEvent(event);

        OutboxEnqueueCommand command = new OutboxEnqueueCommand(
                UUID.randomUUID(),
                null,
                event.idempotencyKey(),
                event.eventId(),
                event.eventType(),
                event.eventVersion(),
                event.correlationId(),
                event.causationId(),
                "REPOSITORY",
                event.aggregateId(),
                topic,
                event.partitionKey(),
                payloadJson
        );

        OutboxEnqueueResult result = outboxJdbcRepository.enqueueInCurrentTransaction(command);
        logEnqueueResult(event, topic, result);
    }

    private void logEnqueueResult(VorixEventEnvelope<?> event, String topic, OutboxEnqueueResult result) {
        if (result == OutboxEnqueueResult.ALREADY_ENQUEUED) {
            log.info("Outbox event deduplicated. EventType={}, EventId={}, IdempotencyKey={}",
                    event.eventType(), event.eventId(), event.idempotencyKey());
        } else {
            log.info("Outbox event persisted. EventType={}, EventId={}, Topic={}, PartitionKey={}",
                    event.eventType(), event.eventId(), topic, event.partitionKey());
        }
    }

    private String serializeEvent(VorixEventEnvelope<?> event) {
        try {
            return objectMapper.writeValueAsString(event);
        } catch (JsonProcessingException ex) {
            throw new IllegalStateException("Failed to serialize VorixEventEnvelope for outbox. EventId=" + event.eventId(), ex);
        }
    }
}
