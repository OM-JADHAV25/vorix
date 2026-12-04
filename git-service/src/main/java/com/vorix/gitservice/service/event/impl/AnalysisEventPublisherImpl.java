package com.vorix.gitservice.service.event.impl;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.vorix.gitservice.config.KafkaTopicProperties;
import com.vorix.gitservice.domain.enums.OutboxEnqueueResult;
import com.vorix.gitservice.domain.model.event.AnalysisRequestedEvent;
import com.vorix.gitservice.domain.repository.AnalysisOutboxJdbcRepository;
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
    public void publish(AnalysisRequestedEvent event) {
        String topic = kafkaTopicProperties.getAnalysisRequest();
        String partitionKey = event.context().projectId().toString();
        String payloadJson = serializeEvent(event);

        WebhookLeaseHandle leaseHandle = WebhookExecutionContext.current();
        String deliveryId = event.deliveryId() != null
                ? event.deliveryId()
                : (leaseHandle != null ? leaseHandle.getDeliveryId() : "direct:" + event.eventId());
        String idempotencyKey = event.idempotencyKey() != null
                ? event.idempotencyKey()
                : event.eventId().toString();

        OutboxEnqueueResult result;
        if (leaseHandle != null) {
            leaseHandle.assertOwnership();
            result = outboxJdbcRepository.enqueueFenced(
                    UUID.randomUUID(),
                    deliveryId,
                    leaseHandle.getFencingToken(),
                    leaseHandle.getOwnerInstanceId(),
                    idempotencyKey,
                    event.eventId(),
                    topic,
                    partitionKey,
                    payloadJson
            );
        } else {
            result = outboxJdbcRepository.enqueueDirect(
                    UUID.randomUUID(),
                    deliveryId,
                    idempotencyKey,
                    event.eventId(),
                    topic,
                    partitionKey,
                    payloadJson
            );
        }

        if (result == OutboxEnqueueResult.ALREADY_ENQUEUED) {
            log.info("AnalysisRequestedEvent already in outbox (deduplicated). EventId={}, IdempotencyKey={}",
                    event.eventId(), idempotencyKey);
        } else {
            log.info("AnalysisRequestedEvent persisted to outbox. EventId={}, Topic={}, IdempotencyKey={}",
                    event.eventId(), topic, idempotencyKey);
        }
    }

    private String serializeEvent(AnalysisRequestedEvent event) {
        try {
            return objectMapper.writeValueAsString(event);
        } catch (JsonProcessingException ex) {
            throw new IllegalStateException("Failed to serialize AnalysisRequestedEvent for outbox. EventId=" + event.eventId(), ex);
        }
    }
}
