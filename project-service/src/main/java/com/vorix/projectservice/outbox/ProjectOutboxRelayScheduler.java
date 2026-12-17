package com.vorix.projectservice.outbox;

import com.vorix.projectservice.outbox.ProjectOutboxJdbcRepository.ClaimedProjectOutboxEvent;
import lombok.extern.slf4j.Slf4j;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.header.internals.RecordHeader;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;

import java.nio.charset.StandardCharsets;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.TimeUnit;

@Slf4j
@Component
public class ProjectOutboxRelayScheduler {

    private final ProjectOutboxJdbcRepository outboxRepository;
    private final KafkaTemplate<String, String> kafkaTemplate;
    private final String instanceId = "project-service-" + UUID.randomUUID().toString().substring(0, 8);

    @Value("${vorix.project.outbox.relay-enabled:true}")
    private boolean relayEnabled;

    public ProjectOutboxRelayScheduler(
            ProjectOutboxJdbcRepository outboxRepository,
            KafkaTemplate<String, String> kafkaTemplate
    ) {
        this.outboxRepository = outboxRepository;
        this.kafkaTemplate = kafkaTemplate;
    }

    @Scheduled(fixedDelayString = "${vorix.project.outbox.poll-interval-ms:5000}")
    public void scheduledRelay() {
        if (!relayEnabled) {
            return;
        }
        relayPendingBatch();
    }

    public int relayPendingBatch() {
        List<ClaimedProjectOutboxEvent> claimed = outboxRepository.claimPendingForPublish(instanceId, 45L, 10, 20);
        int published = 0;
        for (ClaimedProjectOutboxEvent event : claimed) {
            try {
                ProducerRecord<String, String> record = new ProducerRecord<>(
                        event.topic(),
                        event.partitionKey(),
                        event.payload()
                );
                addHeader(record, "X-Vorix-Event-Id", event.eventId().toString());
                addHeader(record, "X-Vorix-Event-Type", event.eventType());
                addHeader(record, "X-Vorix-Event-Version", event.eventVersion());
                addHeader(record, "X-Vorix-Idempotency-Key", event.idempotencyKey());
                addHeader(record, "X-Correlation-Id", event.correlationId());
                addHeader(record, "X-Causation-Id", event.causationId());

                kafkaTemplate.send(record).get(10, TimeUnit.SECONDS);
                outboxRepository.markPublishedFenced(event.id(), event.fencingToken(), instanceId);
                published++;
            } catch (Exception ex) {
                if (ex instanceof InterruptedException) {
                    Thread.currentThread().interrupt();
                }
                log.warn("Project outbox publish failed for eventId={}: {}", event.eventId(), ex.getMessage());
                outboxRepository.scheduleRetryFenced(event.id(), event.fencingToken(), instanceId, 5.0, ex.getMessage());
            }
        }
        return published;
    }

    private static void addHeader(ProducerRecord<String, String> record, String key, String value) {
        if (value != null && !value.isBlank()) {
            record.headers().add(new RecordHeader(key, value.getBytes(StandardCharsets.UTF_8)));
        }
    }
}
