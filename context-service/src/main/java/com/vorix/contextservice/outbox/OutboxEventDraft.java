package com.vorix.contextservice.outbox;

import java.util.Map;
import java.util.UUID;

/**
 * Domain-level outbox event draft enqueued atomically inside a PostgreSQL transaction
 * (e.g., alongside fenced job completion).
 */
public record OutboxEventDraft(
        String topic,
        String partitionKey,
        String aggregateType,
        String aggregateId,
        String eventType,
        String idempotencyKey,
        UUID eventId,
        String correlationId,
        String causationId,
        Map<String, Object> payload
) {
}
