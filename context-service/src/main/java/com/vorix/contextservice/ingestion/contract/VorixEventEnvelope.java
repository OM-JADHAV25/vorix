package com.vorix.contextservice.ingestion.contract;

import java.time.Instant;
import java.util.UUID;

/**
 * Canonical Vorix v2.0 Kafka event envelope matching contracts/events/v2/event-envelope-v2.schema.json.
 */
public record VorixEventEnvelope<T>(
        UUID eventId,
        String eventType,
        String eventVersion,
        Instant occurredAt,
        String correlationId,
        String causationId,
        String idempotencyKey,
        String partitionKey,
        String aggregateId,
        T payload
) {
    public static final String VERSION_2_0 = "2.0";
}
