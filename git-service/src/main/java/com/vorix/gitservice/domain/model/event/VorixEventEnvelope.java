package com.vorix.gitservice.domain.model.event;

import java.time.Instant;
import java.util.UUID;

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
