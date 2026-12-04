package com.vorix.gitservice.domain.model.event;

import com.vorix.gitservice.domain.model.analysis.AnalysisContext;

import java.time.Instant;
import java.util.UUID;

public record AnalysisRequestedEvent(
        UUID eventId,
        String eventVersion,
        Instant createdAt,
        AnalysisContext context,
        String deliveryId,
        String idempotencyKey
) {
    public AnalysisRequestedEvent(
            UUID eventId,
            String eventVersion,
            Instant createdAt,
            AnalysisContext context
    ) {
        this(eventId, eventVersion, createdAt, context, null, null);
    }
}
