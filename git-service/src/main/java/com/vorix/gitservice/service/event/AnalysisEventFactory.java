package com.vorix.gitservice.service.event;

import com.vorix.gitservice.domain.model.analysis.AnalysisContext;
import com.vorix.gitservice.domain.model.event.AnalysisRequestedEvent;
import org.springframework.stereotype.Component;

import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.util.UUID;

@Component
public class AnalysisEventFactory {

    public AnalysisRequestedEvent create(AnalysisContext context) {
        return create(context, null, null);
    }

    public AnalysisRequestedEvent create(AnalysisContext context, String deliveryId, String idempotencyKey) {
        UUID eventId = (idempotencyKey != null && !idempotencyKey.isBlank())
                ? UUID.nameUUIDFromBytes(idempotencyKey.getBytes(StandardCharsets.UTF_8))
                : UUID.randomUUID();

        return new AnalysisRequestedEvent(
                eventId,
                "ANALYSIS_REQUESTED",
                Instant.now(),
                context,
                deliveryId,
                idempotencyKey
        );
    }
}
