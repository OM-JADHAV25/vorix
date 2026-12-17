package com.vorix.gitservice.service.analysis.impl;

import com.vorix.gitservice.domain.model.analysis.AnalysisContext;
import com.vorix.gitservice.domain.model.event.VorixEventEnvelope;
import com.vorix.gitservice.service.WebhookExecutionContext;
import com.vorix.gitservice.service.WebhookLeaseHandle;
import com.vorix.gitservice.service.analysis.AnalysisRequestService;
import com.vorix.gitservice.service.event.AnalysisEventFactory;
import com.vorix.gitservice.service.event.AnalysisEventPublisher;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.stereotype.Service;

@Service
@RequiredArgsConstructor
@Slf4j
public class AnalysisRequestServiceImpl implements AnalysisRequestService {

    private final AnalysisEventFactory analysisEventFactory;
    private final AnalysisEventPublisher analysisEventPublisher;

    @Override
    public void requestAnalysis(AnalysisContext analysisContext) {
        WebhookLeaseHandle leaseHandle = WebhookExecutionContext.current();
        String deliveryId = leaseHandle != null ? leaseHandle.getDeliveryId() : null;

        VorixEventEnvelope<?> event = analysisEventFactory.createAnalysisEvent(analysisContext, deliveryId);
        analysisEventPublisher.publish(event);

        log.info(
                "Analysis request enqueued. EventType={}, ProjectId={}, RepositoryId={}, LinkVersion={}, EventId={}, DeliveryId={}",
                event.eventType(),
                analysisContext.projectId(),
                analysisContext.repositoryId(),
                analysisContext.linkVersion(),
                event.eventId(),
                deliveryId
        );
    }
}
