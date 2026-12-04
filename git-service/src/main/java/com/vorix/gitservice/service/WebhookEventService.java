package com.vorix.gitservice.service;

import com.vorix.gitservice.domain.enums.FinalizeResult;
import com.vorix.gitservice.domain.enums.WebhookClaimResult;
import com.vorix.gitservice.domain.repository.WebhookLeaseJdbcRepository.ReclaimedWebhookEvent;

import java.util.List;

public interface WebhookEventService {

    WebhookClaimResult acquireForProcessing(String deliveryId, String eventType, String payload);

    void markProcessed(String deliveryId);

    void markFailed(String deliveryId, String errorMessage);

    default WebhookClaim claimForProcessing(String deliveryId, String eventType, String payload) {
        WebhookClaimResult result = acquireForProcessing(deliveryId, eventType, payload);
        return new WebhookClaim(result, 0L, null, result == WebhookClaimResult.ACQUIRED ? 1 : 0);
    }

    default boolean renewLease(String deliveryId, long fencingToken, String ownerInstanceId) {
        return true;
    }

    default FinalizeResult finalizeProcessed(String deliveryId, long fencingToken, String ownerInstanceId) {
        markProcessed(deliveryId);
        return FinalizeResult.TRANSITIONED;
    }

    default FinalizeResult finalizeFailed(
            String deliveryId,
            long fencingToken,
            String ownerInstanceId,
            String errorMessage
    ) {
        markFailed(deliveryId, errorMessage);
        return FinalizeResult.TRANSITIONED;
    }

    default List<ReclaimedWebhookEvent> reclaimExpiredProcessingBatch() {
        return List.of();
    }

    default int exhaustExpiredProcessingBatch() {
        return 0;
    }

    default boolean redriveFailed(String deliveryId) {
        return false;
    }
}
