package com.vorix.gitservice.service;

import com.vorix.gitservice.domain.enums.WebhookClaimResult;

public interface WebhookEventService {

    WebhookClaimResult acquireForProcessing(String deliveryId, String eventType, String payload);

    void markProcessed(String deliveryId);

    void markFailed(String deliveryId, String errorMessage);
}
