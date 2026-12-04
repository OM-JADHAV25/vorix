package com.vorix.gitservice.service;

import com.vorix.gitservice.domain.enums.WebhookClaimResult;

public record WebhookClaim(
        WebhookClaimResult result,
        long fencingToken,
        String ownerInstanceId,
        int attemptCount
) {
    public boolean isAcquired() {
        return result == WebhookClaimResult.ACQUIRED;
    }
}
