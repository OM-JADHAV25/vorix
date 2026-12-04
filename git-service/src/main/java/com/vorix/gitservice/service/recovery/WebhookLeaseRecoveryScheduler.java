package com.vorix.gitservice.service.recovery;

import com.vorix.gitservice.config.WebhookRecoveryProperties;
import com.vorix.gitservice.domain.enums.WebhookClaimResult;
import com.vorix.gitservice.domain.repository.WebhookLeaseJdbcRepository.ReclaimedWebhookEvent;
import com.vorix.gitservice.service.WebhookClaim;
import com.vorix.gitservice.service.WebhookEventService;
import com.vorix.gitservice.service.WebhookExecutionService;
import io.micrometer.core.instrument.MeterRegistry;
import lombok.extern.slf4j.Slf4j;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;

import java.util.List;

@Component
@Slf4j
public class WebhookLeaseRecoveryScheduler {

    private final WebhookEventService webhookEventService;
    private final WebhookExecutionService webhookExecutionService;
    private final WebhookRecoveryProperties properties;
    private final MeterRegistry meterRegistry;

    public WebhookLeaseRecoveryScheduler(
            WebhookEventService webhookEventService,
            WebhookExecutionService webhookExecutionService,
            WebhookRecoveryProperties properties,
            ObjectProvider<MeterRegistry> meterRegistryProvider
    ) {
        this.webhookEventService = webhookEventService;
        this.webhookExecutionService = webhookExecutionService;
        this.properties = properties;
        this.meterRegistry = meterRegistryProvider != null ? meterRegistryProvider.getIfAvailable() : null;
    }

    @Scheduled(
            fixedDelayString = "${vorix.webhook.recovery.sweeper-interval:PT30S}",
            scheduler = "webhookRecoveryTaskScheduler"
    )
    public void scheduledRecoverExpiredLeases() {
        if (!properties.getRecovery().isSweeperEnabled()) {
            return;
        }
        recoverExpiredLeases();
    }

    public int recoverExpiredLeases() {
        int exhausted = webhookEventService.exhaustExpiredProcessingBatch();
        if (exhausted > 0) {
            incrementMetric("vorix.webhook.recovery.exhausted", exhausted);
            log.error("Transitioned {} expired GitHub webhook deliveries to terminal FAILED after exhausting max attempts.",
                    exhausted);
        }

        List<ReclaimedWebhookEvent> reclaimed = webhookEventService.reclaimExpiredProcessingBatch();
        if (reclaimed.isEmpty()) {
            return 0;
        }

        String instanceId = properties.getEffectiveInstanceId();
        incrementMetric("vorix.webhook.recovery.reclaimed", reclaimed.size());
        log.warn("Reclaimed {} expired PROCESSING GitHub webhook deliveries for recovery. Owner={}",
                reclaimed.size(), instanceId);

        for (ReclaimedWebhookEvent event : reclaimed) {
            WebhookClaim claim = new WebhookClaim(
                    WebhookClaimResult.ACQUIRED,
                    event.fencingToken(),
                    instanceId,
                    event.attemptCount()
            );
            try {
                webhookExecutionService.executeClaimed(
                        event.deliveryId(),
                        event.eventType(),
                        event.payload(),
                        claim
                );
            } catch (Exception ex) {
                log.error("Unexpected error recovering reclaimed GitHub webhook. DeliveryId={}",
                        event.deliveryId(), ex);
            }
        }

        return reclaimed.size();
    }

    private void incrementMetric(String name, int amount) {
        if (meterRegistry != null && amount > 0) {
            meterRegistry.counter(name).increment(amount);
        }
    }
}
