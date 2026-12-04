package com.vorix.gitservice.service;

import com.vorix.gitservice.config.WebhookRecoveryProperties;
import com.vorix.gitservice.domain.enums.FinalizeResult;
import com.vorix.gitservice.exception.webhook.WebhookOwnershipLostException;
import com.vorix.gitservice.processor.WebhookDispatcher;
import io.micrometer.core.instrument.MeterRegistry;
import lombok.extern.slf4j.Slf4j;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.scheduling.concurrent.ThreadPoolTaskScheduler;
import org.springframework.stereotype.Service;

import java.time.Duration;
import java.time.Instant;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

@Service
@Slf4j
public class WebhookExecutionService {

    private final WebhookEventService webhookEventService;
    private final WebhookDispatcher webhookDispatcher;
    private final ThreadPoolTaskScheduler heartbeatScheduler;
    private final WebhookRecoveryProperties properties;
    private final MeterRegistry meterRegistry;

    public WebhookExecutionService(
            WebhookEventService webhookEventService,
            WebhookDispatcher webhookDispatcher,
            @Qualifier("webhookLeaseHeartbeatScheduler") ThreadPoolTaskScheduler heartbeatScheduler,
            WebhookRecoveryProperties properties,
            ObjectProvider<MeterRegistry> meterRegistryProvider
    ) {
        this.webhookEventService = webhookEventService;
        this.webhookDispatcher = webhookDispatcher;
        this.heartbeatScheduler = heartbeatScheduler;
        this.properties = properties;
        this.meterRegistry = meterRegistryProvider != null ? meterRegistryProvider.getIfAvailable() : null;
    }

    public boolean executeClaimed(String deliveryId, String eventType, String payload, WebhookClaim claim) {
        long startNanos = System.nanoTime();
        WebhookLeaseHandle leaseHandle = new WebhookLeaseHandle(
                deliveryId,
                claim.fencingToken(),
                claim.ownerInstanceId(),
                Thread.currentThread()
        );

        AtomicReference<ScheduledFuture<?>> futureRef = new AtomicReference<>();
        ScheduledFuture<?> heartbeatFuture = startHeartbeat(leaseHandle, Instant.now(), futureRef);
        futureRef.set(heartbeatFuture);

        WebhookExecutionContext.bind(leaseHandle);
        try {
            webhookDispatcher.dispatch(eventType, payload);
            leaseHandle.assertOwnership();
        } catch (Exception ex) {
            if (isOwnershipLoss(ex, leaseHandle)) {
                log.warn("Aborted webhook execution due to lease ownership loss. DeliveryId={}, FencingToken={}",
                        deliveryId, claim.fencingToken(), ex);
                return false;
            }

            log.error("Failed to process GitHub webhook. Delivery ID: {}, Event Type: {}",
                    deliveryId, eventType, ex);
            try {
                webhookEventService.finalizeFailed(
                        deliveryId,
                        claim.fencingToken(),
                        claim.ownerInstanceId(),
                        formatErrorMessage(ex)
                );
            } catch (Exception markFailedEx) {
                log.error("Failed to persist FAILED status for GitHub webhook. Delivery ID: {}",
                        deliveryId, markFailedEx);
            }
            return false;
        } finally {
            leaseHandle.deactivate();
            if (heartbeatFuture != null) {
                heartbeatFuture.cancel(false);
            }
            WebhookExecutionContext.clear();
            // Clear interrupt flag on pooled servlet/scheduler thread if ownership loss interrupted it
            if (leaseHandle.isOwnershipLost()) {
                Thread.interrupted();
            }
            recordDispatchDuration(startNanos);
        }

        try {
            FinalizeResult finalizeResult = webhookEventService.finalizeProcessed(
                    deliveryId,
                    claim.fencingToken(),
                    claim.ownerInstanceId()
            );
            return finalizeResult != FinalizeResult.OWNERSHIP_LOST;
        } catch (Exception markProcessedEx) {
            log.error("Webhook dispatched successfully but failed to persist PROCESSED status. Delivery ID: {}",
                    deliveryId, markProcessedEx);
            return false;
        }
    }

    private ScheduledFuture<?> startHeartbeat(
            WebhookLeaseHandle leaseHandle,
            Instant startedAt,
            AtomicReference<ScheduledFuture<?>> futureRef
    ) {
        Duration interval = properties.getRecovery().getHeartbeatInterval();
        Duration maxProcessing = properties.getRecovery().getMaxProcessingDuration();
        int maxFailures = properties.getRecovery().getMaxConsecutiveRenewalFailures();
        AtomicInteger consecutiveFailures = new AtomicInteger(0);

        return heartbeatScheduler.scheduleWithFixedDelay(() -> {
            if (leaseHandle.isOwnershipLost()) {
                cancelSelf(futureRef);
                return;
            }

            if (Duration.between(startedAt, Instant.now()).compareTo(maxProcessing) >= 0) {
                log.error("Webhook processing exceeded max duration ({}). Interrupting worker. DeliveryId={}, FencingToken={}",
                        maxProcessing, leaseHandle.getDeliveryId(), leaseHandle.getFencingToken());
                incrementMetric("vorix.webhook.lease.deadline_exceeded");
                leaseHandle.markOwnershipLostAndInterrupt();
                cancelSelf(futureRef);
                return;
            }

            try {
                boolean renewed = webhookEventService.renewLease(
                        leaseHandle.getDeliveryId(),
                        leaseHandle.getFencingToken(),
                        leaseHandle.getOwnerInstanceId()
                );
                if (renewed) {
                    consecutiveFailures.set(0);
                    incrementMetric("vorix.webhook.lease.renewed");
                } else {
                    log.warn("Webhook lease renewal rejected (expired or reclaimed). Interrupting worker. DeliveryId={}, FencingToken={}",
                            leaseHandle.getDeliveryId(), leaseHandle.getFencingToken());
                    incrementMetric("vorix.webhook.lease.ownership_lost");
                    leaseHandle.markOwnershipLostAndInterrupt();
                    cancelSelf(futureRef);
                }
            } catch (Exception ex) {
                int failures = consecutiveFailures.incrementAndGet();
                incrementMetric("vorix.webhook.lease.renewal_failed");
                log.warn("Webhook lease renewal failed ({}/{}). DeliveryId={}, FencingToken={}",
                        failures, maxFailures, leaseHandle.getDeliveryId(), leaseHandle.getFencingToken(), ex);
                if (failures >= maxFailures) {
                    log.error("Consecutive webhook lease renewal failures reached threshold ({}). Interrupting worker. DeliveryId={}",
                            maxFailures, leaseHandle.getDeliveryId());
                    incrementMetric("vorix.webhook.lease.ownership_lost");
                    leaseHandle.markOwnershipLostAndInterrupt();
                    cancelSelf(futureRef);
                }
            }
        }, startedAt.plus(interval), interval);
    }

    private static void cancelSelf(AtomicReference<ScheduledFuture<?>> futureRef) {
        ScheduledFuture<?> future = futureRef.get();
        if (future != null) {
            future.cancel(false);
        }
    }

    private static boolean isOwnershipLoss(Throwable ex, WebhookLeaseHandle handle) {
        if (handle.isOwnershipLost()) {
            return true;
        }
        Throwable cursor = ex;
        while (cursor != null) {
            if (cursor instanceof WebhookOwnershipLostException || cursor instanceof InterruptedException) {
                return true;
            }
            cursor = cursor.getCause();
        }
        return false;
    }

    private void incrementMetric(String name) {
        if (meterRegistry != null) {
            meterRegistry.counter(name).increment();
        }
    }

    private void recordDispatchDuration(long startNanos) {
        if (meterRegistry != null) {
            meterRegistry.timer("vorix.webhook.dispatch.duration")
                    .record(System.nanoTime() - startNanos, TimeUnit.NANOSECONDS);
        }
    }

    private static String formatErrorMessage(Exception ex) {
        String message = ex.getMessage();
        if (message == null || message.isBlank()) {
            return ex.getClass().getSimpleName();
        }
        return ex.getClass().getSimpleName() + ": " + message;
    }
}
