package com.vorix.gitservice.service.impl;

import com.vorix.gitservice.config.WebhookRecoveryProperties;
import com.vorix.gitservice.domain.enums.FinalizeResult;
import com.vorix.gitservice.domain.enums.WebhookClaimResult;
import com.vorix.gitservice.domain.enums.WebhookStatus;
import com.vorix.gitservice.domain.model.WebhookEvent;
import com.vorix.gitservice.domain.repository.WebhookEventRepository;
import com.vorix.gitservice.domain.repository.WebhookLeaseJdbcRepository;
import com.vorix.gitservice.domain.repository.WebhookLeaseJdbcRepository.ClaimSnapshot;
import com.vorix.gitservice.domain.repository.WebhookLeaseJdbcRepository.ReclaimedWebhookEvent;
import com.vorix.gitservice.service.WebhookClaim;
import com.vorix.gitservice.service.WebhookEventService;
import io.micrometer.core.instrument.MeterRegistry;
import lombok.extern.slf4j.Slf4j;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.dao.DataAccessException;
import org.springframework.dao.DataIntegrityViolationException;
import org.springframework.stereotype.Service;
import org.springframework.transaction.PlatformTransactionManager;
import org.springframework.transaction.TransactionDefinition;
import org.springframework.transaction.support.TransactionTemplate;

import java.time.LocalDateTime;
import java.util.List;
import java.util.Optional;
import java.util.UUID;

@Service
@Slf4j
public class WebhookEventServiceImpl implements WebhookEventService {

    private static final int MAX_ERROR_MESSAGE_LENGTH = 2000;
    private static final String DEFAULT_ERROR_MESSAGE = "Webhook processing failed";

    private final WebhookEventRepository webhookEventRepository;
    private final WebhookLeaseJdbcRepository leaseJdbcRepository;
    private final WebhookRecoveryProperties recoveryProperties;
    private final MeterRegistry meterRegistry;
    private final TransactionTemplate requiresNewTx;

    public WebhookEventServiceImpl(
            WebhookEventRepository webhookEventRepository,
            PlatformTransactionManager transactionManager
    ) {
        this.webhookEventRepository = webhookEventRepository;
        this.leaseJdbcRepository = null;
        this.recoveryProperties = new WebhookRecoveryProperties();
        this.recoveryProperties.validate();
        this.meterRegistry = null;
        this.requiresNewTx = createRequiresNewTemplate(transactionManager);
    }

    @Autowired
    public WebhookEventServiceImpl(
            WebhookEventRepository webhookEventRepository,
            WebhookLeaseJdbcRepository leaseJdbcRepository,
            PlatformTransactionManager transactionManager,
            WebhookRecoveryProperties recoveryProperties,
            ObjectProvider<MeterRegistry> meterRegistryProvider
    ) {
        this.webhookEventRepository = webhookEventRepository;
        this.leaseJdbcRepository = leaseJdbcRepository;
        this.recoveryProperties = recoveryProperties;
        this.meterRegistry = meterRegistryProvider != null ? meterRegistryProvider.getIfAvailable() : null;
        this.requiresNewTx = createRequiresNewTemplate(transactionManager);
    }

    @Override
    public WebhookClaimResult acquireForProcessing(String deliveryId, String eventType, String payload) {
        return claimForProcessing(deliveryId, eventType, payload).result();
    }

    @Override
    public WebhookClaim claimForProcessing(String deliveryId, String eventType, String payload) {
        String normalizedDeliveryId = requireNonBlank(deliveryId, "GitHub delivery ID is required");
        String normalizedEventType = requireNonBlank(eventType, "GitHub event type is required");
        if (payload == null) {
            throw new IllegalArgumentException("Webhook payload is required");
        }

        if (leaseJdbcRepository == null) {
            WebhookClaimResult legacyResult = acquireLegacy(normalizedDeliveryId, normalizedEventType, payload);
            return new WebhookClaim(
                    legacyResult,
                    legacyResult == WebhookClaimResult.ACQUIRED ? 1L : 0L,
                    recoveryProperties.getEffectiveInstanceId(),
                    legacyResult == WebhookClaimResult.ACQUIRED ? 1 : 0
            );
        }

        WebhookClaim existingClaim = requiresNewTx.execute(
                status -> tryClaimOrResolveExistingWithLease(normalizedDeliveryId)
        );
        if (existingClaim != null) {
            return existingClaim;
        }

        String instanceId = recoveryProperties.getEffectiveInstanceId();
        long leaseSeconds = Math.max(1L, recoveryProperties.getRecovery().getLeaseDuration().toSeconds());

        try {
            requiresNewTx.executeWithoutResult(status ->
                    leaseJdbcRepository.insertProcessing(
                            UUID.randomUUID(),
                            normalizedDeliveryId,
                            normalizedEventType,
                            payload,
                            instanceId,
                            leaseSeconds
                    )
            );

            log.info("Acquired new GitHub webhook for processing. DeliveryId={}, EventType={}, Owner={}, FencingToken=1",
                    normalizedDeliveryId, normalizedEventType, instanceId);
            return new WebhookClaim(WebhookClaimResult.ACQUIRED, 1L, instanceId, 1);

        } catch (DataIntegrityViolationException ex) {
            log.debug("Concurrent insert conflict detected for DeliveryId={}. Resolving existing state.",
                    normalizedDeliveryId, ex);

            WebhookClaim conflictClaim = requiresNewTx.execute(
                    status -> tryClaimOrResolveExistingWithLease(normalizedDeliveryId)
            );
            if (conflictClaim != null) {
                return conflictClaim;
            }

            // Not a duplicate delivery_id conflict (e.g. invalid JSONB or column constraint violation).
            throw ex;
        }
    }

    @Override
    public void markProcessed(String deliveryId) {
        String normalizedDeliveryId = requireNonBlank(deliveryId, "GitHub delivery ID is required");

        Integer updated = requiresNewTx.execute(status -> {
            LocalDateTime now = LocalDateTime.now();
            return webhookEventRepository.markAsProcessed(normalizedDeliveryId, now, now);
        });

        if (updated != null && updated == 1) {
            log.info("Marked GitHub webhook as PROCESSED. DeliveryId={}", normalizedDeliveryId);
        } else {
            log.warn("Could not mark GitHub webhook as PROCESSED (not in PROCESSING state). DeliveryId={}",
                    normalizedDeliveryId);
        }
    }

    @Override
    public void markFailed(String deliveryId, String errorMessage) {
        String normalizedDeliveryId = requireNonBlank(deliveryId, "GitHub delivery ID is required");
        String sanitizedError = sanitizeErrorMessage(errorMessage);

        Integer updated = requiresNewTx.execute(status ->
                webhookEventRepository.markAsFailed(normalizedDeliveryId, sanitizedError, LocalDateTime.now())
        );

        if (updated != null && updated == 1) {
            log.warn("Marked GitHub webhook as FAILED. DeliveryId={}, Error={}",
                    normalizedDeliveryId, sanitizedError);
        } else {
            log.warn("Could not mark GitHub webhook as FAILED (not in PROCESSING state). DeliveryId={}",
                    normalizedDeliveryId);
        }
    }

    @Override
    public boolean renewLease(String deliveryId, long fencingToken, String ownerInstanceId) {
        if (leaseJdbcRepository == null) {
            return true;
        }
        String normalizedDeliveryId = requireNonBlank(deliveryId, "GitHub delivery ID is required");
        long leaseSeconds = Math.max(1L, recoveryProperties.getRecovery().getLeaseDuration().toSeconds());

        Integer updated = requiresNewTx.execute(status ->
                leaseJdbcRepository.renewLease(normalizedDeliveryId, fencingToken, ownerInstanceId, leaseSeconds)
        );
        return updated != null && updated == 1;
    }

    @Override
    public FinalizeResult finalizeProcessed(String deliveryId, long fencingToken, String ownerInstanceId) {
        if (leaseJdbcRepository == null) {
            markProcessed(deliveryId);
            return FinalizeResult.TRANSITIONED;
        }
        String normalizedDeliveryId = requireNonBlank(deliveryId, "GitHub delivery ID is required");

        return executeFinalizationWithRetry(
                normalizedDeliveryId,
                "markProcessed",
                () -> requiresNewTx.execute(status ->
                        leaseJdbcRepository.markProcessedFenced(normalizedDeliveryId, fencingToken, ownerInstanceId)
                )
        );
    }

    @Override
    public FinalizeResult finalizeFailed(
            String deliveryId,
            long fencingToken,
            String ownerInstanceId,
            String errorMessage
    ) {
        if (leaseJdbcRepository == null) {
            markFailed(deliveryId, errorMessage);
            return FinalizeResult.TRANSITIONED;
        }
        String normalizedDeliveryId = requireNonBlank(deliveryId, "GitHub delivery ID is required");
        String sanitized = sanitizeErrorMessage(errorMessage);

        return executeFinalizationWithRetry(
                normalizedDeliveryId,
                "markFailed",
                () -> requiresNewTx.execute(status ->
                        leaseJdbcRepository.markFailedFenced(normalizedDeliveryId, fencingToken, ownerInstanceId, sanitized)
                )
        );
    }

    @Override
    public List<ReclaimedWebhookEvent> reclaimExpiredProcessingBatch() {
        if (leaseJdbcRepository == null) {
            return List.of();
        }
        String instanceId = recoveryProperties.getEffectiveInstanceId();
        long leaseSeconds = Math.max(1L, recoveryProperties.getRecovery().getLeaseDuration().toSeconds());
        int maxAttempts = recoveryProperties.getRecovery().getMaxAttempts();
        int batchSize = recoveryProperties.getRecovery().getSweeperBatchSize();

        List<ReclaimedWebhookEvent> reclaimed = requiresNewTx.execute(status ->
                leaseJdbcRepository.reclaimExpiredProcessingBatch(instanceId, leaseSeconds, maxAttempts, batchSize)
        );
        return reclaimed != null ? reclaimed : List.of();
    }

    @Override
    public int exhaustExpiredProcessingBatch() {
        if (leaseJdbcRepository == null) {
            return 0;
        }
        int maxAttempts = recoveryProperties.getRecovery().getMaxAttempts();
        int batchSize = recoveryProperties.getRecovery().getSweeperBatchSize();

        Integer exhausted = requiresNewTx.execute(status ->
                leaseJdbcRepository.exhaustExpiredProcessingBatch(maxAttempts, batchSize)
        );
        return exhausted != null ? exhausted : 0;
    }

    @Override
    public boolean redriveFailed(String deliveryId) {
        if (leaseJdbcRepository == null) {
            return false;
        }
        String normalizedDeliveryId = requireNonBlank(deliveryId, "GitHub delivery ID is required");
        Integer updated = requiresNewTx.execute(status -> leaseJdbcRepository.redriveFailed(normalizedDeliveryId));
        return updated != null && updated == 1;
    }

    private FinalizeResult executeFinalizationWithRetry(
            String deliveryId,
            String operationName,
            java.util.function.Supplier<FinalizeResult> action
    ) {
        int maxRetries = Math.max(1, recoveryProperties.getRecovery().getFinalizationMaxRetries());
        long baseDelayMs = Math.max(1L, recoveryProperties.getRecovery().getFinalizationRetryBaseDelay().toMillis());
        DataAccessException lastException = null;

        for (int attempt = 1; attempt <= maxRetries; attempt++) {
            try {
                FinalizeResult result = action.get();
                if (result == FinalizeResult.ALREADY_FINALIZED_BY_SAME_TOKEN) {
                    log.info("Ambiguous commit resolved idempotently via same fencing token during {}. DeliveryId={}",
                            operationName, deliveryId);
                } else if (result == FinalizeResult.OWNERSHIP_LOST) {
                    log.warn("Refused {} due to ownership loss or expired lease. DeliveryId={}",
                            operationName, deliveryId);
                }
                return result;
            } catch (DataAccessException ex) {
                lastException = ex;
                incrementMetric("vorix.webhook.mark_processed.retried");
                log.warn("Transient DB error during {} (attempt {}/{}). DeliveryId={}",
                        operationName, attempt, maxRetries, deliveryId, ex);
                if (attempt < maxRetries) {
                    sleepQuietly(baseDelayMs * (1L << (attempt - 1)));
                }
            }
        }

        incrementMetric("vorix.webhook.mark_processed.failed");
        if (lastException != null) {
            throw lastException;
        }
        throw new IllegalStateException("Webhook finalization failed without a captured database exception");
    }

    private WebhookClaim tryClaimOrResolveExistingWithLease(String deliveryId) {
        Optional<WebhookEvent> existingOpt = webhookEventRepository.findByDeliveryId(deliveryId);
        if (existingOpt.isEmpty()) {
            return null;
        }

        WebhookEvent existing = existingOpt.get();
        if (existing.getStatus() == WebhookStatus.PROCESSED) {
            log.info("Duplicate GitHub webhook ignored (already PROCESSED). DeliveryId={}", deliveryId);
            return new WebhookClaim(WebhookClaimResult.ALREADY_PROCESSED, existing.getFencingToken(), existing.getLockedBy(), existing.getAttemptCount());
        }

        String instanceId = recoveryProperties.getEffectiveInstanceId();
        long leaseSeconds = Math.max(1L, recoveryProperties.getRecovery().getLeaseDuration().toSeconds());
        int maxAttempts = recoveryProperties.getRecovery().getMaxAttempts();
        boolean inlineReclaimEnabled = recoveryProperties.getRecovery().isInlineReclaimEnabled();

        Optional<ClaimSnapshot> claimed = leaseJdbcRepository.claimExistingForProcessing(
                deliveryId, instanceId, leaseSeconds, maxAttempts, inlineReclaimEnabled
        );
        if (claimed.isPresent()) {
            ClaimSnapshot snapshot = claimed.get();
            log.info("Claimed existing GitHub webhook from status {}. DeliveryId={}, Owner={}, AttemptCount={}, FencingToken={}",
                    existing.getStatus(), deliveryId, instanceId, snapshot.attemptCount(), snapshot.fencingToken());
            return new WebhookClaim(WebhookClaimResult.ACQUIRED, snapshot.fencingToken(), instanceId, snapshot.attemptCount());
        }

        return webhookEventRepository.findByDeliveryId(deliveryId)
                .map(refreshed -> {
                    if (refreshed.getStatus() == WebhookStatus.PROCESSED) {
                        log.info("Duplicate GitHub webhook ignored (already PROCESSED). DeliveryId={}", deliveryId);
                        return new WebhookClaim(WebhookClaimResult.ALREADY_PROCESSED, refreshed.getFencingToken(), refreshed.getLockedBy(), refreshed.getAttemptCount());
                    }
                    log.info("Duplicate GitHub webhook ignored (status={}, attemptCount={}). DeliveryId={}",
                            refreshed.getStatus(), refreshed.getAttemptCount(), deliveryId);
                    return new WebhookClaim(WebhookClaimResult.IN_PROGRESS, refreshed.getFencingToken(), refreshed.getLockedBy(), refreshed.getAttemptCount());
                })
                .orElse(new WebhookClaim(WebhookClaimResult.IN_PROGRESS, 0L, null, 0));
    }

    private WebhookClaimResult acquireLegacy(String deliveryId, String eventType, String payload) {
        WebhookClaimResult existingResult = requiresNewTx.execute(
                status -> tryClaimOrResolveExistingLegacy(deliveryId)
        );
        if (existingResult != null) {
            return existingResult;
        }

        try {
            requiresNewTx.executeWithoutResult(status -> {
                LocalDateTime now = LocalDateTime.now();
                WebhookEvent event = WebhookEvent.builder()
                        .deliveryId(deliveryId)
                        .eventType(eventType)
                        .payload(payload)
                        .status(WebhookStatus.PROCESSING)
                        .receivedAt(now)
                        .updatedAt(now)
                        .attemptCount(1)
                        .build();

                webhookEventRepository.saveAndFlush(event);
            });

            log.info("Acquired new GitHub webhook for processing. DeliveryId={}, EventType={}", deliveryId, eventType);
            return WebhookClaimResult.ACQUIRED;

        } catch (DataIntegrityViolationException ex) {
            log.debug("Concurrent insert conflict detected for DeliveryId={}. Resolving existing state.", deliveryId, ex);

            WebhookClaimResult conflictResult = requiresNewTx.execute(
                    status -> tryClaimOrResolveExistingLegacy(deliveryId)
            );
            if (conflictResult != null) {
                return conflictResult;
            }
            throw ex;
        }
    }

    private WebhookClaimResult tryClaimOrResolveExistingLegacy(String deliveryId) {
        return webhookEventRepository.findByDeliveryId(deliveryId)
                .map(existing -> resolveExistingLegacy(deliveryId, existing))
                .orElse(null);
    }

    private WebhookClaimResult resolveExistingLegacy(String deliveryId, WebhookEvent existing) {
        return switch (existing.getStatus()) {
            case PROCESSED -> {
                log.info("Duplicate GitHub webhook ignored (already PROCESSED). DeliveryId={}", deliveryId);
                yield WebhookClaimResult.ALREADY_PROCESSED;
            }
            case PROCESSING -> {
                log.info("Duplicate GitHub webhook ignored (currently PROCESSING). DeliveryId={}", deliveryId);
                yield WebhookClaimResult.IN_PROGRESS;
            }
            case PENDING, FAILED -> {
                int updated = webhookEventRepository.claimExistingForProcessing(deliveryId, LocalDateTime.now());
                if (updated == 1) {
                    log.info("Re-acquired GitHub webhook for processing from status {}. DeliveryId={}",
                            existing.getStatus(), deliveryId);
                    yield WebhookClaimResult.ACQUIRED;
                }

                yield webhookEventRepository.findByDeliveryId(deliveryId)
                        .map(refreshed -> refreshed.getStatus() == WebhookStatus.PROCESSED
                                ? WebhookClaimResult.ALREADY_PROCESSED
                                : WebhookClaimResult.IN_PROGRESS)
                        .orElse(WebhookClaimResult.IN_PROGRESS);
            }
        };
    }

    private void incrementMetric(String name) {
        if (meterRegistry != null) {
            meterRegistry.counter(name).increment();
        }
    }

    private static void sleepQuietly(long millis) {
        try {
            Thread.sleep(millis);
        } catch (InterruptedException ie) {
            Thread.currentThread().interrupt();
        }
    }

    private static TransactionTemplate createRequiresNewTemplate(PlatformTransactionManager transactionManager) {
        TransactionTemplate template = new TransactionTemplate(transactionManager);
        template.setPropagationBehavior(TransactionDefinition.PROPAGATION_REQUIRES_NEW);
        return template;
    }

    private static String requireNonBlank(String value, String message) {
        if (value == null || value.isBlank()) {
            throw new IllegalArgumentException(message);
        }
        return value.trim();
    }

    private static String sanitizeErrorMessage(String errorMessage) {
        if (errorMessage == null || errorMessage.isBlank()) {
            return DEFAULT_ERROR_MESSAGE;
        }
        String trimmed = errorMessage.trim();
        if (trimmed.length() <= MAX_ERROR_MESSAGE_LENGTH) {
            return trimmed;
        }
        return trimmed.substring(0, MAX_ERROR_MESSAGE_LENGTH);
    }
}
