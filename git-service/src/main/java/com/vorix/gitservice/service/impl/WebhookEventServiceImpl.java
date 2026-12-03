package com.vorix.gitservice.service.impl;

import com.vorix.gitservice.domain.enums.WebhookClaimResult;
import com.vorix.gitservice.domain.enums.WebhookStatus;
import com.vorix.gitservice.domain.model.WebhookEvent;
import com.vorix.gitservice.domain.repository.WebhookEventRepository;
import com.vorix.gitservice.service.WebhookEventService;
import lombok.extern.slf4j.Slf4j;
import org.springframework.dao.DataIntegrityViolationException;
import org.springframework.stereotype.Service;
import org.springframework.transaction.PlatformTransactionManager;
import org.springframework.transaction.TransactionDefinition;
import org.springframework.transaction.support.TransactionTemplate;

import java.time.LocalDateTime;

@Service
@Slf4j
public class WebhookEventServiceImpl implements WebhookEventService {

    private static final int MAX_ERROR_MESSAGE_LENGTH = 2000;
    private static final String DEFAULT_ERROR_MESSAGE = "Webhook processing failed";

    private final WebhookEventRepository webhookEventRepository;
    private final TransactionTemplate requiresNewTx;

    public WebhookEventServiceImpl(
            WebhookEventRepository webhookEventRepository,
            PlatformTransactionManager transactionManager
    ) {
        this.webhookEventRepository = webhookEventRepository;
        this.requiresNewTx = new TransactionTemplate(transactionManager);
        this.requiresNewTx.setPropagationBehavior(TransactionDefinition.PROPAGATION_REQUIRES_NEW);
    }

    @Override
    public WebhookClaimResult acquireForProcessing(String deliveryId, String eventType, String payload) {
        String normalizedDeliveryId = requireNonBlank(deliveryId, "GitHub delivery ID is required");
        String normalizedEventType = requireNonBlank(eventType, "GitHub event type is required");
        if (payload == null) {
            throw new IllegalArgumentException("Webhook payload is required");
        }

        WebhookClaimResult existingResult = requiresNewTx.execute(
                status -> tryClaimOrResolveExisting(normalizedDeliveryId)
        );
        if (existingResult != null) {
            return existingResult;
        }

        try {
            requiresNewTx.executeWithoutResult(status -> {
                LocalDateTime now = LocalDateTime.now();
                WebhookEvent event = WebhookEvent.builder()
                        .deliveryId(normalizedDeliveryId)
                        .eventType(normalizedEventType)
                        .payload(payload)
                        .status(WebhookStatus.PROCESSING)
                        .receivedAt(now)
                        .updatedAt(now)
                        .attemptCount(1)
                        .build();

                webhookEventRepository.saveAndFlush(event);
            });

            log.info("Acquired new GitHub webhook for processing. DeliveryId={}, EventType={}",
                    normalizedDeliveryId, normalizedEventType);
            return WebhookClaimResult.ACQUIRED;

        } catch (DataIntegrityViolationException ex) {
            log.debug("Concurrent insert conflict detected for DeliveryId={}. Resolving existing state.",
                    normalizedDeliveryId, ex);

            WebhookClaimResult conflictResult = requiresNewTx.execute(
                    status -> tryClaimOrResolveExisting(normalizedDeliveryId)
            );
            if (conflictResult != null) {
                return conflictResult;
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

    private WebhookClaimResult tryClaimOrResolveExisting(String deliveryId) {
        return webhookEventRepository.findByDeliveryId(deliveryId)
                .map(existing -> resolveExisting(deliveryId, existing))
                .orElse(null);
    }

    private WebhookClaimResult resolveExisting(String deliveryId, WebhookEvent existing) {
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
