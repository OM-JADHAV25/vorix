package com.vorix.gitservice.controller;

import com.vorix.gitservice.domain.enums.WebhookClaimResult;
import com.vorix.gitservice.processor.WebhookDispatcher;
import com.vorix.gitservice.security.GitHubWebhookSignatureValidator;
import com.vorix.gitservice.service.WebhookClaim;
import com.vorix.gitservice.service.WebhookEventService;
import com.vorix.gitservice.service.WebhookExecutionService;
import lombok.extern.slf4j.Slf4j;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.*;

@Slf4j
@RestController
@RequestMapping("/api/v1/webhooks/github")
public class GithubWebhookController {

    private final WebhookEventService webhookEventService;
    private final WebhookDispatcher webhookDispatcher;
    private final GitHubWebhookSignatureValidator signatureValidator;
    private final WebhookExecutionService webhookExecutionService;

    public GithubWebhookController(
            WebhookEventService webhookEventService,
            WebhookDispatcher webhookDispatcher,
            GitHubWebhookSignatureValidator signatureValidator
    ) {
        this(webhookEventService, webhookDispatcher, signatureValidator, null);
    }

    @Autowired
    public GithubWebhookController(
            WebhookEventService webhookEventService,
            WebhookDispatcher webhookDispatcher,
            GitHubWebhookSignatureValidator signatureValidator,
            WebhookExecutionService webhookExecutionService
    ) {
        this.webhookEventService = webhookEventService;
        this.webhookDispatcher = webhookDispatcher;
        this.signatureValidator = signatureValidator;
        this.webhookExecutionService = webhookExecutionService;
    }

    @PostMapping
    public ResponseEntity<Void> handleWebhook(
            @RequestHeader(value = "X-GitHub-Event", required = false) String eventType,
            @RequestHeader(value = "X-GitHub-Delivery", required = false) String deliveryId,
            @RequestHeader(value = "X-Hub-Signature-256", required = false) String signature,
            @RequestBody String payload
    ) {

        if (!signatureValidator.isValid(payload, signature)) {
            log.warn("Rejected GitHub webhook due to invalid signature. Delivery ID: {}", deliveryId);
            return ResponseEntity.status(HttpStatus.UNAUTHORIZED).build();
        }

        if (eventType == null || eventType.isBlank() || deliveryId == null || deliveryId.isBlank()) {
            log.warn("Rejected GitHub webhook due to missing required headers.");
            return ResponseEntity.badRequest().build();
        }

        String normalizedEventType = eventType.trim();
        String normalizedDeliveryId = deliveryId.trim();

        log.info("Received verified GitHub webhook. Event Type: {}, Delivery ID: {}",
                normalizedEventType, normalizedDeliveryId);

        if (webhookExecutionService == null) {
            return handleLegacy(normalizedDeliveryId, normalizedEventType, payload);
        }

        WebhookClaim claim = webhookEventService.claimForProcessing(
                normalizedDeliveryId, normalizedEventType, payload
        );

        if (!claim.isAcquired()) {
            log.info("Suppressing duplicate GitHub webhook execution. Delivery ID: {}, Event Type: {}, ClaimResult: {}",
                    normalizedDeliveryId, normalizedEventType, claim.result());
            return ResponseEntity.ok().build();
        }

        boolean succeeded = webhookExecutionService.executeClaimed(
                normalizedDeliveryId, normalizedEventType, payload, claim
        );
        return succeeded
                ? ResponseEntity.ok().build()
                : ResponseEntity.status(HttpStatus.INTERNAL_SERVER_ERROR).build();
    }

    private ResponseEntity<Void> handleLegacy(String deliveryId, String eventType, String payload) {
        WebhookClaimResult claimResult = webhookEventService.acquireForProcessing(deliveryId, eventType, payload);

        if (claimResult != WebhookClaimResult.ACQUIRED) {
            log.info("Suppressing duplicate GitHub webhook execution. Delivery ID: {}, Event Type: {}, ClaimResult: {}",
                    deliveryId, eventType, claimResult);
            return ResponseEntity.ok().build();
        }

        try {
            webhookDispatcher.dispatch(eventType, payload);
        } catch (Exception ex) {
            log.error("Failed to process GitHub webhook. Delivery ID: {}, Event Type: {}",
                    deliveryId, eventType, ex);
            try {
                webhookEventService.markFailed(deliveryId, formatErrorMessage(ex));
            } catch (Exception markFailedEx) {
                log.error("Failed to persist FAILED status for GitHub webhook. Delivery ID: {}",
                        deliveryId, markFailedEx);
            }
            return ResponseEntity.status(HttpStatus.INTERNAL_SERVER_ERROR).build();
        }

        try {
            webhookEventService.markProcessed(deliveryId);
        } catch (Exception markProcessedEx) {
            log.error("Webhook dispatched successfully but failed to persist PROCESSED status. Delivery ID: {}",
                    deliveryId, markProcessedEx);
            return ResponseEntity.status(HttpStatus.INTERNAL_SERVER_ERROR).build();
        }

        return ResponseEntity.ok().build();
    }

    private static String formatErrorMessage(Exception ex) {
        String message = ex.getMessage();
        if (message == null || message.isBlank()) {
            return ex.getClass().getSimpleName();
        }
        return ex.getClass().getSimpleName() + ": " + message;
    }
}
