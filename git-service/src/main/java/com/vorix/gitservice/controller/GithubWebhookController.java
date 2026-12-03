package com.vorix.gitservice.controller;

import com.vorix.gitservice.domain.enums.WebhookClaimResult;
import com.vorix.gitservice.processor.WebhookDispatcher;
import com.vorix.gitservice.security.GitHubWebhookSignatureValidator;
import com.vorix.gitservice.service.WebhookEventService;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.*;

@Slf4j
@RestController
@RequestMapping("/api/v1/webhooks/github")
@RequiredArgsConstructor
public class GithubWebhookController {

    private final WebhookEventService webhookEventService;
    private final WebhookDispatcher webhookDispatcher;
    private final GitHubWebhookSignatureValidator signatureValidator;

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

        WebhookClaimResult claimResult = webhookEventService.acquireForProcessing(
                normalizedDeliveryId, normalizedEventType, payload
        );

        if (claimResult != WebhookClaimResult.ACQUIRED) {
            log.info("Suppressing duplicate GitHub webhook execution. Delivery ID: {}, Event Type: {}, ClaimResult: {}",
                    normalizedDeliveryId, normalizedEventType, claimResult);
            return ResponseEntity.ok().build();
        }

        try {
            webhookDispatcher.dispatch(normalizedEventType, payload);
        } catch (Exception ex) {
            log.error("Failed to process GitHub webhook. Delivery ID: {}, Event Type: {}",
                    normalizedDeliveryId, normalizedEventType, ex);
            try {
                webhookEventService.markFailed(normalizedDeliveryId, formatErrorMessage(ex));
            } catch (Exception markFailedEx) {
                log.error("Failed to persist FAILED status for GitHub webhook. Delivery ID: {}",
                        normalizedDeliveryId, markFailedEx);
            }
            return ResponseEntity.status(HttpStatus.INTERNAL_SERVER_ERROR).build();
        }

        try {
            webhookEventService.markProcessed(normalizedDeliveryId);
        } catch (Exception markProcessedEx) {
            log.error("Webhook dispatched successfully but failed to persist PROCESSED status. Delivery ID: {}",
                    normalizedDeliveryId, markProcessedEx);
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
