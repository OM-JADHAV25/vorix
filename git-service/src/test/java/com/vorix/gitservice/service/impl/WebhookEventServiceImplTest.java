package com.vorix.gitservice.service.impl;

import com.vorix.gitservice.domain.enums.WebhookClaimResult;
import com.vorix.gitservice.domain.enums.WebhookStatus;
import com.vorix.gitservice.domain.model.WebhookEvent;
import com.vorix.gitservice.domain.repository.WebhookEventRepository;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.ArgumentCaptor;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;
import org.springframework.dao.DataIntegrityViolationException;
import org.springframework.transaction.TransactionDefinition;
import org.springframework.transaction.support.AbstractPlatformTransactionManager;
import org.springframework.transaction.support.DefaultTransactionStatus;

import java.time.LocalDateTime;
import java.util.Optional;

import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.*;

@ExtendWith(MockitoExtension.class)
class WebhookEventServiceImplTest {

    @Mock
    private WebhookEventRepository webhookEventRepository;

    private WebhookEventServiceImpl service;

    @BeforeEach
    void setUp() {
        service = new WebhookEventServiceImpl(webhookEventRepository, new NoOpTransactionManager());
    }

    @Test
    void shouldPersistProcessingEventAndAcquireFirstTimeDelivery() {
        when(webhookEventRepository.findByDeliveryId("deliv-1")).thenReturn(Optional.empty());
        when(webhookEventRepository.saveAndFlush(any(WebhookEvent.class)))
                .thenAnswer(invocation -> invocation.getArgument(0));

        WebhookClaimResult result = service.acquireForProcessing(" deliv-1 ", " push ", "{\"ref\":\"main\"}");

        assertEquals(WebhookClaimResult.ACQUIRED, result);
        ArgumentCaptor<WebhookEvent> captor = ArgumentCaptor.forClass(WebhookEvent.class);
        verify(webhookEventRepository).saveAndFlush(captor.capture());

        WebhookEvent saved = captor.getValue();
        assertEquals("deliv-1", saved.getDeliveryId());
        assertEquals("push", saved.getEventType());
        assertEquals("{\"ref\":\"main\"}", saved.getPayload());
        assertEquals(WebhookStatus.PROCESSING, saved.getStatus());
        assertEquals(1, saved.getAttemptCount());
        assertNotNull(saved.getReceivedAt());
        assertNotNull(saved.getUpdatedAt());
    }

    @Test
    void shouldReturnAlreadyProcessedWhenExistingEventIsProcessed() {
        WebhookEvent existing = eventWithStatus("deliv-2", WebhookStatus.PROCESSED);
        when(webhookEventRepository.findByDeliveryId("deliv-2")).thenReturn(Optional.of(existing));

        WebhookClaimResult result = service.acquireForProcessing("deliv-2", "push", "{}");

        assertEquals(WebhookClaimResult.ALREADY_PROCESSED, result);
        verify(webhookEventRepository, never()).claimExistingForProcessing(any(), any());
        verify(webhookEventRepository, never()).saveAndFlush(any());
    }

    @Test
    void shouldReturnInProgressWhenExistingEventIsProcessing() {
        WebhookEvent existing = eventWithStatus("deliv-3", WebhookStatus.PROCESSING);
        when(webhookEventRepository.findByDeliveryId("deliv-3")).thenReturn(Optional.of(existing));

        WebhookClaimResult result = service.acquireForProcessing("deliv-3", "push", "{}");

        assertEquals(WebhookClaimResult.IN_PROGRESS, result);
        verify(webhookEventRepository, never()).claimExistingForProcessing(any(), any());
        verify(webhookEventRepository, never()).saveAndFlush(any());
    }

    @Test
    void shouldReacquireFailedEventAtomically() {
        WebhookEvent existing = eventWithStatus("deliv-4", WebhookStatus.FAILED);
        when(webhookEventRepository.findByDeliveryId("deliv-4")).thenReturn(Optional.of(existing));
        when(webhookEventRepository.claimExistingForProcessing(eq("deliv-4"), any(LocalDateTime.class)))
                .thenReturn(1);

        WebhookClaimResult result = service.acquireForProcessing("deliv-4", "push", "{}");

        assertEquals(WebhookClaimResult.ACQUIRED, result);
        verify(webhookEventRepository).claimExistingForProcessing(eq("deliv-4"), any(LocalDateTime.class));
        verify(webhookEventRepository, never()).saveAndFlush(any());
    }

    @Test
    void shouldReacquirePendingEventAtomically() {
        WebhookEvent existing = eventWithStatus("deliv-5", WebhookStatus.PENDING);
        when(webhookEventRepository.findByDeliveryId("deliv-5")).thenReturn(Optional.of(existing));
        when(webhookEventRepository.claimExistingForProcessing(eq("deliv-5"), any(LocalDateTime.class)))
                .thenReturn(1);

        WebhookClaimResult result = service.acquireForProcessing("deliv-5", "push", "{}");

        assertEquals(WebhookClaimResult.ACQUIRED, result);
    }

    @Test
    void shouldResolveToInProgressOrAlreadyProcessedWhenConcurrentRetryWinsClaim() {
        WebhookEvent failed = eventWithStatus("deliv-6", WebhookStatus.FAILED);
        WebhookEvent nowProcessed = eventWithStatus("deliv-6", WebhookStatus.PROCESSED);
        when(webhookEventRepository.findByDeliveryId("deliv-6"))
                .thenReturn(Optional.of(failed))
                .thenReturn(Optional.of(nowProcessed));
        when(webhookEventRepository.claimExistingForProcessing(eq("deliv-6"), any(LocalDateTime.class)))
                .thenReturn(0);

        WebhookClaimResult result = service.acquireForProcessing("deliv-6", "push", "{}");

        assertEquals(WebhookClaimResult.ALREADY_PROCESSED, result);
    }

    @Test
    void shouldResolveConcurrentInsertConflictViaUniqueConstraintFallback() {
        WebhookEvent winner = eventWithStatus("deliv-7", WebhookStatus.PROCESSING);
        when(webhookEventRepository.findByDeliveryId("deliv-7"))
                .thenReturn(Optional.empty())
                .thenReturn(Optional.of(winner));
        when(webhookEventRepository.saveAndFlush(any(WebhookEvent.class)))
                .thenThrow(new DataIntegrityViolationException("duplicate key uk_webhook_events_delivery_id"));

        WebhookClaimResult result = service.acquireForProcessing("deliv-7", "push", "{}");

        assertEquals(WebhookClaimResult.IN_PROGRESS, result);
    }

    @Test
    void shouldReacquireWhenConcurrentWinnerAlreadyFailedBeforeFallbackLookup() {
        WebhookEvent winnerFailed = eventWithStatus("deliv-8", WebhookStatus.FAILED);
        when(webhookEventRepository.findByDeliveryId("deliv-8"))
                .thenReturn(Optional.empty())
                .thenReturn(Optional.of(winnerFailed));
        when(webhookEventRepository.saveAndFlush(any(WebhookEvent.class)))
                .thenThrow(new DataIntegrityViolationException("duplicate key uk_webhook_events_delivery_id"));
        when(webhookEventRepository.claimExistingForProcessing(eq("deliv-8"), any(LocalDateTime.class)))
                .thenReturn(1);

        WebhookClaimResult result = service.acquireForProcessing("deliv-8", "push", "{}");

        assertEquals(WebhookClaimResult.ACQUIRED, result);
    }

    @Test
    void shouldRethrowNonDuplicateDataIntegrityViolation() {
        when(webhookEventRepository.findByDeliveryId("deliv-9"))
                .thenReturn(Optional.empty())
                .thenReturn(Optional.empty());
        when(webhookEventRepository.saveAndFlush(any(WebhookEvent.class)))
                .thenThrow(new DataIntegrityViolationException("invalid input syntax for type json"));

        assertThrows(DataIntegrityViolationException.class,
                () -> service.acquireForProcessing("deliv-9", "push", "not-json"));
    }

    @Test
    void shouldMarkProcessedAndMarkFailedWithSanitizedError() {
        when(webhookEventRepository.markAsProcessed(eq("deliv-10"), any(LocalDateTime.class), any(LocalDateTime.class)))
                .thenReturn(1);
        when(webhookEventRepository.markAsFailed(eq("deliv-10"), any(String.class), any(LocalDateTime.class)))
                .thenReturn(1);

        service.markProcessed(" deliv-10 ");
        verify(webhookEventRepository).markAsProcessed(eq("deliv-10"), any(LocalDateTime.class), any(LocalDateTime.class));

        String longMessage = "x".repeat(2500);
        service.markFailed("deliv-10", longMessage);
        ArgumentCaptor<String> errorCaptor = ArgumentCaptor.forClass(String.class);
        verify(webhookEventRepository).markAsFailed(eq("deliv-10"), errorCaptor.capture(), any(LocalDateTime.class));
        assertEquals(2000, errorCaptor.getValue().length());

        service.markFailed("deliv-10", "   ");
        verify(webhookEventRepository).markAsFailed(eq("deliv-10"), eq("Webhook processing failed"), any(LocalDateTime.class));
    }

    @Test
    void shouldRejectInvalidArguments() {
        assertThrows(IllegalArgumentException.class, () -> service.acquireForProcessing(" ", "push", "{}"));
        assertThrows(IllegalArgumentException.class, () -> service.acquireForProcessing("id", null, "{}"));
        assertThrows(IllegalArgumentException.class, () -> service.acquireForProcessing("id", "push", null));
        assertThrows(IllegalArgumentException.class, () -> service.markProcessed(" "));
        assertThrows(IllegalArgumentException.class, () -> service.markFailed(null, "err"));
    }

    private static WebhookEvent eventWithStatus(String deliveryId, WebhookStatus status) {
        return WebhookEvent.builder()
                .deliveryId(deliveryId)
                .eventType("push")
                .payload("{}")
                .status(status)
                .receivedAt(LocalDateTime.now())
                .updatedAt(LocalDateTime.now())
                .attemptCount(1)
                .build();
    }

    private static final class NoOpTransactionManager extends AbstractPlatformTransactionManager {
        @Override
        protected Object doGetTransaction() {
            return new Object();
        }

        @Override
        protected void doBegin(Object transaction, TransactionDefinition definition) {
        }

        @Override
        protected void doCommit(DefaultTransactionStatus status) {
        }

        @Override
        protected void doRollback(DefaultTransactionStatus status) {
        }
    }
}
