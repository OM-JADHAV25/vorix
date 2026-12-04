package com.vorix.gitservice.service;

import com.vorix.gitservice.config.WebhookRecoveryProperties;
import com.vorix.gitservice.domain.enums.FinalizeResult;
import com.vorix.gitservice.domain.enums.WebhookClaimResult;
import com.vorix.gitservice.processor.WebhookDispatcher;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;
import org.springframework.dao.TransientDataAccessResourceException;
import org.springframework.scheduling.concurrent.ThreadPoolTaskScheduler;

import java.time.Duration;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;

import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.*;

@ExtendWith(MockitoExtension.class)
class WebhookExecutionServiceTest {

    @Mock
    private WebhookEventService webhookEventService;

    @Mock
    private WebhookDispatcher webhookDispatcher;

    private ThreadPoolTaskScheduler heartbeatScheduler;
    private WebhookRecoveryProperties properties;
    private SimpleMeterRegistry meterRegistry;
    private WebhookExecutionService executionService;

    @BeforeEach
    void setUp() {
        properties = new WebhookRecoveryProperties();
        properties.getRecovery().setLeaseDuration(Duration.ofMillis(400));
        properties.getRecovery().setHeartbeatInterval(Duration.ofMillis(50));
        properties.getRecovery().setMaxProcessingDuration(Duration.ofSeconds(5));
        properties.getRecovery().setMaxConsecutiveRenewalFailures(2);
        properties.validate();

        heartbeatScheduler = new ThreadPoolTaskScheduler();
        heartbeatScheduler.setPoolSize(2);
        heartbeatScheduler.setThreadNamePrefix("test-hb-");
        heartbeatScheduler.setRemoveOnCancelPolicy(true);
        heartbeatScheduler.initialize();

        meterRegistry = new SimpleMeterRegistry();
        executionService = new WebhookExecutionService(
                webhookEventService,
                webhookDispatcher,
                heartbeatScheduler,
                properties,
                new StaticObjectProvider<>(meterRegistry)
        );
    }

    @AfterEach
    void tearDown() {
        heartbeatScheduler.shutdown();
    }

    @Test
    void shouldRenewLeaseDuringDispatchAndFinalizeProcessed() {
        when(webhookEventService.renewLease("deliv-1", 1L, "pod-a")).thenReturn(true);
        when(webhookEventService.finalizeProcessed("deliv-1", 1L, "pod-a"))
                .thenReturn(FinalizeResult.ALREADY_FINALIZED_BY_SAME_TOKEN);

        doAnswer(invocation -> {
            Thread.sleep(160);
            WebhookExecutionContext.checkOwnership();
            return null;
        }).when(webhookDispatcher).dispatch("push", "{}");

        WebhookClaim claim = new WebhookClaim(WebhookClaimResult.ACQUIRED, 1L, "pod-a", 1);
        boolean ok = executionService.executeClaimed("deliv-1", "push", "{}", claim);

        assertTrue(ok);
        verify(webhookEventService, atLeastOnce()).renewLease("deliv-1", 1L, "pod-a");
        verify(webhookEventService).finalizeProcessed("deliv-1", 1L, "pod-a");
        verify(webhookEventService, never()).finalizeFailed(anyString(), anyLong(), anyString(), anyString());
        assertFalse(Thread.currentThread().isInterrupted());
    }

    @Test
    void shouldInterruptWorkerAndAbortWithoutMarkingFailedWhenHeartbeatLosesOwnership() throws Exception {
        CountDownLatch interruptedInDispatch = new CountDownLatch(1);
        AtomicBoolean sawOwnershipLost = new AtomicBoolean(false);

        when(webhookEventService.renewLease("deliv-lost", 1L, "pod-a")).thenReturn(false);

        doAnswer(invocation -> {
            try {
                Thread.sleep(2000);
            } catch (InterruptedException ie) {
                sawOwnershipLost.set(WebhookExecutionContext.current().isOwnershipLost());
                interruptedInDispatch.countDown();
                throw new RuntimeException(ie);
            }
            return null;
        }).when(webhookDispatcher).dispatch("push", "{}");

        WebhookClaim claim = new WebhookClaim(WebhookClaimResult.ACQUIRED, 1L, "pod-a", 1);
        boolean ok = executionService.executeClaimed("deliv-lost", "push", "{}", claim);

        assertFalse(ok);
        assertTrue(interruptedInDispatch.await(1, TimeUnit.SECONDS));
        assertTrue(sawOwnershipLost.get());
        assertFalse(Thread.currentThread().isInterrupted());
        verify(webhookEventService, never()).finalizeFailed(anyString(), anyLong(), anyString(), anyString());
        verify(webhookEventService, never()).finalizeProcessed(anyString(), anyLong(), anyString());
        assertEquals(1.0, meterRegistry.counter("vorix.webhook.lease.ownership_lost").count());
    }

    @Test
    void shouldInterruptWorkerWhenConsecutiveHeartbeatFailuresReachThreshold() throws Exception {
        CountDownLatch interrupted = new CountDownLatch(1);
        when(webhookEventService.renewLease("deliv-err", 1L, "pod-a"))
                .thenThrow(new TransientDataAccessResourceException("DB timeout"));

        doAnswer(invocation -> {
            try {
                Thread.sleep(2000);
            } catch (InterruptedException ie) {
                interrupted.countDown();
                throw new RuntimeException(ie);
            }
            return null;
        }).when(webhookDispatcher).dispatch("push", "{}");

        WebhookClaim claim = new WebhookClaim(WebhookClaimResult.ACQUIRED, 1L, "pod-a", 1);
        boolean ok = executionService.executeClaimed("deliv-err", "push", "{}", claim);

        assertFalse(ok);
        assertTrue(interrupted.await(1, TimeUnit.SECONDS));
        verify(webhookEventService, never()).finalizeFailed(anyString(), anyLong(), anyString(), anyString());
        assertEquals(2.0, meterRegistry.counter("vorix.webhook.lease.renewal_failed").count());
    }

    @Test
    void shouldMarkFailedWhenDispatchThrowsNormalException() {
        doThrow(new IllegalStateException("Bad payload")).when(webhookDispatcher).dispatch("push", "{}");
        when(webhookEventService.finalizeFailed(eq("deliv-fail"), eq(2L), eq("pod-a"), anyString()))
                .thenReturn(FinalizeResult.TRANSITIONED);

        WebhookClaim claim = new WebhookClaim(WebhookClaimResult.ACQUIRED, 2L, "pod-a", 2);
        boolean ok = executionService.executeClaimed("deliv-fail", "push", "{}", claim);

        assertFalse(ok);
        verify(webhookEventService).finalizeFailed("deliv-fail", 2L, "pod-a", "IllegalStateException: Bad payload");
        verify(webhookEventService, never()).finalizeProcessed(anyString(), anyLong(), anyString());
    }

    private static final class StaticObjectProvider<T> implements org.springframework.beans.factory.ObjectProvider<T> {
        private final T instance;

        private StaticObjectProvider(T instance) {
            this.instance = instance;
        }

        @Override
        public T getObject() {
            return instance;
        }

        @Override
        public T getObject(Object... args) {
            return instance;
        }

        @Override
        public T getIfAvailable() {
            return instance;
        }

        @Override
        public T getIfUnique() {
            return instance;
        }
    }
}
