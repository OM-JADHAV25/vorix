package com.vorix.gitservice.integration;

import com.vorix.gitservice.domain.enums.WebhookStatus;
import com.vorix.gitservice.domain.model.WebhookEvent;
import com.vorix.gitservice.domain.repository.WebhookEventRepository;
import com.vorix.gitservice.processor.WebhookDispatcher;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.webmvc.test.autoconfigure.AutoConfigureMockMvc;
import org.springframework.dao.DataIntegrityViolationException;
import org.springframework.http.MediaType;
import org.springframework.test.context.ActiveProfiles;
import org.springframework.test.context.bean.override.mockito.MockitoBean;
import org.springframework.test.web.servlet.MockMvc;
import org.springframework.test.web.servlet.MvcResult;
import org.springframework.transaction.support.TransactionTemplate;

import javax.crypto.Mac;
import javax.crypto.spec.SecretKeySpec;
import java.nio.charset.StandardCharsets;
import java.time.LocalDateTime;
import java.util.ArrayList;
import java.util.HexFormat;
import java.util.List;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicInteger;

import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.*;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.post;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

@SpringBootTest
@AutoConfigureMockMvc
@ActiveProfiles("test")
class WebhookIdempotencyIntegrationTest {

    private static final String ENDPOINT = "/api/v1/webhooks/github";

    @Autowired
    private MockMvc mockMvc;

    @Autowired
    private WebhookEventRepository webhookEventRepository;

    @Autowired
    private TransactionTemplate transactionTemplate;

    @MockitoBean
    private WebhookDispatcher webhookDispatcher;

    @Value("${github.webhook.secret}")
    private String webhookSecret;

    private final Set<String> trackedDeliveryIds = ConcurrentHashMap.newKeySet();

    @AfterEach
    void cleanUpTrackedEvents() {
        if (trackedDeliveryIds.isEmpty()) {
            return;
        }
        transactionTemplate.executeWithoutResult(status -> {
            for (String deliveryId : trackedDeliveryIds) {
                webhookEventRepository.deleteByDeliveryId(deliveryId);
            }
        });
        trackedDeliveryIds.clear();
    }

    @Test
    void shouldProcessFirstTimeDeliveryAndSuppressSequentialDuplicate() throws Exception {
        String deliveryId = newDeliveryId();
        String payload = "{\"ref\":\"refs/heads/main\",\"after\":\"abc123\"}";

        performSignedWebhook("push", deliveryId, payload)
                .andExpect(status().isOk());

        performSignedWebhook("push", deliveryId, payload)
                .andExpect(status().isOk());

        verify(webhookDispatcher, times(1)).dispatch("push", payload);

        WebhookEvent persisted = webhookEventRepository.findByDeliveryId(deliveryId).orElseThrow();
        assertEquals(WebhookStatus.PROCESSED, persisted.getStatus());
        assertEquals(1, persisted.getAttemptCount());
        assertNotNull(persisted.getProcessedAt());
        assertNull(persisted.getErrorMessage());
        assertTrue(persisted.getPayload().contains("refs/heads/main"));
    }

    @Test
    void shouldEnforceDeliveryIdUniquenessAtPostgresqlLevel() {
        String deliveryId = newDeliveryId();
        LocalDateTime now = LocalDateTime.now();

        webhookEventRepository.saveAndFlush(WebhookEvent.builder()
                .deliveryId(deliveryId)
                .eventType("push")
                .payload("{\"first\":true}")
                .status(WebhookStatus.PROCESSED)
                .receivedAt(now)
                .updatedAt(now)
                .processedAt(now)
                .attemptCount(1)
                .build());

        assertThrows(DataIntegrityViolationException.class, () ->
                webhookEventRepository.saveAndFlush(WebhookEvent.builder()
                        .deliveryId(deliveryId)
                        .eventType("push")
                        .payload("{\"duplicate\":true}")
                        .status(WebhookStatus.PROCESSING)
                        .receivedAt(now)
                        .updatedAt(now)
                        .attemptCount(1)
                        .build())
        );
    }

    @Test
    void shouldAllowOnlyOneExecutionAcrossConcurrentDuplicateRequests() throws Exception {
        String deliveryId = newDeliveryId();
        String payload = "{\"action\":\"opened\",\"number\":42}";
        int threadCount = 10;

        AtomicInteger dispatchCount = new AtomicInteger(0);
        doAnswer(invocation -> {
            dispatchCount.incrementAndGet();
            Thread.sleep(50);
            return null;
        }).when(webhookDispatcher).dispatch("pull_request", payload);

        List<Integer> statuses = runConcurrently(threadCount, () ->
                performSignedWebhook("pull_request", deliveryId, payload)
                        .andReturn().getResponse().getStatus()
        );

        assertEquals(threadCount, statuses.size());
        statuses.forEach(code -> assertEquals(200, code));
        assertEquals(1, dispatchCount.get());

        WebhookEvent persisted = webhookEventRepository.findByDeliveryId(deliveryId).orElseThrow();
        assertEquals(WebhookStatus.PROCESSED, persisted.getStatus());
        assertEquals(1, persisted.getAttemptCount());
        assertNotNull(persisted.getProcessedAt());
    }

    @Test
    void shouldSuppressDuplicateWhileFirstRequestIsInFlight() throws Exception {
        String deliveryId = newDeliveryId();
        String payload = "{\"action\":\"created\"}";

        CountDownLatch enteredDispatch = new CountDownLatch(1);
        CountDownLatch releaseDispatch = new CountDownLatch(1);

        doAnswer(invocation -> {
            enteredDispatch.countDown();
            assertTrue(releaseDispatch.await(5, TimeUnit.SECONDS));
            return null;
        }).when(webhookDispatcher).dispatch("installation", payload);

        ExecutorService executor = Executors.newFixedThreadPool(2);
        try {
            Future<Integer> firstRequest = executor.submit(() ->
                    performSignedWebhook("installation", deliveryId, payload)
                            .andReturn().getResponse().getStatus()
            );

            assertTrue(enteredDispatch.await(5, TimeUnit.SECONDS));

            WebhookEvent inFlight = webhookEventRepository.findByDeliveryId(deliveryId).orElseThrow();
            assertEquals(WebhookStatus.PROCESSING, inFlight.getStatus());

            int duplicateStatus = performSignedWebhook("installation", deliveryId, payload)
                    .andReturn().getResponse().getStatus();
            assertEquals(200, duplicateStatus);

            releaseDispatch.countDown();
            assertEquals(200, firstRequest.get(5, TimeUnit.SECONDS));
        } finally {
            executor.shutdownNow();
        }

        verify(webhookDispatcher, times(1)).dispatch("installation", payload);
        WebhookEvent completed = webhookEventRepository.findByDeliveryId(deliveryId).orElseThrow();
        assertEquals(WebhookStatus.PROCESSED, completed.getStatus());
        assertEquals(1, completed.getAttemptCount());
    }

    @Test
    void shouldAllowRetryAfterFailureAndSuppressFurtherRedeliveriesOnceProcessed() throws Exception {
        String deliveryId = newDeliveryId();
        String payload = "{\"ref\":\"refs/heads/feature\"}";

        doThrow(new IllegalStateException("Transient Kafka failure"))
                .doNothing()
                .when(webhookDispatcher).dispatch("push", payload);

        // Attempt 1 fails -> 500, FAILED, attemptCount=1
        performSignedWebhook("push", deliveryId, payload)
                .andExpect(status().isInternalServerError());

        WebhookEvent failed = webhookEventRepository.findByDeliveryId(deliveryId).orElseThrow();
        assertEquals(WebhookStatus.FAILED, failed.getStatus());
        assertEquals(1, failed.getAttemptCount());
        assertNull(failed.getProcessedAt());
        assertNotNull(failed.getErrorMessage());
        assertTrue(failed.getErrorMessage().contains("Transient Kafka failure"));

        // Attempt 2 succeeds -> 200, PROCESSED, attemptCount=2
        performSignedWebhook("push", deliveryId, payload)
                .andExpect(status().isOk());

        WebhookEvent processed = webhookEventRepository.findByDeliveryId(deliveryId).orElseThrow();
        assertEquals(WebhookStatus.PROCESSED, processed.getStatus());
        assertEquals(2, processed.getAttemptCount());
        assertNotNull(processed.getProcessedAt());
        assertNull(processed.getErrorMessage());

        // Attempt 3 (duplicate after success) -> 200, NOT reprocessed
        performSignedWebhook("push", deliveryId, payload)
                .andExpect(status().isOk());

        verify(webhookDispatcher, times(2)).dispatch("push", payload);
        WebhookEvent afterDuplicate = webhookEventRepository.findByDeliveryId(deliveryId).orElseThrow();
        assertEquals(2, afterDuplicate.getAttemptCount());
    }

    @Test
    void shouldAllowOnlyOneExecutionAcrossConcurrentRetriesOfFailedDelivery() throws Exception {
        String deliveryId = newDeliveryId();
        String payload = "{\"action\":\"synchronize\",\"number\":99}";
        LocalDateTime now = LocalDateTime.now();

        webhookEventRepository.saveAndFlush(WebhookEvent.builder()
                .deliveryId(deliveryId)
                .eventType("pull_request")
                .payload(payload)
                .status(WebhookStatus.FAILED)
                .errorMessage("Previous failure")
                .receivedAt(now.minusMinutes(1))
                .updatedAt(now.minusMinutes(1))
                .attemptCount(1)
                .build());

        AtomicInteger dispatchCount = new AtomicInteger(0);
        doAnswer(invocation -> {
            dispatchCount.incrementAndGet();
            Thread.sleep(50);
            return null;
        }).when(webhookDispatcher).dispatch("pull_request", payload);

        int threadCount = 5;
        List<Integer> statuses = runConcurrently(threadCount, () ->
                performSignedWebhook("pull_request", deliveryId, payload)
                        .andReturn().getResponse().getStatus()
        );

        statuses.forEach(code -> assertEquals(200, code));
        assertEquals(1, dispatchCount.get());

        WebhookEvent persisted = webhookEventRepository.findByDeliveryId(deliveryId).orElseThrow();
        assertEquals(WebhookStatus.PROCESSED, persisted.getStatus());
        assertEquals(2, persisted.getAttemptCount());
        assertNull(persisted.getErrorMessage());
        assertNotNull(persisted.getProcessedAt());
    }

    @Test
    void shouldNotPersistOrDispatchInvalidSignatureOrMissingHeaders() throws Exception {
        String deliveryId = newDeliveryId();
        String payload = "{\"ref\":\"refs/heads/main\"}";

        mockMvc.perform(post(ENDPOINT)
                        .header("X-GitHub-Event", "push")
                        .header("X-GitHub-Delivery", deliveryId)
                        .header("X-Hub-Signature-256", "sha256=bad")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content(payload))
                .andExpect(status().isUnauthorized());

        mockMvc.perform(post(ENDPOINT)
                        .header("X-GitHub-Delivery", deliveryId)
                        .header("X-Hub-Signature-256", sign(payload))
                        .contentType(MediaType.APPLICATION_JSON)
                        .content(payload))
                .andExpect(status().isBadRequest());

        mockMvc.perform(post(ENDPOINT)
                        .header("X-GitHub-Event", "push")
                        .header("X-Hub-Signature-256", sign(payload))
                        .contentType(MediaType.APPLICATION_JSON)
                        .content(payload))
                .andExpect(status().isBadRequest());

        assertTrue(webhookEventRepository.findByDeliveryId(deliveryId).isEmpty());
        verifyNoInteractions(webhookDispatcher);
    }

    @Test
    void shouldProcessDistinctDeliveryIdsIndependentlyAcrossWebhookFlows() throws Exception {
        String pushId = newDeliveryId();
        String prId = newDeliveryId();
        String installId = newDeliveryId();

        String pushPayload = "{\"ref\":\"refs/heads/main\"}";
        String prPayload = "{\"action\":\"opened\"}";
        String installPayload = "{\"action\":\"created\"}";

        performSignedWebhook("push", pushId, pushPayload).andExpect(status().isOk());
        performSignedWebhook("pull_request", prId, prPayload).andExpect(status().isOk());
        performSignedWebhook("installation", installId, installPayload).andExpect(status().isOk());

        verify(webhookDispatcher).dispatch("push", pushPayload);
        verify(webhookDispatcher).dispatch("pull_request", prPayload);
        verify(webhookDispatcher).dispatch("installation", installPayload);

        assertEquals(WebhookStatus.PROCESSED, webhookEventRepository.findByDeliveryId(pushId).orElseThrow().getStatus());
        assertEquals(WebhookStatus.PROCESSED, webhookEventRepository.findByDeliveryId(prId).orElseThrow().getStatus());
        assertEquals(WebhookStatus.PROCESSED, webhookEventRepository.findByDeliveryId(installId).orElseThrow().getStatus());
    }

    private String newDeliveryId() {
        String id = "test-delivery-" + UUID.randomUUID();
        trackedDeliveryIds.add(id);
        return id;
    }

    private org.springframework.test.web.servlet.ResultActions performSignedWebhook(
            String eventType,
            String deliveryId,
            String payload
    ) throws Exception {
        return mockMvc.perform(post(ENDPOINT)
                .header("X-GitHub-Event", eventType)
                .header("X-GitHub-Delivery", deliveryId)
                .header("X-Hub-Signature-256", sign(payload))
                .contentType(MediaType.APPLICATION_JSON)
                .content(payload));
    }

    private String sign(String payload) throws Exception {
        Mac mac = Mac.getInstance("HmacSHA256");
        mac.init(new SecretKeySpec(webhookSecret.getBytes(StandardCharsets.UTF_8), "HmacSHA256"));
        byte[] hash = mac.doFinal(payload.getBytes(StandardCharsets.UTF_8));
        return "sha256=" + HexFormat.of().formatHex(hash);
    }

    private static <T> List<T> runConcurrently(int threadCount, Callable<T> task) throws Exception {
        ExecutorService executor = Executors.newFixedThreadPool(threadCount);
        CyclicBarrier startGate = new CyclicBarrier(threadCount);
        try {
            List<Future<T>> futures = new ArrayList<>(threadCount);
            for (int i = 0; i < threadCount; i++) {
                futures.add(executor.submit(() -> {
                    startGate.await(5, TimeUnit.SECONDS);
                    return task.call();
                }));
            }
            List<T> results = new ArrayList<>(threadCount);
            for (Future<T> future : futures) {
                results.add(future.get(15, TimeUnit.SECONDS));
            }
            return results;
        } finally {
            executor.shutdownNow();
        }
    }
}
