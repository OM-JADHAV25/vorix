package com.vorix.gitservice.integration;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.vorix.gitservice.config.WebhookRecoveryProperties;
import com.vorix.gitservice.domain.enums.FinalizeResult;
import com.vorix.gitservice.domain.enums.OutboxEnqueueResult;
import com.vorix.gitservice.domain.enums.OutboxStatus;
import com.vorix.gitservice.domain.enums.WebhookStatus;
import com.vorix.gitservice.domain.model.AnalysisOutboxEvent;
import com.vorix.gitservice.domain.model.WebhookEvent;
import com.vorix.gitservice.domain.model.event.RepositoryEventPayloads;
import com.vorix.gitservice.domain.model.event.VorixEventEnvelope;
import com.vorix.gitservice.domain.repository.AnalysisOutboxEventRepository;
import com.vorix.gitservice.domain.repository.AnalysisOutboxJdbcRepository;
import com.vorix.gitservice.domain.repository.WebhookEventRepository;
import com.vorix.gitservice.domain.repository.WebhookLeaseJdbcRepository;
import com.vorix.gitservice.exception.webhook.WebhookOwnershipLostException;
import com.vorix.gitservice.processor.WebhookDispatcher;
import com.vorix.gitservice.service.WebhookEventService;
import com.vorix.gitservice.service.event.AnalysisOutboxRelayScheduler;
import com.vorix.gitservice.service.recovery.WebhookLeaseRecoveryScheduler;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentMatchers;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.webmvc.test.autoconfigure.AutoConfigureMockMvc;
import org.springframework.dao.DataIntegrityViolationException;
import org.springframework.http.MediaType;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.support.SendResult;
import org.springframework.test.context.ActiveProfiles;
import org.springframework.test.context.bean.override.mockito.MockitoBean;
import org.springframework.test.web.servlet.MockMvc;
import org.springframework.transaction.support.TransactionSynchronizationManager;
import org.springframework.transaction.support.TransactionTemplate;

import javax.crypto.Mac;
import javax.crypto.spec.SecretKeySpec;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.time.Instant;
import java.time.LocalDateTime;
import java.util.*;
import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicBoolean;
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
class WebhookCrashRecoveryIntegrationTest extends PostgresTestSupport {

    private static final String ENDPOINT = "/api/v1/webhooks/github";

    @Autowired
    private MockMvc mockMvc;

    @Autowired
    private WebhookEventRepository webhookEventRepository;

    @Autowired
    private WebhookLeaseJdbcRepository webhookLeaseJdbcRepository;

    @Autowired
    private WebhookEventService webhookEventService;

    @Autowired
    private WebhookLeaseRecoveryScheduler recoveryScheduler;

    @Autowired
    private AnalysisOutboxEventRepository outboxEventRepository;

    @Autowired
    private AnalysisOutboxJdbcRepository outboxJdbcRepository;

    @Autowired
    private AnalysisOutboxRelayScheduler outboxRelayScheduler;

    @Autowired
    private WebhookRecoveryProperties properties;

    @Autowired
    private TransactionTemplate transactionTemplate;

    @Autowired
    private JdbcClient jdbcClient;

    @Autowired
    private ObjectMapper objectMapper;

    @MockitoBean
    private WebhookDispatcher webhookDispatcher;

    @MockitoBean
    private KafkaTemplate<String, String> kafkaTemplate;

    @Value("${github.webhook.secret}")
    private String webhookSecret;

    private final Set<String> trackedDeliveryIds = ConcurrentHashMap.newKeySet();

    @AfterEach
    void cleanUp() {
        if (trackedDeliveryIds.isEmpty()) {
            return;
        }
        transactionTemplate.executeWithoutResult(status -> {
            for (String deliveryId : trackedDeliveryIds) {
                outboxEventRepository.deleteByDeliveryId(deliveryId);
                webhookEventRepository.deleteByDeliveryId(deliveryId);
            }
        });
        trackedDeliveryIds.clear();
    }

    @Test
    void shouldEnforceProcessingAndPublishingLeaseCheckConstraints() {
        String deliveryId = newDeliveryId();
        LocalDateTime now = LocalDateTime.now();

        assertThrows(DataIntegrityViolationException.class, () ->
                webhookEventRepository.saveAndFlush(WebhookEvent.builder()
                        .deliveryId(deliveryId)
                        .eventType("push")
                        .payload("{}")
                        .status(WebhookStatus.PROCESSING)
                        .receivedAt(now)
                        .updatedAt(now)
                        .attemptCount(1)
                        .fencingToken(1L)
                        .leaseExpiresAt(null)
                        .build())
        );

        UUID outboxId = UUID.randomUUID();
        assertThrows(DataIntegrityViolationException.class, () ->
                outboxEventRepository.saveAndFlush(AnalysisOutboxEvent.builder()
                        .id(outboxId)
                        .deliveryId(deliveryId)
                        .idempotencyKey(deliveryId + ":KEY")
                        .eventId(UUID.randomUUID())
                        .eventType("PUSH_ANALYSIS_REQUESTED")
                        .eventVersion("2.0")
                        .aggregateType("REPOSITORY")
                        .topic("vorix.git.repository.events")
                        .partitionKey(UUID.randomUUID().toString())
                        .payload("{}")
                        .status(OutboxStatus.PUBLISHING)
                        .attemptCount(1)
                        .fencingToken(1L)
                        .leaseExpiresAt(null)
                        .nextRetryAt(now)
                        .createdAt(now)
                        .updatedAt(now)
                        .build())
        );
    }

    @Test
    void shouldPreventExpiredOwnerHeartbeatFromResurrectingLease() {
        String deliveryId = newDeliveryId();
        String owner = properties.getEffectiveInstanceId();
        seedProcessingEvent(deliveryId, "push", "{}", owner, 1L, 1, -5);

        LocalDateTime originalExpiry = webhookEventRepository.findByDeliveryId(deliveryId)
                .orElseThrow().getLeaseExpiresAt();

        int renewed = webhookLeaseJdbcRepository.renewLease(deliveryId, 1L, owner, 60L);
        assertEquals(0, renewed);

        WebhookEvent after = webhookEventRepository.findByDeliveryId(deliveryId).orElseThrow();
        assertEquals(originalExpiry, after.getLeaseExpiresAt());
        assertEquals(1L, after.getFencingToken());

        // Wrong owner with valid unexpired lease is also rejected
        String deliveryId2 = newDeliveryId();
        seedProcessingEvent(deliveryId2, "push", "{}", "other-pod", 1L, 1, 60);
        assertEquals(0, webhookLeaseJdbcRepository.renewLease(deliveryId2, 1L, owner, 60L));
    }

    @Test
    void shouldReclaimExpiredProcessingDeliveryExactlyOnceAcrossConcurrentRedeliveryAndSweeper() throws Exception {
        String deliveryId = newDeliveryId();
        String payload = "{\"ref\":\"refs/heads/main\",\"crash\":true}";
        seedProcessingEvent(deliveryId, "push", payload, "crashed-pod", 1L, 1, -10);

        AtomicInteger dispatchCalls = new AtomicInteger(0);
        doAnswer(invocation -> {
            dispatchCalls.incrementAndGet();
            Thread.sleep(50);
            return null;
        }).when(webhookDispatcher).dispatch(eq("push"), anyString());

        int threads = 6;
        ExecutorService executor = Executors.newFixedThreadPool(threads);
        CyclicBarrier barrier = new CyclicBarrier(threads);
        try {
            List<Future<Integer>> futures = new ArrayList<>();
            for (int i = 0; i < threads; i++) {
                final int idx = i;
                futures.add(executor.submit(() -> {
                    barrier.await(5, TimeUnit.SECONDS);
                    if (idx % 2 == 0) {
                        return performSignedWebhook("push", deliveryId, payload)
                                .andReturn().getResponse().getStatus();
                    } else {
                        recoveryScheduler.recoverExpiredLeases();
                        return 200;
                    }
                }));
            }
            for (Future<Integer> future : futures) {
                assertEquals(200, future.get(15, TimeUnit.SECONDS));
            }
        } finally {
            executor.shutdownNow();
        }

        assertEquals(1, dispatchCalls.get());
        WebhookEvent recovered = webhookEventRepository.findByDeliveryId(deliveryId).orElseThrow();
        assertEquals(WebhookStatus.PROCESSED, recovered.getStatus());
        assertEquals(2, recovered.getAttemptCount());
        assertEquals(2L, recovered.getFencingToken());
        assertNull(recovered.getLeaseExpiresAt());
        assertNull(recovered.getLockedBy());
        assertNotNull(recovered.getProcessedAt());
    }

    @Test
    void shouldKeepLongRunningDispatchAliveViaHeartbeatAndPreventFalseReclaim() throws Exception {
        String deliveryId = newDeliveryId();
        String payload = "{\"ref\":\"refs/heads/large-pr\"}";

        Duration origLease = properties.getRecovery().getLeaseDuration();
        Duration origHb = properties.getRecovery().getHeartbeatInterval();
        properties.getRecovery().setLeaseDuration(Duration.ofSeconds(1));
        properties.getRecovery().setHeartbeatInterval(Duration.ofMillis(250));

        try {
            CountDownLatch entered = new CountDownLatch(1);
            CountDownLatch release = new CountDownLatch(1);
            AtomicInteger dispatchCalls = new AtomicInteger(0);

            doAnswer(invocation -> {
                dispatchCalls.incrementAndGet();
                entered.countDown();
                assertTrue(release.await(5, TimeUnit.SECONDS));
                return null;
            }).when(webhookDispatcher).dispatch("push", payload);

            ExecutorService executor = Executors.newSingleThreadExecutor();
            try {
                Future<Integer> request = executor.submit(() ->
                        performSignedWebhook("push", deliveryId, payload)
                                .andReturn().getResponse().getStatus()
                );

                assertTrue(entered.await(5, TimeUnit.SECONDS));
                LocalDateTime initialExpiry = webhookEventRepository.findByDeliveryId(deliveryId)
                        .orElseThrow().getLeaseExpiresAt();

                // Wait past initial 1s lease so heartbeat renewals must keep it alive
                Thread.sleep(1300);

                // Sweeper must NOT reclaim this active delivery
                assertEquals(0, recoveryScheduler.recoverExpiredLeases());

                LocalDateTime renewedExpiry = webhookEventRepository.findByDeliveryId(deliveryId)
                        .orElseThrow().getLeaseExpiresAt();
                assertTrue(renewedExpiry.isAfter(initialExpiry),
                        "Expected heartbeat to advance lease_expires_at");

                release.countDown();
                assertEquals(200, request.get(5, TimeUnit.SECONDS));
            } finally {
                executor.shutdownNow();
            }

            assertEquals(1, dispatchCalls.get());
            WebhookEvent completed = webhookEventRepository.findByDeliveryId(deliveryId).orElseThrow();
            assertEquals(WebhookStatus.PROCESSED, completed.getStatus());
            assertEquals(1, completed.getAttemptCount());
            assertEquals(1L, completed.getFencingToken());
        } finally {
            properties.getRecovery().setLeaseDuration(origLease);
            properties.getRecovery().setHeartbeatInterval(origHb);
        }
    }

    @Test
    void shouldExhaustExpiredProcessingAtMaxAttemptsAndAllowRedrive() throws Exception {
        String deliveryId = newDeliveryId();
        String payload = "{\"ref\":\"refs/heads/poison\"}";
        int maxAttempts = properties.getRecovery().getMaxAttempts();
        seedProcessingEvent(deliveryId, "push", payload, "dead-pod", 5L, maxAttempts, -10);

        recoveryScheduler.recoverExpiredLeases();

        verifyNoInteractions(webhookDispatcher);
        WebhookEvent failed = webhookEventRepository.findByDeliveryId(deliveryId).orElseThrow();
        assertEquals(WebhookStatus.FAILED, failed.getStatus());
        assertNull(failed.getLeaseExpiresAt());
        assertEquals(6L, failed.getFencingToken());
        assertTrue(failed.getErrorMessage().contains("max recovery attempts exhausted"));

        // Redelivery while at maxAttempts must not execute dispatch
        performSignedWebhook("push", deliveryId, payload).andExpect(status().isOk());
        verifyNoInteractions(webhookDispatcher);

        // Redrive resets attemptCount=0 and allows reprocessing
        assertTrue(webhookEventService.redriveFailed(deliveryId));
        performSignedWebhook("push", deliveryId, payload).andExpect(status().isOk());
        verify(webhookDispatcher, times(1)).dispatch("push", payload);

        WebhookEvent recovered = webhookEventRepository.findByDeliveryId(deliveryId).orElseThrow();
        assertEquals(WebhookStatus.PROCESSED, recovered.getStatus());
        assertEquals(1, recovered.getAttemptCount());
    }

    @Test
    void shouldHandleIdempotentSameTokenFinalizationAndRejectStaleOrExpiredTokens() {
        String deliveryId = newDeliveryId();
        String owner = properties.getEffectiveInstanceId();
        seedProcessingEvent(deliveryId, "push", "{}", owner, 3L, 2, 60);

        assertEquals(FinalizeResult.TRANSITIONED,
                webhookLeaseJdbcRepository.markProcessedFenced(deliveryId, 3L, owner));
        // Retry with same token resolves ambiguous commit as success
        assertEquals(FinalizeResult.ALREADY_FINALIZED_BY_SAME_TOKEN,
                webhookLeaseJdbcRepository.markProcessedFenced(deliveryId, 3L, owner));
        // Stale token is never accepted
        assertEquals(FinalizeResult.OWNERSHIP_LOST,
                webhookLeaseJdbcRepository.markProcessedFenced(deliveryId, 2L, owner));

        // Expired lease cannot finalize
        String expiredId = newDeliveryId();
        seedProcessingEvent(expiredId, "push", "{}", owner, 1L, 1, -5);
        assertEquals(FinalizeResult.OWNERSHIP_LOST,
                webhookLeaseJdbcRepository.markProcessedFenced(expiredId, 1L, owner));
    }

    @Test
    void shouldValidateWebhookOwnershipAtomicallyWithWallClockBeforeOutboxEnqueue() throws Exception {
        String deliveryId = newDeliveryId();
        String owner = properties.getEffectiveInstanceId();
        seedProcessingEvent(deliveryId, "push", "{}", owner, 1L, 1, 60);

        Long projectId = 42L;
        UUID repositoryId = UUID.randomUUID();
        String idempotencyKey = "PUSH_ANALYSIS_REQUESTED:repo:" + repositoryId + ":v:1:delivery:" + deliveryId + ":sha:head";
        UUID eventId = UUID.nameUUIDFromBytes(idempotencyKey.getBytes(StandardCharsets.UTF_8));
        String payloadJson = sampleSerializedEvent(eventId, deliveryId, idempotencyKey, projectId, repositoryId);

        assertEquals(OutboxEnqueueResult.ENQUEUED,
                outboxJdbcRepository.enqueueFenced(
                        UUID.randomUUID(), deliveryId, 1L, owner,
                        idempotencyKey, eventId, "vorix.git.repository.events", repositoryId.toString(), payloadJson
                ));

        // Same valid lease + duplicate idempotency key resolves cleanly without duplicating
        assertEquals(OutboxEnqueueResult.ALREADY_ENQUEUED,
                outboxJdbcRepository.enqueueFenced(
                        UUID.randomUUID(), deliveryId, 1L, owner,
                        idempotencyKey, eventId, "vorix.git.repository.events", repositoryId.toString(), payloadJson
                ));
        assertEquals(1, outboxEventRepository.findByDeliveryId(deliveryId).size());

        // Stale fencing token -> WebhookOwnershipLostException
        assertThrows(WebhookOwnershipLostException.class, () ->
                outboxJdbcRepository.enqueueFenced(
                        UUID.randomUUID(), deliveryId, 99L, owner,
                        idempotencyKey + ":2", UUID.randomUUID(), "vorix.git.repository.events", repositoryId.toString(), payloadJson
                ));

        // Expired lease -> WebhookOwnershipLostException even when fencing_token & locked_by match
        String expiredId = newDeliveryId();
        seedProcessingEvent(expiredId, "push", "{}", owner, 1L, 1, -2);
        assertThrows(WebhookOwnershipLostException.class, () ->
                outboxJdbcRepository.enqueueFenced(
                        UUID.randomUUID(), expiredId, 1L, owner,
                        expiredId + ":KEY", UUID.randomUUID(), "vorix.git.repository.events", repositoryId.toString(), payloadJson
                ));
        assertTrue(outboxEventRepository.findByDeliveryId(expiredId).isEmpty());
    }

    @Test
    void shouldRelayOutboxOutsideDbTransactionWithMultiInstanceSafetyAndRetryExhaustion() throws Exception {
        List<UUID> sentEventIds = Collections.synchronizedList(new ArrayList<>());
        AtomicBoolean txActiveDuringKafkaSend = new AtomicBoolean(false);

        doAnswer(invocation -> {
            if (TransactionSynchronizationManager.isActualTransactionActive()) {
                txActiveDuringKafkaSend.set(true);
            }
            ProducerRecord<String, String> rec = invocation.getArgument(0);
            String eventIdHeader = new String(rec.headers().lastHeader("X-Vorix-Event-Id").value(), StandardCharsets.UTF_8);
            sentEventIds.add(UUID.fromString(eventIdHeader));
            return CompletableFuture.<SendResult<String, String>>completedFuture(null);
        }).when(kafkaTemplate).send(ArgumentMatchers.<ProducerRecord<String, String>>any());

        // Isolate from earlier integration tests sharing the same database
        outboxEventRepository.deleteAll();

        // 1. Seed 10 due PENDING rows + 1 future PENDING row
        List<String> dueDeliveries = new ArrayList<>();
        for (int i = 0; i < 10; i++) {
            String dId = newDeliveryId();
            dueDeliveries.add(dId);
            seedOutboxRow(dId, OutboxStatus.PENDING, 0, 0L, null, -5, -5);
        }
        String futureDelivery = newDeliveryId();
        seedOutboxRow(futureDelivery, OutboxStatus.PENDING, 0, 0L, null, 120, -5);

        // Multi-threaded relay across 5 threads with batchSize=3 -> every due row published exactly once
        int origBatch = properties.getOutbox().getBatchSize();
        properties.getOutbox().setBatchSize(3);
        try {
            ExecutorService executor = Executors.newFixedThreadPool(5);
            CyclicBarrier barrier = new CyclicBarrier(5);
            try {
                List<Future<Integer>> futures = new ArrayList<>();
                for (int i = 0; i < 5; i++) {
                    futures.add(executor.submit(() -> {
                        barrier.await(5, TimeUnit.SECONDS);
                        return outboxRelayScheduler.relayOutboxBatch();
                    }));
                }
                int total = 0;
                for (Future<Integer> f : futures) {
                    total += f.get(15, TimeUnit.SECONDS);
                }
                assertEquals(10, total);
            } finally {
                executor.shutdownNow();
            }
        } finally {
            properties.getOutbox().setBatchSize(origBatch);
        }

        assertFalse(txActiveDuringKafkaSend.get(), "Kafka send must NOT run inside an active DB transaction");
        assertEquals(10, sentEventIds.size());
        assertEquals(10, new HashSet<>(sentEventIds).size());
        assertEquals(OutboxStatus.PENDING, outboxEventRepository.findByDeliveryId(futureDelivery).getFirst().getStatus());

        // 2. Expired outbox owner cannot finalize; same-token idempotent finalize works
        String expiredOutboxDelivery = newDeliveryId();
        UUID expiredOutboxId = seedOutboxRow(expiredOutboxDelivery, OutboxStatus.PUBLISHING, 1, 1L, "old-pod", -10, -5);
        assertEquals(FinalizeResult.OWNERSHIP_LOST,
                outboxJdbcRepository.markPublishedFenced(expiredOutboxId, 1L, "old-pod"));
        assertEquals(FinalizeResult.OWNERSHIP_LOST,
                outboxJdbcRepository.scheduleRetryFenced(expiredOutboxId, 1L, "old-pod", 5.0, "err"));
        assertEquals(FinalizeResult.OWNERSHIP_LOST,
                outboxJdbcRepository.markTerminalFailedFenced(expiredOutboxId, 1L, "old-pod", "err"));

        // Relay reclaims expired PUBLISHING row and publishes it
        assertEquals(1, outboxRelayScheduler.relayOutboxBatch());
        AnalysisOutboxEvent published = outboxEventRepository.findById(expiredOutboxId).orElseThrow();
        assertEquals(OutboxStatus.PUBLISHED, published.getStatus());
        assertEquals(FinalizeResult.ALREADY_FINALIZED_BY_SAME_TOKEN,
                outboxJdbcRepository.markPublishedFenced(expiredOutboxId, published.getFencingToken(), properties.getEffectiveInstanceId()));

        // 3. Kafka failure below maxAttempts -> PENDING backoff; at maxAttempts -> FAILED; redrive preserves event_id
        String failDelivery = newDeliveryId();
        UUID failOutboxId = seedOutboxRow(failDelivery, OutboxStatus.PENDING, 0, 0L, null, -5, -5);
        UUID originalEventId = outboxEventRepository.findById(failOutboxId).orElseThrow().getEventId();

        doReturn(CompletableFuture.failedFuture(new RuntimeException("Kafka unavailable")))
                .when(kafkaTemplate).send(ArgumentMatchers.<ProducerRecord<String, String>>any());

        assertEquals(0, outboxRelayScheduler.relayOutboxBatch());
        AnalysisOutboxEvent scheduledRetry = outboxEventRepository.findById(failOutboxId).orElseThrow();
        assertEquals(OutboxStatus.PENDING, scheduledRetry.getStatus());
        assertEquals(1, scheduledRetry.getAttemptCount());
        assertTrue(scheduledRetry.getLastError().contains("Kafka unavailable"));

        // Exhaust at maxAttempts
        String exhaustDelivery = newDeliveryId();
        UUID exhaustId = seedOutboxRow(exhaustDelivery, OutboxStatus.PUBLISHING, properties.getOutbox().getMaxAttempts(), 3L, "dead-pod", -5, -5);
        outboxRelayScheduler.relayOutboxBatch();
        AnalysisOutboxEvent exhausted = outboxEventRepository.findById(exhaustId).orElseThrow();
        assertEquals(OutboxStatus.FAILED, exhausted.getStatus());

        // Redrive resets to PENDING while preserving deterministic event_id
        UUID exhaustEventId = exhausted.getEventId();
        assertEquals(1, outboxJdbcRepository.redriveFailed(exhaustId));
        AnalysisOutboxEvent redriven = outboxEventRepository.findById(exhaustId).orElseThrow();
        assertEquals(OutboxStatus.PENDING, redriven.getStatus());
        assertEquals(0, redriven.getAttemptCount());
        assertEquals(exhaustEventId, redriven.getEventId());
        assertEquals(originalEventId, outboxEventRepository.findById(failOutboxId).orElseThrow().getEventId());
    }

    private String newDeliveryId() {
        String id = "recovery-test-" + UUID.randomUUID();
        trackedDeliveryIds.add(id);
        return id;
    }

    private void seedProcessingEvent(
            String deliveryId,
            String eventType,
            String payload,
            String lockedBy,
            long fencingToken,
            int attemptCount,
            long leaseOffsetSeconds
    ) {
        transactionTemplate.executeWithoutResult(status -> jdbcClient.sql("""
                        INSERT INTO webhook_events (
                            id, delivery_id, event_type, payload, status,
                            received_at, updated_at, attempt_count,
                            locked_by, locked_at, lease_expires_at, fencing_token
                        )
                        VALUES (
                            :id, :deliveryId, :eventType, CAST(:payload AS jsonb), 'PROCESSING',
                            (clock_timestamp() AT TIME ZONE 'UTC'),
                            (clock_timestamp() AT TIME ZONE 'UTC'),
                            :attemptCount,
                            :lockedBy,
                            (clock_timestamp() AT TIME ZONE 'UTC'),
                            (clock_timestamp() AT TIME ZONE 'UTC') + make_interval(secs => CAST(:offsetSeconds AS DOUBLE PRECISION)),
                            :fencingToken
                        )
                        """)
                .param("id", UUID.randomUUID())
                .param("deliveryId", deliveryId)
                .param("eventType", eventType)
                .param("payload", payload)
                .param("attemptCount", attemptCount)
                .param("lockedBy", lockedBy)
                .param("offsetSeconds", leaseOffsetSeconds)
                .param("fencingToken", fencingToken)
                .update());
    }

    private UUID seedOutboxRow(
            String deliveryId,
            OutboxStatus status,
            int attemptCount,
            long fencingToken,
            String lockedBy,
            long nextRetryOffsetSeconds,
            long leaseOffsetSeconds
    ) throws Exception {
        UUID id = UUID.randomUUID();
        Long projectId = 42L;
        UUID repositoryId = UUID.randomUUID();
        String idempotencyKey = "PUSH_ANALYSIS_REQUESTED:repo:" + repositoryId + ":v:1:delivery:" + deliveryId + ":sha:head";
        UUID eventId = UUID.nameUUIDFromBytes(idempotencyKey.getBytes(StandardCharsets.UTF_8));
        String payloadJson = sampleSerializedEvent(eventId, deliveryId, idempotencyKey, projectId, repositoryId);

        transactionTemplate.executeWithoutResult(tx -> jdbcClient.sql("""
                        INSERT INTO analysis_outbox_events (
                            id, delivery_id, idempotency_key, event_id,
                            event_type, event_version, aggregate_type, aggregate_id,
                            topic, partition_key,
                            payload, status, attempt_count, fencing_token, locked_by, lease_expires_at,
                            next_retry_at, created_at, updated_at
                        )
                        VALUES (
                            :id, :deliveryId, :idempotencyKey, :eventId,
                            'PUSH_ANALYSIS_REQUESTED', '2.0', 'REPOSITORY', :partitionKey,
                            'vorix.git.repository.events', :partitionKey,
                            CAST(:payload AS jsonb), :status, :attemptCount, :fencingToken, :lockedBy,
                            CASE WHEN :status = 'PUBLISHING'
                                 THEN (clock_timestamp() AT TIME ZONE 'UTC') + make_interval(secs => CAST(:leaseOffset AS DOUBLE PRECISION))
                                 ELSE NULL END,
                            (clock_timestamp() AT TIME ZONE 'UTC') + make_interval(secs => CAST(:nextRetryOffset AS DOUBLE PRECISION)),
                            (clock_timestamp() AT TIME ZONE 'UTC'),
                            (clock_timestamp() AT TIME ZONE 'UTC')
                        )
                        """)
                .param("id", id)
                .param("deliveryId", deliveryId)
                .param("idempotencyKey", idempotencyKey)
                .param("eventId", eventId)
                .param("partitionKey", repositoryId.toString())
                .param("payload", payloadJson)
                .param("status", status.name())
                .param("attemptCount", attemptCount)
                .param("fencingToken", fencingToken)
                .param("lockedBy", lockedBy)
                .param("leaseOffset", leaseOffsetSeconds)
                .param("nextRetryOffset", nextRetryOffsetSeconds)
                .update());
        return id;
    }

    private String sampleSerializedEvent(
            UUID eventId,
            String deliveryId,
            String idempotencyKey,
            Long projectId,
            UUID repositoryId
    ) throws Exception {
        RepositoryEventPayloads.PushAnalysisPayload payload = new RepositoryEventPayloads.PushAnalysisPayload(
                projectId,
                repositoryId,
                1L,
                100L,
                1L,
                "vorix/repo",
                "main",
                "refs/heads/main",
                "base",
                "head",
                false,
                List.of()
        );
        VorixEventEnvelope<RepositoryEventPayloads.PushAnalysisPayload> event = new VorixEventEnvelope<>(
                eventId,
                "PUSH_ANALYSIS_REQUESTED",
                VorixEventEnvelope.VERSION_2_0,
                Instant.now(),
                UUID.randomUUID().toString(),
                deliveryId,
                idempotencyKey,
                repositoryId.toString(),
                repositoryId.toString(),
                payload
        );
        return objectMapper.writeValueAsString(event);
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
}
