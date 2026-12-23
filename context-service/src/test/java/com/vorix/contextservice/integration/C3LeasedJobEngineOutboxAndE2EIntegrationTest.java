package com.vorix.contextservice.integration;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.vorix.contextservice.domain.enums.CommitResolutionSource;
import com.vorix.contextservice.domain.enums.IndexingJobStatus;
import com.vorix.contextservice.domain.enums.JobExecutionStage;
import com.vorix.contextservice.domain.enums.JobFenceResult;
import com.vorix.contextservice.domain.enums.OutboxEventStatus;
import com.vorix.contextservice.domain.model.IndexingJobRecord;
import com.vorix.contextservice.job.IndexingJobExecutionEngine;
import com.vorix.contextservice.job.IndexingJobExecutionEngine.ExecutionOutcomeType;
import com.vorix.contextservice.job.IndexingJobExecutionEngine.JobExecutionReport;
import com.vorix.contextservice.job.IndexingJobProcessor.JobExecutionOutcome;
import com.vorix.contextservice.job.IndexingJobRecoveryScheduler;
import com.vorix.contextservice.job.IndexingJobRecoveryScheduler.RecoveryCycleResult;
import com.vorix.contextservice.outbox.ContextOutboxRelayScheduler;
import com.vorix.contextservice.outbox.ContextOutboxRelayScheduler.RelayCycleSummary;
import com.vorix.contextservice.outbox.ContextOutboxService;
import com.vorix.contextservice.outbox.OutboxEventDraft;
import com.vorix.contextservice.persistence.repository.ContextFoundationJdbcRepository;
import com.vorix.contextservice.persistence.repository.ContextOutboxJdbcRepository;
import com.vorix.contextservice.persistence.repository.IndexingJobJdbcRepository;
import com.vorix.contextservice.persistence.repository.IndexingJobJdbcRepository.EnqueueJobCommand;
import com.vorix.contextservice.persistence.repository.IndexingJobJdbcRepository.JobErrorRecord;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.test.context.EmbeddedKafka;
import org.springframework.test.annotation.DirtiesContext;
import org.springframework.test.context.ActiveProfiles;
import org.springframework.test.context.TestPropertySource;
import org.springframework.transaction.PlatformTransactionManager;
import org.springframework.transaction.support.TransactionTemplate;

import java.time.Duration;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.function.BooleanSupplier;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * C3 Integration Test Suite C, D, E, G:
 * Real PostgreSQL 16 + pgvector Testcontainers + EmbeddedKafka verification of:
 * - Concurrent multi-replica FOR UPDATE SKIP LOCKED claiming, lease renewal, and fencing-token rejection.
 * - Transient retry scheduling, exponential backoff, secret-redacted error audit, and dead-letter exhaustion.
 * - Transactional outbox atomic commit/rollback, concurrent dispatchers, crashed-dispatcher lease recovery.
 * - Complete Section 15G 14-step end-to-end scenario: Kafka ingest -> replica A claims & crashes ->
 *   lease expires -> replica B recovers -> stale replica A update rejected -> replica B completes + outbox ->
 *   outbox published to Kafka -> duplicate Kafka redelivery ignored safely.
 */
@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT)
@ActiveProfiles("test")
@EmbeddedKafka(
        partitions = 1,
        topics = {
                "vorix.git.repository.events",
                "vorix.project.lifecycle",
                "vorix.context.events"
        }
)
@TestPropertySource(properties = {
        "spring.kafka.bootstrap-servers=${spring.embedded.kafka.brokers}",
        "vorix.instance.id=replica-a",
        "vorix.security.revocation.kafka-enabled=false",
        "vorix.security.revocation.require-bootstrap=false",
        "vorix.context.kafka.consumers-enabled=true",
        "vorix.context.kafka.consumer-group=context-service-ingestion",
        "vorix.context.kafka.concurrency=1",
        "vorix.context.jobs.lease-duration=2s",
        "vorix.context.jobs.heartbeat-interval=500ms",
        "vorix.context.jobs.retry-initial-delay=1s",
        "vorix.context.jobs.max-attempts=3",
        "vorix.context.jobs.claim-batch-size=10",
        "vorix.context.outbox.lease-duration=2s",
        "vorix.context.outbox.max-attempts=3",
        "vorix.context.outbox.retry-initial-delay=1s",
        "vorix.context.workers.poll-enabled=false",
        "vorix.context.outbox.relay-enabled=false"
})
@DirtiesContext(classMode = DirtiesContext.ClassMode.AFTER_CLASS)
class C3LeasedJobEngineOutboxAndE2EIntegrationTest extends PostgresTestSupport {

    private static final String REPO_TOPIC = "vorix.git.repository.events";
    private static final String CONTEXT_EVENTS_TOPIC = "vorix.context.events";

    @Value("${spring.embedded.kafka.brokers}")
    private String embeddedBrokers;

    @Autowired
    @Qualifier("contextKafkaTemplate")
    private KafkaTemplate<String, String> kafkaTemplate;

    @Autowired
    private JdbcClient jdbcClient;

    @Autowired
    private ContextFoundationJdbcRepository foundationRepository;

    @Autowired
    private IndexingJobJdbcRepository jobRepository;

    @Autowired
    private IndexingJobExecutionEngine executionEngine;

    @Autowired
    private IndexingJobRecoveryScheduler recoveryScheduler;

    @Autowired
    private ContextOutboxJdbcRepository outboxRepository;

    @Autowired
    private ContextOutboxService outboxService;

    @Autowired
    private ContextOutboxRelayScheduler outboxRelayScheduler;

    @Autowired
    private PlatformTransactionManager transactionManager;

    private final ObjectMapper objectMapper = new ObjectMapper();

    @BeforeEach
    void cleanTables() {
        jdbcClient.sql("""
                TRUNCATE TABLE
                    context_indexing_job_errors,
                    context_indexing_jobs,
                    context_outbox_events,
                    processed_logical_operations,
                    consumed_events,
                    context_branch_index_state,
                    context_index_generations,
                    context_repository_state,
                    context_project_lifecycle_state
                CASCADE
                """).update();
    }

    @Test
    void concurrentTwoReplicaClaimingIsExclusiveAndFencingGuardsRenewalsAndUpdates() throws Exception {
        long projectId = 1001L;
        for (int i = 0; i < 10; i++) {
            UUID repoId = UUID.randomUUID();
            enqueueJob(projectId, repoId, 1L, "refs/heads/main", "a".repeat(39) + i, 3);
        }

        ExecutorService pool = Executors.newFixedThreadPool(2);
        CountDownLatch start = new CountDownLatch(1);
        Future<List<IndexingJobRecord>> fA = pool.submit(() -> {
            start.await(5, TimeUnit.SECONDS);
            return jobRepository.claimNextDueJobs("replica-a", 30, 5);
        });
        Future<List<IndexingJobRecord>> fB = pool.submit(() -> {
            start.await(5, TimeUnit.SECONDS);
            return jobRepository.claimNextDueJobs("replica-b", 30, 5);
        });
        start.countDown();

        List<IndexingJobRecord> claimedA = fA.get(10, TimeUnit.SECONDS);
        List<IndexingJobRecord> claimedB = fB.get(10, TimeUnit.SECONDS);
        pool.shutdownNow();

        Set<UUID> idsA = claimedA.stream().map(IndexingJobRecord::jobId).collect(java.util.stream.Collectors.toSet());
        Set<UUID> idsB = claimedB.stream().map(IndexingJobRecord::jobId).collect(java.util.stream.Collectors.toSet());
        Set<UUID> intersection = new HashSet<>(idsA);
        intersection.retainAll(idsB);

        assertThat(intersection).isEmpty();
        assertThat(idsA.size() + idsB.size()).isEqualTo(10);

        IndexingJobRecord jobOwnedByA = claimedA.getFirst();
        assertThat(jobOwnedByA.fencingToken()).isEqualTo(1L);
        assertThat(jobOwnedByA.lockedBy()).isEqualTo("replica-a");

        // Owner with matching fencing token renews successfully
        assertThat(jobRepository.renewLeaseFenced(jobOwnedByA.jobId(), 1L, "replica-a", 30))
                .isEqualTo(JobFenceResult.TRANSITIONED);

        // Wrong owner or stale fencing token is rejected
        assertThat(jobRepository.renewLeaseFenced(jobOwnedByA.jobId(), 1L, "replica-b", 30))
                .isEqualTo(JobFenceResult.STALE_FENCING_TOKEN_OR_LEASE_LOST);
        assertThat(jobRepository.renewLeaseFenced(jobOwnedByA.jobId(), 0L, "replica-a", 30))
                .isEqualTo(JobFenceResult.STALE_FENCING_TOKEN_OR_LEASE_LOST);
    }

    @Test
    void retriesScheduleWithAuditTrailAndExhaustToDeadLetterFailedWithRedactedDiagnostics() {
        UUID repoId = UUID.randomUUID();
        UUID jobId = enqueueJob(1002L, repoId, 1L, "refs/heads/main", "b".repeat(40), 2);

        // Attempt 1: transient failure containing a secret -> RETRY_WAIT + redacted error audit row
        IndexingJobRecord attempt1 = jobRepository.claimNextDueJobs("replica-a", 30, 1).getFirst();
        JobExecutionReport r1 = executionEngine.executeClaimedJob(attempt1, "replica-a",
                (job, lease) -> JobExecutionOutcome.retryableFailure(
                        JobExecutionStage.SNAPSHOT_FETCH,
                        "UPSTREAM_TIMEOUT",
                        "Git timeout with Authorization: Bearer secret.jwt.token and client_secret=topsecret",
                        null
                ));
        assertThat(r1.outcomeType()).isEqualTo(ExecutionOutcomeType.RETRY_SCHEDULED);
        assertThat(jobRepository.findById(jobId).orElseThrow().status()).isEqualTo(IndexingJobStatus.RETRY_WAIT);

        // Make retry immediately due
        jdbcClient.sql("UPDATE context_indexing_jobs SET next_run_at = clock_timestamp() - interval '1 second' WHERE job_id = :id")
                .param("id", jobId)
                .update();

        // Attempt 2 (== maxAttempts=2): exhausts retries -> FAILED dead-letter
        IndexingJobRecord attempt2 = jobRepository.claimNextDueJobs("replica-a", 30, 1).getFirst();
        JobExecutionReport r2 = executionEngine.executeClaimedJob(attempt2, "replica-a",
                (job, lease) -> JobExecutionOutcome.retryableFailure(
                        JobExecutionStage.SNAPSHOT_FETCH,
                        "UPSTREAM_TIMEOUT",
                        "Still unreachable",
                        null
                ));
        assertThat(r2.outcomeType()).isEqualTo(ExecutionOutcomeType.FAILED_DEAD_LETTER);
        assertThat(jobRepository.findById(jobId).orElseThrow().status()).isEqualTo(IndexingJobStatus.FAILED);

        List<JobErrorRecord> errors = jobRepository.findErrorsByJobId(jobId);
        assertThat(errors).hasSize(2);
        assertThat(errors.getFirst().detail()).doesNotContain("secret.jwt.token").doesNotContain("topsecret").contains("[REDACTED]");

        // Permanent failure on attempt 1 transitions immediately to FAILED without retrying
        UUID permJobId = enqueueJob(1002L, UUID.randomUUID(), 1L, "refs/heads/main", "c".repeat(40), 5);
        IndexingJobRecord permClaimed = jobRepository.claimNextDueJobs("replica-a", 30, 1).getFirst();
        JobExecutionReport permReport = executionEngine.executeClaimedJob(permClaimed, "replica-a",
                (job, lease) -> JobExecutionOutcome.permanentFailure(
                        JobExecutionStage.AUTHORITY_CHECK, "CONTRACT_VIOLATION", "Invalid repo state"));
        assertThat(permReport.outcomeType()).isEqualTo(ExecutionOutcomeType.FAILED_DEAD_LETTER);
        assertThat(jobRepository.findById(permJobId).orElseThrow().status()).isEqualTo(IndexingJobStatus.FAILED);
    }

    @Test
    void transactionalOutboxCommitsAtomicallySupportsConcurrentDispatchersAndRecoversExpiredLeases() throws Exception {
        // 1. Atomic rollback test: if outbox insert fails, job completion rolls back too
        UUID rollbackJobId = enqueueJob(1003L, UUID.randomUUID(), 1L, "refs/heads/main", "d".repeat(40), 3);
        IndexingJobRecord claimedRollback = jobRepository.claimNextDueJobs("replica-a", 30, 1).getFirst();
        TransactionTemplate tx = new TransactionTemplate(transactionManager);
        assertThatThrownBy(() -> tx.executeWithoutResult(status -> {
            assertThat(jobRepository.markCompletedFencedInCurrentTx(claimedRollback.jobId(), claimedRollback.fencingToken(), "replica-a"))
                    .isEqualTo(JobFenceResult.TRANSITIONED);
            throw new RuntimeException("Simulated outbox write failure");
        })).isInstanceOf(RuntimeException.class);
        assertThat(jobRepository.findById(rollbackJobId).orElseThrow().status()).isEqualTo(IndexingJobStatus.RUNNING);

        // 2. Enqueue 6 outbox events and run 2 concurrent dispatchers -> disjoint claims, all PUBLISHED
        List<UUID> outboxEventIds = new ArrayList<>();
        tx.executeWithoutResult(status -> {
            for (int i = 0; i < 6; i++) {
                UUID eventId = UUID.randomUUID();
                outboxEventIds.add(eventId);
                outboxService.enqueueInCurrentTransaction(new OutboxEventDraft(
                        CONTEXT_EVENTS_TOPIC,
                        "1003",
                        "INDEXING_JOB",
                        UUID.randomUUID().toString(),
                        "CONTEXT_INDEXING_COMPLETED",
                        "outbox-concurrent-" + i,
                        eventId,
                        "corr-outbox-" + i,
                        null,
                        Map.of("projectId", 1003L, "seq", i)
                ));
            }
        });

        ExecutorService pool = Executors.newFixedThreadPool(2);
        CountDownLatch start = new CountDownLatch(1);
        Future<RelayCycleSummary> d1 = pool.submit(() -> {
            start.await(5, TimeUnit.SECONDS);
            return outboxRelayScheduler.relayOutboxBatch("dispatcher-1");
        });
        Future<RelayCycleSummary> d2 = pool.submit(() -> {
            start.await(5, TimeUnit.SECONDS);
            return outboxRelayScheduler.relayOutboxBatch("dispatcher-2");
        });
        start.countDown();
        RelayCycleSummary s1 = d1.get(10, TimeUnit.SECONDS);
        RelayCycleSummary s2 = d2.get(10, TimeUnit.SECONDS);
        pool.shutdownNow();

        assertThat(s1.publishedCount() + s2.publishedCount()).isEqualTo(6);
        assertThat(outboxRepository.countByStatus(OutboxEventStatus.PUBLISHED)).isEqualTo(6L);

        // 3. Crashed dispatcher lease recovery: claim row as dispatcher-crashed, expire lease, reclaim as dispatcher-2
        UUID crashEventId = UUID.randomUUID();
        tx.executeWithoutResult(status -> outboxService.enqueueInCurrentTransaction(new OutboxEventDraft(
                CONTEXT_EVENTS_TOPIC, "1003", "INDEXING_JOB", UUID.randomUUID().toString(),
                "CONTEXT_INDEXING_COMPLETED", "outbox-crash-recovery", crashEventId, "corr-crash", null,
                Map.of("recovered", true)
        )));
        var crashedClaim = outboxRepository.claimPendingForPublish("dispatcher-crashed", 1, 3, 1).getFirst();
        jdbcClient.sql("UPDATE context_outbox_events SET lease_expires_at = clock_timestamp() - interval '2 seconds' WHERE id = :id")
                .param("id", crashedClaim.id())
                .update();

        RelayCycleSummary recoverySummary = outboxRelayScheduler.relayOutboxBatch("dispatcher-2");
        assertThat(recoverySummary.reclaimedCount()).isEqualTo(1);
        assertThat(recoverySummary.publishedCount()).isEqualTo(1);
        assertThat(outboxRepository.findStatusById(crashedClaim.id())).contains(OutboxEventStatus.PUBLISHED);

        // Stale crashed dispatcher cannot overwrite with old fencing token
        assertThat(outboxRepository.markPublishedFenced(crashedClaim.id(), crashedClaim.fencingToken(), "dispatcher-crashed"))
                .isEqualTo(JobFenceResult.STALE_FENCING_TOKEN_OR_LEASE_LOST);
    }

    @Test
    void fullFourteenStepEndToEndCrashFencingRecoveryOutboxAndDuplicateDeliveryScenario() throws Exception {
        long projectId = 2026L;
        UUID repoId = UUID.randomUUID();
        UUID linkEventId = UUID.randomUUID();
        UUID pushEventId = UUID.randomUUID();
        String headSha = "e".repeat(40);
        String correlationId = "corr-e2e-" + pushEventId;

        // Steps 1-5: Publish REPOSITORY_LINKED + PUSH_ANALYSIS_REQUESTED -> Context Service consumes,
        // persists inbox + QUEUED jobs in same transaction, and acknowledges Kafka.
        send(REPO_TOPIC, repoId.toString(), repoLinkedJson(linkEventId, projectId, repoId, 1L, "main"));
        awaitCondition(() -> foundationRepository.findRepositoryState(repoId).isPresent(), 10_000);
        // Complete the initial REPOSITORY_LINKED job so our E2E focus is cleanly on the PUSH job
        for (IndexingJobRecord initialJob : jobRepository.claimNextDueJobs("setup-worker", 30, 5)) {
            jobRepository.markCompletedFenced(initialJob.jobId(), initialJob.fencingToken(), "setup-worker");
        }

        String pushPayload = pushJson(pushEventId, correlationId, projectId, repoId, 1L, "main", "refs/heads/main", headSha);
        send(REPO_TOPIC, repoId.toString(), pushPayload);
        awaitCondition(() -> jobRepository.findByRepositoryId(repoId).stream()
                .anyMatch(j -> "PUSH".equals(j.triggerType())), 10_000);

        IndexingJobRecord queuedJob = jobRepository.findByRepositoryId(repoId).stream()
                .filter(j -> "PUSH".equals(j.triggerType()))
                .findFirst()
                .orElseThrow();
        assertThat(queuedJob.status()).isEqualTo(IndexingJobStatus.QUEUED);

        // Step 6: Worker replica A claims the job
        IndexingJobRecord claimedByA = jobRepository.claimNextDueJobs("replica-a", 2, 1).getFirst();
        assertThat(claimedByA.jobId()).isEqualTo(queuedJob.jobId());
        assertThat(claimedByA.lockedBy()).isEqualTo("replica-a");
        assertThat(claimedByA.fencingToken()).isEqualTo(1L);
        assertThat(claimedByA.status()).isEqualTo(IndexingJobStatus.RUNNING);

        // Step 7: Worker replica A crashes -> lease expires without cleanup
        jdbcClient.sql("UPDATE context_indexing_jobs SET lease_expires_at = clock_timestamp() - interval '3 seconds' WHERE job_id = :id")
                .param("id", claimedByA.jobId())
                .update();

        // Step 8: Recovery detects expired lease -> transitions to RETRY_WAIT and bumps fencing_token to 2
        RecoveryCycleResult recovery = recoveryScheduler.recoverOnce();
        assertThat(recovery.recoveredToRetryCount()).isEqualTo(1);
        IndexingJobRecord afterRecovery = jobRepository.findById(claimedByA.jobId()).orElseThrow();
        assertThat(afterRecovery.status()).isEqualTo(IndexingJobStatus.RETRY_WAIT);
        assertThat(afterRecovery.fencingToken()).isEqualTo(2L);

        // Step 9: Worker replica B recovers & claims the job (fencing_token=3)
        jdbcClient.sql("UPDATE context_indexing_jobs SET next_run_at = clock_timestamp() - interval '1 second' WHERE job_id = :id")
                .param("id", claimedByA.jobId())
                .update();
        IndexingJobRecord claimedByB = jobRepository.claimNextDueJobs("replica-b", 30, 1).getFirst();
        assertThat(claimedByB.lockedBy()).isEqualTo("replica-b");
        assertThat(claimedByB.fencingToken()).isEqualTo(3L);

        // Step 10: Original worker replica A wakes up and attempts stale renewal & completion with fencing_token=1 -> REJECTED!
        assertThat(jobRepository.renewLeaseFenced(claimedByA.jobId(), 1L, "replica-a", 30))
                .isEqualTo(JobFenceResult.STALE_FENCING_TOKEN_OR_LEASE_LOST);
        assertThat(jobRepository.markCompletedFenced(claimedByA.jobId(), 1L, "replica-a"))
                .isEqualTo(JobFenceResult.STALE_FENCING_TOKEN_OR_LEASE_LOST);

        // Step 11: Worker replica B executes controlled processor -> COMPLETED + transactional outbox committed atomically
        UUID outboxEventId = UUID.randomUUID();
        JobExecutionReport reportB = executionEngine.executeClaimedJob(claimedByB, "replica-b",
                (job, lease) -> {
                    lease.assertOwnership();
                    return JobExecutionOutcome.succeededWithOutbox(new OutboxEventDraft(
                            CONTEXT_EVENTS_TOPIC,
                            String.valueOf(job.projectId()),
                            "INDEXING_JOB",
                            job.jobId().toString(),
                            "CONTEXT_INDEXING_COMPLETED",
                            "job-completed:" + job.jobId(),
                            outboxEventId,
                            job.correlationId(),
                            job.triggerEventId().toString(),
                            Map.of(
                                    "projectId", job.projectId(),
                                    "repositoryId", job.repositoryId().toString(),
                                    "linkVersion", job.linkVersion(),
                                    "jobId", job.jobId().toString(),
                                    "worker", "replica-b"
                            )
                    ));
                });
        assertThat(reportB.outcomeType()).isEqualTo(ExecutionOutcomeType.COMPLETED);
        assertThat(jobRepository.findById(claimedByA.jobId()).orElseThrow().status()).isEqualTo(IndexingJobStatus.COMPLETED);
        assertThat(outboxRepository.countByStatus(OutboxEventStatus.PENDING)).isEqualTo(1L);

        // Step 12: Outbox dispatcher publishes to Kafka and marks PUBLISHED
        RelayCycleSummary relaySummary = outboxRelayScheduler.relayOutboxBatch("replica-b");
        assertThat(relaySummary.publishedCount()).isEqualTo(1);
        assertThat(outboxRepository.countByStatus(OutboxEventStatus.PUBLISHED)).isEqualTo(1L);

        // Step 13: Verify Kafka topic received the outbox event envelope with matching eventId & correlationId
        List<ConsumerRecord<String, String>> publishedRecords = pollRecords(
                CONTEXT_EVENTS_TOPIC, "e2e-outbox-verifier-" + UUID.randomUUID(), 1, 10_000);
        boolean foundExpectedOutbox = false;
        for (ConsumerRecord<String, String> rec : publishedRecords) {
            JsonNode node = objectMapper.readTree(rec.value());
            if (outboxEventId.toString().equals(node.path("eventId").asText())) {
                assertThat(node.path("eventType").asText()).isEqualTo("CONTEXT_INDEXING_COMPLETED");
                assertThat(node.path("eventVersion").asText()).isEqualTo("2.0");
                assertThat(node.path("correlationId").asText()).isEqualTo(correlationId);
                foundExpectedOutbox = true;
            }
        }
        assertThat(foundExpectedOutbox).isTrue();

        // Step 14: Re-deliver duplicate original Kafka event -> idempotently ignored; job remains COMPLETED; zero duplicates
        send(REPO_TOPIC, repoId.toString(), pushPayload);
        Thread.sleep(600);
        List<IndexingJobRecord> finalPushJobs = jobRepository.findByRepositoryId(repoId).stream()
                .filter(j -> "PUSH".equals(j.triggerType()))
                .toList();
        assertThat(finalPushJobs).hasSize(1);
        assertThat(finalPushJobs.getFirst().status()).isEqualTo(IndexingJobStatus.COMPLETED);
        assertThat(finalPushJobs.getFirst().fencingToken()).isEqualTo(3L);
    }

    // --- Helpers ---

    private UUID enqueueJob(long projectId, UUID repoId, long linkVersion, String refName, String headSha, int maxAttempts) {
        UUID jobId = UUID.randomUUID();
        boolean inserted = jobRepository.enqueueIfNotActiveInCurrentTx(new EnqueueJobCommand(
                jobId, projectId, repoId, linkVersion, "main", refName,
                null, headSha, CommitResolutionSource.PENDING_RESOLUTION, null,
                "PUSH", UUID.randomUUID(), "corr-" + jobId,
                false, (short) 5, maxAttempts,
                "dedup:" + projectId + ":" + repoId + ":" + linkVersion + ":" + refName + ":" + jobId,
                IndexingJobStatus.QUEUED
        ));
        assertThat(inserted).isTrue();
        return jobId;
    }

    private void send(String topic, String key, String value) throws Exception {
        kafkaTemplate.send(new ProducerRecord<>(topic, key, value)).get(5, TimeUnit.SECONDS);
    }

    private List<ConsumerRecord<String, String>> pollRecords(String topic, String groupId, int minCount, long timeoutMs) {
        Properties props = new Properties();
        props.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, embeddedBrokers);
        props.put(ConsumerConfig.GROUP_ID_CONFIG, groupId);
        props.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");
        props.put(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, "false");
        props.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());
        props.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());

        List<ConsumerRecord<String, String>> collected = new ArrayList<>();
        long deadline = System.currentTimeMillis() + timeoutMs;
        try (KafkaConsumer<String, String> consumer = new KafkaConsumer<>(props)) {
            consumer.subscribe(List.of(topic));
            while (System.currentTimeMillis() < deadline && collected.size() < minCount) {
                ConsumerRecords<String, String> records = consumer.poll(Duration.ofMillis(200));
                records.forEach(collected::add);
            }
        }
        return collected;
    }

    private static void awaitCondition(BooleanSupplier condition, long timeoutMs) throws InterruptedException {
        long deadline = System.currentTimeMillis() + timeoutMs;
        while (System.currentTimeMillis() < deadline) {
            if (condition.getAsBoolean()) {
                return;
            }
            Thread.sleep(50);
        }
        assertThat(condition.getAsBoolean()).as("Condition was not satisfied within %dms", timeoutMs).isTrue();
    }

    private static String repoLinkedJson(UUID eventId, long projectId, UUID repoId, long linkVersion, String defaultBranch) {
        return """
                {
                  "eventId": "%s",
                  "eventType": "REPOSITORY_LINKED",
                  "eventVersion": "2.0",
                  "occurredAt": "2026-04-01T12:00:00Z",
                  "correlationId": "corr-%s",
                  "causationId": null,
                  "idempotencyKey": "idem-%s",
                  "partitionKey": "%s",
                  "aggregateId": "%s",
                  "payload": {
                    "projectId": %d,
                    "repositoryId": "%s",
                    "linkVersion": %d,
                    "installationId": 100,
                    "githubRepositoryId": 200,
                    "fullName": "vorix/e2e",
                    "defaultBranch": "%s",
                    "linkedByUserId": null
                  }
                }
                """.formatted(eventId, eventId, eventId, repoId, repoId, projectId, repoId, linkVersion, defaultBranch);
    }

    private static String pushJson(UUID eventId, String correlationId, long projectId, UUID repoId,
                                   long linkVersion, String defaultBranch, String ref, String headSha) {
        return """
                {
                  "eventId": "%s",
                  "eventType": "PUSH_ANALYSIS_REQUESTED",
                  "eventVersion": "2.0",
                  "occurredAt": "2026-04-01T12:00:01Z",
                  "correlationId": "%s",
                  "causationId": null,
                  "idempotencyKey": "idem-%s",
                  "partitionKey": "%s",
                  "aggregateId": "%s",
                  "payload": {
                    "projectId": %d,
                    "repositoryId": "%s",
                    "linkVersion": %d,
                    "installationId": 100,
                    "githubRepositoryId": 200,
                    "fullName": "vorix/e2e",
                    "defaultBranch": "%s",
                    "ref": "%s",
                    "baseSha": null,
                    "headSha": "%s",
                    "compareTruncated": false,
                    "changedFiles": []
                  }
                }
                """.formatted(eventId, correlationId, eventId, repoId, repoId,
                projectId, repoId, linkVersion, defaultBranch, ref, headSha);
    }
}
