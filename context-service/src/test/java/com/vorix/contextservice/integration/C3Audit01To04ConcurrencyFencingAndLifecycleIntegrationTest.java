package com.vorix.contextservice.integration;

import com.sun.net.httpserver.HttpServer;
import com.vorix.contextservice.config.ContextProperties;
import com.vorix.contextservice.domain.enums.CommitResolutionSource;
import com.vorix.contextservice.domain.enums.IndexingJobStatus;
import com.vorix.contextservice.domain.enums.JobExecutionStage;
import com.vorix.contextservice.domain.enums.JobFenceResult;
import com.vorix.contextservice.domain.enums.OutboxEventStatus;
import com.vorix.contextservice.domain.enums.ProjectLifecycleStatus;
import com.vorix.contextservice.domain.enums.RepositoryLinkStatus;
import com.vorix.contextservice.domain.model.IndexingJobRecord;
import com.vorix.contextservice.ingestion.consumer.BusinessDlqRecordRecoverer;
import com.vorix.contextservice.ingestion.idempotency.DualIdempotencyExecutor.IdempotencyOutcome;
import com.vorix.contextservice.ingestion.service.BusinessEventIngestionService;
import com.vorix.contextservice.job.IndexingJobExecutionEngine;
import com.vorix.contextservice.job.IndexingJobExecutionEngine.ExecutionOutcomeType;
import com.vorix.contextservice.job.IndexingJobExecutionEngine.JobExecutionReport;
import com.vorix.contextservice.job.IndexingJobProcessor.JobExecutionOutcome;
import com.vorix.contextservice.job.JobLeaseHandle.CancellationReason;
import com.vorix.contextservice.job.JobLeaseLostException;
import com.vorix.contextservice.outbox.ContextOutboxService;
import com.vorix.contextservice.outbox.OutboxEventDraft;
import com.vorix.contextservice.persistence.repository.ContextFoundationJdbcRepository;
import com.vorix.contextservice.persistence.repository.ContextFoundationJdbcRepository.LockedRepositoryState;
import com.vorix.contextservice.persistence.repository.ContextOutboxJdbcRepository;
import com.vorix.contextservice.persistence.repository.IndexingJobJdbcRepository;
import com.vorix.contextservice.persistence.repository.IndexingJobJdbcRepository.EnqueueJobCommand;
import com.vorix.contextservice.security.correlation.CorrelationIdFilter;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.header.Header;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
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
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;
import org.springframework.test.context.TestPropertySource;
import org.springframework.transaction.PlatformTransactionManager;
import org.springframework.transaction.support.TransactionTemplate;

import java.io.IOException;
import java.io.OutputStream;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.UUID;
import java.util.concurrent.Callable;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * C3 Reliability Hardening Audit Integration Suite (AUDIT-01, AUDIT-02, AUDIT-03, AUDIT-04):
 * Real PostgreSQL 16 + pgvector:0.8.7-pg16 Testcontainers + EmbeddedKafka + real embedded HTTP
 * Authority servers (Auth/Project/Git) verifying:
 * - AUDIT-01: Full DLQ source metadata headers and stable deterministic X-Vorix-DLQ-Identity.
 * - AUDIT-02: Real PostgreSQL multi-replica concurrency races across same-repo and cross-topic events
 *   serialized by per-aggregate pg_advisory_xact_lock without blocking unrelated repositories.
 * - AUDIT-03: Real PostgreSQL fencing, heartbeat cancellation callbacks, non-cooperative processors
 *   ignoring Thread.interrupt(), assertLiveDatabaseOwnership(), and job-fenced outbox rejection.
 * - AUDIT-04: Unlink, delete, archive (includeRunning=true), and relink races after job claim plus
 *   live SERVICE-authenticated WorkerAuthorityVerifier precheck and 503 fail-closed behavior.
 */
@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT)
@ActiveProfiles("test")
@EmbeddedKafka(
        partitions = 1,
        topics = {
                "vorix.git.repository.events",
                "vorix.git.repository.events.dlq",
                "vorix.project.lifecycle",
                "vorix.project.lifecycle.dlq",
                "vorix.context.events"
        }
)
@TestPropertySource(properties = {
        "spring.kafka.bootstrap-servers=${spring.embedded.kafka.brokers}",
        "vorix.instance.id=audit-replica-1",
        "vorix.security.revocation.kafka-enabled=false",
        "vorix.security.revocation.require-bootstrap=false",
        "vorix.context.kafka.consumers-enabled=true",
        "vorix.context.kafka.consumer-group=context-service-audit0104",
        "vorix.context.kafka.concurrency=1",
        "vorix.context.jobs.lease-duration=2s",
        "vorix.context.jobs.heartbeat-interval=250ms",
        "vorix.context.jobs.retry-initial-delay=1s",
        "vorix.context.jobs.max-attempts=3",
        "vorix.context.jobs.require-live-authority-precheck=false",
        "vorix.context.workers.poll-enabled=false",
        "vorix.context.outbox.relay-enabled=false"
})
@DirtiesContext(classMode = DirtiesContext.ClassMode.AFTER_CLASS)
class C3Audit01To04ConcurrencyFencingAndLifecycleIntegrationTest extends PostgresTestSupport {

    private static final String REPO_TOPIC = "vorix.git.repository.events";
    private static final String REPO_DLQ_TOPIC = "vorix.git.repository.events.dlq";
    private static final String CONTEXT_EVENTS_TOPIC = "vorix.context.events";

    private static HttpServer authorityServer;
    private static volatile int projectHttpStatus = 200;
    private static volatile String projectRemoteStatus = "ACTIVE";
    private static volatile int gitHttpStatus = 200;
    private static volatile UUID gitActiveRepoId = null;
    private static volatile long gitActiveLinkVersion = 1L;

    @BeforeAll
    static void startAuthorityStubServer() throws IOException {
        authorityServer = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        authorityServer.createContext("/internal/v1/auth/service-token", exchange -> {
            byte[] body = """
                    {"accessToken":"eyJhbGciOiJSUzI1NiJ9.eyJzdWIiOiJjb250ZXh0LXNlcnZpY2UifQ.sig","expiresIn":300,"tokenType":"Bearer"}
                    """.getBytes(StandardCharsets.UTF_8);
            exchange.getResponseHeaders().add("Content-Type", "application/json");
            exchange.sendResponseHeaders(200, body.length);
            try (OutputStream os = exchange.getResponseBody()) {
                os.write(body);
            }
        });
        authorityServer.createContext("/internal/v1/projects/", exchange -> {
            String path = exchange.getRequestURI().getPath();
            String[] parts = path.split("/");
            long pid = Long.parseLong(parts[4]);
            if (path.endsWith("/lifecycle-state")) {
                if (projectHttpStatus != 200) {
                    exchange.sendResponseHeaders(projectHttpStatus, -1);
                    exchange.close();
                    return;
                }
                byte[] body = """
                        {"projectId":%d,"status":"%s","lifecycleVersion":1}
                        """.formatted(pid, projectRemoteStatus).getBytes(StandardCharsets.UTF_8);
                exchange.getResponseHeaders().add("Content-Type", "application/json");
                exchange.sendResponseHeaders(200, body.length);
                try (OutputStream os = exchange.getResponseBody()) {
                    os.write(body);
                }
                return;
            }
            if (path.endsWith("/repositories/active-versions")) {
                if (gitHttpStatus != 200) {
                    exchange.sendResponseHeaders(gitHttpStatus, -1);
                    exchange.close();
                    return;
                }
                String reposJson = gitActiveRepoId == null
                        ? "[]"
                        : "[{\"repositoryId\":\"%s\",\"linkVersion\":%d}]".formatted(gitActiveRepoId, gitActiveLinkVersion);
                byte[] body = """
                        {"projectId":%d,"repositories":%s}
                        """.formatted(pid, reposJson).getBytes(StandardCharsets.UTF_8);
                exchange.getResponseHeaders().add("Content-Type", "application/json");
                exchange.sendResponseHeaders(200, body.length);
                try (OutputStream os = exchange.getResponseBody()) {
                    os.write(body);
                }
                return;
            }
            exchange.sendResponseHeaders(404, -1);
            exchange.close();
        });
        authorityServer.start();
    }

    @AfterAll
    static void stopAuthorityStubServer() {
        if (authorityServer != null) {
            authorityServer.stop(0);
        }
    }

    @DynamicPropertySource
    static void registerAuthorityUrls(DynamicPropertyRegistry registry) {
        String baseUrl = "http://127.0.0.1:" + authorityServer.getAddress().getPort();
        registry.add("vorix.security.auth-client.base-url", () -> baseUrl);
        registry.add("vorix.security.authority.project-service-base-url", () -> baseUrl);
        registry.add("vorix.security.authority.git-service-base-url", () -> baseUrl);
    }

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
    private BusinessEventIngestionService ingestionService;

    @Autowired
    private IndexingJobExecutionEngine executionEngine;

    @Autowired
    private ContextOutboxService outboxService;

    @Autowired
    private ContextOutboxJdbcRepository outboxRepository;

    @Autowired
    private ContextProperties contextProperties;

    @Autowired
    private PlatformTransactionManager transactionManager;

    @BeforeEach
    void resetState() {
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
        contextProperties.getJobs().setRequireLiveAuthorityPrecheck(false);
        projectHttpStatus = 200;
        projectRemoteStatus = "ACTIVE";
        gitHttpStatus = 200;
        gitActiveRepoId = null;
        gitActiveLinkVersion = 1L;
    }

    // ==================== AUDIT-01 ====================

    @Test
    void audit01_liveDlqPublicationPreservesSourceMetadataAndStableIdentity() throws Exception {
        UUID poisonEventId = UUID.randomUUID();
        String corrId = "corr-dlq-" + poisonEventId;
        String poisonJson = """
                {
                  "eventId": "%s",
                  "eventType": "UNSUPPORTED_AUDIT_EVENT",
                  "eventVersion": "2.0",
                  "occurredAt": "2026-04-01T12:00:00Z",
                  "correlationId": "%s",
                  "causationId": null,
                  "idempotencyKey": "idem-poison",
                  "partitionKey": "repo-poison",
                  "aggregateId": "repo-poison",
                  "payload": {}
                }
                """.formatted(poisonEventId, corrId);

        kafkaTemplate.send(new ProducerRecord<>(REPO_TOPIC, "repo-poison", poisonJson)).get(5, TimeUnit.SECONDS);

        List<ConsumerRecord<String, String>> dlqRecords = pollRecords(
                REPO_DLQ_TOPIC, "audit01-dlq-check-" + UUID.randomUUID(), 1, 10_000);
        ConsumerRecord<String, String> found = dlqRecords.stream()
                .filter(r -> poisonEventId.toString().equals(header(r, BusinessDlqRecordRecoverer.HEADER_EVENT_ID)))
                .findFirst()
                .orElseThrow();

        assertThat(header(found, BusinessDlqRecordRecoverer.HEADER_ORIGINAL_TOPIC)).isEqualTo(REPO_TOPIC);
        assertThat(header(found, BusinessDlqRecordRecoverer.HEADER_ORIGINAL_PARTITION)).isEqualTo("0");
        assertThat(header(found, BusinessDlqRecordRecoverer.HEADER_ORIGINAL_OFFSET)).isNotBlank();
        assertThat(header(found, BusinessDlqRecordRecoverer.HEADER_DLQ_IDENTITY))
                .isEqualTo(REPO_TOPIC + ":0:" + header(found, BusinessDlqRecordRecoverer.HEADER_ORIGINAL_OFFSET));
        assertThat(header(found, CorrelationIdFilter.CORRELATION_HEADER)).isEqualTo(corrId);
        assertThat(header(found, BusinessDlqRecordRecoverer.HEADER_DLQ_REASON)).isEqualTo("InvalidBusinessEventException");
        assertThat(header(found, BusinessDlqRecordRecoverer.HEADER_DLQ_ERROR_CODE)).isEqualTo("UNSUPPORTED_EVENT_TYPE");
        assertThat(header(found, BusinessDlqRecordRecoverer.HEADER_DLQ_DIAGNOSTIC)).isNotBlank();
    }

    // ==================== AUDIT-02 ====================

    @Test
    void audit02_concurrentCrossReplicaRacesMaintainMonotonicStateAndJobEligibility() throws Exception {
        ExecutorService pool = Executors.newFixedThreadPool(8);
        try {
            // 1. First-seen repository race: REPOSITORY_LINKED(v1) racing with PUSH_ANALYSIS_REQUESTED(v1)
            for (int iter = 0; iter < 5; iter++) {
                long projectId = 1100L + iter;
                UUID repoId = UUID.randomUUID();
                String linkEvent = repoLinkedJson(UUID.randomUUID(), projectId, repoId, 1L, "main");
                String pushEvent = pushJson(UUID.randomUUID(), projectId, repoId, 1L, "main", "refs/heads/main", "a".repeat(40));

                runConcurrently(pool,
                        () -> ingestionService.ingestRepositoryEvent(linkEvent),
                        () -> ingestionService.ingestRepositoryEvent(pushEvent));

                LockedRepositoryState state = foundationRepository.findRepositoryState(repoId).orElseThrow();
                assertThat(state.status()).isEqualTo(RepositoryLinkStatus.LINKED);
                assertThat(state.highestSeenLinkVersion()).isEqualTo(1L);
                List<IndexingJobRecord> jobs = jobRepository.findByRepositoryId(repoId);
                assertThat(jobs).hasSize(2);
                assertThat(jobs).allSatisfy(j -> assertThat(j.status()).isEqualTo(IndexingJobStatus.QUEUED));
            }

            // 2. REPOSITORY_UNLINKED(v2) racing with PUSH(v1) on first-seen repo -> final state UNLINKED v2, zero active jobs
            for (int iter = 0; iter < 5; iter++) {
                long projectId = 1200L + iter;
                UUID repoId = UUID.randomUUID();
                String unlinkV2 = repoUnlinkedJson(UUID.randomUUID(), projectId, repoId, 2L, "USER_UNLINKED");
                String pushV1 = pushJson(UUID.randomUUID(), projectId, repoId, 1L, "main", "refs/heads/main", "b".repeat(40));

                runConcurrently(pool,
                        () -> ingestionService.ingestRepositoryEvent(unlinkV2),
                        () -> ingestionService.ingestRepositoryEvent(pushV1));

                LockedRepositoryState state = foundationRepository.findRepositoryState(repoId).orElseThrow();
                assertThat(state.status()).isEqualTo(RepositoryLinkStatus.UNLINKED);
                assertThat(state.highestSeenLinkVersion()).isEqualTo(2L);
                assertThat(jobRepository.findByRepositoryId(repoId))
                        .noneMatch(j -> j.status() == IndexingJobStatus.QUEUED || j.status() == IndexingJobStatus.DEFERRED_AWAITING_LINK);
            }

            // 3. Old linkVersion=1 racing with new linkVersion=2 -> final state LINKED v2, zero v1 active jobs
            for (int iter = 0; iter < 5; iter++) {
                long projectId = 1300L + iter;
                UUID repoId = UUID.randomUUID();
                String linkV1 = repoLinkedJson(UUID.randomUUID(), projectId, repoId, 1L, "main");
                String linkV2 = repoLinkedJson(UUID.randomUUID(), projectId, repoId, 2L, "main");

                runConcurrently(pool,
                        () -> ingestionService.ingestRepositoryEvent(linkV1),
                        () -> ingestionService.ingestRepositoryEvent(linkV2));

                LockedRepositoryState state = foundationRepository.findRepositoryState(repoId).orElseThrow();
                assertThat(state.status()).isEqualTo(RepositoryLinkStatus.LINKED);
                assertThat(state.highestSeenLinkVersion()).isEqualTo(2L);
                assertThat(jobRepository.findByRepositoryId(repoId))
                        .filteredOn(j -> j.linkVersion() == 1L)
                        .noneMatch(j -> j.status() == IndexingJobStatus.QUEUED || j.status() == IndexingJobStatus.RUNNING);
                assertThat(jobRepository.findByRepositoryId(repoId))
                        .filteredOn(j -> j.linkVersion() == 2L && j.status() == IndexingJobStatus.QUEUED)
                        .hasSize(1);
            }

            // 4. Cross-topic race: PROJECT_DELETED racing with PUSH_ANALYSIS_REQUESTED -> zero executable jobs
            for (int iter = 0; iter < 5; iter++) {
                long projectId = 1400L + iter;
                UUID repoId = UUID.randomUUID();
                ingestionService.ingestRepositoryEvent(repoLinkedJson(UUID.randomUUID(), projectId, repoId, 1L, "main"));

                String projectDeleted = projectDeletedJson(UUID.randomUUID(), projectId, 1L, "SOFT");
                String push = pushJson(UUID.randomUUID(), projectId, repoId, 1L, "main", "refs/heads/main", "c".repeat(40));

                runConcurrently(pool,
                        () -> ingestionService.ingestProjectLifecycleEvent(projectDeleted),
                        () -> ingestionService.ingestRepositoryEvent(push));

                assertThat(foundationRepository.findProjectLifecycleStatus(projectId))
                        .contains(ProjectLifecycleStatus.SOFT_DELETED);
                assertThat(jobRepository.findByRepositoryId(repoId))
                        .noneMatch(j -> j.status() == IndexingJobStatus.QUEUED || j.status() == IndexingJobStatus.DEFERRED_AWAITING_LINK);
            }

            // 5. Concurrent duplicate logical operations (different eventId, identical idempotencyKey)
            long dupProjectId = 1500L;
            UUID dupRepoId = UUID.randomUUID();
            ingestionService.ingestRepositoryEvent(repoLinkedJson(UUID.randomUUID(), dupProjectId, dupRepoId, 1L, "main"));
            String sharedIdem = "shared-logical-op-" + UUID.randomUUID();
            String dup1 = pushJsonWithIdem(UUID.randomUUID(), sharedIdem, dupProjectId, dupRepoId, 1L, "d".repeat(40));
            String dup2 = pushJsonWithIdem(UUID.randomUUID(), sharedIdem, dupProjectId, dupRepoId, 1L, "d".repeat(40));

            List<IdempotencyOutcome> dupOutcomes = runConcurrently(pool,
                    () -> ingestionService.ingestRepositoryEvent(dup1),
                    () -> ingestionService.ingestRepositoryEvent(dup2));
            assertThat(dupOutcomes).containsExactlyInAnyOrder(
                    IdempotencyOutcome.CASE_C_PROCESSED, IdempotencyOutcome.CASE_B_DUPLICATE_LOGICAL_OP);
            assertThat(jobRepository.findByRepositoryId(dupRepoId).stream().filter(j -> "PUSH".equals(j.triggerType())).count())
                    .isEqualTo(1L);

            // 6. Concurrent ingestion across 8 independent repositories runs cleanly without global serialization
            List<Callable<IdempotencyOutcome>> independentTasks = new ArrayList<>();
            List<UUID> independentRepos = new ArrayList<>();
            for (int i = 0; i < 8; i++) {
                long pid = 1600L + i;
                UUID rid = UUID.randomUUID();
                independentRepos.add(rid);
                String ev = repoLinkedJson(UUID.randomUUID(), pid, rid, 1L, "main");
                independentTasks.add(() -> ingestionService.ingestRepositoryEvent(ev));
            }
            List<Future<IdempotencyOutcome>> indFutures = pool.invokeAll(independentTasks);
            for (Future<IdempotencyOutcome> f : indFutures) {
                assertThat(f.get(10, TimeUnit.SECONDS)).isEqualTo(IdempotencyOutcome.CASE_C_PROCESSED);
            }
            for (UUID rid : independentRepos) {
                assertThat(foundationRepository.findRepositoryState(rid)).isPresent();
            }
        } finally {
            pool.shutdownNow();
        }
    }

    // ==================== AUDIT-03 ====================

    @Test
    void audit03_staleWorkerFencingCancellationCallbacksAndNonCooperativeProcessorSafety() throws Exception {
        long projectId = 2100L;
        UUID repoId = UUID.randomUUID();
        ingestionService.ingestRepositoryEvent(repoLinkedJson(UUID.randomUUID(), projectId, repoId, 1L, "main"));
        IndexingJobRecord jobA = jobRepository.claimNextDueJobs("replica-a", 2, 1).getFirst();

        // 1. Heartbeat detects lost lease -> fires onCancellation callback with LEASE_RENEWAL_REJECTED & interrupts
        CountDownLatch processorEntered = new CountDownLatch(1);
        CountDownLatch callbackFired = new CountDownLatch(1);
        AtomicReference<CancellationReason> observedReason = new AtomicReference<>();
        AtomicBoolean dbOwnershipCheckThrew = new AtomicBoolean(false);

        ExecutorService workerExec = Executors.newSingleThreadExecutor();
        Future<JobExecutionReport> staleWorkerFuture = workerExec.submit(() ->
                executionEngine.executeClaimedJob(jobA, "replica-a", (job, lease) -> {
                    lease.onCancellation(() -> {
                        observedReason.set(lease.getCancellationReason());
                        callbackFired.countDown();
                    });
                    processorEntered.countDown();
                    // Non-cooperative processor: intentionally catches & clears Thread.interrupt()!
                    try {
                        Thread.sleep(1500);
                    } catch (InterruptedException ignored) {
                        Thread.interrupted(); // deliberately swallow interrupt
                    }
                    // Even after swallowing interrupt, assertLiveDatabaseOwnership MUST reject stale worker
                    try {
                        lease.assertLiveDatabaseOwnership();
                    } catch (JobLeaseLostException expected) {
                        dbOwnershipCheckThrew.set(true);
                    }
                    // Processor still tries to return succeededWithOutbox -> engine & DB must fence it off!
                    return JobExecutionOutcome.succeededWithOutbox(sampleOutboxDraft(job, "stale-worker-a"));
                })
        );

        assertThat(processorEntered.await(5, TimeUnit.SECONDS)).isTrue();
        // Force lease expiry and recovery by replica-b while replica-a is still executing
        jdbcClient.sql("""
                UPDATE context_indexing_jobs
                SET fencing_token = fencing_token + 1,
                    locked_by = 'replica-b',
                    lease_expires_at = clock_timestamp() + interval '30 seconds'
                WHERE job_id = :id
                """)
                .param("id", jobA.jobId())
                .update();

        assertThat(callbackFired.await(5, TimeUnit.SECONDS)).isTrue();
        assertThat(observedReason.get()).isEqualTo(CancellationReason.LEASE_RENEWAL_REJECTED);

        JobExecutionReport staleReport = staleWorkerFuture.get(10, TimeUnit.SECONDS);
        workerExec.shutdownNow();

        assertThat(dbOwnershipCheckThrew.get()).isTrue();
        assertThat(staleReport.outcomeType()).isEqualTo(ExecutionOutcomeType.LEASE_LOST);
        assertThat(outboxRepository.countByStatus(OutboxEventStatus.PENDING)).isZero();

        // 2. Stale fencing token attempts direct DB mutations (complete, retry, fail, fenced outbox) -> ALL rejected
        assertThat(jobRepository.markCompletedFenced(jobA.jobId(), jobA.fencingToken(), "replica-a"))
                .isEqualTo(JobFenceResult.STALE_FENCING_TOKEN_OR_LEASE_LOST);
        assertThat(jobRepository.scheduleRetryFenced(
                jobA.jobId(), jobA.fencingToken(), "replica-a", 5.0,
                JobExecutionStage.PERSIST, 1, "ERR", null, "stale retry"))
                .isEqualTo(JobFenceResult.STALE_FENCING_TOKEN_OR_LEASE_LOST);
        assertThat(jobRepository.markFailedFenced(
                jobA.jobId(), jobA.fencingToken(), "replica-a",
                JobExecutionStage.PERSIST, 1, "ERR", false, "stale fail"))
                .isEqualTo(JobFenceResult.STALE_FENCING_TOKEN_OR_LEASE_LOST);

        TransactionTemplate tx = new TransactionTemplate(transactionManager);
        assertThatThrownBy(() -> tx.executeWithoutResult(s ->
                outboxService.enqueueForOwnedJobInCurrentTransaction(
                        jobA.jobId(), jobA.fencingToken(), "replica-a", sampleOutboxDraft(jobA, "direct-stale"))))
                .isInstanceOf(JobLeaseLostException.class);
        assertThat(outboxRepository.countByStatus(OutboxEventStatus.PENDING)).isZero();

        // 3. New owner replica-b completes cleanly with its own fenced outbox row
        IndexingJobRecord jobB = jobRepository.findById(jobA.jobId()).orElseThrow();
        JobExecutionReport reportB = executionEngine.executeClaimedJob(jobB, "replica-b",
                (job, lease) -> {
                    lease.assertLiveDatabaseOwnership();
                    return JobExecutionOutcome.succeededWithOutbox(sampleOutboxDraft(job, "legit-worker-b"));
                });
        assertThat(reportB.outcomeType()).isEqualTo(ExecutionOutcomeType.COMPLETED);
        assertThat(jobRepository.findById(jobA.jobId()).orElseThrow().status()).isEqualTo(IndexingJobStatus.COMPLETED);
        assertThat(outboxRepository.countByStatus(OutboxEventStatus.PENDING)).isEqualTo(1L);
    }

    // ==================== AUDIT-04 ====================

    @Test
    void audit04_lifecycleRevocationsAfterJobClaimBlockRenewalCompletionAndOutbox() {
        // 1. Repository UNLINKED after job claim
        long p1 = 3101L;
        UUID r1 = UUID.randomUUID();
        ingestionService.ingestRepositoryEvent(repoLinkedJson(UUID.randomUUID(), p1, r1, 1L, "main"));
        IndexingJobRecord claimed1 = jobRepository.claimNextDueJobs("replica-a", 30, 1).getFirst();

        ingestionService.ingestRepositoryEvent(repoUnlinkedJson(UUID.randomUUID(), p1, r1, 2L, "USER_UNLINKED"));
        assertLifecycleBlocksWorker(claimed1, "replica-a");

        // 2. Project DELETED after job claim
        long p2 = 3102L;
        UUID r2 = UUID.randomUUID();
        ingestionService.ingestRepositoryEvent(repoLinkedJson(UUID.randomUUID(), p2, r2, 1L, "main"));
        IndexingJobRecord claimed2 = jobRepository.claimNextDueJobs("replica-a", 30, 1).getFirst();

        ingestionService.ingestProjectLifecycleEvent(projectDeletedJson(UUID.randomUUID(), p2, 1L, "SOFT"));
        assertLifecycleBlocksWorker(claimed2, "replica-a");

        // 3. Project ARCHIVED after job claim (verifies AUDIT-04 includeRunning=true fix!)
        long p3 = 3103L;
        UUID r3 = UUID.randomUUID();
        ingestionService.ingestRepositoryEvent(repoLinkedJson(UUID.randomUUID(), p3, r3, 1L, "main"));
        IndexingJobRecord claimed3 = jobRepository.claimNextDueJobs("replica-a", 30, 1).getFirst();

        ingestionService.ingestProjectLifecycleEvent(projectArchivedJson(UUID.randomUUID(), p3, 1L));
        assertLifecycleBlocksWorker(claimed3, "replica-a");

        // 4. Repository RELINKED (linkVersion=2) while old linkVersion=1 job is RUNNING
        long p4 = 3104L;
        UUID r4 = UUID.randomUUID();
        ingestionService.ingestRepositoryEvent(repoLinkedJson(UUID.randomUUID(), p4, r4, 1L, "main"));
        IndexingJobRecord claimedV1 = jobRepository.claimNextDueJobs("replica-a", 30, 1).getFirst();

        ingestionService.ingestRepositoryEvent(repoLinkedJson(UUID.randomUUID(), p4, r4, 2L, "main"));
        assertLifecycleBlocksWorker(claimedV1, "replica-a");
        // Verify v2 job is queued and claimable
        List<IndexingJobRecord> v2Claimed = jobRepository.claimNextDueJobs("replica-b", 30, 5);
        assertThat(v2Claimed).hasSize(1);
        assertThat(v2Claimed.getFirst().linkVersion()).isEqualTo(2L);
    }

    @Test
    void audit04_liveAuthorityPrecheckFailsClosedOn503AndCancelsOnUpstreamRevocation() {
        contextProperties.getJobs().setRequireLiveAuthorityPrecheck(true);

        long projectId = 3201L;
        UUID repoId = UUID.randomUUID();
        ingestionService.ingestRepositoryEvent(repoLinkedJson(UUID.randomUUID(), projectId, repoId, 1L, "main"));
        IndexingJobRecord job1 = jobRepository.claimNextDueJobs("replica-a", 30, 1).getFirst();

        // Case A: Project Service returns 503 -> fail closed into RETRY_WAIT without invoking processor
        projectHttpStatus = 503;
        AtomicInteger processorCalls = new AtomicInteger(0);
        JobExecutionReport unavailableReport = executionEngine.executeClaimedJob(job1, "replica-a",
                (job, lease) -> {
                    processorCalls.incrementAndGet();
                    return JobExecutionOutcome.succeeded();
                });
        assertThat(processorCalls.get()).isZero();
        assertThat(unavailableReport.outcomeType()).isEqualTo(ExecutionOutcomeType.RETRY_SCHEDULED);
        assertThat(jobRepository.findById(job1.jobId()).orElseThrow().status()).isEqualTo(IndexingJobStatus.RETRY_WAIT);

        // Make immediately due and claim again
        jdbcClient.sql("UPDATE context_indexing_jobs SET next_run_at = clock_timestamp() - interval '1 second' WHERE job_id = :id")
                .param("id", job1.jobId()).update();
        IndexingJobRecord job2 = jobRepository.claimNextDueJobs("replica-a", 30, 1).getFirst();

        // Case B: Upstream reports repository unlinked (empty active-versions) before local Kafka event arrives -> CANCELLED
        projectHttpStatus = 200;
        projectRemoteStatus = "ACTIVE";
        gitHttpStatus = 200;
        gitActiveRepoId = null; // repo unlinked remotely
        JobExecutionReport revokedReport = executionEngine.executeClaimedJob(job2, "replica-a",
                (job, lease) -> {
                    processorCalls.incrementAndGet();
                    return JobExecutionOutcome.succeeded();
                });
        assertThat(processorCalls.get()).isZero();
        assertThat(revokedReport.outcomeType()).isEqualTo(ExecutionOutcomeType.CANCELLED);
        assertThat(jobRepository.findById(job1.jobId()).orElseThrow().status()).isEqualTo(IndexingJobStatus.CANCELLED);
    }

    // --- Helpers ---

    private void assertLifecycleBlocksWorker(IndexingJobRecord claimed, String workerId) {
        assertThat(jobRepository.findById(claimed.jobId()).orElseThrow().status())
                .isEqualTo(IndexingJobStatus.CANCELLED);
        assertThat(jobRepository.hasActiveLease(claimed.jobId(), claimed.fencingToken(), workerId)).isFalse();
        assertThat(jobRepository.renewLeaseFenced(claimed.jobId(), claimed.fencingToken(), workerId, 30))
                .isEqualTo(JobFenceResult.STALE_FENCING_TOKEN_OR_LEASE_LOST);
        assertThat(jobRepository.markCompletedFenced(claimed.jobId(), claimed.fencingToken(), workerId))
                .isEqualTo(JobFenceResult.STALE_FENCING_TOKEN_OR_LEASE_LOST);
        TransactionTemplate tx = new TransactionTemplate(transactionManager);
        assertThatThrownBy(() -> tx.executeWithoutResult(s ->
                outboxService.enqueueForOwnedJobInCurrentTransaction(
                        claimed.jobId(), claimed.fencingToken(), workerId, sampleOutboxDraft(claimed, "revoked"))))
                .isInstanceOf(JobLeaseLostException.class);
        assertThat(outboxRepository.countByStatus(OutboxEventStatus.PENDING)).isZero();
    }

    private static OutboxEventDraft sampleOutboxDraft(IndexingJobRecord job, String suffix) {
        return new OutboxEventDraft(
                CONTEXT_EVENTS_TOPIC,
                String.valueOf(job.projectId()),
                "INDEXING_JOB",
                job.jobId().toString(),
                "CONTEXT_INDEXING_COMPLETED",
                "idem-" + job.jobId() + "-" + suffix,
                UUID.randomUUID(),
                job.correlationId(),
                null,
                Map.of("jobId", job.jobId().toString(), "tag", suffix)
        );
    }

    @SafeVarargs
    private static <T> List<T> runConcurrently(ExecutorService pool, Callable<T>... tasks) throws Exception {
        CountDownLatch ready = new CountDownLatch(tasks.length);
        CountDownLatch go = new CountDownLatch(1);
        List<Future<T>> futures = new ArrayList<>();
        for (Callable<T> task : tasks) {
            futures.add(pool.submit(() -> {
                ready.countDown();
                go.await(5, TimeUnit.SECONDS);
                return task.call();
            }));
        }
        assertThat(ready.await(5, TimeUnit.SECONDS)).isTrue();
        go.countDown();
        List<T> results = new ArrayList<>(tasks.length);
        for (Future<T> f : futures) {
            results.add(f.get(10, TimeUnit.SECONDS));
        }
        return results;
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

    private static String header(ConsumerRecord<String, String> record, String name) {
        Header h = record.headers().lastHeader(name);
        return h != null && h.value() != null ? new String(h.value(), StandardCharsets.UTF_8) : null;
    }

    private static String repoLinkedJson(UUID eventId, long projectId, UUID repoId, long linkVersion, String defaultBranch) {
        return """
                {
                  "eventId": "%s", "eventType": "REPOSITORY_LINKED", "eventVersion": "2.0",
                  "occurredAt": "2026-04-01T12:00:00Z", "correlationId": "corr-%s", "causationId": null,
                  "idempotencyKey": "idem-%s", "partitionKey": "%s", "aggregateId": "%s",
                  "payload": {
                    "projectId": %d, "repositoryId": "%s", "linkVersion": %d,
                    "installationId": 100, "githubRepositoryId": 200, "fullName": "vorix/audit",
                    "defaultBranch": "%s", "linkedByUserId": null
                  }
                }
                """.formatted(eventId, eventId, eventId, repoId, repoId, projectId, repoId, linkVersion, defaultBranch);
    }

    private static String repoUnlinkedJson(UUID eventId, long previousProjectId, UUID repoId, long linkVersion, String reason) {
        return """
                {
                  "eventId": "%s", "eventType": "REPOSITORY_UNLINKED", "eventVersion": "2.0",
                  "occurredAt": "2026-04-01T12:00:00Z", "correlationId": "corr-%s", "causationId": null,
                  "idempotencyKey": "idem-%s", "partitionKey": "%s", "aggregateId": "%s",
                  "payload": {
                    "previousProjectId": %d, "repositoryId": "%s", "linkVersion": %d,
                    "installationId": 100, "githubRepositoryId": 200, "fullName": "vorix/audit", "reason": "%s"
                  }
                }
                """.formatted(eventId, eventId, eventId, repoId, repoId, previousProjectId, repoId, linkVersion, reason);
    }

    private static String pushJson(UUID eventId, long projectId, UUID repoId, long linkVersion,
                                   String defaultBranch, String ref, String headSha) {
        return pushJsonWithIdem(eventId, "idem-" + eventId, projectId, repoId, linkVersion, headSha);
    }

    private static String pushJsonWithIdem(UUID eventId, String idemKey, long projectId, UUID repoId,
                                           long linkVersion, String headSha) {
        return """
                {
                  "eventId": "%s", "eventType": "PUSH_ANALYSIS_REQUESTED", "eventVersion": "2.0",
                  "occurredAt": "2026-04-01T12:00:01Z", "correlationId": "corr-%s", "causationId": null,
                  "idempotencyKey": "%s", "partitionKey": "%s", "aggregateId": "%s",
                  "payload": {
                    "projectId": %d, "repositoryId": "%s", "linkVersion": %d,
                    "installationId": 100, "githubRepositoryId": 200, "fullName": "vorix/audit",
                    "defaultBranch": "main", "ref": "refs/heads/main", "baseSha": null,
                    "headSha": "%s", "compareTruncated": false, "changedFiles": []
                  }
                }
                """.formatted(eventId, eventId, idemKey, repoId, repoId, projectId, repoId, linkVersion, headSha);
    }

    private static String projectDeletedJson(UUID eventId, long projectId, long version, String deletionType) {
        return """
                {
                  "eventId": "%s", "eventType": "PROJECT_DELETED", "eventVersion": "2.0",
                  "occurredAt": "2026-04-01T12:00:02Z", "correlationId": "corr-%s", "causationId": null,
                  "idempotencyKey": "idem-%s", "partitionKey": "%d", "aggregateId": "%d",
                  "payload": {"projectId": %d, "projectLifecycleVersion": %d, "deletionType": "%s"}
                }
                """.formatted(eventId, eventId, eventId, projectId, projectId, projectId, version, deletionType);
    }

    private static String projectArchivedJson(UUID eventId, long projectId, long version) {
        return """
                {
                  "eventId": "%s", "eventType": "PROJECT_ARCHIVED", "eventVersion": "2.0",
                  "occurredAt": "2026-04-01T12:00:02Z", "correlationId": "corr-%s", "causationId": null,
                  "idempotencyKey": "idem-%s", "partitionKey": "%d", "aggregateId": "%d",
                  "payload": {"projectId": %d, "projectLifecycleVersion": %d}
                }
                """.formatted(eventId, eventId, eventId, projectId, projectId, projectId, version);
    }
}
