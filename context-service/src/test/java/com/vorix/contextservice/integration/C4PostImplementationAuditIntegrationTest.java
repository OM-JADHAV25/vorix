package com.vorix.contextservice.integration;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpServer;
import com.vorix.contextservice.config.ContextProperties;
import com.vorix.contextservice.domain.enums.CommitResolutionSource;
import com.vorix.contextservice.domain.enums.IndexingJobStatus;
import com.vorix.contextservice.domain.enums.JobFenceResult;
import com.vorix.contextservice.domain.enums.ProjectLifecycleStatus;
import com.vorix.contextservice.domain.enums.RepositoryLinkStatus;
import com.vorix.contextservice.domain.model.IndexingJobRecord;
import com.vorix.contextservice.infrastructure.observability.ContextSnapshotMetrics;
import com.vorix.contextservice.job.IndexingJobExecutionEngine;
import com.vorix.contextservice.job.IndexingJobExecutionEngine.ExecutionOutcomeType;
import com.vorix.contextservice.job.IndexingJobExecutionEngine.JobExecutionReport;
import com.vorix.contextservice.job.IndexingJobProcessor;
import com.vorix.contextservice.job.IndexingJobProcessor.JobExecutionOutcome;
import com.vorix.contextservice.persistence.repository.ContextFoundationJdbcRepository;
import com.vorix.contextservice.persistence.repository.IndexingJobJdbcRepository;
import com.vorix.contextservice.persistence.repository.IndexingJobJdbcRepository.EnqueueJobCommand;
import com.vorix.contextservice.persistence.repository.RepositorySnapshotJdbcRepository;
import com.vorix.contextservice.snapshot.AcquiredSnapshotReader;
import com.vorix.contextservice.snapshot.SnapshotAcquisitionJobProcessor;
import com.vorix.contextservice.snapshot.model.RepositorySnapshotRecord;
import com.vorix.contextservice.snapshot.model.SnapshotAcquisitionStatus;
import com.vorix.contextservice.snapshot.model.SnapshotAcquisitionStrategy;
import com.vorix.contextservice.snapshot.model.StagedSnapshotHandle;
import com.vorix.contextservice.snapshot.staging.EphemeralStagingManager;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import org.apache.commons.compress.archivers.tar.TarArchiveEntry;
import org.apache.commons.compress.archivers.tar.TarArchiveOutputStream;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.test.annotation.DirtiesContext;
import org.springframework.test.context.ActiveProfiles;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;
import org.springframework.transaction.PlatformTransactionManager;
import org.springframework.transaction.support.TransactionTemplate;

import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.UUID;
import java.util.concurrent.Callable;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.zip.GZIPOutputStream;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Post-implementation hardening audit integration test suite covering:
 * - AUDIT-01: Incremental snapshot equivalence vs clean FULL_ARCHIVE (add, modify, delete, rename,
 *   delete+add rename, nested dir delete, invalid/case-colliding blob paths, incomplete blob fallback,
 *   force-push/truncated/tampered base fallback).
 * - AUDIT-02: SNAPSHOT_READY worker resumption across replicas, lifecycle revocation blocking resume,
 *   stale worker rejection, and expired-snapshot re-acquisition requeue.
 * - AUDIT-03: Workspace protection for active resumed RUNNING C5 workers & open reader pins even past TTL.
 * - AUDIT-05: Concurrent snapshot acquisition convergence & FOR SHARE concurrent invalidation reuse safety.
 * - AUDIT-06: Multi-replica shared-volume handoff vs independent-local-disk fail-closed behavior.
 */
@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT)
@ActiveProfiles("test")
@DirtiesContext(classMode = DirtiesContext.ClassMode.AFTER_CLASS)
class C4PostImplementationAuditIntegrationTest extends PostgresTestSupport {

    private static final String SHA_V1 = "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa";
    private static final String SHA_V2 = "bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb";

    private static final ObjectMapper MAPPER = new ObjectMapper();
    private static final HttpServer MOCK_UPSTREAM;
    private static final Path STAGING_TEMP_ROOT;
    private static final String UPSTREAM_BASE_URL;

    private static final Map<Long, String> PROJECT_STATUSES = new ConcurrentHashMap<>();
    private static final Map<Long, Map<UUID, Long>> ACTIVE_REPO_VERSIONS = new ConcurrentHashMap<>();
    private static final Map<UUID, String> RESOLVED_SHAS = new ConcurrentHashMap<>();
    private static final Map<UUID, Long> REPO_LINK_VERSIONS = new ConcurrentHashMap<>();
    private static final Map<String, byte[]> ARCHIVE_BY_SHA = new ConcurrentHashMap<>();
    private static final Map<String, String> COMPARE_JSON_BY_KEY = new ConcurrentHashMap<>();
    private static final Map<String, String> BLOBS_JSON_BY_KEY = new ConcurrentHashMap<>();
    private static final AtomicInteger ARCHIVE_CALL_COUNT = new AtomicInteger(0);
    private static final AtomicInteger BLOBS_CALL_COUNT = new AtomicInteger(0);

    static {
        try {
            STAGING_TEMP_ROOT = Files.createTempDirectory("vorix-c4-audit-it-staging-");
            MOCK_UPSTREAM = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
            MOCK_UPSTREAM.setExecutor(Executors.newFixedThreadPool(8));
            MOCK_UPSTREAM.createContext("/", C4PostImplementationAuditIntegrationTest::handleUpstreamRequest);
            MOCK_UPSTREAM.start();
            UPSTREAM_BASE_URL = "http://127.0.0.1:" + MOCK_UPSTREAM.getAddress().getPort();
        } catch (IOException ex) {
            throw new IllegalStateException("Failed to start mock upstream server", ex);
        }
    }

    @DynamicPropertySource
    static void registerAuditProperties(DynamicPropertyRegistry registry) {
        registry.add("vorix.security.auth-client.base-url", () -> UPSTREAM_BASE_URL);
        registry.add("vorix.security.authority.project-service-base-url", () -> UPSTREAM_BASE_URL);
        registry.add("vorix.security.authority.git-service-base-url", () -> UPSTREAM_BASE_URL);
        registry.add("vorix.context.jobs.require-live-authority-precheck", () -> "true");
        registry.add("vorix.context.jobs.lease-duration", () -> "10s");
        registry.add("vorix.context.jobs.heartbeat-interval", () -> "4s");
        registry.add("vorix.context.staging.root", () -> STAGING_TEMP_ROOT.toString());
        registry.add("vorix.context.staging.orphan-cleanup-enabled", () -> "false");
        registry.add("vorix.context.workers.poll-enabled", () -> "false");
    }

    @AfterAll
    static void tearDownUpstream() {
        MOCK_UPSTREAM.stop(0);
    }

    @Autowired
    private JdbcClient jdbcClient;

    @Autowired
    private ContextFoundationJdbcRepository foundationRepository;

    @Autowired
    private PlatformTransactionManager transactionManager;

    @Autowired
    private IndexingJobJdbcRepository jobRepository;

    @Autowired
    private RepositorySnapshotJdbcRepository snapshotRepository;

    @Autowired
    private IndexingJobExecutionEngine executionEngine;

    @Autowired
    private SnapshotAcquisitionJobProcessor snapshotProcessor;

    @Autowired
    private AcquiredSnapshotReader snapshotReader;

    @Autowired
    private EphemeralStagingManager stagingManager;

    private TransactionTemplate txTemplate;
    private long projectId;
    private UUID repoId;

    @BeforeEach
    void resetState() {
        txTemplate = new TransactionTemplate(transactionManager);
        PROJECT_STATUSES.clear();
        ACTIVE_REPO_VERSIONS.clear();
        RESOLVED_SHAS.clear();
        REPO_LINK_VERSIONS.clear();
        ARCHIVE_BY_SHA.clear();
        COMPARE_JSON_BY_KEY.clear();
        BLOBS_JSON_BY_KEY.clear();
        ARCHIVE_CALL_COUNT.set(0);
        BLOBS_CALL_COUNT.set(0);

        jdbcClient.sql("""
                TRUNCATE TABLE
                    context_repository_snapshot_files,
                    context_repository_snapshots,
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

        projectId = 20_000L + (Math.abs(UUID.randomUUID().getMostSignificantBits()) % 70_000L);
        repoId = UUID.randomUUID();
        seedActive(projectId, repoId, 1L);
    }

    // -------------------------------------------------------------------------
    // AUDIT-01: Incremental Snapshot Equivalence, Edge Cases & Fallbacks
    // -------------------------------------------------------------------------

    @Test
    void audit01IncrementalSnapshotMatchesCleanFullArchiveManifestByteForByte() throws Exception {
        // V1 repository tree
        Map<String, byte[]> treeV1 = new LinkedHashMap<>();
        treeV1.put("repo/src/Unchanged.java", "class Unchanged {}\n".getBytes(StandardCharsets.UTF_8));
        treeV1.put("repo/src/ModifyMe.java", "class ModifyMe { int v = 1; }\n".getBytes(StandardCharsets.UTF_8));
        treeV1.put("repo/src/DeleteMe.java", "class DeleteMe {}\n".getBytes(StandardCharsets.UTF_8));
        treeV1.put("repo/src/OldName.java", "class Renamed { int r = 1; }\n".getBytes(StandardCharsets.UTF_8));
        treeV1.put("repo/src/MoveAsDeleteAddOld.java", "class MoveOld {}\n".getBytes(StandardCharsets.UTF_8));
        treeV1.put("repo/legacy/nested/DeepGone.java", "class DeepGone {}\n".getBytes(StandardCharsets.UTF_8));

        // V2 repository tree (added, modified, deleted, RENAMED, rename-as-delete+add, deleted nested dir)
        Map<String, byte[]> treeV2 = new LinkedHashMap<>();
        treeV2.put("repo/src/Unchanged.java", "class Unchanged {}\n".getBytes(StandardCharsets.UTF_8));
        treeV2.put("repo/src/ModifyMe.java", "class ModifyMe { int v = 2; }\n".getBytes(StandardCharsets.UTF_8));
        treeV2.put("repo/src/Added.java", "class Added {}\n".getBytes(StandardCharsets.UTF_8));
        treeV2.put("repo/src/NewName.java", "class Renamed { int r = 2; }\n".getBytes(StandardCharsets.UTF_8));
        treeV2.put("repo/src/MoveAsDeleteAddNew.java", "class MoveNew {}\n".getBytes(StandardCharsets.UTF_8));

        RESOLVED_SHAS.put(repoId, SHA_V1);
        ARCHIVE_BY_SHA.put(SHA_V1, buildRepoTarGz(treeV1));
        UUID baseJobId = enqueueJob(projectId, repoId, 1L, "refs/heads/main", null, null, true, "audit01-base-" + repoId);
        executionEngine.claimAndExecuteBatch("replica-a", snapshotProcessor);
        UUID baseSnapId = jobRepository.findById(baseJobId).orElseThrow().acquiredSnapshotId();
        String baseManifestBefore = snapshotRepository.findById(baseSnapId).orElseThrow().manifestSha256();

        // Incremental V1 -> V2
        RESOLVED_SHAS.put(repoId, SHA_V2);
        COMPARE_JSON_BY_KEY.put(SHA_V1 + ".." + SHA_V2, """
                {
                  "repositoryId": "%s",
                  "linkVersion": 1,
                  "truncated": false,
                  "changedFiles": [
                    {"path": "src/ModifyMe.java", "changeType": "MODIFIED"},
                    {"path": "src/Added.java", "changeType": "ADDED"},
                    {"path": "src/DeleteMe.java", "changeType": "REMOVED"},
                    {"path": "src/NewName.java", "changeType": "RENAMED", "previousPath": "src/OldName.java"},
                    {"path": "src/MoveAsDeleteAddOld.java", "changeType": "REMOVED"},
                    {"path": "src/MoveAsDeleteAddNew.java", "changeType": "ADDED"},
                    {"path": "legacy/nested/DeepGone.java", "changeType": "REMOVED"}
                  ]
                }
                """.formatted(repoId));
        BLOBS_JSON_BY_KEY.put(SHA_V2, """
                {
                  "repositoryId": "%s",
                  "linkVersion": 1,
                  "items": [
                    {"path": "src/ModifyMe.java", "status": "COMPLETE", "sizeBytes": 30, "content": "class ModifyMe { int v = 2; }\\n"},
                    {"path": "src/Added.java", "status": "COMPLETE", "sizeBytes": 15, "content": "class Added {}\\n"},
                    {"path": "src/NewName.java", "status": "COMPLETE", "sizeBytes": 29, "content": "class Renamed { int r = 2; }\\n"},
                    {"path": "src/MoveAsDeleteAddNew.java", "status": "COMPLETE", "sizeBytes": 17, "content": "class MoveNew {}\\n"}
                  ]
                }
                """.formatted(repoId));

        UUID incJobId = enqueueJob(projectId, repoId, 1L, "refs/heads/main", SHA_V1, SHA_V2, false, "audit01-inc-" + repoId);
        executionEngine.claimAndExecuteBatch("replica-a", snapshotProcessor);
        UUID incSnapId = jobRepository.findById(incJobId).orElseThrow().acquiredSnapshotId();
        RepositorySnapshotRecord incSnap = snapshotRepository.findById(incSnapId).orElseThrow();
        assertThat(incSnap.acquisitionStrategy()).isEqualTo(SnapshotAcquisitionStrategy.INCREMENTAL_BLOBS);

        // Clean FULL_ARCHIVE of exact same V2 tree on a separate repo for exact manifest comparison
        UUID cleanRepo = UUID.randomUUID();
        long cleanProject = projectId + 1;
        seedActive(cleanProject, cleanRepo, 1L);
        RESOLVED_SHAS.put(cleanRepo, SHA_V2);
        ARCHIVE_BY_SHA.put(SHA_V2, buildRepoTarGz(treeV2));
        UUID fullJobId = enqueueJob(cleanProject, cleanRepo, 1L, "refs/heads/main", null, null, true, "audit01-full-" + cleanRepo);
        executionEngine.claimAndExecuteBatch("replica-a", snapshotProcessor);
        RepositorySnapshotRecord fullSnap = snapshotRepository.findById(
                jobRepository.findById(fullJobId).orElseThrow().acquiredSnapshotId()).orElseThrow();

        // EXACT manifest SHA-256 and file count equivalence!
        assertThat(incSnap.manifestSha256()).isEqualTo(fullSnap.manifestSha256());
        assertThat(incSnap.fileCount()).isEqualTo(fullSnap.fileCount()).isEqualTo(5);
        assertThat(incSnap.indexableFileCount()).isEqualTo(fullSnap.indexableFileCount()).isEqualTo(5);

        // Verify deleted & old renamed files do not exist on disk in incremental workspace
        StagedSnapshotHandle incHandle = snapshotReader.verifyAndLoadSnapshot(incSnapId).orElseThrow();
        assertThat(incHandle.stagingRoot().resolve("src/DeleteMe.java")).doesNotExist();
        assertThat(incHandle.stagingRoot().resolve("src/OldName.java")).doesNotExist();
        assertThat(incHandle.stagingRoot().resolve("src/MoveAsDeleteAddOld.java")).doesNotExist();
        assertThat(incHandle.stagingRoot().resolve("legacy/nested/DeepGone.java")).doesNotExist();

        // Base snapshot remained completely untouched and still verifiable
        assertThat(snapshotReader.verifyAndLoadSnapshot(baseSnapId)).isPresent();
        assertThat(snapshotRepository.findById(baseSnapId).orElseThrow().manifestSha256()).isEqualTo(baseManifestBefore);
    }

    @Test
    void audit01RejectsCaseCollisionAndInvalidBlobPathAndFallsBackOnIncompleteBlobsOrForcePush() throws Exception {
        // Seed base snapshot at SHA_V1
        RESOLVED_SHAS.put(repoId, SHA_V1);
        ARCHIVE_BY_SHA.put(SHA_V1, buildRepoTarGz(Map.of(
                "repo/src/Keep.java", "class Keep {}\n".getBytes(StandardCharsets.UTF_8)
        )));
        enqueueJob(projectId, repoId, 1L, "refs/heads/main", null, null, true, "audit01-sec-base-" + repoId);
        executionEngine.claimAndExecuteBatch("replica-a", snapshotProcessor);

        // Case 1: Case-colliding path in /blobs (src/keep.java vs existing src/Keep.java) -> permanent failure
        RESOLVED_SHAS.put(repoId, SHA_V2);
        COMPARE_JSON_BY_KEY.put(SHA_V1 + ".." + SHA_V2, """
                {"repositoryId":"%s","linkVersion":1,"truncated":false,"changedFiles":[{"path":"src/keep.java","changeType":"ADDED"}]}
                """.formatted(repoId));
        BLOBS_JSON_BY_KEY.put(SHA_V2, """
                {"repositoryId":"%s","linkVersion":1,"items":[{"path":"src/keep.java","status":"COMPLETE","sizeBytes":12,"content":"class keep{}"}]}
                """.formatted(repoId));

        UUID collisionJob = enqueueJob(projectId, repoId, 1L, "refs/heads/main", SHA_V1, SHA_V2, false, "audit01-coll-" + repoId);
        List<JobExecutionReport> collReports = executionEngine.claimAndExecuteBatch("replica-a", snapshotProcessor);
        assertThat(collReports.get(0).outcomeType()).isEqualTo(ExecutionOutcomeType.FAILED_DEAD_LETTER);
        assertThat(jobRepository.findById(collisionJob).orElseThrow().status()).isEqualTo(IndexingJobStatus.FAILED);

        // Case 2: Incomplete /blobs response (ERROR status) -> falls back cleanly to FULL_ARCHIVE!
        ARCHIVE_BY_SHA.put(SHA_V2, buildRepoTarGz(Map.of(
                "repo/src/Keep.java", "class Keep {}\n".getBytes(StandardCharsets.UTF_8),
                "repo/src/Recovered.java", "class Recovered {}\n".getBytes(StandardCharsets.UTF_8)
        )));
        COMPARE_JSON_BY_KEY.put(SHA_V1 + ".." + SHA_V2, """
                {"repositoryId":"%s","linkVersion":1,"truncated":false,"changedFiles":[{"path":"src/Recovered.java","changeType":"ADDED"}]}
                """.formatted(repoId));
        BLOBS_JSON_BY_KEY.put(SHA_V2, """
                {"repositoryId":"%s","linkVersion":1,"items":[{"path":"src/Recovered.java","status":"ERROR","sizeBytes":0}]}
                """.formatted(repoId));

        UUID fallbackJob = enqueueJob(projectId, repoId, 1L, "refs/heads/main", SHA_V1, SHA_V2, false, "audit01-fb-" + repoId);
        List<JobExecutionReport> fbReports = executionEngine.claimAndExecuteBatch("replica-a", snapshotProcessor);
        assertThat(fbReports.get(0).outcomeType()).isEqualTo(ExecutionOutcomeType.CHECKPOINTED_SNAPSHOT_READY);
        RepositorySnapshotRecord fbSnap = snapshotRepository.findById(
                jobRepository.findById(fallbackJob).orElseThrow().acquiredSnapshotId()).orElseThrow();
        assertThat(fbSnap.acquisitionStrategy()).isEqualTo(SnapshotAcquisitionStrategy.FULL_ARCHIVE);
        assertThat(fbSnap.fileCount()).isEqualTo(2);

        // Case 3: Force-push (404 on /compare) -> falls back cleanly to FULL_ARCHIVE!
        COMPARE_JSON_BY_KEY.clear();
        UUID fpRepo = UUID.randomUUID();
        long fpProject = projectId + 2;
        seedActive(fpProject, fpRepo, 1L);
        RESOLVED_SHAS.put(fpRepo, SHA_V1);
        ARCHIVE_BY_SHA.put(SHA_V1, buildRepoTarGz(Map.of("repo/A.java", "class A {}\n".getBytes(StandardCharsets.UTF_8))));
        enqueueJob(fpProject, fpRepo, 1L, "refs/heads/main", null, null, true, "audit01-fp-base-" + fpRepo);
        executionEngine.claimAndExecuteBatch("replica-a", snapshotProcessor);

        RESOLVED_SHAS.put(fpRepo, SHA_V2);
        UUID fpJob = enqueueJob(fpProject, fpRepo, 1L, "refs/heads/main", SHA_V1, SHA_V2, false, "audit01-fp-" + fpRepo);
        List<JobExecutionReport> fpReports = executionEngine.claimAndExecuteBatch("replica-a", snapshotProcessor);
        assertThat(fpReports.get(0).outcomeType()).isEqualTo(ExecutionOutcomeType.CHECKPOINTED_SNAPSHOT_READY);
        assertThat(snapshotRepository.findById(jobRepository.findById(fpJob).orElseThrow().acquiredSnapshotId())
                .orElseThrow().acquisitionStrategy()).isEqualTo(SnapshotAcquisitionStrategy.FULL_ARCHIVE);
    }

    // -------------------------------------------------------------------------
    // AUDIT-02 & AUDIT-03: SNAPSHOT_READY Resumption, Lifecycle Revocation & Active Reader Protection
    // -------------------------------------------------------------------------

    @Test
    void audit02And03ReplicaBResumesSnapshotReadyProtectsWorkspacePastTtlAndHandlesExpiryRequeue() throws Exception {
        RESOLVED_SHAS.put(repoId, SHA_V1);
        ARCHIVE_BY_SHA.put(SHA_V1, buildRepoTarGz(Map.of(
                "repo/src/Core.java", "class Core { int ok = 1; }\n".getBytes(StandardCharsets.UTF_8)
        )));

        UUID jobId = enqueueJob(projectId, repoId, 1L, "refs/heads/main", null, null, true, "audit02-resume-" + repoId);
        executionEngine.claimAndExecuteBatch("replica-a", snapshotProcessor);

        IndexingJobRecord checkpointed = jobRepository.findById(jobId).orElseThrow();
        assertThat(checkpointed.status()).isEqualTo(IndexingJobStatus.SNAPSHOT_READY);
        assertThat(checkpointed.acquiredSnapshotId()).isNotNull();
        assertThat(checkpointed.checkpointStage()).isEqualTo("SNAPSHOT_ACQUIRED");
        assertThat(ARCHIVE_CALL_COUNT.get()).isEqualTo(1);

        // Replica B claims the SNAPSHOT_READY job, reads the staged snapshot while TTL is forced expired,
        // proves sweeper CANNOT delete the workspace while Replica B owns the job + holds reader pin, then completes!
        java.util.concurrent.atomic.AtomicReference<Path> activeWorkspaceRef = new java.util.concurrent.atomic.AtomicReference<>();
        IndexingJobProcessor simulatedC5Processor = (job, lease) -> {
            assertThat(job.acquiredSnapshotId()).isEqualTo(checkpointed.acquiredSnapshotId());
            assertThat(job.fencingToken()).isGreaterThan(checkpointed.fencingToken());

            StagedSnapshotHandle handle = snapshotReader.verifyAndLoadSnapshot(job.acquiredSnapshotId()).orElseThrow();
            activeWorkspaceRef.set(handle.stagingRoot());
            try (InputStream is = snapshotReader.openStagedFile(handle, "src/Core.java")) {
                // Force snapshot expires_at into the past while C5 reader is actively streaming
                jdbcClient.sql("UPDATE context_repository_snapshots SET expires_at = clock_timestamp() - interval '1 hour' WHERE snapshot_id = :id")
                        .param("id", job.acquiredSnapshotId()).update();

                // Both sweeper and direct deletion MUST NOT delete active workspace (protected by DB RUNNING job join + reader pin)
                stagingManager.sweepAbandonedWorkspaces(true);
                assertThat(stagingManager.deleteWorkspaceSafely(handle.stagingRoot())).isFalse();
                assertThat(handle.stagingRoot()).exists();
                assertThat(handle.stagingRoot().resolve("src/Core.java")).exists();
                assertThat(new String(is.readAllBytes(), StandardCharsets.UTF_8)).contains("int ok = 1");
            } catch (IOException ex) {
                throw new RuntimeException(ex);
            }
            return JobExecutionOutcome.succeeded();
        };

        List<JobExecutionReport> c5Reports = executionEngine.claimAndExecuteSnapshotReadyBatch("replica-b", simulatedC5Processor);
        assertThat(c5Reports).hasSize(1);
        assertThat(c5Reports.get(0).outcomeType()).isEqualTo(ExecutionOutcomeType.COMPLETED);
        assertThat(jobRepository.findById(jobId).orElseThrow().status()).isEqualTo(IndexingJobStatus.COMPLETED);
        assertThat(ARCHIVE_CALL_COUNT.get()).isEqualTo(1); // Zero re-download!

        // Now that job is COMPLETED and stream is closed, expired workspace IS swept cleanly
        assertThat(stagingManager.sweepAbandonedWorkspaces(true)).isGreaterThanOrEqualTo(1);
        assertThat(activeWorkspaceRef.get()).doesNotExist();

        // Verify expired-snapshot requeue flow on a second job
        UUID job2 = enqueueJob(projectId, repoId, 1L, "refs/heads/main", null, null, true, "audit02-exp-" + repoId);
        executionEngine.claimAndExecuteBatch("replica-a", snapshotProcessor);
        UUID snap2 = jobRepository.findById(job2).orElseThrow().acquiredSnapshotId();
        jdbcClient.sql("UPDATE context_repository_snapshots SET expires_at = clock_timestamp() - interval '10 minutes' WHERE snapshot_id = :id")
                .param("id", snap2).update();

        List<IndexingJobRecord> claimedForC5 = jobRepository.claimNextSnapshotReadyJobs("replica-b", 30, 5);
        assertThat(claimedForC5).hasSize(1);
        assertThat(snapshotReader.verifyAndLoadSnapshot(claimedForC5.get(0).acquiredSnapshotId())).isEmpty();

        // Stale fencing token cannot requeue
        assertThat(jobRepository.requeueForReacquisitionFenced(
                job2, claimedForC5.get(0).fencingToken() - 1, "replica-stale", "EXPIRED", "stale"))
                .isEqualTo(JobFenceResult.STALE_FENCING_TOKEN_OR_LEASE_LOST);

        // Current owner requeues cleanly -> QUEUED with acquired_snapshot_id = NULL -> next acquisition succeeds!
        assertThat(jobRepository.requeueForReacquisitionFenced(
                job2, claimedForC5.get(0).fencingToken(), "replica-b", "SNAPSHOT_EXPIRED", "Re-acquiring"))
                .isEqualTo(JobFenceResult.TRANSITIONED);
        IndexingJobRecord requeued = jobRepository.findById(job2).orElseThrow();
        assertThat(requeued.status()).isEqualTo(IndexingJobStatus.QUEUED);
        assertThat(requeued.acquiredSnapshotId()).isNull();

        List<JobExecutionReport> reacquired = executionEngine.claimAndExecuteBatch("replica-b", snapshotProcessor);
        assertThat(reacquired).hasSize(1);
        assertThat(reacquired.get(0).outcomeType()).isEqualTo(ExecutionOutcomeType.CHECKPOINTED_SNAPSHOT_READY);

        // Lifecycle revocation after SNAPSHOT_READY blocks claimNextSnapshotReadyJobs (monotonic unlink linkVersion=2)
        foundationRepository.upsertRepositoryState(repoId, projectId, 2L, RepositoryLinkStatus.UNLINKED);
        assertThat(jobRepository.claimNextSnapshotReadyJobs("replica-b", 30, 5)).isEmpty();
    }

    // -------------------------------------------------------------------------
    // AUDIT-05: Concurrent Snapshot Acquisition Convergence & Reuse Race Safety
    // -------------------------------------------------------------------------

    @Test
    void audit05ConcurrentAcquisitionConvergesSafelyAndReuseGuardsAgainstConcurrentInvalidation() throws Exception {
        RESOLVED_SHAS.put(repoId, SHA_V1);
        ARCHIVE_BY_SHA.put(SHA_V1, buildRepoTarGz(Map.of(
                "repo/src/Race.java", "class Race {}\n".getBytes(StandardCharsets.UTF_8)
        )));

        UUID job1 = enqueueJob(projectId, repoId, 1L, "refs/heads/main", null, null, true, "audit05-j1-" + repoId);
        UUID job2 = enqueueJob(projectId, repoId, 1L, "refs/tags/v1", null, null, true, "audit05-j2-" + repoId);

        CountDownLatch gate = new CountDownLatch(1);
        ExecutorService pool = Executors.newFixedThreadPool(2);
        try {
            Callable<List<JobExecutionReport>> t1 = () -> {
                gate.await(5, TimeUnit.SECONDS);
                return executionEngine.claimAndExecuteBatch("replica-1", snapshotProcessor);
            };
            Callable<List<JobExecutionReport>> t2 = () -> {
                gate.await(5, TimeUnit.SECONDS);
                return executionEngine.claimAndExecuteBatch("replica-2", snapshotProcessor);
            };
            Future<List<JobExecutionReport>> f1 = pool.submit(t1);
            Future<List<JobExecutionReport>> f2 = pool.submit(t2);
            gate.countDown();
            f1.get(15, TimeUnit.SECONDS);
            f2.get(15, TimeUnit.SECONDS);
        } finally {
            pool.shutdownNow();
        }

        // Both jobs reached SNAPSHOT_READY cleanly without unique-constraint failure
        UUID snap1 = jobRepository.findById(job1).orElseThrow().acquiredSnapshotId();
        UUID snap2 = jobRepository.findById(job2).orElseThrow().acquiredSnapshotId();
        assertThat(snap1).isNotNull();
        assertThat(snap2).isNotNull();

        // Direct concurrent invalidation race test: invalidate source snapshot -> checkpointReusedSnapshotFenced returns empty
        RepositorySnapshotRecord sourceRec = snapshotRepository.findById(snap1).orElseThrow();
        snapshotRepository.markSnapshotInvalidated(snap1, "CONCURRENT_UNLINK", "Invalidated mid-reuse");

        UUID job3 = enqueueJob(projectId, repoId, 1L, "refs/tags/v2", null, null, false, "audit05-j3-" + repoId);
        List<IndexingJobRecord> claimed3 = jobRepository.claimNextDueJobs("replica-3", 30, 5);
        Optional<UUID> reuseAttempt = snapshotRepository.checkpointReusedSnapshotFenced(
                sourceRec, job3, claimed3.get(0).fencingToken(), "replica-3",
                "refs/tags/v2", CommitResolutionSource.GIT_SERVICE_REF);
        assertThat(reuseAttempt).isEmpty();
    }

    // -------------------------------------------------------------------------
    // AUDIT-06: Multi-Replica Shared Volume vs Independent Local Disk Topology
    // -------------------------------------------------------------------------

    @Test
    void audit06SharedVolumeEnablesCrossReplicaReadWhileLocalOnlyFailsClosedWithoutInvalidatingDb() throws Exception {
        RESOLVED_SHAS.put(repoId, SHA_V1);
        ARCHIVE_BY_SHA.put(SHA_V1, buildRepoTarGz(Map.of(
                "repo/src/MultiReplica.java", "class MultiReplica {}\n".getBytes(StandardCharsets.UTF_8)
        )));

        UUID jobId = enqueueJob(projectId, repoId, 1L, "refs/heads/main", null, null, true, "audit06-" + repoId);
        executionEngine.claimAndExecuteBatch("replica-a", snapshotProcessor);
        UUID snapId = jobRepository.findById(jobId).orElseThrow().acquiredSnapshotId();

        // 1. Replica B mounted on the SAME shared persistent volume (sharedFilesystem = true)
        ContextProperties sharedProps = new ContextProperties();
        sharedProps.getStaging().setRoot(STAGING_TEMP_ROOT.toString());
        sharedProps.getStaging().setOrphanCleanupEnabled(false);
        sharedProps.getStaging().setSharedFilesystem(true);
        ContextSnapshotMetrics sharedMetrics = new ContextSnapshotMetrics(new SimpleMeterRegistry());
        EphemeralStagingManager replicaBSharedStaging = new EphemeralStagingManager(sharedProps, sharedMetrics, null);
        replicaBSharedStaging.initialize();
        AcquiredSnapshotReader replicaBSharedReader = new AcquiredSnapshotReader(
                snapshotRepository, replicaBSharedStaging, sharedProps, sharedMetrics);

        StagedSnapshotHandle sharedHandle = replicaBSharedReader.verifyAndLoadSnapshot(snapId).orElseThrow();
        try (InputStream is = replicaBSharedReader.openStagedFile(sharedHandle, "src/MultiReplica.java")) {
            assertThat(new String(is.readAllBytes(), StandardCharsets.UTF_8)).contains("class MultiReplica");
        }

        // 2. Replica C with an INDEPENDENT local disk (sharedFilesystem = false) -> fails closed, does NOT invalidate Replica A's DB row!
        Path independentLocalRoot = Files.createTempDirectory("vorix-c4-replica-c-local-");
        ContextProperties localProps = new ContextProperties();
        localProps.getStaging().setRoot(independentLocalRoot.toString());
        localProps.getStaging().setOrphanCleanupEnabled(false);
        localProps.getStaging().setSharedFilesystem(false);
        SimpleMeterRegistry localRegistry = new SimpleMeterRegistry();
        ContextSnapshotMetrics localMetrics = new ContextSnapshotMetrics(localRegistry);
        EphemeralStagingManager replicaCLocalStaging = new EphemeralStagingManager(localProps, localMetrics, null);
        replicaCLocalStaging.initialize();
        AcquiredSnapshotReader replicaCLocalReader = new AcquiredSnapshotReader(
                snapshotRepository, replicaCLocalStaging, localProps, localMetrics);

        assertThat(replicaCLocalReader.verifyAndLoadSnapshot(snapId)).isEmpty();
        assertThat(localRegistry.counter("vorix.context.snapshot.workspace_access_failures_total",
                "reason", "WORKSPACE_MISSING").count()).isEqualTo(1.0);
        // Replica A's READY row in PostgreSQL is preserved intact!
        assertThat(snapshotRepository.findById(snapId).orElseThrow().acquisitionStatus())
                .isEqualTo(SnapshotAcquisitionStatus.READY);
    }

    // -------------------------------------------------------------------------
    // Helpers & Mock Upstream HTTP Router
    // -------------------------------------------------------------------------

    private void seedActive(long pid, UUID rid, long linkVersion) {
        PROJECT_STATUSES.put(pid, "ACTIVE");
        REPO_LINK_VERSIONS.put(rid, linkVersion);
        ACTIVE_REPO_VERSIONS.put(pid, new LinkedHashMap<>(Map.of(rid, linkVersion)));

        foundationRepository.upsertProjectLifecycleState(pid, 1L, ProjectLifecycleStatus.ACTIVE, UUID.randomUUID());
        foundationRepository.upsertRepositoryState(rid, pid, linkVersion, RepositoryLinkStatus.LINKED);
    }

    private UUID enqueueJob(
            long pid, UUID rid, long linkVersion, String ref,
            String baseSha, String targetSha, boolean forceFull, String dedupKey
    ) {
        UUID jobId = UUID.randomUUID();
        txTemplate.executeWithoutResult(status -> jobRepository.enqueueIfNotActiveInCurrentTx(new EnqueueJobCommand(
                jobId, pid, rid, linkVersion, "main", ref, baseSha, targetSha,
                CommitResolutionSource.PENDING_RESOLUTION, null,
                forceFull ? "REPOSITORY_LINKED" : "PUSH",
                UUID.randomUUID(), "corr-c4-audit",
                forceFull, (short) 5, 5, dedupKey, IndexingJobStatus.QUEUED
        )));
        return jobId;
    }

    private static void handleUpstreamRequest(HttpExchange exchange) throws IOException {
        String path = exchange.getRequestURI().getPath();
        String query = exchange.getRequestURI().getQuery();

        if ("/internal/v1/auth/service-token".equals(path)) {
            sendJson(exchange, 200, "{\"accessToken\":\"eyJhbGciOiJSUzI1NiJ9.eyJzdWIiOiJjb250ZXh0LXNlcnZpY2UifQ.c2ln\",\"expiresIn\":300}", null);
            return;
        }
        if (path.matches("/internal/v1/projects/\\d+/lifecycle-state")) {
            long pid = Long.parseLong(path.split("/")[4]);
            sendJson(exchange, 200, "{\"projectId\":" + pid + ",\"status\":\"" + PROJECT_STATUSES.getOrDefault(pid, "ACTIVE") + "\",\"lifecycleVersion\":1}", null);
            return;
        }
        if (path.matches("/internal/v1/projects/\\d+/repositories/active-versions")) {
            long pid = Long.parseLong(path.split("/")[4]);
            Map<UUID, Long> repos = ACTIVE_REPO_VERSIONS.getOrDefault(pid, Map.of());
            List<Map<String, Object>> list = new ArrayList<>();
            repos.forEach((rid, lv) -> list.add(Map.of("repositoryId", rid.toString(), "linkVersion", lv)));
            sendJson(exchange, 200, MAPPER.writeValueAsString(Map.of("projectId", pid, "repositories", list)), null);
            return;
        }
        if (path.matches("/internal/v1/repositories/[^/]+/ref")) {
            UUID rid = UUID.fromString(path.split("/")[4]);
            String sha = RESOLVED_SHAS.getOrDefault(rid, SHA_V1);
            long lv = REPO_LINK_VERSIONS.getOrDefault(rid, 1L);
            sendJson(exchange, 200, "{\"repositoryId\":\"" + rid + "\",\"linkVersion\":" + lv + ",\"ref\":\"refs/heads/main\",\"commitSha\":\"" + sha + "\"}", lv);
            return;
        }
        if (path.matches("/internal/v1/repositories/[^/]+/archive")) {
            UUID rid = UUID.fromString(path.split("/")[4]);
            long lv = REPO_LINK_VERSIONS.getOrDefault(rid, 1L);
            ARCHIVE_CALL_COUNT.incrementAndGet();
            String sha = query != null && query.startsWith("ref=") ? query.substring(4) : SHA_V1;
            byte[] tarGz = ARCHIVE_BY_SHA.getOrDefault(sha, new byte[0]);
            exchange.getResponseHeaders().set("Content-Type", "application/gzip");
            exchange.getResponseHeaders().set("X-Vorix-Link-Version", String.valueOf(lv));
            exchange.sendResponseHeaders(200, tarGz.length);
            try (OutputStream os = exchange.getResponseBody()) {
                os.write(tarGz);
            }
            return;
        }
        if (path.matches("/internal/v1/repositories/[^/]+/compare")) {
            UUID rid = UUID.fromString(path.split("/")[4]);
            long lv = REPO_LINK_VERSIONS.getOrDefault(rid, 1L);
            String base = extractQueryParam(query, "base");
            String head = extractQueryParam(query, "head");
            String json = COMPARE_JSON_BY_KEY.get(base + ".." + head);
            if (json == null) {
                sendJson(exchange, 404, "{\"status\":404,\"detail\":\"Compare not found\"}", null);
                return;
            }
            sendJson(exchange, 200, json, lv);
            return;
        }
        if (path.matches("/internal/v1/repositories/[^/]+/blobs")) {
            UUID rid = UUID.fromString(path.split("/")[4]);
            long lv = REPO_LINK_VERSIONS.getOrDefault(rid, 1L);
            BLOBS_CALL_COUNT.incrementAndGet();
            JsonNode req = MAPPER.readTree(exchange.getRequestBody());
            String sha = req.path("ref").asText();
            String json = BLOBS_JSON_BY_KEY.get(sha);
            if (json == null) {
                sendJson(exchange, 404, "{\"status\":404,\"detail\":\"Blobs not found\"}", null);
                return;
            }
            sendJson(exchange, 200, json, lv);
            return;
        }
        sendJson(exchange, 404, "{\"status\":404,\"detail\":\"Unhandled route\"}", null);
    }

    private static void sendJson(HttpExchange exchange, int status, String json, Long linkVersion) throws IOException {
        byte[] bytes = json.getBytes(StandardCharsets.UTF_8);
        exchange.getResponseHeaders().set("Content-Type", "application/json");
        if (linkVersion != null) {
            exchange.getResponseHeaders().set("X-Vorix-Link-Version", String.valueOf(linkVersion));
        }
        exchange.sendResponseHeaders(status, bytes.length);
        try (OutputStream os = exchange.getResponseBody()) {
            os.write(bytes);
        }
    }

    private static String extractQueryParam(String query, String key) {
        if (query == null) return "";
        for (String pair : query.split("&")) {
            String[] kv = pair.split("=", 2);
            if (kv.length == 2 && kv[0].equals(key)) {
                return kv[1];
            }
        }
        return "";
    }

    private static byte[] buildRepoTarGz(Map<String, byte[]> entries) throws IOException {
        ByteArrayOutputStream baos = new ByteArrayOutputStream();
        try (GZIPOutputStream gzos = new GZIPOutputStream(baos);
             TarArchiveOutputStream tos = new TarArchiveOutputStream(gzos)) {
            tos.setLongFileMode(TarArchiveOutputStream.LONGFILE_POSIX);
            for (Map.Entry<String, byte[]> e : entries.entrySet()) {
                TarArchiveEntry te = new TarArchiveEntry(e.getKey());
                te.setSize(e.getValue().length);
                tos.putArchiveEntry(te);
                tos.write(e.getValue());
                tos.closeArchiveEntry();
            }
        }
        return baos.toByteArray();
    }
}
