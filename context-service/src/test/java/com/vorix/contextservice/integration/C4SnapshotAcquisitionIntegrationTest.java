package com.vorix.contextservice.integration;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpServer;
import com.vorix.contextservice.domain.enums.CommitResolutionSource;
import com.vorix.contextservice.domain.enums.IndexingJobStatus;
import com.vorix.contextservice.domain.enums.ProjectLifecycleStatus;
import com.vorix.contextservice.domain.enums.RepositoryLinkStatus;
import com.vorix.contextservice.domain.model.IndexingJobRecord;
import com.vorix.contextservice.job.IndexingJobExecutionEngine;
import com.vorix.contextservice.job.IndexingJobExecutionEngine.ExecutionOutcomeType;
import com.vorix.contextservice.job.IndexingJobExecutionEngine.JobExecutionReport;
import com.vorix.contextservice.job.JobLeaseLostException;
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
import java.util.UUID;
import java.util.concurrent.Callable;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.zip.GZIPOutputStream;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * End-to-end PostgreSQL 16 + pgvector Testcontainers integration test suite for C4:
 * Git Snapshot Acquisition & Secure Repository Staging.
 *
 * Uses a real embedded HTTP server implementing the exact Auth, Project, and Git Service
 * internal contracts with live Q-F4 authority pre-checks enabled.
 */
@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT)
@ActiveProfiles("test")
@DirtiesContext(classMode = DirtiesContext.ClassMode.AFTER_CLASS)
class C4SnapshotAcquisitionIntegrationTest extends PostgresTestSupport {

    private static final String SHA_V1 = "1111111111111111111111111111111111111111";
    private static final String SHA_V2 = "2222222222222222222222222222222222222222";

    private static final ObjectMapper MAPPER = new ObjectMapper();
    private static final HttpServer MOCK_UPSTREAM;
    private static final Path STAGING_TEMP_ROOT;
    private static final String UPSTREAM_BASE_URL;

    // Controllable upstream state per test
    private static final Map<Long, String> PROJECT_STATUSES = new ConcurrentHashMap<>();
    private static final Map<Long, Map<UUID, Long>> ACTIVE_REPO_VERSIONS = new ConcurrentHashMap<>();
    private static final Map<UUID, String> RESOLVED_SHAS = new ConcurrentHashMap<>();
    private static final Map<UUID, Long> REPO_LINK_VERSIONS = new ConcurrentHashMap<>();
    private static final Map<String, byte[]> ARCHIVE_BY_SHA = new ConcurrentHashMap<>();
    private static final List<String> ARCHIVE_REQUEST_QUERIES = new CopyOnWriteArrayList<>();
    private static final AtomicInteger ARCHIVE_CALL_COUNT = new AtomicInteger(0);
    private static final AtomicInteger BLOBS_CALL_COUNT = new AtomicInteger(0);
    private static final AtomicInteger TRANSIENT_ARCHIVE_FAILURES_REMAINING = new AtomicInteger(0);
    private static final AtomicReference<Integer> TRANSIENT_FAILURE_STATUS = new AtomicReference<>(503);
    private static final AtomicReference<Runnable> ON_ARCHIVE_STREAM_HOOK = new AtomicReference<>(null);
    private static final Map<String, String> COMPARE_JSON_BY_KEY = new ConcurrentHashMap<>();
    private static final Map<String, String> BLOBS_JSON_BY_KEY = new ConcurrentHashMap<>();

    static {
        try {
            STAGING_TEMP_ROOT = Files.createTempDirectory("vorix-c4-it-staging-");
            MOCK_UPSTREAM = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
            MOCK_UPSTREAM.setExecutor(Executors.newFixedThreadPool(8));
            MOCK_UPSTREAM.createContext("/", C4SnapshotAcquisitionIntegrationTest::handleUpstreamRequest);
            MOCK_UPSTREAM.start();
            UPSTREAM_BASE_URL = "http://127.0.0.1:" + MOCK_UPSTREAM.getAddress().getPort();
        } catch (IOException ex) {
            throw new IllegalStateException("Failed to start mock upstream server", ex);
        }
    }

    @DynamicPropertySource
    static void registerC4Properties(DynamicPropertyRegistry registry) {
        registry.add("vorix.security.auth-client.base-url", () -> UPSTREAM_BASE_URL);
        registry.add("vorix.security.authority.project-service-base-url", () -> UPSTREAM_BASE_URL);
        registry.add("vorix.security.authority.git-service-base-url", () -> UPSTREAM_BASE_URL);
        registry.add("vorix.context.jobs.require-live-authority-precheck", () -> "true");
        registry.add("vorix.context.jobs.lease-duration", () -> "5s");
        registry.add("vorix.context.jobs.heartbeat-interval", () -> "2s");
        registry.add("vorix.context.jobs.retry-initial-delay", () -> "1s");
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
        ARCHIVE_REQUEST_QUERIES.clear();
        ARCHIVE_CALL_COUNT.set(0);
        BLOBS_CALL_COUNT.set(0);
        TRANSIENT_ARCHIVE_FAILURES_REMAINING.set(0);
        TRANSIENT_FAILURE_STATUS.set(503);
        ON_ARCHIVE_STREAM_HOOK.set(null);
        COMPARE_JSON_BY_KEY.clear();
        BLOBS_JSON_BY_KEY.clear();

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

        projectId = 10_000L + (Math.abs(UUID.randomUUID().getMostSignificantBits()) % 80_000L);
        repoId = UUID.randomUUID();
        seedActiveProjectAndRepository(projectId, repoId, 1L);
    }

    @Test
    void shouldAcquireFullArchiveCheckpointSnapshotReadyAndExposeVerifiedC5ReaderContract() throws Exception {
        RESOLVED_SHAS.put(repoId, SHA_V1);
        ARCHIVE_BY_SHA.put(SHA_V1, buildRepoTarGz(Map.of(
                "repo-root/src/main/java/App.java", "public class App { public static void main(String[] a) {} }\n".getBytes(StandardCharsets.UTF_8),
                "repo-root/README.md", "# Vorix Sample Repo\n".getBytes(StandardCharsets.UTF_8),
                "repo-root/package-lock.json", "{\"lockfileVersion\":3}\n".getBytes(StandardCharsets.UTF_8),
                "repo-root/assets/logo.png", new byte[]{(byte) 0x89, 0x50, 0x4E, 0x47, 0x00, 0x01}
        )));

        UUID jobId = enqueueJob(projectId, repoId, 1L, "refs/heads/main", null, null, true, "dedup-c4-" + repoId);

        List<JobExecutionReport> reports = executionEngine.claimAndExecuteBatch("worker-c4-1", snapshotProcessor);
        assertThat(reports).hasSize(1);
        assertThat(reports.get(0).outcomeType()).isEqualTo(ExecutionOutcomeType.CHECKPOINTED_SNAPSHOT_READY);

        // Job MUST be SNAPSHOT_READY (NEVER falsely COMPLETED in C4)
        IndexingJobRecord job = jobRepository.findById(jobId).orElseThrow();
        assertThat(job.status()).isEqualTo(IndexingJobStatus.SNAPSHOT_READY);
        assertThat(job.targetCommitSha()).isEqualTo(SHA_V1);
        UUID acquiredSnapshotId = findJobAcquiredSnapshotId(jobId);
        assertThat(acquiredSnapshotId).isNotNull();

        // Snapshot metadata & manifest persisted
        RepositorySnapshotRecord snap = snapshotRepository.findById(acquiredSnapshotId).orElseThrow();
        assertThat(snap.acquisitionStatus()).isEqualTo(SnapshotAcquisitionStatus.READY);
        assertThat(snap.acquisitionStrategy()).isEqualTo(SnapshotAcquisitionStrategy.FULL_ARCHIVE);
        assertThat(snap.resolvedCommitSha()).isEqualTo(SHA_V1);
        assertThat(snap.linkVersion()).isEqualTo(1L);
        assertThat(snap.stagingWorkspaceName()).isEqualTo("job-" + jobId + "-fence-" + job.fencingToken());
        assertThat(snap.fileCount()).isEqualTo(4);
        assertThat(snap.indexableFileCount()).isEqualTo(2); // App.java + README.md
        assertThat(snap.skippedEntryCount()).isEqualTo(2);  // package-lock.json + logo.png

        // C4 -> C5 AcquiredSnapshotReader verifies hashes and opens staged files read-only
        StagedSnapshotHandle handle = snapshotReader.verifyAndLoadSnapshot(snap.snapshotId()).orElseThrow();
        assertThat(handle.resolvedCommitSha()).isEqualTo(SHA_V1);
        assertThat(handle.indexableEntries()).hasSize(2);
        try (InputStream is = snapshotReader.openStagedFile(handle, "src/main/java/App.java")) {
            assertThat(new String(is.readAllBytes(), StandardCharsets.UTF_8)).contains("public class App");
        }
    }

    @Test
    void shouldAcquireIncrementalBlobsReusingUnchangedFilesFromBaseSnapshot() throws Exception {
        // 1. Seed base snapshot at SHA_V1 via FULL_ARCHIVE
        RESOLVED_SHAS.put(repoId, SHA_V1);
        ARCHIVE_BY_SHA.put(SHA_V1, buildRepoTarGz(Map.of(
                "repo-root/src/Keep.java", "class Keep {}\n".getBytes(StandardCharsets.UTF_8),
                "repo-root/src/Modify.java", "class Modify { int v = 1; }\n".getBytes(StandardCharsets.UTF_8),
                "repo-root/src/DeleteMe.java", "class DeleteMe {}\n".getBytes(StandardCharsets.UTF_8)
        )));
        enqueueJob(projectId, repoId, 1L, "refs/heads/main", null, null, true, "dedup-base-" + repoId);
        executionEngine.claimAndExecuteBatch("worker-c4-1", snapshotProcessor);
        assertThat(ARCHIVE_CALL_COUNT.get()).isEqualTo(1);

        // 2. Now push SHA_V2 with baseCommitSha = SHA_V1 -> should use INCREMENTAL_BLOBS without calling /archive
        RESOLVED_SHAS.put(repoId, SHA_V2);
        COMPARE_JSON_BY_KEY.put(SHA_V1 + ".." + SHA_V2, """
                {
                  "repositoryId": "%s",
                  "linkVersion": 1,
                  "baseSha": "%s",
                  "headSha": "%s",
                  "truncated": false,
                  "totalChangedFiles": 3,
                  "changedFiles": [
                    {"path": "src/Modify.java", "changeType": "MODIFIED", "blobSha": "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"},
                    {"path": "src/Added.java", "changeType": "ADDED", "blobSha": "bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb"},
                    {"path": "src/DeleteMe.java", "changeType": "REMOVED"}
                  ]
                }
                """.formatted(repoId, SHA_V1, SHA_V2));
        BLOBS_JSON_BY_KEY.put(SHA_V2, """
                {
                  "repositoryId": "%s",
                  "linkVersion": 1,
                  "commitSha": "%s",
                  "items": [
                    {"path": "src/Modify.java", "blobSha": "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa", "status": "COMPLETE", "sizeBytes": 27, "content": "class Modify { int v = 2; }"},
                    {"path": "src/Added.java", "blobSha": "bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb", "status": "COMPLETE", "sizeBytes": 14, "content": "class Added {}"}
                  ]
                }
                """.formatted(repoId, SHA_V2));

        UUID incJobId = enqueueJob(projectId, repoId, 1L, "refs/heads/main", SHA_V1, SHA_V2, false, "dedup-inc-" + repoId);
        List<JobExecutionReport> reports = executionEngine.claimAndExecuteBatch("worker-c4-1", snapshotProcessor);
        assertThat(reports).hasSize(1);
        assertThat(reports.get(0).outcomeType()).isEqualTo(ExecutionOutcomeType.CHECKPOINTED_SNAPSHOT_READY);

        // No second /archive call; /blobs was called once
        assertThat(ARCHIVE_CALL_COUNT.get()).isEqualTo(1);
        assertThat(BLOBS_CALL_COUNT.get()).isEqualTo(1);

        UUID incSnapshotId = findJobAcquiredSnapshotId(incJobId);
        RepositorySnapshotRecord incSnap = snapshotRepository.findById(incSnapshotId).orElseThrow();
        assertThat(incSnap.acquisitionStrategy()).isEqualTo(SnapshotAcquisitionStrategy.INCREMENTAL_BLOBS);
        assertThat(incSnap.resolvedCommitSha()).isEqualTo(SHA_V2);

        StagedSnapshotHandle handle = snapshotReader.verifyAndLoadSnapshot(incSnap.snapshotId()).orElseThrow();
        assertThat(handle.indexableEntries()).extracting(e -> e.relativePath())
                .containsExactlyInAnyOrder("src/Keep.java", "src/Modify.java", "src/Added.java");
        try (InputStream is = snapshotReader.openStagedFile(handle, "src/Modify.java")) {
            assertThat(new String(is.readAllBytes(), StandardCharsets.UTF_8)).contains("int v = 2");
        }
    }

    @Test
    void shouldPinAcquisitionToImmutableResolvedShaEvenIfBranchMoves() throws Exception {
        RESOLVED_SHAS.put(repoId, SHA_V1);
        ARCHIVE_BY_SHA.put(SHA_V1, buildRepoTarGz(Map.of(
                "repo-root/Main.java", "class Main {}\n".getBytes(StandardCharsets.UTF_8)
        )));
        // When archive is requested, simulate branch moving to SHA_V2 concurrently
        ON_ARCHIVE_STREAM_HOOK.set(() -> RESOLVED_SHAS.put(repoId, SHA_V2));

        enqueueJob(projectId, repoId, 1L, "refs/heads/main", null, null, true, "dedup-pin-" + repoId);
        executionEngine.claimAndExecuteBatch("worker-c4-1", snapshotProcessor);

        // /archive MUST have been called with ref=<SHA_V1>, never refs/heads/main
        assertThat(ARCHIVE_REQUEST_QUERIES).containsExactly("ref=" + SHA_V1);
    }

    @Test
    void shouldReuseVerifiedReadySnapshotWithoutRedownloadingAndInvalidateIfTampered() throws Exception {
        RESOLVED_SHAS.put(repoId, SHA_V1);
        ARCHIVE_BY_SHA.put(SHA_V1, buildRepoTarGz(Map.of(
                "repo-root/Service.java", "class Service {}\n".getBytes(StandardCharsets.UTF_8)
        )));

        UUID job1 = enqueueJob(projectId, repoId, 1L, "refs/heads/main", null, null, true, "dedup-reuse-1-" + repoId);
        executionEngine.claimAndExecuteBatch("worker-c4-1", snapshotProcessor);
        assertThat(ARCHIVE_CALL_COUNT.get()).isEqualTo(1);
        UUID firstSnapshotId = findJobAcquiredSnapshotId(job1);

        // Enqueue a second distinct job for same (project, repo, linkVersion, commitSha) via different ref
        UUID job2 = enqueueJob(projectId, repoId, 1L, "refs/tags/v1.0.0", null, null, false, "dedup-reuse-2-" + repoId);
        List<JobExecutionReport> reuseReports = executionEngine.claimAndExecuteBatch("worker-c4-2", snapshotProcessor);
        assertThat(reuseReports).hasSize(1);
        assertThat(reuseReports.get(0).outcomeType()).isEqualTo(ExecutionOutcomeType.CHECKPOINTED_SNAPSHOT_READY);
        assertThat(ARCHIVE_CALL_COUNT.get()).isEqualTo(1); // Reused without second download!
        assertThat(findJobAcquiredSnapshotId(job2)).isEqualTo(firstSnapshotId);

        // Now tamper with staged file on disk -> reader invalidates snapshot -> next job re-acquires cleanly
        StagedSnapshotHandle handle = snapshotReader.verifyAndLoadSnapshot(firstSnapshotId).orElseThrow();
        Files.writeString(handle.stagingRoot().resolve("Service.java"), "TAMPERED!", StandardCharsets.UTF_8);

        assertThat(snapshotReader.verifyAndLoadSnapshot(firstSnapshotId)).isEmpty();
        assertThat(snapshotRepository.findById(firstSnapshotId).orElseThrow().acquisitionStatus())
                .isEqualTo(SnapshotAcquisitionStatus.INVALIDATED);

        UUID job3 = enqueueJob(projectId, repoId, 1L, "refs/tags/v1.0.1", null, null, false, "dedup-reuse-3-" + repoId);
        executionEngine.claimAndExecuteBatch("worker-c4-3", snapshotProcessor);
        assertThat(ARCHIVE_CALL_COUNT.get()).isEqualTo(2); // Freshly re-acquired!
        assertThat(findJobAcquiredSnapshotId(job3)).isNotEqualTo(firstSnapshotId);
    }

    @Test
    void shouldCancelAndCleanupWhenRepositoryUnlinkedProjectArchivedOrDeletedDuringAcquisition() throws Exception {
        // Case A: Repository unlinked during archive stream
        RESOLVED_SHAS.put(repoId, SHA_V1);
        ARCHIVE_BY_SHA.put(SHA_V1, buildRepoTarGz(Map.of(
                "repo-root/A.java", "class A {}\n".getBytes(StandardCharsets.UTF_8)
        )));
        ON_ARCHIVE_STREAM_HOOK.set(() -> ACTIVE_REPO_VERSIONS.put(projectId, Map.of()));

        UUID jobUnlink = enqueueJob(projectId, repoId, 1L, "refs/heads/main", null, null, true, "dedup-unlink-" + repoId);
        List<JobExecutionReport> unlinkReports = executionEngine.claimAndExecuteBatch("worker-c4-1", snapshotProcessor);
        assertThat(unlinkReports.get(0).outcomeType()).isEqualTo(ExecutionOutcomeType.CANCELLED);
        IndexingJobRecord unlinkedJob = jobRepository.findById(jobUnlink).orElseThrow();
        assertThat(unlinkedJob.status()).isEqualTo(IndexingJobStatus.CANCELLED);
        assertThat(Files.exists(STAGING_TEMP_ROOT.resolve("job-" + jobUnlink + "-fence-" + unlinkedJob.fencingToken()))).isFalse();

        // Case B: Project archived during archive stream
        UUID repo2 = UUID.randomUUID();
        long project2 = projectId + 1;
        seedActiveProjectAndRepository(project2, repo2, 1L);
        RESOLVED_SHAS.put(repo2, SHA_V1);
        ON_ARCHIVE_STREAM_HOOK.set(() -> PROJECT_STATUSES.put(project2, "ARCHIVED"));

        UUID jobArch = enqueueJob(project2, repo2, 1L, "refs/heads/main", null, null, true, "dedup-arch-" + repo2);
        List<JobExecutionReport> archReports = executionEngine.claimAndExecuteBatch("worker-c4-1", snapshotProcessor);
        assertThat(archReports.get(0).outcomeType()).isEqualTo(ExecutionOutcomeType.CANCELLED);
        assertThat(jobRepository.findById(jobArch).orElseThrow().status()).isEqualTo(IndexingJobStatus.CANCELLED);

        // Case C: Project deleted during archive stream
        UUID repo3 = UUID.randomUUID();
        long project3 = projectId + 2;
        seedActiveProjectAndRepository(project3, repo3, 1L);
        RESOLVED_SHAS.put(repo3, SHA_V1);
        ON_ARCHIVE_STREAM_HOOK.set(() -> PROJECT_STATUSES.put(project3, "DELETED"));

        UUID jobDel = enqueueJob(project3, repo3, 1L, "refs/heads/main", null, null, true, "dedup-del-" + repo3);
        List<JobExecutionReport> delReports = executionEngine.claimAndExecuteBatch("worker-c4-1", snapshotProcessor);
        assertThat(delReports.get(0).outcomeType()).isEqualTo(ExecutionOutcomeType.CANCELLED);
        assertThat(jobRepository.findById(jobDel).orElseThrow().status()).isEqualTo(IndexingJobStatus.CANCELLED);
    }

    @Test
    void shouldNeverReuseSnapshotAcrossDifferentLinkVersionsAfterRelink() throws Exception {
        RESOLVED_SHAS.put(repoId, SHA_V1);
        ARCHIVE_BY_SHA.put(SHA_V1, buildRepoTarGz(Map.of(
                "repo-root/App.java", "class App {}\n".getBytes(StandardCharsets.UTF_8)
        )));

        UUID jobV1 = enqueueJob(projectId, repoId, 1L, "refs/heads/main", null, null, true, "dedup-lv1-" + repoId);
        executionEngine.claimAndExecuteBatch("worker-c4-1", snapshotProcessor);
        assertThat(ARCHIVE_CALL_COUNT.get()).isEqualTo(1);
        UUID snapV1 = findJobAcquiredSnapshotId(jobV1);

        // Relink repository to linkVersion = 2
        REPO_LINK_VERSIONS.put(repoId, 2L);
        ACTIVE_REPO_VERSIONS.put(projectId, Map.of(repoId, 2L));
        foundationRepository.upsertRepositoryState(repoId, projectId, 2L, RepositoryLinkStatus.LINKED);

        UUID jobV2 = enqueueJob(projectId, repoId, 2L, "refs/heads/main", null, null, false, "dedup-lv2-" + repoId);
        executionEngine.claimAndExecuteBatch("worker-c4-1", snapshotProcessor);
        assertThat(ARCHIVE_CALL_COUNT.get()).isEqualTo(2); // Must NOT reuse linkVersion=1 snapshot!
        UUID snapV2 = findJobAcquiredSnapshotId(jobV2);
        assertThat(snapV2).isNotEqualTo(snapV1);
        assertThat(snapshotRepository.findById(snapV2).orElseThrow().linkVersion()).isEqualTo(2L);
    }

    @Test
    void shouldRejectStaleFencingTokenWhenWorkerLosesLeaseDuringAcquisition() throws Exception {
        RESOLVED_SHAS.put(repoId, SHA_V1);
        ARCHIVE_BY_SHA.put(SHA_V1, buildRepoTarGz(Map.of(
                "repo-root/App.java", "class App {}\n".getBytes(StandardCharsets.UTF_8)
        )));

        UUID jobId = enqueueJob(projectId, repoId, 1L, "refs/heads/main", null, null, true, "dedup-fence-" + repoId);

        // Simulate lease takeover by another worker (advancing fencing_token in DB) mid-archive-stream
        ON_ARCHIVE_STREAM_HOOK.set(() -> jdbcClient.sql("""
                        UPDATE context_indexing_jobs
                        SET fencing_token = fencing_token + 1,
                            locked_by = 'worker-new-owner',
                            updated_at = clock_timestamp()
                        WHERE job_id = :jobId
                        """)
                .param("jobId", jobId)
                .update());

        List<JobExecutionReport> reports = executionEngine.claimAndExecuteBatch("worker-stale", snapshotProcessor);
        assertThat(reports.get(0).outcomeType()).isEqualTo(ExecutionOutcomeType.LEASE_LOST);

        // No READY snapshot was committed and workspace was cleaned up
        List<RepositorySnapshotRecord> snaps = snapshotRepository.findByJobId(jobId);
        assertThat(snaps).allMatch(s -> s.acquisitionStatus() != SnapshotAcquisitionStatus.READY);
        assertThat(Files.exists(STAGING_TEMP_ROOT.resolve("job-" + jobId + "-fence-1"))).isFalse();

        // Direct stale fenced commit attempt throws JobLeaseLostException
        assertThatThrownBy(() -> snapshotRepository.commitReadySnapshotAndCheckpointJobFenced(
                UUID.randomUUID(), projectId, jobId, 1L, "worker-stale",
                SHA_V1, CommitResolutionSource.GIT_SERVICE_REF,
                "a".repeat(64), "b".repeat(64), 10L, 10L, 1, 1, 0, 3600L, List.of()))
                .isInstanceOf(JobLeaseLostException.class);
    }

    @Test
    void shouldRetryTransient429WithBackoffThenSucceed() throws Exception {
        RESOLVED_SHAS.put(repoId, SHA_V1);
        ARCHIVE_BY_SHA.put(SHA_V1, buildRepoTarGz(Map.of(
                "repo-root/Retry.java", "class Retry {}\n".getBytes(StandardCharsets.UTF_8)
        )));
        TRANSIENT_FAILURE_STATUS.set(429);
        TRANSIENT_ARCHIVE_FAILURES_REMAINING.set(1);

        UUID jobId = enqueueJob(projectId, repoId, 1L, "refs/heads/main", null, null, true, "dedup-retry-" + repoId);
        List<JobExecutionReport> firstTry = executionEngine.claimAndExecuteBatch("worker-c4-1", snapshotProcessor);
        assertThat(firstTry.get(0).outcomeType()).isEqualTo(ExecutionOutcomeType.RETRY_SCHEDULED);
        assertThat(jobRepository.findById(jobId).orElseThrow().status()).isEqualTo(IndexingJobStatus.RETRY_WAIT);

        // Fast-forward next_run_at so second attempt runs immediately
        jdbcClient.sql("UPDATE context_indexing_jobs SET next_run_at = clock_timestamp() - interval '1 second' WHERE job_id = :jobId")
                .param("jobId", jobId).update();

        List<JobExecutionReport> secondTry = executionEngine.claimAndExecuteBatch("worker-c4-1", snapshotProcessor);
        assertThat(secondTry.get(0).outcomeType()).isEqualTo(ExecutionOutcomeType.CHECKPOINTED_SNAPSHOT_READY);
        assertThat(jobRepository.findById(jobId).orElseThrow().status()).isEqualTo(IndexingJobStatus.SNAPSHOT_READY);
    }

    @Test
    void shouldCoalesceDuplicateJobWhileJobIsSnapshotReadyAndSweepOrphanWorkspacesSafely() throws Exception {
        RESOLVED_SHAS.put(repoId, SHA_V1);
        ARCHIVE_BY_SHA.put(SHA_V1, buildRepoTarGz(Map.of(
                "repo-root/Keep.java", "class Keep {}\n".getBytes(StandardCharsets.UTF_8)
        )));

        String dedupKey = "dedup-coalesce-" + repoId;
        UUID jobId = enqueueJob(projectId, repoId, 1L, "refs/heads/main", null, null, true, dedupKey);
        executionEngine.claimAndExecuteBatch("worker-c4-1", snapshotProcessor);
        IndexingJobRecord readyJob = jobRepository.findById(jobId).orElseThrow();
        assertThat(readyJob.status()).isEqualTo(IndexingJobStatus.SNAPSHOT_READY);

        // Duplicate enqueue for same active dedup key while SNAPSHOT_READY must coalesce (returns false)
        boolean inserted = Boolean.TRUE.equals(txTemplate.execute(status ->
                jobRepository.enqueueIfNotActiveInCurrentTx(new EnqueueJobCommand(
                        UUID.randomUUID(), projectId, repoId, 1L, "main", "refs/heads/main",
                        null, SHA_V1, CommitResolutionSource.GIT_SERVICE_REF, null,
                        "PUSH", UUID.randomUUID(), "corr-dup",
                        false, (short) 5, 5, dedupKey, IndexingJobStatus.QUEUED
                ))));
        assertThat(inserted).isFalse();

        // Create an abandoned workspace simulating a crash after extraction before commit
        UUID orphanJobId = UUID.randomUUID();
        Path orphanWs = stagingManager.allocateWorkspace(orphanJobId, 99L);
        Files.writeString(orphanWs.resolve("partial.bin"), "leftover", StandardCharsets.UTF_8);

        Path protectedReadyWs = STAGING_TEMP_ROOT.resolve("job-" + jobId + "-fence-" + readyJob.fencingToken());
        assertThat(Files.exists(protectedReadyWs)).isTrue();
        assertThat(Files.exists(orphanWs)).isTrue();

        int swept = stagingManager.sweepAbandonedWorkspaces(true);
        assertThat(swept).isGreaterThanOrEqualTo(1);
        assertThat(Files.exists(orphanWs)).isFalse();
        assertThat(Files.exists(protectedReadyWs)).isTrue(); // Protected READY workspace preserved!
    }

    @Test
    void shouldAllowOnlyOneReplicaToClaimAndAcquireConcurrently() throws Exception {
        RESOLVED_SHAS.put(repoId, SHA_V1);
        ARCHIVE_BY_SHA.put(SHA_V1, buildRepoTarGz(Map.of(
                "repo-root/Concurrent.java", "class Concurrent {}\n".getBytes(StandardCharsets.UTF_8)
        )));
        UUID jobId = enqueueJob(projectId, repoId, 1L, "refs/heads/main", null, null, true, "dedup-conc-" + repoId);

        CountDownLatch startGate = new CountDownLatch(1);
        ExecutorService pool = Executors.newFixedThreadPool(2);
        try {
            Callable<List<JobExecutionReport>> r1 = () -> {
                startGate.await(5, TimeUnit.SECONDS);
                return executionEngine.claimAndExecuteBatch("replica-1", snapshotProcessor);
            };
            Callable<List<JobExecutionReport>> r2 = () -> {
                startGate.await(5, TimeUnit.SECONDS);
                return executionEngine.claimAndExecuteBatch("replica-2", snapshotProcessor);
            };
            Future<List<JobExecutionReport>> f1 = pool.submit(r1);
            Future<List<JobExecutionReport>> f2 = pool.submit(r2);
            startGate.countDown();

            List<JobExecutionReport> res1 = f1.get(15, TimeUnit.SECONDS);
            List<JobExecutionReport> res2 = f2.get(15, TimeUnit.SECONDS);
            assertThat(res1.size() + res2.size()).isEqualTo(1);
            assertThat(ARCHIVE_CALL_COUNT.get()).isEqualTo(1);
            assertThat(jobRepository.findById(jobId).orElseThrow().status()).isEqualTo(IndexingJobStatus.SNAPSHOT_READY);
        } finally {
            pool.shutdownNow();
        }
    }

    // -------------------------------------------------------------------------
    // Helpers & Mock Upstream HTTP Router
    // -------------------------------------------------------------------------

    private void seedActiveProjectAndRepository(long pid, UUID rid, long linkVersion) {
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
                UUID.randomUUID(), "corr-c4-it",
                forceFull, (short) 5, 5, dedupKey, IndexingJobStatus.QUEUED
        )));
        return jobId;
    }

    private UUID findJobAcquiredSnapshotId(UUID jobId) {
        return jdbcClient.sql("SELECT acquired_snapshot_id FROM context_indexing_jobs WHERE job_id = :jobId")
                .param("jobId", jobId)
                .query(UUID.class)
                .single();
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
            String status = PROJECT_STATUSES.getOrDefault(pid, "ACTIVE");
            sendJson(exchange, 200, "{\"projectId\":" + pid + ",\"status\":\"" + status + "\",\"lifecycleVersion\":1}", null);
            return;
        }

        if (path.matches("/internal/v1/projects/\\d+/repositories/active-versions")) {
            long pid = Long.parseLong(path.split("/")[4]);
            Map<UUID, Long> repos = ACTIVE_REPO_VERSIONS.getOrDefault(pid, Map.of());
            List<Map<String, Object>> list = new ArrayList<>();
            repos.forEach((rid, lv) -> list.add(Map.of("repositoryId", rid.toString(), "linkVersion", lv)));
            String json = MAPPER.writeValueAsString(Map.of("projectId", pid, "repositories", list));
            sendJson(exchange, 200, json, null);
            return;
        }

        if (path.matches("/internal/v1/repositories/[^/]+/ref")) {
            UUID rid = UUID.fromString(path.split("/")[4]);
            String sha = RESOLVED_SHAS.getOrDefault(rid, SHA_V1);
            long lv = REPO_LINK_VERSIONS.getOrDefault(rid, 1L);
            String json = "{\"repositoryId\":\"" + rid + "\",\"linkVersion\":" + lv
                    + ",\"ref\":\"refs/heads/main\",\"commitSha\":\"" + sha + "\",\"defaultBranch\":\"main\"}";
            sendJson(exchange, 200, json, lv);
            return;
        }

        if (path.matches("/internal/v1/repositories/[^/]+/archive")) {
            UUID rid = UUID.fromString(path.split("/")[4]);
            long lv = REPO_LINK_VERSIONS.getOrDefault(rid, 1L);
            ARCHIVE_REQUEST_QUERIES.add(query != null ? query : "");
            if (TRANSIENT_ARCHIVE_FAILURES_REMAINING.getAndUpdate(v -> Math.max(0, v - 1)) > 0) {
                int code = TRANSIENT_FAILURE_STATUS.get();
                if (code == 429) {
                    exchange.getResponseHeaders().set("Retry-After", "1");
                }
                sendJson(exchange, code, "{\"status\":" + code + ",\"detail\":\"Simulated transient failure\"}", null);
                return;
            }
            ARCHIVE_CALL_COUNT.incrementAndGet();
            Runnable hook = ON_ARCHIVE_STREAM_HOOK.getAndSet(null);
            if (hook != null) {
                hook.run();
            }
            String sha = query != null && query.startsWith("ref=") ? query.substring(4) : SHA_V1;
            byte[] tarGz = ARCHIVE_BY_SHA.getOrDefault(sha, ARCHIVE_BY_SHA.values().stream().findFirst().orElse(new byte[0]));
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

        sendJson(exchange, 404, "{\"status\":404,\"detail\":\"Unhandled test route: " + path + "\"}", null);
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
