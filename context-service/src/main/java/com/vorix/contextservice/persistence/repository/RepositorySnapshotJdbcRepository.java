package com.vorix.contextservice.persistence.repository;

import com.vorix.contextservice.domain.enums.CommitResolutionSource;
import com.vorix.contextservice.domain.enums.FileTier;
import com.vorix.contextservice.domain.enums.JobFenceResult;
import com.vorix.contextservice.domain.validation.SafeProjectIdValidator;
import com.vorix.contextservice.job.JobLeaseLostException;
import com.vorix.contextservice.snapshot.model.RepositorySnapshotRecord;
import com.vorix.contextservice.snapshot.model.SnapshotAcquisitionStatus;
import com.vorix.contextservice.snapshot.model.SnapshotAcquisitionStrategy;
import com.vorix.contextservice.snapshot.model.SnapshotFileManifestEntry;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.stereotype.Repository;
import org.springframework.transaction.PlatformTransactionManager;
import org.springframework.transaction.TransactionDefinition;
import org.springframework.transaction.support.TransactionTemplate;

import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Timestamp;
import java.time.Instant;
import java.util.HashSet;
import java.util.List;
import java.util.Optional;
import java.util.Set;
import java.util.UUID;

/**
 * JDBC persistence for V4 context_repository_snapshots and context_repository_snapshot_files,
 * enforcing fenced atomic commit alongside context_indexing_jobs SNAPSHOT_READY checkpointing.
 */
@Repository
public class RepositorySnapshotJdbcRepository {

    private final JdbcClient jdbcClient;
    private final IndexingJobJdbcRepository jobRepository;
    private final TransactionTemplate requiresNewTx;

    public RepositorySnapshotJdbcRepository(
            JdbcClient jdbcClient,
            IndexingJobJdbcRepository jobRepository,
            PlatformTransactionManager transactionManager
    ) {
        this.jdbcClient = jdbcClient;
        this.jobRepository = jobRepository;
        this.requiresNewTx = new TransactionTemplate(transactionManager);
        this.requiresNewTx.setPropagationBehavior(TransactionDefinition.PROPAGATION_REQUIRES_NEW);
    }

    public void insertAcquiringSnapshot(
            UUID snapshotId,
            long projectId,
            UUID repositoryId,
            long linkVersion,
            String requestedRef,
            String resolvedCommitSha,
            String baseCommitSha,
            CommitResolutionSource resolutionSource,
            UUID jobId,
            long fencingToken,
            SnapshotAcquisitionStrategy strategy,
            String stagingWorkspaceName
    ) {
        SafeProjectIdValidator.requireValid(projectId);
        requiresNewTx.executeWithoutResult(status -> jdbcClient.sql("""
                        INSERT INTO context_repository_snapshots (
                            snapshot_id, project_id, repository_id, link_version,
                            requested_ref, resolved_commit_sha, base_commit_sha, commit_resolution_source,
                            job_id, fencing_token, acquisition_status, acquisition_strategy,
                            staging_workspace_name, created_at, updated_at
                        )
                        VALUES (
                            :snapshotId, :projectId, :repositoryId, :linkVersion,
                            :requestedRef, :resolvedCommitSha, :baseCommitSha, :resolutionSource,
                            :jobId, :fencingToken, 'ACQUIRING', :strategy,
                            :workspaceName, clock_timestamp(), clock_timestamp()
                        )
                        """)
                .param("snapshotId", snapshotId)
                .param("projectId", projectId)
                .param("repositoryId", repositoryId)
                .param("linkVersion", linkVersion)
                .param("requestedRef", requestedRef)
                .param("resolvedCommitSha", resolvedCommitSha)
                .param("baseCommitSha", baseCommitSha)
                .param("resolutionSource", resolutionSource.name())
                .param("jobId", jobId)
                .param("fencingToken", fencingToken)
                .param("strategy", strategy.name())
                .param("workspaceName", stagingWorkspaceName)
                .update());
    }

    /**
     * Atomically verifies active job lease + project/repository lifecycle eligibility, persists
     * snapshot READY status + deterministic file manifest, and checkpoints the job into SNAPSHOT_READY.
     * Throws JobLeaseLostException (rolling back everything) if the worker lost ownership or lifecycle was revoked.
     */
    public void commitReadySnapshotAndCheckpointJobFenced(
            UUID snapshotId,
            long projectId,
            UUID jobId,
            long fencingToken,
            String workerInstanceId,
            String resolvedCommitSha,
            CommitResolutionSource resolutionSource,
            String archiveSha256,
            String manifestSha256,
            long compressedBytes,
            long totalExtractedBytes,
            int fileCount,
            int indexableFileCount,
            int skippedEntryCount,
            long ttlSeconds,
            List<SnapshotFileManifestEntry> manifestEntries
    ) {
        requiresNewTx.executeWithoutResult(status -> {
            // 1. Atomic fenced checkpoint of job -> SNAPSHOT_READY (locks job row & verifies lease + lifecycle)
            JobFenceResult fenceResult = jobRepository.markSnapshotReadyFencedInCurrentTx(
                    jobId, fencingToken, workerInstanceId, snapshotId, resolvedCommitSha, resolutionSource);
            if (fenceResult != JobFenceResult.TRANSITIONED) {
                throw new JobLeaseLostException(
                        jobId, fencingToken,
                        "Stale or revoked job lease rejected while committing snapshot " + snapshotId
                );
            }

            // 2. Mark snapshot READY with integrity hashes and TTL
            int updated = jdbcClient.sql("""
                            UPDATE context_repository_snapshots
                            SET acquisition_status = 'READY',
                                archive_sha256 = :archiveSha256,
                                manifest_sha256 = :manifestSha256,
                                compressed_bytes = :compressedBytes,
                                total_extracted_bytes = :totalExtractedBytes,
                                file_count = :fileCount,
                                indexable_file_count = :indexableFileCount,
                                skipped_entry_count = :skippedEntryCount,
                                acquired_at = clock_timestamp(),
                                expires_at = clock_timestamp()
                                             + make_interval(secs => CAST(:ttlSeconds AS DOUBLE PRECISION)),
                                updated_at = clock_timestamp()
                            WHERE snapshot_id = :snapshotId
                              AND job_id = :jobId
                              AND fencing_token = :fencingToken
                              AND acquisition_status = 'ACQUIRING'
                            """)
                    .param("archiveSha256", archiveSha256)
                    .param("manifestSha256", manifestSha256)
                    .param("compressedBytes", compressedBytes)
                    .param("totalExtractedBytes", totalExtractedBytes)
                    .param("fileCount", fileCount)
                    .param("indexableFileCount", indexableFileCount)
                    .param("skippedEntryCount", skippedEntryCount)
                    .param("ttlSeconds", Math.max(60L, ttlSeconds))
                    .param("snapshotId", snapshotId)
                    .param("jobId", jobId)
                    .param("fencingToken", fencingToken)
                    .update();

            if (updated != 1) {
                throw new JobLeaseLostException(
                        jobId, fencingToken,
                        "Snapshot " + snapshotId + " was no longer ACQUIRING for fencingToken=" + fencingToken
                );
            }

            // 3. Persist deterministic manifest files
            for (SnapshotFileManifestEntry entry : manifestEntries) {
                jdbcClient.sql("""
                                INSERT INTO context_repository_snapshot_files (
                                    snapshot_id, project_id, relative_path, file_size_bytes,
                                    raw_file_sha256, git_blob_sha, change_type, previous_path,
                                    file_tier, detected_language, skip_reason,
                                    regular_file, git_lfs_pointer, git_submodule, hidden_file, staged_on_disk
                                )
                                VALUES (
                                    :snapshotId, :projectId, :relativePath, :fileSizeBytes,
                                    :rawFileSha256, :gitBlobSha, :changeType, :previousPath,
                                    :fileTier, :detectedLanguage, :skipReason,
                                    :regularFile, :gitLfsPointer, :gitSubmodule, :hiddenFile, :stagedOnDisk
                                )
                                """)
                        .param("snapshotId", snapshotId)
                        .param("projectId", projectId)
                        .param("relativePath", entry.relativePath())
                        .param("fileSizeBytes", entry.fileSizeBytes())
                        .param("rawFileSha256", entry.rawFileSha256())
                        .param("gitBlobSha", entry.gitBlobSha())
                        .param("changeType", entry.changeType())
                        .param("previousPath", entry.previousPath())
                        .param("fileTier", entry.fileTier().name())
                        .param("detectedLanguage", entry.detectedLanguage())
                        .param("skipReason", entry.skipReason())
                        .param("regularFile", entry.regularFile())
                        .param("gitLfsPointer", entry.gitLfsPointer())
                        .param("gitSubmodule", entry.gitSubmodule())
                        .param("hiddenFile", entry.hiddenFile())
                        .param("stagedOnDisk", entry.stagedOnDisk())
                        .update();
            }
        });
    }

    /**
     * Records a REUSED_SNAPSHOT metadata link pointing to an already-verified READY snapshot
     * and checkpoints the job into SNAPSHOT_READY in a single fenced transaction.
     * Re-verifies with FOR SHARE that the canonical source snapshot is still READY and non-expired
     * to prevent concurrent invalidation/expiry races (AUDIT-05).
     * Returns empty if the source snapshot was invalidated/expired concurrently so caller can re-acquire.
     */
    public Optional<UUID> checkpointReusedSnapshotFenced(
            RepositorySnapshotRecord reusedSource,
            UUID jobId,
            long fencingToken,
            String workerInstanceId,
            String requestedRef,
            CommitResolutionSource resolutionSource
    ) {
        UUID reuseRecordId = UUID.randomUUID();
        Boolean committed = requiresNewTx.execute(status -> {
            List<Integer> stillValid = jdbcClient.sql("""
                            SELECT 1
                            FROM context_repository_snapshots
                            WHERE snapshot_id = :sourceId
                              AND acquisition_status = 'READY'
                              AND (expires_at IS NULL OR expires_at > clock_timestamp())
                            FOR SHARE
                            """)
                    .param("sourceId", reusedSource.snapshotId())
                    .query(Integer.class)
                    .list();
            if (stillValid.isEmpty()) {
                return Boolean.FALSE;
            }

            jdbcClient.sql("""
                            INSERT INTO context_repository_snapshots (
                                snapshot_id, project_id, repository_id, link_version,
                                requested_ref, resolved_commit_sha, base_commit_sha, commit_resolution_source,
                                job_id, fencing_token, acquisition_status, acquisition_strategy,
                                reused_from_snapshot_id, staging_workspace_name,
                                archive_sha256, manifest_sha256,
                                compressed_bytes, total_extracted_bytes,
                                file_count, indexable_file_count, skipped_entry_count,
                                acquired_at, expires_at, created_at, updated_at
                            )
                            VALUES (
                                :snapshotId, :projectId, :repositoryId, :linkVersion,
                                :requestedRef, :resolvedCommitSha, :baseCommitSha, :resolutionSource,
                                :jobId, :fencingToken, 'READY', 'REUSED_SNAPSHOT',
                                :reusedFromId, :workspaceName,
                                :archiveSha256, :manifestSha256,
                                :compressedBytes, :totalExtractedBytes,
                                :fileCount, :indexableFileCount, :skippedEntryCount,
                                clock_timestamp(), :expiresAt, clock_timestamp(), clock_timestamp()
                            )
                            """)
                    .param("snapshotId", reuseRecordId)
                    .param("projectId", reusedSource.projectId())
                    .param("repositoryId", reusedSource.repositoryId())
                    .param("linkVersion", reusedSource.linkVersion())
                    .param("requestedRef", requestedRef)
                    .param("resolvedCommitSha", reusedSource.resolvedCommitSha())
                    .param("baseCommitSha", reusedSource.baseCommitSha())
                    .param("resolutionSource", resolutionSource.name())
                    .param("jobId", jobId)
                    .param("fencingToken", fencingToken)
                    .param("reusedFromId", reusedSource.snapshotId())
                    .param("workspaceName", reusedSource.stagingWorkspaceName())
                    .param("archiveSha256", reusedSource.archiveSha256())
                    .param("manifestSha256", reusedSource.manifestSha256())
                    .param("compressedBytes", reusedSource.compressedBytes())
                    .param("totalExtractedBytes", reusedSource.totalExtractedBytes())
                    .param("fileCount", reusedSource.fileCount())
                    .param("indexableFileCount", reusedSource.indexableFileCount())
                    .param("skippedEntryCount", reusedSource.skippedEntryCount())
                    .param("expiresAt", reusedSource.expiresAt() != null ? Timestamp.from(reusedSource.expiresAt()) : null)
                    .update();

            // Point job's acquired_snapshot_id directly to the canonical verified source snapshot
            JobFenceResult fenceResult = jobRepository.markSnapshotReadyFencedInCurrentTx(
                    jobId, fencingToken, workerInstanceId,
                    reusedSource.snapshotId(), reusedSource.resolvedCommitSha(), resolutionSource);
            if (fenceResult != JobFenceResult.TRANSITIONED) {
                throw new JobLeaseLostException(
                        jobId, fencingToken,
                        "Stale or revoked job lease rejected while checkpointing reused snapshot"
                );
            }
            return Boolean.TRUE;
        });
        return Boolean.TRUE.equals(committed) ? Optional.of(reusedSource.snapshotId()) : Optional.empty();
    }

    public void updateAcquiringStrategy(UUID snapshotId, SnapshotAcquisitionStrategy strategy) {
        requiresNewTx.executeWithoutResult(status -> jdbcClient.sql("""
                        UPDATE context_repository_snapshots
                        SET acquisition_strategy = :strategy,
                            updated_at = clock_timestamp()
                        WHERE snapshot_id = :snapshotId
                          AND acquisition_status = 'ACQUIRING'
                        """)
                .param("strategy", strategy.name())
                .param("snapshotId", snapshotId)
                .update());
    }

    public void markSnapshotFailed(UUID snapshotId, String failureCode, String sanitizedDetail) {
        requiresNewTx.executeWithoutResult(status -> jdbcClient.sql("""
                        UPDATE context_repository_snapshots
                        SET acquisition_status = 'FAILED',
                            failure_code = :failureCode,
                            failure_detail = :detail,
                            updated_at = clock_timestamp()
                        WHERE snapshot_id = :snapshotId
                          AND acquisition_status = 'ACQUIRING'
                        """)
                .param("failureCode", failureCode)
                .param("detail", sanitizedDetail)
                .param("snapshotId", snapshotId)
                .update());
    }

    public void markSnapshotInvalidated(UUID snapshotId, String reasonCode, String sanitizedDetail) {
        requiresNewTx.executeWithoutResult(status -> jdbcClient.sql("""
                        UPDATE context_repository_snapshots
                        SET acquisition_status = 'INVALIDATED',
                            failure_code = :reasonCode,
                            failure_detail = :detail,
                            updated_at = clock_timestamp()
                        WHERE snapshot_id = :snapshotId
                          AND acquisition_status IN ('READY', 'ACQUIRING')
                        """)
                .param("reasonCode", reasonCode)
                .param("detail", sanitizedDetail)
                .param("snapshotId", snapshotId)
                .update());
    }

    public int invalidateSnapshotsForProjectInCurrentTx(long projectId, String reasonCode) {
        SafeProjectIdValidator.requireValid(projectId);
        return jdbcClient.sql("""
                        UPDATE context_repository_snapshots
                        SET acquisition_status = 'INVALIDATED',
                            failure_code = :reasonCode,
                            failure_detail = 'Invalidated due to project lifecycle change.',
                            updated_at = clock_timestamp()
                        WHERE project_id = :projectId
                          AND acquisition_status IN ('ACQUIRING', 'READY')
                        """)
                .param("reasonCode", reasonCode)
                .param("projectId", projectId)
                .update();
    }

    public int invalidateSnapshotsForRepositoryUpToVersionInCurrentTx(
            UUID repositoryId,
            long maxLinkVersion,
            String reasonCode
    ) {
        return jdbcClient.sql("""
                        UPDATE context_repository_snapshots
                        SET acquisition_status = 'INVALIDATED',
                            failure_code = :reasonCode,
                            failure_detail = 'Invalidated due to repository unlink or newer link version.',
                            updated_at = clock_timestamp()
                        WHERE repository_id = :repositoryId
                          AND link_version <= :maxLinkVersion
                          AND acquisition_status IN ('ACQUIRING', 'READY')
                        """)
                .param("reasonCode", reasonCode)
                .param("repositoryId", repositoryId)
                .param("maxLinkVersion", maxLinkVersion)
                .update();
    }

    public Optional<RepositorySnapshotRecord> findReusableReadySnapshot(
            long projectId,
            UUID repositoryId,
            long linkVersion,
            String resolvedCommitSha
    ) {
        SafeProjectIdValidator.requireValid(projectId);
        return jdbcClient.sql("""
                        SELECT *
                        FROM context_repository_snapshots
                        WHERE project_id = :projectId
                          AND repository_id = :repositoryId
                          AND link_version = :linkVersion
                          AND resolved_commit_sha = :sha
                          AND acquisition_status = 'READY'
                          AND acquisition_strategy <> 'REUSED_SNAPSHOT'
                          AND (expires_at IS NULL OR expires_at > clock_timestamp())
                        ORDER BY acquired_at DESC
                        LIMIT 1
                        """)
                .param("projectId", projectId)
                .param("repositoryId", repositoryId)
                .param("linkVersion", linkVersion)
                .param("sha", resolvedCommitSha)
                .query(RepositorySnapshotJdbcRepository::mapSnapshot)
                .optional();
    }

    public Optional<RepositorySnapshotRecord> findById(UUID snapshotId) {
        return jdbcClient.sql("SELECT * FROM context_repository_snapshots WHERE snapshot_id = :id")
                .param("id", snapshotId)
                .query(RepositorySnapshotJdbcRepository::mapSnapshot)
                .optional();
    }

    public List<RepositorySnapshotRecord> findByJobId(UUID jobId) {
        return jdbcClient.sql("""
                        SELECT * FROM context_repository_snapshots
                        WHERE job_id = :jobId
                        ORDER BY fencing_token DESC
                        """)
                .param("jobId", jobId)
                .query(RepositorySnapshotJdbcRepository::mapSnapshot)
                .list();
    }

    public List<SnapshotFileManifestEntry> findManifestFiles(UUID snapshotId) {
        return jdbcClient.sql("""
                        SELECT relative_path, file_size_bytes, raw_file_sha256, git_blob_sha,
                               change_type, previous_path, file_tier, detected_language, skip_reason,
                               regular_file, git_lfs_pointer, git_submodule, hidden_file, staged_on_disk
                        FROM context_repository_snapshot_files
                        WHERE snapshot_id = :snapshotId
                        ORDER BY relative_path ASC
                        """)
                .param("snapshotId", snapshotId)
                .query((rs, rowNum) -> new SnapshotFileManifestEntry(
                        rs.getString("relative_path"),
                        rs.getLong("file_size_bytes"),
                        rs.getString("raw_file_sha256"),
                        rs.getString("git_blob_sha"),
                        rs.getString("change_type"),
                        rs.getString("previous_path"),
                        FileTier.valueOf(rs.getString("file_tier")),
                        rs.getString("detected_language"),
                        rs.getString("skip_reason"),
                        rs.getBoolean("regular_file"),
                        rs.getBoolean("git_lfs_pointer"),
                        rs.getBoolean("git_submodule"),
                        rs.getBoolean("hidden_file"),
                        rs.getBoolean("staged_on_disk")
                ))
                .list();
    }

    /**
     * Returns workspace folder names that MUST NOT be deleted by abandoned-workspace sweeping (AUDIT-03):
     * 1. Valid non-expired READY snapshots.
     * 2. Snapshots referenced by any SNAPSHOT_READY job or active RUNNING job (protects C5 readers
     *    whose fencing_token advanced past the original acquisition fence, even if TTL approaches).
     * 3. ACQUIRING snapshots owned by an active RUNNING job with a non-expired lease.
     * 4. Active RUNNING jobs' current job-{jobId}-fence-{fencingToken} workspaces.
     */
    public Set<String> findProtectedWorkspaceNames() {
        List<String> active = jdbcClient.sql("""
                        SELECT DISTINCT staging_workspace_name
                        FROM context_repository_snapshots
                        WHERE staging_workspace_name IS NOT NULL
                          AND acquisition_status = 'READY'
                          AND (expires_at IS NULL OR expires_at > clock_timestamp())
                        UNION
                        SELECT DISTINCT s.staging_workspace_name
                        FROM context_repository_snapshots s
                        JOIN context_indexing_jobs j ON j.acquired_snapshot_id = s.snapshot_id
                        WHERE s.staging_workspace_name IS NOT NULL
                          AND (
                              j.status = 'SNAPSHOT_READY'
                              OR (j.status = 'RUNNING'
                                  AND j.lease_expires_at IS NOT NULL
                                  AND j.lease_expires_at > clock_timestamp())
                          )
                        UNION
                        SELECT DISTINCT s.staging_workspace_name
                        FROM context_repository_snapshots s
                        JOIN context_indexing_jobs j
                          ON j.job_id = s.job_id AND j.fencing_token = s.fencing_token
                        WHERE s.staging_workspace_name IS NOT NULL
                          AND s.acquisition_status = 'ACQUIRING'
                          AND j.status = 'RUNNING'
                          AND j.lease_expires_at IS NOT NULL
                          AND j.lease_expires_at > clock_timestamp()
                        UNION
                        SELECT 'job-' || job_id::text || '-fence-' || fencing_token::text
                        FROM context_indexing_jobs
                        WHERE status = 'RUNNING'
                          AND lease_expires_at IS NOT NULL
                          AND lease_expires_at > clock_timestamp()
                        """)
                .query(String.class)
                .list();
        return new HashSet<>(active);
    }

    private static RepositorySnapshotRecord mapSnapshot(ResultSet rs, int rowNum) throws SQLException {
        return new RepositorySnapshotRecord(
                rs.getObject("snapshot_id", UUID.class),
                rs.getLong("project_id"),
                rs.getObject("repository_id", UUID.class),
                rs.getLong("link_version"),
                rs.getString("requested_ref"),
                rs.getString("resolved_commit_sha"),
                rs.getString("base_commit_sha"),
                CommitResolutionSource.valueOf(rs.getString("commit_resolution_source")),
                rs.getObject("job_id", UUID.class),
                rs.getLong("fencing_token"),
                SnapshotAcquisitionStatus.valueOf(rs.getString("acquisition_status")),
                SnapshotAcquisitionStrategy.valueOf(rs.getString("acquisition_strategy")),
                rs.getObject("reused_from_snapshot_id", UUID.class),
                rs.getString("staging_workspace_name"),
                rs.getString("archive_sha256"),
                rs.getString("manifest_sha256"),
                rs.getLong("compressed_bytes"),
                rs.getLong("total_extracted_bytes"),
                rs.getInt("file_count"),
                rs.getInt("indexable_file_count"),
                rs.getInt("skipped_entry_count"),
                rs.getString("failure_code"),
                rs.getString("failure_detail"),
                toInstant(rs.getTimestamp("acquired_at")),
                toInstant(rs.getTimestamp("expires_at"))
        );
    }

    private static Instant toInstant(Timestamp ts) {
        return ts != null ? ts.toInstant() : null;
    }
}
