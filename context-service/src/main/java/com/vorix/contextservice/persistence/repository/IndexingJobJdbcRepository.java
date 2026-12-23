package com.vorix.contextservice.persistence.repository;

import com.vorix.contextservice.domain.enums.CommitResolutionSource;
import com.vorix.contextservice.domain.enums.IndexingJobStatus;
import com.vorix.contextservice.domain.enums.JobExecutionStage;
import com.vorix.contextservice.domain.enums.JobFenceResult;
import com.vorix.contextservice.domain.model.IndexingJobRecord;
import com.vorix.contextservice.domain.validation.SafeProjectIdValidator;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.stereotype.Repository;
import org.springframework.transaction.PlatformTransactionManager;
import org.springframework.transaction.TransactionDefinition;
import org.springframework.transaction.support.TransactionTemplate;

import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Timestamp;
import java.time.Instant;
import java.util.EnumMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.UUID;

/**
 * Production C3 PostgreSQL JDBC repository for distributed leased context indexing jobs.
 *
 * Uses native TIMESTAMPTZ clock_timestamp() exclusively (no JVM clock skew or session-timezone shift),
 * FOR UPDATE SKIP LOCKED atomic claiming, and monotonic fencing_token guards on every worker mutation.
 */
@Repository
public class IndexingJobJdbcRepository {

    public record JobErrorRecord(
            UUID errorId,
            UUID jobId,
            int attemptNumber,
            JobExecutionStage stage,
            String errorCode,
            boolean retryable,
            Integer retryAfterSeconds,
            String detail,
            Instant occurredAt
    ) {
    }

    public record EnqueueJobCommand(
            UUID jobId,
            long projectId,
            UUID repositoryId,
            long linkVersion,
            String defaultBranch,
            String refName,
            String baseCommitSha,
            String targetCommitSha,
            CommitResolutionSource commitResolutionSource,
            Long pullRequestNumber,
            String triggerType,
            UUID triggerEventId,
            String correlationId,
            boolean forceFull,
            short priority,
            int maxAttempts,
            String jobDedupKey,
            IndexingJobStatus initialStatus
    ) {
    }

    private final JdbcClient jdbcClient;
    private final TransactionTemplate requiresNewTx;

    public IndexingJobJdbcRepository(JdbcClient jdbcClient, PlatformTransactionManager transactionManager) {
        this.jdbcClient = jdbcClient;
        this.requiresNewTx = new TransactionTemplate(transactionManager);
        this.requiresNewTx.setPropagationBehavior(TransactionDefinition.PROPAGATION_REQUIRES_NEW);
    }

    /**
     * Participates in caller's active transaction (e.g., DualIdempotencyExecutor) so inbox and job
     * creation commit atomically. Active duplicate targets coalesce via uk_context_job_active_dedup.
     */
    public boolean enqueueIfNotActiveInCurrentTx(EnqueueJobCommand cmd) {
        SafeProjectIdValidator.requireValid(cmd.projectId());
        int inserted = jdbcClient.sql("""
                        INSERT INTO context_indexing_jobs (
                            job_id, project_id, repository_id, link_version, default_branch,
                            ref_name, base_commit_sha, target_commit_sha, commit_resolution_source,
                            pull_request_number, trigger_type, trigger_event_id, correlation_id,
                            force_full, priority, max_attempts, job_dedup_key, status,
                            next_run_at, created_at, updated_at
                        )
                        VALUES (
                            :jobId, :projectId, :repositoryId, :linkVersion, :defaultBranch,
                            :refName, :baseCommitSha, :targetCommitSha, :commitResolutionSource,
                            :pullRequestNumber, :triggerType, :triggerEventId, :correlationId,
                            :forceFull, :priority, :maxAttempts, :jobDedupKey, :status,
                            clock_timestamp(),
                            clock_timestamp(),
                            clock_timestamp()
                        )
                        ON CONFLICT (job_dedup_key)
                        WHERE status IN ('DEFERRED_AWAITING_LINK', 'QUEUED', 'RUNNING', 'RETRY_WAIT', 'SNAPSHOT_READY')
                        DO NOTHING
                        """)
                .param("jobId", cmd.jobId())
                .param("projectId", cmd.projectId())
                .param("repositoryId", cmd.repositoryId())
                .param("linkVersion", cmd.linkVersion())
                .param("defaultBranch", cmd.defaultBranch())
                .param("refName", cmd.refName())
                .param("baseCommitSha", cmd.baseCommitSha())
                .param("targetCommitSha", cmd.targetCommitSha())
                .param("commitResolutionSource", cmd.commitResolutionSource() != null ? cmd.commitResolutionSource().name() : null)
                .param("pullRequestNumber", cmd.pullRequestNumber())
                .param("triggerType", cmd.triggerType())
                .param("triggerEventId", cmd.triggerEventId())
                .param("correlationId", cmd.correlationId())
                .param("forceFull", cmd.forceFull())
                .param("priority", cmd.priority())
                .param("maxAttempts", cmd.maxAttempts())
                .param("jobDedupKey", cmd.jobDedupKey())
                .param("status", cmd.initialStatus().name())
                .update();
        return inserted == 1;
    }

    /**
     * Atomically claims eligible QUEUED / RETRY_WAIT jobs using FOR UPDATE SKIP LOCKED,
     * excluding tombstoned/archived projects and unlinked/superseded-linkVersion repositories.
     */
    public List<IndexingJobRecord> claimNextDueJobs(String instanceId, long leaseSeconds, int batchSize) {
        return requiresNewTx.execute(status -> jdbcClient.sql("""
                        WITH due AS (
                            SELECT j.job_id
                            FROM context_indexing_jobs j
                            WHERE j.status IN ('QUEUED', 'RETRY_WAIT')
                              AND j.next_run_at <= clock_timestamp()
                              AND j.attempt_count < j.max_attempts
                              AND NOT EXISTS (
                                  SELECT 1
                                  FROM context_project_lifecycle_state p
                                  WHERE p.project_id = j.project_id
                                    AND p.status IN ('SOFT_DELETED', 'HARD_DELETED', 'ARCHIVED')
                              )
                              AND NOT EXISTS (
                                  SELECT 1
                                  FROM context_repository_state r
                                  WHERE r.repository_id = j.repository_id
                                    AND (
                                        r.status = 'UNLINKED'
                                        OR r.highest_seen_link_version <> j.link_version
                                        OR r.current_project_id IS DISTINCT FROM j.project_id
                                    )
                              )
                            ORDER BY j.priority ASC, j.next_run_at ASC, j.created_at ASC, j.job_id ASC
                            LIMIT :batchSize
                            FOR UPDATE SKIP LOCKED
                        )
                        UPDATE context_indexing_jobs j
                        SET status = 'RUNNING',
                            attempt_count = j.attempt_count + 1,
                            fencing_token = j.fencing_token + 1,
                            locked_by = :instanceId,
                            locked_at = clock_timestamp(),
                            lease_expires_at = clock_timestamp()
                                               + make_interval(secs => CAST(:leaseSeconds AS DOUBLE PRECISION)),
                            updated_at = clock_timestamp()
                        FROM due
                        WHERE j.job_id = due.job_id
                        RETURNING j.job_id, j.project_id, j.repository_id, j.link_version, j.default_branch,
                                  j.ref_name, j.base_commit_sha, j.target_commit_sha, j.commit_resolution_source,
                                  j.pull_request_number, j.trigger_type, j.trigger_event_id, j.correlation_id,
                                  j.force_full, j.priority, j.job_dedup_key, j.active_generation_id,
                                  j.status, j.attempt_count, j.max_attempts, j.fencing_token,
                                  j.locked_by, j.locked_at, j.lease_expires_at, j.next_run_at,
                                  j.acquired_snapshot_id, j.checkpoint_stage
                        """)
                .param("instanceId", instanceId)
                .param("leaseSeconds", leaseSeconds)
                .param("batchSize", batchSize)
                .query(IndexingJobJdbcRepository::mapJobRow)
                .list());
    }

    /**
     * Atomically claims eligible SNAPSHOT_READY jobs for downstream C5+ resumption using
     * FOR UPDATE SKIP LOCKED (AUDIT-02). Preserves acquired_snapshot_id, advances fencing_token,
     * and excludes archived/deleted projects and unlinked/superseded-linkVersion repositories.
     */
    public List<IndexingJobRecord> claimNextSnapshotReadyJobs(String instanceId, long leaseSeconds, int batchSize) {
        return requiresNewTx.execute(status -> jdbcClient.sql("""
                        WITH due AS (
                            SELECT j.job_id
                            FROM context_indexing_jobs j
                            WHERE j.status = 'SNAPSHOT_READY'
                              AND j.acquired_snapshot_id IS NOT NULL
                              AND j.next_run_at <= clock_timestamp()
                              AND j.attempt_count < j.max_attempts
                              AND NOT EXISTS (
                                  SELECT 1
                                  FROM context_project_lifecycle_state p
                                  WHERE p.project_id = j.project_id
                                    AND p.status IN ('SOFT_DELETED', 'HARD_DELETED', 'ARCHIVED')
                              )
                              AND NOT EXISTS (
                                  SELECT 1
                                  FROM context_repository_state r
                                  WHERE r.repository_id = j.repository_id
                                    AND (
                                        r.status = 'UNLINKED'
                                        OR r.highest_seen_link_version <> j.link_version
                                        OR r.current_project_id IS DISTINCT FROM j.project_id
                                    )
                              )
                            ORDER BY j.priority ASC, j.checkpoint_updated_at ASC NULLS LAST, j.created_at ASC, j.job_id ASC
                            LIMIT :batchSize
                            FOR UPDATE SKIP LOCKED
                        )
                        UPDATE context_indexing_jobs j
                        SET status = 'RUNNING',
                            fencing_token = j.fencing_token + 1,
                            locked_by = :instanceId,
                            locked_at = clock_timestamp(),
                            lease_expires_at = clock_timestamp()
                                               + make_interval(secs => CAST(:leaseSeconds AS DOUBLE PRECISION)),
                            updated_at = clock_timestamp()
                        FROM due
                        WHERE j.job_id = due.job_id
                        RETURNING j.job_id, j.project_id, j.repository_id, j.link_version, j.default_branch,
                                  j.ref_name, j.base_commit_sha, j.target_commit_sha, j.commit_resolution_source,
                                  j.pull_request_number, j.trigger_type, j.trigger_event_id, j.correlation_id,
                                  j.force_full, j.priority, j.job_dedup_key, j.active_generation_id,
                                  j.status, j.attempt_count, j.max_attempts, j.fencing_token,
                                  j.locked_by, j.locked_at, j.lease_expires_at, j.next_run_at,
                                  j.acquired_snapshot_id, j.checkpoint_stage
                        """)
                .param("instanceId", instanceId)
                .param("leaseSeconds", leaseSeconds)
                .param("batchSize", batchSize)
                .query(IndexingJobJdbcRepository::mapJobRow)
                .list());
    }

    /**
     * Fenced fallback for a resumed SNAPSHOT_READY job whose staged snapshot expired or became
     * inaccessible before downstream processing completed (AUDIT-02 / AUDIT-06): clears the
     * stale acquired_snapshot_id and transitions RUNNING -> QUEUED so a worker re-acquires cleanly.
     */
    public JobFenceResult requeueForReacquisitionFenced(
            UUID jobId,
            long fencingToken,
            String instanceId,
            String reasonCode,
            String sanitizedDetail
    ) {
        return requiresNewTx.execute(status -> {
            int updated = jdbcClient.sql("""
                            UPDATE context_indexing_jobs j
                            SET status = 'QUEUED',
                                acquired_snapshot_id = NULL,
                                checkpoint_stage = 'PENDING',
                                checkpoint_updated_at = clock_timestamp(),
                                locked_by = NULL,
                                lease_expires_at = NULL,
                                next_run_at = clock_timestamp(),
                                last_error_code = :reasonCode,
                                last_error_detail = :detail,
                                updated_at = clock_timestamp()
                            WHERE j.job_id = :jobId
                              AND j.status = 'RUNNING'
                              AND j.fencing_token = :fencingToken
                              AND j.locked_by = :instanceId
                              AND j.lease_expires_at IS NOT NULL
                              AND j.lease_expires_at > clock_timestamp()
                              AND NOT EXISTS (
                                  SELECT 1
                                  FROM context_project_lifecycle_state p
                                  WHERE p.project_id = j.project_id
                                    AND p.status IN ('SOFT_DELETED', 'HARD_DELETED', 'ARCHIVED')
                              )
                              AND NOT EXISTS (
                                  SELECT 1
                                  FROM context_repository_state r
                                  WHERE r.repository_id = j.repository_id
                                    AND (
                                        r.status = 'UNLINKED'
                                        OR r.highest_seen_link_version <> j.link_version
                                        OR r.current_project_id IS DISTINCT FROM j.project_id
                                    )
                              )
                            """)
                    .param("reasonCode", reasonCode)
                    .param("detail", sanitizedDetail)
                    .param("jobId", jobId)
                    .param("fencingToken", fencingToken)
                    .param("instanceId", instanceId)
                    .update();
            if (updated == 1) {
                return JobFenceResult.TRANSITIONED;
            }
            return resolveZeroRowResult(jobId, fencingToken, IndexingJobStatus.QUEUED);
        });
    }

    public boolean hasActiveLease(UUID jobId, long fencingToken, String instanceId) {
        Boolean owned = jdbcClient.sql("""
                        SELECT EXISTS (
                            SELECT 1
                            FROM context_indexing_jobs j
                            WHERE j.job_id = :jobId
                              AND j.status = 'RUNNING'
                              AND j.fencing_token = :fencingToken
                              AND j.locked_by = :instanceId
                              AND j.lease_expires_at IS NOT NULL
                              AND j.lease_expires_at > clock_timestamp()
                              AND NOT EXISTS (
                                  SELECT 1
                                  FROM context_project_lifecycle_state p
                                  WHERE p.project_id = j.project_id
                                    AND p.status IN ('SOFT_DELETED', 'HARD_DELETED', 'ARCHIVED')
                              )
                              AND NOT EXISTS (
                                  SELECT 1
                                  FROM context_repository_state r
                                  WHERE r.repository_id = j.repository_id
                                    AND (
                                        r.status = 'UNLINKED'
                                        OR r.highest_seen_link_version <> j.link_version
                                        OR r.current_project_id IS DISTINCT FROM j.project_id
                                    )
                              )
                        )
                        """)
                .param("jobId", jobId)
                .param("fencingToken", fencingToken)
                .param("instanceId", instanceId)
                .query(Boolean.class)
                .single();
        return Boolean.TRUE.equals(owned);
    }

    /**
     * Verifies inside the caller's active transaction that this worker holds the active lease
     * (or just completed the job with the exact fencingToken) and that project/repository lifecycle
     * eligibility still holds. Uses FOR SHARE to prevent concurrent lifecycle cancellation races
     * before an outbox row commits.
     */
    public boolean verifyOwnedOrJustCompletedInCurrentTx(UUID jobId, long fencingToken, String instanceId) {
        List<Integer> found = jdbcClient.sql("""
                        SELECT 1
                        FROM context_indexing_jobs j
                        WHERE j.job_id = :jobId
                          AND j.fencing_token = :fencingToken
                          AND (
                              (j.status = 'RUNNING'
                               AND j.locked_by = :instanceId
                               AND j.lease_expires_at IS NOT NULL
                               AND j.lease_expires_at > clock_timestamp())
                              OR j.status = 'COMPLETED'
                          )
                          AND NOT EXISTS (
                              SELECT 1
                              FROM context_project_lifecycle_state p
                              WHERE p.project_id = j.project_id
                                AND p.status IN ('SOFT_DELETED', 'HARD_DELETED', 'ARCHIVED')
                          )
                          AND NOT EXISTS (
                              SELECT 1
                              FROM context_repository_state r
                              WHERE r.repository_id = j.repository_id
                                AND (
                                    r.status = 'UNLINKED'
                                    OR r.highest_seen_link_version <> j.link_version
                                    OR r.current_project_id IS DISTINCT FROM j.project_id
                                )
                          )
                        FOR SHARE
                        """)
                .param("jobId", jobId)
                .param("fencingToken", fencingToken)
                .param("instanceId", instanceId)
                .query(Integer.class)
                .list();
        return !found.isEmpty();
    }

    public JobFenceResult renewLeaseFenced(UUID jobId, long fencingToken, String instanceId, long leaseSeconds) {
        return requiresNewTx.execute(status -> {
            int updated = jdbcClient.sql("""
                            UPDATE context_indexing_jobs j
                            SET lease_expires_at = clock_timestamp()
                                                   + make_interval(secs => CAST(:leaseSeconds AS DOUBLE PRECISION)),
                                updated_at = clock_timestamp()
                            WHERE j.job_id = :jobId
                              AND j.status = 'RUNNING'
                              AND j.fencing_token = :fencingToken
                              AND j.locked_by = :instanceId
                              AND j.lease_expires_at IS NOT NULL
                              AND j.lease_expires_at > clock_timestamp()
                              AND NOT EXISTS (
                                  SELECT 1
                                  FROM context_project_lifecycle_state p
                                  WHERE p.project_id = j.project_id
                                    AND p.status IN ('SOFT_DELETED', 'HARD_DELETED', 'ARCHIVED')
                              )
                              AND NOT EXISTS (
                                  SELECT 1
                                  FROM context_repository_state r
                                  WHERE r.repository_id = j.repository_id
                                    AND (
                                        r.status = 'UNLINKED'
                                        OR r.highest_seen_link_version <> j.link_version
                                        OR r.current_project_id IS DISTINCT FROM j.project_id
                                    )
                              )
                            """)
                    .param("leaseSeconds", leaseSeconds)
                    .param("jobId", jobId)
                    .param("fencingToken", fencingToken)
                    .param("instanceId", instanceId)
                    .update();
            return updated == 1 ? JobFenceResult.TRANSITIONED : JobFenceResult.STALE_FENCING_TOKEN_OR_LEASE_LOST;
        });
    }

    /**
     * Participates in caller's transaction so fenced job completion and optional transactional outbox
     * insertion commit or roll back together atomically.
     */
    public JobFenceResult markCompletedFencedInCurrentTx(UUID jobId, long fencingToken, String instanceId) {
        int updated = jdbcClient.sql("""
                        UPDATE context_indexing_jobs j
                        SET status = 'COMPLETED',
                            locked_by = NULL,
                            lease_expires_at = NULL,
                            last_error_code = NULL,
                            last_error_detail = NULL,
                            completed_at = clock_timestamp(),
                            updated_at = clock_timestamp()
                        WHERE j.job_id = :jobId
                          AND j.status = 'RUNNING'
                          AND j.fencing_token = :fencingToken
                          AND j.locked_by = :instanceId
                          AND j.lease_expires_at IS NOT NULL
                          AND j.lease_expires_at > clock_timestamp()
                          AND NOT EXISTS (
                              SELECT 1
                              FROM context_project_lifecycle_state p
                              WHERE p.project_id = j.project_id
                                AND p.status IN ('SOFT_DELETED', 'HARD_DELETED', 'ARCHIVED')
                          )
                          AND NOT EXISTS (
                              SELECT 1
                              FROM context_repository_state r
                              WHERE r.repository_id = j.repository_id
                                AND (
                                    r.status = 'UNLINKED'
                                    OR r.highest_seen_link_version <> j.link_version
                                    OR r.current_project_id IS DISTINCT FROM j.project_id
                                )
                          )
                        """)
                .param("jobId", jobId)
                .param("fencingToken", fencingToken)
                .param("instanceId", instanceId)
                .update();
        if (updated == 1) {
            return JobFenceResult.TRANSITIONED;
        }
        return resolveZeroRowResult(jobId, fencingToken, IndexingJobStatus.COMPLETED);
    }

    /**
     * Atomically checkpoints a RUNNING job into non-terminal SNAPSHOT_READY inside the caller's
     * active transaction alongside snapshot metadata persistence (C4). Does NOT set completed_at.
     */
    public JobFenceResult markSnapshotReadyFencedInCurrentTx(
            UUID jobId,
            long fencingToken,
            String instanceId,
            UUID snapshotId,
            String resolvedCommitSha,
            CommitResolutionSource resolutionSource
    ) {
        int updated = jdbcClient.sql("""
                        UPDATE context_indexing_jobs j
                        SET status = 'SNAPSHOT_READY',
                            acquired_snapshot_id = :snapshotId,
                            target_commit_sha = :resolvedCommitSha,
                            commit_resolution_source = :resolutionSource,
                            checkpoint_stage = 'SNAPSHOT_ACQUIRED',
                            checkpoint_updated_at = clock_timestamp(),
                            locked_by = NULL,
                            lease_expires_at = NULL,
                            last_error_code = NULL,
                            last_error_detail = NULL,
                            updated_at = clock_timestamp()
                        WHERE j.job_id = :jobId
                          AND j.status = 'RUNNING'
                          AND j.fencing_token = :fencingToken
                          AND j.locked_by = :instanceId
                          AND j.lease_expires_at IS NOT NULL
                          AND j.lease_expires_at > clock_timestamp()
                          AND NOT EXISTS (
                              SELECT 1
                              FROM context_project_lifecycle_state p
                              WHERE p.project_id = j.project_id
                                AND p.status IN ('SOFT_DELETED', 'HARD_DELETED', 'ARCHIVED')
                          )
                          AND NOT EXISTS (
                              SELECT 1
                              FROM context_repository_state r
                              WHERE r.repository_id = j.repository_id
                                AND (
                                    r.status = 'UNLINKED'
                                    OR r.highest_seen_link_version <> j.link_version
                                    OR r.current_project_id IS DISTINCT FROM j.project_id
                                )
                          )
                        """)
                .param("snapshotId", snapshotId)
                .param("resolvedCommitSha", resolvedCommitSha)
                .param("resolutionSource", resolutionSource.name())
                .param("jobId", jobId)
                .param("fencingToken", fencingToken)
                .param("instanceId", instanceId)
                .update();
        if (updated == 1) {
            return JobFenceResult.TRANSITIONED;
        }
        return resolveZeroRowResult(jobId, fencingToken, IndexingJobStatus.SNAPSHOT_READY);
    }

    public JobFenceResult markCompletedFenced(UUID jobId, long fencingToken, String instanceId) {
        return requiresNewTx.execute(status -> markCompletedFencedInCurrentTx(jobId, fencingToken, instanceId));
    }

    public JobFenceResult scheduleRetryFenced(
            UUID jobId,
            long fencingToken,
            String instanceId,
            double delaySeconds,
            JobExecutionStage stage,
            int attemptNumber,
            String errorCode,
            Integer retryAfterSeconds,
            String sanitizedDetail
    ) {
        return requiresNewTx.execute(status -> {
            int updated = jdbcClient.sql("""
                            UPDATE context_indexing_jobs j
                            SET status = 'RETRY_WAIT',
                                locked_by = NULL,
                                lease_expires_at = NULL,
                                next_run_at = clock_timestamp()
                                              + make_interval(secs => CAST(:delaySeconds AS DOUBLE PRECISION)),
                                last_error_code = :errorCode,
                                last_error_detail = :detail,
                                updated_at = clock_timestamp()
                            WHERE j.job_id = :jobId
                              AND j.status = 'RUNNING'
                              AND j.fencing_token = :fencingToken
                              AND j.locked_by = :instanceId
                              AND j.lease_expires_at IS NOT NULL
                              AND j.lease_expires_at > clock_timestamp()
                              AND NOT EXISTS (
                                  SELECT 1
                                  FROM context_project_lifecycle_state p
                                  WHERE p.project_id = j.project_id
                                    AND p.status IN ('SOFT_DELETED', 'HARD_DELETED', 'ARCHIVED')
                              )
                              AND NOT EXISTS (
                                  SELECT 1
                                  FROM context_repository_state r
                                  WHERE r.repository_id = j.repository_id
                                    AND (
                                        r.status = 'UNLINKED'
                                        OR r.highest_seen_link_version <> j.link_version
                                        OR r.current_project_id IS DISTINCT FROM j.project_id
                                    )
                              )
                            """)
                    .param("delaySeconds", Math.max(0.0, delaySeconds))
                    .param("errorCode", errorCode)
                    .param("detail", sanitizedDetail)
                    .param("jobId", jobId)
                    .param("fencingToken", fencingToken)
                    .param("instanceId", instanceId)
                    .update();
            if (updated != 1) {
                return resolveZeroRowResult(jobId, fencingToken, IndexingJobStatus.RETRY_WAIT);
            }
            insertErrorRow(jobId, Math.max(1, attemptNumber), stage, errorCode, true, retryAfterSeconds, sanitizedDetail);
            return JobFenceResult.TRANSITIONED;
        });
    }

    public JobFenceResult markFailedFenced(
            UUID jobId,
            long fencingToken,
            String instanceId,
            JobExecutionStage stage,
            int attemptNumber,
            String errorCode,
            boolean retryableFlag,
            String sanitizedDetail
    ) {
        return requiresNewTx.execute(status -> {
            int updated = jdbcClient.sql("""
                            UPDATE context_indexing_jobs
                            SET status = 'FAILED',
                                locked_by = NULL,
                                lease_expires_at = NULL,
                                last_error_code = :errorCode,
                                last_error_detail = :detail,
                                completed_at = clock_timestamp(),
                                updated_at = clock_timestamp()
                            WHERE job_id = :jobId
                              AND status = 'RUNNING'
                              AND fencing_token = :fencingToken
                              AND locked_by = :instanceId
                              AND lease_expires_at IS NOT NULL
                              AND lease_expires_at > clock_timestamp()
                            """)
                    .param("errorCode", errorCode)
                    .param("detail", sanitizedDetail)
                    .param("jobId", jobId)
                    .param("fencingToken", fencingToken)
                    .param("instanceId", instanceId)
                    .update();
            if (updated != 1) {
                return resolveZeroRowResult(jobId, fencingToken, IndexingJobStatus.FAILED);
            }
            insertErrorRow(jobId, Math.max(1, attemptNumber), stage, errorCode, retryableFlag, null, sanitizedDetail);
            return JobFenceResult.TRANSITIONED;
        });
    }

    public JobFenceResult markCancelledFenced(
            UUID jobId,
            long fencingToken,
            String instanceId,
            String errorCode,
            String sanitizedDetail
    ) {
        return requiresNewTx.execute(status -> {
            int updated = jdbcClient.sql("""
                            UPDATE context_indexing_jobs
                            SET status = 'CANCELLED',
                                locked_by = NULL,
                                lease_expires_at = NULL,
                                last_error_code = :errorCode,
                                last_error_detail = :detail,
                                completed_at = clock_timestamp(),
                                updated_at = clock_timestamp()
                            WHERE job_id = :jobId
                              AND status = 'RUNNING'
                              AND fencing_token = :fencingToken
                              AND locked_by = :instanceId
                              AND lease_expires_at IS NOT NULL
                              AND lease_expires_at > clock_timestamp()
                            """)
                    .param("errorCode", errorCode)
                    .param("detail", sanitizedDetail)
                    .param("jobId", jobId)
                    .param("fencingToken", fencingToken)
                    .param("instanceId", instanceId)
                    .update();
            if (updated != 1) {
                return resolveZeroRowResult(jobId, fencingToken, IndexingJobStatus.CANCELLED);
            }
            return JobFenceResult.TRANSITIONED;
        });
    }

    public List<UUID> recoverExpiredRunningToRetry(double backoffSeconds, int batchSize) {
        return requiresNewTx.execute(status -> {
            List<RecoveredRow> recovered = jdbcClient.sql("""
                            WITH expired AS (
                                SELECT job_id
                                FROM context_indexing_jobs
                                WHERE status = 'RUNNING'
                                  AND lease_expires_at IS NOT NULL
                                  AND lease_expires_at <= clock_timestamp()
                                  AND attempt_count < max_attempts
                                ORDER BY lease_expires_at ASC
                                LIMIT :batchSize
                                FOR UPDATE SKIP LOCKED
                            )
                            UPDATE context_indexing_jobs j
                            SET status = 'RETRY_WAIT',
                                fencing_token = j.fencing_token + 1,
                                locked_by = NULL,
                                lease_expires_at = NULL,
                                next_run_at = clock_timestamp()
                                              + make_interval(secs => CAST(:backoffSeconds AS DOUBLE PRECISION)),
                                last_error_code = 'LEASE_EXPIRED',
                                last_error_detail = 'Worker lease expired; recovered for retry.',
                                updated_at = clock_timestamp()
                            FROM expired
                            WHERE j.job_id = expired.job_id
                            RETURNING j.job_id, j.attempt_count
                            """)
                    .param("backoffSeconds", Math.max(0.0, backoffSeconds))
                    .param("batchSize", batchSize)
                    .query((rs, rowNum) -> new RecoveredRow(rs.getObject("job_id", UUID.class), rs.getInt("attempt_count")))
                    .list();

            for (RecoveredRow row : recovered) {
                insertErrorRow(row.jobId(), Math.max(1, row.attemptCount()), JobExecutionStage.AUTHORITY_CHECK,
                        "LEASE_EXPIRED", true, null, "Worker lease expired; recovered for retry.");
            }
            return recovered.stream().map(RecoveredRow::jobId).toList();
        });
    }

    public List<UUID> exhaustExpiredRunningToFailed(int batchSize) {
        return requiresNewTx.execute(status -> {
            List<RecoveredRow> exhausted = jdbcClient.sql("""
                            WITH expired AS (
                                SELECT job_id
                                FROM context_indexing_jobs
                                WHERE status = 'RUNNING'
                                  AND lease_expires_at IS NOT NULL
                                  AND lease_expires_at <= clock_timestamp()
                                  AND attempt_count >= max_attempts
                                ORDER BY lease_expires_at ASC
                                LIMIT :batchSize
                                FOR UPDATE SKIP LOCKED
                            )
                            UPDATE context_indexing_jobs j
                            SET status = 'FAILED',
                                fencing_token = j.fencing_token + 1,
                                locked_by = NULL,
                                lease_expires_at = NULL,
                                last_error_code = 'LEASE_EXPIRED_MAX_ATTEMPTS',
                                last_error_detail = 'Worker lease expired and max attempts exhausted.',
                                completed_at = clock_timestamp(),
                                updated_at = clock_timestamp()
                            FROM expired
                            WHERE j.job_id = expired.job_id
                            RETURNING j.job_id, j.attempt_count
                            """)
                    .param("batchSize", batchSize)
                    .query((rs, rowNum) -> new RecoveredRow(rs.getObject("job_id", UUID.class), rs.getInt("attempt_count")))
                    .list();

            for (RecoveredRow row : exhausted) {
                insertErrorRow(row.jobId(), Math.max(1, row.attemptCount()), JobExecutionStage.AUTHORITY_CHECK,
                        "LEASE_EXPIRED_MAX_ATTEMPTS", false, null, "Worker lease expired and max attempts exhausted.");
            }
            return exhausted.stream().map(RecoveredRow::jobId).toList();
        });
    }

    public int promoteEligibleDeferredJobsInCurrentTx(UUID repositoryId, long projectId, long linkVersion) {
        // Cancel any deferred jobs for older link versions or mismatched project first
        jdbcClient.sql("""
                        UPDATE context_indexing_jobs
                        SET status = 'CANCELLED',
                            last_error_code = 'SUPERSEDED_LINK_VERSION',
                            last_error_detail = 'Deferred job superseded by newer repository link version.',
                            completed_at = clock_timestamp(),
                            updated_at = clock_timestamp()
                        WHERE repository_id = :repositoryId
                          AND status = 'DEFERRED_AWAITING_LINK'
                          AND (link_version < :linkVersion OR (link_version = :linkVersion AND project_id <> :projectId))
                        """)
                .param("repositoryId", repositoryId)
                .param("linkVersion", linkVersion)
                .param("projectId", projectId)
                .update();

        return jdbcClient.sql("""
                        UPDATE context_indexing_jobs
                        SET status = 'QUEUED',
                            next_run_at = clock_timestamp(),
                            updated_at = clock_timestamp()
                        WHERE repository_id = :repositoryId
                          AND project_id = :projectId
                          AND link_version = :linkVersion
                          AND status = 'DEFERRED_AWAITING_LINK'
                        """)
                .param("repositoryId", repositoryId)
                .param("projectId", projectId)
                .param("linkVersion", linkVersion)
                .update();
    }

    public int sweepDeferredAndIneligibleJobs(long maxDeferredWaitSeconds) {
        Integer changed = requiresNewTx.execute(status -> {
            int promoted = jdbcClient.sql("""
                            UPDATE context_indexing_jobs j
                            SET status = 'QUEUED',
                                next_run_at = clock_timestamp(),
                                updated_at = clock_timestamp()
                            FROM context_repository_state r
                            WHERE j.status = 'DEFERRED_AWAITING_LINK'
                              AND r.repository_id = j.repository_id
                              AND r.status = 'LINKED'
                              AND r.current_project_id = j.project_id
                              AND r.highest_seen_link_version = j.link_version
                              AND NOT EXISTS (
                                  SELECT 1
                                  FROM context_project_lifecycle_state p
                                  WHERE p.project_id = j.project_id
                                    AND p.status IN ('SOFT_DELETED', 'HARD_DELETED', 'ARCHIVED')
                              )
                            """)
                    .update();

            int cancelledStale = jdbcClient.sql("""
                            UPDATE context_indexing_jobs j
                            SET status = 'CANCELLED',
                                last_error_code = 'INELIGIBLE_LIFECYCLE_OR_LINK',
                                last_error_detail = 'Cancelled because project was tombstoned/archived or repository link version moved.',
                                completed_at = clock_timestamp(),
                                updated_at = clock_timestamp()
                            WHERE j.status IN ('DEFERRED_AWAITING_LINK', 'QUEUED', 'RETRY_WAIT', 'SNAPSHOT_READY')
                              AND (
                                  EXISTS (
                                      SELECT 1 FROM context_project_lifecycle_state p
                                      WHERE p.project_id = j.project_id
                                        AND p.status IN ('SOFT_DELETED', 'HARD_DELETED', 'ARCHIVED')
                                  )
                                  OR EXISTS (
                                      SELECT 1 FROM context_repository_state r
                                      WHERE r.repository_id = j.repository_id
                                        AND (
                                            r.status = 'UNLINKED'
                                            OR r.highest_seen_link_version > j.link_version
                                            OR (r.status = 'LINKED'
                                                AND r.highest_seen_link_version = j.link_version
                                                AND r.current_project_id IS DISTINCT FROM j.project_id)
                                        )
                                  )
                              )
                            """)
                    .update();

            int expiredDeferred = jdbcClient.sql("""
                            UPDATE context_indexing_jobs
                            SET status = 'FAILED',
                                last_error_code = 'DEFERRED_LINK_TIMEOUT',
                                last_error_detail = 'Timed out waiting for REPOSITORY_LINKED event matching link_version.',
                                completed_at = clock_timestamp(),
                                updated_at = clock_timestamp()
                            WHERE status = 'DEFERRED_AWAITING_LINK'
                              AND created_at <= clock_timestamp() - make_interval(secs => CAST(:maxWait AS DOUBLE PRECISION))
                            """)
                    .param("maxWait", Math.max(1L, maxDeferredWaitSeconds))
                    .update();

            return promoted + cancelledStale + expiredDeferred;
        });
        return changed != null ? changed : 0;
    }

    public int cancelJobsForProjectInCurrentTx(long projectId, boolean includeRunning, String reasonCode) {
        SafeProjectIdValidator.requireValid(projectId);
        if (includeRunning) {
            return jdbcClient.sql("""
                            UPDATE context_indexing_jobs
                            SET status = 'CANCELLED',
                                fencing_token = fencing_token + 1,
                                locked_by = NULL,
                                lease_expires_at = NULL,
                                last_error_code = :reasonCode,
                                last_error_detail = 'Job cancelled due to project lifecycle change.',
                                completed_at = clock_timestamp(),
                                updated_at = clock_timestamp()
                            WHERE project_id = :projectId
                              AND status IN ('DEFERRED_AWAITING_LINK', 'QUEUED', 'RETRY_WAIT', 'SNAPSHOT_READY', 'RUNNING')
                            """)
                    .param("reasonCode", reasonCode)
                    .param("projectId", projectId)
                    .update();
        }
        return jdbcClient.sql("""
                        UPDATE context_indexing_jobs
                        SET status = 'CANCELLED',
                            last_error_code = :reasonCode,
                            last_error_detail = 'Queued job cancelled due to project lifecycle change.',
                            completed_at = clock_timestamp(),
                            updated_at = clock_timestamp()
                        WHERE project_id = :projectId
                          AND status IN ('DEFERRED_AWAITING_LINK', 'QUEUED', 'RETRY_WAIT', 'SNAPSHOT_READY')
                        """)
                .param("reasonCode", reasonCode)
                .param("projectId", projectId)
                .update();
    }

    public int cancelJobsForRepositoryUpToVersionInCurrentTx(
            UUID repositoryId,
            long maxLinkVersion,
            boolean includeRunning,
            String reasonCode
    ) {
        if (includeRunning) {
            return jdbcClient.sql("""
                            UPDATE context_indexing_jobs
                            SET status = 'CANCELLED',
                                fencing_token = fencing_token + 1,
                                locked_by = NULL,
                                lease_expires_at = NULL,
                                last_error_code = :reasonCode,
                                last_error_detail = 'Job cancelled due to repository unlink or newer link version.',
                                completed_at = clock_timestamp(),
                                updated_at = clock_timestamp()
                            WHERE repository_id = :repositoryId
                              AND link_version <= :maxLinkVersion
                              AND status IN ('DEFERRED_AWAITING_LINK', 'QUEUED', 'RETRY_WAIT', 'SNAPSHOT_READY', 'RUNNING')
                            """)
                    .param("reasonCode", reasonCode)
                    .param("repositoryId", repositoryId)
                    .param("maxLinkVersion", maxLinkVersion)
                    .update();
        }
        return jdbcClient.sql("""
                        UPDATE context_indexing_jobs
                        SET status = 'CANCELLED',
                            last_error_code = :reasonCode,
                            last_error_detail = 'Queued job cancelled due to repository unlink or newer link version.',
                            completed_at = clock_timestamp(),
                            updated_at = clock_timestamp()
                        WHERE repository_id = :repositoryId
                          AND link_version <= :maxLinkVersion
                          AND status IN ('DEFERRED_AWAITING_LINK', 'QUEUED', 'RETRY_WAIT', 'SNAPSHOT_READY')
                        """)
                .param("reasonCode", reasonCode)
                .param("repositoryId", repositoryId)
                .param("maxLinkVersion", maxLinkVersion)
                .update();
    }

    public int cancelJobsForRepositoryRefInCurrentTx(
            UUID repositoryId,
            long linkVersion,
            String refName,
            String reasonCode
    ) {
        return jdbcClient.sql("""
                        UPDATE context_indexing_jobs
                        SET status = 'CANCELLED',
                            fencing_token = fencing_token + 1,
                            locked_by = NULL,
                            lease_expires_at = NULL,
                            last_error_code = :reasonCode,
                            last_error_detail = 'Job cancelled because target branch was deleted.',
                            completed_at = clock_timestamp(),
                            updated_at = clock_timestamp()
                        WHERE repository_id = :repositoryId
                          AND link_version = :linkVersion
                          AND ref_name = :refName
                          AND status IN ('DEFERRED_AWAITING_LINK', 'QUEUED', 'RETRY_WAIT', 'SNAPSHOT_READY', 'RUNNING')
                        """)
                .param("reasonCode", reasonCode)
                .param("repositoryId", repositoryId)
                .param("linkVersion", linkVersion)
                .param("refName", refName)
                .update();
    }

    public Optional<IndexingJobRecord> findById(UUID jobId) {
        return jdbcClient.sql("""
                        SELECT job_id, project_id, repository_id, link_version, default_branch,
                               ref_name, base_commit_sha, target_commit_sha, commit_resolution_source,
                               pull_request_number, trigger_type, trigger_event_id, correlation_id,
                               force_full, priority, job_dedup_key, active_generation_id,
                               status, attempt_count, max_attempts, fencing_token,
                               locked_by, locked_at, lease_expires_at, next_run_at,
                               acquired_snapshot_id, checkpoint_stage
                        FROM context_indexing_jobs
                        WHERE job_id = :jobId
                        """)
                .param("jobId", jobId)
                .query(IndexingJobJdbcRepository::mapJobRow)
                .optional();
    }

    public List<IndexingJobRecord> findByRepositoryId(UUID repositoryId) {
        return jdbcClient.sql("""
                        SELECT job_id, project_id, repository_id, link_version, default_branch,
                               ref_name, base_commit_sha, target_commit_sha, commit_resolution_source,
                               pull_request_number, trigger_type, trigger_event_id, correlation_id,
                               force_full, priority, job_dedup_key, active_generation_id,
                               status, attempt_count, max_attempts, fencing_token,
                               locked_by, locked_at, lease_expires_at, next_run_at,
                               acquired_snapshot_id, checkpoint_stage
                        FROM context_indexing_jobs
                        WHERE repository_id = :repositoryId
                        ORDER BY created_at ASC
                        """)
                .param("repositoryId", repositoryId)
                .query(IndexingJobJdbcRepository::mapJobRow)
                .list();
    }

    public List<JobErrorRecord> findErrorsByJobId(UUID jobId) {
        return jdbcClient.sql("""
                        SELECT error_id, job_id, attempt_number, stage, error_code,
                               retryable, retry_after_seconds, detail, occurred_at
                        FROM context_indexing_job_errors
                        WHERE job_id = :jobId
                        ORDER BY attempt_number ASC, occurred_at ASC
                        """)
                .param("jobId", jobId)
                .query((rs, rowNum) -> new JobErrorRecord(
                        rs.getObject("error_id", UUID.class),
                        rs.getObject("job_id", UUID.class),
                        rs.getInt("attempt_number"),
                        JobExecutionStage.valueOf(rs.getString("stage")),
                        rs.getString("error_code"),
                        rs.getBoolean("retryable"),
                        rs.getObject("retry_after_seconds", Integer.class),
                        rs.getString("detail"),
                        toInstant(rs.getTimestamp("occurred_at"))
                ))
                .list();
    }

    public Map<IndexingJobStatus, Long> countByStatus() {
        Map<IndexingJobStatus, Long> counts = new EnumMap<>(IndexingJobStatus.class);
        for (IndexingJobStatus s : IndexingJobStatus.values()) {
            counts.put(s, 0L);
        }
        jdbcClient.sql("SELECT status, COUNT(*) AS cnt FROM context_indexing_jobs GROUP BY status")
                .query((rs, rowNum) -> {
                    counts.put(IndexingJobStatus.valueOf(rs.getString("status")), rs.getLong("cnt"));
                    return null;
                })
                .list();
        return counts;
    }

    private void insertErrorRow(
            UUID jobId,
            int attemptNumber,
            JobExecutionStage stage,
            String errorCode,
            boolean retryable,
            Integer retryAfterSeconds,
            String detail
    ) {
        jdbcClient.sql("""
                        INSERT INTO context_indexing_job_errors (
                            error_id, job_id, attempt_number, stage, error_code,
                            retryable, retry_after_seconds, detail, occurred_at
                        )
                        VALUES (
                            :errorId, :jobId, :attemptNumber, :stage, :errorCode,
                            :retryable, :retryAfterSeconds, :detail, clock_timestamp()
                        )
                        """)
                .param("errorId", UUID.randomUUID())
                .param("jobId", jobId)
                .param("attemptNumber", attemptNumber)
                .param("stage", stage.name())
                .param("errorCode", errorCode)
                .param("retryable", retryable)
                .param("retryAfterSeconds", retryAfterSeconds)
                .param("detail", detail)
                .update();
    }

    private JobFenceResult resolveZeroRowResult(UUID jobId, long expectedFencingToken, IndexingJobStatus targetStatus) {
        Optional<JobFenceResult> resolved = jdbcClient.sql("""
                        SELECT status, fencing_token
                        FROM context_indexing_jobs
                        WHERE job_id = :jobId
                        """)
                .param("jobId", jobId)
                .query((rs, rowNum) -> {
                    String status = rs.getString("status");
                    long token = rs.getLong("fencing_token");
                    if (targetStatus.name().equals(status) && token == expectedFencingToken) {
                        return JobFenceResult.ALREADY_FINALIZED_BY_SAME_TOKEN;
                    }
                    return JobFenceResult.STALE_FENCING_TOKEN_OR_LEASE_LOST;
                })
                .optional();
        return resolved.orElse(JobFenceResult.STALE_FENCING_TOKEN_OR_LEASE_LOST);
    }

    private static IndexingJobRecord mapJobRow(ResultSet rs, int rowNum) throws SQLException {
        String source = rs.getString("commit_resolution_source");
        return new IndexingJobRecord(
                rs.getObject("job_id", UUID.class),
                rs.getLong("project_id"),
                rs.getObject("repository_id", UUID.class),
                rs.getLong("link_version"),
                rs.getString("default_branch"),
                rs.getString("ref_name"),
                rs.getString("base_commit_sha"),
                rs.getString("target_commit_sha"),
                source != null ? CommitResolutionSource.valueOf(source) : null,
                rs.getObject("pull_request_number", Long.class),
                rs.getString("trigger_type"),
                rs.getObject("trigger_event_id", UUID.class),
                rs.getString("correlation_id"),
                rs.getBoolean("force_full"),
                rs.getShort("priority"),
                rs.getString("job_dedup_key"),
                rs.getObject("active_generation_id", UUID.class),
                IndexingJobStatus.valueOf(rs.getString("status")),
                rs.getInt("attempt_count"),
                rs.getInt("max_attempts"),
                rs.getLong("fencing_token"),
                rs.getString("locked_by"),
                toInstant(rs.getTimestamp("locked_at")),
                toInstant(rs.getTimestamp("lease_expires_at")),
                toInstant(rs.getTimestamp("next_run_at")),
                rs.getObject("acquired_snapshot_id", UUID.class),
                rs.getString("checkpoint_stage")
        );
    }

    private static Instant toInstant(Timestamp ts) {
        return ts != null ? ts.toInstant() : null;
    }

    private record RecoveredRow(UUID jobId, int attemptCount) {
    }
}
