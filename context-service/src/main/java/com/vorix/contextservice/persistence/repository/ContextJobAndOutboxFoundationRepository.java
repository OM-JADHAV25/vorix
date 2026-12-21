package com.vorix.contextservice.persistence.repository;

import com.vorix.contextservice.domain.enums.CommitResolutionSource;
import com.vorix.contextservice.domain.enums.IndexingJobStatus;
import com.vorix.contextservice.domain.model.IndexingJobRecord;
import com.vorix.contextservice.domain.validation.SafeProjectIdValidator;
import lombok.RequiredArgsConstructor;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.stereotype.Repository;
import org.springframework.transaction.annotation.Transactional;

import java.sql.Timestamp;
import java.time.Instant;
import java.util.List;
import java.util.UUID;

/**
 * Foundational JDBC persistence for V2 tables: dual idempotency, durable leased indexing jobs,
 * job attempt errors, generation manifests, and fenced transactional outbox events.
 */
@Repository
@RequiredArgsConstructor
public class ContextJobAndOutboxFoundationRepository {

    private final JdbcClient jdbcClient;

    public boolean tryRecordConsumedEvent(String consumerName, UUID eventId) {
        int inserted = jdbcClient.sql("""
                        INSERT INTO consumed_events (consumer_name, event_id, processed_at)
                        VALUES (:consumerName, :eventId, NOW())
                        ON CONFLICT (consumer_name, event_id) DO NOTHING
                        """)
                .param("consumerName", consumerName)
                .param("eventId", eventId)
                .update();
        return inserted > 0;
    }

    public boolean tryRecordLogicalOperation(String consumerName, String idempotencyKey, UUID firstEventId) {
        int inserted = jdbcClient.sql("""
                        INSERT INTO processed_logical_operations (consumer_name, idempotency_key, first_event_id, processed_at)
                        VALUES (:consumerName, :idempotencyKey, :firstEventId, NOW())
                        ON CONFLICT (consumer_name, idempotency_key) DO NOTHING
                        """)
                .param("consumerName", consumerName)
                .param("idempotencyKey", idempotencyKey)
                .param("firstEventId", firstEventId)
                .update();
        return inserted > 0;
    }

    public int enqueueJobIfNotActive(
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
            String jobDedupKey,
            IndexingJobStatus initialStatus
    ) {
        SafeProjectIdValidator.requireValid(projectId);
        return jdbcClient.sql("""
                        INSERT INTO context_indexing_jobs (
                            job_id, project_id, repository_id, link_version, default_branch,
                            ref_name, base_commit_sha, target_commit_sha, commit_resolution_source,
                            pull_request_number, trigger_type, trigger_event_id, correlation_id,
                            force_full, priority, job_dedup_key, status,
                            next_run_at, created_at, updated_at
                        )
                        VALUES (
                            :jobId, :projectId, :repositoryId, :linkVersion, :defaultBranch,
                            :refName, :baseCommitSha, :targetCommitSha, :commitResolutionSource,
                            :pullRequestNumber, :triggerType, :triggerEventId, :correlationId,
                            :forceFull, :priority, :jobDedupKey, :status,
                            clock_timestamp(),
                            clock_timestamp(),
                            clock_timestamp()
                        )
                        ON CONFLICT (job_dedup_key)
                        WHERE status IN ('DEFERRED_AWAITING_LINK', 'QUEUED', 'RUNNING', 'RETRY_WAIT')
                        DO NOTHING
                        """)
                .param("jobId", jobId)
                .param("projectId", projectId)
                .param("repositoryId", repositoryId)
                .param("linkVersion", linkVersion)
                .param("defaultBranch", defaultBranch)
                .param("refName", refName)
                .param("baseCommitSha", baseCommitSha)
                .param("targetCommitSha", targetCommitSha)
                .param("commitResolutionSource", commitResolutionSource != null ? commitResolutionSource.name() : null)
                .param("pullRequestNumber", pullRequestNumber)
                .param("triggerType", triggerType)
                .param("triggerEventId", triggerEventId)
                .param("correlationId", correlationId)
                .param("forceFull", forceFull)
                .param("priority", priority)
                .param("jobDedupKey", jobDedupKey)
                .param("status", initialStatus.name())
                .update();
    }

    @Transactional
    public List<IndexingJobRecord> claimNextDueJobs(String instanceId, long leaseSeconds, int batchSize) {
        return jdbcClient.sql("""
                        WITH due AS (
                            SELECT job_id
                            FROM context_indexing_jobs
                            WHERE status IN ('QUEUED', 'RETRY_WAIT')
                              AND next_run_at <= clock_timestamp()
                              AND attempt_count < max_attempts
                            ORDER BY priority ASC, next_run_at ASC, created_at ASC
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
                                  j.locked_by, j.locked_at, j.lease_expires_at, j.next_run_at
                        """)
                .param("instanceId", instanceId)
                .param("leaseSeconds", leaseSeconds)
                .param("batchSize", batchSize)
                .query((rs, rowNum) -> {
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
                            toInstant(rs.getTimestamp("next_run_at"))
                    );
                })
                .list();
    }

    public int markJobTerminalFenced(
            UUID jobId,
            long fencingToken,
            String instanceId,
            IndexingJobStatus terminalStatus,
            String errorCode,
            String errorDetail
    ) {
        return jdbcClient.sql("""
                        UPDATE context_indexing_jobs
                        SET status = :status,
                            locked_by = NULL,
                            lease_expires_at = NULL,
                            last_error_code = :errorCode,
                            last_error_detail = :errorDetail,
                            completed_at = clock_timestamp(),
                            updated_at = clock_timestamp()
                        WHERE job_id = :jobId
                          AND status = 'RUNNING'
                          AND fencing_token = :fencingToken
                          AND locked_by = :instanceId
                        """)
                .param("status", terminalStatus.name())
                .param("errorCode", errorCode)
                .param("errorDetail", errorDetail)
                .param("jobId", jobId)
                .param("fencingToken", fencingToken)
                .param("instanceId", instanceId)
                .update();
    }

    public int recordJobAttemptError(
            UUID errorId,
            UUID jobId,
            int attemptNumber,
            String stage,
            String errorCode,
            boolean retryable,
            Integer retryAfterSeconds,
            String detail
    ) {
        return jdbcClient.sql("""
                        INSERT INTO context_indexing_job_errors (
                            error_id, job_id, attempt_number, stage, error_code,
                            retryable, retry_after_seconds, detail, occurred_at
                        )
                        VALUES (
                            :errorId, :jobId, :attemptNumber, :stage, :errorCode,
                            :retryable, :retryAfterSeconds, :detail, NOW()
                        )
                        """)
                .param("errorId", errorId)
                .param("jobId", jobId)
                .param("attemptNumber", attemptNumber)
                .param("stage", stage)
                .param("errorCode", errorCode)
                .param("retryable", retryable)
                .param("retryAfterSeconds", retryAfterSeconds)
                .param("detail", detail)
                .update();
    }

    public int enqueueOutboxEvent(
            UUID id,
            String idempotencyKey,
            UUID eventId,
            String eventType,
            String correlationId,
            String causationId,
            String aggregateId,
            String topic,
            String partitionKey,
            String payloadJson
    ) {
        return jdbcClient.sql("""
                        INSERT INTO context_outbox_events (
                            id, idempotency_key, event_id, event_type, event_version,
                            correlation_id, causation_id, aggregate_type, aggregate_id,
                            topic, partition_key, payload, status, attempt_count, fencing_token,
                            next_retry_at, created_at, updated_at
                        )
                        VALUES (
                            :id, :idempotencyKey, :eventId, :eventType, '2.0',
                            :correlationId, :causationId, 'CONTEXT_INDEX', :aggregateId,
                            :topic, :partitionKey, CAST(:payload AS jsonb), 'PENDING', 0, 0,
                            clock_timestamp(),
                            clock_timestamp(),
                            clock_timestamp()
                        )
                        ON CONFLICT DO NOTHING
                        """)
                .param("id", id)
                .param("idempotencyKey", idempotencyKey)
                .param("eventId", eventId)
                .param("eventType", eventType)
                .param("correlationId", correlationId)
                .param("causationId", causationId)
                .param("aggregateId", aggregateId)
                .param("topic", topic)
                .param("partitionKey", partitionKey)
                .param("payload", payloadJson)
                .update();
    }

    private static Instant toInstant(Timestamp ts) {
        return ts != null ? ts.toInstant() : null;
    }
}
