package com.vorix.contextservice.persistence.repository;

import com.vorix.contextservice.domain.enums.JobFenceResult;
import com.vorix.contextservice.domain.enums.OutboxEventStatus;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.stereotype.Repository;
import org.springframework.transaction.PlatformTransactionManager;
import org.springframework.transaction.TransactionDefinition;
import org.springframework.transaction.support.TransactionTemplate;

import java.sql.ResultSet;
import java.sql.SQLException;
import java.util.List;
import java.util.Optional;
import java.util.UUID;

/**
 * Transactional outbox JDBC repository for context_outbox_events (V2).
 * Uses native TIMESTAMPTZ clock_timestamp(), FOR UPDATE SKIP LOCKED multi-replica claiming,
 * crashed-dispatcher lease recovery, and fencing_token guards.
 */
@Repository
public class ContextOutboxJdbcRepository {

    public record OutboxEnqueueCommand(
            UUID id,
            String idempotencyKey,
            UUID eventId,
            String eventType,
            String eventVersion,
            String correlationId,
            String causationId,
            String aggregateType,
            String aggregateId,
            String topic,
            String partitionKey,
            String payloadJson
    ) {
    }

    public record ClaimedContextOutboxEvent(
            UUID id,
            String idempotencyKey,
            UUID eventId,
            String eventType,
            String eventVersion,
            String correlationId,
            String causationId,
            String aggregateType,
            String aggregateId,
            String topic,
            String partitionKey,
            String payload,
            int attemptCount,
            long fencingToken
    ) {
    }

    private final JdbcClient jdbcClient;
    private final TransactionTemplate requiresNewTx;

    public ContextOutboxJdbcRepository(JdbcClient jdbcClient, PlatformTransactionManager transactionManager) {
        this.jdbcClient = jdbcClient;
        this.requiresNewTx = new TransactionTemplate(transactionManager);
        this.requiresNewTx.setPropagationBehavior(TransactionDefinition.PROPAGATION_REQUIRES_NEW);
    }

    /**
     * Participates in caller's active PostgreSQL transaction so business state and outbox commit atomically.
     */
    public boolean enqueueInCurrentTransaction(OutboxEnqueueCommand cmd) {
        int inserted = jdbcClient.sql("""
                        INSERT INTO context_outbox_events (
                            id, idempotency_key, event_id, event_type, event_version,
                            correlation_id, causation_id, aggregate_type, aggregate_id,
                            topic, partition_key, payload, status, attempt_count, fencing_token,
                            next_retry_at, created_at, updated_at
                        )
                        VALUES (
                            :id, :idempotencyKey, :eventId, :eventType, :eventVersion,
                            :correlationId, :causationId, :aggregateType, :aggregateId,
                            :topic, :partitionKey, CAST(:payload AS jsonb), 'PENDING', 0, 0,
                            clock_timestamp(),
                            clock_timestamp(),
                            clock_timestamp()
                        )
                        ON CONFLICT DO NOTHING
                        """)
                .param("id", cmd.id())
                .param("idempotencyKey", cmd.idempotencyKey())
                .param("eventId", cmd.eventId())
                .param("eventType", cmd.eventType())
                .param("eventVersion", cmd.eventVersion())
                .param("correlationId", cmd.correlationId())
                .param("causationId", cmd.causationId())
                .param("aggregateType", cmd.aggregateType())
                .param("aggregateId", cmd.aggregateId())
                .param("topic", cmd.topic())
                .param("partitionKey", cmd.partitionKey())
                .param("payload", cmd.payloadJson())
                .update();
        return inserted == 1;
    }

    public List<ClaimedContextOutboxEvent> claimPendingForPublish(
            String instanceId,
            long leaseSeconds,
            int maxAttempts,
            int batchSize
    ) {
        return requiresNewTx.execute(status -> jdbcClient.sql("""
                        WITH due AS (
                            SELECT id
                            FROM context_outbox_events
                            WHERE status = 'PENDING'
                              AND next_retry_at <= clock_timestamp()
                              AND attempt_count < :maxAttempts
                            ORDER BY next_retry_at ASC, created_at ASC, id ASC
                            LIMIT :batchSize
                            FOR UPDATE SKIP LOCKED
                        )
                        UPDATE context_outbox_events o
                        SET status = 'PUBLISHING',
                            locked_by = :instanceId,
                            lease_expires_at = clock_timestamp()
                                               + make_interval(secs => CAST(:leaseSeconds AS DOUBLE PRECISION)),
                            fencing_token = o.fencing_token + 1,
                            attempt_count = o.attempt_count + 1,
                            updated_at = clock_timestamp()
                        FROM due
                        WHERE o.id = due.id
                        RETURNING o.id, o.idempotency_key, o.event_id, o.event_type, o.event_version,
                                  o.correlation_id, o.causation_id, o.aggregate_type, o.aggregate_id,
                                  o.topic, o.partition_key, o.payload::text AS payload,
                                  o.attempt_count, o.fencing_token
                        """)
                .param("instanceId", instanceId)
                .param("leaseSeconds", leaseSeconds)
                .param("maxAttempts", maxAttempts)
                .param("batchSize", batchSize)
                .query(ContextOutboxJdbcRepository::mapClaimed)
                .list());
    }

    public List<ClaimedContextOutboxEvent> reclaimExpiredPublishing(
            String instanceId,
            long leaseSeconds,
            int maxAttempts,
            int batchSize
    ) {
        return requiresNewTx.execute(status -> jdbcClient.sql("""
                        WITH expired AS (
                            SELECT id
                            FROM context_outbox_events
                            WHERE status = 'PUBLISHING'
                              AND lease_expires_at IS NOT NULL
                              AND lease_expires_at <= clock_timestamp()
                              AND attempt_count < :maxAttempts
                            ORDER BY lease_expires_at ASC
                            LIMIT :batchSize
                            FOR UPDATE SKIP LOCKED
                        )
                        UPDATE context_outbox_events o
                        SET locked_by = :instanceId,
                            lease_expires_at = clock_timestamp()
                                               + make_interval(secs => CAST(:leaseSeconds AS DOUBLE PRECISION)),
                            fencing_token = o.fencing_token + 1,
                            attempt_count = o.attempt_count + 1,
                            updated_at = clock_timestamp()
                        FROM expired
                        WHERE o.id = expired.id
                        RETURNING o.id, o.idempotency_key, o.event_id, o.event_type, o.event_version,
                                  o.correlation_id, o.causation_id, o.aggregate_type, o.aggregate_id,
                                  o.topic, o.partition_key, o.payload::text AS payload,
                                  o.attempt_count, o.fencing_token
                        """)
                .param("instanceId", instanceId)
                .param("leaseSeconds", leaseSeconds)
                .param("maxAttempts", maxAttempts)
                .param("batchSize", batchSize)
                .query(ContextOutboxJdbcRepository::mapClaimed)
                .list());
    }

    public int exhaustExpiredPublishing(int maxAttempts, int batchSize) {
        Integer count = requiresNewTx.execute(status -> jdbcClient.sql("""
                        WITH exhausted AS (
                            SELECT id
                            FROM context_outbox_events
                            WHERE status = 'PUBLISHING'
                              AND lease_expires_at IS NOT NULL
                              AND lease_expires_at <= clock_timestamp()
                              AND attempt_count >= :maxAttempts
                            ORDER BY lease_expires_at ASC
                            LIMIT :batchSize
                            FOR UPDATE SKIP LOCKED
                        )
                        UPDATE context_outbox_events o
                        SET status = 'FAILED',
                            fencing_token = o.fencing_token + 1,
                            locked_by = NULL,
                            lease_expires_at = NULL,
                            last_error = COALESCE(o.last_error, 'Outbox publish lease expired and max attempts exhausted'),
                            updated_at = clock_timestamp()
                        FROM exhausted
                        WHERE o.id = exhausted.id
                        """)
                .param("maxAttempts", maxAttempts)
                .param("batchSize", batchSize)
                .update());
        return count != null ? count : 0;
    }

    public JobFenceResult markPublishedFenced(UUID id, long fencingToken, String instanceId) {
        return requiresNewTx.execute(status -> {
            int updated = jdbcClient.sql("""
                            UPDATE context_outbox_events
                            SET status = 'PUBLISHED',
                                published_at = clock_timestamp(),
                                locked_by = NULL,
                                lease_expires_at = NULL,
                                last_error = NULL,
                                updated_at = clock_timestamp()
                            WHERE id = :id
                              AND status = 'PUBLISHING'
                              AND fencing_token = :fencingToken
                              AND locked_by = :instanceId
                              AND lease_expires_at IS NOT NULL
                              AND lease_expires_at > clock_timestamp()
                            """)
                    .param("id", id)
                    .param("fencingToken", fencingToken)
                    .param("instanceId", instanceId)
                    .update();
            if (updated == 1) {
                return JobFenceResult.TRANSITIONED;
            }
            return resolveZeroRowResult(id, fencingToken, OutboxEventStatus.PUBLISHED);
        });
    }

    public JobFenceResult scheduleRetryFenced(
            UUID id,
            long fencingToken,
            String instanceId,
            double backoffSeconds,
            String sanitizedError
    ) {
        return requiresNewTx.execute(status -> {
            int updated = jdbcClient.sql("""
                            UPDATE context_outbox_events
                            SET status = 'PENDING',
                                next_retry_at = clock_timestamp()
                                                + make_interval(secs => CAST(:backoffSeconds AS DOUBLE PRECISION)),
                                locked_by = NULL,
                                lease_expires_at = NULL,
                                last_error = :error,
                                updated_at = clock_timestamp()
                            WHERE id = :id
                              AND status = 'PUBLISHING'
                              AND fencing_token = :fencingToken
                              AND locked_by = :instanceId
                              AND lease_expires_at IS NOT NULL
                              AND lease_expires_at > clock_timestamp()
                            """)
                    .param("backoffSeconds", Math.max(0.0, backoffSeconds))
                    .param("error", sanitizedError)
                    .param("id", id)
                    .param("fencingToken", fencingToken)
                    .param("instanceId", instanceId)
                    .update();
            if (updated == 1) {
                return JobFenceResult.TRANSITIONED;
            }
            return resolveZeroRowResult(id, fencingToken, OutboxEventStatus.PENDING);
        });
    }

    public JobFenceResult markTerminalFailedFenced(
            UUID id,
            long fencingToken,
            String instanceId,
            String sanitizedError
    ) {
        return requiresNewTx.execute(status -> {
            int updated = jdbcClient.sql("""
                            UPDATE context_outbox_events
                            SET status = 'FAILED',
                                locked_by = NULL,
                                lease_expires_at = NULL,
                                last_error = :error,
                                updated_at = clock_timestamp()
                            WHERE id = :id
                              AND status = 'PUBLISHING'
                              AND fencing_token = :fencingToken
                              AND locked_by = :instanceId
                              AND lease_expires_at IS NOT NULL
                              AND lease_expires_at > clock_timestamp()
                            """)
                    .param("error", sanitizedError)
                    .param("id", id)
                    .param("fencingToken", fencingToken)
                    .param("instanceId", instanceId)
                    .update();
            if (updated == 1) {
                return JobFenceResult.TRANSITIONED;
            }
            return resolveZeroRowResult(id, fencingToken, OutboxEventStatus.FAILED);
        });
    }

    public long countByStatus(OutboxEventStatus status) {
        Long count = jdbcClient.sql("SELECT COUNT(*) FROM context_outbox_events WHERE status = :status")
                .param("status", status.name())
                .query(Long.class)
                .single();
        return count != null ? count : 0L;
    }

    public double findOldestPendingAgeSeconds() {
        Double age = jdbcClient.sql("""
                        SELECT COALESCE(EXTRACT(EPOCH FROM (clock_timestamp() - MIN(created_at))), 0.0)
                        FROM context_outbox_events
                        WHERE status = 'PENDING'
                        """)
                .query(Double.class)
                .single();
        return age != null ? Math.max(0.0, age) : 0.0;
    }

    public Optional<OutboxEventStatus> findStatusById(UUID id) {
        return jdbcClient.sql("SELECT status FROM context_outbox_events WHERE id = :id")
                .param("id", id)
                .query(String.class)
                .optional()
                .map(OutboxEventStatus::valueOf);
    }

    private JobFenceResult resolveZeroRowResult(UUID id, long expectedFencingToken, OutboxEventStatus targetStatus) {
        return jdbcClient.sql("SELECT status, fencing_token FROM context_outbox_events WHERE id = :id")
                .param("id", id)
                .query((rs, rowNum) -> {
                    String status = rs.getString("status");
                    long token = rs.getLong("fencing_token");
                    if (targetStatus.name().equals(status) && token == expectedFencingToken) {
                        return JobFenceResult.ALREADY_FINALIZED_BY_SAME_TOKEN;
                    }
                    return JobFenceResult.STALE_FENCING_TOKEN_OR_LEASE_LOST;
                })
                .optional()
                .orElse(JobFenceResult.STALE_FENCING_TOKEN_OR_LEASE_LOST);
    }

    private static ClaimedContextOutboxEvent mapClaimed(ResultSet rs, int rowNum) throws SQLException {
        return new ClaimedContextOutboxEvent(
                rs.getObject("id", UUID.class),
                rs.getString("idempotency_key"),
                rs.getObject("event_id", UUID.class),
                rs.getString("event_type"),
                rs.getString("event_version"),
                rs.getString("correlation_id"),
                rs.getString("causation_id"),
                rs.getString("aggregate_type"),
                rs.getString("aggregate_id"),
                rs.getString("topic"),
                rs.getString("partition_key"),
                rs.getString("payload"),
                rs.getInt("attempt_count"),
                rs.getLong("fencing_token")
        );
    }
}
