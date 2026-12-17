package com.vorix.projectservice.outbox;

import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.stereotype.Repository;
import org.springframework.transaction.PlatformTransactionManager;
import org.springframework.transaction.TransactionDefinition;
import org.springframework.transaction.support.TransactionTemplate;

import java.util.List;
import java.util.UUID;

@Repository
public class ProjectOutboxJdbcRepository {

    public record ClaimedProjectOutboxEvent(
            UUID id,
            String idempotencyKey,
            UUID eventId,
            String eventType,
            String eventVersion,
            String correlationId,
            String causationId,
            String topic,
            String partitionKey,
            String payload,
            int attemptCount,
            long fencingToken
    ) {
    }

    private final JdbcClient jdbcClient;
    private final TransactionTemplate requiresNewTx;

    public ProjectOutboxJdbcRepository(JdbcClient jdbcClient, PlatformTransactionManager txManager) {
        this.jdbcClient = jdbcClient;
        this.requiresNewTx = new TransactionTemplate(txManager);
        this.requiresNewTx.setPropagationBehavior(TransactionDefinition.PROPAGATION_REQUIRES_NEW);
    }

    public int enqueueInCurrentTransaction(
            UUID id,
            String idempotencyKey,
            UUID eventId,
            String eventType,
            String eventVersion,
            String correlationId,
            String causationId,
            String aggregateId,
            String topic,
            String partitionKey,
            String payloadJson
    ) {
        return jdbcClient.sql("""
                        INSERT INTO project_outbox_events (
                            id, idempotency_key, event_id, event_type, event_version,
                            correlation_id, causation_id, aggregate_type, aggregate_id,
                            topic, partition_key, payload, status, attempt_count, fencing_token,
                            next_retry_at, created_at, updated_at
                        )
                        VALUES (
                            :id, :idempotencyKey, :eventId, :eventType, :eventVersion,
                            :correlationId, :causationId, 'PROJECT', :aggregateId,
                            :topic, :partitionKey, CAST(:payload AS jsonb), 'PENDING', 0, 0,
                            (clock_timestamp() AT TIME ZONE 'UTC'),
                            (clock_timestamp() AT TIME ZONE 'UTC'),
                            (clock_timestamp() AT TIME ZONE 'UTC')
                        )
                        ON CONFLICT DO NOTHING
                        """)
                .param("id", id)
                .param("idempotencyKey", idempotencyKey)
                .param("eventId", eventId)
                .param("eventType", eventType)
                .param("eventVersion", eventVersion)
                .param("correlationId", correlationId)
                .param("causationId", causationId)
                .param("aggregateId", aggregateId)
                .param("topic", topic)
                .param("partitionKey", partitionKey)
                .param("payload", payloadJson)
                .update();
    }

    public List<ClaimedProjectOutboxEvent> claimPendingForPublish(String instanceId, long leaseSeconds, int maxAttempts, int batchSize) {
        return requiresNewTx.execute(status -> jdbcClient.sql("""
                        WITH due AS (
                            SELECT id
                            FROM project_outbox_events
                            WHERE status = 'PENDING'
                              AND next_retry_at <= (clock_timestamp() AT TIME ZONE 'UTC')
                              AND attempt_count < :maxAttempts
                            ORDER BY next_retry_at ASC, created_at ASC, id ASC
                            LIMIT :batchSize
                            FOR UPDATE SKIP LOCKED
                        )
                        UPDATE project_outbox_events o
                        SET status = 'PUBLISHING',
                            locked_by = :instanceId,
                            lease_expires_at = (clock_timestamp() AT TIME ZONE 'UTC')
                                               + make_interval(secs => CAST(:leaseSeconds AS DOUBLE PRECISION)),
                            fencing_token = o.fencing_token + 1,
                            attempt_count = o.attempt_count + 1,
                            updated_at = (clock_timestamp() AT TIME ZONE 'UTC')
                        FROM due
                        WHERE o.id = due.id
                        RETURNING o.id, o.idempotency_key, o.event_id, o.event_type, o.event_version,
                                  o.correlation_id, o.causation_id, o.topic, o.partition_key,
                                  o.payload::text AS payload, o.attempt_count, o.fencing_token
                        """)
                .param("instanceId", instanceId)
                .param("leaseSeconds", leaseSeconds)
                .param("maxAttempts", maxAttempts)
                .param("batchSize", batchSize)
                .query((rs, rowNum) -> new ClaimedProjectOutboxEvent(
                        rs.getObject("id", UUID.class),
                        rs.getString("idempotency_key"),
                        rs.getObject("event_id", UUID.class),
                        rs.getString("event_type"),
                        rs.getString("event_version"),
                        rs.getString("correlation_id"),
                        rs.getString("causation_id"),
                        rs.getString("topic"),
                        rs.getString("partition_key"),
                        rs.getString("payload"),
                        rs.getInt("attempt_count"),
                        rs.getLong("fencing_token")
                ))
                .list());
    }

    public int markPublishedFenced(UUID id, long fencingToken, String instanceId) {
        Integer updated = requiresNewTx.execute(status -> jdbcClient.sql("""
                        UPDATE project_outbox_events
                        SET status = 'PUBLISHED',
                            published_at = (clock_timestamp() AT TIME ZONE 'UTC'),
                            locked_by = NULL,
                            lease_expires_at = NULL,
                            last_error = NULL,
                            updated_at = (clock_timestamp() AT TIME ZONE 'UTC')
                        WHERE id = :id
                          AND status = 'PUBLISHING'
                          AND fencing_token = :fencingToken
                          AND locked_by = :instanceId
                        """)
                .param("id", id)
                .param("fencingToken", fencingToken)
                .param("instanceId", instanceId)
                .update());
        return updated != null ? updated : 0;
    }

    public int scheduleRetryFenced(UUID id, long fencingToken, String instanceId, double backoffSeconds, String error) {
        Integer updated = requiresNewTx.execute(status -> jdbcClient.sql("""
                        UPDATE project_outbox_events
                        SET status = 'PENDING',
                            next_retry_at = (clock_timestamp() AT TIME ZONE 'UTC')
                                            + make_interval(secs => CAST(:backoffSeconds AS DOUBLE PRECISION)),
                            locked_by = NULL,
                            lease_expires_at = NULL,
                            last_error = :error,
                            updated_at = (clock_timestamp() AT TIME ZONE 'UTC')
                        WHERE id = :id
                          AND status = 'PUBLISHING'
                          AND fencing_token = :fencingToken
                          AND locked_by = :instanceId
                        """)
                .param("id", id)
                .param("fencingToken", fencingToken)
                .param("instanceId", instanceId)
                .param("backoffSeconds", backoffSeconds)
                .param("error", error)
                .update());
        return updated != null ? updated : 0;
    }
}
