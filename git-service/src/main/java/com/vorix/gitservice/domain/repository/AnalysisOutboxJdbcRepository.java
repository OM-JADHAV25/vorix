package com.vorix.gitservice.domain.repository;

import com.vorix.gitservice.domain.enums.FinalizeResult;
import com.vorix.gitservice.domain.enums.OutboxEnqueueResult;
import com.vorix.gitservice.domain.enums.OutboxStatus;
import com.vorix.gitservice.exception.webhook.WebhookOwnershipLostException;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.stereotype.Repository;
import org.springframework.transaction.PlatformTransactionManager;
import org.springframework.transaction.TransactionDefinition;
import org.springframework.transaction.support.TransactionTemplate;

import java.time.LocalDateTime;
import java.util.List;
import java.util.Objects;
import java.util.UUID;

@Repository
public class AnalysisOutboxJdbcRepository {

    private final JdbcClient jdbcClient;
    private final TransactionTemplate requiresNewTx;

    public AnalysisOutboxJdbcRepository(
            JdbcClient jdbcClient,
            PlatformTransactionManager transactionManager
    ) {
        this.jdbcClient = jdbcClient;
        this.requiresNewTx = new TransactionTemplate(transactionManager);
        this.requiresNewTx.setPropagationBehavior(TransactionDefinition.PROPAGATION_REQUIRES_NEW);
    }

    public record ClaimedOutboxEvent(
            UUID id,
            String deliveryId,
            String idempotencyKey,
            UUID eventId,
            String topic,
            String partitionKey,
            String payload,
            int attemptCount,
            long fencingToken
    ) {
    }

    private record WebhookLockRow(
            String status,
            long fencingToken,
            String lockedBy,
            LocalDateTime leaseExpiresAt
    ) {
    }

    public OutboxEnqueueResult enqueueFenced(
            UUID id,
            String deliveryId,
            long expectedFencingToken,
            String expectedInstanceId,
            String idempotencyKey,
            UUID eventId,
            String topic,
            String partitionKey,
            String payloadJson
    ) {
        return requiresNewTx.execute(status -> {
            List<WebhookLockRow> lockedRows = jdbcClient.sql("""
                            SELECT status, fencing_token, locked_by, lease_expires_at
                            FROM webhook_events
                            WHERE delivery_id = :deliveryId
                            FOR UPDATE
                            """)
                    .param("deliveryId", deliveryId)
                    .query((rs, rowNum) -> new WebhookLockRow(
                            rs.getString("status"),
                            rs.getLong("fencing_token"),
                            rs.getString("locked_by"),
                            rs.getObject("lease_expires_at", LocalDateTime.class)
                    ))
                    .list();

            LocalDateTime dbWallNow = jdbcClient.sql("SELECT (clock_timestamp() AT TIME ZONE 'UTC')")
                    .query(LocalDateTime.class)
                    .single();

            WebhookLockRow row = lockedRows.stream().findFirst().orElse(null);
            if (row == null
                    || !"PROCESSING".equals(row.status())
                    || row.fencingToken() != expectedFencingToken
                    || !Objects.equals(row.lockedBy(), expectedInstanceId)
                    || row.leaseExpiresAt() == null
                    || !row.leaseExpiresAt().isAfter(dbWallNow)) {
                throw new WebhookOwnershipLostException(
                        deliveryId,
                        expectedFencingToken,
                        "Lost or expired webhook lease before outbox enqueue for deliveryId=" + deliveryId
                );
            }

            int inserted = insertOutboxRow(id, deliveryId, idempotencyKey, eventId, topic, partitionKey, payloadJson);
            return inserted == 1 ? OutboxEnqueueResult.ENQUEUED : OutboxEnqueueResult.ALREADY_ENQUEUED;
        });
    }

    public OutboxEnqueueResult enqueueDirect(
            UUID id,
            String deliveryId,
            String idempotencyKey,
            UUID eventId,
            String topic,
            String partitionKey,
            String payloadJson
    ) {
        return requiresNewTx.execute(status -> {
            int inserted = insertOutboxRow(id, deliveryId, idempotencyKey, eventId, topic, partitionKey, payloadJson);
            return inserted == 1 ? OutboxEnqueueResult.ENQUEUED : OutboxEnqueueResult.ALREADY_ENQUEUED;
        });
    }

    public List<ClaimedOutboxEvent> claimPendingForPublish(
            String instanceId,
            long outboxLeaseSeconds,
            int maxAttempts,
            int batchSize
    ) {
        return requiresNewTx.execute(status -> jdbcClient.sql("""
                        WITH due AS (
                            SELECT id
                            FROM analysis_outbox_events
                            WHERE status = 'PENDING'
                              AND next_retry_at <= (clock_timestamp() AT TIME ZONE 'UTC')
                              AND attempt_count < :maxAttempts
                            ORDER BY next_retry_at ASC, created_at ASC
                            LIMIT :batchSize
                            FOR UPDATE SKIP LOCKED
                        )
                        UPDATE analysis_outbox_events o
                        SET status = 'PUBLISHING',
                            locked_by = :instanceId,
                            lease_expires_at = (clock_timestamp() AT TIME ZONE 'UTC')
                                               + make_interval(secs => CAST(:outboxLeaseSeconds AS DOUBLE PRECISION)),
                            fencing_token = o.fencing_token + 1,
                            attempt_count = o.attempt_count + 1,
                            updated_at = (clock_timestamp() AT TIME ZONE 'UTC')
                        FROM due
                        WHERE o.id = due.id
                        RETURNING o.id, o.delivery_id, o.idempotency_key, o.event_id, o.topic,
                                  o.partition_key, o.payload::text AS payload, o.attempt_count, o.fencing_token
                        """)
                .param("instanceId", instanceId)
                .param("outboxLeaseSeconds", outboxLeaseSeconds)
                .param("maxAttempts", maxAttempts)
                .param("batchSize", batchSize)
                .query((rs, rowNum) -> mapClaimed(rs))
                .list());
    }

    public List<ClaimedOutboxEvent> reclaimExpiredPublishing(
            String instanceId,
            long outboxLeaseSeconds,
            int maxAttempts,
            int batchSize
    ) {
        return requiresNewTx.execute(status -> jdbcClient.sql("""
                        WITH expired AS (
                            SELECT id
                            FROM analysis_outbox_events
                            WHERE status = 'PUBLISHING'
                              AND lease_expires_at IS NOT NULL
                              AND lease_expires_at <= (clock_timestamp() AT TIME ZONE 'UTC')
                              AND attempt_count < :maxAttempts
                            ORDER BY lease_expires_at ASC
                            LIMIT :batchSize
                            FOR UPDATE SKIP LOCKED
                        )
                        UPDATE analysis_outbox_events o
                        SET locked_by = :instanceId,
                            lease_expires_at = (clock_timestamp() AT TIME ZONE 'UTC')
                                               + make_interval(secs => CAST(:outboxLeaseSeconds AS DOUBLE PRECISION)),
                            fencing_token = o.fencing_token + 1,
                            attempt_count = o.attempt_count + 1,
                            updated_at = (clock_timestamp() AT TIME ZONE 'UTC')
                        FROM expired
                        WHERE o.id = expired.id
                        RETURNING o.id, o.delivery_id, o.idempotency_key, o.event_id, o.topic,
                                  o.partition_key, o.payload::text AS payload, o.attempt_count, o.fencing_token
                        """)
                .param("instanceId", instanceId)
                .param("outboxLeaseSeconds", outboxLeaseSeconds)
                .param("maxAttempts", maxAttempts)
                .param("batchSize", batchSize)
                .query((rs, rowNum) -> mapClaimed(rs))
                .list());
    }

    public int exhaustExpiredPublishing(int maxAttempts, int batchSize) {
        Integer count = requiresNewTx.execute(status -> jdbcClient.sql("""
                        WITH exhausted AS (
                            SELECT id
                            FROM analysis_outbox_events
                            WHERE status = 'PUBLISHING'
                              AND lease_expires_at IS NOT NULL
                              AND lease_expires_at <= (clock_timestamp() AT TIME ZONE 'UTC')
                              AND attempt_count >= :maxAttempts
                            ORDER BY lease_expires_at ASC
                            LIMIT :batchSize
                            FOR UPDATE SKIP LOCKED
                        )
                        UPDATE analysis_outbox_events o
                        SET status = 'FAILED',
                            fencing_token = o.fencing_token + 1,
                            locked_by = NULL,
                            lease_expires_at = NULL,
                            last_error = COALESCE(o.last_error, 'Outbox publish lease expired and max attempts exhausted'),
                            updated_at = (clock_timestamp() AT TIME ZONE 'UTC')
                        FROM exhausted
                        WHERE o.id = exhausted.id
                        """)
                .param("maxAttempts", maxAttempts)
                .param("batchSize", batchSize)
                .update());
        return count != null ? count : 0;
    }

    public FinalizeResult markPublishedFenced(UUID id, long fencingToken, String instanceId) {
        return requiresNewTx.execute(status -> {
            int updated = jdbcClient.sql("""
                            UPDATE analysis_outbox_events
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
                              AND lease_expires_at IS NOT NULL
                              AND lease_expires_at > (clock_timestamp() AT TIME ZONE 'UTC')
                            """)
                    .param("id", id)
                    .param("fencingToken", fencingToken)
                    .param("instanceId", instanceId)
                    .update();

            if (updated == 1) {
                return FinalizeResult.TRANSITIONED;
            }
            return resolveZeroRowFinalization(id, fencingToken, OutboxStatus.PUBLISHED);
        });
    }

    public FinalizeResult scheduleRetryFenced(
            UUID id,
            long fencingToken,
            String instanceId,
            double backoffSeconds,
            String errorMessage
    ) {
        return requiresNewTx.execute(status -> {
            int updated = jdbcClient.sql("""
                            UPDATE analysis_outbox_events
                            SET status = 'PENDING',
                                next_retry_at = (clock_timestamp() AT TIME ZONE 'UTC')
                                                + make_interval(secs => CAST(:backoffSeconds AS DOUBLE PRECISION)),
                                locked_by = NULL,
                                lease_expires_at = NULL,
                                last_error = :errorMessage,
                                updated_at = (clock_timestamp() AT TIME ZONE 'UTC')
                            WHERE id = :id
                              AND status = 'PUBLISHING'
                              AND fencing_token = :fencingToken
                              AND locked_by = :instanceId
                              AND lease_expires_at IS NOT NULL
                              AND lease_expires_at > (clock_timestamp() AT TIME ZONE 'UTC')
                            """)
                    .param("id", id)
                    .param("fencingToken", fencingToken)
                    .param("instanceId", instanceId)
                    .param("backoffSeconds", backoffSeconds)
                    .param("errorMessage", errorMessage)
                    .update();

            if (updated == 1) {
                return FinalizeResult.TRANSITIONED;
            }
            return resolveZeroRowFinalization(id, fencingToken, OutboxStatus.PENDING);
        });
    }

    public FinalizeResult markTerminalFailedFenced(
            UUID id,
            long fencingToken,
            String instanceId,
            String errorMessage
    ) {
        return requiresNewTx.execute(status -> {
            int updated = jdbcClient.sql("""
                            UPDATE analysis_outbox_events
                            SET status = 'FAILED',
                                locked_by = NULL,
                                lease_expires_at = NULL,
                                last_error = :errorMessage,
                                updated_at = (clock_timestamp() AT TIME ZONE 'UTC')
                            WHERE id = :id
                              AND status = 'PUBLISHING'
                              AND fencing_token = :fencingToken
                              AND locked_by = :instanceId
                              AND lease_expires_at IS NOT NULL
                              AND lease_expires_at > (clock_timestamp() AT TIME ZONE 'UTC')
                            """)
                    .param("id", id)
                    .param("fencingToken", fencingToken)
                    .param("instanceId", instanceId)
                    .param("errorMessage", errorMessage)
                    .update();

            if (updated == 1) {
                return FinalizeResult.TRANSITIONED;
            }
            return resolveZeroRowFinalization(id, fencingToken, OutboxStatus.FAILED);
        });
    }

    public int redriveFailed(UUID id) {
        Integer updated = requiresNewTx.execute(status -> jdbcClient.sql("""
                        UPDATE analysis_outbox_events
                        SET status = 'PENDING',
                            attempt_count = 0,
                            fencing_token = fencing_token + 1,
                            next_retry_at = (clock_timestamp() AT TIME ZONE 'UTC'),
                            locked_by = NULL,
                            lease_expires_at = NULL,
                            last_error = NULL,
                            updated_at = (clock_timestamp() AT TIME ZONE 'UTC')
                        WHERE id = :id
                          AND status = 'FAILED'
                        """)
                .param("id", id)
                .update());
        return updated != null ? updated : 0;
    }

    private int insertOutboxRow(
            UUID id,
            String deliveryId,
            String idempotencyKey,
            UUID eventId,
            String topic,
            String partitionKey,
            String payloadJson
    ) {
        return jdbcClient.sql("""
                        INSERT INTO analysis_outbox_events (
                            id, delivery_id, idempotency_key, event_id, topic, partition_key,
                            payload, status, attempt_count, fencing_token,
                            next_retry_at, created_at, updated_at
                        )
                        VALUES (
                            :id, :deliveryId, :idempotencyKey, :eventId, :topic, :partitionKey,
                            CAST(:payload AS jsonb), 'PENDING', 0, 0,
                            (clock_timestamp() AT TIME ZONE 'UTC'),
                            (clock_timestamp() AT TIME ZONE 'UTC'),
                            (clock_timestamp() AT TIME ZONE 'UTC')
                        )
                        ON CONFLICT (idempotency_key) DO NOTHING
                        """)
                .param("id", id)
                .param("deliveryId", deliveryId)
                .param("idempotencyKey", idempotencyKey)
                .param("eventId", eventId)
                .param("topic", topic)
                .param("partitionKey", partitionKey)
                .param("payload", payloadJson)
                .update();
    }

    private FinalizeResult resolveZeroRowFinalization(
            UUID id,
            long expectedFencingToken,
            OutboxStatus targetStatus
    ) {
        List<FinalizeResult> resolved = jdbcClient.sql("""
                        SELECT status, fencing_token
                        FROM analysis_outbox_events
                        WHERE id = :id
                        """)
                .param("id", id)
                .query((rs, rowNum) -> {
                    String status = rs.getString("status");
                    long token = rs.getLong("fencing_token");
                    if (targetStatus.name().equals(status) && token == expectedFencingToken) {
                        return FinalizeResult.ALREADY_FINALIZED_BY_SAME_TOKEN;
                    }
                    return FinalizeResult.OWNERSHIP_LOST;
                })
                .list();

        return resolved.stream().findFirst().orElse(FinalizeResult.OWNERSHIP_LOST);
    }

    private static ClaimedOutboxEvent mapClaimed(java.sql.ResultSet rs) throws java.sql.SQLException {
        return new ClaimedOutboxEvent(
                rs.getObject("id", UUID.class),
                rs.getString("delivery_id"),
                rs.getString("idempotency_key"),
                rs.getObject("event_id", UUID.class),
                rs.getString("topic"),
                rs.getString("partition_key"),
                rs.getString("payload"),
                rs.getInt("attempt_count"),
                rs.getLong("fencing_token")
        );
    }
}
