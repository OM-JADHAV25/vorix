package com.vorix.gitservice.domain.repository;

import com.vorix.gitservice.domain.enums.FinalizeResult;
import com.vorix.gitservice.domain.enums.WebhookStatus;
import lombok.RequiredArgsConstructor;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.stereotype.Repository;

import java.time.LocalDateTime;
import java.util.List;
import java.util.Optional;
import java.util.UUID;

@Repository
@RequiredArgsConstructor
public class WebhookLeaseJdbcRepository {

    private final JdbcClient jdbcClient;

    public record ClaimSnapshot(long fencingToken, int attemptCount) {
    }

    public record ReclaimedWebhookEvent(
            String deliveryId,
            String eventType,
            String payload,
            long fencingToken,
            int attemptCount
    ) {
    }

    public void insertProcessing(
            UUID id,
            String deliveryId,
            String eventType,
            String payload,
            String instanceId,
            long leaseSeconds
    ) {
        jdbcClient.sql("""
                        INSERT INTO webhook_events (
                            id, delivery_id, event_type, payload, status,
                            received_at, updated_at, attempt_count,
                            locked_by, locked_at, lease_expires_at, fencing_token
                        )
                        VALUES (
                            :id, :deliveryId, :eventType, CAST(:payload AS jsonb), 'PROCESSING',
                            (clock_timestamp() AT TIME ZONE 'UTC'),
                            (clock_timestamp() AT TIME ZONE 'UTC'),
                            1,
                            :instanceId,
                            (clock_timestamp() AT TIME ZONE 'UTC'),
                            (clock_timestamp() AT TIME ZONE 'UTC') + make_interval(secs => CAST(:leaseSeconds AS DOUBLE PRECISION)),
                            1
                        )
                        """)
                .param("id", id)
                .param("deliveryId", deliveryId)
                .param("eventType", eventType)
                .param("payload", payload)
                .param("instanceId", instanceId)
                .param("leaseSeconds", leaseSeconds)
                .update();
    }

    public Optional<ClaimSnapshot> claimExistingForProcessing(
            String deliveryId,
            String instanceId,
            long leaseSeconds,
            int maxAttempts,
            boolean inlineReclaimEnabled
    ) {
        List<ClaimSnapshot> rows = jdbcClient.sql("""
                        UPDATE webhook_events
                        SET status = 'PROCESSING',
                            attempt_count = attempt_count + 1,
                            fencing_token = fencing_token + 1,
                            locked_by = :instanceId,
                            locked_at = (clock_timestamp() AT TIME ZONE 'UTC'),
                            lease_expires_at = (clock_timestamp() AT TIME ZONE 'UTC')
                                               + make_interval(secs => CAST(:leaseSeconds AS DOUBLE PRECISION)),
                            error_message = NULL,
                            updated_at = (clock_timestamp() AT TIME ZONE 'UTC')
                        WHERE delivery_id = :deliveryId
                          AND attempt_count < :maxAttempts
                          AND (
                            status IN ('PENDING', 'FAILED')
                            OR (
                              :inlineReclaimEnabled = TRUE
                              AND status = 'PROCESSING'
                              AND lease_expires_at IS NOT NULL
                              AND lease_expires_at <= (clock_timestamp() AT TIME ZONE 'UTC')
                            )
                          )
                        RETURNING fencing_token, attempt_count
                        """)
                .param("deliveryId", deliveryId)
                .param("instanceId", instanceId)
                .param("leaseSeconds", leaseSeconds)
                .param("maxAttempts", maxAttempts)
                .param("inlineReclaimEnabled", inlineReclaimEnabled)
                .query((rs, rowNum) -> new ClaimSnapshot(
                        rs.getLong("fencing_token"),
                        rs.getInt("attempt_count")
                ))
                .list();

        return rows.stream().findFirst();
    }

    public int renewLease(
            String deliveryId,
            long fencingToken,
            String instanceId,
            long leaseSeconds
    ) {
        return jdbcClient.sql("""
                        UPDATE webhook_events
                        SET lease_expires_at = (clock_timestamp() AT TIME ZONE 'UTC')
                                               + make_interval(secs => CAST(:leaseSeconds AS DOUBLE PRECISION)),
                            updated_at = (clock_timestamp() AT TIME ZONE 'UTC')
                        WHERE delivery_id = :deliveryId
                          AND status = 'PROCESSING'
                          AND fencing_token = :fencingToken
                          AND locked_by = :instanceId
                          AND lease_expires_at IS NOT NULL
                          AND lease_expires_at > (clock_timestamp() AT TIME ZONE 'UTC')
                        """)
                .param("deliveryId", deliveryId)
                .param("fencingToken", fencingToken)
                .param("instanceId", instanceId)
                .param("leaseSeconds", leaseSeconds)
                .update();
    }

    public FinalizeResult markProcessedFenced(
            String deliveryId,
            long fencingToken,
            String instanceId
    ) {
        int updated = jdbcClient.sql("""
                        UPDATE webhook_events
                        SET status = 'PROCESSED',
                            processed_at = (clock_timestamp() AT TIME ZONE 'UTC'),
                            locked_by = NULL,
                            lease_expires_at = NULL,
                            error_message = NULL,
                            updated_at = (clock_timestamp() AT TIME ZONE 'UTC')
                        WHERE delivery_id = :deliveryId
                          AND status = 'PROCESSING'
                          AND fencing_token = :fencingToken
                          AND locked_by = :instanceId
                          AND lease_expires_at IS NOT NULL
                          AND lease_expires_at > (clock_timestamp() AT TIME ZONE 'UTC')
                        """)
                .param("deliveryId", deliveryId)
                .param("fencingToken", fencingToken)
                .param("instanceId", instanceId)
                .update();

        if (updated == 1) {
            return FinalizeResult.TRANSITIONED;
        }
        return resolveZeroRowFinalization(deliveryId, fencingToken, WebhookStatus.PROCESSED);
    }

    public FinalizeResult markFailedFenced(
            String deliveryId,
            long fencingToken,
            String instanceId,
            String errorMessage
    ) {
        int updated = jdbcClient.sql("""
                        UPDATE webhook_events
                        SET status = 'FAILED',
                            locked_by = NULL,
                            lease_expires_at = NULL,
                            error_message = :errorMessage,
                            updated_at = (clock_timestamp() AT TIME ZONE 'UTC')
                        WHERE delivery_id = :deliveryId
                          AND status = 'PROCESSING'
                          AND fencing_token = :fencingToken
                          AND locked_by = :instanceId
                          AND lease_expires_at IS NOT NULL
                          AND lease_expires_at > (clock_timestamp() AT TIME ZONE 'UTC')
                        """)
                .param("deliveryId", deliveryId)
                .param("fencingToken", fencingToken)
                .param("instanceId", instanceId)
                .param("errorMessage", errorMessage)
                .update();

        if (updated == 1) {
            return FinalizeResult.TRANSITIONED;
        }
        return resolveZeroRowFinalization(deliveryId, fencingToken, WebhookStatus.FAILED);
    }

    public List<ReclaimedWebhookEvent> reclaimExpiredProcessingBatch(
            String instanceId,
            long leaseSeconds,
            int maxAttempts,
            int batchSize
    ) {
        return jdbcClient.sql("""
                        WITH expired AS (
                            SELECT id
                            FROM webhook_events
                            WHERE status = 'PROCESSING'
                              AND lease_expires_at IS NOT NULL
                              AND lease_expires_at <= (clock_timestamp() AT TIME ZONE 'UTC')
                              AND attempt_count < :maxAttempts
                            ORDER BY lease_expires_at ASC
                            LIMIT :batchSize
                            FOR UPDATE SKIP LOCKED
                        )
                        UPDATE webhook_events w
                        SET attempt_count = w.attempt_count + 1,
                            fencing_token = w.fencing_token + 1,
                            locked_by = :instanceId,
                            locked_at = (clock_timestamp() AT TIME ZONE 'UTC'),
                            lease_expires_at = (clock_timestamp() AT TIME ZONE 'UTC')
                                               + make_interval(secs => CAST(:leaseSeconds AS DOUBLE PRECISION)),
                            error_message = NULL,
                            updated_at = (clock_timestamp() AT TIME ZONE 'UTC')
                        FROM expired
                        WHERE w.id = expired.id
                        RETURNING w.delivery_id, w.event_type, w.payload::text AS payload, w.fencing_token, w.attempt_count
                        """)
                .param("instanceId", instanceId)
                .param("leaseSeconds", leaseSeconds)
                .param("maxAttempts", maxAttempts)
                .param("batchSize", batchSize)
                .query((rs, rowNum) -> new ReclaimedWebhookEvent(
                        rs.getString("delivery_id"),
                        rs.getString("event_type"),
                        rs.getString("payload"),
                        rs.getLong("fencing_token"),
                        rs.getInt("attempt_count")
                ))
                .list();
    }

    public int exhaustExpiredProcessingBatch(int maxAttempts, int batchSize) {
        return jdbcClient.sql("""
                        WITH exhausted AS (
                            SELECT id
                            FROM webhook_events
                            WHERE status = 'PROCESSING'
                              AND lease_expires_at IS NOT NULL
                              AND lease_expires_at <= (clock_timestamp() AT TIME ZONE 'UTC')
                              AND attempt_count >= :maxAttempts
                            ORDER BY lease_expires_at ASC
                            LIMIT :batchSize
                            FOR UPDATE SKIP LOCKED
                        )
                        UPDATE webhook_events w
                        SET status = 'FAILED',
                            fencing_token = w.fencing_token + 1,
                            locked_by = NULL,
                            lease_expires_at = NULL,
                            error_message = 'Processing lease expired and max recovery attempts exhausted',
                            updated_at = (clock_timestamp() AT TIME ZONE 'UTC')
                        FROM exhausted
                        WHERE w.id = exhausted.id
                        """)
                .param("maxAttempts", maxAttempts)
                .param("batchSize", batchSize)
                .update();
    }

    public int redriveFailed(String deliveryId) {
        return jdbcClient.sql("""
                        UPDATE webhook_events
                        SET status = 'PENDING',
                            attempt_count = 0,
                            fencing_token = fencing_token + 1,
                            error_message = NULL,
                            locked_by = NULL,
                            locked_at = NULL,
                            lease_expires_at = NULL,
                            updated_at = (clock_timestamp() AT TIME ZONE 'UTC')
                        WHERE delivery_id = :deliveryId
                          AND status = 'FAILED'
                        """)
                .param("deliveryId", deliveryId)
                .update();
    }

    public LocalDateTime fetchWallClockUtc() {
        return jdbcClient.sql("SELECT (clock_timestamp() AT TIME ZONE 'UTC')")
                .query(LocalDateTime.class)
                .single();
    }

    private FinalizeResult resolveZeroRowFinalization(
            String deliveryId,
            long expectedFencingToken,
            WebhookStatus targetStatus
    ) {
        List<FinalizeResult> resolved = jdbcClient.sql("""
                        SELECT status, fencing_token
                        FROM webhook_events
                        WHERE delivery_id = :deliveryId
                        """)
                .param("deliveryId", deliveryId)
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
}
