package com.vorix.contextservice.ingestion.idempotency;

import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.stereotype.Component;
import org.springframework.transaction.PlatformTransactionManager;
import org.springframework.transaction.support.TransactionTemplate;

import java.util.UUID;

/**
 * Implements Vorix CB01 Q-D3 / R5 4-case atomic dual-layer consumer idempotency inside a single
 * PostgreSQL transaction using C1's consumed_events and processed_logical_operations tables.
 *
 * - Case A: Duplicate eventId -> returns CASE_A_DUPLICATE_EVENT_ID without re-executing mutation.
 * - Case B: New eventId, existing idempotencyKey -> returns CASE_B_DUPLICATE_LOGICAL_OP without mutation.
 * - Case C: Both new -> executes businessMutation atomically in the same transaction.
 * - Case D: Any exception in businessMutation rolls back both inbox tables and domain writes atomically.
 */
@Component
public class DualIdempotencyExecutor {

    public enum IdempotencyOutcome {
        CASE_A_DUPLICATE_EVENT_ID,
        CASE_B_DUPLICATE_LOGICAL_OP,
        CASE_C_PROCESSED
    }

    private final JdbcClient jdbcClient;
    private final TransactionTemplate transactionTemplate;

    public DualIdempotencyExecutor(
            JdbcClient jdbcClient,
            PlatformTransactionManager transactionManager
    ) {
        this.jdbcClient = jdbcClient;
        this.transactionTemplate = new TransactionTemplate(transactionManager);
    }

    public IdempotencyOutcome executeAtomically(
            String consumerName,
            UUID eventId,
            String idempotencyKey,
            Runnable businessMutation
    ) {
        return transactionTemplate.execute(status -> {
            int eventInserted = jdbcClient.sql("""
                            INSERT INTO consumed_events (consumer_name, event_id, processed_at)
                            VALUES (:consumerName, :eventId, clock_timestamp())
                            ON CONFLICT (consumer_name, event_id) DO NOTHING
                            """)
                    .param("consumerName", consumerName)
                    .param("eventId", eventId)
                    .update();

            if (eventInserted == 0) {
                return IdempotencyOutcome.CASE_A_DUPLICATE_EVENT_ID;
            }

            int opInserted = jdbcClient.sql("""
                            INSERT INTO processed_logical_operations (
                                consumer_name, idempotency_key, first_event_id, processed_at
                            )
                            VALUES (:consumerName, :idempotencyKey, :firstEventId, clock_timestamp())
                            ON CONFLICT (consumer_name, idempotency_key) DO NOTHING
                            """)
                    .param("consumerName", consumerName)
                    .param("idempotencyKey", idempotencyKey)
                    .param("firstEventId", eventId)
                    .update();

            if (opInserted == 0) {
                return IdempotencyOutcome.CASE_B_DUPLICATE_LOGICAL_OP;
            }

            businessMutation.run();
            return IdempotencyOutcome.CASE_C_PROCESSED;
        });
    }
}
