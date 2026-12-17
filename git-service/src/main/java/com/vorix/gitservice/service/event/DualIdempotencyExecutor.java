package com.vorix.gitservice.service.event;

import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.stereotype.Component;
import org.springframework.transaction.PlatformTransactionManager;
import org.springframework.transaction.support.TransactionTemplate;

import java.util.UUID;

/**
 * Implements exact Revision 1.3 Q-D3 / R5 4-case dual-layer consumer idempotency
 * inside a single local PostgreSQL transaction (no check-then-insert race).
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
            // Case A: Existing eventId (exact transport duplicate / Kafka retry / DLQ replay)
            int eventInserted = jdbcClient.sql("""
                            INSERT INTO consumed_events (consumer_name, event_id, processed_at)
                            VALUES (:consumerName, :eventId, NOW())
                            ON CONFLICT (consumer_name, event_id) DO NOTHING
                            """)
                    .param("consumerName", consumerName)
                    .param("eventId", eventId)
                    .update();

            if (eventInserted == 0) {
                return IdempotencyOutcome.CASE_A_DUPLICATE_EVENT_ID;
            }

            // Case B: New eventId, existing idempotencyKey (republished logical operation)
            int opInserted = jdbcClient.sql("""
                            INSERT INTO processed_logical_operations (consumer_name, idempotency_key, first_event_id, processed_at)
                            VALUES (:consumerName, :idempotencyKey, :firstEventId, NOW())
                            ON CONFLICT (consumer_name, idempotency_key) DO NOTHING
                            """)
                    .param("consumerName", consumerName)
                    .param("idempotencyKey", idempotencyKey)
                    .param("firstEventId", eventId)
                    .update();

            if (opInserted == 0) {
                return IdempotencyOutcome.CASE_B_DUPLICATE_LOGICAL_OP;
            }

            // Case C: Both new -> run local business mutation in the same transaction.
            // Case D: Any exception rolls back consumed_events, processed_logical_operations, and mutation atomically.
            businessMutation.run();
            return IdempotencyOutcome.CASE_C_PROCESSED;
        });
    }
}
