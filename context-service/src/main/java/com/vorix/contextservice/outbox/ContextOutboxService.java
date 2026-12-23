package com.vorix.contextservice.outbox;

import com.vorix.contextservice.ingestion.contract.VorixEventEnvelope;
import com.vorix.contextservice.job.JobLeaseLostException;
import com.vorix.contextservice.persistence.repository.ContextOutboxJdbcRepository;
import com.vorix.contextservice.persistence.repository.ContextOutboxJdbcRepository.OutboxEnqueueCommand;
import com.vorix.contextservice.persistence.repository.IndexingJobJdbcRepository;
import lombok.RequiredArgsConstructor;
import org.springframework.stereotype.Service;
import tools.jackson.databind.ObjectMapper;

import java.time.Instant;
import java.util.Map;
import java.util.Objects;
import java.util.UUID;

/**
 * Transactional outbox writer for Context Service-owned events.
 * Always executes inside the caller's active PostgreSQL transaction so business state
 * and outbox event persistence commit or roll back atomically.
 */
@Service
@RequiredArgsConstructor
public class ContextOutboxService {

    private final ContextOutboxJdbcRepository outboxRepository;
    private final IndexingJobJdbcRepository jobRepository;
    private final ObjectMapper objectMapper;

    /**
     * Job-fenced outbox enqueue (AUDIT-03 / AUDIT-04): verifies inside the caller's active
     * PostgreSQL transaction (FOR SHARE) that the worker holds the active lease (or just completed
     * the job with this exact fencingToken) and that project/repository lifecycle eligibility holds.
     * Throws JobLeaseLostException on stale/cancelled/revoked ownership so the transaction rolls back.
     */
    public boolean enqueueForOwnedJobInCurrentTransaction(
            UUID jobId,
            long fencingToken,
            String workerInstanceId,
            OutboxEventDraft draft
    ) {
        Objects.requireNonNull(jobId, "jobId must not be null");
        Objects.requireNonNull(workerInstanceId, "workerInstanceId must not be null");
        if (!jobRepository.verifyOwnedOrJustCompletedInCurrentTx(jobId, fencingToken, workerInstanceId)) {
            throw new JobLeaseLostException(
                    jobId, fencingToken,
                    "Refusing outbox enqueue for stale, cancelled, or lifecycle-revoked jobId=" + jobId
                            + " fencingToken=" + fencingToken
            );
        }
        return enqueueInCurrentTransaction(draft);
    }

    public boolean enqueueInCurrentTransaction(OutboxEventDraft draft) {
        Objects.requireNonNull(draft, "OutboxEventDraft must not be null");
        UUID eventId = draft.eventId() != null ? draft.eventId() : UUID.randomUUID();
        String idempotencyKey = (draft.idempotencyKey() != null && !draft.idempotencyKey().isBlank())
                ? draft.idempotencyKey()
                : draft.eventType() + ":" + draft.aggregateId() + ":" + eventId;

        VorixEventEnvelope<Map<String, Object>> envelope = new VorixEventEnvelope<>(
                eventId,
                draft.eventType(),
                VorixEventEnvelope.VERSION_2_0,
                Instant.now(),
                draft.correlationId(),
                draft.causationId(),
                idempotencyKey,
                draft.partitionKey(),
                draft.aggregateId(),
                draft.payload() != null ? draft.payload() : Map.of()
        );

        String envelopeJson = objectMapper.writeValueAsString(envelope);

        return outboxRepository.enqueueInCurrentTransaction(new OutboxEnqueueCommand(
                UUID.randomUUID(),
                idempotencyKey,
                eventId,
                draft.eventType(),
                VorixEventEnvelope.VERSION_2_0,
                draft.correlationId(),
                draft.causationId(),
                draft.aggregateType(),
                draft.aggregateId(),
                draft.topic(),
                draft.partitionKey(),
                envelopeJson
        ));
    }
}
