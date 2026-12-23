package com.vorix.contextservice.job;

import com.vorix.contextservice.domain.enums.FailureCategory;
import com.vorix.contextservice.domain.enums.JobExecutionStage;
import com.vorix.contextservice.domain.model.IndexingJobRecord;
import com.vorix.contextservice.outbox.OutboxEventDraft;

/**
 * Pluggable job execution SPI coordinated by IndexingJobExecutionEngine.
 *
 * In C3 standalone runtime, no fake indexing processor is registered so queued jobs are never
 * falsely marked completed before C4-C7 exist. Controlled test executors in C3 integration tests
 * and the future C7 IndexingPipelineOrchestrator implement this interface.
 */
@FunctionalInterface
public interface IndexingJobProcessor {

    JobExecutionOutcome execute(IndexingJobRecord job, JobLeaseHandle leaseHandle) throws Exception;

    record JobExecutionOutcome(
            boolean success,
            FailureCategory failureCategory,
            JobExecutionStage stage,
            String errorCode,
            String detail,
            Integer retryAfterSeconds,
            OutboxEventDraft outboxEvent
    ) {
        public static JobExecutionOutcome succeeded() {
            return new JobExecutionOutcome(true, null, null, null, null, null, null);
        }

        public static JobExecutionOutcome succeededWithOutbox(OutboxEventDraft outboxEvent) {
            return new JobExecutionOutcome(true, null, null, null, null, null, outboxEvent);
        }

        public static JobExecutionOutcome retryableFailure(
                JobExecutionStage stage,
                String errorCode,
                String detail,
                Integer retryAfterSeconds
        ) {
            FailureCategory cat = retryAfterSeconds != null && retryAfterSeconds > 0
                    ? FailureCategory.RATE_LIMITED : FailureCategory.TRANSIENT;
            return new JobExecutionOutcome(false, cat, stage, errorCode, detail, retryAfterSeconds, null);
        }

        public static JobExecutionOutcome permanentFailure(
                JobExecutionStage stage,
                String errorCode,
                String detail
        ) {
            return new JobExecutionOutcome(false, FailureCategory.PERMANENT, stage, errorCode, detail, null, null);
        }

        public static JobExecutionOutcome authorityRevoked(String errorCode, String detail) {
            return new JobExecutionOutcome(false, FailureCategory.AUTHORITY_REVOKED,
                    JobExecutionStage.AUTHORITY_CHECK, errorCode, detail, null, null);
        }
    }
}
