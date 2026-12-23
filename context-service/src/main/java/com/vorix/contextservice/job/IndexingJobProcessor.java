package com.vorix.contextservice.job;

import com.vorix.contextservice.domain.enums.FailureCategory;
import com.vorix.contextservice.domain.enums.JobExecutionStage;
import com.vorix.contextservice.domain.model.IndexingJobRecord;
import com.vorix.contextservice.outbox.OutboxEventDraft;

import java.util.Objects;
import java.util.UUID;

/**
 * Pluggable job execution SPI coordinated by IndexingJobExecutionEngine.
 *
 * In C4, SnapshotAcquisitionJobProcessor acquires & stages the immutable repository snapshot
 * and checkpoints the job into SNAPSHOT_READY (without falsely marking the full indexing job
 * COMPLETED before C5-C7 run). C7's full pipeline orchestrator will complete jobs end-to-end.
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
            OutboxEventDraft outboxEvent,
            UUID checkpointedSnapshotId
    ) {
        public static JobExecutionOutcome succeeded() {
            return new JobExecutionOutcome(true, null, null, null, null, null, null, null);
        }

        public static JobExecutionOutcome succeededWithOutbox(OutboxEventDraft outboxEvent) {
            return new JobExecutionOutcome(true, null, null, null, null, null, outboxEvent, null);
        }

        public static JobExecutionOutcome checkpointedSnapshot(UUID snapshotId) {
            Objects.requireNonNull(snapshotId, "snapshotId must not be null");
            return new JobExecutionOutcome(true, null, null, null, null, null, null, snapshotId);
        }

        public static JobExecutionOutcome retryableFailure(
                JobExecutionStage stage,
                String errorCode,
                String detail,
                Integer retryAfterSeconds
        ) {
            FailureCategory cat = retryAfterSeconds != null && retryAfterSeconds > 0
                    ? FailureCategory.RATE_LIMITED : FailureCategory.TRANSIENT;
            return new JobExecutionOutcome(false, cat, stage, errorCode, detail, retryAfterSeconds, null, null);
        }

        public static JobExecutionOutcome permanentFailure(
                JobExecutionStage stage,
                String errorCode,
                String detail
        ) {
            return new JobExecutionOutcome(false, FailureCategory.PERMANENT, stage, errorCode, detail, null, null, null);
        }

        public static JobExecutionOutcome authorityRevoked(String errorCode, String detail) {
            return new JobExecutionOutcome(false, FailureCategory.AUTHORITY_REVOKED,
                    JobExecutionStage.AUTHORITY_CHECK, errorCode, detail, null, null, null);
        }
    }
}
