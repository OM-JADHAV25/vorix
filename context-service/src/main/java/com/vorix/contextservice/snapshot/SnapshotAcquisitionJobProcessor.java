package com.vorix.contextservice.snapshot;

import com.vorix.contextservice.domain.model.IndexingJobRecord;
import com.vorix.contextservice.job.IndexingJobProcessor;
import com.vorix.contextservice.job.JobLeaseHandle;
import lombok.RequiredArgsConstructor;
import org.springframework.stereotype.Component;

/**
 * C4 IndexingJobProcessor binding SnapshotAcquisitionService to C3's IndexingJobExecutionEngine.
 * Checkpoints jobs durably into SNAPSHOT_READY so C5-C7 can resume from the verified staged snapshot.
 */
@Component
@RequiredArgsConstructor
public class SnapshotAcquisitionJobProcessor implements IndexingJobProcessor {

    private final SnapshotAcquisitionService snapshotAcquisitionService;

    @Override
    public JobExecutionOutcome execute(IndexingJobRecord job, JobLeaseHandle leaseHandle) {
        return snapshotAcquisitionService.acquireForJob(job, leaseHandle);
    }
}
