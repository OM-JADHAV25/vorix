package com.vorix.contextservice.domain.enums;

public enum IndexingJobStatus {
    DEFERRED_AWAITING_LINK,
    QUEUED,
    RUNNING,
    RETRY_WAIT,
    SNAPSHOT_READY,
    COMPLETED,
    FAILED,
    CANCELLED
}
