package com.vorix.contextservice.job;

import java.util.UUID;

/**
 * Thrown when a worker detects that its job lease expired or was fenced/superseded by another replica.
 */
public class JobLeaseLostException extends RuntimeException {

    private final UUID jobId;
    private final long fencingToken;

    public JobLeaseLostException(UUID jobId, long fencingToken, String message) {
        super(message);
        this.jobId = jobId;
        this.fencingToken = fencingToken;
    }

    public UUID getJobId() {
        return jobId;
    }

    public long getFencingToken() {
        return fencingToken;
    }
}
