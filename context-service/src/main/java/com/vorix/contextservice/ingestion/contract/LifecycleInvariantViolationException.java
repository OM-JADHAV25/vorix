package com.vorix.contextservice.ingestion.contract;

/**
 * Thrown when an incoming lifecycle event violates monotonic state invariants
 * (e.g. conflicting equal linkVersion with different state or projectId).
 * Non-retryable: routed to topic DLQ.
 */
public class LifecycleInvariantViolationException extends RuntimeException {

    public LifecycleInvariantViolationException(String message) {
        super(message);
    }
}
