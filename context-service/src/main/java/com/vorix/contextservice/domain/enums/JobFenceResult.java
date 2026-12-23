package com.vorix.contextservice.domain.enums;

/**
 * Result of any fencing-token guarded job or outbox state transition.
 */
public enum JobFenceResult {
    TRANSITIONED,
    ALREADY_FINALIZED_BY_SAME_TOKEN,
    STALE_FENCING_TOKEN_OR_LEASE_LOST
}
