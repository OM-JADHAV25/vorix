package com.vorix.contextservice.domain.enums;

/**
 * Classifies job execution failures to distinguish retryable infrastructure faults
 * from permanent contract violations and revoked repository/project authority.
 */
public enum FailureCategory {
    TRANSIENT,
    RATE_LIMITED,
    PERMANENT,
    AUTHORITY_REVOKED
}
