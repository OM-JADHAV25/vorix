package com.vorix.contextservice.domain.enums;

/**
 * Tracks authoritative commit SHA provenance per C0 Correction #1:
 * C3 must resolve authoritative target commits through Git Service rather than trusting event SHAs blindly.
 */
public enum CommitResolutionSource {
    GIT_SERVICE_REF,
    GIT_SERVICE_COMPARE,
    CALLER_PINNED,
    PENDING_RESOLUTION
}
