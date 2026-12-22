package com.vorix.contextservice.security.authorization;

/**
 * Authoritative Project Service lifecycle statuses returned by /internal/v1/projects/**.
 */
public enum RemoteProjectStatus {
    ACTIVE,
    ANALYZING,
    ARCHIVED,
    DELETED
}
