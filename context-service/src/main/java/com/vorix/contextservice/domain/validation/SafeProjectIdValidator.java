package com.vorix.contextservice.domain.validation;

/**
 * Enforces Vorix canonical projectId bounds (1..9007199254740991, IEEE-754 53-bit safe integer ceiling).
 */
public final class SafeProjectIdValidator {

    public static final long MAX_SAFE_PROJECT_ID = 9_007_199_254_740_991L;

    private SafeProjectIdValidator() {
    }

    public static void requireValid(Long projectId) {
        if (projectId == null || projectId <= 0L || projectId > MAX_SAFE_PROJECT_ID) {
            throw new IllegalArgumentException(
                    "projectId must be between 1 and " + MAX_SAFE_PROJECT_ID + " (53-bit safe integer ceiling)"
            );
        }
    }
}
