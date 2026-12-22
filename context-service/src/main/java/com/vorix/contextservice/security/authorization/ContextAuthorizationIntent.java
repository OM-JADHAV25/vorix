package com.vorix.contextservice.security.authorization;

/**
 * Distinguishes read-only context queries from mutating context operations (e.g., manual reindex)
 * so archived project restrictions are strictly enforced.
 */
public enum ContextAuthorizationIntent {
    READ_CONTEXT,
    MUTATE_INDEX
}
