package com.vorix.contextservice.security.jwt;

/**
 * Signals that a cryptographically verified emergency signing-key revocation manifest
 * could not be durably persisted to PostgreSQL jwt_revocation_state.
 *
 * Distinct from invalid/forged/stale JWS events so Kafka consumption never silently
 * acknowledges or discards unpersisted revocations while avoiding infinite retries on poison records.
 */
public class RevocationPersistenceException extends RuntimeException {

    public RevocationPersistenceException(String message) {
        super(message);
    }

    public RevocationPersistenceException(String message, Throwable cause) {
        super(message, cause);
    }
}
