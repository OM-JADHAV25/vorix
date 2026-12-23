package com.vorix.contextservice.ingestion.contract;

/**
 * Permanent contract violation thrown when an incoming Kafka event fails JSON parsing,
 * schema validation, or carries an unsupported event type/version.
 * Non-retryable: routed directly to topic DLQ without wedging business partitions.
 */
public class InvalidBusinessEventException extends RuntimeException {

    private final String reasonCode;

    public InvalidBusinessEventException(String reasonCode, String message) {
        super(message);
        this.reasonCode = reasonCode;
    }

    public InvalidBusinessEventException(String reasonCode, String message, Throwable cause) {
        super(message, cause);
        this.reasonCode = reasonCode;
    }

    public String getReasonCode() {
        return reasonCode;
    }
}
