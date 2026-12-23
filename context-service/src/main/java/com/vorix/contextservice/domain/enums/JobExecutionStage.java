package com.vorix.contextservice.domain.enums;

/**
 * Persisted attempt-error stages matching V2 CHECK constraint on context_indexing_job_errors.stage.
 */
public enum JobExecutionStage {
    AUTHORITY_CHECK,
    SNAPSHOT_FETCH,
    PARSE,
    EMBED,
    PERSIST,
    ACTIVATE
}
