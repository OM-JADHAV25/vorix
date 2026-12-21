package com.vorix.contextservice.domain.enums;

/**
 * Approved Q-F3 index generation lifecycle states from contracts/db/vorix_context_db_foundation.sql.
 * FAILED is explicitly excluded; job failures belong in IndexingJobStatus.
 */
public enum IndexGenerationStatus {
    BUILDING,
    ACTIVE,
    SUPERSEDED,
    REVOKED
}
