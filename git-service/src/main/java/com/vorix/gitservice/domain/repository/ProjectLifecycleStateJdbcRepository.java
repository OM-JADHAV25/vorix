package com.vorix.gitservice.domain.repository;

import com.vorix.gitservice.exception.LifecycleInvariantViolationException;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.stereotype.Repository;

import java.util.List;
import java.util.Optional;
import java.util.UUID;

/**
 * Revision 1.3 Q-D2 atomic PostgreSQL lifecycle state initialization & monotonic version upsert.
 */
@Repository
public class ProjectLifecycleStateJdbcRepository {

    public enum UpsertOutcome {
        ACCEPTED,
        STALE_REJECTED,
        IDEMPOTENT_SAME_VERSION
    }

    public record LifecycleStateRow(Long projectId, long lifecycleVersion, String status) {
    }

    private final JdbcClient jdbcClient;

    public ProjectLifecycleStateJdbcRepository(JdbcClient jdbcClient) {
        this.jdbcClient = jdbcClient;
    }

    public UpsertOutcome upsertMonotonic(
            Long projectId,
            long lifecycleVersion,
            String targetStatus,
            UUID eventId
    ) {
        List<LifecycleStateRow> applied = jdbcClient.sql("""
                        INSERT INTO git_project_lifecycle_state (
                            project_id, lifecycle_version, status, last_event_id, updated_at
                        )
                        VALUES (:projectId, :lifecycleVersion, :status, :eventId, NOW())
                        ON CONFLICT (project_id) DO UPDATE
                            SET lifecycle_version = EXCLUDED.lifecycle_version,
                                status = EXCLUDED.status,
                                last_event_id = EXCLUDED.last_event_id,
                                updated_at = NOW()
                            WHERE git_project_lifecycle_state.lifecycle_version < EXCLUDED.lifecycle_version
                        RETURNING project_id, lifecycle_version, status
                        """)
                .param("projectId", projectId)
                .param("lifecycleVersion", lifecycleVersion)
                .param("status", targetStatus)
                .param("eventId", eventId)
                .query((rs, rowNum) -> new LifecycleStateRow(
                        rs.getLong("project_id"),
                        rs.getLong("lifecycle_version"),
                        rs.getString("status")
                ))
                .list();

        if (!applied.isEmpty()) {
            return UpsertOutcome.ACCEPTED;
        }

        // 0 rows returned -> inspect existing row inside the same transaction
        LifecycleStateRow existing = findByProjectId(projectId)
                .orElseThrow(() -> new IllegalStateException("Expected existing lifecycle state row for projectId=" + projectId));

        if (existing.lifecycleVersion() > lifecycleVersion) {
            return UpsertOutcome.STALE_REJECTED;
        }
        if (existing.lifecycleVersion() == lifecycleVersion) {
            if (existing.status().equals(targetStatus)) {
                return UpsertOutcome.IDEMPOTENT_SAME_VERSION;
            }
            throw new LifecycleInvariantViolationException(
                    "Conflicting equal-version lifecycle state for projectId=" + projectId
                            + ", version=" + lifecycleVersion
                            + ", existingStatus=" + existing.status()
                            + ", incomingStatus=" + targetStatus
            );
        }
        return UpsertOutcome.STALE_REJECTED;
    }

    public Optional<LifecycleStateRow> findByProjectId(Long projectId) {
        return jdbcClient.sql("SELECT project_id, lifecycle_version, status FROM git_project_lifecycle_state WHERE project_id = :projectId")
                .param("projectId", projectId)
                .query((rs, rowNum) -> new LifecycleStateRow(
                        rs.getLong("project_id"),
                        rs.getLong("lifecycle_version"),
                        rs.getString("status")
                ))
                .optional();
    }
}
