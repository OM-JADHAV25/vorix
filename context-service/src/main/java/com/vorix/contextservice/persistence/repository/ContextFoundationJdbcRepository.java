package com.vorix.contextservice.persistence.repository;

import com.vorix.contextservice.domain.enums.IndexGenerationStatus;
import com.vorix.contextservice.domain.enums.ProjectLifecycleStatus;
import com.vorix.contextservice.domain.enums.RepositoryLinkStatus;
import com.vorix.contextservice.domain.model.BranchIndexStateRecord;
import com.vorix.contextservice.domain.model.IndexGenerationRecord;
import com.vorix.contextservice.domain.validation.SafeProjectIdValidator;
import com.vorix.contextservice.domain.validation.ShaHexValidator;
import lombok.RequiredArgsConstructor;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.stereotype.Repository;
import org.springframework.transaction.annotation.Transactional;

import java.sql.Timestamp;
import java.time.Instant;
import java.util.Optional;
import java.util.UUID;

/**
 * Foundational JDBC persistence operations for V1 Q-F3 foundation tables.
 */
@Repository
@RequiredArgsConstructor
public class ContextFoundationJdbcRepository {

    private static final long PROJECT_ADVISORY_LOCK_NAMESPACE = 0x1000_0000_0000_0000L;
    private static final long REPOSITORY_ADVISORY_LOCK_NAMESPACE = 0x2000_0000_0000_0000L;
    private static final long LOWER_60_BITS_MASK = 0x0FFF_FFFF_FFFF_FFFFL;

    private final JdbcClient jdbcClient;

    /**
     * Acquires a transaction-scoped PostgreSQL advisory lock for a single project aggregate (AUDIT-02).
     * Exact 1-to-1 mapping across SafeProjectIdValidator range [1 .. 2^53-1] in namespace 0x1...
     * Always acquire project aggregate lock BEFORE repository aggregate lock to prevent deadlocks.
     */
    public void lockProjectAggregateInCurrentTx(long projectId) {
        SafeProjectIdValidator.requireValid(projectId);
        long lockKey = PROJECT_ADVISORY_LOCK_NAMESPACE | projectId;
        jdbcClient.sql("SELECT pg_advisory_xact_lock(:key)")
                .param("key", lockKey)
                .query((rs, rowNum) -> null)
                .list();
    }

    /**
     * Acquires a transaction-scoped PostgreSQL advisory lock for a single repository aggregate (AUDIT-02).
     * Serializes concurrent cross-replica events for the same repository even before the first row
     * exists in context_repository_state, without introducing any global lock across unrelated repos.
     */
    public void lockRepositoryAggregateInCurrentTx(UUID repositoryId) {
        long hash60 = (repositoryId.getMostSignificantBits() ^ repositoryId.getLeastSignificantBits()) & LOWER_60_BITS_MASK;
        long lockKey = REPOSITORY_ADVISORY_LOCK_NAMESPACE | hash60;
        jdbcClient.sql("SELECT pg_advisory_xact_lock(:key)")
                .param("key", lockKey)
                .query((rs, rowNum) -> null)
                .list();
    }

    public int upsertProjectLifecycleState(
            long projectId,
            long lifecycleVersion,
            ProjectLifecycleStatus status,
            UUID lastEventId
    ) {
        SafeProjectIdValidator.requireValid(projectId);
        return jdbcClient.sql("""
                        INSERT INTO context_project_lifecycle_state (
                            project_id, lifecycle_version, status, last_event_id, updated_at
                        )
                        VALUES (:projectId, :lifecycleVersion, :status, :lastEventId, NOW())
                        ON CONFLICT (project_id) DO UPDATE
                        SET lifecycle_version = EXCLUDED.lifecycle_version,
                            status = EXCLUDED.status,
                            last_event_id = EXCLUDED.last_event_id,
                            updated_at = NOW()
                        WHERE context_project_lifecycle_state.lifecycle_version < EXCLUDED.lifecycle_version
                        """)
                .param("projectId", projectId)
                .param("lifecycleVersion", lifecycleVersion)
                .param("status", status.name())
                .param("lastEventId", lastEventId)
                .update();
    }

    public record LockedProjectLifecycle(long projectId, long lifecycleVersion, ProjectLifecycleStatus status) {
    }

    public record LockedRepositoryState(
            UUID repositoryId,
            Long currentProjectId,
            long highestSeenLinkVersion,
            RepositoryLinkStatus status
    ) {
    }

    public Optional<ProjectLifecycleStatus> findProjectLifecycleStatus(long projectId) {
        SafeProjectIdValidator.requireValid(projectId);
        return jdbcClient.sql("""
                        SELECT status
                        FROM context_project_lifecycle_state
                        WHERE project_id = :projectId
                        """)
                .param("projectId", projectId)
                .query(String.class)
                .optional()
                .map(ProjectLifecycleStatus::valueOf);
    }

    public int upsertRepositoryState(
            UUID repositoryId,
            Long currentProjectId,
            long highestSeenLinkVersion,
            RepositoryLinkStatus status
    ) {
        if (currentProjectId != null) {
            SafeProjectIdValidator.requireValid(currentProjectId);
        }
        return jdbcClient.sql("""
                        INSERT INTO context_repository_state (
                            repository_id, current_project_id, highest_seen_link_version, status, updated_at
                        )
                        VALUES (:repositoryId, :currentProjectId, :highestSeenLinkVersion, :status, NOW())
                        ON CONFLICT (repository_id) DO UPDATE
                        SET current_project_id = EXCLUDED.current_project_id,
                            highest_seen_link_version = EXCLUDED.highest_seen_link_version,
                            status = EXCLUDED.status,
                            updated_at = NOW()
                        WHERE context_repository_state.highest_seen_link_version < EXCLUDED.highest_seen_link_version
                        """)
                .param("repositoryId", repositoryId)
                .param("currentProjectId", currentProjectId)
                .param("highestSeenLinkVersion", highestSeenLinkVersion)
                .param("status", status.name())
                .update();
    }

    public int insertBuildingGeneration(
            UUID generationId,
            long projectId,
            UUID repositoryId,
            long linkVersion,
            String refName,
            String targetCommitSha
    ) {
        SafeProjectIdValidator.requireValid(projectId);
        ShaHexValidator.requireNonZeroSha1Hex40(targetCommitSha, "targetCommitSha");
        return jdbcClient.sql("""
                        INSERT INTO context_index_generations (
                            generation_id, project_id, repository_id, link_version,
                            ref_name, target_commit_sha, status, created_at, updated_at
                        )
                        VALUES (
                            :generationId, :projectId, :repositoryId, :linkVersion,
                            :refName, :targetCommitSha, 'BUILDING', NOW(), NOW()
                        )
                        """)
                .param("generationId", generationId)
                .param("projectId", projectId)
                .param("repositoryId", repositoryId)
                .param("linkVersion", linkVersion)
                .param("refName", refName)
                .param("targetCommitSha", targetCommitSha)
                .update();
    }

    public int bootstrapBranchState(UUID repositoryId, long linkVersion, String refName) {
        return jdbcClient.sql("""
                        INSERT INTO context_branch_index_state (
                            repository_id, link_version, ref_name, activation_seq, updated_at
                        )
                        VALUES (:repositoryId, :linkVersion, :refName, 0, NOW())
                        ON CONFLICT (repository_id, link_version, ref_name) DO NOTHING
                        """)
                .param("repositoryId", repositoryId)
                .param("linkVersion", linkVersion)
                .param("refName", refName)
                .update();
    }

    /**
     * Executes Q-F3 atomic compare-and-set branch activation on context_branch_index_state.
     * Returns the incremented activation_seq if CAS won, or empty if observedSeq was stale.
     */
    @Transactional
    public Optional<Long> tryCompareAndSetActiveGeneration(
            UUID repositoryId,
            long linkVersion,
            String refName,
            long observedActivationSeq,
            UUID previousGenerationId,
            UUID newGenerationId,
            String targetCommitSha
    ) {
        ShaHexValidator.requireNonZeroSha1Hex40(targetCommitSha, "targetCommitSha");
        Optional<Long> newSeq = jdbcClient.sql("""
                        UPDATE context_branch_index_state
                        SET active_generation_id = :newGenerationId,
                            active_commit_sha = :targetCommitSha,
                            activation_seq = activation_seq + 1,
                            updated_at = NOW()
                        WHERE repository_id = :repositoryId
                          AND link_version = :linkVersion
                          AND ref_name = :refName
                          AND activation_seq = :observedActivationSeq
                        RETURNING activation_seq
                        """)
                .param("newGenerationId", newGenerationId)
                .param("targetCommitSha", targetCommitSha)
                .param("repositoryId", repositoryId)
                .param("linkVersion", linkVersion)
                .param("refName", refName)
                .param("observedActivationSeq", observedActivationSeq)
                .query(Long.class)
                .optional();

        if (newSeq.isEmpty()) {
            return Optional.empty();
        }

        jdbcClient.sql("""
                        UPDATE context_index_generations
                        SET status = 'ACTIVE',
                            updated_at = NOW()
                        WHERE generation_id = :newGenerationId
                          AND status = 'BUILDING'
                        """)
                .param("newGenerationId", newGenerationId)
                .update();

        if (previousGenerationId != null && !previousGenerationId.equals(newGenerationId)) {
            jdbcClient.sql("""
                            UPDATE context_index_generations
                            SET status = 'SUPERSEDED',
                                updated_at = NOW()
                            WHERE generation_id = :previousGenerationId
                              AND status = 'ACTIVE'
                            """)
                    .param("previousGenerationId", previousGenerationId)
                    .update();
        }

        return newSeq;
    }

    public Optional<BranchIndexStateRecord> findBranchState(UUID repositoryId, long linkVersion, String refName) {
        return jdbcClient.sql("""
                        SELECT repository_id, link_version, ref_name,
                               active_generation_id, active_commit_sha, activation_seq, updated_at
                        FROM context_branch_index_state
                        WHERE repository_id = :repositoryId
                          AND link_version = :linkVersion
                          AND ref_name = :refName
                        """)
                .param("repositoryId", repositoryId)
                .param("linkVersion", linkVersion)
                .param("refName", refName)
                .query((rs, rowNum) -> new BranchIndexStateRecord(
                        rs.getObject("repository_id", UUID.class),
                        rs.getLong("link_version"),
                        rs.getString("ref_name"),
                        rs.getObject("active_generation_id", UUID.class),
                        rs.getString("active_commit_sha"),
                        rs.getLong("activation_seq"),
                        toInstant(rs.getTimestamp("updated_at"))
                ))
                .optional();
    }

    public Optional<IndexGenerationRecord> findGeneration(UUID generationId) {
        return jdbcClient.sql("""
                        SELECT generation_id, project_id, repository_id, link_version,
                               ref_name, target_commit_sha, status, created_at, updated_at
                        FROM context_index_generations
                        WHERE generation_id = :generationId
                        """)
                .param("generationId", generationId)
                .query((rs, rowNum) -> new IndexGenerationRecord(
                        rs.getObject("generation_id", UUID.class),
                        rs.getLong("project_id"),
                        rs.getObject("repository_id", UUID.class),
                        rs.getLong("link_version"),
                        rs.getString("ref_name"),
                        rs.getString("target_commit_sha"),
                        IndexGenerationStatus.valueOf(rs.getString("status")),
                        toInstant(rs.getTimestamp("created_at")),
                        toInstant(rs.getTimestamp("updated_at"))
                ))
                .optional();
    }

    public Optional<LockedProjectLifecycle> findProjectLifecycleForUpdate(long projectId) {
        SafeProjectIdValidator.requireValid(projectId);
        return jdbcClient.sql("""
                        SELECT project_id, lifecycle_version, status
                        FROM context_project_lifecycle_state
                        WHERE project_id = :projectId
                        FOR UPDATE
                        """)
                .param("projectId", projectId)
                .query((rs, rowNum) -> new LockedProjectLifecycle(
                        rs.getLong("project_id"),
                        rs.getLong("lifecycle_version"),
                        ProjectLifecycleStatus.valueOf(rs.getString("status"))
                ))
                .optional();
    }

    public Optional<LockedRepositoryState> findRepositoryStateForUpdate(UUID repositoryId) {
        return jdbcClient.sql("""
                        SELECT repository_id, current_project_id, highest_seen_link_version, status
                        FROM context_repository_state
                        WHERE repository_id = :repositoryId
                        FOR UPDATE
                        """)
                .param("repositoryId", repositoryId)
                .query((rs, rowNum) -> new LockedRepositoryState(
                        rs.getObject("repository_id", UUID.class),
                        rs.getObject("current_project_id", Long.class),
                        rs.getLong("highest_seen_link_version"),
                        RepositoryLinkStatus.valueOf(rs.getString("status"))
                ))
                .optional();
    }

    public Optional<LockedRepositoryState> findRepositoryState(UUID repositoryId) {
        return jdbcClient.sql("""
                        SELECT repository_id, current_project_id, highest_seen_link_version, status
                        FROM context_repository_state
                        WHERE repository_id = :repositoryId
                        """)
                .param("repositoryId", repositoryId)
                .query((rs, rowNum) -> new LockedRepositoryState(
                        rs.getObject("repository_id", UUID.class),
                        rs.getObject("current_project_id", Long.class),
                        rs.getLong("highest_seen_link_version"),
                        RepositoryLinkStatus.valueOf(rs.getString("status"))
                ))
                .optional();
    }

    public int revokeGenerationsAndClearBranchesForProject(long projectId) {
        SafeProjectIdValidator.requireValid(projectId);
        jdbcClient.sql("""
                        UPDATE context_branch_index_state b
                        SET active_generation_id = NULL,
                            active_commit_sha = NULL,
                            activation_seq = b.activation_seq + 1,
                            updated_at = NOW()
                        FROM context_index_generations g
                        WHERE b.active_generation_id = g.generation_id
                          AND g.project_id = :projectId
                        """)
                .param("projectId", projectId)
                .update();

        return jdbcClient.sql("""
                        UPDATE context_index_generations
                        SET status = 'REVOKED',
                            updated_at = NOW()
                        WHERE project_id = :projectId
                          AND status IN ('BUILDING', 'ACTIVE')
                        """)
                .param("projectId", projectId)
                .update();
    }

    public int revokeGenerationsAndClearBranchesForRepositoryUpToVersion(UUID repositoryId, long maxLinkVersion) {
        jdbcClient.sql("""
                        UPDATE context_branch_index_state
                        SET active_generation_id = NULL,
                            active_commit_sha = NULL,
                            activation_seq = activation_seq + 1,
                            updated_at = NOW()
                        WHERE repository_id = :repositoryId
                          AND link_version <= :maxLinkVersion
                          AND active_generation_id IS NOT NULL
                        """)
                .param("repositoryId", repositoryId)
                .param("maxLinkVersion", maxLinkVersion)
                .update();

        return jdbcClient.sql("""
                        UPDATE context_index_generations
                        SET status = 'REVOKED',
                            updated_at = NOW()
                        WHERE repository_id = :repositoryId
                          AND link_version <= :maxLinkVersion
                          AND status IN ('BUILDING', 'ACTIVE')
                        """)
                .param("repositoryId", repositoryId)
                .param("maxLinkVersion", maxLinkVersion)
                .update();
    }

    public int revokeGenerationsAndClearBranchForRef(UUID repositoryId, long linkVersion, String refName) {
        jdbcClient.sql("""
                        UPDATE context_branch_index_state
                        SET active_generation_id = NULL,
                            active_commit_sha = NULL,
                            activation_seq = activation_seq + 1,
                            updated_at = NOW()
                        WHERE repository_id = :repositoryId
                          AND link_version = :linkVersion
                          AND ref_name = :refName
                          AND active_generation_id IS NOT NULL
                        """)
                .param("repositoryId", repositoryId)
                .param("linkVersion", linkVersion)
                .param("refName", refName)
                .update();

        return jdbcClient.sql("""
                        UPDATE context_index_generations
                        SET status = 'REVOKED',
                            updated_at = NOW()
                        WHERE repository_id = :repositoryId
                          AND link_version = :linkVersion
                          AND ref_name = :refName
                          AND status IN ('BUILDING', 'ACTIVE')
                        """)
                .param("repositoryId", repositoryId)
                .param("linkVersion", linkVersion)
                .param("refName", refName)
                .update();
    }

    private static Instant toInstant(Timestamp ts) {
        return ts != null ? ts.toInstant() : null;
    }
}
