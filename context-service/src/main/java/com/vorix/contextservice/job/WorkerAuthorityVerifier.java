package com.vorix.contextservice.job;

import com.vorix.contextservice.client.GitAuthorityClient;
import com.vorix.contextservice.client.ProjectAuthorityClient;
import com.vorix.contextservice.client.ProjectAuthorityClient.ProjectLifecycleState;
import com.vorix.contextservice.domain.enums.ProjectLifecycleStatus;
import com.vorix.contextservice.domain.enums.RepositoryLinkStatus;
import com.vorix.contextservice.domain.model.IndexingJobRecord;
import com.vorix.contextservice.persistence.repository.ContextFoundationJdbcRepository;
import com.vorix.contextservice.persistence.repository.ContextFoundationJdbcRepository.LockedRepositoryState;
import com.vorix.contextservice.security.authorization.RemoteProjectStatus;
import lombok.RequiredArgsConstructor;
import org.springframework.stereotype.Service;

import java.util.Map;
import java.util.Optional;
import java.util.UUID;

/**
 * Background worker authority verifier (C3.7 / C3.9).
 *
 * Ensures an asynchronous Kafka event is NEVER treated as a user authorization grant or permanent
 * permission. Uses Context Service's SERVICE identity via C2's ProjectAuthorityClient and
 * GitAuthorityClient to confirm the project is ACTIVE/ANALYZING and the exact (repositoryId, linkVersion)
 * is still live before any repository acquisition or activation work may proceed.
 */
@Service
@RequiredArgsConstructor
public class WorkerAuthorityVerifier {

    public enum AuthorityStatus {
        AUTHORIZED,
        REVOKED_PROJECT_LIFECYCLE,
        REVOKED_REPOSITORY_UNLINKED_OR_STALE_VERSION
    }

    public record AuthorityCheckResult(AuthorityStatus status, String reason) {
        public boolean isAuthorized() {
            return status == AuthorityStatus.AUTHORIZED;
        }
    }

    private final ContextFoundationJdbcRepository foundationRepository;
    private final ProjectAuthorityClient projectAuthorityClient;
    private final GitAuthorityClient gitAuthorityClient;

    /**
     * Checks local PostgreSQL project tombstone/archive state and repository linkVersion state.
     */
    public AuthorityCheckResult verifyLocalJobAuthority(IndexingJobRecord job) {
        Optional<ProjectLifecycleStatus> localProject = foundationRepository.findProjectLifecycleStatus(job.projectId());
        if (localProject.isPresent()
                && (localProject.get() == ProjectLifecycleStatus.SOFT_DELETED
                || localProject.get() == ProjectLifecycleStatus.HARD_DELETED
                || localProject.get() == ProjectLifecycleStatus.ARCHIVED)) {
            return new AuthorityCheckResult(
                    AuthorityStatus.REVOKED_PROJECT_LIFECYCLE,
                    "Local project lifecycle state is " + localProject.get()
            );
        }

        Optional<LockedRepositoryState> localRepo = foundationRepository.findRepositoryState(job.repositoryId());
        if (localRepo.isPresent()) {
            LockedRepositoryState r = localRepo.get();
            if (r.status() == RepositoryLinkStatus.UNLINKED
                    || r.highestSeenLinkVersion() != job.linkVersion()
                    || !Long.valueOf(job.projectId()).equals(r.currentProjectId())) {
                return new AuthorityCheckResult(
                        AuthorityStatus.REVOKED_REPOSITORY_UNLINKED_OR_STALE_VERSION,
                        "Local repository state no longer matches linked (projectId, linkVersion)"
                );
            }
        }
        return new AuthorityCheckResult(AuthorityStatus.AUTHORIZED, "OK");
    }

    /**
     * Checks local tombstone/link state first, then synchronously verifies live Project Service
     * lifecycle-state and Git Service active-versions using Context Service's SERVICE JWT.
     * Throws AuthorizationDependencyUnavailableException (transient retryable) if upstream is unavailable.
     */
    public AuthorityCheckResult verifyLiveJobAuthority(IndexingJobRecord job) {
        AuthorityCheckResult local = verifyLocalJobAuthority(job);
        if (!local.isAuthorized()) {
            return local;
        }

        // Synchronous SERVICE-authenticated check against Project Service /lifecycle-state (zero cache)
        Optional<ProjectLifecycleState> remoteLifecycle = projectAuthorityClient.getProjectLifecycleState(job.projectId());
        if (remoteLifecycle.isEmpty()) {
            return new AuthorityCheckResult(AuthorityStatus.REVOKED_PROJECT_LIFECYCLE, "Project no longer exists");
        }
        RemoteProjectStatus remoteStatus = remoteLifecycle.get().status();
        if (remoteStatus != RemoteProjectStatus.ACTIVE && remoteStatus != RemoteProjectStatus.ANALYZING) {
            return new AuthorityCheckResult(
                    AuthorityStatus.REVOKED_PROJECT_LIFECYCLE,
                    "Project status " + remoteStatus + " does not permit background indexing"
            );
        }

        // Synchronous SERVICE-authenticated check against Git Service /active-versions (zero cache)
        Map<UUID, Long> liveActiveVersions = gitAuthorityClient.getActiveRepositoryVersions(job.projectId());
        Long liveLinkVersion = liveActiveVersions.get(job.repositoryId());
        if (liveLinkVersion == null || liveLinkVersion.longValue() != job.linkVersion()) {
            return new AuthorityCheckResult(
                    AuthorityStatus.REVOKED_REPOSITORY_UNLINKED_OR_STALE_VERSION,
                    "Live Git active linkVersion=" + liveLinkVersion + " does not match job linkVersion=" + job.linkVersion()
            );
        }

        return new AuthorityCheckResult(AuthorityStatus.AUTHORIZED, "OK");
    }
}
