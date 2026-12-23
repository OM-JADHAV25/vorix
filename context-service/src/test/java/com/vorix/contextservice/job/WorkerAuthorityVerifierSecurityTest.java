package com.vorix.contextservice.job;

import com.vorix.contextservice.client.GitAuthorityClient;
import com.vorix.contextservice.client.ProjectAuthorityClient;
import com.vorix.contextservice.client.ProjectAuthorityClient.ProjectLifecycleState;
import com.vorix.contextservice.domain.enums.CommitResolutionSource;
import com.vorix.contextservice.domain.enums.IndexingJobStatus;
import com.vorix.contextservice.domain.enums.ProjectLifecycleStatus;
import com.vorix.contextservice.domain.enums.RepositoryLinkStatus;
import com.vorix.contextservice.domain.model.IndexingJobRecord;
import com.vorix.contextservice.exception.AuthorizationDependencyUnavailableException;
import com.vorix.contextservice.job.WorkerAuthorityVerifier.AuthorityCheckResult;
import com.vorix.contextservice.job.WorkerAuthorityVerifier.AuthorityStatus;
import com.vorix.contextservice.persistence.repository.ContextFoundationJdbcRepository;
import com.vorix.contextservice.persistence.repository.ContextFoundationJdbcRepository.LockedRepositoryState;
import com.vorix.contextservice.security.authorization.RemoteProjectStatus;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;

import java.time.Instant;
import java.util.Map;
import java.util.Optional;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.when;

@ExtendWith(MockitoExtension.class)
class WorkerAuthorityVerifierSecurityTest {

    @Mock
    private ContextFoundationJdbcRepository foundationRepository;

    @Mock
    private ProjectAuthorityClient projectAuthorityClient;

    @Mock
    private GitAuthorityClient gitAuthorityClient;

    private WorkerAuthorityVerifier verifier;

    @BeforeEach
    void setUp() {
        verifier = new WorkerAuthorityVerifier(foundationRepository, projectAuthorityClient, gitAuthorityClient);
    }

    @Test
    void authorizesOnlyWhenProjectIsActiveAndLiveGitLinkVersionMatches() {
        UUID repoId = UUID.randomUUID();
        IndexingJobRecord job = sampleJob(42L, repoId, 3L);

        when(foundationRepository.findProjectLifecycleStatus(42L)).thenReturn(Optional.of(ProjectLifecycleStatus.ACTIVE));
        when(foundationRepository.findRepositoryState(repoId))
                .thenReturn(Optional.of(new LockedRepositoryState(repoId, 42L, 3L, RepositoryLinkStatus.LINKED)));
        when(projectAuthorityClient.getProjectLifecycleState(42L))
                .thenReturn(Optional.of(new ProjectLifecycleState(42L, RemoteProjectStatus.ACTIVE, 1L)));
        when(gitAuthorityClient.getActiveRepositoryVersions(42L))
                .thenReturn(Map.of(repoId, 3L));

        AuthorityCheckResult result = verifier.verifyLiveJobAuthority(job);
        assertThat(result.isAuthorized()).isTrue();
        assertThat(result.status()).isEqualTo(AuthorityStatus.AUTHORIZED);
    }

    @Test
    void rejectsDeletedOrArchivedProjectLocallyAndRemotely() {
        UUID repoId = UUID.randomUUID();
        IndexingJobRecord job = sampleJob(42L, repoId, 1L);

        when(foundationRepository.findProjectLifecycleStatus(42L)).thenReturn(Optional.of(ProjectLifecycleStatus.SOFT_DELETED));
        AuthorityCheckResult localDeleted = verifier.verifyLiveJobAuthority(job);
        assertThat(localDeleted.status()).isEqualTo(AuthorityStatus.REVOKED_PROJECT_LIFECYCLE);
        verifyNoInteractions(projectAuthorityClient, gitAuthorityClient);

        when(foundationRepository.findProjectLifecycleStatus(42L)).thenReturn(Optional.of(ProjectLifecycleStatus.ACTIVE));
        when(foundationRepository.findRepositoryState(repoId)).thenReturn(Optional.empty());
        when(projectAuthorityClient.getProjectLifecycleState(42L))
                .thenReturn(Optional.of(new ProjectLifecycleState(42L, RemoteProjectStatus.ARCHIVED, 2L)));

        AuthorityCheckResult remoteArchived = verifier.verifyLiveJobAuthority(job);
        assertThat(remoteArchived.status()).isEqualTo(AuthorityStatus.REVOKED_PROJECT_LIFECYCLE);
        verifyNoInteractions(gitAuthorityClient);
    }

    @Test
    void rejectsUnlinkedOrStaleLinkVersionRepository() {
        UUID repoId = UUID.randomUUID();
        IndexingJobRecord job = sampleJob(42L, repoId, 2L);

        when(foundationRepository.findProjectLifecycleStatus(42L)).thenReturn(Optional.of(ProjectLifecycleStatus.ACTIVE));
        when(foundationRepository.findRepositoryState(repoId))
                .thenReturn(Optional.of(new LockedRepositoryState(repoId, 42L, 2L, RepositoryLinkStatus.LINKED)));
        when(projectAuthorityClient.getProjectLifecycleState(42L))
                .thenReturn(Optional.of(new ProjectLifecycleState(42L, RemoteProjectStatus.ACTIVE, 1L)));
        when(gitAuthorityClient.getActiveRepositoryVersions(42L))
                .thenReturn(Map.of(repoId, 3L)); // live version moved ahead

        AuthorityCheckResult result = verifier.verifyLiveJobAuthority(job);
        assertThat(result.status()).isEqualTo(AuthorityStatus.REVOKED_REPOSITORY_UNLINKED_OR_STALE_VERSION);
    }

    @Test
    void failsClosedWhenUpstreamAuthorityServiceIsUnavailable() {
        UUID repoId = UUID.randomUUID();
        IndexingJobRecord job = sampleJob(42L, repoId, 1L);

        when(foundationRepository.findProjectLifecycleStatus(42L)).thenReturn(Optional.of(ProjectLifecycleStatus.ACTIVE));
        when(foundationRepository.findRepositoryState(repoId)).thenReturn(Optional.empty());
        when(projectAuthorityClient.getProjectLifecycleState(42L))
                .thenThrow(new AuthorizationDependencyUnavailableException("project-service unreachable"));

        assertThatThrownBy(() -> verifier.verifyLiveJobAuthority(job))
                .isInstanceOf(AuthorizationDependencyUnavailableException.class);
    }

    private static IndexingJobRecord sampleJob(long projectId, UUID repoId, long linkVersion) {
        return new IndexingJobRecord(
                UUID.randomUUID(), projectId, repoId, linkVersion, "main", "refs/heads/main",
                null, "a".repeat(40), CommitResolutionSource.PENDING_RESOLUTION, null,
                "PUSH", UUID.randomUUID(), "corr-1", false, (short) 5,
                "dedup-1", null, IndexingJobStatus.RUNNING, 1, 5, 1L, "context-service-1",
                Instant.now(), Instant.now().plusSeconds(60), Instant.now()
        );
    }
}
