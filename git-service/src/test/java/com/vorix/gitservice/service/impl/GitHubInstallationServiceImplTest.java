package com.vorix.gitservice.service.impl;

import com.vorix.gitservice.domain.model.ConnectedRepository;
import com.vorix.gitservice.domain.model.GitHubInstallation;
import com.vorix.gitservice.domain.repository.ConnectedRepositoryRepository;
import com.vorix.gitservice.domain.repository.GitHubInstallationRepository;
import com.vorix.gitservice.service.event.AnalysisEventFactory;
import com.vorix.gitservice.service.event.AnalysisEventPublisher;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;

import java.util.List;
import java.util.Optional;
import java.util.UUID;

import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.*;

@ExtendWith(MockitoExtension.class)
class GitHubInstallationServiceImplTest {

    @Mock private GitHubInstallationRepository repository;
    @Mock private ConnectedRepositoryRepository connectedRepositoryRepository;
    @Mock private AnalysisEventPublisher analysisEventPublisher;

    private GitHubInstallationServiceImpl service;

    @BeforeEach
    void setUp() {
        service = new GitHubInstallationServiceImpl(
                repository,
                connectedRepositoryRepository,
                new AnalysisEventFactory(),
                analysisEventPublisher
        );
    }

    @Test
    void shouldSoftDeleteInstallationAndAtomicallyUnlinkChildRepositoriesWithoutHardDelete() {
        UUID installUuid = UUID.randomUUID();
        GitHubInstallation installation = GitHubInstallation.builder()
                .id(installUuid)
                .githubInstallationId(42L)
                .active(true)
                .build();
        ConnectedRepository linkedRepo = ConnectedRepository.builder()
                .id(UUID.randomUUID())
                .installation(installation)
                .githubRepositoryId(500L)
                .fullName("vorix/api")
                .projectId(10L)
                .linkVersion(2L)
                .isActive(true)
                .build();

        when(repository.findByGithubInstallationId(42L)).thenReturn(Optional.of(installation));
        when(connectedRepositoryRepository.findAllByInstallationIdForUpdate(installUuid)).thenReturn(List.of(linkedRepo));

        service.deleteInstallation(42L);

        verify(repository, never()).delete(any());
        verify(repository).save(installation);
        assertFalse(installation.getActive());
        assertNotNull(installation.getDeletedAt());
        assertNull(linkedRepo.getProjectId());
        assertFalse(linkedRepo.getIsActive());
        assertEquals(3L, linkedRepo.getLinkVersion());
        verify(analysisEventPublisher, times(1)).publishInCurrentTransaction(any());
    }

    @Test
    void shouldBeIdempotentWhenDeletingAlreadyAbsentInstallation() {
        when(repository.findByGithubInstallationId(99L)).thenReturn(Optional.empty());

        assertDoesNotThrow(() -> service.deleteInstallation(99L));

        verify(repository, never()).delete(any());
        verifyNoInteractions(analysisEventPublisher);
    }
}
