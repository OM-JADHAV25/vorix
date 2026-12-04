package com.vorix.gitservice.service.impl;

import com.vorix.gitservice.domain.model.GitHubInstallation;
import com.vorix.gitservice.domain.repository.GitHubInstallationRepository;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.InjectMocks;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;

import java.util.Optional;

import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.*;

@ExtendWith(MockitoExtension.class)
class GitHubInstallationServiceImplTest {

    @Mock
    private GitHubInstallationRepository repository;

    @InjectMocks
    private GitHubInstallationServiceImpl service;

    @Test
    void shouldDeleteInstallationWhenPresent() {
        GitHubInstallation installation = GitHubInstallation.builder()
                .githubInstallationId(42L)
                .build();
        when(repository.findByGithubInstallationId(42L)).thenReturn(Optional.of(installation));

        service.deleteInstallation(42L);

        verify(repository).delete(installation);
    }

    @Test
    void shouldBeIdempotentWhenDeletingAlreadyAbsentInstallation() {
        when(repository.findByGithubInstallationId(99L)).thenReturn(Optional.empty());

        assertDoesNotThrow(() -> service.deleteInstallation(99L));

        verify(repository, never()).delete(any());
    }
}
