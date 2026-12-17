package com.vorix.gitservice.service;

import com.vorix.gitservice.domain.model.ConnectedRepository;
import com.vorix.gitservice.dto.github.InstallationRepositoriesPayload;

import java.util.Optional;

public interface ConnectedRepositoryService {

    ConnectedRepository getConnectedRepository(Long installationId, Long githubRepositoryId);

    Optional<ConnectedRepository> findConnectedRepository(Long installationId, Long githubRepositoryId);

    void repositoriesAdded(InstallationRepositoriesPayload payload);

    void repositoriesRemoved(InstallationRepositoriesPayload payload);
}
