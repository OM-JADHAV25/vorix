package com.vorix.gitservice.service.impl;

import com.vorix.gitservice.domain.model.ConnectedRepository;
import com.vorix.gitservice.domain.model.GitHubInstallation;
import com.vorix.gitservice.domain.model.github.RepositoryMetadata;
import com.vorix.gitservice.domain.repository.ConnectedRepositoryRepository;
import com.vorix.gitservice.domain.repository.GitHubInstallationRepository;
import com.vorix.gitservice.dto.github.InstallationRepositoriesPayload;
import com.vorix.gitservice.service.ConnectedRepositoryService;
import com.vorix.gitservice.service.event.AnalysisEventFactory;
import com.vorix.gitservice.service.event.AnalysisEventPublisher;
import com.vorix.gitservice.service.repository.RepositoryService;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

import java.time.Instant;
import java.util.Optional;

@Service
@RequiredArgsConstructor
@Slf4j
@Transactional
public class ConnectedRepositoryServiceImpl implements ConnectedRepositoryService {

    private final ConnectedRepositoryRepository connectedRepositoryRepository;
    private final GitHubInstallationRepository gitHubInstallationRepository;
    private final RepositoryService repositoryService;
    private final AnalysisEventFactory analysisEventFactory;
    private final AnalysisEventPublisher analysisEventPublisher;

    @Override
    public void repositoriesAdded(InstallationRepositoriesPayload payload) {
        GitHubInstallation installation = gitHubInstallationRepository.findByGithubInstallationId(payload.installationId())
                .orElseThrow(() -> new IllegalStateException("GitHub installation not found: " + payload.installationId()));

        int addedOrReactivated = 0;
        for (InstallationRepositoriesPayload.RepositoryPayload repository : payload.repositoriesAdded()) {
            Optional<ConnectedRepository> existingOpt = connectedRepositoryRepository
                    .findByGithubRepositoryIdForUpdate(repository.repositoryId());

            if (existingOpt.isPresent()) {
                ConnectedRepository existing = existingOpt.get();
                if (!Boolean.TRUE.equals(existing.getIsActive())) {
                    // Rediscovery preserves canonical row and monotonic link_version (Q-B4 / Q-D4)
                    existing.setInstallation(installation);
                    existing.setIsActive(true);
                    existing.setProjectId(null);
                    existing.setDeactivatedAt(null);
                    connectedRepositoryRepository.save(existing);
                    addedOrReactivated++;
                    log.info("Reactivated previously removed repository {} preserving linkVersion={}",
                            existing.getFullName(), existing.getLinkVersion());
                } else {
                    log.debug("Repository {} already exists and is active. Skipping.", repository.fullName());
                }
                continue;
            }

            String owner = repository.fullName().split("/")[0];
            RepositoryMetadata metadata = repositoryService.getRepository(
                    payload.installationId(),
                    owner,
                    repository.repositoryName()
            );

            ConnectedRepository connectedRepository = ConnectedRepository.builder()
                    .projectId(null) // Remains unlinked until explicitly linked to a real project (Q-A1)
                    .linkVersion(0L)
                    .installation(installation)
                    .githubRepositoryId(metadata.providerRepositoryId())
                    .owner(metadata.owner())
                    .repositoryName(metadata.repositoryName())
                    .fullName(metadata.fullName())
                    .isPrivate(metadata.isPrivate())
                    .visibility(metadata.visibility())
                    .defaultBranch(metadata.defaultBranch())
                    .cloneUrl(metadata.cloneUrl())
                    .htmlUrl(metadata.htmlUrl())
                    .primaryLanguage(metadata.language())
                    .archived(metadata.archived())
                    .disabled(metadata.disabled())
                    .githubCreatedAt(metadata.createdAt())
                    .githubUpdatedAt(metadata.updatedAt())
                    .webhookId(null)
                    .isActive(true)
                    .build();

            connectedRepositoryRepository.save(connectedRepository);
            addedOrReactivated++;
        }

        if (addedOrReactivated > 0) {
            log.info("Added/reactivated {} repositories for installation {}", addedOrReactivated, payload.installationId());
        }
    }

    @Override
    public void repositoriesRemoved(InstallationRepositoriesPayload payload) {
        Instant now = Instant.now();
        for (InstallationRepositoriesPayload.RepositoryPayload repository : payload.repositoriesRemoved()) {
            connectedRepositoryRepository.findByGithubRepositoryIdForUpdate(repository.repositoryId())
                    .ifPresent(existing -> {
                        Long previousProjectId = existing.getProjectId();
                        existing.setIsActive(false);
                        existing.setDeactivatedAt(now);
                        if (previousProjectId != null) {
                            existing.setLinkVersion(existing.getLinkVersion() + 1L);
                            existing.setProjectId(null);
                            existing.setUnlinkedAt(now);
                            connectedRepositoryRepository.save(existing);
                            var unlinkEvent = analysisEventFactory.createRepositoryUnlinkedEvent(
                                    existing,
                                    previousProjectId,
                                    "REPOSITORY_REMOVED_FROM_GITHUB",
                                    null
                            );
                            analysisEventPublisher.publishInCurrentTransaction(unlinkEvent);
                            log.info("Soft-deactivated linked repository {} (previousProjectId={}, newLinkVersion={})",
                                    existing.getFullName(), previousProjectId, existing.getLinkVersion());
                        } else {
                            connectedRepositoryRepository.save(existing);
                            log.info("Soft-deactivated unlinked repository {}", existing.getFullName());
                        }
                    });
        }
    }

    @Override
    @Transactional(readOnly = true)
    public ConnectedRepository getConnectedRepository(Long installationId, Long githubRepositoryId) {
        return connectedRepositoryRepository
                .findByInstallation_GithubInstallationIdAndGithubRepositoryId(installationId, githubRepositoryId)
                .orElseThrow(() -> new IllegalStateException(
                        "Connected repository not found. Installation=" + installationId + ", Repository=" + githubRepositoryId
                ));
    }

    @Override
    @Transactional(readOnly = true)
    public Optional<ConnectedRepository> findConnectedRepository(Long installationId, Long githubRepositoryId) {
        return connectedRepositoryRepository
                .findByInstallation_GithubInstallationIdAndGithubRepositoryId(installationId, githubRepositoryId);
    }
}
