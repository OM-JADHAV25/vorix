package com.vorix.gitservice.service.impl;

import com.vorix.gitservice.domain.model.ConnectedRepository;
import com.vorix.gitservice.domain.model.GitHubInstallation;
import com.vorix.gitservice.domain.repository.ConnectedRepositoryRepository;
import com.vorix.gitservice.domain.repository.GitHubInstallationRepository;
import com.vorix.gitservice.dto.github.GitHubInstallationPayload;
import com.vorix.gitservice.service.GitHubInstallationService;
import com.vorix.gitservice.service.event.AnalysisEventFactory;
import com.vorix.gitservice.service.event.AnalysisEventPublisher;
import jakarta.persistence.EntityNotFoundException;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

import java.time.Instant;
import java.time.LocalDateTime;
import java.util.List;

@Slf4j
@Service
@RequiredArgsConstructor
@Transactional
public class GitHubInstallationServiceImpl implements GitHubInstallationService {

    private final GitHubInstallationRepository repository;
    private final ConnectedRepositoryRepository connectedRepositoryRepository;
    private final AnalysisEventFactory analysisEventFactory;
    private final AnalysisEventPublisher analysisEventPublisher;

    @Override
    public void createInstallation(GitHubInstallationPayload payload) {
        repository.findByGithubInstallationId(payload.installationId()).ifPresentOrElse(
                installation -> {
                    log.info("GitHub installation {} already exists. Reactivating.", payload.installationId());
                    installation.setGithubAccountId(payload.accountId());
                    installation.setAccountLogin(payload.accountLogin());
                    installation.setAccountType(payload.accountType());
                    installation.setTargetType(payload.targetType());
                    installation.setActive(true);
                    installation.setSuspendedAt(null);
                    installation.setDeletedAt(null);
                    installation.setUpdatedAt(LocalDateTime.now());
                    repository.save(installation);
                },
                () -> {
                    GitHubInstallation installation = GitHubInstallation.builder()
                            .githubInstallationId(payload.installationId())
                            .githubAccountId(payload.accountId())
                            .accountLogin(payload.accountLogin())
                            .accountType(payload.accountType())
                            .targetType(payload.targetType())
                            .active(true)
                            .installedAt(LocalDateTime.now())
                            .createdAt(LocalDateTime.now())
                            .updatedAt(LocalDateTime.now())
                            .build();
                    repository.save(installation);
                    log.info("GitHub installation {} created successfully.", payload.installationId());
                }
        );
    }

    @Override
    public void suspendInstallation(Long installationId) {
        GitHubInstallation installation = getInstallation(installationId);
        // Q-D1: suspend preserves connected_repositories.project_id and link_version
        installation.setActive(false);
        installation.setSuspendedAt(LocalDateTime.now());
        installation.setUpdatedAt(LocalDateTime.now());
        repository.save(installation);
        log.info("GitHub installation {} suspended.", installationId);
    }

    @Override
    public void activateInstallation(Long installationId) {
        GitHubInstallation installation = getInstallation(installationId);
        if (installation.getDeletedAt() != null) {
            log.warn("Ignoring unsuspend for soft-deleted installation {}", installationId);
            return;
        }
        installation.setActive(true);
        installation.setSuspendedAt(null);
        installation.setUpdatedAt(LocalDateTime.now());
        repository.save(installation);
        log.info("GitHub installation {} activated.", installationId);
    }

    @Override
    public void deleteInstallation(Long installationId) {
        // Q-D1: Never hard-delete installation row (ON DELETE RESTRICT). Soft-deactivate & atomically unlink child repos.
        repository.findByGithubInstallationId(installationId).ifPresentOrElse(
                installation -> {
                    Instant now = Instant.now();
                    installation.setActive(false);
                    installation.setDeletedAt(now);
                    installation.setUpdatedAt(LocalDateTime.now());
                    repository.save(installation);

                    List<ConnectedRepository> childRepos = connectedRepositoryRepository
                            .findAllByInstallationIdForUpdate(installation.getId());
                    int unlinkedCount = 0;
                    for (ConnectedRepository repo : childRepos) {
                        Long previousProjectId = repo.getProjectId();
                        repo.setIsActive(false);
                        repo.setDeactivatedAt(now);
                        if (previousProjectId != null) {
                            repo.setLinkVersion(repo.getLinkVersion() + 1L);
                            repo.setProjectId(null);
                            repo.setUnlinkedAt(now);
                            connectedRepositoryRepository.save(repo);

                            var unlinkEvent = analysisEventFactory.createRepositoryUnlinkedEvent(
                                    repo, previousProjectId, "INSTALLATION_DELETED", null
                            );
                            analysisEventPublisher.publishInCurrentTransaction(unlinkEvent);
                            unlinkedCount++;
                        } else {
                            connectedRepositoryRepository.save(repo);
                        }
                    }
                    log.info("Soft-deleted GitHub installation {} (deactivatedRepos={}, unlinkedRepos={}).",
                            installationId, childRepos.size(), unlinkedCount);
                },
                () -> log.info("GitHub installation {} absent; skipping delete idempotently.", installationId)
        );
    }

    private GitHubInstallation getInstallation(Long installationId) {
        return repository.findByGithubInstallationId(installationId)
                .orElseThrow(() -> new EntityNotFoundException("GitHub installation not found: " + installationId));
    }
}
