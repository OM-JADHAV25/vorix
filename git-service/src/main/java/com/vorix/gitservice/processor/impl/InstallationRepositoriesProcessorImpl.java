package com.vorix.gitservice.processor.impl;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.vorix.gitservice.dto.github.GitHubRepositoryPayload;
import com.vorix.gitservice.dto.github.GitHubRepositorySyncPayload;
import com.vorix.gitservice.dto.github.InstallationRepositoriesPayload;
import com.vorix.gitservice.processor.InstallationRepositoriesProcessor;
import com.vorix.gitservice.service.ConnectedRepositoryService;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.stereotype.Component;

import java.util.List;

@Slf4j
@Component
@RequiredArgsConstructor
public class InstallationRepositoriesProcessorImpl implements InstallationRepositoriesProcessor {

    private final ObjectMapper objectMapper;
    private final ConnectedRepositoryService connectedRepositoryService;

    @Override
    public void process(String webhookPayload) {
        try {
            GitHubRepositorySyncPayload payload = objectMapper.readValue(webhookPayload, GitHubRepositorySyncPayload.class);
            if (payload.installation() == null || payload.installation().id() == null) {
                log.warn("Ignoring installation_repositories webhook without installation.id");
                return;
            }

            Long installationId = payload.installation().id();
            List<InstallationRepositoriesPayload.RepositoryPayload> added = mapRepositories(payload.repositoriesAdded());
            List<InstallationRepositoriesPayload.RepositoryPayload> removed = mapRepositories(payload.repositoriesRemoved());

            InstallationRepositoriesPayload mapped = new InstallationRepositoriesPayload(
                    installationId,
                    added,
                    removed
            );

            if (!added.isEmpty()) {
                connectedRepositoryService.repositoriesAdded(mapped);
            }
            if (!removed.isEmpty()) {
                connectedRepositoryService.repositoriesRemoved(mapped);
            }

            log.info("Processed installation_repositories webhook action={} installationId={} added={} removed={}",
                    payload.action(), installationId, added.size(), removed.size());
        } catch (Exception ex) {
            log.error("Failed to process installation_repositories webhook", ex);
            throw new RuntimeException("Unable to process installation_repositories webhook", ex);
        }
    }

    private List<InstallationRepositoriesPayload.RepositoryPayload> mapRepositories(List<GitHubRepositoryPayload> repos) {
        if (repos == null || repos.isEmpty()) {
            return List.of();
        }
        return repos.stream()
                .map(r -> new InstallationRepositoriesPayload.RepositoryPayload(
                        r.id(),
                        r.name(),
                        r.fullName(),
                        r.defaultBranch(),
                        r.privateRepository(),
                        r.visibility(),
                        r.archived(),
                        r.disabled(),
                        r.htmlUrl(),
                        r.cloneUrl(),
                        r.language(),
                        r.createdAt(),
                        r.updatedAt()
                ))
                .toList();
    }
}