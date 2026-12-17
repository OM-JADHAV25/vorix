package com.vorix.gitservice.service;

import com.vorix.gitservice.client.ProjectAuthorizationClient;
import com.vorix.gitservice.client.ProjectAuthorizationClient.AuthorizationDecision;
import com.vorix.gitservice.domain.model.ConnectedRepository;
import com.vorix.gitservice.domain.model.GitHubUserRepositoryAccess;
import com.vorix.gitservice.domain.repository.ConnectedRepositoryRepository;
import com.vorix.gitservice.domain.repository.GitHubUserRepositoryAccessRepository;
import com.vorix.gitservice.domain.repository.ProjectLifecycleStateJdbcRepository;
import com.vorix.gitservice.domain.validation.SafeProjectIdValidator;
import com.vorix.gitservice.exception.VorixProblemException;
import com.vorix.gitservice.security.jwt.VorixJwtPrincipal;
import com.vorix.gitservice.service.event.AnalysisEventFactory;
import com.vorix.gitservice.service.event.AnalysisEventPublisher;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.http.HttpStatus;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

import java.time.Instant;
import java.util.List;
import java.util.Objects;
import java.util.UUID;

@Slf4j
@Service
@RequiredArgsConstructor
public class RepositoryLinkService {

    public record RepositoryLinkResponse(
            UUID repositoryId,
            Long projectId,
            long linkVersion,
            Long githubRepositoryId,
            String fullName,
            String defaultBranch,
            boolean active,
            Instant linkedAt,
            UUID linkedByUserId,
            boolean idempotentNoOp
    ) {
    }

    private final ConnectedRepositoryRepository repositoryRepository;
    private final GitHubUserRepositoryAccessRepository repoAccessRepository;
    private final GitHubOAuthInstallationService installationAuthService;
    private final ProjectAuthorizationClient projectAuthClient;
    private final ProjectLifecycleStateJdbcRepository lifecycleStateRepository;
    private final AnalysisEventFactory eventFactory;
    private final AnalysisEventPublisher eventPublisher;

    @Transactional
    public RepositoryLinkResponse linkRepository(VorixJwtPrincipal caller, Long projectId, UUID repositoryId) {
        SafeProjectIdValidator.requireValid(projectId);

        // 1. Synchronous fail-closed authorization against project-service via RFC 8693 DELEGATED JWT (Q-A5)
        AuthorizationDecision decision = projectAuthClient.authorizeUserAction(
                caller.rawToken(), caller.jti(), projectId, "LINK_REPOSITORY"
        );
        if (!decision.allowed()) {
            if ("PROJECT_DELETED".equals(decision.reasonCode()) || "PROJECT_NOT_FOUND".equals(decision.reasonCode())) {
                throw new VorixProblemException(HttpStatus.NOT_FOUND, decision.reasonCode(), "Not Found", "Project is deleted or does not exist.");
            }
            if ("PROJECT_ARCHIVED".equals(decision.reasonCode())) {
                throw new VorixProblemException(HttpStatus.FORBIDDEN, "PROJECT_ARCHIVED", "Forbidden", "Archived projects do not allow new repository links.");
            }
            throw new VorixProblemException(HttpStatus.FORBIDDEN, decision.reasonCode(), "Forbidden", "Caller is not authorized to link repositories to this project.");
        }

        // 2. Check durable local project tombstone so delayed link cannot resurrect a deleted project (Q-D2)
        lifecycleStateRepository.findByProjectId(projectId).ifPresent(state -> {
            if ("SOFT_DELETED".equals(state.status()) || "HARD_DELETED".equals(state.status())) {
                throw new VorixProblemException(HttpStatus.CONFLICT, "PROJECT_TOMBSTONED", "Conflict", "Project has been deleted and cannot accept repository links.");
            }
            if ("ARCHIVED".equals(state.status())) {
                throw new VorixProblemException(HttpStatus.FORBIDDEN, "PROJECT_ARCHIVED", "Forbidden", "Archived projects do not allow new repository links.");
            }
        });

        // 3. Acquire row-level lock FOR UPDATE on connected_repositories (Q-A2 / Q-A4)
        ConnectedRepository repo = repositoryRepository.findByIdForUpdate(repositoryId)
                .orElseThrow(() -> new VorixProblemException(HttpStatus.NOT_FOUND, "REPOSITORY_NOT_FOUND",
                        "Not Found", "Connected repository not found."));

        if (!Boolean.TRUE.equals(repo.getIsActive())) {
            throw new VorixProblemException(HttpStatus.CONFLICT, "REPOSITORY_INACTIVE",
                    "Conflict", "Repository is inactive and cannot be linked.");
        }

        // 4. Verify installation binding (including org TTL) + per-repository can_link permission (anti-IDOR Q-B2/Q-B3)
        installationAuthService.verifyActiveUserInstallationBinding(caller.userId(), repo.getInstallation());
        GitHubUserRepositoryAccess repoAccess = repoAccessRepository
                .findByUserIdAndInstallation_IdAndGithubRepositoryId(
                        caller.userId(), repo.getInstallation().getId(), repo.getGithubRepositoryId()
                )
                .orElseThrow(() -> new VorixProblemException(HttpStatus.FORBIDDEN, "INSUFFICIENT_GITHUB_REPOSITORY_PERMISSION",
                        "Forbidden", "Caller does not have verified access to this repository."));
        if (!repoAccess.isCanLink()) {
            throw new VorixProblemException(HttpStatus.FORBIDDEN, "INSUFFICIENT_GITHUB_REPOSITORY_PERMISSION",
                    "Forbidden", "Repository linking requires admin, maintain, or push permission on GitHub.");
        }

        // 5. Evaluate current project link state
        if (Objects.equals(repo.getProjectId(), projectId)) {
            return toResponse(repo, true); // Idempotent success, zero linkVersion increment
        }
        if (repo.getProjectId() != null) {
            throw new VorixProblemException(HttpStatus.CONFLICT, "REPOSITORY_ALREADY_LINKED",
                    "Repository Already Linked", "Repository is already actively linked to another project. Unlink it first.");
        }

        // 6. Atomic link transition + monotonic link_version++ + transactional outbox insert
        Instant now = Instant.now();
        repo.setProjectId(projectId);
        repo.setLinkVersion(repo.getLinkVersion() + 1L);
        repo.setLinkedAt(now);
        repo.setLinkedByUserId(caller.userId());
        repo.setUnlinkedAt(null);
        repositoryRepository.save(repo);

        var linkedEvent = eventFactory.createRepositoryLinkedEvent(repo, caller.userId(), null);
        eventPublisher.publishInCurrentTransaction(linkedEvent);

        log.info("Linked repository {} to project {} (linkVersion={})", repo.getId(), projectId, repo.getLinkVersion());
        return toResponse(repo, false);
    }

    @Transactional
    public RepositoryLinkResponse unlinkRepository(VorixJwtPrincipal caller, Long projectId, UUID repositoryId) {
        SafeProjectIdValidator.requireValid(projectId);

        AuthorizationDecision decision = projectAuthClient.authorizeUserAction(
                caller.rawToken(), caller.jti(), projectId, "UNLINK_REPOSITORY"
        );
        if (!decision.allowed()) {
            if ("PROJECT_DELETED".equals(decision.reasonCode()) || "PROJECT_NOT_FOUND".equals(decision.reasonCode())) {
                throw new VorixProblemException(HttpStatus.NOT_FOUND, decision.reasonCode(), "Not Found", "Project not found or deleted.");
            }
            throw new VorixProblemException(HttpStatus.FORBIDDEN, decision.reasonCode(), "Forbidden", "Caller is not authorized to unlink repositories from this project.");
        }

        ConnectedRepository repo = repositoryRepository.findByIdForUpdate(repositoryId)
                .orElseThrow(() -> new VorixProblemException(HttpStatus.NOT_FOUND, "REPOSITORY_NOT_FOUND",
                        "Not Found", "Connected repository not found."));

        if (!Objects.equals(repo.getProjectId(), projectId)) {
            throw new VorixProblemException(HttpStatus.CONFLICT, "REPOSITORY_NOT_LINKED_TO_PROJECT",
                    "Conflict", "Repository is not currently linked to project " + projectId);
        }

        Long previousProjectId = repo.getProjectId();
        repo.setProjectId(null);
        repo.setLinkVersion(repo.getLinkVersion() + 1L);
        repo.setUnlinkedAt(Instant.now());
        repositoryRepository.save(repo); // Never hard-delete canonical repository row!

        var unlinkedEvent = eventFactory.createRepositoryUnlinkedEvent(repo, previousProjectId, "USER_UNLINKED", null);
        eventPublisher.publishInCurrentTransaction(unlinkedEvent);

        log.info("Unlinked repository {} from project {} (newLinkVersion={})", repo.getId(), previousProjectId, repo.getLinkVersion());
        return toResponse(repo, false);
    }

    @Transactional(readOnly = true)
    public List<RepositoryLinkResponse> listProjectRepositories(VorixJwtPrincipal caller, Long projectId) {
        SafeProjectIdValidator.requireValid(projectId);
        AuthorizationDecision decision = projectAuthClient.authorizeUserAction(
                caller.rawToken(), caller.jti(), projectId, "READ_PROJECT"
        );
        if (!decision.allowed()) {
            throw new VorixProblemException(HttpStatus.FORBIDDEN, decision.reasonCode(), "Forbidden", "Not authorized to read project repositories.");
        }
        return repositoryRepository.findByProjectIdAndIsActiveTrue(projectId).stream()
                .map(r -> toResponse(r, false))
                .toList();
    }

    @Transactional(readOnly = true)
    public RepositoryLinkResponse getRepositoryDetails(VorixJwtPrincipal caller, UUID repositoryId) {
        ConnectedRepository repo = repositoryRepository.findById(repositoryId)
                .orElseThrow(() -> new VorixProblemException(HttpStatus.NOT_FOUND, "REPOSITORY_NOT_FOUND",
                        "Not Found", "Connected repository not found."));
        if (repo.getProjectId() != null) {
            AuthorizationDecision decision = projectAuthClient.authorizeUserAction(
                    caller.rawToken(), caller.jti(), repo.getProjectId(), "READ_PROJECT"
            );
            if (decision.allowed()) {
                return toResponse(repo, false);
            }
        }
        installationAuthService.verifyActiveUserInstallationBinding(caller.userId(), repo.getInstallation());
        return toResponse(repo, false);
    }

    private static RepositoryLinkResponse toResponse(ConnectedRepository r, boolean idempotentNoOp) {
        return new RepositoryLinkResponse(
                r.getId(),
                r.getProjectId(),
                r.getLinkVersion(),
                r.getGithubRepositoryId(),
                r.getFullName(),
                r.getDefaultBranch(),
                Boolean.TRUE.equals(r.getIsActive()),
                r.getLinkedAt(),
                r.getLinkedByUserId(),
                idempotentNoOp
        );
    }
}
