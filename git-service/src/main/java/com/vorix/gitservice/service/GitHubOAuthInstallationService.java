package com.vorix.gitservice.service;

import com.vorix.gitservice.client.GitHubOAuthClient;
import com.vorix.gitservice.client.GitHubOAuthClient.GitHubUserInstallation;
import com.vorix.gitservice.client.GitHubOAuthClient.GitHubUserProfile;
import com.vorix.gitservice.client.GitHubOAuthClient.GitHubUserRepoPermission;
import com.vorix.gitservice.config.GitHubAppProperties;
import com.vorix.gitservice.domain.model.ConnectedRepository;
import com.vorix.gitservice.domain.model.GitHubInstallation;
import com.vorix.gitservice.domain.model.GitHubInstallationUser;
import com.vorix.gitservice.domain.model.GitHubUserRepositoryAccess;
import com.vorix.gitservice.domain.repository.*;
import com.vorix.gitservice.exception.VorixProblemException;
import com.vorix.gitservice.service.event.AnalysisEventFactory;
import com.vorix.gitservice.service.event.AnalysisEventPublisher;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.http.HttpStatus;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

import java.net.URLEncoder;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.SecureRandom;
import java.time.Duration;
import java.time.Instant;
import java.time.LocalDateTime;
import java.util.*;

@Slf4j
@Service
@RequiredArgsConstructor
public class GitHubOAuthInstallationService {

    public record InitiateResponse(String state, String authorizationUrl, Instant expiresAt) {
    }

    public record CallbackResult(
            UUID installationId,
            Long githubInstallationId,
            String accountLogin,
            String accountType,
            int accessibleRepositoriesCount,
            int linkableRepositoriesCount
    ) {
    }

    public record SyncResult(UUID installationId, int discoveredOrReactivated, int deactivated) {
    }

    private final GitHubAppProperties properties;
    private final GitHubOAuthStateJdbcRepository oauthStateRepository;
    private final GitHubOAuthClient oauthClient;
    private final GitHubInstallationRepository installationRepository;
    private final GitHubInstallationUserRepository installationUserRepository;
    private final GitHubUserRepositoryAccessRepository repoAccessRepository;
    private final ConnectedRepositoryRepository connectedRepositoryRepository;
    private final AnalysisEventFactory analysisEventFactory;
    private final AnalysisEventPublisher analysisEventPublisher;

    private final SecureRandom secureRandom = new SecureRandom();

    @Transactional
    public InitiateResponse initiateInstallation(UUID userId) {
        byte[] bytes = new byte[32];
        secureRandom.nextBytes(bytes);
        String rawState = Base64.getUrlEncoder().withoutPadding().encodeToString(bytes);
        Instant expiresAt = Instant.now().plus(Duration.ofMinutes(10));
        oauthStateRepository.saveState(sha256Hex(rawState), userId, expiresAt);

        String url = properties.getOauthAuthorizeUrl()
                + "?client_id=" + URLEncoder.encode(properties.getClientId() != null ? properties.getClientId() : "", StandardCharsets.UTF_8)
                + "&state=" + URLEncoder.encode(rawState, StandardCharsets.UTF_8);
        return new InitiateResponse(rawState, url, expiresAt);
    }

    @Transactional
    public CallbackResult handleCallback(UUID callerUserId, String code, String state, Long githubInstallationId) {
        if (code == null || code.isBlank() || state == null || state.isBlank() || githubInstallationId == null) {
            throw new VorixProblemException(HttpStatus.BAD_REQUEST, "INVALID_OAUTH_CALLBACK",
                    "Bad Request", "code, state, and installationId are required.");
        }

        // Atomic single-use CSRF state consumption bound to authenticated callerUserId (Q-B2)
        boolean consumed = oauthStateRepository.consumeStateAtomically(sha256Hex(state), callerUserId);
        if (!consumed) {
            throw new VorixProblemException(HttpStatus.FORBIDDEN, "INVALID_OR_EXPIRED_OAUTH_STATE",
                    "Forbidden", "OAuth state is invalid, expired, already used, or belongs to a different user.");
        }

        // Transient user OAuth token: NEVER persisted at rest or logged
        String userAccessToken = oauthClient.exchangeCodeForUserAccessToken(code);
        GitHubUserProfile profile = oauthClient.getAuthenticatedUser(userAccessToken);
        List<GitHubUserInstallation> installations = oauthClient.getUserInstallations(userAccessToken);

        GitHubUserInstallation verifiedInstall = installations.stream()
                .filter(i -> Objects.equals(i.id(), githubInstallationId))
                .findFirst()
                .orElseThrow(() -> new VorixProblemException(
                        HttpStatus.FORBIDDEN,
                        "GITHUB_INSTALLATION_ACCESS_DENIED",
                        "Forbidden",
                        "Authenticated GitHub user does not have access to installation " + githubInstallationId
                ));

        // Per-repository verification (defeats intra-org IDOR!)
        List<GitHubUserRepoPermission> accessibleRepos = oauthClient
                .getUserInstallationRepositories(userAccessToken, githubInstallationId);

        // Handle callback-before-webhook race idempotently
        GitHubInstallation installation = installationRepository.findByGithubInstallationId(githubInstallationId)
                .orElseGet(() -> {
                    GitHubUserInstallation meta = verifiedInstall;
                    try {
                        GitHubUserInstallation fetched = oauthClient.getAppInstallationMetadata(githubInstallationId);
                        if (fetched != null) {
                            meta = fetched;
                        }
                    } catch (Exception ex) {
                        log.debug("Using /user/installations metadata for installation {}: {}", githubInstallationId, ex.getMessage());
                    }
                    LocalDateTime now = LocalDateTime.now();
                    return installationRepository.save(GitHubInstallation.builder()
                            .githubInstallationId(meta.id())
                            .githubAccountId(meta.accountId())
                            .accountLogin(meta.accountLogin())
                            .accountType(meta.accountType())
                            .targetType(meta.targetType())
                            .active(true)
                            .installedAt(now)
                            .createdAt(now)
                            .updatedAt(now)
                            .build());
                });

        Instant now = Instant.now();
        boolean hasAnyAdmin = accessibleRepos.stream().anyMatch(repo -> repo.admin());
        GitHubInstallationUser binding = installationUserRepository
                .findByUserIdAndInstallation_Id(callerUserId, installation.getId())
                .orElseGet(() -> GitHubInstallationUser.builder()
                        .userId(callerUserId)
                        .installation(installation)
                        .createdAt(now)
                        .build());
        binding.setGithubUserId(profile.id());
        binding.setGithubUsername(profile.login());
        binding.setAccessRole(hasAnyAdmin ? "ADMIN" : "MEMBER");
        binding.setVerifiedAt(now);
        binding.setRevokedAt(null);
        binding.setUpdatedAt(now);
        installationUserRepository.save(binding);

        // Refresh per-repository access matrix
        repoAccessRepository.deleteByUserIdAndInstallation_Id(callerUserId, installation.getId());
        repoAccessRepository.flush();
        int linkableCount = 0;
        for (GitHubUserRepoPermission rp : accessibleRepos) {
            if (rp.canLink()) {
                linkableCount++;
            }
            repoAccessRepository.save(GitHubUserRepositoryAccess.builder()
                    .userId(callerUserId)
                    .installation(installation)
                    .githubRepositoryId(rp.githubRepositoryId())
                    .repositoryFullName(rp.fullName())
                    .permissionLevel(rp.highestPermissionLevel())
                    .canLink(rp.canLink())
                    .verifiedAt(now)
                    .build());
            upsertDiscoveredRepository(installation, rp);
        }

        return new CallbackResult(
                installation.getId(),
                installation.getGithubInstallationId(),
                installation.getAccountLogin(),
                installation.getAccountType(),
                accessibleRepos.size(),
                linkableCount
        );
    }

    @Transactional
    public SyncResult syncInstallationRepositories(UUID callerUserId, UUID installationId) {
        GitHubInstallation installation = installationRepository.findById(installationId)
                .orElseThrow(() -> new VorixProblemException(HttpStatus.NOT_FOUND, "INSTALLATION_NOT_FOUND",
                        "Not Found", "GitHub installation not found."));
        verifyActiveUserInstallationBinding(callerUserId, installation);

        List<GitHubUserRepoPermission> remoteRepos = oauthClient.listInstallationRepositories(installation.getGithubInstallationId());
        Set<Long> seenGithubIds = new HashSet<>();
        int discoveredOrReactivated = 0;
        for (GitHubUserRepoPermission rp : remoteRepos) {
            seenGithubIds.add(rp.githubRepositoryId());
            if (upsertDiscoveredRepository(installation, rp)) {
                discoveredOrReactivated++;
            }
        }

        int deactivated = 0;
        Instant now = Instant.now();
        List<ConnectedRepository> existing = connectedRepositoryRepository.findAllByInstallationIdForUpdate(installation.getId());
        for (ConnectedRepository repo : existing) {
            if (Boolean.TRUE.equals(repo.getIsActive()) && !seenGithubIds.contains(repo.getGithubRepositoryId())) {
                Long prevProject = repo.getProjectId();
                repo.setIsActive(false);
                repo.setDeactivatedAt(now);
                if (prevProject != null) {
                    repo.setLinkVersion(repo.getLinkVersion() + 1L);
                    repo.setProjectId(null);
                    repo.setUnlinkedAt(now);
                    connectedRepositoryRepository.save(repo);
                    var unlinkEvent = analysisEventFactory.createRepositoryUnlinkedEvent(
                            repo, prevProject, "REPOSITORY_REMOVED_FROM_GITHUB", null
                    );
                    analysisEventPublisher.publishInCurrentTransaction(unlinkEvent);
                } else {
                    connectedRepositoryRepository.save(repo);
                }
                deactivated++;
            }
        }
        return new SyncResult(installation.getId(), discoveredOrReactivated, deactivated);
    }

    public GitHubInstallationUser verifyActiveUserInstallationBinding(UUID userId, GitHubInstallation installation) {
        if (!Boolean.TRUE.equals(installation.getActive()) || installation.getDeletedAt() != null) {
            throw new VorixProblemException(HttpStatus.CONFLICT, "INSTALLATION_INACTIVE",
                    "Conflict", "GitHub installation is suspended or deleted.");
        }
        GitHubInstallationUser binding = installationUserRepository
                .findByUserIdAndInstallation_Id(userId, installation.getId())
                .orElseThrow(() -> new VorixProblemException(HttpStatus.FORBIDDEN, "INSTALLATION_ACCESS_DENIED",
                        "Forbidden", "Caller is not verified on this GitHub installation."));
        if (binding.getRevokedAt() != null) {
            throw new VorixProblemException(HttpStatus.FORBIDDEN, "INSTALLATION_ACCESS_REVOKED",
                    "Forbidden", "Caller's access to this GitHub installation has been revoked.");
        }
        Duration ttl = "Organization".equalsIgnoreCase(installation.getAccountType())
                ? properties.getOrgVerificationTtl()
                : properties.getUserVerificationTtl();
        if (ttl != null && binding.getVerifiedAt().plus(ttl).isBefore(Instant.now())) {
            throw new VorixProblemException(HttpStatus.FORBIDDEN, "GITHUB_REVERIFICATION_REQUIRED",
                    "Forbidden", "GitHub installation verification has expired. Please re-verify via GitHub OAuth.");
        }
        return binding;
    }

    private boolean upsertDiscoveredRepository(GitHubInstallation installation, GitHubUserRepoPermission rp) {
        Optional<ConnectedRepository> existingOpt = connectedRepositoryRepository
                .findByGithubRepositoryIdForUpdate(rp.githubRepositoryId());
        if (existingOpt.isPresent()) {
            ConnectedRepository repo = existingOpt.get();
            boolean reactivated = !Boolean.TRUE.equals(repo.getIsActive());
            repo.setInstallation(installation);
            repo.setOwner(rp.owner());
            repo.setRepositoryName(rp.name());
            repo.setFullName(rp.fullName());
            repo.setDefaultBranch(rp.defaultBranch());
            repo.setIsPrivate(rp.isPrivate());
            repo.setVisibility(rp.visibility());
            repo.setArchived(rp.archived());
            repo.setDisabled(rp.disabled());
            repo.setCloneUrl(rp.cloneUrl());
            repo.setHtmlUrl(rp.htmlUrl());
            repo.setPrimaryLanguage(rp.language());
            if (reactivated) {
                // Rediscovery preserves canonical row and monotonic link_version (Q-B4 / Q-D4)
                repo.setIsActive(true);
                repo.setProjectId(null);
                repo.setDeactivatedAt(null);
            }
            connectedRepositoryRepository.save(repo);
            return reactivated;
        }

        connectedRepositoryRepository.save(ConnectedRepository.builder()
                .projectId(null)
                .linkVersion(0L)
                .installation(installation)
                .githubRepositoryId(rp.githubRepositoryId())
                .owner(rp.owner())
                .repositoryName(rp.name())
                .fullName(rp.fullName())
                .defaultBranch(rp.defaultBranch())
                .isPrivate(rp.isPrivate())
                .visibility(rp.visibility())
                .archived(rp.archived())
                .disabled(rp.disabled())
                .cloneUrl(rp.cloneUrl())
                .htmlUrl(rp.htmlUrl())
                .primaryLanguage(rp.language())
                .isActive(true)
                .build());
        return true;
    }

    private static String sha256Hex(String input) {
        try {
            byte[] digest = MessageDigest.getInstance("SHA-256").digest(input.getBytes(StandardCharsets.UTF_8));
            return HexFormat.of().formatHex(digest);
        } catch (Exception ex) {
            throw new IllegalStateException(ex);
        }
    }
}
