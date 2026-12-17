package com.vorix.gitservice.controller;

import com.vorix.gitservice.security.jwt.VorixJwtPrincipal;
import com.vorix.gitservice.service.GitHubOAuthInstallationService;
import com.vorix.gitservice.service.GitHubOAuthInstallationService.CallbackResult;
import com.vorix.gitservice.service.GitHubOAuthInstallationService.InitiateResponse;
import com.vorix.gitservice.service.GitHubOAuthInstallationService.SyncResult;
import com.vorix.gitservice.service.RepositoryLinkService;
import com.vorix.gitservice.service.RepositoryLinkService.RepositoryLinkResponse;
import jakarta.validation.Valid;
import jakarta.validation.constraints.NotBlank;
import jakarta.validation.constraints.NotNull;
import lombok.RequiredArgsConstructor;
import org.springframework.http.ResponseEntity;
import org.springframework.security.access.AccessDeniedException;
import org.springframework.security.core.Authentication;
import org.springframework.web.bind.annotation.*;

import java.util.List;
import java.util.UUID;

@RestController
@RequestMapping("/api/v1/git")
@RequiredArgsConstructor
public class GitInstallationAndRepositoryController {

    public record OAuthCallbackRequest(
            @NotBlank String code,
            @NotBlank String state,
            @NotNull Long installationId
    ) {
    }

    public record LinkRepositoryRequest(@NotNull UUID repositoryId) {
    }

    private final GitHubOAuthInstallationService oauthInstallationService;
    private final RepositoryLinkService repositoryLinkService;

    @PostMapping("/github/installations/initiate")
    public ResponseEntity<InitiateResponse> initiateInstallation(Authentication auth) {
        VorixJwtPrincipal principal = requireAccessUser(auth);
        return ResponseEntity.ok(oauthInstallationService.initiateInstallation(principal.userId()));
    }

    @PostMapping("/github/installations/callback")
    public ResponseEntity<CallbackResult> handleInstallationCallback(
            Authentication auth,
            @Valid @RequestBody OAuthCallbackRequest request
    ) {
        VorixJwtPrincipal principal = requireAccessUser(auth);
        return ResponseEntity.ok(oauthInstallationService.handleCallback(
                principal.userId(), request.code(), request.state(), request.installationId()
        ));
    }

    @PostMapping("/installations/{installationId}/sync")
    public ResponseEntity<SyncResult> syncInstallation(
            Authentication auth,
            @PathVariable UUID installationId
    ) {
        VorixJwtPrincipal principal = requireAccessUser(auth);
        return ResponseEntity.ok(oauthInstallationService.syncInstallationRepositories(principal.userId(), installationId));
    }

    @PostMapping("/projects/{projectId}/repositories/link")
    public ResponseEntity<RepositoryLinkResponse> linkRepository(
            Authentication auth,
            @PathVariable Long projectId,
            @Valid @RequestBody LinkRepositoryRequest request
    ) {
        VorixJwtPrincipal principal = requireAccessUser(auth);
        return ResponseEntity.ok(repositoryLinkService.linkRepository(principal, projectId, request.repositoryId()));
    }

    @DeleteMapping("/projects/{projectId}/repositories/{repositoryId}/link")
    public ResponseEntity<RepositoryLinkResponse> unlinkRepository(
            Authentication auth,
            @PathVariable Long projectId,
            @PathVariable UUID repositoryId
    ) {
        VorixJwtPrincipal principal = requireAccessUser(auth);
        return ResponseEntity.ok(repositoryLinkService.unlinkRepository(principal, projectId, repositoryId));
    }

    @GetMapping("/projects/{projectId}/repositories")
    public ResponseEntity<List<RepositoryLinkResponse>> listProjectRepositories(
            Authentication auth,
            @PathVariable Long projectId
    ) {
        VorixJwtPrincipal principal = requireAccessUser(auth);
        return ResponseEntity.ok(repositoryLinkService.listProjectRepositories(principal, projectId));
    }

    @GetMapping("/repositories/{repositoryId}")
    public ResponseEntity<RepositoryLinkResponse> getRepositoryDetails(
            Authentication auth,
            @PathVariable UUID repositoryId
    ) {
        VorixJwtPrincipal principal = requireAccessUser(auth);
        return ResponseEntity.ok(repositoryLinkService.getRepositoryDetails(principal, repositoryId));
    }

    private static VorixJwtPrincipal requireAccessUser(Authentication auth) {
        if (auth == null || !(auth.getPrincipal() instanceof VorixJwtPrincipal principal)
                || !principal.isAccessToken()
                || !principal.hasAudience("vorix-api")) {
            throw new AccessDeniedException("Verified user ACCESS JWT with aud=vorix-api is required.");
        }
        return principal;
    }
}
