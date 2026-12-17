package com.vorix.gitservice.controller;

import com.vorix.gitservice.client.GitHubContentClient.GitHubArchiveStream;
import com.vorix.gitservice.domain.model.ConnectedRepository;
import com.vorix.gitservice.exception.VorixProblemException;
import com.vorix.gitservice.security.jwt.VorixJwtPrincipal;
import com.vorix.gitservice.service.content.InternalRepositoryContentService;
import com.vorix.gitservice.service.content.InternalRepositoryContentService.*;
import jakarta.validation.Valid;
import jakarta.validation.constraints.NotEmpty;
import jakarta.validation.constraints.Size;
import lombok.RequiredArgsConstructor;
import org.springframework.http.HttpHeaders;
import org.springframework.http.HttpStatus;
import org.springframework.http.MediaType;
import org.springframework.http.ResponseEntity;
import org.springframework.security.access.AccessDeniedException;
import org.springframework.security.core.Authentication;
import org.springframework.web.bind.annotation.*;
import org.springframework.web.servlet.mvc.method.annotation.StreamingResponseBody;

import java.io.InputStream;
import java.util.List;
import java.util.UUID;

@RestController
@RequestMapping("/internal/v1")
@RequiredArgsConstructor
public class InternalRepositoryContentController {

    public static final String LINK_VERSION_HEADER = "X-Vorix-Link-Version";

    public record BlobBatchRequest(
            String ref,
            @NotEmpty @Size(max = 50) List<BlobRequestItem> items
    ) {
    }

    private final InternalRepositoryContentService contentService;

    @GetMapping("/repositories/{repositoryId}")
    public ResponseEntity<RepositoryMetadataResponse> getRepositoryMetadata(
            Authentication auth,
            @PathVariable UUID repositoryId
    ) {
        requireInternalContentServiceToken(auth);
        RepositoryMetadataResponse body = contentService.getMetadata(repositoryId);
        return ResponseEntity.ok()
                .header(LINK_VERSION_HEADER, String.valueOf(body.linkVersion()))
                .body(body);
    }

    @GetMapping("/repositories/{repositoryId}/tree")
    public ResponseEntity<RepositoryTreeResponse> getRepositoryTree(
            Authentication auth,
            @PathVariable UUID repositoryId,
            @RequestParam(required = false) String ref,
            @RequestParam(defaultValue = "true") boolean recursive,
            @RequestParam(required = false) String treeSha
    ) {
        requireInternalContentServiceToken(auth);
        RepositoryTreeResponse body = contentService.getTree(repositoryId, ref, recursive, treeSha);
        return ResponseEntity.ok()
                .header(LINK_VERSION_HEADER, String.valueOf(body.linkVersion()))
                .body(body);
    }

    @GetMapping(value = "/repositories/{repositoryId}/archive", produces = "application/gzip")
    public ResponseEntity<StreamingResponseBody> streamRepositoryArchive(
            Authentication auth,
            @PathVariable UUID repositoryId,
            @RequestParam String ref
    ) {
        requireInternalContentServiceToken(auth);
        ConnectedRepository repo = contentService.requireActiveLinkedRepository(repositoryId);
        GitHubArchiveStream archive = contentService.openArchiveStream(repo, ref);
        long maxBytes = contentService.getMaxArchiveBytes();

        StreamingResponseBody body = outputStream -> {
            try (InputStream in = archive.stream()) {
                byte[] buffer = new byte[16384];
                long total = 0L;
                int read;
                while ((read = in.read(buffer)) != -1) {
                    total += read;
                    if (total > maxBytes) {
                        throw new VorixProblemException(HttpStatus.CONTENT_TOO_LARGE, "ARCHIVE_SIZE_LIMIT_EXCEEDED",
                                "Payload Too Large", "Streamed archive exceeded max byte limit of " + maxBytes);
                    }
                    outputStream.write(buffer, 0, read);
                }
            }
        };

        return ResponseEntity.ok()
                .header(LINK_VERSION_HEADER, String.valueOf(repo.getLinkVersion()))
                .header(HttpHeaders.CONTENT_TYPE, "application/gzip")
                .body(body);
    }

    @GetMapping("/repositories/{repositoryId}/compare")
    public ResponseEntity<CommitCompareResponse> compareCommits(
            Authentication auth,
            @PathVariable UUID repositoryId,
            @RequestParam String base,
            @RequestParam String head
    ) {
        requireInternalContentServiceToken(auth);
        CommitCompareResponse body = contentService.compareCommits(repositoryId, base, head);
        return ResponseEntity.ok()
                .header(LINK_VERSION_HEADER, String.valueOf(body.linkVersion()))
                .body(body);
    }

    @PostMapping(value = "/repositories/{repositoryId}/blobs", consumes = MediaType.APPLICATION_JSON_VALUE)
    public ResponseEntity<BlobBatchResponse> fetchBlobs(
            Authentication auth,
            @PathVariable UUID repositoryId,
            @Valid @RequestBody BlobBatchRequest request
    ) {
        requireInternalContentServiceToken(auth);
        BlobBatchResponse body = contentService.fetchBlobs(repositoryId, request.ref(), request.items());
        return ResponseEntity.ok()
                .header(LINK_VERSION_HEADER, String.valueOf(body.linkVersion()))
                .body(body);
    }

    @GetMapping("/repositories/{repositoryId}/ref")
    public ResponseEntity<BranchRefResponse> resolveBranchRef(
            Authentication auth,
            @PathVariable UUID repositoryId,
            @RequestParam String ref
    ) {
        requireInternalContentServiceToken(auth);
        BranchRefResponse body = contentService.resolveBranchRef(repositoryId, ref);
        return ResponseEntity.ok()
                .header(LINK_VERSION_HEADER, String.valueOf(body.linkVersion()))
                .body(body);
    }

    @GetMapping("/projects/{projectId}/repositories/active-versions")
    public ResponseEntity<ProjectActiveVersionsResponse> getProjectActiveVersions(
            Authentication auth,
            @PathVariable Long projectId
    ) {
        requireInternalContentServiceToken(auth);
        return ResponseEntity.ok(contentService.getProjectActiveVersions(projectId));
    }

    private static void requireInternalContentServiceToken(Authentication auth) {
        if (auth == null || !(auth.getPrincipal() instanceof VorixJwtPrincipal principal)) {
            throw new AccessDeniedException("Verified SERVICE JWT is required.");
        }
        if (!principal.isServiceToken()
                || !principal.hasAudience("git-service")
                || !principal.hasScope("internal:git:content:read")) {
            throw new AccessDeniedException("SERVICE JWT with aud=git-service and scope=internal:git:content:read is required.");
        }
    }
}
