package com.vorix.gitservice.service.content;

import com.fasterxml.jackson.databind.JsonNode;
import com.vorix.gitservice.client.GitHubContentClient;
import com.vorix.gitservice.client.GitHubContentClient.GitHubArchiveStream;
import com.vorix.gitservice.domain.model.ConnectedRepository;
import com.vorix.gitservice.domain.repository.ConnectedRepositoryRepository;
import com.vorix.gitservice.domain.validation.SafeProjectIdValidator;
import com.vorix.gitservice.exception.VorixProblemException;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.http.HttpStatus;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

import java.nio.charset.StandardCharsets;
import java.util.*;

@Slf4j
@Service
@RequiredArgsConstructor
public class InternalRepositoryContentService {

    public record RepositoryMetadataResponse(
            UUID repositoryId,
            Long projectId,
            long linkVersion,
            Long githubRepositoryId,
            Long installationId,
            String owner,
            String repositoryName,
            String fullName,
            String defaultBranch,
            boolean isPrivate,
            boolean isActive,
            boolean installationActive
    ) {
    }

    public record TreeEntryDto(String path, String sha, String mode, String entryType, Long size) {
    }

    public record RepositoryTreeResponse(
            UUID repositoryId,
            long linkVersion,
            String treeSha,
            boolean truncated,
            String retrievalStatus,
            List<TreeEntryDto> entries
    ) {
    }

    public record CompareChangedFileDto(
            String path,
            String changeType,
            String previousPath,
            String blobSha,
            int additions,
            int deletions
    ) {
    }

    public record CommitCompareResponse(
            UUID repositoryId,
            long linkVersion,
            String status,
            int aheadBy,
            int behindBy,
            int totalCommits,
            boolean truncated,
            String retrievalStatus,
            List<CompareChangedFileDto> changedFiles
    ) {
    }

    public record BlobRequestItem(String path, String blobSha, String mode) {
    }

    public record BlobBatchItemResult(
            String path,
            String blobSha,
            String status,
            long sizeBytes,
            String content
    ) {
    }

    public record BlobBatchResponse(
            UUID repositoryId,
            long linkVersion,
            String retrievalStatus,
            List<BlobBatchItemResult> items
    ) {
    }

    public record BranchRefResponse(UUID repositoryId, long linkVersion, String ref, String commitSha) {
    }

    public record ActiveRepositoryVersion(UUID repositoryId, long linkVersion) {
    }

    public record ProjectActiveVersionsResponse(Long projectId, List<ActiveRepositoryVersion> repositories) {
    }

    private final ConnectedRepositoryRepository repositoryRepository;
    private final GitHubContentClient contentClient;

    @Value("${vorix.github.content.max-archive-bytes:262144000}")
    private long maxArchiveBytes = 262_144_000L; // 250 MB

    @Value("${vorix.github.content.max-blob-bytes:1048576}")
    private long maxIndexableBlobBytes = 1_048_576L; // 1 MB

    @Transactional(readOnly = true)
    public ConnectedRepository requireActiveLinkedRepository(UUID repositoryId) {
        ConnectedRepository repo = repositoryRepository.findById(repositoryId)
                .orElseThrow(() -> new VorixProblemException(HttpStatus.NOT_FOUND, "REPOSITORY_NOT_FOUND",
                        "Not Found", "Repository not found."));
        if (repo.getInstallation() == null || repo.getInstallation().getDeletedAt() != null) {
            throw new VorixProblemException(HttpStatus.CONFLICT, "INSTALLATION_DELETED",
                    "Conflict", "GitHub installation has been deleted.");
        }
        if (!Boolean.TRUE.equals(repo.getInstallation().getActive())) {
            throw new VorixProblemException(HttpStatus.LOCKED, "INSTALLATION_SUSPENDED",
                    "Locked", "GitHub installation is currently suspended.");
        }
        if (!Boolean.TRUE.equals(repo.getIsActive()) || repo.getProjectId() == null) {
            throw new VorixProblemException(HttpStatus.CONFLICT, "REPOSITORY_UNLINKED_OR_INACTIVE",
                    "Conflict", "Repository is inactive or not linked to an active project.");
        }
        return repo;
    }

    @Transactional(readOnly = true)
    public RepositoryMetadataResponse getMetadata(UUID repositoryId) {
        ConnectedRepository repo = requireActiveLinkedRepository(repositoryId);
        return new RepositoryMetadataResponse(
                repo.getId(),
                repo.getProjectId(),
                repo.getLinkVersion(),
                repo.getGithubRepositoryId(),
                repo.getInstallation().getGithubInstallationId(),
                repo.getOwner(),
                repo.getRepositoryName(),
                repo.getFullName(),
                repo.getDefaultBranch(),
                Boolean.TRUE.equals(repo.getIsPrivate()),
                Boolean.TRUE.equals(repo.getIsActive()),
                Boolean.TRUE.equals(repo.getInstallation().getActive())
        );
    }

    public RepositoryTreeResponse getTree(UUID repositoryId, String ref, boolean recursive, String treeSha) {
        ConnectedRepository repo = requireActiveLinkedRepository(repositoryId);
        String target = (treeSha != null && !treeSha.isBlank()) ? treeSha : ref;
        String path = "/repos/" + repo.getOwner() + "/" + repo.getRepositoryName()
                + "/git/trees/" + target + (recursive ? "?recursive=1" : "");

        JsonNode root = contentClient.getJson(repo.getInstallation().getGithubInstallationId(), path);
        boolean truncated = root.path("truncated").asBoolean(false);
        List<TreeEntryDto> entries = new ArrayList<>();
        JsonNode arr = root.path("tree");
        if (arr.isArray()) {
            for (JsonNode n : arr) {
                String mode = n.path("mode").asText("");
                entries.add(new TreeEntryDto(
                        n.path("path").asText(),
                        n.path("sha").asText(),
                        mode,
                        classifyGitMode(mode, n.path("type").asText("blob")),
                        n.hasNonNull("size") ? n.get("size").asLong() : null
                ));
            }
        }
        return new RepositoryTreeResponse(
                repo.getId(),
                repo.getLinkVersion(),
                root.path("sha").asText(target),
                truncated,
                truncated ? "PARTIAL_TRUNCATED" : "COMPLETE",
                entries
        );
    }

    public GitHubArchiveStream openArchiveStream(ConnectedRepository repo, String ref) {
        GitHubArchiveStream archive = contentClient.openTarballStream(
                repo.getInstallation().getGithubInstallationId(), repo.getOwner(), repo.getRepositoryName(), ref
        );
        if (archive.contentLength() > maxArchiveBytes) {
            try {
                archive.stream().close();
            } catch (Exception ignored) {
            }
            throw new VorixProblemException(HttpStatus.CONTENT_TOO_LARGE, "ARCHIVE_SIZE_LIMIT_EXCEEDED",
                    "Payload Too Large", "Archive Content-Length (" + archive.contentLength() + ") exceeds limit of " + maxArchiveBytes + " bytes.");
        }
        return archive;
    }

    public long getMaxArchiveBytes() {
        return maxArchiveBytes;
    }

    public CommitCompareResponse compareCommits(UUID repositoryId, String base, String head) {
        ConnectedRepository repo = requireActiveLinkedRepository(repositoryId);
        String path = "/repos/" + repo.getOwner() + "/" + repo.getRepositoryName() + "/compare/" + base + "..." + head;
        JsonNode root = contentClient.getJson(repo.getInstallation().getGithubInstallationId(), path);

        List<CompareChangedFileDto> changedFiles = new ArrayList<>();
        JsonNode files = root.path("files");
        if (files.isArray()) {
            for (JsonNode f : files) {
                String rawStatus = f.path("status").asText("modified").toUpperCase(Locale.ROOT);
                String normalizedType = switch (rawStatus) {
                    case "ADDED" -> "ADDED";
                    case "REMOVED" -> "REMOVED";
                    case "RENAMED" -> "RENAMED";
                    default -> "MODIFIED";
                };
                changedFiles.add(new CompareChangedFileDto(
                        f.path("filename").asText(),
                        normalizedType,
                        f.hasNonNull("previous_filename") ? f.get("previous_filename").asText() : null,
                        f.path("sha").asText(null),
                        f.path("additions").asInt(0),
                        f.path("deletions").asInt(0)
                ));
            }
        }
        int totalCommits = root.path("total_commits").asInt(0);
        boolean truncated = changedFiles.size() >= 300 || totalCommits > 250;
        return new CommitCompareResponse(
                repo.getId(),
                repo.getLinkVersion(),
                root.path("status").asText("unknown"),
                root.path("ahead_by").asInt(0),
                root.path("behind_by").asInt(0),
                totalCommits,
                truncated,
                truncated ? "PARTIAL_TRUNCATED" : "COMPLETE",
                changedFiles
        );
    }

    public BlobBatchResponse fetchBlobs(UUID repositoryId, String ref, List<BlobRequestItem> items) {
        if (items == null || items.isEmpty() || items.size() > 50) {
            throw new VorixProblemException(HttpStatus.BAD_REQUEST, "INVALID_BLOB_BATCH_SIZE",
                    "Bad Request", "Blob batch must contain between 1 and 50 items.");
        }
        ConnectedRepository repo = requireActiveLinkedRepository(repositoryId);
        Long ghInstallId = repo.getInstallation().getGithubInstallationId();

        List<BlobBatchItemResult> results = new ArrayList<>(items.size());
        int completeCount = 0;
        int failedCount = 0;

        for (BlobRequestItem item : items) {
            if ("120000".equals(item.mode())) {
                results.add(new BlobBatchItemResult(item.path(), item.blobSha(), "SKIPPED_SYMLINK", 0L, null));
                continue;
            }
            if ("160000".equals(item.mode())) {
                results.add(new BlobBatchItemResult(item.path(), item.blobSha(), "SKIPPED_SUBMODULE", 0L, null));
                continue;
            }
            if (ContentSafetyClassifier.hasBinaryExtension(item.path())) {
                results.add(new BlobBatchItemResult(item.path(), item.blobSha(), "SKIPPED_BINARY", 0L, null));
                continue;
            }

            try {
                JsonNode node;
                if (item.blobSha() != null && !item.blobSha().isBlank()) {
                    node = contentClient.getJson(ghInstallId,
                            "/repos/" + repo.getOwner() + "/" + repo.getRepositoryName() + "/git/blobs/" + item.blobSha());
                } else {
                    node = contentClient.getJson(ghInstallId,
                            "/repos/" + repo.getOwner() + "/" + repo.getRepositoryName() + "/contents/" + item.path()
                                    + (ref != null && !ref.isBlank() ? "?ref=" + ref : ""));
                }

                long size = node.path("size").asLong(0L);
                if (size > maxIndexableBlobBytes) {
                    results.add(new BlobBatchItemResult(item.path(), node.path("sha").asText(item.blobSha()), "SKIPPED_OVERSIZED", size, null));
                    continue;
                }

                String encoding = node.path("encoding").asText("base64");
                String rawContent = node.path("content").asText("");
                byte[] decodedBytes = "base64".equalsIgnoreCase(encoding)
                        ? Base64.getMimeDecoder().decode(rawContent)
                        : rawContent.getBytes(StandardCharsets.UTF_8);

                if (decodedBytes.length > maxIndexableBlobBytes) {
                    results.add(new BlobBatchItemResult(item.path(), node.path("sha").asText(item.blobSha()), "SKIPPED_OVERSIZED", decodedBytes.length, null));
                    continue;
                }
                if (ContentSafetyClassifier.isBinary(decodedBytes)) {
                    results.add(new BlobBatchItemResult(item.path(), node.path("sha").asText(item.blobSha()), "SKIPPED_BINARY", decodedBytes.length, null));
                    continue;
                }
                if (ContentSafetyClassifier.isGitLfsPointer(decodedBytes)) {
                    results.add(new BlobBatchItemResult(item.path(), node.path("sha").asText(item.blobSha()), "SKIPPED_LFS", decodedBytes.length, null));
                    continue;
                }

                results.add(new BlobBatchItemResult(
                        item.path(),
                        node.path("sha").asText(item.blobSha()),
                        "COMPLETE",
                        decodedBytes.length,
                        new String(decodedBytes, StandardCharsets.UTF_8)
                ));
                completeCount++;
            } catch (VorixProblemException ex) {
                if (ex.getStatus() == HttpStatus.NOT_FOUND) {
                    results.add(new BlobBatchItemResult(item.path(), item.blobSha(), "NOT_FOUND", 0L, null));
                    failedCount++;
                } else {
                    throw ex;
                }
            }
        }

        String batchStatus = (failedCount == 0) ? "COMPLETE" : (completeCount > 0 ? "PARTIAL" : "FAILED");
        return new BlobBatchResponse(repo.getId(), repo.getLinkVersion(), batchStatus, results);
    }

    public BranchRefResponse resolveBranchRef(UUID repositoryId, String ref) {
        ConnectedRepository repo = requireActiveLinkedRepository(repositoryId);
        String cleanRef = ref != null ? ref.replaceFirst("^refs/heads/", "") : repo.getDefaultBranch();
        JsonNode commitNode = contentClient.getJson(
                repo.getInstallation().getGithubInstallationId(),
                "/repos/" + repo.getOwner() + "/" + repo.getRepositoryName() + "/commits/" + cleanRef
        );
        return new BranchRefResponse(repo.getId(), repo.getLinkVersion(), ref, commitNode.path("sha").asText());
    }

    @Transactional(readOnly = true)
    public ProjectActiveVersionsResponse getProjectActiveVersions(Long projectId) {
        SafeProjectIdValidator.requireValid(projectId);
        List<ActiveRepositoryVersion> active = repositoryRepository.findByProjectIdAndIsActiveTrue(projectId).stream()
                .filter(r -> r.getInstallation() != null
                        && Boolean.TRUE.equals(r.getInstallation().getActive())
                        && r.getInstallation().getDeletedAt() == null)
                .map(r -> new ActiveRepositoryVersion(r.getId(), r.getLinkVersion()))
                .toList();
        return new ProjectActiveVersionsResponse(projectId, active);
    }

    private static String classifyGitMode(String mode, String rawType) {
        if ("120000".equals(mode)) return "SYMLINK";
        if ("160000".equals(mode)) return "SUBMODULE";
        if ("040000".equals(mode) || "tree".equalsIgnoreCase(rawType)) return "TREE";
        return "BLOB";
    }
}
