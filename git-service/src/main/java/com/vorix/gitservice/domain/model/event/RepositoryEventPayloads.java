package com.vorix.gitservice.domain.model.event;

import java.util.List;
import java.util.UUID;

/**
 * Lightweight v2.0 claim-check payloads (Q-E1): zero embedded file bodies.
 */
public final class RepositoryEventPayloads {

    private RepositoryEventPayloads() {
    }

    public record ChangedFileMetadata(
            String path,
            String changeType,
            String previousPath
    ) {
    }

    public record PushAnalysisPayload(
            Long projectId,
            UUID repositoryId,
            long linkVersion,
            Long installationId,
            Long githubRepositoryId,
            String fullName,
            String defaultBranch,
            String ref,
            String baseSha,
            String headSha,
            boolean compareTruncated,
            List<ChangedFileMetadata> changedFiles
    ) {
    }

    public record PullRequestAnalysisPayload(
            Long projectId,
            UUID repositoryId,
            long linkVersion,
            Long installationId,
            Long githubRepositoryId,
            String fullName,
            String defaultBranch,
            Long pullRequestNumber,
            String ref,
            String baseSha,
            String headSha,
            boolean compareTruncated,
            List<ChangedFileMetadata> changedFiles
    ) {
    }

    public record RepositoryLinkedPayload(
            Long projectId,
            UUID repositoryId,
            long linkVersion,
            Long installationId,
            Long githubRepositoryId,
            String fullName,
            String defaultBranch,
            UUID linkedByUserId
    ) {
    }

    public record RepositoryUnlinkedPayload(
            Long previousProjectId,
            UUID repositoryId,
            long linkVersion,
            Long installationId,
            Long githubRepositoryId,
            String fullName,
            String reason
    ) {
    }
}
