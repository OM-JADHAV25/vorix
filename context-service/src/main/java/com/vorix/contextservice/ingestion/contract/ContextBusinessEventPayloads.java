package com.vorix.contextservice.ingestion.contract;

import java.util.List;
import java.util.UUID;

/**
 * Typed v2.0 business event payloads matching contracts/events/v2/*.schema.json.
 */
public final class ContextBusinessEventPayloads {

    private ContextBusinessEventPayloads() {
    }

    public record ChangedFileMetadata(
            String path,
            String changeType,
            String previousPath
    ) {
    }

    public record RepositoryLinkedPayload(
            long projectId,
            UUID repositoryId,
            long linkVersion,
            long installationId,
            long githubRepositoryId,
            String fullName,
            String defaultBranch,
            UUID linkedByUserId
    ) {
    }

    public record RepositoryUnlinkedPayload(
            long previousProjectId,
            UUID repositoryId,
            long linkVersion,
            long installationId,
            long githubRepositoryId,
            String fullName,
            String reason
    ) {
    }

    public record PushAnalysisPayload(
            long projectId,
            UUID repositoryId,
            long linkVersion,
            long installationId,
            long githubRepositoryId,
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
            long projectId,
            UUID repositoryId,
            long linkVersion,
            long installationId,
            long githubRepositoryId,
            String fullName,
            String defaultBranch,
            long pullRequestNumber,
            String ref,
            String baseSha,
            String headSha,
            boolean compareTruncated,
            List<ChangedFileMetadata> changedFiles
    ) {
    }

    public record ProjectDeletedPayload(
            long projectId,
            long projectLifecycleVersion,
            String deletionType
    ) {
    }

    public record ProjectLifecyclePayload(
            long projectId,
            long projectLifecycleVersion
    ) {
    }
}
