package com.vorix.gitservice.service.event;

import com.vorix.gitservice.domain.model.ConnectedRepository;
import com.vorix.gitservice.domain.model.analysis.AnalysisContext;
import com.vorix.gitservice.domain.model.event.RepositoryEventPayloads.ChangedFileMetadata;
import com.vorix.gitservice.domain.model.event.RepositoryEventPayloads.PullRequestAnalysisPayload;
import com.vorix.gitservice.domain.model.event.RepositoryEventPayloads.PushAnalysisPayload;
import com.vorix.gitservice.domain.model.event.RepositoryEventPayloads.RepositoryLinkedPayload;
import com.vorix.gitservice.domain.model.event.RepositoryEventPayloads.RepositoryUnlinkedPayload;
import com.vorix.gitservice.domain.model.event.VorixEventEnvelope;
import org.slf4j.MDC;
import org.springframework.stereotype.Component;

import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.util.List;
import java.util.UUID;

@Component
public class AnalysisEventFactory {

    public static final String EVENT_PUSH_ANALYSIS_REQUESTED = "PUSH_ANALYSIS_REQUESTED";
    public static final String EVENT_PR_ANALYSIS_REQUESTED = "PR_ANALYSIS_REQUESTED";
    public static final String EVENT_REPOSITORY_LINKED = "REPOSITORY_LINKED";
    public static final String EVENT_REPOSITORY_UNLINKED = "REPOSITORY_UNLINKED";

    public VorixEventEnvelope<?> createAnalysisEvent(AnalysisContext context, String deliveryId) {
        boolean isPullRequest = EVENT_PR_ANALYSIS_REQUESTED.equals(context.triggerType())
                || context.pullRequestNumber() != null;
        String eventType = isPullRequest ? EVENT_PR_ANALYSIS_REQUESTED : EVENT_PUSH_ANALYSIS_REQUESTED;
        String headSha = context.comparison().headSha();
        String effectiveDelivery = (deliveryId != null && !deliveryId.isBlank()) ? deliveryId : "manual";
        String idempotencyKey = eventType + ":repo:" + context.repositoryId()
                + ":v:" + context.linkVersion()
                + ":delivery:" + effectiveDelivery
                + ":sha:" + headSha;

        UUID eventId = UUID.nameUUIDFromBytes(idempotencyKey.getBytes(StandardCharsets.UTF_8));
        String partitionKey = context.repositoryId().toString();
        String correlationId = resolveCorrelationId();

        List<ChangedFileMetadata> changedFiles = context.comparison().changedFiles().stream()
                .map(f -> new ChangedFileMetadata(f.path(), f.changeType().name(), null))
                .toList();
        boolean compareTruncated = changedFiles.size() >= 300;

        if (isPullRequest) {
            PullRequestAnalysisPayload payload = new PullRequestAnalysisPayload(
                    context.projectId(),
                    context.repositoryId(),
                    context.linkVersion(),
                    context.installationId(),
                    context.repository().providerRepositoryId(),
                    context.repository().fullName(),
                    context.repository().defaultBranch(),
                    context.pullRequestNumber(),
                    context.ref(),
                    context.comparison().baseSha(),
                    headSha,
                    compareTruncated,
                    changedFiles
            );
            return new VorixEventEnvelope<>(
                    eventId,
                    eventType,
                    VorixEventEnvelope.VERSION_2_0,
                    Instant.now(),
                    correlationId,
                    deliveryId,
                    idempotencyKey,
                    partitionKey,
                    partitionKey,
                    payload
            );
        }

        PushAnalysisPayload payload = new PushAnalysisPayload(
                context.projectId(),
                context.repositoryId(),
                context.linkVersion(),
                context.installationId(),
                context.repository().providerRepositoryId(),
                context.repository().fullName(),
                context.repository().defaultBranch(),
                context.ref(),
                context.comparison().baseSha(),
                headSha,
                compareTruncated,
                changedFiles
        );
        return new VorixEventEnvelope<>(
                eventId,
                eventType,
                VorixEventEnvelope.VERSION_2_0,
                Instant.now(),
                correlationId,
                deliveryId,
                idempotencyKey,
                partitionKey,
                partitionKey,
                payload
        );
    }

    public VorixEventEnvelope<RepositoryLinkedPayload> createRepositoryLinkedEvent(
            ConnectedRepository repo,
            UUID linkedByUserId,
            String causationId
    ) {
        String idempotencyKey = EVENT_REPOSITORY_LINKED + ":repo:" + repo.getId() + ":v:" + repo.getLinkVersion();
        UUID eventId = UUID.nameUUIDFromBytes(idempotencyKey.getBytes(StandardCharsets.UTF_8));
        String partitionKey = repo.getId().toString();
        RepositoryLinkedPayload payload = new RepositoryLinkedPayload(
                repo.getProjectId(),
                repo.getId(),
                repo.getLinkVersion(),
                repo.getInstallation().getGithubInstallationId(),
                repo.getGithubRepositoryId(),
                repo.getFullName(),
                repo.getDefaultBranch(),
                linkedByUserId
        );
        return new VorixEventEnvelope<>(
                eventId,
                EVENT_REPOSITORY_LINKED,
                VorixEventEnvelope.VERSION_2_0,
                Instant.now(),
                resolveCorrelationId(),
                causationId,
                idempotencyKey,
                partitionKey,
                partitionKey,
                payload
        );
    }

    public VorixEventEnvelope<RepositoryUnlinkedPayload> createRepositoryUnlinkedEvent(
            ConnectedRepository repo,
            Long previousProjectId,
            String reason,
            String causationId
    ) {
        String idempotencyKey = EVENT_REPOSITORY_UNLINKED + ":repo:" + repo.getId() + ":v:" + repo.getLinkVersion();
        UUID eventId = UUID.nameUUIDFromBytes(idempotencyKey.getBytes(StandardCharsets.UTF_8));
        String partitionKey = repo.getId().toString();
        RepositoryUnlinkedPayload payload = new RepositoryUnlinkedPayload(
                previousProjectId,
                repo.getId(),
                repo.getLinkVersion(),
                repo.getInstallation().getGithubInstallationId(),
                repo.getGithubRepositoryId(),
                repo.getFullName(),
                reason
        );
        return new VorixEventEnvelope<>(
                eventId,
                EVENT_REPOSITORY_UNLINKED,
                VorixEventEnvelope.VERSION_2_0,
                Instant.now(),
                resolveCorrelationId(),
                causationId,
                idempotencyKey,
                partitionKey,
                partitionKey,
                payload
        );
    }

    private static String resolveCorrelationId() {
        String correlationId = MDC.get("correlationId");
        return (correlationId != null && !correlationId.isBlank()) ? correlationId : UUID.randomUUID().toString();
    }
}
