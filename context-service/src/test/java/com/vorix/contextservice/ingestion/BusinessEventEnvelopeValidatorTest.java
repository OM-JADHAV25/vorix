package com.vorix.contextservice.ingestion;

import com.vorix.contextservice.domain.validation.GitRefNormalizer;
import com.vorix.contextservice.ingestion.contract.BusinessEventEnvelopeValidator;
import com.vorix.contextservice.ingestion.contract.ContextBusinessEventPayloads.ProjectDeletedPayload;
import com.vorix.contextservice.ingestion.contract.ContextBusinessEventPayloads.ProjectLifecyclePayload;
import com.vorix.contextservice.ingestion.contract.ContextBusinessEventPayloads.PullRequestAnalysisPayload;
import com.vorix.contextservice.ingestion.contract.ContextBusinessEventPayloads.PushAnalysisPayload;
import com.vorix.contextservice.ingestion.contract.ContextBusinessEventPayloads.RepositoryLinkedPayload;
import com.vorix.contextservice.ingestion.contract.ContextBusinessEventPayloads.RepositoryUnlinkedPayload;
import com.vorix.contextservice.ingestion.contract.InvalidBusinessEventException;
import com.vorix.contextservice.ingestion.contract.VorixEventEnvelope;
import org.junit.jupiter.api.Test;

import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class BusinessEventEnvelopeValidatorTest {

    private final BusinessEventEnvelopeValidator validator = new BusinessEventEnvelopeValidator();

    @Test
    void parsesAllFourValidRepositoryEventTypes() {
        UUID repoId = UUID.randomUUID();
        UUID userId = UUID.randomUUID();
        String headSha = "a".repeat(40);
        String baseSha = "b".repeat(40);

        String linkedJson = envelopeJson(UUID.randomUUID(), "REPOSITORY_LINKED", repoId.toString(),
                """
                {
                  "projectId": 42,
                  "repositoryId": "%s",
                  "linkVersion": 1,
                  "installationId": 1001,
                  "githubRepositoryId": 99001,
                  "fullName": "vorix/core",
                  "defaultBranch": "main",
                  "linkedByUserId": "%s"
                }
                """.formatted(repoId, userId));
        VorixEventEnvelope<?> linked = validator.parseAndValidateRepositoryEvent(linkedJson);
        assertThat(linked.payload()).isInstanceOf(RepositoryLinkedPayload.class);
        assertThat(((RepositoryLinkedPayload) linked.payload()).projectId()).isEqualTo(42L);

        String unlinkedJson = envelopeJson(UUID.randomUUID(), "REPOSITORY_UNLINKED", repoId.toString(),
                """
                {
                  "previousProjectId": 42,
                  "repositoryId": "%s",
                  "linkVersion": 2,
                  "installationId": 1001,
                  "githubRepositoryId": 99001,
                  "fullName": "vorix/core",
                  "reason": "USER_UNLINKED"
                }
                """.formatted(repoId));
        VorixEventEnvelope<?> unlinked = validator.parseAndValidateRepositoryEvent(unlinkedJson);
        assertThat(unlinked.payload()).isInstanceOf(RepositoryUnlinkedPayload.class);

        String pushJson = envelopeJson(UUID.randomUUID(), "PUSH_ANALYSIS_REQUESTED", repoId.toString(),
                """
                {
                  "projectId": 42,
                  "repositoryId": "%s",
                  "linkVersion": 1,
                  "installationId": 1001,
                  "githubRepositoryId": 99001,
                  "fullName": "vorix/core",
                  "defaultBranch": "main",
                  "ref": "refs/heads/main",
                  "baseSha": "%s",
                  "headSha": "%s",
                  "compareTruncated": false,
                  "changedFiles": [{"path": "src/App.java", "changeType": "MODIFIED", "previousPath": null}]
                }
                """.formatted(repoId, baseSha, headSha));
        VorixEventEnvelope<?> push = validator.parseAndValidateRepositoryEvent(pushJson);
        assertThat(push.payload()).isInstanceOf(PushAnalysisPayload.class);

        String prJson = envelopeJson(UUID.randomUUID(), "PR_ANALYSIS_REQUESTED", repoId.toString(),
                """
                {
                  "projectId": 42,
                  "repositoryId": "%s",
                  "linkVersion": 1,
                  "installationId": 1001,
                  "githubRepositoryId": 99001,
                  "fullName": "vorix/core",
                  "defaultBranch": "main",
                  "pullRequestNumber": 77,
                  "ref": "refs/pull/77/head",
                  "baseSha": "%s",
                  "headSha": "%s",
                  "compareTruncated": false,
                  "changedFiles": []
                }
                """.formatted(repoId, baseSha, headSha));
        VorixEventEnvelope<?> pr = validator.parseAndValidateRepositoryEvent(prJson);
        assertThat(pr.payload()).isInstanceOf(PullRequestAnalysisPayload.class);
        assertThat(((PullRequestAnalysisPayload) pr.payload()).pullRequestNumber()).isEqualTo(77L);
    }

    @Test
    void parsesAllFourValidProjectLifecycleEventTypes() {
        String deletedJson = envelopeJson(UUID.randomUUID(), "PROJECT_DELETED", "42",
                """
                {"projectId": 42, "projectLifecycleVersion": 2, "deletionType": "SOFT"}
                """);
        VorixEventEnvelope<?> deleted = validator.parseAndValidateProjectLifecycleEvent(deletedJson);
        assertThat(deleted.payload()).isInstanceOf(ProjectDeletedPayload.class);

        for (String type : new String[]{"PROJECT_ARCHIVED", "PROJECT_UNARCHIVED", "PROJECT_RESTORED"}) {
            String json = envelopeJson(UUID.randomUUID(), type, "42",
                    """
                    {"projectId": 42, "projectLifecycleVersion": 3}
                    """);
            VorixEventEnvelope<?> env = validator.parseAndValidateProjectLifecycleEvent(json);
            assertThat(env.payload()).isInstanceOf(ProjectLifecyclePayload.class);
        }
    }

    @Test
    void rejectsMalformedUnsupportedMissingEventIdExtraFieldsAndKeyMismatches() {
        UUID repoId = UUID.randomUUID();

        assertThatThrownBy(() -> validator.parseAndValidateRepositoryEvent("{not-json"))
                .isInstanceOf(InvalidBusinessEventException.class);

        assertThatThrownBy(() -> validator.parseAndValidateRepositoryEvent("""
                {
                  "eventType": "REPOSITORY_LINKED",
                  "eventVersion": "2.0",
                  "occurredAt": "2026-04-01T00:00:00Z",
                  "correlationId": "corr-1",
                  "causationId": null,
                  "idempotencyKey": "k1",
                  "partitionKey": "%s",
                  "aggregateId": "%s",
                  "payload": {}
                }
                """.formatted(repoId, repoId)))
                .isInstanceOf(InvalidBusinessEventException.class);

        String unsupported = envelopeJson(UUID.randomUUID(), "UNKNOWN_EVENT", repoId.toString(), "{}");
        assertThatThrownBy(() -> validator.parseAndValidateRepositoryEvent(unsupported))
                .isInstanceOf(InvalidBusinessEventException.class);

        // Wrong channel (project event on repository channel)
        String projectOnRepoChannel = envelopeJson(UUID.randomUUID(), "PROJECT_ARCHIVED", "42",
                """
                {"projectId": 42, "projectLifecycleVersion": 1}
                """);
        assertThatThrownBy(() -> validator.parseAndValidateRepositoryEvent(projectOnRepoChannel))
                .isInstanceOf(InvalidBusinessEventException.class);

        // Extra unknown property in payload (additionalProperties=false)
        String extraProp = envelopeJson(UUID.randomUUID(), "PROJECT_ARCHIVED", "42",
                """
                {"projectId": 42, "projectLifecycleVersion": 1, "impersonatedUserId": "attacker"}
                """);
        assertThatThrownBy(() -> validator.parseAndValidateProjectLifecycleEvent(extraProp))
                .isInstanceOf(InvalidBusinessEventException.class);

        // PartitionKey mismatch with aggregate projectId
        String keyMismatch = envelopeJson(UUID.randomUUID(), "PROJECT_ARCHIVED", "99",
                """
                {"projectId": 42, "projectLifecycleVersion": 1}
                """);
        assertThatThrownBy(() -> validator.parseAndValidateProjectLifecycleEvent(keyMismatch))
                .isInstanceOf(InvalidBusinessEventException.class);
    }

    @Test
    void normalizesRefsAndHandlesAllZeroGitShas() {
        assertThat(GitRefNormalizer.canonicalBranchRef("main")).isEqualTo("refs/heads/main");
        assertThat(GitRefNormalizer.canonicalBranchRef("refs/heads/release/v1")).isEqualTo("refs/heads/release/v1");
        assertThat(GitRefNormalizer.isZeroSha("0".repeat(40))).isTrue();
        assertThat(GitRefNormalizer.normalizePersistedSha40OrNull("0".repeat(40))).isNull();
        assertThat(GitRefNormalizer.normalizePersistedSha40OrNull("abcdef1234567890abcdef1234567890abcdef12"))
                .isEqualTo("abcdef1234567890abcdef1234567890abcdef12");
    }

    private static String envelopeJson(UUID eventId, String eventType, String aggregateId, String payloadJson) {
        return """
                {
                  "eventId": "%s",
                  "eventType": "%s",
                  "eventVersion": "2.0",
                  "occurredAt": "2026-04-01T12:00:00Z",
                  "correlationId": "corr-%s",
                  "causationId": null,
                  "idempotencyKey": "idem-%s",
                  "partitionKey": "%s",
                  "aggregateId": "%s",
                  "payload": %s
                }
                """.formatted(eventId, eventType, eventId, eventId, aggregateId, aggregateId, payloadJson);
    }
}
