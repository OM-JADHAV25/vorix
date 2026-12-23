package com.vorix.contextservice.ingestion.contract;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.vorix.contextservice.domain.validation.GitRefNormalizer;
import com.vorix.contextservice.domain.validation.SafeProjectIdValidator;
import com.vorix.contextservice.ingestion.contract.ContextBusinessEventPayloads.ChangedFileMetadata;
import com.vorix.contextservice.ingestion.contract.ContextBusinessEventPayloads.ProjectDeletedPayload;
import com.vorix.contextservice.ingestion.contract.ContextBusinessEventPayloads.ProjectLifecyclePayload;
import com.vorix.contextservice.ingestion.contract.ContextBusinessEventPayloads.PullRequestAnalysisPayload;
import com.vorix.contextservice.ingestion.contract.ContextBusinessEventPayloads.PushAnalysisPayload;
import com.vorix.contextservice.ingestion.contract.ContextBusinessEventPayloads.RepositoryLinkedPayload;
import com.vorix.contextservice.ingestion.contract.ContextBusinessEventPayloads.RepositoryUnlinkedPayload;
import org.springframework.stereotype.Component;

import java.time.Instant;
import java.util.ArrayList;
import java.util.Iterator;
import java.util.List;
import java.util.Set;
import java.util.UUID;

/**
 * Strict parser and validator for all 8 v2.0 Vorix business event schemas under contracts/events/v2/.
 * Enforces required fields, exact types, safe projectId bounds, UUID formats, enum values,
 * aggregate/partitionKey consistency, and additionalProperties=false.
 */
@Component
public class BusinessEventEnvelopeValidator {

    public static final String EVENT_REPOSITORY_LINKED = "REPOSITORY_LINKED";
    public static final String EVENT_REPOSITORY_UNLINKED = "REPOSITORY_UNLINKED";
    public static final String EVENT_PUSH_ANALYSIS_REQUESTED = "PUSH_ANALYSIS_REQUESTED";
    public static final String EVENT_PR_ANALYSIS_REQUESTED = "PR_ANALYSIS_REQUESTED";
    public static final String EVENT_PROJECT_DELETED = "PROJECT_DELETED";
    public static final String EVENT_PROJECT_ARCHIVED = "PROJECT_ARCHIVED";
    public static final String EVENT_PROJECT_UNARCHIVED = "PROJECT_UNARCHIVED";
    public static final String EVENT_PROJECT_RESTORED = "PROJECT_RESTORED";

    private static final Set<String> ENVELOPE_FIELDS = Set.of(
            "eventId", "eventType", "eventVersion", "occurredAt",
            "correlationId", "causationId", "idempotencyKey",
            "partitionKey", "aggregateId", "payload"
    );
    private static final Set<String> REPO_EVENT_TYPES = Set.of(
            EVENT_REPOSITORY_LINKED, EVENT_REPOSITORY_UNLINKED,
            EVENT_PUSH_ANALYSIS_REQUESTED, EVENT_PR_ANALYSIS_REQUESTED
    );
    private static final Set<String> PROJECT_EVENT_TYPES = Set.of(
            EVENT_PROJECT_DELETED, EVENT_PROJECT_ARCHIVED,
            EVENT_PROJECT_UNARCHIVED, EVENT_PROJECT_RESTORED
    );
    private static final Set<String> UNLINK_REASONS = Set.of(
            "USER_UNLINKED", "PROJECT_DELETED", "INSTALLATION_DELETED", "REPOSITORY_REMOVED_FROM_GITHUB"
    );
    private static final Set<String> DELETION_TYPES = Set.of("SOFT", "HARD");
    private static final Set<String> CHANGED_FILE_FIELDS = Set.of("path", "changeType", "previousPath");

    private static final Set<String> REPO_LINKED_FIELDS = Set.of(
            "projectId", "repositoryId", "linkVersion", "installationId",
            "githubRepositoryId", "fullName", "defaultBranch", "linkedByUserId"
    );
    private static final Set<String> REPO_UNLINKED_FIELDS = Set.of(
            "previousProjectId", "repositoryId", "linkVersion", "installationId",
            "githubRepositoryId", "fullName", "reason"
    );
    private static final Set<String> PUSH_FIELDS = Set.of(
            "projectId", "repositoryId", "linkVersion", "installationId",
            "githubRepositoryId", "fullName", "defaultBranch", "ref",
            "baseSha", "headSha", "compareTruncated", "changedFiles"
    );
    private static final Set<String> PR_FIELDS = Set.of(
            "projectId", "repositoryId", "linkVersion", "installationId",
            "githubRepositoryId", "fullName", "defaultBranch", "pullRequestNumber",
            "ref", "baseSha", "headSha", "compareTruncated", "changedFiles"
    );
    private static final Set<String> PROJECT_DELETED_FIELDS = Set.of(
            "projectId", "projectLifecycleVersion", "deletionType"
    );
    private static final Set<String> PROJECT_LIFECYCLE_FIELDS = Set.of(
            "projectId", "projectLifecycleVersion"
    );

    private final ObjectMapper objectMapper = new ObjectMapper();

    public VorixEventEnvelope<?> parseAndValidateRepositoryEvent(String rawJson) {
        return parseAndValidate(rawJson, REPO_EVENT_TYPES);
    }

    public VorixEventEnvelope<?> parseAndValidateProjectLifecycleEvent(String rawJson) {
        return parseAndValidate(rawJson, PROJECT_EVENT_TYPES);
    }

    private VorixEventEnvelope<?> parseAndValidate(String rawJson, Set<String> allowedTypes) {
        if (rawJson == null || rawJson.isBlank()) {
            throw new InvalidBusinessEventException("EMPTY_MESSAGE", "Event message must not be blank");
        }
        final JsonNode root;
        try {
            root = objectMapper.readTree(rawJson);
        } catch (Exception ex) {
            throw new InvalidBusinessEventException("MALFORMED_JSON", "Event message is not valid JSON", ex);
        }
        if (root == null || !root.isObject()) {
            throw new InvalidBusinessEventException("INVALID_ENVELOPE", "Event root must be a JSON object");
        }
        rejectUnknownFields(root, ENVELOPE_FIELDS, "envelope");

        UUID eventId = requireUuid(root, "eventId");
        String eventType = requireNonBlankString(root, "eventType", 1, 100);
        if (!allowedTypes.contains(eventType)) {
            throw new InvalidBusinessEventException("UNSUPPORTED_EVENT_TYPE", "Unsupported eventType for channel: " + eventType);
        }
        String eventVersion = requireNonBlankString(root, "eventVersion", 1, 16);
        if (!VorixEventEnvelope.VERSION_2_0.equals(eventVersion)) {
            throw new InvalidBusinessEventException("UNSUPPORTED_EVENT_VERSION", "Unsupported eventVersion: " + eventVersion);
        }
        Instant occurredAt = requireIsoInstant(root, "occurredAt");
        String correlationId = requireNonBlankString(root, "correlationId", 1, 128);
        String causationId = optionalNullableString(root, "causationId", 128);
        String idempotencyKey = requireNonBlankString(root, "idempotencyKey", 1, 255);
        String partitionKey = requireNonBlankString(root, "partitionKey", 1, 255);
        String aggregateId = requireNonBlankString(root, "aggregateId", 1, 255);

        JsonNode payloadNode = root.get("payload");
        if (payloadNode == null || !payloadNode.isObject()) {
            throw new InvalidBusinessEventException("MISSING_PAYLOAD", "Envelope payload must be a JSON object");
        }

        Object typedPayload = switch (eventType) {
            case EVENT_REPOSITORY_LINKED -> parseRepositoryLinked(payloadNode, partitionKey, aggregateId);
            case EVENT_REPOSITORY_UNLINKED -> parseRepositoryUnlinked(payloadNode, partitionKey, aggregateId);
            case EVENT_PUSH_ANALYSIS_REQUESTED -> parsePushAnalysis(payloadNode, partitionKey, aggregateId);
            case EVENT_PR_ANALYSIS_REQUESTED -> parsePrAnalysis(payloadNode, partitionKey, aggregateId);
            case EVENT_PROJECT_DELETED -> parseProjectDeleted(payloadNode, partitionKey, aggregateId);
            case EVENT_PROJECT_ARCHIVED, EVENT_PROJECT_UNARCHIVED, EVENT_PROJECT_RESTORED ->
                    parseProjectLifecycle(payloadNode, partitionKey, aggregateId);
            default -> throw new InvalidBusinessEventException("UNSUPPORTED_EVENT_TYPE", "Unsupported eventType: " + eventType);
        };

        return new VorixEventEnvelope<>(
                eventId, eventType, eventVersion, occurredAt,
                correlationId, causationId, idempotencyKey,
                partitionKey, aggregateId, typedPayload
        );
    }

    private RepositoryLinkedPayload parseRepositoryLinked(JsonNode p, String partitionKey, String aggregateId) {
        rejectUnknownFields(p, REPO_LINKED_FIELDS, EVENT_REPOSITORY_LINKED);
        long projectId = requireSafeProjectId(p, "projectId");
        UUID repositoryId = requireUuid(p, "repositoryId");
        requireMatchingAggregateKeys(repositoryId.toString(), partitionKey, aggregateId);
        long linkVersion = requirePositiveLong(p, "linkVersion");
        long installationId = requirePositiveLong(p, "installationId");
        long githubRepoId = requirePositiveLong(p, "githubRepositoryId");
        String fullName = requireNonBlankString(p, "fullName", 3, 255);
        String defaultBranch = requireNonBlankString(p, "defaultBranch", 1, 200);
        UUID linkedByUserId = optionalNullableUuid(p, "linkedByUserId");
        return new RepositoryLinkedPayload(
                projectId, repositoryId, linkVersion, installationId, githubRepoId,
                fullName, defaultBranch, linkedByUserId
        );
    }

    private RepositoryUnlinkedPayload parseRepositoryUnlinked(JsonNode p, String partitionKey, String aggregateId) {
        rejectUnknownFields(p, REPO_UNLINKED_FIELDS, EVENT_REPOSITORY_UNLINKED);
        long previousProjectId = requireSafeProjectId(p, "previousProjectId");
        UUID repositoryId = requireUuid(p, "repositoryId");
        requireMatchingAggregateKeys(repositoryId.toString(), partitionKey, aggregateId);
        long linkVersion = requirePositiveLong(p, "linkVersion");
        long installationId = requirePositiveLong(p, "installationId");
        long githubRepoId = requirePositiveLong(p, "githubRepositoryId");
        String fullName = requireNonBlankString(p, "fullName", 3, 255);
        String reason = requireNonBlankString(p, "reason", 1, 64);
        if (!UNLINK_REASONS.contains(reason)) {
            throw new InvalidBusinessEventException("INVALID_ENUM_VALUE", "Unsupported unlink reason: " + reason);
        }
        return new RepositoryUnlinkedPayload(
                previousProjectId, repositoryId, linkVersion, installationId, githubRepoId, fullName, reason
        );
    }

    private PushAnalysisPayload parsePushAnalysis(JsonNode p, String partitionKey, String aggregateId) {
        rejectUnknownFields(p, PUSH_FIELDS, EVENT_PUSH_ANALYSIS_REQUESTED);
        long projectId = requireSafeProjectId(p, "projectId");
        UUID repositoryId = requireUuid(p, "repositoryId");
        requireMatchingAggregateKeys(repositoryId.toString(), partitionKey, aggregateId);
        long linkVersion = requirePositiveLong(p, "linkVersion");
        long installationId = requirePositiveLong(p, "installationId");
        long githubRepoId = requirePositiveLong(p, "githubRepositoryId");
        String fullName = requireNonBlankString(p, "fullName", 1, 255);
        String defaultBranch = requireNonBlankString(p, "defaultBranch", 1, 200);
        String ref = requireNonBlankString(p, "ref", 1, 255);
        GitRefNormalizer.canonicalBranchRef(ref);
        String baseSha = optionalNullableString(p, "baseSha", 40);
        String headSha = requireValidEventSha(p, "headSha");
        boolean compareTruncated = requireBoolean(p, "compareTruncated");
        List<ChangedFileMetadata> changedFiles = requireChangedFiles(p);
        return new PushAnalysisPayload(
                projectId, repositoryId, linkVersion, installationId, githubRepoId,
                fullName, defaultBranch, ref, baseSha, headSha, compareTruncated, changedFiles
        );
    }

    private PullRequestAnalysisPayload parsePrAnalysis(JsonNode p, String partitionKey, String aggregateId) {
        rejectUnknownFields(p, PR_FIELDS, EVENT_PR_ANALYSIS_REQUESTED);
        long projectId = requireSafeProjectId(p, "projectId");
        UUID repositoryId = requireUuid(p, "repositoryId");
        requireMatchingAggregateKeys(repositoryId.toString(), partitionKey, aggregateId);
        long linkVersion = requirePositiveLong(p, "linkVersion");
        long installationId = requirePositiveLong(p, "installationId");
        long githubRepoId = requirePositiveLong(p, "githubRepositoryId");
        String fullName = requireNonBlankString(p, "fullName", 1, 255);
        String defaultBranch = requireNonBlankString(p, "defaultBranch", 1, 200);
        long pullRequestNumber = requirePositiveLong(p, "pullRequestNumber");
        String ref = requireNonBlankString(p, "ref", 1, 255);
        String baseSha = optionalNullableString(p, "baseSha", 40);
        String headSha = requireValidEventSha(p, "headSha");
        boolean compareTruncated = requireBoolean(p, "compareTruncated");
        List<ChangedFileMetadata> changedFiles = requireChangedFiles(p);
        return new PullRequestAnalysisPayload(
                projectId, repositoryId, linkVersion, installationId, githubRepoId,
                fullName, defaultBranch, pullRequestNumber, ref, baseSha, headSha, compareTruncated, changedFiles
        );
    }

    private ProjectDeletedPayload parseProjectDeleted(JsonNode p, String partitionKey, String aggregateId) {
        rejectUnknownFields(p, PROJECT_DELETED_FIELDS, EVENT_PROJECT_DELETED);
        long projectId = requireSafeProjectId(p, "projectId");
        requireMatchingAggregateKeys(String.valueOf(projectId), partitionKey, aggregateId);
        long lifecycleVersion = requirePositiveLong(p, "projectLifecycleVersion");
        String deletionType = requireNonBlankString(p, "deletionType", 1, 16);
        if (!DELETION_TYPES.contains(deletionType)) {
            throw new InvalidBusinessEventException("INVALID_ENUM_VALUE", "Unsupported deletionType: " + deletionType);
        }
        return new ProjectDeletedPayload(projectId, lifecycleVersion, deletionType);
    }

    private ProjectLifecyclePayload parseProjectLifecycle(JsonNode p, String partitionKey, String aggregateId) {
        rejectUnknownFields(p, PROJECT_LIFECYCLE_FIELDS, "project-lifecycle");
        long projectId = requireSafeProjectId(p, "projectId");
        requireMatchingAggregateKeys(String.valueOf(projectId), partitionKey, aggregateId);
        long lifecycleVersion = requirePositiveLong(p, "projectLifecycleVersion");
        return new ProjectLifecyclePayload(projectId, lifecycleVersion);
    }

    private static List<ChangedFileMetadata> requireChangedFiles(JsonNode p) {
        JsonNode arr = p.get("changedFiles");
        if (arr == null || !arr.isArray()) {
            throw new InvalidBusinessEventException("INVALID_FIELD", "changedFiles must be a JSON array");
        }
        List<ChangedFileMetadata> items = new ArrayList<>(arr.size());
        for (JsonNode entry : arr) {
            if (!entry.isObject()) {
                throw new InvalidBusinessEventException("INVALID_FIELD", "changedFiles element must be an object");
            }
            rejectUnknownFields(entry, CHANGED_FILE_FIELDS, "changedFiles[]");
            String path = requireNonBlankString(entry, "path", 1, 1024);
            String changeType = requireNonBlankString(entry, "changeType", 1, 32);
            String previousPath = optionalNullableString(entry, "previousPath", 1024);
            items.add(new ChangedFileMetadata(path, changeType, previousPath));
        }
        return List.copyOf(items);
    }

    private static void rejectUnknownFields(JsonNode obj, Set<String> allowed, String scope) {
        Iterator<String> fieldNames = obj.fieldNames();
        while (fieldNames.hasNext()) {
            String field = fieldNames.next();
            if (!allowed.contains(field)) {
                throw new InvalidBusinessEventException("UNKNOWN_FIELD",
                        "Unexpected property '" + field + "' in " + scope);
            }
        }
    }

    private static void requireMatchingAggregateKeys(String expected, String partitionKey, String aggregateId) {
        if (!expected.equals(partitionKey) || !expected.equals(aggregateId)) {
            throw new InvalidBusinessEventException("AGGREGATE_KEY_MISMATCH",
                    "Envelope partitionKey/aggregateId must match canonical payload aggregate identity");
        }
    }

    private static long requireSafeProjectId(JsonNode obj, String field) {
        long id = requirePositiveLong(obj, field);
        try {
            SafeProjectIdValidator.requireValid(id);
            return id;
        } catch (IllegalArgumentException ex) {
            throw new InvalidBusinessEventException("INVALID_PROJECT_ID", ex.getMessage(), ex);
        }
    }

    private static long requirePositiveLong(JsonNode obj, String field) {
        JsonNode node = obj.get(field);
        if (node == null || !node.isIntegralNumber()) {
            throw new InvalidBusinessEventException("INVALID_FIELD", "Field '" + field + "' must be an integer");
        }
        long val = node.asLong();
        if (val < 1L) {
            throw new InvalidBusinessEventException("INVALID_FIELD", "Field '" + field + "' must be >= 1");
        }
        return val;
    }

    private static boolean requireBoolean(JsonNode obj, String field) {
        JsonNode node = obj.get(field);
        if (node == null || !node.isBoolean()) {
            throw new InvalidBusinessEventException("INVALID_FIELD", "Field '" + field + "' must be a boolean");
        }
        return node.asBoolean();
    }

    private static UUID requireUuid(JsonNode obj, String field) {
        String raw = requireNonBlankString(obj, field, 36, 36);
        try {
            return UUID.fromString(raw);
        } catch (IllegalArgumentException ex) {
            throw new InvalidBusinessEventException("INVALID_UUID", "Field '" + field + "' is not a valid UUID", ex);
        }
    }

    private static UUID optionalNullableUuid(JsonNode obj, String field) {
        JsonNode node = obj.get(field);
        if (node == null || node.isNull()) {
            return null;
        }
        if (!node.isTextual() || node.asText().isBlank()) {
            throw new InvalidBusinessEventException("INVALID_UUID", "Field '" + field + "' must be null or a valid UUID");
        }
        try {
            return UUID.fromString(node.asText().trim());
        } catch (IllegalArgumentException ex) {
            throw new InvalidBusinessEventException("INVALID_UUID", "Field '" + field + "' is not a valid UUID", ex);
        }
    }

    private static Instant requireIsoInstant(JsonNode obj, String field) {
        String raw = requireNonBlankString(obj, field, 10, 64);
        try {
            return Instant.parse(raw);
        } catch (Exception ex) {
            throw new InvalidBusinessEventException("INVALID_TIMESTAMP", "Field '" + field + "' must be ISO-8601 UTC timestamp", ex);
        }
    }

    private static String requireValidEventSha(JsonNode obj, String field) {
        String raw = requireNonBlankString(obj, field, 7, 40);
        try {
            return GitRefNormalizer.validateEventHeadSha(raw);
        } catch (IllegalArgumentException ex) {
            throw new InvalidBusinessEventException("INVALID_COMMIT_SHA", ex.getMessage(), ex);
        }
    }

    private static String requireNonBlankString(JsonNode obj, String field, int minLen, int maxLen) {
        JsonNode node = obj.get(field);
        if (node == null || !node.isTextual()) {
            throw new InvalidBusinessEventException("MISSING_FIELD", "Field '" + field + "' must be a non-blank string");
        }
        String val = node.asText().trim();
        if (val.length() < minLen || val.length() > maxLen) {
            throw new InvalidBusinessEventException("INVALID_FIELD_LENGTH",
                    "Field '" + field + "' length must be between " + minLen + " and " + maxLen);
        }
        return val;
    }

    private static String optionalNullableString(JsonNode obj, String field, int maxLen) {
        JsonNode node = obj.get(field);
        if (node == null || node.isNull()) {
            return null;
        }
        if (!node.isTextual()) {
            throw new InvalidBusinessEventException("INVALID_FIELD", "Field '" + field + "' must be a string or null");
        }
        String val = node.asText().trim();
        if (val.length() > maxLen) {
            throw new InvalidBusinessEventException("INVALID_FIELD_LENGTH", "Field '" + field + "' exceeds max length " + maxLen);
        }
        return val.isEmpty() ? null : val;
    }
}
