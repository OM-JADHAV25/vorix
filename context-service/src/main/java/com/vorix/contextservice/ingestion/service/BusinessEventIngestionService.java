package com.vorix.contextservice.ingestion.service;

import com.vorix.contextservice.config.ContextProperties;
import com.vorix.contextservice.domain.enums.CommitResolutionSource;
import com.vorix.contextservice.domain.enums.IndexingJobStatus;
import com.vorix.contextservice.domain.enums.ProjectLifecycleStatus;
import com.vorix.contextservice.domain.enums.RepositoryLinkStatus;
import com.vorix.contextservice.domain.validation.GitRefNormalizer;
import com.vorix.contextservice.infrastructure.observability.ContextIngestionAndJobMetrics;
import com.vorix.contextservice.ingestion.contract.BusinessEventEnvelopeValidator;
import com.vorix.contextservice.ingestion.contract.ContextBusinessEventPayloads.ProjectDeletedPayload;
import com.vorix.contextservice.ingestion.contract.ContextBusinessEventPayloads.ProjectLifecyclePayload;
import com.vorix.contextservice.ingestion.contract.ContextBusinessEventPayloads.PullRequestAnalysisPayload;
import com.vorix.contextservice.ingestion.contract.ContextBusinessEventPayloads.PushAnalysisPayload;
import com.vorix.contextservice.ingestion.contract.ContextBusinessEventPayloads.RepositoryLinkedPayload;
import com.vorix.contextservice.ingestion.contract.ContextBusinessEventPayloads.RepositoryUnlinkedPayload;
import com.vorix.contextservice.ingestion.contract.InvalidBusinessEventException;
import com.vorix.contextservice.ingestion.contract.VorixEventEnvelope;
import com.vorix.contextservice.ingestion.idempotency.DualIdempotencyExecutor;
import com.vorix.contextservice.ingestion.idempotency.DualIdempotencyExecutor.IdempotencyOutcome;
import com.vorix.contextservice.ingestion.idempotency.PerKeySequentialExecutor;
import com.vorix.contextservice.ingestion.idempotency.RepositoryLinkVersionStateMachine;
import com.vorix.contextservice.ingestion.idempotency.RepositoryLinkVersionStateMachine.Decision;
import com.vorix.contextservice.ingestion.idempotency.RepositoryLinkVersionStateMachine.RepoState;
import com.vorix.contextservice.ingestion.idempotency.RepositoryLinkVersionStateMachine.StateSnapshot;
import com.vorix.contextservice.persistence.repository.ContextFoundationJdbcRepository;
import com.vorix.contextservice.persistence.repository.ContextFoundationJdbcRepository.LockedProjectLifecycle;
import com.vorix.contextservice.persistence.repository.ContextFoundationJdbcRepository.LockedRepositoryState;
import com.vorix.contextservice.persistence.repository.IndexingJobJdbcRepository;
import com.vorix.contextservice.persistence.repository.IndexingJobJdbcRepository.EnqueueJobCommand;
import com.vorix.contextservice.persistence.repository.RepositorySnapshotJdbcRepository;
import com.vorix.contextservice.security.correlation.CorrelationIdFilter;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.stereotype.Service;

import java.util.Optional;
import java.util.UUID;

/**
 * Atomic, idempotent business-event ingestion orchestrator for C3.
 *
 * Guarantees:
 * - Validates incoming JSON against v2.0 Vorix contracts before touching PostgreSQL.
 * - Serializes same-key events via PerKeySequentialExecutor (256 fair stripes).
 * - Persists inbox records (consumed_events + processed_logical_operations), monotonic lifecycle/repo
 *   state updates, and context_indexing_jobs mutations inside ONE PostgreSQL transaction.
 * - Never treats event payloads (e.g. linkedByUserId) as user authorization grants.
 */
@Slf4j
@Service
@RequiredArgsConstructor
public class BusinessEventIngestionService {

    public static final String REPO_CONSUMER_NAME = "context-repository-events-consumer";
    public static final String PROJECT_CONSUMER_NAME = "context-project-lifecycle-consumer";

    private static final short PRIORITY_LINK = 3;
    private static final short PRIORITY_PR = 4;
    private static final short PRIORITY_PUSH = 5;

    private final BusinessEventEnvelopeValidator validator;
    private final PerKeySequentialExecutor perKeyExecutor;
    private final DualIdempotencyExecutor dualIdempotencyExecutor;
    private final ContextFoundationJdbcRepository foundationRepository;
    private final IndexingJobJdbcRepository jobRepository;
    private final RepositorySnapshotJdbcRepository snapshotRepository;
    private final ContextProperties contextProperties;
    private final ContextIngestionAndJobMetrics metrics;

    public IdempotencyOutcome ingestRepositoryEvent(String rawMessage) {
        long startNanos = System.nanoTime();
        String eventType = "UNKNOWN";
        try {
            VorixEventEnvelope<?> envelope = validator.parseAndValidateRepositoryEvent(rawMessage);
            eventType = envelope.eventType();
            metrics.recordEventReceived("repository", eventType);

            IdempotencyOutcome outcome = perKeyExecutor.executeSerialized(envelope.partitionKey(), () ->
                    dualIdempotencyExecutor.executeAtomically(
                            REPO_CONSUMER_NAME,
                            envelope.eventId(),
                            envelope.idempotencyKey(),
                            () -> applyRepositoryEventInTx(envelope)
                    )
            );
            recordOutcomeMetrics("repository", eventType, outcome, startNanos);
            return outcome;
        } catch (InvalidBusinessEventException ex) {
            metrics.recordEventInvalid("repository", ex.getReasonCode());
            metrics.recordIngestionLatency("repository", "INVALID", System.nanoTime() - startNanos);
            throw ex;
        } catch (RuntimeException ex) {
            metrics.recordIngestionPersistenceFailure("repository");
            metrics.recordIngestionLatency("repository", "ERROR", System.nanoTime() - startNanos);
            throw ex;
        }
    }

    public IdempotencyOutcome ingestProjectLifecycleEvent(String rawMessage) {
        long startNanos = System.nanoTime();
        String eventType = "UNKNOWN";
        try {
            VorixEventEnvelope<?> envelope = validator.parseAndValidateProjectLifecycleEvent(rawMessage);
            eventType = envelope.eventType();
            metrics.recordEventReceived("project", eventType);

            IdempotencyOutcome outcome = perKeyExecutor.executeSerialized(envelope.partitionKey(), () ->
                    dualIdempotencyExecutor.executeAtomically(
                            PROJECT_CONSUMER_NAME,
                            envelope.eventId(),
                            envelope.idempotencyKey(),
                            () -> applyProjectLifecycleInTx(envelope)
                    )
            );
            recordOutcomeMetrics("project", eventType, outcome, startNanos);
            return outcome;
        } catch (InvalidBusinessEventException ex) {
            metrics.recordEventInvalid("project", ex.getReasonCode());
            metrics.recordIngestionLatency("project", "INVALID", System.nanoTime() - startNanos);
            throw ex;
        } catch (RuntimeException ex) {
            metrics.recordIngestionPersistenceFailure("project");
            metrics.recordIngestionLatency("project", "ERROR", System.nanoTime() - startNanos);
            throw ex;
        }
    }

    private void applyRepositoryEventInTx(VorixEventEnvelope<?> envelope) {
        String safeCorr = CorrelationIdFilter.isValid(envelope.correlationId()) ? envelope.correlationId() : null;
        int maxAttempts = contextProperties.getJobs().getMaxAttempts();

        switch (envelope.eventType()) {
            case BusinessEventEnvelopeValidator.EVENT_REPOSITORY_LINKED ->
                    handleRepositoryLinked((RepositoryLinkedPayload) envelope.payload(), envelope.eventId(), safeCorr, maxAttempts);
            case BusinessEventEnvelopeValidator.EVENT_REPOSITORY_UNLINKED ->
                    handleRepositoryUnlinked((RepositoryUnlinkedPayload) envelope.payload());
            case BusinessEventEnvelopeValidator.EVENT_PUSH_ANALYSIS_REQUESTED ->
                    handlePushAnalysis((PushAnalysisPayload) envelope.payload(), envelope.eventId(), safeCorr, maxAttempts);
            case BusinessEventEnvelopeValidator.EVENT_PR_ANALYSIS_REQUESTED ->
                    handlePrAnalysis((PullRequestAnalysisPayload) envelope.payload(), envelope.eventId(), safeCorr, maxAttempts);
            default -> throw new InvalidBusinessEventException("UNSUPPORTED_EVENT_TYPE",
                    "Unsupported repository event type: " + envelope.eventType());
        }
    }

    private void handleRepositoryLinked(
            RepositoryLinkedPayload p,
            UUID eventId,
            String correlationId,
            int maxAttempts
    ) {
        // AUDIT-02: strict deadlock-free lock hierarchy (Project 0x1... -> Repository 0x2...)
        foundationRepository.lockProjectAggregateInCurrentTx(p.projectId());
        foundationRepository.lockRepositoryAggregateInCurrentTx(p.repositoryId());

        StateSnapshot current = toSnapshot(foundationRepository.findRepositoryStateForUpdate(p.repositoryId()));
        Decision decision = RepositoryLinkVersionStateMachine.evaluateLifecycleEvent(
                current, BusinessEventEnvelopeValidator.EVENT_REPOSITORY_LINKED, p.projectId(), p.linkVersion()
        );
        if (decision != Decision.APPLY_LIFECYCLE) {
            log.info("Ignored REPOSITORY_LINKED for repoId={} linkVersion={} decision={}",
                    p.repositoryId(), p.linkVersion(), decision);
            return;
        }

        int updated = foundationRepository.upsertRepositoryState(
                p.repositoryId(), p.projectId(), p.linkVersion(), RepositoryLinkStatus.LINKED
        );
        if (updated != 1) {
            log.info("Skipped REPOSITORY_LINKED for repoId={} linkVersion={} because newer version won concurrently",
                    p.repositoryId(), p.linkVersion());
            return;
        }
        if (p.linkVersion() > 1L) {
            jobRepository.cancelJobsForRepositoryUpToVersionInCurrentTx(
                    p.repositoryId(), p.linkVersion() - 1L, true, "SUPERSEDED_LINK_VERSION"
            );
            snapshotRepository.invalidateSnapshotsForRepositoryUpToVersionInCurrentTx(
                    p.repositoryId(), p.linkVersion() - 1L, "SUPERSEDED_LINK_VERSION"
            );
            foundationRepository.revokeGenerationsAndClearBranchesForRepositoryUpToVersion(
                    p.repositoryId(), p.linkVersion() - 1L
            );
        }

        if (isProjectIneligibleForIndexing(p.projectId())) {
            log.info("Skipping initial job enqueue for REPOSITORY_LINKED repoId={} because projectId={} is deleted or archived",
                    p.repositoryId(), p.projectId());
            return;
        }

        int promoted = jobRepository.promoteEligibleDeferredJobsInCurrentTx(
                p.repositoryId(), p.projectId(), p.linkVersion()
        );
        if (promoted > 0) {
            log.info("Promoted {} DEFERRED_AWAITING_LINK jobs to QUEUED for repoId={} linkVersion={}",
                    promoted, p.repositoryId(), p.linkVersion());
        }

        String refName = GitRefNormalizer.canonicalBranchRef(p.defaultBranch());
        String dedupKey = buildJobDedupKey(p.projectId(), p.repositoryId(), p.linkVersion(), "LINK", refName, "INITIAL");
        jobRepository.enqueueIfNotActiveInCurrentTx(new EnqueueJobCommand(
                UUID.randomUUID(),
                p.projectId(),
                p.repositoryId(),
                p.linkVersion(),
                p.defaultBranch(),
                refName,
                null,
                null,
                CommitResolutionSource.PENDING_RESOLUTION,
                null,
                "REPOSITORY_LINKED",
                eventId,
                correlationId,
                true,
                PRIORITY_LINK,
                maxAttempts,
                dedupKey,
                IndexingJobStatus.QUEUED
        ));
    }

    private void handleRepositoryUnlinked(RepositoryUnlinkedPayload p) {
        foundationRepository.lockProjectAggregateInCurrentTx(p.previousProjectId());
        foundationRepository.lockRepositoryAggregateInCurrentTx(p.repositoryId());

        StateSnapshot current = toSnapshot(foundationRepository.findRepositoryStateForUpdate(p.repositoryId()));
        Decision decision = RepositoryLinkVersionStateMachine.evaluateLifecycleEvent(
                current, BusinessEventEnvelopeValidator.EVENT_REPOSITORY_UNLINKED, p.previousProjectId(), p.linkVersion()
        );
        if (decision != Decision.APPLY_LIFECYCLE) {
            log.info("Ignored REPOSITORY_UNLINKED for repoId={} linkVersion={} decision={}",
                    p.repositoryId(), p.linkVersion(), decision);
            return;
        }

        int updated = foundationRepository.upsertRepositoryState(
                p.repositoryId(), null, p.linkVersion(), RepositoryLinkStatus.UNLINKED
        );
        if (updated != 1) {
            log.info("Skipped REPOSITORY_UNLINKED for repoId={} linkVersion={} because newer version won concurrently",
                    p.repositoryId(), p.linkVersion());
            return;
        }
        int cancelled = jobRepository.cancelJobsForRepositoryUpToVersionInCurrentTx(
                p.repositoryId(), p.linkVersion(), true, "REPOSITORY_UNLINKED"
        );
        snapshotRepository.invalidateSnapshotsForRepositoryUpToVersionInCurrentTx(
                p.repositoryId(), p.linkVersion(), "REPOSITORY_UNLINKED"
        );
        int revoked = foundationRepository.revokeGenerationsAndClearBranchesForRepositoryUpToVersion(
                p.repositoryId(), p.linkVersion()
        );
        log.info("Processed REPOSITORY_UNLINKED repoId={} linkVersion={} reason={}: cancelledJobs={}, revokedGenerations={}",
                p.repositoryId(), p.linkVersion(), p.reason(), cancelled, revoked);
    }

    private void handlePushAnalysis(
            PushAnalysisPayload p,
            UUID eventId,
            String correlationId,
            int maxAttempts
    ) {
        foundationRepository.lockProjectAggregateInCurrentTx(p.projectId());
        foundationRepository.lockRepositoryAggregateInCurrentTx(p.repositoryId());

        if (isProjectIneligibleForIndexing(p.projectId())) {
            log.info("Discarding PUSH_ANALYSIS_REQUESTED for deleted/archived projectId={}", p.projectId());
            return;
        }

        StateSnapshot current = toSnapshot(foundationRepository.findRepositoryStateForUpdate(p.repositoryId()));
        Decision decision = RepositoryLinkVersionStateMachine.evaluateWorkEvent(current, p.projectId(), p.linkVersion());
        if (decision == Decision.DISCARD_STALE) {
            log.info("Discarded stale PUSH_ANALYSIS_REQUESTED repoId={} linkVersion={}", p.repositoryId(), p.linkVersion());
            return;
        }

        String refName = GitRefNormalizer.canonicalBranchRef(p.ref());

        // GAP-02: all-zero headSha represents branch deletion -> cancel jobs & revoke branch generation
        if (GitRefNormalizer.isZeroSha(p.headSha())) {
            if (decision == Decision.ACCEPT_WORK_EVENT) {
                jobRepository.cancelJobsForRepositoryRefInCurrentTx(p.repositoryId(), p.linkVersion(), refName, "BRANCH_DELETED");
                foundationRepository.revokeGenerationsAndClearBranchForRef(p.repositoryId(), p.linkVersion(), refName);
            }
            log.info("Handled branch-deletion push (zero headSha) for repoId={} ref={}", p.repositoryId(), refName);
            return;
        }

        boolean newBranchOrTruncated = p.compareTruncated() || p.baseSha() == null || GitRefNormalizer.isZeroSha(p.baseSha());
        String normalizedBase = GitRefNormalizer.normalizePersistedSha40OrNull(p.baseSha());
        String normalizedTarget = GitRefNormalizer.normalizePersistedSha40OrNull(p.headSha());
        IndexingJobStatus initialStatus = decision == Decision.DEFER_AWAITING_LINK
                ? IndexingJobStatus.DEFERRED_AWAITING_LINK
                : IndexingJobStatus.QUEUED;

        String dedupKey = buildJobDedupKey(p.projectId(), p.repositoryId(), p.linkVersion(), "PUSH", refName, p.headSha());
        jobRepository.enqueueIfNotActiveInCurrentTx(new EnqueueJobCommand(
                UUID.randomUUID(),
                p.projectId(),
                p.repositoryId(),
                p.linkVersion(),
                p.defaultBranch(),
                refName,
                normalizedBase,
                normalizedTarget,
                CommitResolutionSource.PENDING_RESOLUTION,
                null,
                "PUSH",
                eventId,
                correlationId,
                newBranchOrTruncated,
                PRIORITY_PUSH,
                maxAttempts,
                dedupKey,
                initialStatus
        ));
    }

    private void handlePrAnalysis(
            PullRequestAnalysisPayload p,
            UUID eventId,
            String correlationId,
            int maxAttempts
    ) {
        foundationRepository.lockProjectAggregateInCurrentTx(p.projectId());
        foundationRepository.lockRepositoryAggregateInCurrentTx(p.repositoryId());

        if (isProjectIneligibleForIndexing(p.projectId())) {
            log.info("Discarding PR_ANALYSIS_REQUESTED for deleted/archived projectId={}", p.projectId());
            return;
        }

        StateSnapshot current = toSnapshot(foundationRepository.findRepositoryStateForUpdate(p.repositoryId()));
        Decision decision = RepositoryLinkVersionStateMachine.evaluateWorkEvent(current, p.projectId(), p.linkVersion());
        if (decision == Decision.DISCARD_STALE) {
            log.info("Discarded stale PR_ANALYSIS_REQUESTED repoId={} linkVersion={}", p.repositoryId(), p.linkVersion());
            return;
        }
        if (GitRefNormalizer.isZeroSha(p.headSha())) {
            log.info("Ignored zero-SHA PR event repoId={} pr={}", p.repositoryId(), p.pullRequestNumber());
            return;
        }

        String refName = GitRefNormalizer.canonicalPullRequestRef(p.pullRequestNumber());
        boolean forceFull = p.compareTruncated() || p.baseSha() == null || GitRefNormalizer.isZeroSha(p.baseSha());
        String normalizedBase = GitRefNormalizer.normalizePersistedSha40OrNull(p.baseSha());
        String normalizedTarget = GitRefNormalizer.normalizePersistedSha40OrNull(p.headSha());
        IndexingJobStatus initialStatus = decision == Decision.DEFER_AWAITING_LINK
                ? IndexingJobStatus.DEFERRED_AWAITING_LINK
                : IndexingJobStatus.QUEUED;

        String dedupKey = buildJobDedupKey(p.projectId(), p.repositoryId(), p.linkVersion(), "PR", refName, p.headSha());
        jobRepository.enqueueIfNotActiveInCurrentTx(new EnqueueJobCommand(
                UUID.randomUUID(),
                p.projectId(),
                p.repositoryId(),
                p.linkVersion(),
                p.defaultBranch(),
                refName,
                normalizedBase,
                normalizedTarget,
                CommitResolutionSource.PENDING_RESOLUTION,
                p.pullRequestNumber(),
                "PULL_REQUEST",
                eventId,
                correlationId,
                forceFull,
                PRIORITY_PR,
                maxAttempts,
                dedupKey,
                initialStatus
        ));
    }

    private void applyProjectLifecycleInTx(VorixEventEnvelope<?> envelope) {
        final long projectId;
        final long incomingVersion;
        final ProjectLifecycleStatus targetStatus;

        if (BusinessEventEnvelopeValidator.EVENT_PROJECT_DELETED.equals(envelope.eventType())) {
            ProjectDeletedPayload p = (ProjectDeletedPayload) envelope.payload();
            projectId = p.projectId();
            incomingVersion = p.projectLifecycleVersion();
            targetStatus = "HARD".equalsIgnoreCase(p.deletionType())
                    ? ProjectLifecycleStatus.HARD_DELETED
                    : ProjectLifecycleStatus.SOFT_DELETED;
        } else {
            ProjectLifecyclePayload p = (ProjectLifecyclePayload) envelope.payload();
            projectId = p.projectId();
            incomingVersion = p.projectLifecycleVersion();
            targetStatus = BusinessEventEnvelopeValidator.EVENT_PROJECT_ARCHIVED.equals(envelope.eventType())
                    ? ProjectLifecycleStatus.ARCHIVED
                    : ProjectLifecycleStatus.ACTIVE;
        }

        foundationRepository.lockProjectAggregateInCurrentTx(projectId);
        Optional<LockedProjectLifecycle> existingOpt = foundationRepository.findProjectLifecycleForUpdate(projectId);
        if (existingOpt.isPresent()) {
            LockedProjectLifecycle existing = existingOpt.get();
            if (existing.status() == ProjectLifecycleStatus.HARD_DELETED) {
                log.info("Ignored lifecycle event {} for HARD_DELETED projectId={}", envelope.eventType(), projectId);
                return;
            }
            if (incomingVersion <= existing.lifecycleVersion()) {
                log.info("Ignored stale lifecycle event {} projectId={} incomingVersion={} <= current={}",
                        envelope.eventType(), projectId, incomingVersion, existing.lifecycleVersion());
                return;
            }
        }

        foundationRepository.upsertProjectLifecycleState(projectId, incomingVersion, targetStatus, envelope.eventId());

        if (targetStatus == ProjectLifecycleStatus.SOFT_DELETED || targetStatus == ProjectLifecycleStatus.HARD_DELETED) {
            int cancelled = jobRepository.cancelJobsForProjectInCurrentTx(projectId, true, "PROJECT_DELETED");
            snapshotRepository.invalidateSnapshotsForProjectInCurrentTx(projectId, "PROJECT_DELETED");
            int revoked = foundationRepository.revokeGenerationsAndClearBranchesForProject(projectId);
            log.info("Processed {} for projectId={} v={}: cancelledJobs={}, revokedGenerations={}",
                    envelope.eventType(), projectId, incomingVersion, cancelled, revoked);
        } else if (targetStatus == ProjectLifecycleStatus.ARCHIVED) {
            // AUDIT-04: ARCHIVED projects forbid MUTATE_INDEX -> cancel running jobs and bump fencing_token too
            int cancelled = jobRepository.cancelJobsForProjectInCurrentTx(projectId, true, "PROJECT_ARCHIVED");
            snapshotRepository.invalidateSnapshotsForProjectInCurrentTx(projectId, "PROJECT_ARCHIVED");
            log.info("Processed PROJECT_ARCHIVED for projectId={} v={}: cancelledJobs={}",
                    projectId, incomingVersion, cancelled);
        } else {
            log.info("Processed {} for projectId={} v={}: project lifecycle state restored to ACTIVE",
                    envelope.eventType(), projectId, incomingVersion);
        }
    }

    private boolean isProjectIneligibleForIndexing(long projectId) {
        return foundationRepository.findProjectLifecycleStatus(projectId)
                .map(s -> s == ProjectLifecycleStatus.SOFT_DELETED
                        || s == ProjectLifecycleStatus.HARD_DELETED
                        || s == ProjectLifecycleStatus.ARCHIVED)
                .orElse(false);
    }

    private void recordOutcomeMetrics(String channel, String eventType, IdempotencyOutcome outcome, long startNanos) {
        if (outcome == IdempotencyOutcome.CASE_C_PROCESSED) {
            metrics.recordEventPersisted(channel, eventType);
        } else if (outcome == IdempotencyOutcome.CASE_A_DUPLICATE_EVENT_ID) {
            metrics.recordEventDuplicate(channel, "event_id");
        } else if (outcome == IdempotencyOutcome.CASE_B_DUPLICATE_LOGICAL_OP) {
            metrics.recordEventDuplicate(channel, "logical_op");
        }
        metrics.recordIngestionLatency(channel, outcome.name(), System.nanoTime() - startNanos);
    }

    private static StateSnapshot toSnapshot(Optional<LockedRepositoryState> stateOpt) {
        if (stateOpt.isEmpty()) {
            return new StateSnapshot(RepoState.UNKNOWN, null, 0L);
        }
        LockedRepositoryState s = stateOpt.get();
        RepoState repoState = s.status() == RepositoryLinkStatus.LINKED ? RepoState.LINKED : RepoState.UNLINKED;
        return new StateSnapshot(repoState, s.currentProjectId(), s.highestSeenLinkVersion());
    }

    public static String buildJobDedupKey(
            long projectId,
            UUID repositoryId,
            long linkVersion,
            String triggerScope,
            String canonicalRefName,
            String targetKey
    ) {
        String raw = projectId + ":" + repositoryId + ":v" + linkVersion + ":" + triggerScope + ":" + canonicalRefName + ":" + targetKey;
        return raw.length() <= 320 ? raw : raw.substring(0, 320);
    }
}
