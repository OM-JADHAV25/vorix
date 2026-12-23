package com.vorix.contextservice.ingestion.idempotency;

import com.vorix.contextservice.ingestion.contract.BusinessEventEnvelopeValidator;
import com.vorix.contextservice.ingestion.contract.LifecycleInvariantViolationException;

import java.util.Objects;

/**
 * Enforces CB01 Q-D4 / Q-E2 <, ==, > monotonic linkVersion semantics:
 * - Lifecycle events (REPOSITORY_LINKED / REPOSITORY_UNLINKED): strictly advance linkVersion > highestSeen;
 *   < is discarded as stale; == with same state is idempotent; == with conflicting state throws invariant violation.
 * - Push/PR work events: accepted iff LINKED and linkVersion == highestSeen and projectId matches;
 *   < is discarded as stale; > is deferred as DEFERRED_AWAITING_LINK (non-blocking partition safety).
 */
public final class RepositoryLinkVersionStateMachine {

    public enum RepoState {
        UNKNOWN,
        LINKED,
        UNLINKED
    }

    public enum Decision {
        APPLY_LIFECYCLE,
        ACCEPT_WORK_EVENT,
        DISCARD_STALE,
        IDEMPOTENT_NO_OP,
        DEFER_AWAITING_LINK
    }

    public record StateSnapshot(RepoState state, Long projectId, long highestSeenLinkVersion) {
    }

    private RepositoryLinkVersionStateMachine() {
    }

    public static Decision evaluateLifecycleEvent(
            StateSnapshot current,
            String eventType,
            Long eventProjectId,
            long eventLinkVersion
    ) {
        RepoState targetState = BusinessEventEnvelopeValidator.EVENT_REPOSITORY_LINKED.equals(eventType)
                ? RepoState.LINKED : RepoState.UNLINKED;

        if (current == null || current.state() == RepoState.UNKNOWN) {
            return Decision.APPLY_LIFECYCLE;
        }
        if (eventLinkVersion > current.highestSeenLinkVersion()) {
            return Decision.APPLY_LIFECYCLE;
        }
        if (eventLinkVersion < current.highestSeenLinkVersion()) {
            return Decision.DISCARD_STALE;
        }
        boolean sameState = current.state() == targetState
                && (targetState == RepoState.UNLINKED || Objects.equals(current.projectId(), eventProjectId));
        if (sameState) {
            return Decision.IDEMPOTENT_NO_OP;
        }
        throw new LifecycleInvariantViolationException(
                "Conflicting equal linkVersion=" + eventLinkVersion
                        + " (current=" + current.state() + "/" + current.projectId()
                        + ", incoming=" + targetState + "/" + eventProjectId + ")"
        );
    }

    public static Decision evaluateWorkEvent(
            StateSnapshot current,
            Long eventProjectId,
            long eventLinkVersion
    ) {
        if (current == null || current.state() == RepoState.UNKNOWN) {
            return Decision.DEFER_AWAITING_LINK;
        }
        if (eventLinkVersion < current.highestSeenLinkVersion()) {
            return Decision.DISCARD_STALE;
        }
        if (eventLinkVersion > current.highestSeenLinkVersion()) {
            return Decision.DEFER_AWAITING_LINK;
        }
        if (current.state() == RepoState.LINKED && Objects.equals(current.projectId(), eventProjectId)) {
            return Decision.ACCEPT_WORK_EVENT;
        }
        return Decision.DISCARD_STALE;
    }
}
