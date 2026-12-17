package com.vorix.gitservice.service.event;

import com.vorix.gitservice.exception.LifecycleInvariantViolationException;

/**
 * Enforces exact Revision 1.3 Q-D4 / Q-E2 <, ==, > linkVersion semantics:
 * - Lifecycle events (REPOSITORY_LINKED / REPOSITORY_UNLINKED): strictly require linkVersion > highestSeenLinkVersion.
 *   Equal version with same state is idempotent; equal version with conflicting state is an invariant violation.
 * - Push/PR analysis events (PUSH_ANALYSIS_REQUESTED / PR_ANALYSIS_REQUESTED): accepted iff
 *   status == LINKED AND linkVersion == highestSeenLinkVersion; < is stale-discarded; > is deferred for retry.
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
        DEFER_FOR_RETRY_OUT_OF_ORDER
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
        RepoState targetState = "REPOSITORY_LINKED".equals(eventType) ? RepoState.LINKED : RepoState.UNLINKED;
        if (current == null || current.state() == RepoState.UNKNOWN) {
            return Decision.APPLY_LIFECYCLE;
        }
        if (eventLinkVersion > current.highestSeenLinkVersion()) {
            return Decision.APPLY_LIFECYCLE;
        }
        if (eventLinkVersion < current.highestSeenLinkVersion()) {
            return Decision.DISCARD_STALE;
        }
        // eventLinkVersion == current.highestSeenLinkVersion()
        boolean sameState = current.state() == targetState
                && (targetState == RepoState.UNLINKED || java.util.Objects.equals(current.projectId(), eventProjectId));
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
            return Decision.DEFER_FOR_RETRY_OUT_OF_ORDER;
        }
        if (eventLinkVersion < current.highestSeenLinkVersion()) {
            return Decision.DISCARD_STALE;
        }
        if (eventLinkVersion > current.highestSeenLinkVersion()) {
            return Decision.DEFER_FOR_RETRY_OUT_OF_ORDER;
        }
        if (current.state() == RepoState.LINKED && java.util.Objects.equals(current.projectId(), eventProjectId)) {
            return Decision.ACCEPT_WORK_EVENT;
        }
        return Decision.DISCARD_STALE;
    }
}
