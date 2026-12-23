package com.vorix.contextservice.job;

import com.vorix.contextservice.domain.enums.IndexingJobStatus;

import java.util.EnumMap;
import java.util.EnumSet;
import java.util.Map;
import java.util.Set;

/**
 * Validated context indexing job state machine over C1's persisted IndexingJobStatus enum.
 * Enforces strict terminal-state immutability: COMPLETED, FAILED, and CANCELLED have zero outbound transitions.
 */
public final class IndexingJobStateMachine {

    private static final Map<IndexingJobStatus, Set<IndexingJobStatus>> ALLOWED_TRANSITIONS =
            new EnumMap<>(IndexingJobStatus.class);

    static {
        ALLOWED_TRANSITIONS.put(IndexingJobStatus.DEFERRED_AWAITING_LINK,
                EnumSet.of(IndexingJobStatus.QUEUED, IndexingJobStatus.CANCELLED, IndexingJobStatus.FAILED));
        ALLOWED_TRANSITIONS.put(IndexingJobStatus.QUEUED,
                EnumSet.of(IndexingJobStatus.RUNNING, IndexingJobStatus.CANCELLED));
        ALLOWED_TRANSITIONS.put(IndexingJobStatus.RUNNING,
                EnumSet.of(IndexingJobStatus.COMPLETED, IndexingJobStatus.RETRY_WAIT, IndexingJobStatus.SNAPSHOT_READY,
                        IndexingJobStatus.FAILED, IndexingJobStatus.CANCELLED));
        ALLOWED_TRANSITIONS.put(IndexingJobStatus.RETRY_WAIT,
                EnumSet.of(IndexingJobStatus.RUNNING, IndexingJobStatus.CANCELLED, IndexingJobStatus.FAILED));
        ALLOWED_TRANSITIONS.put(IndexingJobStatus.SNAPSHOT_READY,
                EnumSet.of(IndexingJobStatus.RUNNING, IndexingJobStatus.CANCELLED, IndexingJobStatus.FAILED));
        ALLOWED_TRANSITIONS.put(IndexingJobStatus.COMPLETED, EnumSet.noneOf(IndexingJobStatus.class));
        ALLOWED_TRANSITIONS.put(IndexingJobStatus.FAILED, EnumSet.noneOf(IndexingJobStatus.class));
        ALLOWED_TRANSITIONS.put(IndexingJobStatus.CANCELLED, EnumSet.noneOf(IndexingJobStatus.class));
    }

    private IndexingJobStateMachine() {
    }

    public static boolean isTerminal(IndexingJobStatus status) {
        return status == IndexingJobStatus.COMPLETED
                || status == IndexingJobStatus.FAILED
                || status == IndexingJobStatus.CANCELLED;
    }

    public static boolean canTransition(IndexingJobStatus from, IndexingJobStatus to) {
        if (from == null || to == null) {
            return false;
        }
        return ALLOWED_TRANSITIONS.getOrDefault(from, Set.of()).contains(to);
    }

    public static void requireValidTransition(IndexingJobStatus from, IndexingJobStatus to) {
        if (!canTransition(from, to)) {
            throw new IllegalStateException("Illegal indexing job state transition: " + from + " -> " + to);
        }
    }
}
