package com.vorix.contextservice.job;

import com.vorix.contextservice.config.ContextProperties;
import com.vorix.contextservice.domain.enums.IndexingJobStatus;
import com.vorix.contextservice.ingestion.contract.BusinessEventEnvelopeValidator;
import com.vorix.contextservice.ingestion.contract.LifecycleInvariantViolationException;
import com.vorix.contextservice.ingestion.idempotency.RepositoryLinkVersionStateMachine;
import com.vorix.contextservice.ingestion.idempotency.RepositoryLinkVersionStateMachine.Decision;
import com.vorix.contextservice.ingestion.idempotency.RepositoryLinkVersionStateMachine.RepoState;
import com.vorix.contextservice.ingestion.idempotency.RepositoryLinkVersionStateMachine.StateSnapshot;
import org.junit.jupiter.api.Test;

import java.time.Duration;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class RepositoryLinkVersionAndJobStateMachineTest {

    @Test
    void enforcesMonotonicRepositoryLinkVersionOrderingAndInvariantViolations() {
        // Unknown -> APPLY_LIFECYCLE
        assertThat(RepositoryLinkVersionStateMachine.evaluateLifecycleEvent(
                null, BusinessEventEnvelopeValidator.EVENT_REPOSITORY_LINKED, 10L, 1L))
                .isEqualTo(Decision.APPLY_LIFECYCLE);

        StateSnapshot linkedV2 = new StateSnapshot(RepoState.LINKED, 10L, 2L);

        // Older lifecycle event (<) -> DISCARD_STALE
        assertThat(RepositoryLinkVersionStateMachine.evaluateLifecycleEvent(
                linkedV2, BusinessEventEnvelopeValidator.EVENT_REPOSITORY_UNLINKED, 10L, 1L))
                .isEqualTo(Decision.DISCARD_STALE);

        // Equal same state (==) -> IDEMPOTENT_NO_OP
        assertThat(RepositoryLinkVersionStateMachine.evaluateLifecycleEvent(
                linkedV2, BusinessEventEnvelopeValidator.EVENT_REPOSITORY_LINKED, 10L, 2L))
                .isEqualTo(Decision.IDEMPOTENT_NO_OP);

        // Equal conflicting state (==) -> invariant violation
        assertThatThrownBy(() -> RepositoryLinkVersionStateMachine.evaluateLifecycleEvent(
                linkedV2, BusinessEventEnvelopeValidator.EVENT_REPOSITORY_UNLINKED, 10L, 2L))
                .isInstanceOf(LifecycleInvariantViolationException.class);

        // Newer lifecycle event (>) -> APPLY_LIFECYCLE
        assertThat(RepositoryLinkVersionStateMachine.evaluateLifecycleEvent(
                linkedV2, BusinessEventEnvelopeValidator.EVENT_REPOSITORY_UNLINKED, 10L, 3L))
                .isEqualTo(Decision.APPLY_LIFECYCLE);

        // Work event semantics: unknown / higher -> DEFER_AWAITING_LINK, matching -> ACCEPT, lower / mismatched -> DISCARD_STALE
        assertThat(RepositoryLinkVersionStateMachine.evaluateWorkEvent(null, 10L, 1L))
                .isEqualTo(Decision.DEFER_AWAITING_LINK);
        assertThat(RepositoryLinkVersionStateMachine.evaluateWorkEvent(linkedV2, 10L, 3L))
                .isEqualTo(Decision.DEFER_AWAITING_LINK);
        assertThat(RepositoryLinkVersionStateMachine.evaluateWorkEvent(linkedV2, 10L, 2L))
                .isEqualTo(Decision.ACCEPT_WORK_EVENT);
        assertThat(RepositoryLinkVersionStateMachine.evaluateWorkEvent(linkedV2, 10L, 1L))
                .isEqualTo(Decision.DISCARD_STALE);
        assertThat(RepositoryLinkVersionStateMachine.evaluateWorkEvent(linkedV2, 99L, 2L))
                .isEqualTo(Decision.DISCARD_STALE);
    }

    @Test
    void enforcesIndexingJobStateMachineAndTerminalProtection() {
        assertThat(IndexingJobStateMachine.canTransition(IndexingJobStatus.DEFERRED_AWAITING_LINK, IndexingJobStatus.QUEUED)).isTrue();
        assertThat(IndexingJobStateMachine.canTransition(IndexingJobStatus.QUEUED, IndexingJobStatus.RUNNING)).isTrue();
        assertThat(IndexingJobStateMachine.canTransition(IndexingJobStatus.RUNNING, IndexingJobStatus.COMPLETED)).isTrue();
        assertThat(IndexingJobStateMachine.canTransition(IndexingJobStatus.RUNNING, IndexingJobStatus.RETRY_WAIT)).isTrue();
        assertThat(IndexingJobStateMachine.canTransition(IndexingJobStatus.RETRY_WAIT, IndexingJobStatus.RUNNING)).isTrue();
        assertThat(IndexingJobStateMachine.canTransition(IndexingJobStatus.RUNNING, IndexingJobStatus.FAILED)).isTrue();
        assertThat(IndexingJobStateMachine.canTransition(IndexingJobStatus.RUNNING, IndexingJobStatus.CANCELLED)).isTrue();

        // Illegal shortcuts
        assertThat(IndexingJobStateMachine.canTransition(IndexingJobStatus.QUEUED, IndexingJobStatus.COMPLETED)).isFalse();
        assertThat(IndexingJobStateMachine.canTransition(IndexingJobStatus.RETRY_WAIT, IndexingJobStatus.COMPLETED)).isFalse();

        // Terminal states have zero outbound transitions
        for (IndexingJobStatus terminal : new IndexingJobStatus[]{
                IndexingJobStatus.COMPLETED, IndexingJobStatus.FAILED, IndexingJobStatus.CANCELLED}) {
            assertThat(IndexingJobStateMachine.isTerminal(terminal)).isTrue();
            for (IndexingJobStatus target : IndexingJobStatus.values()) {
                assertThat(IndexingJobStateMachine.canTransition(terminal, target)).isFalse();
                assertThatThrownBy(() -> IndexingJobStateMachine.requireValidTransition(terminal, target))
                        .isInstanceOf(IllegalStateException.class);
            }
        }
    }

    @Test
    void computesBoundedExponentialBackoffWithJitterAndRedactsSecrets() {
        double d1 = RetryBackoffPolicy.computeDelaySeconds(1, Duration.ofSeconds(5), Duration.ofSeconds(60), 0.0, null);
        double d2 = RetryBackoffPolicy.computeDelaySeconds(2, Duration.ofSeconds(5), Duration.ofSeconds(60), 0.0, null);
        double d5 = RetryBackoffPolicy.computeDelaySeconds(5, Duration.ofSeconds(5), Duration.ofSeconds(60), 0.0, null);
        double rateLimited = RetryBackoffPolicy.computeDelaySeconds(1, Duration.ofSeconds(5), Duration.ofSeconds(60), 0.0, 45);

        assertThat(d1).isEqualTo(5.0);
        assertThat(d2).isEqualTo(10.0);
        assertThat(d5).isEqualTo(60.0);
        assertThat(rateLimited).isEqualTo(45.0);

        String dirty = "Failed call with Authorization: Bearer eyJhbGciOiJSUzI1NiJ9.secret.sig "
                + "and client_secret=super-secret-value\r\n-----BEGIN PRIVATE KEY-----\nabc\n-----END PRIVATE KEY-----";
        String clean = RetryBackoffPolicy.sanitizeDiagnosticDetail(dirty);

        assertThat(clean).doesNotContain("eyJhbGciOiJSUzI1NiJ9");
        assertThat(clean).doesNotContain("super-secret-value");
        assertThat(clean).doesNotContain("BEGIN PRIVATE KEY");
        assertThat(clean).doesNotContain("\r").doesNotContain("\n");
        assertThat(clean).contains("[REDACTED]");
    }

    @Test
    void validatesHeartbeatStrictlyShorterThanLeaseDuration() {
        ContextProperties.JobsProperties jobs = new ContextProperties.JobsProperties();
        jobs.setLeaseDuration(Duration.ofSeconds(60));
        jobs.setHeartbeatInterval(Duration.ofSeconds(20));
        assertThat(jobs.isHeartbeatShorterThanLease()).isTrue();

        jobs.setHeartbeatInterval(Duration.ofSeconds(60));
        assertThat(jobs.isHeartbeatShorterThanLease()).isFalse();
    }
}
