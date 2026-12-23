package com.vorix.contextservice.outbox;

import com.vorix.contextservice.config.ContextInstanceIdentity;
import com.vorix.contextservice.config.ContextProperties;
import com.vorix.contextservice.domain.enums.JobFenceResult;
import com.vorix.contextservice.infrastructure.observability.ContextIngestionAndJobMetrics;
import com.vorix.contextservice.outbox.ContextOutboxRelayScheduler.RelayCycleSummary;
import com.vorix.contextservice.persistence.repository.ContextOutboxJdbcRepository;
import com.vorix.contextservice.persistence.repository.ContextOutboxJdbcRepository.ClaimedContextOutboxEvent;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.support.SendResult;

import java.time.Duration;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyDouble;
import static org.mockito.ArgumentMatchers.anyInt;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

/**
 * C3.6 outbox relay broker-failure semantics: a row is marked PUBLISHED only after broker
 * acknowledgment; broker failures schedule a fenced retry, and exhausted attempts move to FAILED.
 */
class ContextOutboxRelaySchedulerTest {

    private static final String WORKER = "relay-unit-1";

    private ContextOutboxJdbcRepository repository;
    private KafkaTemplate<String, String> kafkaTemplate;
    private ContextOutboxRelayScheduler relay;

    @BeforeEach
    @SuppressWarnings("unchecked")
    void setUp() {
        repository = mock(ContextOutboxJdbcRepository.class);
        kafkaTemplate = mock(KafkaTemplate.class);

        ContextProperties props = new ContextProperties();
        props.getOutbox().setMaxAttempts(3);
        props.getOutbox().setSendTimeout(Duration.ofSeconds(1));

        ContextIngestionAndJobMetrics metrics = new ContextIngestionAndJobMetrics(
                new SimpleMeterRegistry(), mock(ObjectProvider.class), mock(ObjectProvider.class));

        relay = new ContextOutboxRelayScheduler(
                props, new ContextInstanceIdentity(WORKER), repository, kafkaTemplate, metrics);

        when(repository.exhaustExpiredPublishing(anyInt(), anyInt())).thenReturn(0);
        when(repository.reclaimExpiredPublishing(anyString(), anyLong(), anyInt(), anyInt())).thenReturn(List.of());
    }

    @Test
    void marksPublishedOnlyAfterBrokerAcknowledgment() {
        ClaimedContextOutboxEvent event = claimed(1, 7L);
        when(repository.claimPendingForPublish(anyString(), anyLong(), anyInt(), anyInt())).thenReturn(List.of(event));
        when(kafkaTemplate.send(any(ProducerRecord.class)))
                .thenReturn(CompletableFuture.completedFuture(mock(SendResult.class)));
        when(repository.markPublishedFenced(event.id(), 7L, WORKER)).thenReturn(JobFenceResult.TRANSITIONED);

        RelayCycleSummary summary = relay.relayOutboxBatch(WORKER);

        assertThat(summary.publishedCount()).isEqualTo(1);
        verify(repository).markPublishedFenced(event.id(), 7L, WORKER);
        verify(repository, never()).scheduleRetryFenced(any(), anyLong(), anyString(), anyDouble(), anyString());
    }

    @Test
    void brokerFailureSchedulesFencedRetryAndNeverMarksPublished() {
        ClaimedContextOutboxEvent event = claimed(1, 4L);
        when(repository.claimPendingForPublish(anyString(), anyLong(), anyInt(), anyInt())).thenReturn(List.of(event));
        when(kafkaTemplate.send(any(ProducerRecord.class)))
                .thenReturn(CompletableFuture.failedFuture(new RuntimeException("broker down token=abc123")));
        when(repository.scheduleRetryFenced(eq(event.id()), eq(4L), eq(WORKER), anyDouble(), anyString()))
                .thenReturn(JobFenceResult.TRANSITIONED);

        RelayCycleSummary summary = relay.relayOutboxBatch(WORKER);

        assertThat(summary.publishedCount()).isZero();
        assertThat(summary.retriedCount()).isEqualTo(1);
        verify(repository, never()).markPublishedFenced(any(), anyLong(), anyString());
        verify(repository).scheduleRetryFenced(eq(event.id()), eq(4L), eq(WORKER), anyDouble(),
                org.mockito.ArgumentMatchers.argThat(err -> !err.contains("abc123")));
    }

    @Test
    void brokerFailureOnFinalAttemptTransitionsToTerminalFailed() {
        ClaimedContextOutboxEvent event = claimed(3, 9L);
        when(repository.claimPendingForPublish(anyString(), anyLong(), anyInt(), anyInt())).thenReturn(List.of(event));
        when(kafkaTemplate.send(any(ProducerRecord.class)))
                .thenReturn(CompletableFuture.failedFuture(new RuntimeException("broker down")));
        when(repository.markTerminalFailedFenced(eq(event.id()), eq(9L), eq(WORKER), anyString()))
                .thenReturn(JobFenceResult.TRANSITIONED);

        RelayCycleSummary summary = relay.relayOutboxBatch(WORKER);

        assertThat(summary.failedCount()).isEqualTo(1);
        verify(repository, never()).markPublishedFenced(any(), anyLong(), anyString());
        verify(repository, never()).scheduleRetryFenced(any(), anyLong(), anyString(), anyDouble(), anyString());
    }

    private static ClaimedContextOutboxEvent claimed(int attemptCount, long fencingToken) {
        return new ClaimedContextOutboxEvent(
                UUID.randomUUID(), "idem-1", UUID.randomUUID(), "CONTEXT_INDEXING_COMPLETED", "2.0",
                "corr-1", null, "INDEXING_JOB", UUID.randomUUID().toString(),
                "vorix.context.events", "42", "{}", attemptCount, fencingToken);
    }
}
