package com.vorix.contextservice.ingestion;

import com.vorix.contextservice.config.ContextProperties;
import com.vorix.contextservice.infrastructure.observability.ContextIngestionAndJobMetrics;
import com.vorix.contextservice.ingestion.consumer.BusinessDlqRecordRecoverer;
import com.vorix.contextservice.ingestion.consumer.BusinessIngestionRecoveryCoordinator;
import com.vorix.contextservice.ingestion.contract.InvalidBusinessEventException;
import com.vorix.contextservice.security.correlation.CorrelationIdFilter;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import org.apache.kafka.clients.consumer.Consumer;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.OffsetAndMetadata;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.clients.producer.RecordMetadata;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.header.Header;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.dao.DataAccessResourceFailureException;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.listener.ListenerExecutionFailedException;
import org.springframework.kafka.support.SendResult;

import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyInt;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.when;

/**
 * AUDIT-01 unit verification of BusinessDlqRecordRecoverer and docker-compose DLQ topic provisioning.
 */
class BusinessDlqRecordRecovererAuditTest {

    private static final String TOPIC = "vorix.git.repository.events";

    private KafkaTemplate<String, String> kafkaTemplate;
    private BusinessIngestionRecoveryCoordinator recoveryCoordinator;
    private ContextProperties properties;
    private BusinessDlqRecordRecoverer recoverer;
    private Consumer<String, String> consumer;

    @BeforeEach
    @SuppressWarnings("unchecked")
    void setUp() {
        kafkaTemplate = mock(KafkaTemplate.class);
        recoveryCoordinator = mock(BusinessIngestionRecoveryCoordinator.class);
        consumer = mock(Consumer.class);

        properties = new ContextProperties();
        properties.getKafka().setDlqEnabled(true);
        properties.getKafka().setDlqSendTimeout(Duration.ofMillis(300));

        ObjectProvider<BusinessIngestionRecoveryCoordinator> provider = mock(ObjectProvider.class);
        when(provider.getObject()).thenReturn(recoveryCoordinator);

        ContextIngestionAndJobMetrics metrics = new ContextIngestionAndJobMetrics(
                new SimpleMeterRegistry(), mock(ObjectProvider.class), mock(ObjectProvider.class));

        recoverer = new BusinessDlqRecordRecoverer(kafkaTemplate, properties, provider, metrics);
    }

    @Test
    @SuppressWarnings("unchecked")
    void successfulDlqPublicationCommitsOriginalOffsetAndPreservesRequiredMetadata() {
        UUID eventId = UUID.randomUUID();
        String payload = """
                {"eventId":"%s","correlationId":"corr-audit-1","eventType":"UNKNOWN"}
                """.formatted(eventId);
        ConsumerRecord<String, String> record = new ConsumerRecord<>(TOPIC, 2, 42L, "repo-key-1", payload);

        SendResult<String, String> ack = mock(SendResult.class);
        when(ack.getRecordMetadata()).thenReturn(new RecordMetadata(new TopicPartition(TOPIC + ".dlq", 0), 0, 0, 0, 0, 0));
        when(kafkaTemplate.send(any(ProducerRecord.class))).thenReturn(CompletableFuture.completedFuture(ack));

        Exception ex = new ListenerExecutionFailedException("listener failed",
                new InvalidBusinessEventException("UNSUPPORTED_EVENT_TYPE", "Bad token Bearer eyJsecret.jwt.val"));

        recoverer.accept(record, consumer, ex);

        ArgumentCaptor<ProducerRecord<String, String>> captor = ArgumentCaptor.forClass(ProducerRecord.class);
        verify(kafkaTemplate).send(captor.capture());
        ProducerRecord<String, String> dlq = captor.getValue();

        assertThat(dlq.topic()).isEqualTo(TOPIC + ".dlq");
        assertThat(dlq.partition()).isNull();
        assertThat(dlq.key()).isEqualTo("repo-key-1");
        assertThat(header(dlq, BusinessDlqRecordRecoverer.HEADER_DLQ_IDENTITY)).isEqualTo(TOPIC + ":2:42");
        assertThat(header(dlq, BusinessDlqRecordRecoverer.HEADER_ORIGINAL_TOPIC)).isEqualTo(TOPIC);
        assertThat(header(dlq, BusinessDlqRecordRecoverer.HEADER_ORIGINAL_PARTITION)).isEqualTo("2");
        assertThat(header(dlq, BusinessDlqRecordRecoverer.HEADER_ORIGINAL_OFFSET)).isEqualTo("42");
        assertThat(header(dlq, BusinessDlqRecordRecoverer.HEADER_EVENT_ID)).isEqualTo(eventId.toString());
        assertThat(header(dlq, CorrelationIdFilter.CORRELATION_HEADER)).isEqualTo("corr-audit-1");
        assertThat(header(dlq, BusinessDlqRecordRecoverer.HEADER_DLQ_REASON)).isEqualTo("InvalidBusinessEventException");
        assertThat(header(dlq, BusinessDlqRecordRecoverer.HEADER_DLQ_ERROR_CODE)).isEqualTo("UNSUPPORTED_EVENT_TYPE");
        assertThat(header(dlq, BusinessDlqRecordRecoverer.HEADER_DLQ_DIAGNOSTIC))
                .doesNotContain("eyJsecret")
                .contains("[REDACTED]");

        verify(consumer).commitSync(Map.of(new TopicPartition(TOPIC, 2), new OffsetAndMetadata(43L)));
        verify(consumer, never()).seek(any(TopicPartition.class), anyLong());
        verifyNoInteractions(recoveryCoordinator);
    }

    @Test
    @SuppressWarnings("unchecked")
    void dlqPublicationFailureDoesNotCommitOffsetRewindsAndPausesListener() {
        ConsumerRecord<String, String> record = new ConsumerRecord<>(TOPIC, 1, 17L, "k", "{broken");
        when(kafkaTemplate.send(any(ProducerRecord.class)))
                .thenReturn(CompletableFuture.failedFuture(new RuntimeException("Broker unavailable")));

        recoverer.accept(record, consumer, new InvalidBusinessEventException("MALFORMED_JSON", "bad json"));

        verify(consumer, never()).commitSync(any(Map.class));
        verify(consumer).seek(new TopicPartition(TOPIC, 1), 17L);
        verify(recoveryCoordinator).onDlqPublicationFailed(eq(TOPIC), eq(1), eq(17L), anyString());
    }

    @Test
    @SuppressWarnings("unchecked")
    void dlqBrokerTimeoutTreatsOutcomeAsUncertainLeavesOriginalRecoverableAndPauses() {
        ConsumerRecord<String, String> record = new ConsumerRecord<>(TOPIC, 0, 99L, "k", "{broken");
        // Future never completes -> triggers TimeoutException after 300ms dlqSendTimeout
        when(kafkaTemplate.send(any(ProducerRecord.class))).thenReturn(new CompletableFuture<>());

        recoverer.accept(record, consumer, new InvalidBusinessEventException("MALFORMED_JSON", "bad json"));

        verify(consumer, never()).commitSync(any(Map.class));
        verify(consumer).seek(new TopicPartition(TOPIC, 0), 99L);
        verify(recoveryCoordinator).onDlqPublicationFailed(eq(TOPIC), eq(0), eq(99L), anyString());
    }

    @Test
    @SuppressWarnings("unchecked")
    void disabledDlqRefusesSilentPoisonCommitAndFailsClosed() {
        properties.getKafka().setDlqEnabled(false);
        ConsumerRecord<String, String> record = new ConsumerRecord<>(TOPIC, 0, 5L, "k", "{broken");

        recoverer.accept(record, consumer, new InvalidBusinessEventException("MALFORMED_JSON", "bad json"));

        verifyNoInteractions(kafkaTemplate);
        verify(consumer, never()).commitSync(any(Map.class));
        verify(consumer).seek(new TopicPartition(TOPIC, 0), 5L);
        verify(recoveryCoordinator).onDlqPublicationFailed(eq(TOPIC), eq(0), eq(5L), eq("DLQ_DISABLED"));
    }

    @Test
    @SuppressWarnings("unchecked")
    void transientDatabaseFailureNeverEntersDlqAndPausesForDbRecovery() {
        ConsumerRecord<String, String> record = new ConsumerRecord<>(TOPIC, 3, 12L, "k", "{}");

        recoverer.accept(record, consumer,
                new ListenerExecutionFailedException("db down", new DataAccessResourceFailureException("connection refused")));

        verifyNoInteractions(kafkaTemplate);
        verify(consumer, never()).commitSync(any(Map.class));
        verify(consumer).seek(new TopicPartition(TOPIC, 3), 12L);
        verify(recoveryCoordinator).onPersistenceRetriesExhausted(TOPIC, 3, 12L);
        verify(recoveryCoordinator, never()).onDlqPublicationFailed(anyString(), anyInt(), anyLong(), anyString());
    }

    @Test
    void dockerComposeProvisionsCompatibleDlqTopicsWithExplicitRetention() throws Exception {
        Path compose = Files.exists(Path.of("docker-compose.yml"))
                ? Path.of("docker-compose.yml")
                : Path.of("../docker-compose.yml");
        assertThat(compose).exists();
        String content = Files.readString(compose);

        assertThat(content)
                .contains("--topic vorix.git.repository.events.dlq --partitions 3 --replication-factor 1 --config cleanup.policy=delete --config retention.ms=1209600000")
                .contains("--topic vorix.project.lifecycle.dlq --partitions 3 --replication-factor 1 --config cleanup.policy=delete --config retention.ms=1209600000");
    }

    private static String header(ProducerRecord<String, String> record, String name) {
        Header h = record.headers().lastHeader(name);
        return h != null && h.value() != null ? new String(h.value(), StandardCharsets.UTF_8) : null;
    }
}
