package com.vorix.contextservice.ingestion.consumer;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.vorix.contextservice.config.ContextProperties;
import com.vorix.contextservice.infrastructure.observability.ContextIngestionAndJobMetrics;
import com.vorix.contextservice.ingestion.contract.InvalidBusinessEventException;
import com.vorix.contextservice.ingestion.contract.LifecycleInvariantViolationException;
import com.vorix.contextservice.job.RetryBackoffPolicy;
import com.vorix.contextservice.security.correlation.CorrelationIdFilter;
import lombok.extern.slf4j.Slf4j;
import org.apache.kafka.clients.consumer.Consumer;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.OffsetAndMetadata;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.header.Header;
import org.apache.kafka.common.header.internals.RecordHeader;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.listener.ConsumerAwareRecordRecoverer;
import org.springframework.kafka.support.SendResult;

import java.nio.charset.StandardCharsets;
import java.util.Map;
import java.util.concurrent.TimeUnit;
import java.util.regex.Pattern;

/**
 * Hardened DLQ and persistence-failure record recoverer for C3 business-event consumers (AUDIT-01).
 *
 * Guarantees:
 * - Permanent contract errors (InvalidBusinessEventException, LifecycleInvariantViolationException)
 *   are acknowledged ONLY AFTER synchronous Kafka broker acknowledgment of the DLQ record.
 * - DLQ publication failure, timeout (uncertain outcome), or disabled DLQ NEVER commits the original
 *   offset; instead it rewinds via consumer.seek(...) and pauses the listener container fail-closed.
 * - Transient database/infrastructure errors NEVER enter DLQ; they rewind without committing and
 *   pause the listener until PostgreSQL recovers.
 * - Every DLQ record carries deterministic original record identity (X-Vorix-DLQ-Identity), source
 *   coordinates, extracted eventId/correlationId, error code, and secret-redacted diagnostics.
 */
@Slf4j
public class BusinessDlqRecordRecoverer implements ConsumerAwareRecordRecoverer {

    public static final String HEADER_DLQ_IDENTITY = "X-Vorix-DLQ-Identity";
    public static final String HEADER_ORIGINAL_TOPIC = "X-Vorix-Original-Topic";
    public static final String HEADER_ORIGINAL_PARTITION = "X-Vorix-Original-Partition";
    public static final String HEADER_ORIGINAL_OFFSET = "X-Vorix-Original-Offset";
    public static final String HEADER_ORIGINAL_TIMESTAMP = "X-Vorix-Original-Timestamp";
    public static final String HEADER_EVENT_ID = "X-Vorix-Event-Id";
    public static final String HEADER_DLQ_REASON = "X-Vorix-DLQ-Reason";
    public static final String HEADER_DLQ_ERROR_CODE = "X-Vorix-DLQ-Error-Code";
    public static final String HEADER_DLQ_DIAGNOSTIC = "X-Vorix-DLQ-Diagnostic";

    private static final int MAX_DIAGNOSTIC_BYTES = 512;
    private static final Pattern SAFE_EVENT_ID_PATTERN = Pattern.compile("\\A[A-Za-z0-9._:-]{1,64}\\z");
    private static final ObjectMapper OBJECT_MAPPER = new ObjectMapper();

    private final KafkaTemplate<String, String> kafkaTemplate;
    private final ContextProperties contextProperties;
    private final ObjectProvider<BusinessIngestionRecoveryCoordinator> recoveryCoordinatorProvider;
    private final ContextIngestionAndJobMetrics metrics;

    public BusinessDlqRecordRecoverer(
            KafkaTemplate<String, String> kafkaTemplate,
            ContextProperties contextProperties,
            ObjectProvider<BusinessIngestionRecoveryCoordinator> recoveryCoordinatorProvider,
            ContextIngestionAndJobMetrics metrics
    ) {
        this.kafkaTemplate = kafkaTemplate;
        this.contextProperties = contextProperties;
        this.recoveryCoordinatorProvider = recoveryCoordinatorProvider;
        this.metrics = metrics;
    }

    @Override
    public void accept(ConsumerRecord<?, ?> record, Consumer<?, ?> consumer, Exception exception) {
        Throwable root = unwrapListenerException(exception);
        TopicPartition tp = new TopicPartition(record.topic(), record.partition());
        String channel = resolveChannel(record.topic());

        if (!isPermanentContractError(root)) {
            // Transient DB/infrastructure failure: NEVER dead-letter and NEVER commit offset
            if (consumer != null) {
                consumer.seek(tp, record.offset());
            }
            recoveryCoordinatorProvider.getObject()
                    .onPersistenceRetriesExhausted(record.topic(), record.partition(), record.offset());
            return;
        }

        ContextProperties.KafkaIngestionProperties kafkaProps = contextProperties.getKafka();
        if (!kafkaProps.isDlqEnabled()) {
            // Fail closed: refuse to silently drop and commit a poison record when DLQ is disabled
            if (consumer != null) {
                consumer.seek(tp, record.offset());
            }
            metrics.recordDlqPublicationFailure(channel);
            recoveryCoordinatorProvider.getObject()
                    .onDlqPublicationFailed(record.topic(), record.partition(), record.offset(), "DLQ_DISABLED");
            log.error("Refusing to commit permanent poison record from topic={} partition={} offset={} because DLQ is disabled.",
                    record.topic(), record.partition(), record.offset());
            return;
        }

        ProducerRecord<String, String> dlqRecord = buildDlqRecord(record, root);
        long timeoutMs = Math.max(250L, kafkaProps.getDlqSendTimeout().toMillis());
        try {
            SendResult<String, String> sendResult = kafkaTemplate.send(dlqRecord).get(timeoutMs, TimeUnit.MILLISECONDS);
            if (sendResult == null || sendResult.getRecordMetadata() == null) {
                throw new IllegalStateException("Kafka DLQ send returned null RecordMetadata");
            }
        } catch (Exception dlqEx) {
            boolean interrupted = dlqEx instanceof InterruptedException;
            if (consumer != null) {
                consumer.seek(tp, record.offset());
            }
            if (interrupted) {
                Thread.currentThread().interrupt();
            }
            String sanitized = RetryBackoffPolicy.sanitizeDiagnosticDetail(dlqEx);
            metrics.recordDlqPublicationFailure(channel);
            recoveryCoordinatorProvider.getObject()
                    .onDlqPublicationFailed(record.topic(), record.partition(), record.offset(), sanitized);
            log.error("Failed to publish permanent poison record to {}.dlq (partition={} offset={}); "
                            + "offset NOT committed, pausing listener for recovery. cause={}",
                    record.topic(), record.partition(), record.offset(), sanitized);
            return;
        }

        // Commit ONLY AFTER verified synchronous Kafka broker acknowledgment of the DLQ record
        if (consumer != null) {
            consumer.commitSync(Map.of(tp, new OffsetAndMetadata(record.offset() + 1L)));
        }
        metrics.recordDlqPublished(channel);
        log.warn("Dead-lettered invalid business event from topic={} partition={} offset={} reason={} code={}",
                record.topic(), record.partition(), record.offset(),
                root.getClass().getSimpleName(), extractErrorCode(root));
    }

    static ProducerRecord<String, String> buildDlqRecord(ConsumerRecord<?, ?> record, Throwable root) {
        String dlqIdentity = record.topic() + ":" + record.partition() + ":" + record.offset();
        String key = record.key() != null ? record.key().toString() : dlqIdentity;
        String value = record.value() != null ? record.value().toString() : null;

        // partition = null ensures murmur2 hash compatibility across different DLQ partition counts (e.g. 6 -> 3)
        ProducerRecord<String, String> dlqRecord = new ProducerRecord<>(
                record.topic() + ".dlq",
                null,
                key,
                value
        );

        String eventId = extractSafeEventId(value);
        String correlationId = extractSafeCorrelationId(record, value);
        String errorCode = extractErrorCode(root);
        String diagnostic = truncateUtf8(RetryBackoffPolicy.sanitizeDiagnosticDetail(root), MAX_DIAGNOSTIC_BYTES);

        addHeader(dlqRecord, HEADER_DLQ_IDENTITY, dlqIdentity);
        addHeader(dlqRecord, HEADER_ORIGINAL_TOPIC, record.topic());
        addHeader(dlqRecord, HEADER_ORIGINAL_PARTITION, String.valueOf(record.partition()));
        addHeader(dlqRecord, HEADER_ORIGINAL_OFFSET, String.valueOf(record.offset()));
        addHeader(dlqRecord, HEADER_ORIGINAL_TIMESTAMP, String.valueOf(record.timestamp()));
        addHeader(dlqRecord, HEADER_EVENT_ID, eventId);
        if (correlationId != null) {
            addHeader(dlqRecord, CorrelationIdFilter.CORRELATION_HEADER, correlationId);
        }
        addHeader(dlqRecord, HEADER_DLQ_REASON, root.getClass().getSimpleName());
        addHeader(dlqRecord, HEADER_DLQ_ERROR_CODE, errorCode);
        addHeader(dlqRecord, HEADER_DLQ_DIAGNOSTIC, diagnostic);
        return dlqRecord;
    }

    private String resolveChannel(String topic) {
        if (contextProperties.getKafka().getProjectLifecycleTopic().equals(topic)) {
            return "project";
        }
        return "repository";
    }

    private static String extractErrorCode(Throwable root) {
        if (root instanceof InvalidBusinessEventException inv && inv.getReasonCode() != null && !inv.getReasonCode().isBlank()) {
            return inv.getReasonCode();
        }
        if (root instanceof LifecycleInvariantViolationException) {
            return "LIFECYCLE_INVARIANT_VIOLATION";
        }
        return "PERMANENT_CONTRACT_ERROR";
    }

    private static String extractSafeEventId(String rawJson) {
        String candidate = extractJsonTextField(rawJson, "eventId");
        if (candidate != null && SAFE_EVENT_ID_PATTERN.matcher(candidate).matches()) {
            return candidate;
        }
        return "UNAVAILABLE";
    }

    private static String extractSafeCorrelationId(ConsumerRecord<?, ?> record, String rawJson) {
        if (record != null && record.headers() != null) {
            Header h = record.headers().lastHeader(CorrelationIdFilter.CORRELATION_HEADER);
            if (h != null && h.value() != null) {
                String fromHeader = new String(h.value(), StandardCharsets.UTF_8).trim();
                if (CorrelationIdFilter.isValid(fromHeader)) {
                    return fromHeader;
                }
            }
        }
        String fromJson = extractJsonTextField(rawJson, "correlationId");
        return (fromJson != null && CorrelationIdFilter.isValid(fromJson)) ? fromJson : null;
    }

    private static String extractJsonTextField(String rawJson, String fieldName) {
        if (rawJson == null || rawJson.isBlank()) {
            return null;
        }
        try {
            JsonNode node = OBJECT_MAPPER.readTree(rawJson);
            if (node != null && node.isObject()) {
                JsonNode field = node.get(fieldName);
                if (field != null && field.isTextual()) {
                    return field.asText().trim();
                }
            }
        } catch (Exception ignored) {
            // Malformed JSON: best-effort extraction returns null cleanly
        }
        return null;
    }

    private static void addHeader(ProducerRecord<String, String> record, String key, String value) {
        if (value != null) {
            record.headers().add(new RecordHeader(key, value.getBytes(StandardCharsets.UTF_8)));
        }
    }

    private static String truncateUtf8(String value, int maxLen) {
        if (value == null) {
            return "";
        }
        return value.length() <= maxLen ? value : value.substring(0, maxLen);
    }

    static Throwable unwrapListenerException(Throwable ex) {
        Throwable curr = ex;
        while (curr != null && curr.getCause() != null
                && !(curr instanceof InvalidBusinessEventException)
                && !(curr instanceof LifecycleInvariantViolationException)) {
            curr = curr.getCause();
        }
        return curr != null ? curr : ex;
    }

    static boolean isPermanentContractError(Throwable ex) {
        return ex instanceof InvalidBusinessEventException
                || ex instanceof LifecycleInvariantViolationException;
    }
}
