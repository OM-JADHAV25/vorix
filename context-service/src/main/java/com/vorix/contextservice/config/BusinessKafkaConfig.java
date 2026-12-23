package com.vorix.contextservice.config;

import com.vorix.contextservice.infrastructure.observability.ContextIngestionAndJobMetrics;
import com.vorix.contextservice.ingestion.consumer.BusinessDlqRecordRecoverer;
import com.vorix.contextservice.ingestion.consumer.BusinessIngestionRecoveryCoordinator;
import com.vorix.contextservice.ingestion.contract.InvalidBusinessEventException;
import com.vorix.contextservice.ingestion.contract.LifecycleInvariantViolationException;
import lombok.extern.slf4j.Slf4j;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.apache.kafka.common.serialization.StringSerializer;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.config.ConcurrentKafkaListenerContainerFactory;
import org.springframework.kafka.core.ConsumerFactory;
import org.springframework.kafka.core.DefaultKafkaConsumerFactory;
import org.springframework.kafka.core.DefaultKafkaProducerFactory;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.core.ProducerFactory;
import org.springframework.kafka.listener.ContainerProperties;
import org.springframework.kafka.listener.DefaultErrorHandler;
import org.springframework.util.backoff.FixedBackOff;

import java.util.HashMap;
import java.util.Map;

/**
 * Dedicated Kafka producer and shared-group business-event consumer configuration (C3 + AUDIT-01).
 *
 * Completely isolated from C2's RevocationKafkaConfig (which uses per-instance consumer groups).
 * - Producer: acks=all, enable.idempotence=true, bounded max.block.ms / request.timeout.ms /
 *   delivery.timeout.ms so broker outages fail fast instead of blocking consumer threads for 60s.
 * - Consumer: shared service-level group (vorix.context.kafka.consumer-group), auto.offset.reset=earliest,
 *   enable.auto.commit=false, AckMode.MANUAL_IMMEDIATE.
 * - Error handling: delegated to BusinessDlqRecordRecoverer.
 */
@Slf4j
@Configuration
public class BusinessKafkaConfig {

    @Bean(name = "contextKafkaProducerFactory")
    public ProducerFactory<String, String> contextKafkaProducerFactory(
            @Value("${spring.kafka.bootstrap-servers:localhost:9092}") String bootstrapServers,
            ContextProperties contextProperties
    ) {
        long dlqMs = contextProperties.getKafka().getDlqSendTimeout().toMillis();
        long outboxMs = contextProperties.getOutbox().getSendTimeout().toMillis();
        long boundedMs = Math.max(500L, Math.max(dlqMs, outboxMs));
        int requestTimeoutMs = (int) Math.max(250L, boundedMs / 2L);
        int deliveryTimeoutMs = (int) Math.max(requestTimeoutMs + 100L, boundedMs);

        Map<String, Object> props = new HashMap<>();
        props.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers);
        props.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class);
        props.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, StringSerializer.class);
        props.put(ProducerConfig.ACKS_CONFIG, "all");
        props.put(ProducerConfig.ENABLE_IDEMPOTENCE_CONFIG, true);
        props.put(ProducerConfig.RETRIES_CONFIG, 3);
        props.put(ProducerConfig.MAX_IN_FLIGHT_REQUESTS_PER_CONNECTION, 5);
        props.put(ProducerConfig.LINGER_MS_CONFIG, 0);
        props.put(ProducerConfig.MAX_BLOCK_MS_CONFIG, boundedMs);
        props.put(ProducerConfig.REQUEST_TIMEOUT_MS_CONFIG, requestTimeoutMs);
        props.put(ProducerConfig.DELIVERY_TIMEOUT_MS_CONFIG, deliveryTimeoutMs);
        return new DefaultKafkaProducerFactory<>(props);
    }

    @Bean(name = "contextKafkaTemplate")
    public KafkaTemplate<String, String> contextKafkaTemplate(
            ProducerFactory<String, String> contextKafkaProducerFactory
    ) {
        return new KafkaTemplate<>(contextKafkaProducerFactory);
    }

    @Bean(name = "businessKafkaConsumerFactory")
    public ConsumerFactory<String, String> businessKafkaConsumerFactory(
            @Value("${spring.kafka.bootstrap-servers:localhost:9092}") String bootstrapServers,
            ContextProperties contextProperties
    ) {
        ContextProperties.KafkaIngestionProperties kafka = contextProperties.getKafka();
        Map<String, Object> props = new HashMap<>();
        props.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers);
        props.put(ConsumerConfig.GROUP_ID_CONFIG, kafka.getConsumerGroup());
        props.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, kafka.getAutoOffsetReset());
        props.put(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, false);
        props.put(ConsumerConfig.MAX_POLL_RECORDS_CONFIG, kafka.getMaxPollRecords());
        props.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class);
        props.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class);
        return new DefaultKafkaConsumerFactory<>(props);
    }

    @Bean(name = "businessManualAckKafkaListenerContainerFactory")
    public ConcurrentKafkaListenerContainerFactory<String, String> businessManualAckKafkaListenerContainerFactory(
            ConsumerFactory<String, String> businessKafkaConsumerFactory,
            KafkaTemplate<String, String> contextKafkaTemplate,
            ContextProperties contextProperties,
            ObjectProvider<BusinessIngestionRecoveryCoordinator> recoveryCoordinatorProvider,
            ContextIngestionAndJobMetrics metrics
    ) {
        ContextProperties.KafkaIngestionProperties kafkaProps = contextProperties.getKafka();
        ConcurrentKafkaListenerContainerFactory<String, String> factory =
                new ConcurrentKafkaListenerContainerFactory<>();
        factory.setConsumerFactory(businessKafkaConsumerFactory);
        factory.setConcurrency(kafkaProps.getConcurrency());
        factory.getContainerProperties().setAckMode(ContainerProperties.AckMode.MANUAL_IMMEDIATE);

        long backoffMs = Math.max(50L, kafkaProps.getPersistenceRetryBackoff().toMillis());
        long maxRetries = Math.max(0L, kafkaProps.getPersistenceMaxRetries());

        BusinessDlqRecordRecoverer recoverer = new BusinessDlqRecordRecoverer(
                contextKafkaTemplate, contextProperties, recoveryCoordinatorProvider, metrics);

        DefaultErrorHandler errorHandler = new DefaultErrorHandler(recoverer, new FixedBackOff(backoffMs, maxRetries));
        errorHandler.addNotRetryableExceptions(
                InvalidBusinessEventException.class,
                LifecycleInvariantViolationException.class
        );
        errorHandler.setAckAfterHandle(false);
        errorHandler.setCommitRecovered(false);
        factory.setCommonErrorHandler(errorHandler);
        return factory;
    }
}
