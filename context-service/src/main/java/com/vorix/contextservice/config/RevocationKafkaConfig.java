package com.vorix.contextservice.config;

import com.vorix.contextservice.security.jwt.RevocationBroadcastConsumer;
import org.apache.kafka.clients.consumer.Consumer;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.config.ConcurrentKafkaListenerContainerFactory;
import org.springframework.kafka.core.ConsumerFactory;
import org.springframework.kafka.core.DefaultKafkaConsumerFactory;
import org.springframework.kafka.listener.ConsumerAwareRebalanceListener;
import org.springframework.kafka.listener.ConsumerAwareRecordRecoverer;
import org.springframework.kafka.listener.ContainerProperties;
import org.springframework.kafka.listener.DefaultErrorHandler;
import org.springframework.util.backoff.FixedBackOff;

import java.util.Collection;
import java.util.HashMap;
import java.util.Map;

/**
 * Dedicated Kafka listener configuration for emergency signing-key revocation broadcasts (AUDIT-01/02/04).
 *
 * - Enforces explicit per-replica consumer group from ContextInstanceIdentity (no shared fallback).
 * - Uses AckMode.MANUAL_IMMEDIATE with enable.auto.commit=false so offsets are only committed after
 *   durable PostgreSQL persistence commits.
 * - On persistence retry exhaustion, rewinds consumer offset via consumer.seek(tp, record.offset()),
 *   refuses to commit the offset (setAckAfterHandle=false, setCommitRecovered=false), and pauses
 *   the listener container until PostgreSQL recovers.
 */
@Configuration
public class RevocationKafkaConfig {

    @Bean
    public ConsumerFactory<String, String> revocationKafkaConsumerFactory(
            @Value("${spring.kafka.bootstrap-servers:localhost:9092}") String bootstrapServers,
            ContextInstanceIdentity instanceIdentity
    ) {
        Map<String, Object> props = new HashMap<>();
        props.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers);
        props.put(ConsumerConfig.GROUP_ID_CONFIG, instanceIdentity.revocationConsumerGroupId());
        props.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");
        props.put(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, false);
        props.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class);
        props.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class);
        return new DefaultKafkaConsumerFactory<>(props);
    }

    @Bean(name = "revocationKafkaListenerContainerFactory")
    public ConcurrentKafkaListenerContainerFactory<String, String> revocationKafkaListenerContainerFactory(
            ConsumerFactory<String, String> revocationKafkaConsumerFactory,
            ContextSecurityProperties securityProperties,
            ObjectProvider<RevocationBroadcastConsumer> broadcastConsumerProvider
    ) {
        ConcurrentKafkaListenerContainerFactory<String, String> factory =
                new ConcurrentKafkaListenerContainerFactory<>();
        factory.setConsumerFactory(revocationKafkaConsumerFactory);
        factory.setConcurrency(1);
        factory.getContainerProperties().setAckMode(ContainerProperties.AckMode.MANUAL_IMMEDIATE);

        factory.getContainerProperties().setConsumerRebalanceListener(new ConsumerAwareRebalanceListener() {
            @Override
            public void onPartitionsAssigned(Consumer<?, ?> consumer, Collection<TopicPartition> partitions) {
                broadcastConsumerProvider.getObject().onPartitionsAssigned(consumer, partitions);
            }

            @Override
            public void onPartitionsRevoked(Collection<TopicPartition> partitions) {
                broadcastConsumerProvider.getObject().onPartitionsRevoked(partitions);
            }
        });

        long backoffMs = Math.max(50L, securityProperties.getRevocation().getPersistenceRetryBackoff().toMillis());
        long maxRetries = Math.max(0L, securityProperties.getRevocation().getPersistenceMaxRetries());

        ConsumerAwareRecordRecoverer recoverer = (record, consumer, exception) -> {
            TopicPartition tp = new TopicPartition(record.topic(), record.partition());
            if (consumer != null) {
                // Rewind fetch position to the unacknowledged offset so this revocation is NEVER skipped
                consumer.seek(tp, record.offset());
            }
            broadcastConsumerProvider.getObject()
                    .onPersistenceRetriesExhausted(record.topic(), record.partition(), record.offset());
        };

        DefaultErrorHandler errorHandler = new DefaultErrorHandler(recoverer, new FixedBackOff(backoffMs, maxRetries));
        errorHandler.setAckAfterHandle(false);
        errorHandler.setCommitRecovered(false);
        factory.setCommonErrorHandler(errorHandler);
        return factory;
    }
}
