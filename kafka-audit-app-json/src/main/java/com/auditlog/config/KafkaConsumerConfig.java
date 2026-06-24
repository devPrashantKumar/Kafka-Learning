package com.auditlog.config;

import com.auditlog.model.UserActivityEvent;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.annotation.EnableKafka;
import org.springframework.kafka.config.ConcurrentKafkaListenerContainerFactory;
import org.springframework.kafka.core.ConsumerFactory;
import org.springframework.kafka.core.DefaultKafkaConsumerFactory;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.listener.ContainerProperties;
import org.springframework.kafka.listener.DeadLetterPublishingRecoverer;
import org.springframework.kafka.listener.DefaultErrorHandler;
import org.springframework.kafka.support.serializer.JsonDeserializer;
import org.springframework.util.backoff.ExponentialBackOff;

import java.util.HashMap;
import java.util.Map;

/**
 * Two independent consumer group factories:
 *
 *  1. auditLoggerContainerFactory  (group: audit-logger-group)
 *       → Persists every event to the audit store.
 *       → Retries 3× with exponential backoff, then routes to DLT.
 *
 *  2. analyticsContainerFactory    (group: analytics-group)
 *       → Fans events to a real-time analytics pipeline.
 *       → Completely independent offset tracking — failures here never
 *         block the audit-logger group.
 */
@EnableKafka
@Configuration
public class KafkaConsumerConfig {

    @Value("${spring.kafka.bootstrap-servers}")
    private String bootstrapServers;

    @Value("${kafka.consumer-groups.audit-logger}")
    private String auditLoggerGroup;

    @Value("${kafka.consumer-groups.analytics}")
    private String analyticsGroup;

    @Value("${kafka.topics.user-activity-dlt}")
    private String dltTopic;

    @Value("${kafka.retry.max-attempts}")
    private int maxAttempts;

    @Value("${kafka.retry.backoff-initial-ms}")
    private long backoffInitialMs;

    @Value("${kafka.retry.backoff-multiplier}")
    private double backoffMultiplier;

    // ── Shared consumer factory (parameterised by group) ──────────────────────

    private ConsumerFactory<String, UserActivityEvent> buildConsumerFactory(String groupId) {
        Map<String, Object> props = new HashMap<>();
        props.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers);
        props.put(ConsumerConfig.GROUP_ID_CONFIG, groupId);
        props.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class);
        props.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, JsonDeserializer.class);
        props.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");
        props.put(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, false);
        props.put(ConsumerConfig.MAX_POLL_RECORDS_CONFIG, 100);
        props.put(ConsumerConfig.SESSION_TIMEOUT_MS_CONFIG, 30000);

        // Trust our model package so JsonDeserializer can instantiate UserActivityEvent
        props.put(JsonDeserializer.TRUSTED_PACKAGES, "com.auditlog.model");
        props.put(JsonDeserializer.USE_TYPE_INFO_HEADERS, true);

        return new DefaultKafkaConsumerFactory<>(
                props,
                new StringDeserializer(),
                new JsonDeserializer<>(UserActivityEvent.class, false)
        );
    }

    // ── Error handler: exponential backoff → DLT ──────────────────────────────

    /**
     * On processing failure:
     *   Attempt 1 → wait 1 s → Attempt 2 → wait 2 s → Attempt 3 → send to DLT
     *
     * DeadLetterPublishingRecoverer publishes the failed record to <topic>.DLT
     * and attaches original exception details as Kafka headers.
     *
     * JsonDeserializer errors skip retries — a corrupt JSON payload will never
     * succeed so it goes straight to DLT.
     */
    private DefaultErrorHandler dltErrorHandler(KafkaTemplate<String, UserActivityEvent> kafkaTemplate) {
        DeadLetterPublishingRecoverer recoverer = new DeadLetterPublishingRecoverer(
                kafkaTemplate,
                (record, ex) -> new org.apache.kafka.common.TopicPartition(dltTopic, record.partition())
        );

        ExponentialBackOff backOff = new ExponentialBackOff(backoffInitialMs, backoffMultiplier);
        backOff.setMaxAttempts(maxAttempts);

        DefaultErrorHandler handler = new DefaultErrorHandler(recoverer, backOff);
        handler.addNotRetryableExceptions(
                org.apache.kafka.common.errors.SerializationException.class,
                com.fasterxml.jackson.core.JsonProcessingException.class,
                IllegalArgumentException.class
        );
        return handler;
    }

    // ── Factory 1: audit-logger-group ─────────────────────────────────────────

    @Bean
    public ConcurrentKafkaListenerContainerFactory<String, UserActivityEvent> auditLoggerContainerFactory(
            KafkaTemplate<String, UserActivityEvent> kafkaTemplate) {

        ConcurrentKafkaListenerContainerFactory<String, UserActivityEvent> factory =
                new ConcurrentKafkaListenerContainerFactory<>();
        factory.setConsumerFactory(buildConsumerFactory(auditLoggerGroup));
        factory.setConcurrency(3);
        factory.getContainerProperties().setAckMode(ContainerProperties.AckMode.MANUAL_IMMEDIATE);
        factory.setCommonErrorHandler(dltErrorHandler(kafkaTemplate));
        return factory;
    }

    // ── Factory 2: analytics-group ────────────────────────────────────────────

    @Bean
    public ConcurrentKafkaListenerContainerFactory<String, UserActivityEvent> analyticsContainerFactory(
            KafkaTemplate<String, UserActivityEvent> kafkaTemplate) {

        ConcurrentKafkaListenerContainerFactory<String, UserActivityEvent> factory =
                new ConcurrentKafkaListenerContainerFactory<>();
        factory.setConsumerFactory(buildConsumerFactory(analyticsGroup));
        factory.setConcurrency(3);
        factory.getContainerProperties().setAckMode(ContainerProperties.AckMode.MANUAL_IMMEDIATE);
        // Analytics failures are non-critical — brief retry, no DLT
        factory.setCommonErrorHandler(new DefaultErrorHandler(new ExponentialBackOff(500L, 2.0)));
        return factory;
    }
}
