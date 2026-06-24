package com.auditlog.config;

import com.auditlog.model.UserActivityEvent;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.common.serialization.StringSerializer;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.core.DefaultKafkaProducerFactory;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.core.ProducerFactory;
import org.springframework.kafka.support.serializer.JsonSerializer;

import java.util.HashMap;
import java.util.Map;

/**
 * Producer configuration using Spring Kafka's JsonSerializer.
 *
 * JsonSerializer uses the Jackson ObjectMapper already configured by
 * spring-boot-starter-web — no extra setup needed.
 *
 * Type header (spring.json.add.type.headers=true) embeds the Java class name
 * in the Kafka message header so the consumer can deserialize back to the
 * correct type without any additional configuration.
 *
 * Key design choices:
 *  - Partition key = userId → per-user ordering within a partition
 *  - acks=all + idempotence → exactly-once producer (no data loss, no duplicates)
 */
@Configuration
public class KafkaProducerConfig {

    @Value("${spring.kafka.bootstrap-servers}")
    private String bootstrapServers;

    @Bean
    public ProducerFactory<String, UserActivityEvent> producerFactory() {
        Map<String, Object> props = new HashMap<>();

        props.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers);
        props.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class);
        props.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, JsonSerializer.class);

        // Embed Java type info in message header for consumer-side deserialization
        props.put(JsonSerializer.ADD_TYPE_INFO_HEADERS, true);

        // Reliability: exactly-once producer semantics
        props.put(ProducerConfig.ACKS_CONFIG, "all");
        props.put(ProducerConfig.ENABLE_IDEMPOTENCE_CONFIG, true);
        props.put(ProducerConfig.RETRIES_CONFIG, 3);
        props.put(ProducerConfig.MAX_IN_FLIGHT_REQUESTS_PER_CONNECTION, 1);

        // Performance
        props.put(ProducerConfig.LINGER_MS_CONFIG, 5);
        props.put(ProducerConfig.BATCH_SIZE_CONFIG, 16384);
        props.put(ProducerConfig.COMPRESSION_TYPE_CONFIG, "snappy");

        return new DefaultKafkaProducerFactory<>(props);
    }

    @Bean
    public KafkaTemplate<String, UserActivityEvent> kafkaTemplate() {
        return new KafkaTemplate<>(producerFactory());
    }
}
