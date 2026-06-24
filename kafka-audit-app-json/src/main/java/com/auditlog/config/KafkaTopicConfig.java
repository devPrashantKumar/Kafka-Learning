package com.auditlog.config;

import org.apache.kafka.clients.admin.NewTopic;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.config.TopicBuilder;

/**
 * Declares all Kafka topics. Spring Boot's KafkaAdmin auto-creates them on startup.
 *
 * Partitions = 3  → matches listener concurrency (1 thread per partition).
 * Replicas   = 1  → fine for local dev; use 3 in staging/prod.
 *
 * DLT suffix ".DLT" is the Spring Kafka convention used by
 * DeadLetterPublishingRecoverer to route failed messages automatically.
 */
@Configuration
public class KafkaTopicConfig {

    @Value("${kafka.topics.user-activity}")
    private String userActivityTopic;

    @Value("${kafka.topics.user-activity-dlt}")
    private String userActivityDltTopic;

    @Value("${kafka.topics.audit-analytics}")
    private String auditAnalyticsTopic;

    @Bean
    public NewTopic userActivityTopic() {
        return TopicBuilder.name(userActivityTopic)
                .partitions(3)
                .replicas(1)
                .config("retention.ms", String.valueOf(7 * 24 * 60 * 60 * 1000L))   // 7 days
                .build();
    }

    @Bean
    public NewTopic userActivityDltTopic() {
        return TopicBuilder.name(userActivityDltTopic)
                .partitions(3)
                .replicas(1)
                .config("retention.ms", String.valueOf(30L * 24 * 60 * 60 * 1000L)) // 30 days
                .build();
    }

    @Bean
    public NewTopic auditAnalyticsTopic() {
        return TopicBuilder.name(auditAnalyticsTopic)
                .partitions(3)
                .replicas(1)
                .build();
    }
}
