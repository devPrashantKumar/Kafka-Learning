package com.auditlog.producer;

import com.auditlog.dto.UserActivityRequest;
import com.auditlog.model.EventStatus;
import com.auditlog.model.UserAction;
import com.auditlog.model.UserActivityEvent;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.support.SendResult;
import org.springframework.stereotype.Service;

import java.util.Collections;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;

/**
 * Publishes UserActivityEvent messages (JSON) to Kafka.
 *
 * Partition key = userId
 *   All events for the same user land on the same partition,
 *   guaranteeing per-user ordering within a partition.
 */
@Slf4j
@Service
@RequiredArgsConstructor
public class UserActivityProducer {

    private final KafkaTemplate<String, UserActivityEvent> kafkaTemplate;

    @Value("${kafka.topics.user-activity}")
    private String topic;

    /**
     * Publish from a REST request DTO.
     */
    public CompletableFuture<SendResult<String, UserActivityEvent>> publish(UserActivityRequest req) {
        return send(toEvent(req));
    }

    /**
     * Publish a pre-built event directly (e.g. from tests or internal services).
     */
    public CompletableFuture<SendResult<String, UserActivityEvent>> publish(UserActivityEvent event) {
        return send(event);
    }

    // ── Internal ──────────────────────────────────────────────────────────────

    private CompletableFuture<SendResult<String, UserActivityEvent>> send(UserActivityEvent event) {
        log.info("[PRODUCER] Sending eventId={} userId={} action={} topic={}",
                event.getEventId(), event.getUserId(), event.getAction(), topic);

        CompletableFuture<SendResult<String, UserActivityEvent>> future =
                kafkaTemplate.send(topic, event.getUserId(), event);

        future.whenComplete((result, ex) -> {
            if (ex != null) {
                log.error("[PRODUCER] Failed to send eventId={}: {}", event.getEventId(), ex.getMessage(), ex);
            } else {
                log.info("[PRODUCER] Sent eventId={} → partition={} offset={}",
                        event.getEventId(),
                        result.getRecordMetadata().partition(),
                        result.getRecordMetadata().offset());
            }
        });

        return future;
    }

    private UserActivityEvent toEvent(UserActivityRequest req) {
        return UserActivityEvent.builder()
                .eventId(UUID.randomUUID().toString())
                .userId(req.getUserId())
                .sessionId(req.getSessionId())
                .action(UserAction.valueOf(req.getAction()))
                .resourceType(req.getResourceType())
                .resourceId(req.getResourceId())
                .ipAddress(req.getIpAddress())
                .userAgent(req.getUserAgent())
                .status(EventStatus.valueOf(req.getStatus()))
                .metadata(req.getMetadata() != null ? req.getMetadata() : Collections.emptyMap())
                .timestampMillis(System.currentTimeMillis())
                .build();
    }
}
