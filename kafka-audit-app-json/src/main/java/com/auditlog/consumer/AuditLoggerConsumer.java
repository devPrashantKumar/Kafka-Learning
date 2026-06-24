package com.auditlog.consumer;

import com.auditlog.model.UserActivityEvent;
import lombok.extern.slf4j.Slf4j;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.support.Acknowledgment;
import org.springframework.kafka.support.KafkaHeaders;
import org.springframework.messaging.handler.annotation.Header;
import org.springframework.messaging.handler.annotation.Payload;
import org.springframework.stereotype.Service;

/**
 * Consumer Group: audit-logger-group
 *
 * Responsibility: persist every user activity event to the audit store.
 *
 * Replace processAuditEvent() body with your actual persistence logic:
 *   - auditRepository.save(AuditEntity.from(event))         → JPA / PostgreSQL
 *   - s3Client.putObject(bucket, key, toJson(event))         → S3
 *   - openSearchClient.index(new IndexRequest(...))          → OpenSearch / Elasticsearch
 *
 * Error handling (wired in KafkaConsumerConfig):
 *   - Retries 3× with exponential backoff (1 s → 2 s → 4 s)
 *   - After all retries → message routed to user-activity-events.DLT
 *   - Offset committed ONLY after successful processing (MANUAL_IMMEDIATE)
 */
@Slf4j
@Service
public class AuditLoggerConsumer {

    @KafkaListener(
            topics           = "${kafka.topics.user-activity}",
            groupId          = "${kafka.consumer-groups.audit-logger}",
            containerFactory = "auditLoggerContainerFactory"
    )
    public void consume(
            @Payload UserActivityEvent event,
            @Header(KafkaHeaders.RECEIVED_PARTITION) int partition,
            @Header(KafkaHeaders.OFFSET) long offset,
            Acknowledgment ack) {

        log.info("[AUDIT-LOGGER] Received partition={} offset={} eventId={} userId={} action={}",
                partition, offset, event.getEventId(), event.getUserId(), event.getAction());

        // Do NOT catch here — let DefaultErrorHandler handle retries + DLT routing
        processAuditEvent(event);

        // Commit offset only after successful processing
        ack.acknowledge();

        log.info("[AUDIT-LOGGER] Persisted eventId={}", event.getEventId());
    }

    private void processAuditEvent(UserActivityEvent event) {
        // ── TODO: replace with real persistence ───────────────────────────────
        // Send userId "FAIL_USER" to trigger DLT for testing
        if ("FAIL_USER".equals(event.getUserId())) {
            throw new RuntimeException("Simulated failure for userId=FAIL_USER");
        }

        log.info("[AUDIT-LOGGER] ✅ Persisted | eventId={} | user={} | action={} | resource={}/{} | status={}",
                event.getEventId(), event.getUserId(), event.getAction(),
                event.getResourceType(), event.getResourceId(), event.getStatus());
    }
}
