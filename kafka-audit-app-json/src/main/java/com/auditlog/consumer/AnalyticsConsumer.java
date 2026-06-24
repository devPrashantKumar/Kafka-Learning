package com.auditlog.consumer;

import com.auditlog.model.UserActivityEvent;
import lombok.extern.slf4j.Slf4j;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.support.Acknowledgment;
import org.springframework.kafka.support.KafkaHeaders;
import org.springframework.messaging.handler.annotation.Header;
import org.springframework.messaging.handler.annotation.Payload;
import org.springframework.stereotype.Service;

import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.LongAdder;

/**
 * Consumer Group: analytics-group
 *
 * Reads the SAME topic as AuditLoggerConsumer with a completely independent group ID.
 * Both groups maintain their own offsets — a failure here never affects audit-logger.
 *
 * Responsibility: aggregate real-time metrics per action type.
 *
 * Replace aggregateMetrics() body with:
 *   - meterRegistry.counter("audit.events", "action", key).increment() → Micrometer/Prometheus
 *   - redisTemplate.opsForValue().increment("audit:count:" + key)       → Redis
 */
@Slf4j
@Service
public class AnalyticsConsumer {

    // In-memory counters — replace with Micrometer / Redis / InfluxDB in production
    private final ConcurrentHashMap<String, LongAdder> actionCounters = new ConcurrentHashMap<>();

    @KafkaListener(
            topics           = "${kafka.topics.user-activity}",
            groupId          = "${kafka.consumer-groups.analytics}",
            containerFactory = "analyticsContainerFactory"
    )
    public void consume(
            @Payload UserActivityEvent event,
            @Header(KafkaHeaders.RECEIVED_PARTITION) int partition,
            @Header(KafkaHeaders.OFFSET) long offset,
            Acknowledgment ack) {

        log.info("[ANALYTICS] Received partition={} offset={} eventId={} action={}",
                partition, offset, event.getEventId(), event.getAction());

        aggregateMetrics(event);
        ack.acknowledge();
    }

    private void aggregateMetrics(UserActivityEvent event) {
        String key = event.getAction().toString();
        actionCounters.computeIfAbsent(key, k -> new LongAdder()).increment();

        log.info("[ANALYTICS] action={} total={} userId={} status={}",
                key, actionCounters.get(key).longValue(),
                event.getUserId(), event.getStatus());
    }

    public ConcurrentHashMap<String, LongAdder> getActionCounters() {
        return actionCounters;
    }
}
