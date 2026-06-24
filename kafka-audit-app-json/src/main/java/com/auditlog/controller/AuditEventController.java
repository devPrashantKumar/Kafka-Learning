package com.auditlog.controller;

import com.auditlog.consumer.AnalyticsConsumer;
import com.auditlog.dto.UserActivityRequest;
import com.auditlog.model.UserActivityEvent;
import com.auditlog.producer.UserActivityProducer;
import jakarta.validation.Valid;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.http.ResponseEntity;
import org.springframework.kafka.support.SendResult;
import org.springframework.web.bind.annotation.*;

import java.util.List;
import java.util.Map;
import java.util.stream.Collectors;

/**
 * REST API for publishing user activity events to Kafka.
 *
 * POST /api/v1/audit/events          → publish a single event (blocking)
 * POST /api/v1/audit/events/batch    → publish a batch (fire-and-forget)
 * GET  /api/v1/audit/metrics         → real-time action counters from AnalyticsConsumer
 */
@Slf4j
@RestController
@RequestMapping("/api/v1/audit")
@RequiredArgsConstructor
public class AuditEventController {

    private final UserActivityProducer producer;
    private final AnalyticsConsumer analyticsConsumer;

    // ── Single event ──────────────────────────────────────────────────────────

    @PostMapping("/events")
    public ResponseEntity<Map<String, Object>> publishEvent(
            @Valid @RequestBody UserActivityRequest request) {

        log.info("[API] Publish userId={} action={}", request.getUserId(), request.getAction());

        try {
            SendResult<String, UserActivityEvent> result = producer.publish(request).get();
            return ResponseEntity.accepted().body(Map.of(
                    "status",    "PUBLISHED",
                    "partition", result.getRecordMetadata().partition(),
                    "offset",    result.getRecordMetadata().offset(),
                    "userId",    request.getUserId(),
                    "action",    request.getAction()
            ));
        } catch (Exception ex) {
            log.error("[API] Publish failed: {}", ex.getMessage());
            return ResponseEntity.internalServerError().body(Map.of(
                    "status", "FAILED",
                    "error",  ex.getMessage()
            ));
        }
    }

    // ── Batch (fire-and-forget) ───────────────────────────────────────────────

    @PostMapping("/events/batch")
    public ResponseEntity<Map<String, Object>> publishBatch(
            @Valid @RequestBody List<UserActivityRequest> requests) {

        log.info("[API] Batch publish count={}", requests.size());
        requests.forEach(producer::publish);
        return ResponseEntity.accepted().body(Map.of(
                "status", "ACCEPTED",
                "count",  requests.size()
        ));
    }

    // ── Analytics metrics ─────────────────────────────────────────────────────

    @GetMapping("/metrics")
    public ResponseEntity<Map<String, Long>> getMetrics() {
        Map<String, Long> counters = analyticsConsumer.getActionCounters()
                .entrySet().stream()
                .collect(Collectors.toMap(Map.Entry::getKey, e -> e.getValue().longValue()));
        return ResponseEntity.ok(counters);
    }
}
