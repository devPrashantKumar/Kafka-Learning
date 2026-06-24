package com.auditlog.model;

import lombok.AllArgsConstructor;
import lombok.Builder;
import lombok.Data;
import lombok.NoArgsConstructor;

import java.util.Map;

/**
 * Kafka message payload for user activity audit events.
 *
 * Serialized as JSON using Spring Kafka's JsonSerializer — no Avro, no Schema Registry.
 * Jackson handles serialization/deserialization automatically via the ObjectMapper
 * already configured by spring-boot-starter-web.
 */
@Data
@Builder
@NoArgsConstructor
@AllArgsConstructor
public class UserActivityEvent {

    /** Unique UUID for this event */
    private String eventId;

    /** ID of the user performing the action */
    private String userId;

    /** Optional session identifier */
    private String sessionId;

    /** The action performed */
    private UserAction action;

    /** Type of resource acted upon, e.g. ORDER, REPORT, PROFILE */
    private String resourceType;

    /** Optional ID of the specific resource */
    private String resourceId;

    /** Client IP address */
    private String ipAddress;

    /** Client user-agent string */
    private String userAgent;

    /** Outcome of the action */
    private EventStatus status;

    /** Additional key-value context */
    private Map<String, String> metadata;

    /** Event timestamp in epoch milliseconds */
    private long timestampMillis;
}
