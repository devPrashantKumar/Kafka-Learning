package com.auditlog.dto;

import jakarta.validation.constraints.NotBlank;
import jakarta.validation.constraints.NotNull;
import lombok.AllArgsConstructor;
import lombok.Builder;
import lombok.Data;
import lombok.NoArgsConstructor;

import java.util.Map;

/**
 * REST request payload for publishing a user activity event.
 * Validated at the controller layer, then mapped to UserActivityEvent.
 */
@Data
@Builder
@NoArgsConstructor
@AllArgsConstructor
public class UserActivityRequest {

    @NotBlank(message = "userId is required")
    private String userId;

    private String sessionId;

    /**
     * Must match a UserAction enum value:
     * LOGIN, LOGOUT, VIEW, CREATE, UPDATE, DELETE,
     * EXPORT, DOWNLOAD, PERMISSION_CHANGE, PASSWORD_CHANGE
     */
    @NotBlank(message = "action is required")
    private String action;

    @NotBlank(message = "resourceType is required")
    private String resourceType;

    private String resourceId;

    private String ipAddress;

    private String userAgent;

    /**
     * Must match an EventStatus enum value: SUCCESS, FAILURE, PARTIAL
     */
    @NotNull(message = "status is required")
    private String status;

    private Map<String, String> metadata;
}
