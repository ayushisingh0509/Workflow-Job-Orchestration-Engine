package com.workflow.engine.control.dto;

import com.workflow.engine.control.enums.WorkflowStatus;
import java.time.Instant;
import java.util.UUID;
import io.swagger.v3.oas.annotations.media.Schema;

@Schema(description = "Workflow definition and its current lifecycle/version.")
public record WorkflowResponse(
        UUID id,
        String name,
        String description,
        WorkflowStatus status,
        long version,
        Instant createdAt,
        Instant updatedAt) {
}
