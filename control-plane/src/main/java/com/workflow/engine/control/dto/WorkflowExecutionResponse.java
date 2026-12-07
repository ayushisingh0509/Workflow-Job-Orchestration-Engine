package com.workflow.engine.control.dto;

import com.workflow.engine.control.enums.ExecutionStatus;
import java.time.Instant;
import java.util.UUID;
import io.swagger.v3.oas.annotations.media.Schema;

@Schema(description = "Persisted workflow execution state and terminal details.")
public record WorkflowExecutionResponse(
        UUID id,
        UUID workflowId,
        ExecutionStatus status,
        Instant startedAt,
        Instant completedAt,
        String errorDetails) {
}
