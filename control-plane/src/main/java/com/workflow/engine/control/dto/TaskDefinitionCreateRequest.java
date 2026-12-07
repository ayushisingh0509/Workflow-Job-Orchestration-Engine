package com.workflow.engine.control.dto;

import jakarta.validation.constraints.Max;
import jakarta.validation.constraints.Min;
import jakarta.validation.constraints.NotBlank;
import jakarta.validation.constraints.Positive;
import jakarta.validation.constraints.Size;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import io.swagger.v3.oas.annotations.media.Schema;

@Schema(description = "Task definition, executor configuration, timeout, retry limit, and prerequisite task IDs.")
public record TaskDefinitionCreateRequest(
        @NotBlank @Size(max = 160) String name,
        @NotBlank @Size(max = 100) String taskType,
        @Min(0) @Max(1000) int priority,
        Map<String, Object> configuration,
        @Positive long timeoutSeconds,
        @Min(0) @Max(100) int maxRetryAttempts,
        @Size(max = 100) List<UUID> dependsOnTaskIds) {
}
