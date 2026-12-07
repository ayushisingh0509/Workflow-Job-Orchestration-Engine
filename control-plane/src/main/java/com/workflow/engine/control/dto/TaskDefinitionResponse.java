package com.workflow.engine.control.dto;

import java.util.List;
import java.util.Map;
import java.util.UUID;
import io.swagger.v3.oas.annotations.media.Schema;

@Schema(description = "Persisted workflow task definition and its dependency identifiers.")
public record TaskDefinitionResponse(
        UUID id,
        UUID workflowId,
        String name,
        String taskType,
        int priority,
        Map<String, Object> configuration,
        long timeoutSeconds,
        int maxRetryAttempts,
        List<UUID> dependsOnTaskIds) {
}
