package com.workflow.engine.common.event;

import java.time.Instant;
import java.util.Map;
import java.util.UUID;

public record TaskExecutionRequestEvent(
        UUID eventId,
        UUID taskExecutionId,
        UUID workflowExecutionId,
        UUID workflowId,
        UUID taskDefinitionId,
        String taskName,
        String taskType,
        int priority,
        String priorityLevel,
        long timeoutSeconds,
        Map<String, Object> configuration,
        int attempt,
        Instant requestedAt,
        Instant enqueuedAt) {

    public TaskExecutionRequestEvent(UUID eventId,
                                    UUID taskExecutionId,
                                    UUID workflowExecutionId,
                                    UUID workflowId,
                                    UUID taskDefinitionId,
                                    String taskName,
                                    String taskType,
                                    int priority,
                                    String priorityLevel,
                                    long timeoutSeconds,
                                    Map<String, Object> configuration,
                                    int attempt,
                                    Instant requestedAt) {
        this(eventId, taskExecutionId, workflowExecutionId, workflowId, taskDefinitionId, taskName,
                taskType, priority, priorityLevel, timeoutSeconds, configuration, attempt, requestedAt, null);
    }
}
