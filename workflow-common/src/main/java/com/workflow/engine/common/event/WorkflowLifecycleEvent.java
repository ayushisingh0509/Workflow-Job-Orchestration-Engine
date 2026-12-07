package com.workflow.engine.common.event;

import java.time.Instant;
import java.util.UUID;

public record WorkflowLifecycleEvent(
        UUID eventId,
        UUID workflowId,
        UUID workflowExecutionId,
        WorkflowLifecycleType eventType,
        Instant occurredAt,
        String errorDetails) {
}
