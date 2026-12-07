package com.workflow.engine.common.event;

import java.time.Instant;
import java.util.Map;
import java.util.UUID;

public record TaskExecutionResultEvent(
        UUID eventId,
        UUID taskExecutionId,
        TaskResultStatus status,
        int attempt,
        String workerIdentifier,
        UUID leaseToken,
        Instant occurredAt,
        String errorDetails,
        Map<String, Object> result,
        TaskFailureDisposition failureDisposition) {

    public TaskExecutionResultEvent(UUID eventId,
                                    UUID taskExecutionId,
                                    TaskResultStatus status,
                                    int attempt,
                                    String workerIdentifier,
                                    UUID leaseToken,
                                    Instant occurredAt,
                                    String errorDetails,
                                    Map<String, Object> result) {
        this(eventId, taskExecutionId, status, attempt, workerIdentifier, leaseToken,
                occurredAt, errorDetails, result, TaskFailureDisposition.RETRYABLE);
    }

    public boolean isRetryable() {
        return failureDisposition != TaskFailureDisposition.NON_RETRYABLE;
    }
}
