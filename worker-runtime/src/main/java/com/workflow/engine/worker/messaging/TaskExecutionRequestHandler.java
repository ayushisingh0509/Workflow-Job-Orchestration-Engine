package com.workflow.engine.worker.messaging;

import com.workflow.engine.common.event.TaskExecutionRequestEvent;

@FunctionalInterface
public interface TaskExecutionRequestHandler {
    /**
     * Implementations must make side effects idempotent for a task execution and attempt,
     * because Kafka may redeliver the same request after a consumer restart.
     */
    void handle(TaskExecutionRequestEvent event);
}
