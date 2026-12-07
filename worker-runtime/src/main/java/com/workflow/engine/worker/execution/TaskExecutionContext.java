package com.workflow.engine.worker.execution;

import com.workflow.engine.common.event.TaskExecutionRequestEvent;

public record TaskExecutionContext(TaskExecutionRequestEvent request, String workerIdentifier) {
}
