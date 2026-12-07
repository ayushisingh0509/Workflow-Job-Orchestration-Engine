package com.workflow.engine.worker.execution;

import java.util.Map;

public record TaskExecutionOutput(Map<String, Object> result) {
    public TaskExecutionOutput {
        result = result == null ? Map.of() : Map.copyOf(result);
    }

    public static TaskExecutionOutput empty() {
        return new TaskExecutionOutput(Map.of());
    }
}
