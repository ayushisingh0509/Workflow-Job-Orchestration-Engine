package com.workflow.engine.worker.execution;

import java.util.Map;
import org.springframework.stereotype.Component;

@Component
public class NoOpTaskExecutor implements TaskExecutor {
    @Override
    public String taskType() {
        return "NO_OP";
    }

    @Override
    public TaskExecutionOutput execute(TaskExecutionContext context) {
        return new TaskExecutionOutput(Map.of("completed", true));
    }
}
