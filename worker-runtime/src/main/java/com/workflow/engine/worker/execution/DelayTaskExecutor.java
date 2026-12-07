package com.workflow.engine.worker.execution;

import java.util.Map;
import org.springframework.stereotype.Component;

@Component
public class DelayTaskExecutor implements TaskExecutor {
    @Override
    public String taskType() {
        return "DELAY";
    }

    @Override
    public TaskExecutionOutput execute(TaskExecutionContext context) throws InterruptedException {
        long delayMs = configuredDelay(context, "delayMs");
        Thread.sleep(delayMs);
        return new TaskExecutionOutput(Map.of("delayedMs", delayMs));
    }

    static long configuredDelay(TaskExecutionContext context, String key) {
        Object value = context.request().configuration().get(key);
        if (!(value instanceof Number number) || number.longValue() < 0) {
            throw new IllegalArgumentException("Task configuration must provide a non-negative " + key);
        }
        return number.longValue();
    }
}
