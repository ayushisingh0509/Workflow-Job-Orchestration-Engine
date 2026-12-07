package com.workflow.engine.worker.execution;

import java.util.Map;
import org.springframework.stereotype.Component;

@Component
public class SimulatedTaskExecutor implements TaskExecutor {
    @Override
    public String taskType() {
        return "SIMULATED";
    }

    @Override
    public TaskExecutionOutput execute(TaskExecutionContext context) throws InterruptedException {
        Object shouldFail = context.request().configuration().getOrDefault("fail", false);
        if (!(shouldFail instanceof Boolean)) {
            throw new IllegalArgumentException("SIMULATED task configuration 'fail' must be boolean");
        }
        long durationMs = context.request().configuration().containsKey("durationMs")
                ? DelayTaskExecutor.configuredDelay(context, "durationMs")
                : 0;
        if (durationMs > 0) {
            Thread.sleep(durationMs);
        }
        if ((Boolean) shouldFail) {
            throw new IllegalStateException("Simulated task failure requested by task configuration");
        }
        return new TaskExecutionOutput(Map.of("simulated", true, "durationMs", durationMs));
    }
}
