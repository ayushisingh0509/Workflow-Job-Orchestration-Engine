package com.workflow.engine.worker.execution;

import com.workflow.engine.common.event.TaskExecutionRequestEvent;
import java.util.HashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import org.springframework.stereotype.Component;

@Component
public class TaskExecutorRegistry {
    private final Map<String, TaskExecutor> executorsByType;

    public TaskExecutorRegistry(List<TaskExecutor> taskExecutors) {
        Map<String, TaskExecutor> registeredExecutors = new HashMap<>();
        for (TaskExecutor executor : taskExecutors) {
            String key = normalize(executor.taskType());
            if (registeredExecutors.putIfAbsent(key, executor) != null) {
                throw new IllegalArgumentException("Duplicate task executor type: " + key);
            }
        }
        executorsByType = Map.copyOf(registeredExecutors);
    }

    public TaskExecutionOutput execute(TaskExecutionRequestEvent request, String workerIdentifier) throws Exception {
        String taskType = normalize(request.taskType());
        TaskExecutor executor = executorsByType.get(taskType);
        if (executor == null) {
            throw new IllegalArgumentException("No task executor is registered for task type: " + taskType);
        }
        return executor.execute(new TaskExecutionContext(request, workerIdentifier));
    }

    private String normalize(String value) {
        if (value == null || value.isBlank()) {
            throw new IllegalArgumentException("Task type must not be blank");
        }
        return value.trim().toUpperCase(Locale.ROOT);
    }
}
