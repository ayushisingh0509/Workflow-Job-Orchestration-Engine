package com.workflow.engine.worker.execution;

public interface TaskExecutor {
    String taskType();

    TaskExecutionOutput execute(TaskExecutionContext context) throws Exception;
}
