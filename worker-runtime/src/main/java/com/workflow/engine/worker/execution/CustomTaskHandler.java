package com.workflow.engine.worker.execution;

public interface CustomTaskHandler {
    String handlerType();

    /**
     * Implementations should use task execution ID and attempt as their idempotency key.
     */
    TaskExecutionOutput handle(TaskExecutionContext context) throws Exception;
}
