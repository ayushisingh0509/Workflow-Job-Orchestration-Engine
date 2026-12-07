package com.workflow.engine.worker.execution;

import static org.junit.jupiter.api.Assertions.assertEquals;

import com.workflow.engine.common.event.TaskExecutionRequestEvent;
import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import org.junit.jupiter.api.Test;

class TaskExecutorRegistryTest {
    @Test
    void dispatchesCustomHandlerByRegisteredNameWithoutDynamicCodeLoading() throws Exception {
        CustomTaskHandler handler = new CustomTaskHandler() {
            @Override
            public String handlerType() {
                return "inventory-check";
            }

            @Override
            public TaskExecutionOutput handle(TaskExecutionContext context) {
                return new TaskExecutionOutput(Map.of("checked", context.request().taskName()));
            }
        };
        TaskExecutorRegistry registry = new TaskExecutorRegistry(
                List.of(new CustomHandlerTaskExecutor(List.of(handler))));
        TaskExecutionRequestEvent request = new TaskExecutionRequestEvent(
                UUID.randomUUID(), UUID.randomUUID(), UUID.randomUUID(), UUID.randomUUID(),
                UUID.randomUUID(), "validate-stock", "CUSTOM_HANDLER", 0, "LOW", 30,
                Map.of("handler", "inventory-check"), 1, Instant.now());

        TaskExecutionOutput output = registry.execute(request, "worker-a");

        assertEquals(Map.of("checked", "validate-stock"), output.result());
    }
}
