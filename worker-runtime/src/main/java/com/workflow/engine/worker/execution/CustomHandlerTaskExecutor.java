package com.workflow.engine.worker.execution;

import java.util.HashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import org.springframework.stereotype.Component;

@Component
public class CustomHandlerTaskExecutor implements TaskExecutor {
    private final Map<String, CustomTaskHandler> handlersByType;

    public CustomHandlerTaskExecutor(List<CustomTaskHandler> handlers) {
        Map<String, CustomTaskHandler> registeredHandlers = new HashMap<>();
        for (CustomTaskHandler handler : handlers) {
            String key = normalize(handler.handlerType());
            if (registeredHandlers.putIfAbsent(key, handler) != null) {
                throw new IllegalArgumentException("Duplicate custom task handler type: " + key);
            }
        }
        handlersByType = Map.copyOf(registeredHandlers);
    }

    @Override
    public String taskType() {
        return "CUSTOM_HANDLER";
    }

    @Override
    public TaskExecutionOutput execute(TaskExecutionContext context) throws Exception {
        Object handlerType = context.request().configuration().get("handler");
        if (!(handlerType instanceof String name) || name.isBlank()) {
            throw new IllegalArgumentException("CUSTOM_HANDLER tasks require a configured 'handler' name");
        }
        CustomTaskHandler handler = handlersByType.get(normalize(name));
        if (handler == null) {
            throw new IllegalArgumentException("No custom task handler is registered for: " + name);
        }
        TaskExecutionOutput output = handler.handle(context);
        if (output == null) {
            throw new IllegalStateException("Custom task handler returned no execution output");
        }
        return output;
    }

    private String normalize(String value) {
        if (value == null || value.isBlank()) {
            throw new IllegalArgumentException("Custom task handler type must not be blank");
        }
        return value.trim().toUpperCase(Locale.ROOT);
    }
}
