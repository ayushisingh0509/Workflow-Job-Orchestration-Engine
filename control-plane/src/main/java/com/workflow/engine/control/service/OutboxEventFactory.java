package com.workflow.engine.control.service;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.core.type.TypeReference;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.workflow.engine.common.config.WorkflowProperties;
import com.workflow.engine.common.event.TaskExecutionRequestEvent;
import com.workflow.engine.common.event.WorkflowLifecycleEvent;
import com.workflow.engine.common.event.WorkflowLifecycleType;
import com.workflow.engine.control.entity.OutboxEvent;
import com.workflow.engine.control.entity.TaskExecution;
import com.workflow.engine.control.entity.WorkflowExecution;
import java.time.Instant;
import java.util.Map;
import java.util.UUID;
import org.springframework.stereotype.Component;

@Component
public class OutboxEventFactory {
    private static final TypeReference<Map<String, Object>> CONFIGURATION_TYPE = new TypeReference<>() {
    };

    private final ObjectMapper objectMapper;
    private final WorkflowProperties properties;

    public OutboxEventFactory(ObjectMapper objectMapper, WorkflowProperties properties) {
        this.objectMapper = objectMapper;
        this.properties = properties;
    }

    public OutboxEvent taskRequest(TaskExecution taskExecution) {
        var task = taskExecution.getTaskDefinition();
        UUID eventId = UUID.randomUUID();
        TaskExecutionRequestEvent event;
        try {
            Map<String, Object> configuration = objectMapper.readValue(
                    task.getConfiguration(), CONFIGURATION_TYPE);
            event = new TaskExecutionRequestEvent(
                    eventId,
                    taskExecution.getId(),
                    taskExecution.getWorkflowExecution().getId(),
                    task.getWorkflow().getId(),
                    task.getId(),
                    task.getName(),
                    task.getTaskType(),
                    task.getPriority(),
                    task.getPriorityLevel().name(),
                    task.getTimeoutSeconds(),
                    configuration,
                    taskExecution.getAttemptCount() + 1,
                    Instant.now(),
                    taskExecution.getCreatedAt());
        } catch (JsonProcessingException exception) {
            throw new IllegalStateException(
                    "Task definition contains invalid persisted configuration: " + task.getId(), exception);
        }
        return new OutboxEvent(eventId, "TaskExecutionRequested",
                taskExecution.getId(), properties.getTopics().getTaskRequests(),
                taskExecution.getId().toString(), serialize(event));
    }

    public OutboxEvent workflowLifecycle(WorkflowExecution execution,
                                        WorkflowLifecycleType eventType,
                                        String errorDetails) {
        UUID eventId = UUID.randomUUID();
        WorkflowLifecycleEvent event = new WorkflowLifecycleEvent(
                eventId,
                execution.getWorkflow().getId(),
                execution.getId(),
                eventType,
                Instant.now(),
                errorDetails);
        return new OutboxEvent(eventId, eventType.name(),
                execution.getId(), properties.getTopics().getWorkflowLifecycle(),
                execution.getId().toString(), serialize(event));
    }

    private String serialize(Object event) {
        try {
            return objectMapper.writeValueAsString(event);
        } catch (JsonProcessingException exception) {
            throw new IllegalStateException("Unable to serialize an outbox event", exception);
        }
    }
}
