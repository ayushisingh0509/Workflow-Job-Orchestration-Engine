package com.workflow.engine.control.entity;

import jakarta.persistence.Column;
import jakarta.persistence.Entity;
import jakarta.persistence.FetchType;
import jakarta.persistence.Id;
import jakarta.persistence.Index;
import jakarta.persistence.ManyToOne;
import jakarta.persistence.Table;
import jakarta.persistence.JoinColumn;
import java.util.UUID;
import org.hibernate.annotations.UuidGenerator;
import com.workflow.engine.control.enums.TaskPriority;

@Entity
@Table(name = "task_definitions", indexes = {
        @Index(name = "idx_task_definitions_workflow", columnList = "workflow_id"),
        @Index(name = "idx_task_definitions_workflow_priority", columnList = "workflow_id, priority")
})
public class TaskDefinition {
    @Id
    @UuidGenerator
    private UUID id;

    @ManyToOne(fetch = FetchType.LAZY, optional = false)
    @JoinColumn(name = "workflow_id", nullable = false)
    private Workflow workflow;

    @Column(name = "task_name", nullable = false, length = 160)
    private String name;

    @Column(name = "task_type", nullable = false, length = 100)
    private String taskType;

    @Column(nullable = false)
    private int priority;

    @Column(nullable = false, columnDefinition = "text")
    private String configuration;

    @Column(name = "timeout_seconds", nullable = false)
    private long timeoutSeconds;

    @Column(name = "max_retry_attempts", nullable = false)
    private int maxRetryAttempts;

    protected TaskDefinition() {
    }

    public TaskDefinition(Workflow workflow, String name, String taskType, int priority,
                          String configuration, long timeoutSeconds, int maxRetryAttempts) {
        this.workflow = workflow;
        this.name = name;
        this.taskType = taskType;
        this.priority = priority;
        this.configuration = configuration;
        this.timeoutSeconds = timeoutSeconds;
        this.maxRetryAttempts = maxRetryAttempts;
    }

    public UUID getId() {
        return id;
    }

    public Workflow getWorkflow() {
        return workflow;
    }

    public String getName() {
        return name;
    }

    public String getTaskType() {
        return taskType;
    }

    public int getPriority() {
        return priority;
    }

    public TaskPriority getPriorityLevel() {
        return TaskPriority.fromScore(priority);
    }

    public String getConfiguration() {
        return configuration;
    }

    public long getTimeoutSeconds() {
        return timeoutSeconds;
    }

    public int getMaxRetryAttempts() {
        return maxRetryAttempts;
    }
}
