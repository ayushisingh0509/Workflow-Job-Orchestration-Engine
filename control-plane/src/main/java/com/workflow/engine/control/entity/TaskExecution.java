package com.workflow.engine.control.entity;

import com.workflow.engine.control.enums.TaskExecutionStatus;
import com.workflow.engine.control.exception.InvalidStateTransitionException;
import jakarta.persistence.Column;
import jakarta.persistence.Entity;
import jakarta.persistence.EnumType;
import jakarta.persistence.Enumerated;
import jakarta.persistence.FetchType;
import jakarta.persistence.Id;
import jakarta.persistence.Index;
import jakarta.persistence.JoinColumn;
import jakarta.persistence.ManyToOne;
import jakarta.persistence.Table;
import jakarta.persistence.Version;
import java.time.Instant;
import java.util.UUID;
import org.hibernate.annotations.UuidGenerator;

@Entity
@Table(name = "task_executions", indexes = {
        @Index(name = "idx_task_executions_workflow_execution", columnList = "workflow_execution_id"),
        @Index(name = "idx_task_executions_status", columnList = "status")
})
public class TaskExecution {
    @Id
    @UuidGenerator
    private UUID id;

    @ManyToOne(fetch = FetchType.LAZY, optional = false)
    @JoinColumn(name = "workflow_execution_id", nullable = false)
    private WorkflowExecution workflowExecution;

    @ManyToOne(fetch = FetchType.LAZY, optional = false)
    @JoinColumn(name = "task_definition_id", nullable = false)
    private TaskDefinition taskDefinition;

    @Enumerated(EnumType.STRING)
    @Column(nullable = false, length = 24)
    private TaskExecutionStatus status;

    @Column(name = "attempt_count", nullable = false)
    private int attemptCount;

    @Column(name = "created_at", nullable = false, updatable = false)
    private Instant createdAt;

    @Column(name = "started_at")
    private Instant startedAt;

    @Column(name = "completed_at")
    private Instant completedAt;

    @Column(name = "worker_identifier", length = 200)
    private String workerIdentifier;

    @Column(name = "error_details", columnDefinition = "text")
    private String errorDetails;

    @Column(name = "result_details", columnDefinition = "text")
    private String resultDetails;

    @Column(name = "lease_token")
    private UUID leaseToken;

    @Column(name = "lease_expires_at")
    private Instant leaseExpiresAt;

    @Column(name = "next_attempt_at")
    private Instant nextAttemptAt;

    @Version
    @Column(nullable = false)
    private long version;

    protected TaskExecution() {
    }

    public TaskExecution(WorkflowExecution workflowExecution, TaskDefinition taskDefinition) {
        this.workflowExecution = workflowExecution;
        this.taskDefinition = taskDefinition;
        this.status = TaskExecutionStatus.QUEUED;
        this.createdAt = Instant.now();
    }

    public void transitionTo(TaskExecutionStatus target, String workerIdentifier, String errorDetails) {
        if (status == target) {
            return;
        }
        if (!status.canTransitionTo(target)) {
            throw new InvalidStateTransitionException(
                    "Task execution cannot transition from " + status + " to " + target);
        }
        if (target == TaskExecutionStatus.RETRYING
                && attemptCount > taskDefinition.getMaxRetryAttempts()) {
            throw new InvalidStateTransitionException("Task execution has exhausted its retry attempts");
        }
        Instant now = Instant.now();
        if (target == TaskExecutionStatus.RUNNING) {
            if (startedAt == null) {
                startedAt = now;
            }
            this.workerIdentifier = workerIdentifier;
            attemptCount++;
        }
        if (target == TaskExecutionStatus.SUCCEEDED || target == TaskExecutionStatus.FAILED
                || target == TaskExecutionStatus.TIMED_OUT || target == TaskExecutionStatus.SKIPPED
                || target == TaskExecutionStatus.CANCELLED) {
            completedAt = now;
        }
        if (target == TaskExecutionStatus.RETRYING || target == TaskExecutionStatus.SUCCEEDED
                || target == TaskExecutionStatus.FAILED || target == TaskExecutionStatus.TIMED_OUT
                || target == TaskExecutionStatus.SKIPPED || target == TaskExecutionStatus.CANCELLED) {
            clearLease();
        }
        if (target == TaskExecutionStatus.RETRYING) {
            nextAttemptAt = now;
        } else if (target == TaskExecutionStatus.SCHEDULED || target == TaskExecutionStatus.SUCCEEDED
                || target == TaskExecutionStatus.FAILED || target == TaskExecutionStatus.TIMED_OUT
                || target == TaskExecutionStatus.SKIPPED || target == TaskExecutionStatus.CANCELLED) {
            nextAttemptAt = null;
        }
        this.status = target;
        this.errorDetails = errorDetails;
    }

    public void scheduleRetry(Instant nextAttemptAt, String errorDetails) {
        if (nextAttemptAt == null || !nextAttemptAt.isAfter(Instant.now())) {
            throw new InvalidStateTransitionException("A retry must have a future scheduled time");
        }
        transitionTo(TaskExecutionStatus.RETRYING, workerIdentifier, errorDetails);
        this.nextAttemptAt = nextAttemptAt;
    }

    public void assignLease(UUID token, Instant expiresAt) {
        if (status != TaskExecutionStatus.RUNNING || token == null || expiresAt == null) {
            throw new InvalidStateTransitionException("A lease can only be assigned to a running task execution");
        }
        leaseToken = token;
        leaseExpiresAt = expiresAt;
    }

    public boolean renewLease(UUID token, Instant now, Instant expiresAt) {
        if (status != TaskExecutionStatus.RUNNING || leaseToken == null
                || !leaseToken.equals(token) || leaseExpiresAt == null || !leaseExpiresAt.isAfter(now)) {
            return false;
        }
        leaseExpiresAt = expiresAt;
        return true;
    }

    public void setResultDetails(String resultDetails) {
        this.resultDetails = resultDetails;
    }

    public void clearLease() {
        leaseToken = null;
        leaseExpiresAt = null;
    }

    public UUID getId() {
        return id;
    }

    public WorkflowExecution getWorkflowExecution() {
        return workflowExecution;
    }

    public TaskDefinition getTaskDefinition() {
        return taskDefinition;
    }

    public TaskExecutionStatus getStatus() {
        return status;
    }

    public int getAttemptCount() {
        return attemptCount;
    }

    public Instant getCreatedAt() {
        return createdAt;
    }

    public Instant getStartedAt() {
        return startedAt;
    }

    public Instant getCompletedAt() {
        return completedAt;
    }

    public String getWorkerIdentifier() {
        return workerIdentifier;
    }

    public String getErrorDetails() {
        return errorDetails;
    }

    public String getResultDetails() {
        return resultDetails;
    }

    public UUID getLeaseToken() {
        return leaseToken;
    }

    public Instant getLeaseExpiresAt() {
        return leaseExpiresAt;
    }

    public Instant getNextAttemptAt() {
        return nextAttemptAt;
    }

    public long getVersion() {
        return version;
    }
}
