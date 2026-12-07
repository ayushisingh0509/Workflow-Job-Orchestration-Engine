package com.workflow.engine.control.entity;

import com.workflow.engine.control.enums.TaskAttemptStatus;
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
import jakarta.persistence.UniqueConstraint;
import jakarta.persistence.Version;
import java.time.Instant;
import java.util.UUID;
import org.hibernate.annotations.UuidGenerator;

@Entity
@Table(name = "task_execution_attempts",
        uniqueConstraints = @UniqueConstraint(
                name = "uk_task_execution_attempt_number",
                columnNames = {"task_execution_id", "attempt_number"}),
        indexes = @Index(name = "idx_task_execution_attempt_execution", columnList = "task_execution_id"))
public class TaskExecutionAttempt {
    @Id
    @UuidGenerator
    private UUID id;

    @ManyToOne(fetch = FetchType.LAZY, optional = false)
    @JoinColumn(name = "task_execution_id", nullable = false)
    private TaskExecution taskExecution;

    @Column(name = "attempt_number", nullable = false)
    private int attemptNumber;

    @Enumerated(EnumType.STRING)
    @Column(nullable = false, length = 24)
    private TaskAttemptStatus status;

    @Column(name = "worker_identifier", nullable = false, length = 200)
    private String workerIdentifier;

    @Column(name = "lease_token", nullable = false)
    private UUID leaseToken;

    @Column(name = "started_at", nullable = false)
    private Instant startedAt;

    @Column(name = "completed_at")
    private Instant completedAt;

    @Column(name = "result_details", columnDefinition = "text")
    private String resultDetails;

    @Column(name = "error_details", columnDefinition = "text")
    private String errorDetails;

    @Column(nullable = false)
    private boolean retryable;

    @Version
    @Column(nullable = false)
    private long version;

    protected TaskExecutionAttempt() {
    }

    public TaskExecutionAttempt(TaskExecution taskExecution, String workerIdentifier, UUID leaseToken) {
        this.taskExecution = taskExecution;
        this.attemptNumber = taskExecution.getAttemptCount();
        this.status = TaskAttemptStatus.RUNNING;
        this.workerIdentifier = workerIdentifier;
        this.leaseToken = leaseToken;
        this.startedAt = Instant.now();
    }

    public void complete(TaskAttemptStatus target, String resultDetails, String errorDetails) {
        complete(target, resultDetails, errorDetails,
                target == TaskAttemptStatus.FAILED || target == TaskAttemptStatus.TIMED_OUT);
    }

    public void complete(TaskAttemptStatus target,
                         String resultDetails,
                         String errorDetails,
                         boolean retryable) {
        if (status != TaskAttemptStatus.RUNNING || target == TaskAttemptStatus.RUNNING) {
            throw new InvalidStateTransitionException("Task attempt is not in a completable state");
        }
        this.status = target;
        this.completedAt = Instant.now();
        this.resultDetails = resultDetails;
        this.errorDetails = errorDetails;
        this.retryable = retryable;
    }

    public UUID getId() {
        return id;
    }

    public TaskExecution getTaskExecution() {
        return taskExecution;
    }

    public int getAttemptNumber() {
        return attemptNumber;
    }

    public TaskAttemptStatus getStatus() {
        return status;
    }

    public String getWorkerIdentifier() {
        return workerIdentifier;
    }

    public UUID getLeaseToken() {
        return leaseToken;
    }

    public Instant getStartedAt() {
        return startedAt;
    }

    public Instant getCompletedAt() {
        return completedAt;
    }

    public String getResultDetails() {
        return resultDetails;
    }

    public String getErrorDetails() {
        return errorDetails;
    }

    public boolean isRetryable() {
        return retryable;
    }

    public long getVersion() {
        return version;
    }
}
