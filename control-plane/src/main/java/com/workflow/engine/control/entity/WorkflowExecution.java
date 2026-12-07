package com.workflow.engine.control.entity;

import com.workflow.engine.control.enums.ExecutionStatus;
import com.workflow.engine.control.enums.WorkflowStatus;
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
@Table(name = "workflow_executions", indexes = {
        @Index(name = "idx_workflow_executions_workflow_status", columnList = "workflow_id, status")
})
public class WorkflowExecution {
    @Id
    @UuidGenerator
    private UUID id;

    @ManyToOne(fetch = FetchType.LAZY, optional = false)
    @JoinColumn(name = "workflow_id", nullable = false)
    private Workflow workflow;

    @Enumerated(EnumType.STRING)
    @Column(nullable = false, length = 24)
    private ExecutionStatus status;

    @Column(name = "started_at")
    private Instant startedAt;

    @Column(name = "completed_at")
    private Instant completedAt;

    @Column(name = "error_details", columnDefinition = "text")
    private String errorDetails;

    @Version
    @Column(nullable = false)
    private long version;

    protected WorkflowExecution() {
    }

    public WorkflowExecution(Workflow workflow) {
        if (workflow.getStatus() != WorkflowStatus.ACTIVE) {
            throw new InvalidStateTransitionException("Only active workflows can be executed");
        }
        this.workflow = workflow;
        this.status = ExecutionStatus.QUEUED;
    }

    public void transitionTo(ExecutionStatus target, String errorDetails) {
        if (status == target) {
            return;
        }
        if (!status.canTransitionTo(target)) {
            throw new InvalidStateTransitionException(
                    "Execution cannot transition from " + status + " to " + target);
        }
        Instant now = Instant.now();
        if (target == ExecutionStatus.RUNNING && startedAt == null) {
            startedAt = now;
        }
        if (target == ExecutionStatus.SUCCEEDED || target == ExecutionStatus.FAILED
                || target == ExecutionStatus.CANCELLED) {
            completedAt = now;
        }
        this.status = target;
        this.errorDetails = errorDetails;
    }

    public UUID getId() {
        return id;
    }

    public Workflow getWorkflow() {
        return workflow;
    }

    public ExecutionStatus getStatus() {
        return status;
    }

    public Instant getStartedAt() {
        return startedAt;
    }

    public Instant getCompletedAt() {
        return completedAt;
    }

    public String getErrorDetails() {
        return errorDetails;
    }

    public long getVersion() {
        return version;
    }
}
