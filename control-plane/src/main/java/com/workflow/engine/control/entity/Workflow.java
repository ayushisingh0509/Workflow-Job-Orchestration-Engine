package com.workflow.engine.control.entity;

import com.workflow.engine.control.enums.WorkflowStatus;
import com.workflow.engine.control.exception.InvalidStateTransitionException;
import jakarta.persistence.Column;
import jakarta.persistence.Entity;
import jakarta.persistence.EnumType;
import jakarta.persistence.Enumerated;
import jakarta.persistence.Id;
import jakarta.persistence.Index;
import jakarta.persistence.OneToMany;
import jakarta.persistence.PrePersist;
import jakarta.persistence.PreUpdate;
import jakarta.persistence.Table;
import jakarta.persistence.Version;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.UUID;
import org.hibernate.annotations.UuidGenerator;

@Entity
@Table(name = "workflows", indexes = {
        @Index(name = "idx_workflows_created_at", columnList = "created_at")
})
public class Workflow {
    @Id
    @UuidGenerator
    private UUID id;

    @Column(nullable = false, length = 160)
    private String name;

    @Column(columnDefinition = "text")
    private String description;

    @Enumerated(EnumType.STRING)
    @Column(nullable = false, length = 24)
    private WorkflowStatus status;

    @Version
    @Column(nullable = false)
    private long version;

    @Column(name = "created_at", nullable = false, updatable = false)
    private Instant createdAt;

    @Column(name = "updated_at", nullable = false)
    private Instant updatedAt;

    @OneToMany(mappedBy = "workflow")
    private List<TaskDefinition> taskDefinitions = new ArrayList<>();

    @OneToMany(mappedBy = "workflow")
    private List<WorkflowExecution> executions = new ArrayList<>();

    protected Workflow() {
    }

    public Workflow(String name, String description) {
        this.name = name;
        this.description = description;
        this.status = WorkflowStatus.DRAFT;
    }

    public void update(String name, String description, WorkflowStatus targetStatus) {
        if (!status.canTransitionTo(targetStatus)) {
            throw new InvalidStateTransitionException(
                    "Workflow cannot transition from " + status + " to " + targetStatus);
        }
        if (status == WorkflowStatus.ARCHIVED && (!this.name.equals(name)
                || !java.util.Objects.equals(this.description, description))) {
            throw new InvalidStateTransitionException("Archived workflows cannot be edited");
        }
        this.name = name;
        this.description = description;
        this.status = targetStatus;
    }

    public void markDefinitionChanged() {
        this.updatedAt = Instant.now();
    }

    @PrePersist
    void onCreate() {
        Instant now = Instant.now();
        createdAt = now;
        updatedAt = now;
        if (status == null) {
            status = WorkflowStatus.DRAFT;
        }
    }

    @PreUpdate
    void onUpdate() {
        updatedAt = Instant.now();
    }

    public UUID getId() {
        return id;
    }

    public String getName() {
        return name;
    }

    public String getDescription() {
        return description;
    }

    public WorkflowStatus getStatus() {
        return status;
    }

    public long getVersion() {
        return version;
    }

    public Instant getCreatedAt() {
        return createdAt;
    }

    public Instant getUpdatedAt() {
        return updatedAt;
    }
}
