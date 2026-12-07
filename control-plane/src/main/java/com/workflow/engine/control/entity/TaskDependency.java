package com.workflow.engine.control.entity;

import jakarta.persistence.Entity;
import jakarta.persistence.FetchType;
import jakarta.persistence.Id;
import jakarta.persistence.Index;
import jakarta.persistence.JoinColumn;
import jakarta.persistence.ManyToOne;
import jakarta.persistence.Table;
import jakarta.persistence.UniqueConstraint;
import java.util.UUID;
import org.hibernate.annotations.UuidGenerator;

@Entity
@Table(name = "task_dependencies",
        uniqueConstraints = @UniqueConstraint(
                name = "uk_task_dependency_pair",
                columnNames = {"parent_task_id", "dependent_task_id"}),
        indexes = {
                @Index(name = "idx_task_dependencies_parent", columnList = "parent_task_id"),
                @Index(name = "idx_task_dependencies_dependent", columnList = "dependent_task_id")
        })
public class TaskDependency {
    @Id
    @UuidGenerator
    private UUID id;

    @ManyToOne(fetch = FetchType.LAZY, optional = false)
    @JoinColumn(name = "parent_task_id", nullable = false)
    private TaskDefinition parentTask;

    @ManyToOne(fetch = FetchType.LAZY, optional = false)
    @JoinColumn(name = "dependent_task_id", nullable = false)
    private TaskDefinition dependentTask;

    protected TaskDependency() {
    }

    public TaskDependency(TaskDefinition parentTask, TaskDefinition dependentTask) {
        this.parentTask = parentTask;
        this.dependentTask = dependentTask;
    }

    public UUID getId() {
        return id;
    }

    public TaskDefinition getParentTask() {
        return parentTask;
    }

    public TaskDefinition getDependentTask() {
        return dependentTask;
    }
}
