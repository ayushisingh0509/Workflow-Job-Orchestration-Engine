package com.workflow.engine.control.repository;

import com.workflow.engine.control.entity.TaskDependency;
import java.util.Collection;
import java.util.List;
import java.util.UUID;
import org.springframework.data.jpa.repository.JpaRepository;
import org.springframework.data.jpa.repository.Query;
import org.springframework.data.repository.query.Param;

public interface TaskDependencyRepository extends JpaRepository<TaskDependency, UUID> {
    List<TaskDependency> findAllByDependentTaskIdIn(Collection<UUID> dependentTaskIds);

    @Query("""
            select dependency
            from TaskDependency dependency
            join fetch dependency.parentTask parent
            join fetch dependency.dependentTask dependent
            where parent.workflow.id = :workflowId or dependent.workflow.id = :workflowId
            """)
    List<TaskDependency> findAllForWorkflow(@Param("workflowId") UUID workflowId);
}
