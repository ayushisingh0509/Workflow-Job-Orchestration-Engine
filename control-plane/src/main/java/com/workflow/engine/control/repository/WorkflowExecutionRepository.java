package com.workflow.engine.control.repository;

import com.workflow.engine.control.enums.ExecutionStatus;
import com.workflow.engine.control.entity.WorkflowExecution;
import jakarta.persistence.LockModeType;
import java.util.Collection;
import java.util.List;
import java.util.UUID;
import org.springframework.data.jpa.repository.JpaRepository;
import org.springframework.data.jpa.repository.Lock;
import org.springframework.data.jpa.repository.Query;
import org.springframework.data.repository.query.Param;

public interface WorkflowExecutionRepository extends JpaRepository<WorkflowExecution, UUID> {
    @Lock(LockModeType.PESSIMISTIC_WRITE)
    @Query("select execution from WorkflowExecution execution where execution.id = :id")
    java.util.Optional<WorkflowExecution> findByIdForUpdate(@Param("id") UUID id);

    boolean existsByWorkflowIdAndStatusIn(UUID workflowId, Collection<ExecutionStatus> statuses);

    long countByStatus(ExecutionStatus status);

    List<WorkflowExecution> findAllByStatusIn(Collection<ExecutionStatus> statuses);
}
