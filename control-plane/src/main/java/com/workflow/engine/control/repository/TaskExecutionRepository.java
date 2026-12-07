package com.workflow.engine.control.repository;

import com.workflow.engine.control.entity.TaskExecution;
import com.workflow.engine.control.enums.TaskExecutionStatus;
import jakarta.persistence.LockModeType;
import java.util.Collection;
import java.util.List;
import java.util.Optional;
import java.util.UUID;
import java.time.Instant;
import org.springframework.data.jpa.repository.Lock;
import org.springframework.data.jpa.repository.JpaRepository;
import org.springframework.data.domain.Pageable;
import org.springframework.data.jpa.repository.Query;
import org.springframework.data.repository.query.Param;

public interface TaskExecutionRepository extends JpaRepository<TaskExecution, UUID> {
    long countByStatusIn(Collection<TaskExecutionStatus> statuses);

    long countByStatus(TaskExecutionStatus status);

    long countByWorkerIdentifierAndStatus(String workerIdentifier, TaskExecutionStatus status);

    List<TaskExecution> findAllByWorkflowExecutionId(UUID workflowExecutionId);

    @Lock(LockModeType.PESSIMISTIC_WRITE)
    @Query("""
            select execution from TaskExecution execution
            where execution.workflowExecution.id = :workflowExecutionId
            order by execution.id
            """)
    List<TaskExecution> findAllByWorkflowExecutionIdForUpdate(
            @Param("workflowExecutionId") UUID workflowExecutionId);

    @Lock(LockModeType.PESSIMISTIC_WRITE)
    @Query("select execution from TaskExecution execution where execution.id = :id")
    Optional<TaskExecution> findByIdForUpdate(@Param("id") UUID id);

    @Lock(LockModeType.PESSIMISTIC_WRITE)
    @Query("""
            select execution from TaskExecution execution
            where execution.status = com.workflow.engine.control.enums.TaskExecutionStatus.RUNNING
              and execution.leaseExpiresAt <= :now
            order by execution.leaseExpiresAt, execution.id
            """)
    List<TaskExecution> findExpiredLeasesForUpdate(@Param("now") Instant now, Pageable pageable);
}
