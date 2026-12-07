package com.workflow.engine.control.repository;

import com.workflow.engine.control.entity.TaskExecutionAttempt;
import jakarta.persistence.LockModeType;
import java.util.Optional;
import java.util.UUID;
import org.springframework.data.jpa.repository.JpaRepository;
import org.springframework.data.jpa.repository.Lock;
import org.springframework.data.jpa.repository.Query;
import org.springframework.data.repository.query.Param;

public interface TaskExecutionAttemptRepository extends JpaRepository<TaskExecutionAttempt, UUID> {
    long countByTaskExecutionId(UUID taskExecutionId);

    long countByAttemptNumberGreaterThan(int attemptNumber);

    @Lock(LockModeType.PESSIMISTIC_WRITE)
    @Query("""
            select attempt from TaskExecutionAttempt attempt
            where attempt.taskExecution.id = :taskExecutionId
              and attempt.attemptNumber = :attemptNumber
            """)
    Optional<TaskExecutionAttempt> findByTaskExecutionAndAttemptForUpdate(
            @Param("taskExecutionId") UUID taskExecutionId,
            @Param("attemptNumber") int attemptNumber);
}
