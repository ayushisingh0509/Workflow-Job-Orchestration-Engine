package com.workflow.engine.control.repository;

import com.workflow.engine.control.entity.WorkerInstance;
import com.workflow.engine.control.enums.WorkerHealthStatus;
import jakarta.persistence.LockModeType;
import java.time.Instant;
import java.util.List;
import java.util.Optional;
import org.springframework.data.jpa.repository.JpaRepository;
import org.springframework.data.jpa.repository.Lock;
import org.springframework.data.jpa.repository.Query;
import org.springframework.data.repository.query.Param;

public interface WorkerInstanceRepository extends JpaRepository<WorkerInstance, String> {
    long countByStatus(WorkerHealthStatus status);

    @Lock(LockModeType.PESSIMISTIC_WRITE)
    @Query("select worker from WorkerInstance worker where worker.workerIdentifier = :identifier")
    Optional<WorkerInstance> findByIdentifierForUpdate(@Param("identifier") String identifier);

    @Lock(LockModeType.PESSIMISTIC_WRITE)
    @Query("""
            select worker from WorkerInstance worker
            where worker.status = :status and worker.lastHeartbeatAt <= :cutoff
            order by worker.lastHeartbeatAt, worker.workerIdentifier
            """)
    List<WorkerInstance> findUnresponsiveForUpdate(
            @Param("status") WorkerHealthStatus status, @Param("cutoff") Instant cutoff);
}
