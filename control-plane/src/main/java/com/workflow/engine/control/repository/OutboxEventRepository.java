package com.workflow.engine.control.repository;

import com.workflow.engine.control.entity.OutboxEvent;
import com.workflow.engine.control.enums.OutboxStatus;
import java.time.Instant;
import java.util.List;
import java.util.Optional;
import java.util.UUID;
import jakarta.persistence.LockModeType;
import org.springframework.data.domain.Pageable;
import org.springframework.data.jpa.repository.JpaRepository;
import org.springframework.data.jpa.repository.Lock;
import org.springframework.data.jpa.repository.Query;
import org.springframework.data.repository.query.Param;

public interface OutboxEventRepository extends JpaRepository<OutboxEvent, UUID> {
    long countByStatus(OutboxStatus status);

    @Lock(LockModeType.PESSIMISTIC_WRITE)
    @Query("select event from OutboxEvent event where event.eventId = :eventId")
    Optional<OutboxEvent> findByIdForUpdate(@Param("eventId") UUID eventId);

    @Lock(LockModeType.PESSIMISTIC_WRITE)
    @Query("""
            select event from OutboxEvent event
            where (event.status = :pending and event.nextAttemptAt <= :now)
               or (event.status = :inFlight and event.leaseExpiresAt <= :now)
            order by event.createdAt, event.eventId
            """)
    List<OutboxEvent> findClaimable(@Param("pending") OutboxStatus pending,
                                    @Param("inFlight") OutboxStatus inFlight,
                                    @Param("now") Instant now,
                                    Pageable pageable);
}
