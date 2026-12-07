package com.workflow.engine.control.service;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.Mockito.when;

import com.workflow.engine.control.entity.OutboxEvent;
import com.workflow.engine.control.enums.OutboxStatus;
import com.workflow.engine.control.repository.OutboxEventRepository;
import com.workflow.engine.control.repository.SchedulerLockRepository;
import com.workflow.engine.control.repository.TaskExecutionRepository;
import java.time.Duration;
import java.util.Optional;
import java.util.UUID;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;

@ExtendWith(MockitoExtension.class)
class OutboxStateServiceTest {
    @Mock
    private OutboxEventRepository outboxEventRepository;
    @Mock
    private SchedulerLockRepository schedulerLockRepository;
    @Mock
    private TaskExecutionRepository taskExecutionRepository;

    @Test
    void ignoresCallbacksFromAnExpiredOutboxClaim() {
        UUID eventId = UUID.randomUUID();
        OutboxEvent event = new OutboxEvent(
                eventId, "WorkflowQueued", UUID.randomUUID(), "workflow-lifecycle-events", "workflow", "{}");
        event.claim(Duration.ofSeconds(30));
        UUID expiredClaimToken = event.getClaimToken();
        event.claim(Duration.ofSeconds(30));
        UUID currentClaimToken = event.getClaimToken();
        when(outboxEventRepository.findByIdForUpdate(eventId)).thenReturn(Optional.of(event));
        OutboxStateService service = new OutboxStateService(
                outboxEventRepository, schedulerLockRepository, taskExecutionRepository);

        assertFalse(service.failed(eventId, expiredClaimToken, "late failure", Duration.ofSeconds(1)));
        assertFalse(service.published(eventId, expiredClaimToken, false));

        assertEquals(OutboxStatus.IN_FLIGHT, event.getStatus());
        assertEquals(0, event.getAttempts());
        assertEquals(currentClaimToken, event.getClaimToken());
    }

    @Test
    void appliesFailureOnlyForTheCurrentClaim() {
        UUID eventId = UUID.randomUUID();
        OutboxEvent event = new OutboxEvent(
                eventId, "WorkflowQueued", UUID.randomUUID(), "workflow-lifecycle-events", "workflow", "{}");
        event.claim(Duration.ofSeconds(30));
        UUID claimToken = event.getClaimToken();
        when(outboxEventRepository.findByIdForUpdate(eventId)).thenReturn(Optional.of(event));
        OutboxStateService service = new OutboxStateService(
                outboxEventRepository, schedulerLockRepository, taskExecutionRepository);

        assertTrue(service.failed(eventId, claimToken, "broker unavailable", Duration.ofSeconds(2)));

        assertEquals(OutboxStatus.PENDING, event.getStatus());
        assertEquals(1, event.getAttempts());
        assertNull(event.getClaimToken());
    }
}
