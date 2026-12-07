package com.workflow.engine.control.service;

import com.workflow.engine.control.entity.OutboxEvent;
import com.workflow.engine.control.entity.TaskExecution;
import com.workflow.engine.control.enums.OutboxStatus;
import com.workflow.engine.control.enums.TaskExecutionStatus;
import com.workflow.engine.control.exception.WorkflowNotFoundException;
import com.workflow.engine.control.repository.OutboxEventRepository;
import com.workflow.engine.control.repository.SchedulerLockRepository;
import com.workflow.engine.control.repository.TaskExecutionRepository;
import java.time.Duration;
import java.util.UUID;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

@Service
public class OutboxStateService {
    private static final String TASK_REQUEST_EVENT = "TaskExecutionRequested";
    private final OutboxEventRepository outboxEventRepository;
    private final SchedulerLockRepository schedulerLockRepository;
    private final TaskExecutionRepository taskExecutionRepository;

    public OutboxStateService(OutboxEventRepository outboxEventRepository,
                              SchedulerLockRepository schedulerLockRepository,
                              TaskExecutionRepository taskExecutionRepository) {
        this.outboxEventRepository = outboxEventRepository;
        this.schedulerLockRepository = schedulerLockRepository;
        this.taskExecutionRepository = taskExecutionRepository;
    }

    @Transactional
    public boolean published(UUID eventId, UUID claimToken, boolean deadLetter) {
        OutboxEvent event = findEventForUpdate(eventId);
        if (!event.isClaimedBy(claimToken)) {
            return false;
        }
        if (deadLetter) {
            schedulerLockRepository.lockGlobalScheduling();
            event.markDeadLettered();
            failScheduledTaskAfterDeadLetter(event);
        } else {
            event.markPublished();
        }
        return true;
    }

    @Transactional
    public boolean failed(UUID eventId, UUID claimToken, String error, Duration backoff) {
        OutboxEvent event = findEventForUpdate(eventId);
        if (!event.isClaimedBy(claimToken)) {
            return false;
        }
        event.markFailed(error, backoff);
        return true;
    }

    private OutboxEvent findEventForUpdate(UUID eventId) {
        return outboxEventRepository.findByIdForUpdate(eventId)
                .orElseThrow(() -> new WorkflowNotFoundException("Outbox event " + eventId + " was not found"));
    }

    private void failScheduledTaskAfterDeadLetter(OutboxEvent event) {
        if (!TASK_REQUEST_EVENT.equals(event.getEventType())) {
            return;
        }
        TaskExecution taskExecution = taskExecutionRepository.findByIdForUpdate(event.getAggregateId())
                .orElseThrow(() -> new IllegalStateException(
                        "Dead-lettered task request references a missing task execution: "
                                + event.getAggregateId()));
        if (taskExecution.getStatus() == TaskExecutionStatus.SCHEDULED) {
            taskExecution.transitionTo(TaskExecutionStatus.FAILED, null,
                    "Task request could not be published after retrying");
        }
    }
}
