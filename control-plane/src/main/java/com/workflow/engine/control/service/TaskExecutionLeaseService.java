package com.workflow.engine.control.service;

import com.workflow.engine.common.config.WorkflowProperties;
import com.workflow.engine.common.dto.TaskClaimRequest;
import com.workflow.engine.common.dto.TaskClaimResponse;
import com.workflow.engine.common.dto.TaskLeaseHeartbeatRequest;
import com.workflow.engine.common.dto.TaskLeaseHeartbeatResponse;
import com.workflow.engine.control.entity.TaskExecution;
import com.workflow.engine.control.entity.TaskExecutionAttempt;
import com.workflow.engine.control.enums.TaskExecutionStatus;
import com.workflow.engine.control.exception.WorkflowNotFoundException;
import com.workflow.engine.control.repository.SchedulerLockRepository;
import com.workflow.engine.control.repository.TaskExecutionRepository;
import com.workflow.engine.control.repository.TaskExecutionAttemptRepository;
import java.time.Instant;
import java.util.UUID;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

@Service
public class TaskExecutionLeaseService {
    private final SchedulerLockRepository schedulerLockRepository;
    private final TaskExecutionRepository taskExecutionRepository;
    private final TaskExecutionAttemptRepository taskExecutionAttemptRepository;
    private final WorkflowProperties workflowProperties;
    private final WorkflowMetrics workflowMetrics;

    public TaskExecutionLeaseService(SchedulerLockRepository schedulerLockRepository,
                                     TaskExecutionRepository taskExecutionRepository,
                                     TaskExecutionAttemptRepository taskExecutionAttemptRepository,
                                     WorkflowProperties workflowProperties,
                                     WorkflowMetrics workflowMetrics) {
        this.schedulerLockRepository = schedulerLockRepository;
        this.taskExecutionRepository = taskExecutionRepository;
        this.taskExecutionAttemptRepository = taskExecutionAttemptRepository;
        this.workflowProperties = workflowProperties;
        this.workflowMetrics = workflowMetrics;
    }

    @Transactional
    public TaskClaimResponse claim(UUID taskExecutionId, TaskClaimRequest request) {
        schedulerLockRepository.lockGlobalScheduling();
        TaskExecution execution = findTaskExecution(taskExecutionId);
        if (execution.getStatus() != TaskExecutionStatus.SCHEDULED
                || request.attempt() != execution.getAttemptCount() + 1) {
            return TaskClaimResponse.rejected();
        }

        Instant claimedAt = Instant.now();
        if (execution.getAttemptCount() == 0) {
            workflowMetrics.recordTaskQueueWait(execution.getCreatedAt(), claimedAt);
        }
        Instant expiresAt = claimedAt.plusMillis(workflowProperties.getWorker().getLeaseDurationMs());
        UUID leaseToken = UUID.randomUUID();
        execution.transitionTo(TaskExecutionStatus.RUNNING, request.workerIdentifier(), null);
        execution.assignLease(leaseToken, expiresAt);
        taskExecutionRepository.saveAndFlush(execution);
        taskExecutionAttemptRepository.saveAndFlush(
                new TaskExecutionAttempt(execution, request.workerIdentifier(), leaseToken));
        return new TaskClaimResponse(true, leaseToken, expiresAt);
    }

    @Transactional
    public TaskLeaseHeartbeatResponse heartbeat(UUID taskExecutionId, TaskLeaseHeartbeatRequest request) {
        TaskExecution execution = findTaskExecution(taskExecutionId);
        if (!request.workerIdentifier().equals(execution.getWorkerIdentifier())) {
            return new TaskLeaseHeartbeatResponse(false, execution.getLeaseExpiresAt());
        }
        Instant now = Instant.now();
        Instant expiresAt = now.plusMillis(workflowProperties.getWorker().getLeaseDurationMs());
        boolean renewed = execution.renewLease(request.leaseToken(), now, expiresAt);
        if (renewed) {
            taskExecutionRepository.save(execution);
        }
        return new TaskLeaseHeartbeatResponse(renewed, execution.getLeaseExpiresAt());
    }

    private TaskExecution findTaskExecution(UUID id) {
        return taskExecutionRepository.findByIdForUpdate(id)
                .orElseThrow(() -> new WorkflowNotFoundException("Task execution " + id + " was not found"));
    }
}
