package com.workflow.engine.control.service;

import com.workflow.engine.common.event.WorkflowLifecycleType;
import com.workflow.engine.control.dto.WorkflowExecutionResponse;
import com.workflow.engine.control.entity.TaskExecution;
import com.workflow.engine.control.entity.WorkflowExecution;
import com.workflow.engine.control.enums.TaskAttemptStatus;
import com.workflow.engine.control.enums.TaskExecutionStatus;
import com.workflow.engine.control.enums.WorkflowStatus;
import com.workflow.engine.control.exception.InvalidRequestException;
import com.workflow.engine.control.exception.WorkflowNotFoundException;
import com.workflow.engine.control.repository.OutboxEventRepository;
import com.workflow.engine.control.repository.SchedulerLockRepository;
import com.workflow.engine.control.repository.TaskExecutionAttemptRepository;
import com.workflow.engine.control.repository.TaskExecutionRepository;
import com.workflow.engine.control.repository.WorkflowExecutionRepository;
import com.workflow.engine.control.repository.WorkflowRepository;
import java.util.UUID;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

@Service
@Transactional
public class WorkflowExecutionService {
    private final WorkflowRepository workflowRepository;
    private final WorkflowDagService workflowDagService;
    private final OutboxEventFactory outboxEventFactory;
    private final OutboxEventRepository outboxEventRepository;
    private final WorkflowExecutionRepository workflowExecutionRepository;
    private final SchedulerLockRepository schedulerLockRepository;
    private final TaskExecutionRepository taskExecutionRepository;
    private final TaskExecutionAttemptRepository taskExecutionAttemptRepository;
    private final WorkflowMetrics workflowMetrics;

    public WorkflowExecutionService(WorkflowRepository workflowRepository,
                                   WorkflowDagService workflowDagService,
                                   OutboxEventFactory outboxEventFactory,
                                   OutboxEventRepository outboxEventRepository,
                                   WorkflowExecutionRepository workflowExecutionRepository,
                                   SchedulerLockRepository schedulerLockRepository,
                                   TaskExecutionRepository taskExecutionRepository,
                                   TaskExecutionAttemptRepository taskExecutionAttemptRepository,
                                   WorkflowMetrics workflowMetrics) {
        this.workflowRepository = workflowRepository;
        this.workflowDagService = workflowDagService;
        this.outboxEventFactory = outboxEventFactory;
        this.outboxEventRepository = outboxEventRepository;
        this.workflowExecutionRepository = workflowExecutionRepository;
        this.schedulerLockRepository = schedulerLockRepository;
        this.taskExecutionRepository = taskExecutionRepository;
        this.taskExecutionAttemptRepository = taskExecutionAttemptRepository;
        this.workflowMetrics = workflowMetrics;
    }

    public WorkflowExecutionResponse start(UUID workflowId) {
        var workflow = workflowRepository.findByIdForUpdate(workflowId)
                .orElseThrow(() -> new WorkflowNotFoundException(
                        "Workflow " + workflowId + " was not found"));
        if (workflow.getStatus() != WorkflowStatus.ACTIVE) {
            throw new InvalidRequestException("Only active workflows can be executed");
        }
        workflowDagService.validateAndLoad(workflowId);
        WorkflowExecution execution = workflowExecutionRepository.saveAndFlush(new WorkflowExecution(workflow));
        outboxEventRepository.save(outboxEventFactory.workflowLifecycle(
                execution, WorkflowLifecycleType.QUEUED, null));
        return new WorkflowExecutionResponse(
                execution.getId(), workflowId, execution.getStatus(),
                execution.getStartedAt(), execution.getCompletedAt(), execution.getErrorDetails());
    }

    public WorkflowExecutionResponse get(UUID workflowId, UUID executionId) {
        WorkflowExecution execution = workflowExecutionRepository.findById(executionId)
                .filter(candidate -> candidate.getWorkflow().getId().equals(workflowId))
                .orElseThrow(() -> new WorkflowNotFoundException(
                        "Workflow execution " + executionId + " was not found"));
        return response(execution);
    }

    public WorkflowExecutionResponse cancel(UUID workflowId, UUID executionId) {
        schedulerLockRepository.lockGlobalScheduling();
        WorkflowExecution execution = workflowExecutionRepository.findByIdForUpdate(executionId)
                .filter(candidate -> candidate.getWorkflow().getId().equals(workflowId))
                .orElseThrow(() -> new WorkflowNotFoundException(
                        "Workflow execution " + executionId + " was not found"));
        if (execution.getStatus() == com.workflow.engine.control.enums.ExecutionStatus.CANCELLED) {
            return response(execution);
        }
        if (!execution.getStatus().isActive()) {
            throw new InvalidRequestException("Only queued or running workflow executions can be cancelled");
        }

        for (TaskExecution task : taskExecutionRepository.findAllByWorkflowExecutionIdForUpdate(executionId)) {
            if (!task.getStatus().isActive()) {
                continue;
            }
            if (task.getStatus() == TaskExecutionStatus.RUNNING) {
                var attempt = taskExecutionAttemptRepository
                        .findByTaskExecutionAndAttemptForUpdate(task.getId(), task.getAttemptCount())
                        .orElseThrow(() -> new IllegalStateException(
                                "Running task execution is missing its persisted attempt"));
                if (attempt.getStatus() != TaskAttemptStatus.RUNNING) {
                    throw new IllegalStateException("Running task execution has a non-running attempt");
                }
                attempt.complete(TaskAttemptStatus.CANCELLED, null, "Workflow execution was cancelled", false);
                workflowMetrics.recordTaskExecution(attempt.getStartedAt(), attempt.getCompletedAt());
            }
            task.transitionTo(TaskExecutionStatus.CANCELLED, null, "Workflow execution was cancelled");
            taskExecutionRepository.save(task);
        }

        execution.transitionTo(
                com.workflow.engine.control.enums.ExecutionStatus.CANCELLED, "Cancelled by request");
        workflowMetrics.recordWorkflowCompletion(execution.getStartedAt(), execution.getCompletedAt());
        workflowExecutionRepository.save(execution);
        outboxEventRepository.save(outboxEventFactory.workflowLifecycle(
                execution, WorkflowLifecycleType.CANCELLED, execution.getErrorDetails()));
        return response(execution);
    }

    private WorkflowExecutionResponse response(WorkflowExecution execution) {
        return new WorkflowExecutionResponse(
                execution.getId(), execution.getWorkflow().getId(), execution.getStatus(),
                execution.getStartedAt(), execution.getCompletedAt(), execution.getErrorDetails());
    }
}
