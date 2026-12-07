package com.workflow.engine.control.service;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.workflow.engine.common.event.TaskExecutionResultEvent;
import com.workflow.engine.common.event.TaskResultStatus;
import com.workflow.engine.common.event.WorkflowLifecycleType;
import com.workflow.engine.control.entity.ProcessedEvent;
import com.workflow.engine.control.entity.TaskExecution;
import com.workflow.engine.control.entity.TaskExecutionAttempt;
import com.workflow.engine.control.entity.WorkflowExecution;
import com.workflow.engine.control.enums.ExecutionStatus;
import com.workflow.engine.control.enums.TaskAttemptStatus;
import com.workflow.engine.control.enums.TaskExecutionStatus;
import com.workflow.engine.control.exception.InvalidTaskResultException;
import com.workflow.engine.control.repository.OutboxEventRepository;
import com.workflow.engine.control.repository.ProcessedEventRepository;
import com.workflow.engine.control.repository.SchedulerLockRepository;
import com.workflow.engine.control.repository.TaskDefinitionRepository;
import com.workflow.engine.control.repository.TaskExecutionRepository;
import com.workflow.engine.control.repository.TaskExecutionAttemptRepository;
import com.workflow.engine.control.repository.WorkflowExecutionRepository;
import java.util.List;
import java.util.UUID;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

@Service
public class TaskExecutionResultProcessor {
    private final SchedulerLockRepository schedulerLockRepository;
    private final ProcessedEventRepository processedEventRepository;
    private final TaskExecutionRepository taskExecutionRepository;
    private final TaskExecutionAttemptRepository taskExecutionAttemptRepository;
    private final TaskDefinitionRepository taskDefinitionRepository;
    private final WorkflowExecutionRepository workflowExecutionRepository;
    private final OutboxEventRepository outboxEventRepository;
    private final OutboxEventFactory outboxEventFactory;
    private final ObjectMapper objectMapper;
    private final RetryPolicy retryPolicy;
    private final WorkflowMetrics workflowMetrics;

    public TaskExecutionResultProcessor(SchedulerLockRepository schedulerLockRepository,
                                        ProcessedEventRepository processedEventRepository,
                                        TaskExecutionRepository taskExecutionRepository,
                                        TaskExecutionAttemptRepository taskExecutionAttemptRepository,
                                        TaskDefinitionRepository taskDefinitionRepository,
                                        WorkflowExecutionRepository workflowExecutionRepository,
                                        OutboxEventRepository outboxEventRepository,
                                        OutboxEventFactory outboxEventFactory,
                                        ObjectMapper objectMapper,
                                        RetryPolicy retryPolicy,
                                        WorkflowMetrics workflowMetrics) {
        this.schedulerLockRepository = schedulerLockRepository;
        this.processedEventRepository = processedEventRepository;
        this.taskExecutionRepository = taskExecutionRepository;
        this.taskExecutionAttemptRepository = taskExecutionAttemptRepository;
        this.taskDefinitionRepository = taskDefinitionRepository;
        this.workflowExecutionRepository = workflowExecutionRepository;
        this.outboxEventRepository = outboxEventRepository;
        this.outboxEventFactory = outboxEventFactory;
        this.objectMapper = objectMapper;
        this.retryPolicy = retryPolicy;
        this.workflowMetrics = workflowMetrics;
    }

    @Transactional
    public void process(TaskExecutionResultEvent event) {
        validate(event);
        schedulerLockRepository.lockGlobalScheduling();
        if (processedEventRepository.existsById(event.eventId())) {
            return;
        }
        processedEventRepository.saveAndFlush(new ProcessedEvent(event.eventId()));

        TaskExecution taskExecution = taskExecutionRepository.findByIdForUpdate(event.taskExecutionId())
                .orElseThrow(() -> new InvalidTaskResultException(
                        "Result references an unknown task execution: " + event.taskExecutionId()));
        if (isTerminal(taskExecution.getStatus())) {
            return;
        }
        TaskExecutionAttempt attempt = taskExecutionAttemptRepository
                .findByTaskExecutionAndAttemptForUpdate(taskExecution.getId(), event.attempt())
                .orElseThrow(() -> new InvalidTaskResultException(
                        "Result references an unknown task execution attempt"));
        if (!advanceAttempt(taskExecution, attempt, event)) {
            return;
        }
        applyResult(taskExecution, attempt, event);
        if (event.status() != TaskResultStatus.RUNNING) {
            workflowMetrics.recordTaskExecution(attempt.getStartedAt(), attempt.getCompletedAt());
        }
        taskExecutionAttemptRepository.save(attempt);
        taskExecutionRepository.save(taskExecution);
        completeWorkflowIfFinished(taskExecution.getWorkflowExecution());
    }

    private void validate(TaskExecutionResultEvent event) {
        if (event == null || event.eventId() == null || event.taskExecutionId() == null
                || event.status() == null || event.attempt() < 1
                || event.workerIdentifier() == null || event.workerIdentifier().isBlank()
                || event.leaseToken() == null) {
            throw new InvalidTaskResultException("Task result event is missing required fields");
        }
    }

    private boolean advanceAttempt(TaskExecution taskExecution,
                                   TaskExecutionAttempt attempt,
                                   TaskExecutionResultEvent event) {
        TaskExecutionStatus currentStatus = taskExecution.getStatus();
        int currentAttempt = taskExecution.getAttemptCount();
        if (event.attempt() < currentAttempt) {
            return false;
        }
        if (event.attempt() > currentAttempt) {
            throw new InvalidTaskResultException("Task result attempt does not match the claimed attempt");
        }
        return currentStatus == TaskExecutionStatus.RUNNING
                && event.workerIdentifier().equals(taskExecution.getWorkerIdentifier())
                && event.leaseToken().equals(taskExecution.getLeaseToken())
                && event.workerIdentifier().equals(attempt.getWorkerIdentifier())
                && event.leaseToken().equals(attempt.getLeaseToken())
                && attempt.getStatus() == TaskAttemptStatus.RUNNING;
    }

    private void applyResult(TaskExecution taskExecution,
                             TaskExecutionAttempt attempt,
                             TaskExecutionResultEvent event) {
        String resultDetails = serializeResult(event);
        taskExecution.setResultDetails(resultDetails);
        switch (event.status()) {
            case RUNNING -> {
                if (taskExecution.getStatus() != TaskExecutionStatus.RUNNING) {
                    throw new InvalidTaskResultException("Task start result arrived in an invalid state");
                }
            }
            case SUCCEEDED -> {
                attempt.complete(TaskAttemptStatus.SUCCEEDED, resultDetails, null);
                taskExecution.transitionTo(TaskExecutionStatus.SUCCEEDED, event.workerIdentifier(), null);
            }
            case FAILED -> {
                attempt.complete(TaskAttemptStatus.FAILED, resultDetails, event.errorDetails(), event.isRetryable());
                if (retryAvailable(taskExecution) && event.isRetryable()) {
                    taskExecution.scheduleRetry(
                            java.time.Instant.now().plus(retryPolicy.delayAfterAttempt(taskExecution.getAttemptCount())),
                            event.errorDetails());
                } else {
                    taskExecution.transitionTo(TaskExecutionStatus.FAILED, event.workerIdentifier(),
                            event.errorDetails());
                }
            }
            case TIMED_OUT -> {
                attempt.complete(TaskAttemptStatus.TIMED_OUT, resultDetails,
                        event.errorDetails(), event.isRetryable());
                if (retryAvailable(taskExecution) && event.isRetryable()) {
                    taskExecution.scheduleRetry(
                            java.time.Instant.now().plus(retryPolicy.delayAfterAttempt(taskExecution.getAttemptCount())),
                            event.errorDetails());
                } else {
                    taskExecution.transitionTo(TaskExecutionStatus.TIMED_OUT, event.workerIdentifier(),
                            event.errorDetails());
                }
            }
            case CANCELLED -> {
                attempt.complete(TaskAttemptStatus.CANCELLED, resultDetails, event.errorDetails(), false);
                taskExecution.transitionTo(
                        TaskExecutionStatus.CANCELLED, event.workerIdentifier(), event.errorDetails());
            }
        }
    }

    private boolean retryAvailable(TaskExecution taskExecution) {
        return retryPolicy.permitsRetry(taskExecution.getAttemptCount(),
                taskExecution.getTaskDefinition().getMaxRetryAttempts());
    }

    private String serializeResult(TaskExecutionResultEvent event) {
        if (event.result() == null) {
            return null;
        }
        try {
            return objectMapper.writeValueAsString(event.result());
        } catch (JsonProcessingException exception) {
            throw new InvalidTaskResultException("Task result could not be serialized");
        }
    }

    private void completeWorkflowIfFinished(WorkflowExecution execution) {
        UUID workflowId = execution.getWorkflow().getId();
        long definitionCount = taskDefinitionRepository.countByWorkflowId(workflowId);
        List<TaskExecution> taskExecutions = taskExecutionRepository
                .findAllByWorkflowExecutionId(execution.getId());
        if (taskExecutions.size() != definitionCount
                || taskExecutions.stream().anyMatch(task -> task.getStatus().isActive())) {
            return;
        }
        boolean succeeded = taskExecutions.stream()
                .allMatch(task -> task.getStatus() == TaskExecutionStatus.SUCCEEDED);
        ExecutionStatus terminalStatus = succeeded ? ExecutionStatus.SUCCEEDED : ExecutionStatus.FAILED;
        if (execution.getStatus() == terminalStatus || isTerminal(execution.getStatus())) {
            return;
        }
        execution.transitionTo(terminalStatus,
                succeeded ? null : "One or more tasks did not succeed");
        workflowMetrics.recordWorkflowCompletion(execution.getStartedAt(), execution.getCompletedAt());
        workflowExecutionRepository.save(execution);
        outboxEventRepository.save(outboxEventFactory.workflowLifecycle(
                execution,
                succeeded ? WorkflowLifecycleType.SUCCEEDED : WorkflowLifecycleType.FAILED,
                execution.getErrorDetails()));
    }

    private boolean isTerminal(TaskExecutionStatus status) {
        return status == TaskExecutionStatus.SUCCEEDED || status == TaskExecutionStatus.FAILED
                || status == TaskExecutionStatus.TIMED_OUT || status == TaskExecutionStatus.SKIPPED
                || status == TaskExecutionStatus.CANCELLED;
    }

    private boolean isTerminal(ExecutionStatus status) {
        return status == ExecutionStatus.SUCCEEDED || status == ExecutionStatus.FAILED
                || status == ExecutionStatus.CANCELLED;
    }
}
