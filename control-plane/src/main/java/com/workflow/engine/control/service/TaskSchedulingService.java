package com.workflow.engine.control.service;

import com.workflow.engine.common.config.WorkflowProperties;
import com.workflow.engine.common.event.WorkflowLifecycleType;
import com.workflow.engine.control.dag.DependencyResolutionService;
import com.workflow.engine.control.dag.TaskReadiness;
import com.workflow.engine.control.dag.WorkflowGraph;
import com.workflow.engine.control.dto.SchedulingResult;
import com.workflow.engine.control.entity.TaskDefinition;
import com.workflow.engine.control.entity.TaskExecution;
import com.workflow.engine.control.entity.WorkflowExecution;
import com.workflow.engine.control.enums.ExecutionStatus;
import com.workflow.engine.control.enums.TaskExecutionStatus;
import com.workflow.engine.control.repository.OutboxEventRepository;
import com.workflow.engine.control.repository.SchedulerLockRepository;
import com.workflow.engine.control.repository.TaskDefinitionRepository;
import com.workflow.engine.control.repository.TaskExecutionRepository;
import com.workflow.engine.control.repository.WorkflowExecutionRepository;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

@Service
@Transactional
public class TaskSchedulingService {
    private static final List<ExecutionStatus> SCHEDULABLE_EXECUTION_STATUSES =
            List.of(ExecutionStatus.QUEUED, ExecutionStatus.RUNNING);
    private static final List<TaskExecutionStatus> CAPACITY_CONSUMING_STATUSES =
            List.of(TaskExecutionStatus.SCHEDULED, TaskExecutionStatus.RUNNING);
    private static final Comparator<TaskCandidate> PRIORITY_ORDER =
            Comparator.comparingInt((TaskCandidate candidate) ->
                            candidate.definition().getPriorityLevel().getSchedulingRank()).reversed()
                    .thenComparing(Comparator.comparingInt(
                            (TaskCandidate candidate) -> candidate.definition().getPriority()).reversed())
                    .thenComparing(candidate -> candidate.workflowExecution().getId())
                    .thenComparing(candidate -> candidate.definition().getId());

    private final SchedulerLockRepository schedulerLockRepository;
    private final WorkflowExecutionRepository workflowExecutionRepository;
    private final TaskDefinitionRepository taskDefinitionRepository;
    private final TaskExecutionRepository taskExecutionRepository;
    private final OutboxEventRepository outboxEventRepository;
    private final WorkflowDagService workflowDagService;
    private final OutboxEventFactory outboxEventFactory;
    private final WorkflowProperties workflowProperties;
    private final WorkflowMetrics workflowMetrics;

    public TaskSchedulingService(SchedulerLockRepository schedulerLockRepository,
                                 WorkflowExecutionRepository workflowExecutionRepository,
                                 TaskDefinitionRepository taskDefinitionRepository,
                                 TaskExecutionRepository taskExecutionRepository,
                                 OutboxEventRepository outboxEventRepository,
                                 WorkflowDagService workflowDagService,
                                 OutboxEventFactory outboxEventFactory,
                                 WorkflowProperties workflowProperties,
                                 WorkflowMetrics workflowMetrics) {
        this.schedulerLockRepository = schedulerLockRepository;
        this.workflowExecutionRepository = workflowExecutionRepository;
        this.taskDefinitionRepository = taskDefinitionRepository;
        this.taskExecutionRepository = taskExecutionRepository;
        this.outboxEventRepository = outboxEventRepository;
        this.workflowDagService = workflowDagService;
        this.outboxEventFactory = outboxEventFactory;
        this.workflowProperties = workflowProperties;
        this.workflowMetrics = workflowMetrics;
    }

    public SchedulingResult scheduleReadyTasks() {
        schedulerLockRepository.lockGlobalScheduling();
        List<WorkflowExecution> executions = workflowExecutionRepository
                .findAllByStatusIn(SCHEDULABLE_EXECUTION_STATUSES).stream()
                .sorted(Comparator.comparing(WorkflowExecution::getId))
                .toList();

        List<TaskCandidate> candidates = new ArrayList<>();
        int skipped = 0;
        for (WorkflowExecution execution : executions) {
            skipped += collectCandidates(execution, candidates);
        }

        candidates.sort(PRIORITY_ORDER);
        long activeTaskCount = taskExecutionRepository.countByStatusIn(CAPACITY_CONSUMING_STATUSES);
        int capacity = Math.max(0, workflowProperties.getScheduler().getMaxConcurrentTasks()
                - Math.toIntExact(Math.min(activeTaskCount, Integer.MAX_VALUE)));
        int scheduled = 0;
        int waitingForCapacity = 0;

        for (TaskCandidate candidate : candidates) {
            TaskExecution taskExecution = candidate.existingExecution() == null
                    ? new TaskExecution(candidate.workflowExecution(), candidate.definition())
                    : candidate.existingExecution();
            if (scheduled < capacity) {
                taskExecution.transitionTo(TaskExecutionStatus.SCHEDULED, null, null);
                taskExecution = taskExecutionRepository.saveAndFlush(taskExecution);
                if (candidate.workflowExecution().getStatus() == ExecutionStatus.QUEUED) {
                    candidate.workflowExecution().transitionTo(ExecutionStatus.RUNNING, null);
                    workflowExecutionRepository.save(candidate.workflowExecution());
                    outboxEventRepository.save(outboxEventFactory.workflowLifecycle(
                            candidate.workflowExecution(), WorkflowLifecycleType.STARTED, null));
                }
                outboxEventRepository.save(outboxEventFactory.taskRequest(taskExecution));
                scheduled++;
            } else {
                if (candidate.existingExecution() == null) {
                    taskExecutionRepository.save(taskExecution);
                }
                waitingForCapacity++;
            }
        }

        executions.forEach(this::completeExecutionIfFinished);
        workflowMetrics.recordScheduledTasks(scheduled);
        return new SchedulingResult(scheduled, waitingForCapacity, skipped);
    }

    private int collectCandidates(WorkflowExecution execution, List<TaskCandidate> candidates) {
        UUID workflowId = execution.getWorkflow().getId();
        List<TaskDefinition> definitions = taskDefinitionRepository.findAllByWorkflowId(workflowId);
        WorkflowGraph graph = workflowDagService.validateAndLoad(workflowId);
        List<TaskExecution> taskExecutions = taskExecutionRepository.findAllByWorkflowExecutionId(execution.getId());

        Map<UUID, TaskExecution> executionByTaskId = new HashMap<>();
        Map<UUID, TaskExecutionStatus> statusByTaskId = new HashMap<>();
        for (TaskExecution taskExecution : taskExecutions) {
            UUID taskId = taskExecution.getTaskDefinition().getId();
            executionByTaskId.put(taskId, taskExecution);
            statusByTaskId.put(taskId, taskExecution.getStatus());
        }
        Map<UUID, TaskDefinition> definitionById = new HashMap<>();
        definitions.forEach(definition -> definitionById.put(definition.getId(), definition));

        DependencyResolutionService resolver = new DependencyResolutionService(graph);
        Map<UUID, TaskReadiness> readinessByTask = resolver.evaluate(statusByTaskId);
        int skipped = 0;
        for (UUID taskId : graph.topologicalOrder()) {
            if (readinessByTask.get(taskId) == TaskReadiness.BLOCKED && !executionByTaskId.containsKey(taskId)) {
                TaskDefinition definition = definitionById.get(taskId);
                TaskExecution skippedExecution = new TaskExecution(execution, definition);
                skippedExecution.transitionTo(TaskExecutionStatus.SKIPPED, null,
                        "A prerequisite task failed, was skipped, or was cancelled");
                skippedExecution = taskExecutionRepository.save(skippedExecution);
                executionByTaskId.put(taskId, skippedExecution);
                statusByTaskId.put(taskId, TaskExecutionStatus.SKIPPED);
                skipped++;
            }
        }

        for (Map.Entry<UUID, TaskExecutionStatus> taskStatus : statusByTaskId.entrySet()) {
            if (taskStatus.getValue() == TaskExecutionStatus.RETRYING) {
                TaskExecution retryingExecution = executionByTaskId.get(taskStatus.getKey());
                if (retryingExecution.getNextAttemptAt() != null
                        && !retryingExecution.getNextAttemptAt().isAfter(java.time.Instant.now())) {
                    candidates.add(new TaskCandidate(execution,
                            definitionById.get(taskStatus.getKey()), retryingExecution));
                }
            }
        }
        for (UUID taskId : resolver.getImmediatelyExecutableTaskIds(statusByTaskId)) {
            TaskDefinition definition = definitionById.get(taskId);
            TaskExecution existing = executionByTaskId.get(taskId);
            if (existing == null || existing.getStatus() == TaskExecutionStatus.QUEUED) {
                candidates.add(new TaskCandidate(execution, definition, existing));
            }
        }
        return skipped;
    }

    private void completeExecutionIfFinished(WorkflowExecution execution) {
        long definitionCount = taskDefinitionRepository.countByWorkflowId(execution.getWorkflow().getId());
        List<TaskExecution> taskExecutions =
                taskExecutionRepository.findAllByWorkflowExecutionId(execution.getId());
        if (taskExecutions.size() != definitionCount
                || taskExecutions.stream().anyMatch(task -> task.getStatus().isActive())) {
            return;
        }
        boolean succeeded = taskExecutions.stream()
                .allMatch(task -> task.getStatus() == TaskExecutionStatus.SUCCEEDED);
        ExecutionStatus terminalStatus = succeeded ? ExecutionStatus.SUCCEEDED : ExecutionStatus.FAILED;
        if (execution.getStatus() == terminalStatus) {
            return;
        }
        execution.transitionTo(terminalStatus, succeeded ? null : "One or more tasks did not succeed");
        workflowMetrics.recordWorkflowCompletion(execution.getStartedAt(), execution.getCompletedAt());
        workflowExecutionRepository.save(execution);
        outboxEventRepository.save(outboxEventFactory.workflowLifecycle(
                execution,
                succeeded ? WorkflowLifecycleType.SUCCEEDED : WorkflowLifecycleType.FAILED,
                execution.getErrorDetails()));
    }

    private record TaskCandidate(
            WorkflowExecution workflowExecution,
            TaskDefinition definition,
            TaskExecution existingExecution) {
    }
}
