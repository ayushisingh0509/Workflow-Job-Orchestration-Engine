package com.workflow.engine.control.dag;

import com.workflow.engine.control.enums.TaskExecutionStatus;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.UUID;

public final class DependencyResolutionService implements DependencyResolver {
    private final WorkflowGraph graph;
    private final Set<UUID> claimedTaskIds = new HashSet<>();

    public DependencyResolutionService(WorkflowGraph graph) {
        this.graph = Objects.requireNonNull(graph, "graph must not be null");
    }

    @Override
    public synchronized Map<UUID, TaskReadiness> evaluate(
            Map<UUID, TaskExecutionStatus> executionStatuses) {
        Map<UUID, TaskReadiness> evaluated = evaluateInternal(normalizeStatuses(executionStatuses));
        Map<UUID, TaskReadiness> ordered = new LinkedHashMap<>();
        graph.topologicalOrder().forEach(taskId -> ordered.put(taskId, evaluated.get(taskId)));
        return Collections.unmodifiableMap(ordered);
    }

    @Override
    public synchronized List<UUID> getImmediatelyExecutableTaskIds(
            Map<UUID, TaskExecutionStatus> executionStatuses) {
        Map<UUID, TaskExecutionStatus> statuses = normalizeStatuses(executionStatuses);
        Map<UUID, TaskReadiness> readinessByTask = evaluateInternal(statuses);
        List<UUID> claimed = new ArrayList<>();
        for (UUID taskId : graph.topologicalOrder()) {
            if (readinessByTask.get(taskId) == TaskReadiness.READY && claimedTaskIds.add(taskId)) {
                claimed.add(taskId);
            }
        }
        return List.copyOf(claimed);
    }

    private Map<UUID, TaskExecutionStatus> normalizeStatuses(
            Map<UUID, TaskExecutionStatus> executionStatuses) {
        Objects.requireNonNull(executionStatuses, "executionStatuses must not be null");
        Map<UUID, TaskExecutionStatus> statuses = new HashMap<>();
        executionStatuses.forEach((taskId, status) -> {
            if (taskId == null || status == null) {
                throw new InvalidWorkflowGraphException("Task identifiers and execution statuses must not be null");
            }
            if (!graph.containsTask(taskId)) {
                throw new InvalidWorkflowGraphException("Execution status references unknown task: " + taskId);
            }
            statuses.put(taskId, status);
        });
        return statuses;
    }

    private Map<UUID, TaskReadiness> evaluateInternal(Map<UUID, TaskExecutionStatus> statuses) {
        Map<UUID, TaskReadiness> readinessByTask = new HashMap<>();
        for (UUID taskId : graph.topologicalOrder()) {
            TaskExecutionStatus status = statuses.getOrDefault(taskId, TaskExecutionStatus.QUEUED);
            TaskReadiness readiness = readinessFor(taskId, status, statuses, readinessByTask);
            readinessByTask.put(taskId, readiness);
        }
        return readinessByTask;
    }

    private TaskReadiness readinessFor(UUID taskId,
                                       TaskExecutionStatus status,
                                       Map<UUID, TaskExecutionStatus> statuses,
                                       Map<UUID, TaskReadiness> readinessByTask) {
        if (status == TaskExecutionStatus.SUCCEEDED) {
            return TaskReadiness.COMPLETED;
        }
        if (status == TaskExecutionStatus.FAILED || status == TaskExecutionStatus.TIMED_OUT
                || status == TaskExecutionStatus.SKIPPED || status == TaskExecutionStatus.CANCELLED) {
            return TaskReadiness.BLOCKED;
        }
        if (status == TaskExecutionStatus.SCHEDULED || status == TaskExecutionStatus.RUNNING
                || status == TaskExecutionStatus.RETRYING) {
            return TaskReadiness.IN_PROGRESS;
        }
        if (claimedTaskIds.contains(taskId)) {
            return TaskReadiness.CLAIMED;
        }

        boolean waitingOnDependency = false;
        for (UUID prerequisite : graph.prerequisitesOf(taskId)) {
            if (readinessByTask.get(prerequisite) == TaskReadiness.BLOCKED) {
                return TaskReadiness.BLOCKED;
            }
            if (statuses.getOrDefault(prerequisite, TaskExecutionStatus.QUEUED)
                    != TaskExecutionStatus.SUCCEEDED) {
                waitingOnDependency = true;
            }
        }
        return waitingOnDependency ? TaskReadiness.WAITING : TaskReadiness.READY;
    }
}
