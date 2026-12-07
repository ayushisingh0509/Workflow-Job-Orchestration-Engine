package com.workflow.engine.control.dag;

import java.util.ArrayList;
import java.util.Collections;
import java.util.Collection;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;

public final class WorkflowGraph {
    private final List<UUID> topologicalOrder;
    private final List<DependencyEdge> dependencies;
    private final Map<UUID, List<UUID>> prerequisitesByTask;
    private final Map<UUID, List<UUID>> dependentsByTask;

    private WorkflowGraph(List<UUID> topologicalOrder,
                          List<DependencyEdge> dependencies,
                          Map<UUID, List<UUID>> prerequisitesByTask,
                          Map<UUID, List<UUID>> dependentsByTask) {
        this.topologicalOrder = List.copyOf(topologicalOrder);
        this.dependencies = List.copyOf(dependencies);
        this.prerequisitesByTask = immutableLists(prerequisitesByTask);
        this.dependentsByTask = immutableLists(dependentsByTask);
    }

    public static WorkflowGraph create(Collection<UUID> taskIds, Collection<DependencyEdge> dependencies) {
        return new KahnDagValidator().validateAndBuild(taskIds, dependencies);
    }

    static WorkflowGraph validated(List<UUID> topologicalOrder,
                                   List<DependencyEdge> dependencies,
                                   Map<UUID, List<UUID>> prerequisitesByTask,
                                   Map<UUID, List<UUID>> dependentsByTask) {
        return new WorkflowGraph(topologicalOrder, dependencies, prerequisitesByTask, dependentsByTask);
    }

    public List<UUID> taskIds() {
        return topologicalOrder;
    }

    public boolean containsTask(UUID taskId) {
        return prerequisitesByTask.containsKey(taskId);
    }

    public List<UUID> topologicalOrder() {
        return topologicalOrder;
    }

    public List<DependencyEdge> dependencies() {
        return dependencies;
    }

    public List<UUID> prerequisitesOf(UUID taskId) {
        return requireTask(taskId, prerequisitesByTask);
    }

    public List<UUID> dependentsOf(UUID taskId) {
        return requireTask(taskId, dependentsByTask);
    }

    private List<UUID> requireTask(UUID taskId, Map<UUID, List<UUID>> adjacency) {
        List<UUID> adjacent = adjacency.get(taskId);
        if (adjacent == null) {
            throw new InvalidWorkflowGraphException("Unknown task in workflow graph: " + taskId);
        }
        return adjacent;
    }

    private static Map<UUID, List<UUID>> immutableLists(Map<UUID, List<UUID>> source) {
        Map<UUID, List<UUID>> copy = new LinkedHashMap<>();
        source.forEach((taskId, adjacent) -> copy.put(taskId, List.copyOf(new ArrayList<>(adjacent))));
        return Collections.unmodifiableMap(copy);
    }
}
