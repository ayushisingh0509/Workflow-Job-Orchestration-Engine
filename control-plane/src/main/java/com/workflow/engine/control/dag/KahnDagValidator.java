package com.workflow.engine.control.dag;

import java.util.ArrayList;
import java.util.Collection;
import java.util.Comparator;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.PriorityQueue;
import java.util.Set;
import java.util.UUID;
import org.springframework.stereotype.Component;

@Component
public class KahnDagValidator implements DagValidator {

    @Override
    public WorkflowGraph validateAndBuild(Collection<UUID> taskIds, Collection<DependencyEdge> dependencies) {
        if (taskIds == null || dependencies == null) {
            throw new InvalidWorkflowGraphException("Tasks and dependencies must not be null");
        }

        List<UUID> orderedTaskIds = new ArrayList<>(taskIds);
        if (orderedTaskIds.stream().anyMatch(Objects::isNull)) {
            throw new InvalidWorkflowGraphException("Task identifiers must not be null");
        }
        orderedTaskIds.sort(Comparator.naturalOrder());
        Set<UUID> taskIdSet = new HashSet<>(orderedTaskIds);
        if (taskIdSet.size() != orderedTaskIds.size()) {
            throw new InvalidWorkflowGraphException("Workflow contains duplicate task identifiers");
        }

        Map<UUID, Integer> inDegree = new LinkedHashMap<>();
        Map<UUID, List<UUID>> dependents = new LinkedHashMap<>();
        Map<UUID, List<UUID>> prerequisites = new LinkedHashMap<>();
        orderedTaskIds.forEach(taskId -> {
            inDegree.put(taskId, 0);
            dependents.put(taskId, new ArrayList<>());
            prerequisites.put(taskId, new ArrayList<>());
        });

        Set<DependencyEdge> uniqueEdges = new HashSet<>();
        for (DependencyEdge edge : dependencies) {
            if (edge == null || edge.prerequisiteTaskId() == null || edge.dependentTaskId() == null) {
                throw new InvalidWorkflowGraphException("Dependency endpoints must not be null");
            }
            UUID prerequisite = edge.prerequisiteTaskId();
            UUID dependent = edge.dependentTaskId();
            if (!taskIdSet.contains(prerequisite) || !taskIdSet.contains(dependent)) {
                throw new InvalidWorkflowGraphException(
                        "Dependency references a task that does not exist in this workflow");
            }
            if (prerequisite.equals(dependent)) {
                throw new InvalidWorkflowGraphException("A task cannot depend on itself: " + prerequisite);
            }
            if (!uniqueEdges.add(edge)) {
                throw new InvalidWorkflowGraphException(
                        "Workflow contains a duplicate dependency: " + prerequisite + " -> " + dependent);
            }

            dependents.get(prerequisite).add(dependent);
            prerequisites.get(dependent).add(prerequisite);
            inDegree.compute(dependent, (ignored, degree) -> degree + 1);
        }

        dependents.values().forEach(adjacent -> adjacent.sort(Comparator.naturalOrder()));
        prerequisites.values().forEach(adjacent -> adjacent.sort(Comparator.naturalOrder()));
        List<DependencyEdge> orderedEdges = uniqueEdges.stream()
                .sorted(Comparator.comparing(DependencyEdge::prerequisiteTaskId)
                        .thenComparing(DependencyEdge::dependentTaskId))
                .toList();

        PriorityQueue<UUID> ready = new PriorityQueue<>();
        inDegree.forEach((taskId, degree) -> {
            if (degree == 0) {
                ready.add(taskId);
            }
        });

        List<UUID> topologicalOrder = new ArrayList<>(orderedTaskIds.size());
        while (!ready.isEmpty()) {
            UUID taskId = ready.remove();
            topologicalOrder.add(taskId);
            for (UUID dependent : dependents.get(taskId)) {
                int remainingDependencies = inDegree.compute(dependent,
                        (ignored, degree) -> degree - 1);
                if (remainingDependencies == 0) {
                    ready.add(dependent);
                }
            }
        }

        if (topologicalOrder.size() != orderedTaskIds.size()) {
            throw new InvalidWorkflowGraphException("Workflow dependencies contain a cycle");
        }
        return WorkflowGraph.validated(topologicalOrder, orderedEdges, prerequisites, dependents);
    }
}
