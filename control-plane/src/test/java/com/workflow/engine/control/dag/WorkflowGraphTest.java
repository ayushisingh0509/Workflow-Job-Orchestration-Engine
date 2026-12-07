package com.workflow.engine.control.dag;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.workflow.engine.control.enums.TaskExecutionStatus;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import org.junit.jupiter.api.Test;

class WorkflowGraphTest {
    @Test
    void sortsLinearWorkflow() {
        UUID a = task(1);
        UUID b = task(2);
        UUID c = task(3);

        WorkflowGraph graph = graph(List.of(c, b, a), List.of(edge(a, b), edge(b, c)));

        assertEquals(List.of(a, b, c), graph.topologicalOrder());
        assertEquals(List.of(b), graph.dependentsOf(a));
        assertEquals(List.of(b), graph.prerequisitesOf(c));
    }

    @Test
    void returnsIndependentBranchesAsConcurrentTasksInDeterministicOrder() {
        UUID a = task(1);
        UUID b = task(2);
        UUID c = task(3);
        UUID d = task(4);
        WorkflowGraph graph = graph(List.of(d, c, b, a), List.of(edge(a, c), edge(b, d)));
        DependencyResolutionService resolver = new DependencyResolutionService(graph);

        assertEquals(List.of(a, b), resolver.getImmediatelyExecutableTaskIds(Map.of()));
        assertEquals(List.of(c, d), resolver.getImmediatelyExecutableTaskIds(
                Map.of(a, TaskExecutionStatus.SUCCEEDED, b, TaskExecutionStatus.SUCCEEDED)));
    }

    @Test
    void sortsDiamondDependencyGraphDeterministically() {
        UUID a = task(1);
        UUID b = task(2);
        UUID c = task(3);
        UUID d = task(4);

        WorkflowGraph graph = graph(List.of(d, c, b, a),
                List.of(edge(c, d), edge(a, c), edge(b, d), edge(a, b)));

        assertEquals(List.of(a, b, c, d), graph.topologicalOrder());
    }

    @Test
    void rejectsDependencyToMissingTask() {
        assertThrows(InvalidWorkflowGraphException.class,
                () -> graph(List.of(task(1)), List.of(edge(task(1), task(2)))));
    }

    @Test
    void rejectsSelfDependency() {
        UUID a = task(1);

        assertThrows(InvalidWorkflowGraphException.class,
                () -> graph(List.of(a), List.of(edge(a, a))));
    }

    @Test
    void detectsDirectCycle() {
        UUID a = task(1);
        UUID b = task(2);

        assertThrows(InvalidWorkflowGraphException.class,
                () -> graph(List.of(a, b), List.of(edge(a, b), edge(b, a))));
    }

    @Test
    void detectsIndirectCycle() {
        UUID a = task(1);
        UUID b = task(2);
        UUID c = task(3);

        assertThrows(InvalidWorkflowGraphException.class,
                () -> graph(List.of(a, b, c), List.of(edge(a, b), edge(b, c), edge(c, a))));
    }

    @Test
    void acceptsEmptyWorkflow() {
        WorkflowGraph graph = graph(List.of(), List.of());

        assertTrue(graph.taskIds().isEmpty());
        assertTrue(graph.dependencies().isEmpty());
        assertTrue(new DependencyResolutionService(graph)
                .getImmediatelyExecutableTaskIds(Map.of()).isEmpty());
    }

    @Test
    void validatesAndSortsLargeGraph() {
        int nodeCount = 10_000;
        List<UUID> nodes = new ArrayList<>(nodeCount);
        List<DependencyEdge> dependencies = new ArrayList<>(nodeCount - 1);
        for (int i = 0; i < nodeCount; i++) {
            nodes.add(task(i));
            if (i > 0) {
                dependencies.add(edge(task(i - 1), task(i)));
            }
        }

        WorkflowGraph graph = graph(nodes, dependencies);

        assertEquals(nodeCount, graph.topologicalOrder().size());
        assertEquals(nodes, graph.topologicalOrder());
    }

    @Test
    void makesTasksReadyOnlyAfterAllDependenciesSucceedAndOnlyOnce() {
        UUID root = task(1);
        UUID secondRoot = task(2);
        UUID dependent = task(3);
        WorkflowGraph graph = graph(List.of(root, secondRoot, dependent),
                List.of(edge(root, dependent), edge(secondRoot, dependent)));
        DependencyResolutionService resolver = new DependencyResolutionService(graph);

        assertEquals(TaskReadiness.READY, resolver.evaluate(Map.of()).get(root));
        assertEquals(TaskReadiness.WAITING, resolver.evaluate(Map.of()).get(dependent));
        assertEquals(List.of(root, secondRoot), resolver.getImmediatelyExecutableTaskIds(Map.of()));
        assertEquals(List.of(), resolver.getImmediatelyExecutableTaskIds(Map.of()));
        assertEquals(TaskReadiness.CLAIMED, resolver.evaluate(Map.of()).get(root));

        assertEquals(List.of(dependent), resolver.getImmediatelyExecutableTaskIds(
                Map.of(root, TaskExecutionStatus.SUCCEEDED,
                        secondRoot, TaskExecutionStatus.SUCCEEDED)));
    }

    @Test
    void failedOrSkippedDependenciesBlockAllDownstreamTasks() {
        UUID root = task(1);
        UUID child = task(2);
        UUID grandchild = task(3);
        WorkflowGraph graph = graph(List.of(root, child, grandchild),
                List.of(edge(root, child), edge(child, grandchild)));
        DependencyResolutionService resolver = new DependencyResolutionService(graph);

        Map<UUID, TaskReadiness> failed = resolver.evaluate(Map.of(root, TaskExecutionStatus.FAILED));
        assertEquals(TaskReadiness.BLOCKED, failed.get(root));
        assertEquals(TaskReadiness.BLOCKED, failed.get(child));
        assertEquals(TaskReadiness.BLOCKED, failed.get(grandchild));
        assertTrue(resolver.getImmediatelyExecutableTaskIds(
                Map.of(root, TaskExecutionStatus.FAILED)).isEmpty());

        Map<UUID, TaskReadiness> skipped = new DependencyResolutionService(graph)
                .evaluate(Map.of(root, TaskExecutionStatus.SKIPPED));
        assertEquals(TaskReadiness.BLOCKED, skipped.get(child));
        assertEquals(TaskReadiness.BLOCKED, skipped.get(grandchild));
        assertFalse(skipped.containsValue(TaskReadiness.READY));

        Map<UUID, TaskReadiness> timedOut = new DependencyResolutionService(graph)
                .evaluate(Map.of(root, TaskExecutionStatus.TIMED_OUT));
        assertEquals(TaskReadiness.BLOCKED, timedOut.get(child));
        assertEquals(TaskReadiness.BLOCKED, timedOut.get(grandchild));
    }

    @Test
    void rejectsExecutionStatusesForUnknownTasks() {
        DependencyResolutionService resolver = new DependencyResolutionService(graph(List.of(task(1)), List.of()));

        assertThrows(InvalidWorkflowGraphException.class,
                () -> resolver.evaluate(Map.of(task(2), TaskExecutionStatus.SUCCEEDED)));
    }

    private WorkflowGraph graph(List<UUID> tasks, List<DependencyEdge> dependencies) {
        return WorkflowGraph.create(tasks, dependencies);
    }

    private DependencyEdge edge(UUID prerequisite, UUID dependent) {
        return new DependencyEdge(prerequisite, dependent);
    }

    private UUID task(long id) {
        return new UUID(0, id);
    }
}
