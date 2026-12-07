package com.workflow.engine.control.service;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.mockito.Mockito.when;
import static org.mockito.ArgumentMatchers.anyCollection;

import com.workflow.engine.control.enums.ExecutionStatus;
import com.workflow.engine.control.enums.TaskExecutionStatus;
import com.workflow.engine.control.enums.WorkerHealthStatus;
import com.workflow.engine.control.repository.TaskExecutionAttemptRepository;
import com.workflow.engine.control.repository.TaskExecutionRepository;
import com.workflow.engine.control.repository.WorkerInstanceRepository;
import com.workflow.engine.control.repository.WorkflowExecutionRepository;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import java.time.Instant;
import org.junit.jupiter.api.Test;
import org.mockito.Mockito;

class WorkflowMetricsTest {
    @Test
    void refreshesPersistedStateMetricsAndRecordsDurations() {
        WorkerInstanceRepository workerRepository = Mockito.mock(WorkerInstanceRepository.class);
        TaskExecutionRepository taskRepository = Mockito.mock(TaskExecutionRepository.class);
        WorkflowExecutionRepository workflowRepository = Mockito.mock(WorkflowExecutionRepository.class);
        TaskExecutionAttemptRepository attemptRepository = Mockito.mock(TaskExecutionAttemptRepository.class);
        SimpleMeterRegistry registry = new SimpleMeterRegistry();
        when(workerRepository.countByStatus(WorkerHealthStatus.ACTIVE)).thenReturn(2L);
        when(taskRepository.countByStatusIn(anyCollection())).thenReturn(5L);
        when(taskRepository.countByStatus(TaskExecutionStatus.RUNNING)).thenReturn(3L);
        when(workflowRepository.countByStatus(ExecutionStatus.SUCCEEDED)).thenReturn(7L);
        when(workflowRepository.countByStatus(ExecutionStatus.FAILED)).thenReturn(1L);
        when(attemptRepository.countByAttemptNumberGreaterThan(1)).thenReturn(4L);
        WorkflowMetrics metrics = new WorkflowMetrics(
                workerRepository, taskRepository, workflowRepository, attemptRepository, registry);

        metrics.refresh();
        metrics.recordScheduledTasks(2);
        metrics.recordTaskQueueWait(Instant.EPOCH, Instant.EPOCH.plusSeconds(2));
        metrics.recordTaskExecution(Instant.EPOCH, Instant.EPOCH.plusSeconds(3));
        metrics.recordWorkflowCompletion(Instant.EPOCH, Instant.EPOCH.plusSeconds(4));

        assertEquals(2, registry.get("workflow.workers.active").gauge().value());
        assertEquals(5, registry.get("workflow.tasks.pending").gauge().value());
        assertEquals(3, registry.get("workflow.tasks.running").gauge().value());
        assertEquals(7, registry.get("workflow.executions.successful").gauge().value());
        assertEquals(1, registry.get("workflow.executions.failed").gauge().value());
        assertEquals(4, registry.get("workflow.tasks.retry.attempts").gauge().value());
        assertEquals(2, registry.get("workflow.tasks.scheduled").counter().count());
        assertEquals(2, registry.get("workflow.task.queue.wait").timer().totalTime(
                java.util.concurrent.TimeUnit.SECONDS));
        assertEquals(3, registry.get("workflow.task.attempt.duration").timer().totalTime(
                java.util.concurrent.TimeUnit.SECONDS));
        assertEquals(4, registry.get("workflow.execution.completion.duration").timer().totalTime(
                java.util.concurrent.TimeUnit.SECONDS));
    }
}
