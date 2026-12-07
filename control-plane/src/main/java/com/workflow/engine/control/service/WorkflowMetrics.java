package com.workflow.engine.control.service;

import com.workflow.engine.control.enums.ExecutionStatus;
import com.workflow.engine.control.enums.TaskExecutionStatus;
import com.workflow.engine.control.enums.WorkerHealthStatus;
import com.workflow.engine.control.repository.TaskExecutionAttemptRepository;
import com.workflow.engine.control.repository.TaskExecutionRepository;
import com.workflow.engine.control.repository.WorkerInstanceRepository;
import com.workflow.engine.control.repository.WorkflowExecutionRepository;
import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.Gauge;
import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.Timer;
import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.concurrent.atomic.AtomicLong;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;

@Component
public class WorkflowMetrics {
    private final WorkerInstanceRepository workerInstanceRepository;
    private final TaskExecutionRepository taskExecutionRepository;
    private final WorkflowExecutionRepository workflowExecutionRepository;
    private final TaskExecutionAttemptRepository taskExecutionAttemptRepository;
    private final AtomicLong activeWorkers = new AtomicLong();
    private final AtomicLong pendingTasks = new AtomicLong();
    private final AtomicLong runningTasks = new AtomicLong();
    private final AtomicLong successfulExecutions = new AtomicLong();
    private final AtomicLong failedExecutions = new AtomicLong();
    private final AtomicLong retryAttempts = new AtomicLong();
    private final Counter scheduledTasks;
    private final Timer taskExecutionDuration;
    private final Timer taskQueueWait;
    private final Timer workflowCompletionDuration;

    public WorkflowMetrics(WorkerInstanceRepository workerInstanceRepository,
                           TaskExecutionRepository taskExecutionRepository,
                           WorkflowExecutionRepository workflowExecutionRepository,
                           TaskExecutionAttemptRepository taskExecutionAttemptRepository,
                           MeterRegistry meterRegistry) {
        this.workerInstanceRepository = workerInstanceRepository;
        this.taskExecutionRepository = taskExecutionRepository;
        this.workflowExecutionRepository = workflowExecutionRepository;
        this.taskExecutionAttemptRepository = taskExecutionAttemptRepository;
        Gauge.builder("workflow.workers.active", activeWorkers, AtomicLong::get)
                .description("Workers whose last heartbeat is within the configured health timeout")
                .register(meterRegistry);
        Gauge.builder("workflow.tasks.pending", pendingTasks, AtomicLong::get)
                .description("Tasks queued, scheduled, or waiting for their retry time")
                .register(meterRegistry);
        Gauge.builder("workflow.tasks.running", runningTasks, AtomicLong::get)
                .description("Tasks currently owned by a worker")
                .register(meterRegistry);
        Gauge.builder("workflow.executions.successful", successfulExecutions, AtomicLong::get)
                .description("Persisted successful workflow executions")
                .register(meterRegistry);
        Gauge.builder("workflow.executions.failed", failedExecutions, AtomicLong::get)
                .description("Persisted failed workflow executions")
                .register(meterRegistry);
        Gauge.builder("workflow.tasks.retry.attempts", retryAttempts, AtomicLong::get)
                .description("Persisted task attempts beyond the first attempt")
                .register(meterRegistry);
        scheduledTasks = Counter.builder("workflow.tasks.scheduled")
                .description("Task execution requests committed to the outbox")
                .register(meterRegistry);
        taskExecutionDuration = Timer.builder("workflow.task.attempt.duration")
                .description("Duration from a persisted task claim until its result or lease recovery")
                .publishPercentileHistogram()
                .register(meterRegistry);
        taskQueueWait = Timer.builder("workflow.task.queue.wait")
                .description("Time from task execution creation until its first worker claim")
                .publishPercentileHistogram()
                .register(meterRegistry);
        workflowCompletionDuration = Timer.builder("workflow.execution.completion.duration")
                .description("Duration from workflow execution start to terminal completion")
                .publishPercentileHistogram()
                .register(meterRegistry);
    }

    @Scheduled(fixedDelayString = "${workflow.metrics.refresh-interval-ms:5000}",
            initialDelayString = "${workflow.metrics.refresh-interval-ms:5000}")
    public void refresh() {
        activeWorkers.set(workerInstanceRepository.countByStatus(WorkerHealthStatus.ACTIVE));
        pendingTasks.set(taskExecutionRepository.countByStatusIn(List.of(
                TaskExecutionStatus.QUEUED, TaskExecutionStatus.SCHEDULED, TaskExecutionStatus.RETRYING)));
        runningTasks.set(taskExecutionRepository.countByStatus(TaskExecutionStatus.RUNNING));
        successfulExecutions.set(workflowExecutionRepository.countByStatus(ExecutionStatus.SUCCEEDED));
        failedExecutions.set(workflowExecutionRepository.countByStatus(ExecutionStatus.FAILED));
        retryAttempts.set(taskExecutionAttemptRepository.countByAttemptNumberGreaterThan(1));
    }

    public void recordScheduledTasks(long count) {
        if (count > 0) {
            scheduledTasks.increment(count);
        }
    }

    public void recordTaskQueueWait(Instant createdAt, Instant claimedAt) {
        recordDuration(taskQueueWait, createdAt, claimedAt);
    }

    public void recordTaskExecution(Instant startedAt, Instant completedAt) {
        recordDuration(taskExecutionDuration, startedAt, completedAt);
    }

    public void recordWorkflowCompletion(Instant startedAt, Instant completedAt) {
        recordDuration(workflowCompletionDuration, startedAt, completedAt);
    }

    private void recordDuration(Timer timer, Instant startedAt, Instant completedAt) {
        if (startedAt == null || completedAt == null) {
            return;
        }
        Duration duration = Duration.between(startedAt, completedAt);
        if (!duration.isNegative()) {
            timer.record(duration);
        }
    }
}
