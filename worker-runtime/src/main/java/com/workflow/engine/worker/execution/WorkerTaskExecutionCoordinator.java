package com.workflow.engine.worker.execution;

import com.workflow.engine.common.config.WorkflowProperties;
import com.workflow.engine.common.dto.TaskClaimResponse;
import com.workflow.engine.common.dto.TaskLeaseHeartbeatResponse;
import com.workflow.engine.common.event.TaskExecutionRequestEvent;
import com.workflow.engine.common.event.TaskExecutionResultEvent;
import com.workflow.engine.common.event.TaskFailureDisposition;
import com.workflow.engine.common.event.TaskResultStatus;
import com.workflow.engine.worker.coordination.WorkerControlPlaneClient;
import com.workflow.engine.worker.messaging.TaskExecutionRequestHandler;
import com.workflow.engine.worker.messaging.TaskExecutionResultPublisher;
import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.Timer;
import java.time.Duration;
import java.time.Instant;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.ArrayBlockingQueue;
import java.util.concurrent.CancellationException;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.ThreadPoolExecutor;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicBoolean;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.context.SmartLifecycle;
import org.springframework.stereotype.Component;

@Component
public class WorkerTaskExecutionCoordinator implements TaskExecutionRequestHandler, SmartLifecycle {
    private static final Logger LOGGER = LoggerFactory.getLogger(WorkerTaskExecutionCoordinator.class);
    private static final int RESULT_PUBLISH_ATTEMPTS = 3;
    private static final long RESULT_PUBLISH_TIMEOUT_SECONDS = 10;

    private final WorkerControlPlaneClient controlPlaneClient;
    private final TaskExecutorRegistry executorRegistry;
    private final TaskExecutionResultPublisher resultPublisher;
    private final WorkflowProperties properties;
    private final Timer taskExecutionDuration;
    private final Timer taskQueueWait;
    private final ThreadPoolExecutor executionPool;
    private final ScheduledExecutorService leaseHeartbeatExecutor;
    private final Set<ExecutionAttempt> activeAttempts = java.util.concurrent.ConcurrentHashMap.newKeySet();
    private final Set<Future<?>> activeFutures = java.util.concurrent.ConcurrentHashMap.newKeySet();
    private volatile boolean running;

    public WorkerTaskExecutionCoordinator(WorkerControlPlaneClient controlPlaneClient,
                                          TaskExecutorRegistry executorRegistry,
                                          TaskExecutionResultPublisher resultPublisher,
                                          WorkflowProperties properties,
                                          MeterRegistry meterRegistry) {
        this.controlPlaneClient = controlPlaneClient;
        this.executorRegistry = executorRegistry;
        this.resultPublisher = resultPublisher;
        this.properties = properties;
        this.taskExecutionDuration = Timer.builder("workflow.task.execution.duration")
                .description("Time spent running task handlers on workers")
                .publishPercentileHistogram()
                .register(meterRegistry);
        this.taskQueueWait = Timer.builder("workflow.task.queue.wait")
                .description("Time from task enqueue until an available worker claims it")
                .publishPercentileHistogram()
                .register(meterRegistry);
        int concurrency = properties.getWorker().getMaxConcurrency();
        this.executionPool = new ThreadPoolExecutor(
                concurrency, concurrency, 0, TimeUnit.MILLISECONDS,
                new ArrayBlockingQueue<>(concurrency),
                runnable -> new Thread(runnable, "workflow-task-executor"),
                new ThreadPoolExecutor.AbortPolicy());
        this.leaseHeartbeatExecutor = Executors.newScheduledThreadPool(
                Math.min(concurrency, 2), runnable -> {
                    Thread thread = new Thread(runnable, "workflow-task-lease-heartbeat");
                    thread.setDaemon(true);
                    return thread;
                });
    }

    @Override
    public void handle(TaskExecutionRequestEvent event) {
        validateRequest(event);
        if (!running) {
            throw new IllegalStateException("Worker is not accepting task execution requests");
        }
        ExecutionAttempt attempt = new ExecutionAttempt(event.taskExecutionId(), event.attempt());
        if (!activeAttempts.add(attempt)) {
            LOGGER.info("Ignoring duplicate in-flight task request {} attempt {}",
                    event.taskExecutionId(), event.attempt());
            return;
        }
        try {
            TaskClaimResponse claim = controlPlaneClient.claim(
                    event, properties.getWorker().getIdentifier());
            if (!claim.accepted()) {
                LOGGER.info("Task execution {} attempt {} is already claimed or no longer current",
                        event.taskExecutionId(), event.attempt());
                return;
            }
            if (claim.leaseToken() == null) {
                throw new IllegalStateException("Accepted task claim did not include a lease token");
            }
            Instant enqueuedAt = event.enqueuedAt() == null ? event.requestedAt() : event.enqueuedAt();
            if (enqueuedAt != null) {
                Duration queueDuration = Duration.between(enqueuedAt, Instant.now());
                if (!queueDuration.isNegative()) {
                    taskQueueWait.record(queueDuration);
                }
            }
            executeClaimed(event, claim.leaseToken());
        } finally {
            activeAttempts.remove(attempt);
        }
    }

    @Override
    public synchronized void start() {
        running = true;
    }

    @Override
    public synchronized void stop() {
        if (!running) {
            return;
        }
        running = false;
        executionPool.shutdown();
        try {
            if (!executionPool.awaitTermination(
                    properties.getWorker().getGracefulShutdownMs(), TimeUnit.MILLISECONDS)) {
                activeFutures.forEach(future -> future.cancel(true));
                executionPool.shutdownNow();
                executionPool.awaitTermination(5, TimeUnit.SECONDS);
            }
        } catch (InterruptedException exception) {
            activeFutures.forEach(future -> future.cancel(true));
            executionPool.shutdownNow();
            Thread.currentThread().interrupt();
        } finally {
            leaseHeartbeatExecutor.shutdownNow();
        }
    }

    @Override
    public void stop(Runnable callback) {
        try {
            stop();
        } finally {
            callback.run();
        }
    }

    @Override
    public boolean isRunning() {
        return running;
    }

    @Override
    public int getPhase() {
        return 0;
    }

    private void executeClaimed(TaskExecutionRequestEvent event, UUID leaseToken) {
        AtomicBoolean leaseValid = new AtomicBoolean(true);
        Future<TaskExecutionOutput> future = executionPool.submit(
                () -> {
                    long startedAt = System.nanoTime();
                    try {
                        return executorRegistry.execute(event, properties.getWorker().getIdentifier());
                    } finally {
                        taskExecutionDuration.record(System.nanoTime() - startedAt, TimeUnit.NANOSECONDS);
                    }
                });
        activeFutures.add(future);
        ScheduledFuture<?> heartbeat = leaseHeartbeatExecutor.scheduleWithFixedDelay(
                () -> renewLease(event, leaseToken, future, leaseValid),
                properties.getWorker().getLeaseHeartbeatIntervalMs(),
                properties.getWorker().getLeaseHeartbeatIntervalMs(),
                TimeUnit.MILLISECONDS);
        TaskResultStatus status;
        TaskFailureDisposition failureDisposition = TaskFailureDisposition.RETRYABLE;
        String errorDetails = null;
        TaskExecutionOutput output = TaskExecutionOutput.empty();
        try {
            output = future.get(event.timeoutSeconds(), TimeUnit.SECONDS);
            status = TaskResultStatus.SUCCEEDED;
        } catch (TimeoutException exception) {
            future.cancel(true);
            status = TaskResultStatus.TIMED_OUT;
            errorDetails = "Task exceeded its configured timeout of " + event.timeoutSeconds() + " seconds";
        } catch (ExecutionException exception) {
            status = TaskResultStatus.FAILED;
            Throwable cause = exception.getCause() == null ? exception : exception.getCause();
            errorDetails = cause.getMessage() == null ? cause.getClass().getSimpleName() : cause.getMessage();
            if (cause instanceof NonRetryableTaskException || cause instanceof IllegalArgumentException) {
                failureDisposition = TaskFailureDisposition.NON_RETRYABLE;
            }
        } catch (CancellationException exception) {
            status = TaskResultStatus.CANCELLED;
            errorDetails = leaseValid.get()
                    ? "Task execution was cancelled during worker shutdown"
                    : "Task execution was cancelled after the worker lease was lost";
        } catch (InterruptedException exception) {
            future.cancel(true);
            Thread.currentThread().interrupt();
            status = TaskResultStatus.CANCELLED;
            errorDetails = "Task execution was interrupted during worker shutdown";
        } finally {
            activeFutures.remove(future);
        }

        try {
            if (leaseValid.get()) {
                publishResult(new TaskExecutionResultEvent(
                        UUID.randomUUID(),
                        event.taskExecutionId(),
                        status,
                        event.attempt(),
                        properties.getWorker().getIdentifier(),
                        leaseToken,
                        Instant.now(),
                        errorDetails,
                        output.result(),
                        failureDisposition));
            }
        } finally {
            heartbeat.cancel(true);
        }
    }

    private void renewLease(TaskExecutionRequestEvent event,
                            UUID leaseToken,
                            Future<?> taskFuture,
                            AtomicBoolean leaseValid) {
        try {
            TaskLeaseHeartbeatResponse response = controlPlaneClient.heartbeat(
                    event, properties.getWorker().getIdentifier(), leaseToken);
            if (!response.renewed()) {
                leaseValid.set(false);
                taskFuture.cancel(true);
                LOGGER.warn("Worker {} lost the lease for task execution {} attempt {}",
                        properties.getWorker().getIdentifier(), event.taskExecutionId(), event.attempt());
            }
        } catch (RuntimeException exception) {
            leaseValid.set(false);
            taskFuture.cancel(true);
            LOGGER.error("Unable to renew lease for task execution {} attempt {}",
                    event.taskExecutionId(), event.attempt(), exception);
        }
    }

    private void publishResult(TaskExecutionResultEvent event) {
        RuntimeException lastFailure = null;
        for (int attempt = 1; attempt <= RESULT_PUBLISH_ATTEMPTS; attempt++) {
            try {
                resultPublisher.publish(event).get(RESULT_PUBLISH_TIMEOUT_SECONDS, TimeUnit.SECONDS);
                return;
            } catch (InterruptedException exception) {
                Thread.currentThread().interrupt();
                throw new IllegalStateException("Interrupted while publishing task result", exception);
            } catch (ExecutionException | TimeoutException exception) {
                lastFailure = new IllegalStateException("Unable to publish task execution result", exception);
                LOGGER.warn("Task result publication attempt {} of {} failed for execution {}",
                        attempt, RESULT_PUBLISH_ATTEMPTS, event.taskExecutionId(), exception);
            }
        }
        throw lastFailure;
    }

    private void validateRequest(TaskExecutionRequestEvent event) {
        if (event == null || event.taskExecutionId() == null || event.eventId() == null
                || event.attempt() < 1 || event.timeoutSeconds() < 1
                || event.taskType() == null || event.taskType().isBlank()) {
            throw new IllegalArgumentException("Task execution request is missing required fields");
        }
    }

    private record ExecutionAttempt(UUID taskExecutionId, int attempt) {
    }
}
