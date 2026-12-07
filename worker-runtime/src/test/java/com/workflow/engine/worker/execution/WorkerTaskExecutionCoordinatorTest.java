package com.workflow.engine.worker.execution;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import com.workflow.engine.common.config.WorkflowProperties;
import com.workflow.engine.common.dto.TaskClaimResponse;
import com.workflow.engine.common.dto.TaskLeaseHeartbeatResponse;
import com.workflow.engine.common.event.TaskExecutionRequestEvent;
import com.workflow.engine.common.event.TaskExecutionResultEvent;
import com.workflow.engine.common.event.TaskResultStatus;
import com.workflow.engine.worker.coordination.WorkerControlPlaneClient;
import com.workflow.engine.worker.messaging.TaskExecutionResultPublisher;
import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;
import org.springframework.kafka.support.SendResult;

class WorkerTaskExecutionCoordinatorTest {
    @Test
    void executesNoOpAndReportsSuccessfulResultOnlyOnceForDuplicateRequests() throws Exception {
        WorkerControlPlaneClient controlPlane = org.mockito.Mockito.mock(WorkerControlPlaneClient.class);
        TaskExecutionResultPublisher resultPublisher =
                org.mockito.Mockito.mock(TaskExecutionResultPublisher.class);
        UUID leaseToken = UUID.randomUUID();
        TaskExecutionRequestEvent request = request("NO_OP", 30, Map.of());
        when(controlPlane.claim(request, "worker-a"))
                .thenReturn(acceptedClaim(leaseToken), TaskClaimResponse.rejected());
        when(resultPublisher.publish(any())).thenReturn(CompletableFuture.completedFuture(
                (SendResult<String, String>) null));
        TaskExecutorRegistry registry = org.mockito.Mockito.spy(
                new TaskExecutorRegistry(List.of(new NoOpTaskExecutor())));
        WorkerTaskExecutionCoordinator coordinator = new WorkerTaskExecutionCoordinator(
                controlPlane, registry, resultPublisher, workerProperties("worker-a"),
                new io.micrometer.core.instrument.simple.SimpleMeterRegistry());
        coordinator.start();
        try {
            coordinator.handle(request);
            coordinator.handle(request);
        } finally {
            coordinator.stop();
        }

        ArgumentCaptor<TaskExecutionResultEvent> result =
                ArgumentCaptor.forClass(TaskExecutionResultEvent.class);
        verify(resultPublisher).publish(result.capture());
        assertEquals(TaskResultStatus.SUCCEEDED, result.getValue().status());
        assertEquals(leaseToken, result.getValue().leaseToken());
        assertEquals("worker-a", result.getValue().workerIdentifier());
        assertEquals(Map.of("completed", true), result.getValue().result());
        verify(registry, times(1)).execute(request, "worker-a");
    }

    @Test
    void reportsExecutorFailuresAsFailedResults() {
        WorkerControlPlaneClient controlPlane = org.mockito.Mockito.mock(WorkerControlPlaneClient.class);
        TaskExecutionResultPublisher resultPublisher =
                org.mockito.Mockito.mock(TaskExecutionResultPublisher.class);
        when(controlPlane.claim(any(), eq("worker-a"))).thenReturn(acceptedClaim(UUID.randomUUID()));
        when(resultPublisher.publish(any())).thenReturn(CompletableFuture.completedFuture(
                (SendResult<String, String>) null));
        TaskExecutionRequestEvent request = request("SIMULATED", 30, Map.of("fail", true));
        WorkerTaskExecutionCoordinator coordinator = new WorkerTaskExecutionCoordinator(
                controlPlane,
                new TaskExecutorRegistry(List.of(new SimulatedTaskExecutor())),
                resultPublisher,
                workerProperties("worker-a"),
                new io.micrometer.core.instrument.simple.SimpleMeterRegistry());
        coordinator.start();
        try {
            coordinator.handle(request);
        } finally {
            coordinator.stop();
        }

        ArgumentCaptor<TaskExecutionResultEvent> result =
                ArgumentCaptor.forClass(TaskExecutionResultEvent.class);
        verify(resultPublisher).publish(result.capture());
        assertEquals(TaskResultStatus.FAILED, result.getValue().status());
        assertEquals("Simulated task failure requested by task configuration", result.getValue().errorDetails());
    }

    @Test
    void cancelsAndReportsTasksThatExceedTheirTimeout() {
        WorkerControlPlaneClient controlPlane = org.mockito.Mockito.mock(WorkerControlPlaneClient.class);
        TaskExecutionResultPublisher resultPublisher =
                org.mockito.Mockito.mock(TaskExecutionResultPublisher.class);
        when(controlPlane.claim(any(), eq("worker-a"))).thenReturn(acceptedClaim(UUID.randomUUID()));
        when(resultPublisher.publish(any())).thenReturn(CompletableFuture.completedFuture(
                (SendResult<String, String>) null));
        TaskExecutionRequestEvent request = request("DELAY", 1, Map.of("delayMs", 5000));
        WorkerTaskExecutionCoordinator coordinator = new WorkerTaskExecutionCoordinator(
                controlPlane,
                new TaskExecutorRegistry(List.of(new DelayTaskExecutor())),
                resultPublisher,
                workerProperties("worker-a"),
                new io.micrometer.core.instrument.simple.SimpleMeterRegistry());
        coordinator.start();
        try {
            coordinator.handle(request);
        } finally {
            coordinator.stop();
        }

        ArgumentCaptor<TaskExecutionResultEvent> result =
                ArgumentCaptor.forClass(TaskExecutionResultEvent.class);
        verify(resultPublisher).publish(result.capture());
        assertEquals(TaskResultStatus.TIMED_OUT, result.getValue().status());
        verify(controlPlane, never()).heartbeat(any(), any(), any());
    }

    @Test
    void renewsExecutionLeaseWhileTheTaskIsRunning() {
        WorkerControlPlaneClient controlPlane = org.mockito.Mockito.mock(WorkerControlPlaneClient.class);
        TaskExecutionResultPublisher resultPublisher =
                org.mockito.Mockito.mock(TaskExecutionResultPublisher.class);
        when(controlPlane.claim(any(), eq("worker-a"))).thenReturn(acceptedClaim(UUID.randomUUID()));
        when(controlPlane.heartbeat(any(), eq("worker-a"), any()))
                .thenReturn(new TaskLeaseHeartbeatResponse(true, Instant.now().plusSeconds(30)));
        when(resultPublisher.publish(any())).thenReturn(CompletableFuture.completedFuture(
                (SendResult<String, String>) null));
        TaskExecutionRequestEvent request = request("DELAY", 3, Map.of("delayMs", 200));
        WorkflowProperties properties = workerProperties("worker-a");
        properties.getWorker().setLeaseHeartbeatIntervalMs(20);
        WorkerTaskExecutionCoordinator coordinator = new WorkerTaskExecutionCoordinator(
                controlPlane,
                new TaskExecutorRegistry(List.of(new DelayTaskExecutor())),
                resultPublisher,
                properties,
                new io.micrometer.core.instrument.simple.SimpleMeterRegistry());
        coordinator.start();
        try {
            coordinator.handle(request);
        } finally {
            coordinator.stop();
        }

        verify(controlPlane, org.mockito.Mockito.atLeastOnce()).heartbeat(any(), eq("worker-a"), any());
    }

    @Test
    void stopsLeaseHeartbeatsAfterTheWorkerLosesItsLease() throws Exception {
        WorkerControlPlaneClient controlPlane = org.mockito.Mockito.mock(WorkerControlPlaneClient.class);
        TaskExecutionResultPublisher resultPublisher =
                org.mockito.Mockito.mock(TaskExecutionResultPublisher.class);
        when(controlPlane.claim(any(), eq("worker-a"))).thenReturn(acceptedClaim(UUID.randomUUID()));
        when(controlPlane.heartbeat(any(), eq("worker-a"), any()))
                .thenReturn(new TaskLeaseHeartbeatResponse(false, Instant.now()));
        TaskExecutionRequestEvent request = request("DELAY", 10, Map.of("delayMs", 5000));
        WorkflowProperties properties = workerProperties("worker-a");
        properties.getWorker().setLeaseHeartbeatIntervalMs(50);
        WorkerTaskExecutionCoordinator coordinator = new WorkerTaskExecutionCoordinator(
                controlPlane,
                new TaskExecutorRegistry(List.of(new DelayTaskExecutor())),
                resultPublisher,
                properties,
                new io.micrometer.core.instrument.simple.SimpleMeterRegistry());
        coordinator.start();
        try {
            coordinator.handle(request);
            Thread.sleep(200);

            verify(controlPlane, times(1)).heartbeat(any(), eq("worker-a"), any());
            verify(resultPublisher, never()).publish(any());
        } finally {
            coordinator.stop();
        }
    }

    @Test
    void shutsDownExecutionResourcesGracefully() {
        WorkerTaskExecutionCoordinator coordinator = new WorkerTaskExecutionCoordinator(
                org.mockito.Mockito.mock(WorkerControlPlaneClient.class),
                new TaskExecutorRegistry(List.of(new NoOpTaskExecutor())),
                org.mockito.Mockito.mock(TaskExecutionResultPublisher.class),
                workerProperties("worker-a"),
                new io.micrometer.core.instrument.simple.SimpleMeterRegistry());
        coordinator.start();
        org.junit.jupiter.api.Assertions.assertTrue(coordinator.isRunning());

        coordinator.stop();

        org.junit.jupiter.api.Assertions.assertFalse(coordinator.isRunning());
    }

    @Test
    void gracefulShutdownCancelsAndReportsAnActiveTask() throws Exception {
        WorkerControlPlaneClient controlPlane = org.mockito.Mockito.mock(WorkerControlPlaneClient.class);
        TaskExecutionResultPublisher resultPublisher =
                org.mockito.Mockito.mock(TaskExecutionResultPublisher.class);
        when(controlPlane.claim(any(), eq("worker-a"))).thenReturn(acceptedClaim(UUID.randomUUID()));
        when(resultPublisher.publish(any())).thenReturn(CompletableFuture.completedFuture(
                (SendResult<String, String>) null));
        CountDownLatch taskStarted = new CountDownLatch(1);
        TaskExecutor blockingExecutor = new TaskExecutor() {
            @Override
            public String taskType() {
                return "BLOCKING";
            }

            @Override
            public TaskExecutionOutput execute(TaskExecutionContext context) throws InterruptedException {
                taskStarted.countDown();
                new CountDownLatch(1).await();
                return TaskExecutionOutput.empty();
            }
        };
        WorkflowProperties properties = workerProperties("worker-a");
        properties.getWorker().setGracefulShutdownMs(100);
        WorkerTaskExecutionCoordinator coordinator = new WorkerTaskExecutionCoordinator(
                controlPlane,
                new TaskExecutorRegistry(List.of(blockingExecutor)),
                resultPublisher,
                properties,
                new io.micrometer.core.instrument.simple.SimpleMeterRegistry());
        ExecutorService listener = Executors.newSingleThreadExecutor();
        coordinator.start();
        try {
            Future<?> handling = listener.submit(
                    () -> coordinator.handle(request("BLOCKING", 30, Map.of())));
            org.junit.jupiter.api.Assertions.assertTrue(taskStarted.await(5, TimeUnit.SECONDS));

            coordinator.stop();
            handling.get(5, TimeUnit.SECONDS);

            ArgumentCaptor<TaskExecutionResultEvent> result =
                    ArgumentCaptor.forClass(TaskExecutionResultEvent.class);
            verify(resultPublisher).publish(result.capture());
            assertEquals(TaskResultStatus.CANCELLED, result.getValue().status());
        } finally {
            coordinator.stop();
            listener.shutdownNow();
        }
    }

    private TaskExecutionRequestEvent request(String taskType, long timeoutSeconds,
                                              Map<String, Object> configuration) {
        return new TaskExecutionRequestEvent(
                UUID.randomUUID(), UUID.randomUUID(), UUID.randomUUID(), UUID.randomUUID(),
                UUID.randomUUID(), "test-task", taskType, 100, "NORMAL", timeoutSeconds,
                configuration, 1, Instant.now());
    }

    private TaskClaimResponse acceptedClaim(UUID leaseToken) {
        return new TaskClaimResponse(true, leaseToken, Instant.now().plusSeconds(30));
    }

    private WorkflowProperties workerProperties(String workerIdentifier) {
        WorkflowProperties properties = new WorkflowProperties();
        properties.getWorker().setIdentifier(workerIdentifier);
        properties.getWorker().setLeaseHeartbeatIntervalMs(100000);
        properties.getWorker().setGracefulShutdownMs(1000);
        return properties;
    }
}
