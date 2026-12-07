package com.workflow.engine.worker.coordination;

import static org.mockito.Mockito.verify;

import com.workflow.engine.common.config.WorkflowProperties;
import com.fasterxml.jackson.databind.json.JsonMapper;
import com.fasterxml.jackson.datatype.jsr310.JavaTimeModule;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import org.mockito.InOrder;
import org.junit.jupiter.api.Test;
import org.springframework.data.redis.core.StringRedisTemplate;

class WorkerRegistrationLifecycleTest {
    @Test
    void registersWorkerRefreshesHeartbeatAndUnregistersOnShutdown() {
        StringRedisTemplate redisTemplate = org.mockito.Mockito.mock(StringRedisTemplate.class);
        var valueOperations = org.mockito.Mockito.mock(
                org.springframework.data.redis.core.ValueOperations.class);
        org.mockito.Mockito.when(redisTemplate.opsForValue()).thenReturn(valueOperations);
        WorkflowProperties properties = new WorkflowProperties();
        properties.getWorker().setIdentifier("worker-test");
        properties.getWorker().setHeartbeatIntervalMs(100000);
        WorkerControlPlaneClient controlPlaneClient =
                org.mockito.Mockito.mock(WorkerControlPlaneClient.class);
        WorkerRegistry registry = new WorkerRegistry(
                redisTemplate, JsonMapper.builder().addModule(new JavaTimeModule()).build(), properties);
        WorkerRegistrationLifecycle lifecycle =
                new WorkerRegistrationLifecycle(registry, controlPlaneClient, properties);

        lifecycle.start();
        registry.heartbeat();
        lifecycle.stop();

        org.mockito.Mockito.verify(controlPlaneClient).registerWorker(
                org.mockito.ArgumentMatchers.any());
        org.mockito.Mockito.verify(controlPlaneClient).unregisterWorker("worker-test");
        org.mockito.Mockito.verify(valueOperations, org.mockito.Mockito.times(2))
                .set(org.mockito.ArgumentMatchers.eq("workflow:workers:worker-test"),
                        org.mockito.ArgumentMatchers.anyString(),
                        org.mockito.ArgumentMatchers.any(java.time.Duration.class));
        verify(redisTemplate).delete("workflow:workers:worker-test");
        org.junit.jupiter.api.Assertions.assertFalse(lifecycle.isRunning());
    }

    @Test
    void unregistersOnlyAfterAnInFlightHeartbeatCompletes() throws Exception {
        WorkerRegistry registry = org.mockito.Mockito.mock(WorkerRegistry.class);
        WorkerControlPlaneClient controlPlaneClient =
                org.mockito.Mockito.mock(WorkerControlPlaneClient.class);
        WorkflowProperties properties = new WorkflowProperties();
        properties.getWorker().setHeartbeatIntervalMs(100);
        WorkerRegistrationLifecycle lifecycle =
                new WorkerRegistrationLifecycle(registry, controlPlaneClient, properties);
        CountDownLatch heartbeatStarted = new CountDownLatch(1);
        CountDownLatch releaseHeartbeat = new CountDownLatch(1);
        org.mockito.Mockito.doAnswer(invocation -> {
            heartbeatStarted.countDown();
            releaseHeartbeat.await();
            return null;
        }).when(registry).heartbeat();
        ExecutorService stopper = Executors.newSingleThreadExecutor();

        lifecycle.start();
        try {
            org.junit.jupiter.api.Assertions.assertTrue(heartbeatStarted.await(5, TimeUnit.SECONDS));
            Future<?> stop = stopper.submit((Runnable) lifecycle::stop);

            org.junit.jupiter.api.Assertions.assertFalse(stop.isDone());
            org.mockito.Mockito.verify(registry, org.mockito.Mockito.never()).unregister();
            releaseHeartbeat.countDown();
            stop.get(5, TimeUnit.SECONDS);

            InOrder calls = org.mockito.Mockito.inOrder(registry);
            calls.verify(registry).heartbeat();
            calls.verify(registry).unregister();
        } finally {
            releaseHeartbeat.countDown();
            lifecycle.stop();
            stopper.shutdownNow();
        }
    }
}
