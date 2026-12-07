package com.workflow.engine.control.service;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import com.workflow.engine.common.config.WorkflowProperties;
import com.workflow.engine.control.coordination.RedisDistributedLock;
import java.time.Duration;
import java.util.UUID;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;
import org.springframework.data.redis.RedisConnectionFailureException;

@ExtendWith(MockitoExtension.class)
class WorkerFailureDetectionServiceTest {
    @Mock
    private RedisDistributedLock distributedLock;
    @Mock
    private WorkerHealthService workerHealthService;

    @Test
    void fallsBackToDatabaseCoordinationWhenRedisIsUnavailable() {
        when(distributedLock.tryAcquire(any(), any(Duration.class)))
                .thenThrow(new RedisConnectionFailureException("Redis unavailable"));
        when(workerHealthService.markUnresponsiveWorkers()).thenReturn(2);
        WorkerFailureDetectionService service = new WorkerFailureDetectionService(
                distributedLock, workerHealthService, new WorkflowProperties());

        assertEquals(2, service.detectFailures());

        verify(workerHealthService).markUnresponsiveWorkers();
    }

    @Test
    void releasesItsLeaseAfterAHealthScan() {
        var lock = new RedisDistributedLock.LockHandle("workflow:locks:worker-health-scan", UUID.randomUUID().toString());
        when(distributedLock.tryAcquire(any(), any(Duration.class))).thenReturn(java.util.Optional.of(lock));
        when(distributedLock.release(lock)).thenReturn(true);
        when(workerHealthService.markUnresponsiveWorkers()).thenReturn(1);
        WorkerFailureDetectionService service = new WorkerFailureDetectionService(
                distributedLock, workerHealthService, new WorkflowProperties());

        assertEquals(1, service.detectFailures());

        verify(distributedLock).release(lock);
    }
}
