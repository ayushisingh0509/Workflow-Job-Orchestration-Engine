package com.workflow.engine.control.service;

import com.workflow.engine.common.config.WorkflowProperties;
import com.workflow.engine.control.coordination.RedisDistributedLock;
import java.time.Duration;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.dao.DataAccessException;
import org.springframework.stereotype.Service;

@Service
public class WorkerFailureDetectionService {
    private static final Logger LOGGER = LoggerFactory.getLogger(WorkerFailureDetectionService.class);
    private static final String LOCK_NAME = "worker-health-scan";
    private final RedisDistributedLock distributedLock;
    private final WorkerHealthService workerHealthService;
    private final WorkflowProperties properties;

    public WorkerFailureDetectionService(RedisDistributedLock distributedLock,
                                         WorkerHealthService workerHealthService,
                                         WorkflowProperties properties) {
        this.distributedLock = distributedLock;
        this.workerHealthService = workerHealthService;
        this.properties = properties;
    }

    public int detectFailures() {
        RedisDistributedLock.LockHandle lock = null;
        try {
            lock = distributedLock.tryAcquire(
                    LOCK_NAME, Duration.ofMillis(properties.getWorker().getHealthMonitorLockLeaseMs()))
                    .orElse(null);
            if (lock == null) {
                return 0;
            }
        } catch (DataAccessException exception) {
            LOGGER.warn("Redis is unavailable; relying on the database lock for worker failure detection",
                    exception);
        }

        try {
            return workerHealthService.markUnresponsiveWorkers();
        } finally {
            if (lock != null) {
                try {
                    if (!distributedLock.release(lock)) {
                        LOGGER.debug("Worker health lock expired or was replaced before release");
                    }
                } catch (DataAccessException exception) {
                    LOGGER.warn("Unable to release worker health lock; its lease will expire automatically",
                            exception);
                }
            }
        }
    }
}
