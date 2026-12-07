package com.workflow.engine.control.service;

import com.workflow.engine.common.config.WorkflowProperties;
import com.workflow.engine.control.entity.WorkerInstance;
import com.workflow.engine.control.enums.TaskExecutionStatus;
import com.workflow.engine.control.enums.WorkerHealthStatus;
import com.workflow.engine.control.repository.SchedulerLockRepository;
import com.workflow.engine.control.repository.TaskExecutionRepository;
import com.workflow.engine.control.repository.WorkerInstanceRepository;
import java.time.Instant;
import java.util.List;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

@Service
public class WorkerHealthService {
    private static final Logger LOGGER = LoggerFactory.getLogger(WorkerHealthService.class);
    private final SchedulerLockRepository schedulerLockRepository;
    private final WorkerInstanceRepository workerInstanceRepository;
    private final TaskExecutionRepository taskExecutionRepository;
    private final WorkflowProperties properties;

    public WorkerHealthService(SchedulerLockRepository schedulerLockRepository,
                               WorkerInstanceRepository workerInstanceRepository,
                               TaskExecutionRepository taskExecutionRepository,
                               WorkflowProperties properties) {
        this.schedulerLockRepository = schedulerLockRepository;
        this.workerInstanceRepository = workerInstanceRepository;
        this.taskExecutionRepository = taskExecutionRepository;
        this.properties = properties;
    }

    @Transactional
    public int markUnresponsiveWorkers() {
        schedulerLockRepository.lockGlobalScheduling();
        Instant cutoff = Instant.now().minusMillis(properties.getWorker().getHeartbeatTimeoutMs());
        List<WorkerInstance> unresponsive = workerInstanceRepository.findUnresponsiveForUpdate(
                WorkerHealthStatus.ACTIVE, cutoff);
        for (WorkerInstance worker : unresponsive) {
            long assignedTasks = taskExecutionRepository.countByWorkerIdentifierAndStatus(
                    worker.getWorkerIdentifier(), TaskExecutionStatus.RUNNING);
            worker.markUnavailable();
            LOGGER.warn("Worker {} is unresponsive; {} running task(s) remain assigned until their leases expire",
                    worker.getWorkerIdentifier(), assignedTasks);
        }
        return unresponsive.size();
    }
}
