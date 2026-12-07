package com.workflow.engine.control.scheduler;

import com.workflow.engine.common.config.WorkflowProperties;
import com.workflow.engine.control.service.WorkerFailureDetectionService;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;

@Component
@ConditionalOnProperty(prefix = "workflow.worker", name = "health-monitor-enabled",
        havingValue = "true", matchIfMissing = true)
public class WorkerHealthMonitoringJob {
    private static final Logger LOGGER = LoggerFactory.getLogger(WorkerHealthMonitoringJob.class);
    private final WorkerFailureDetectionService failureDetectionService;

    public WorkerHealthMonitoringJob(WorkerFailureDetectionService failureDetectionService) {
        this.failureDetectionService = failureDetectionService;
    }

    @Scheduled(fixedDelayString = "${workflow.worker.health-monitor-poll-interval-ms:5000}")
    public void monitorWorkers() {
        int unavailable = failureDetectionService.detectFailures();
        if (unavailable > 0) {
            LOGGER.warn("Marked {} worker(s) unavailable", unavailable);
        }
    }
}
