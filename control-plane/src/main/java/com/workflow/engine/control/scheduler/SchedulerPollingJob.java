package com.workflow.engine.control.scheduler;

import com.workflow.engine.common.config.WorkflowProperties;
import com.workflow.engine.control.dto.SchedulingResult;
import com.workflow.engine.control.service.TaskSchedulingService;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;

@Component
@ConditionalOnProperty(prefix = "workflow.scheduler", name = "enabled", havingValue = "true", matchIfMissing = true)
public class SchedulerPollingJob {
    private static final Logger LOGGER = LoggerFactory.getLogger(SchedulerPollingJob.class);
    private final TaskSchedulingService taskSchedulingService;
    private final WorkflowProperties workflowProperties;

    public SchedulerPollingJob(TaskSchedulingService taskSchedulingService,
                               WorkflowProperties workflowProperties) {
        this.taskSchedulingService = taskSchedulingService;
        this.workflowProperties = workflowProperties;
    }

    @Scheduled(fixedDelayString = "${workflow.scheduler.poll-interval-ms:1000}")
    public void scheduleReadyTasks() {
        SchedulingResult result = taskSchedulingService.scheduleReadyTasks();
        if (result.scheduledTasks() > 0 || result.skippedTasks() > 0) {
            LOGGER.info("Scheduling pass completed: scheduled={}, waitingForCapacity={}, skipped={}",
                    result.scheduledTasks(), result.waitingForCapacity(), result.skippedTasks());
        }
    }
}
