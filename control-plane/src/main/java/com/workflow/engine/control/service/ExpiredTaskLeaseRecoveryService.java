package com.workflow.engine.control.service;

import com.workflow.engine.common.config.WorkflowProperties;
import com.workflow.engine.control.entity.TaskExecution;
import com.workflow.engine.control.entity.TaskExecutionAttempt;
import com.workflow.engine.control.enums.TaskAttemptStatus;
import com.workflow.engine.control.enums.TaskExecutionStatus;
import com.workflow.engine.control.repository.SchedulerLockRepository;
import com.workflow.engine.control.repository.TaskExecutionRepository;
import com.workflow.engine.control.repository.TaskExecutionAttemptRepository;
import java.time.Instant;
import java.util.List;
import org.springframework.data.domain.PageRequest;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

@Service
public class ExpiredTaskLeaseRecoveryService {
    private static final int RECOVERY_BATCH_SIZE = 100;
    private final SchedulerLockRepository schedulerLockRepository;
    private final TaskExecutionRepository taskExecutionRepository;
    private final TaskExecutionAttemptRepository taskExecutionAttemptRepository;
    private final RetryPolicy retryPolicy;
    private final WorkflowMetrics workflowMetrics;

    public ExpiredTaskLeaseRecoveryService(SchedulerLockRepository schedulerLockRepository,
                                           TaskExecutionRepository taskExecutionRepository,
                                           TaskExecutionAttemptRepository taskExecutionAttemptRepository,
                                           RetryPolicy retryPolicy,
                                           WorkflowMetrics workflowMetrics) {
        this.schedulerLockRepository = schedulerLockRepository;
        this.taskExecutionRepository = taskExecutionRepository;
        this.taskExecutionAttemptRepository = taskExecutionAttemptRepository;
        this.retryPolicy = retryPolicy;
        this.workflowMetrics = workflowMetrics;
    }

    @Transactional
    public int recoverExpiredLeases() {
        schedulerLockRepository.lockGlobalScheduling();
        List<TaskExecution> expired = taskExecutionRepository.findExpiredLeasesForUpdate(
                Instant.now(), PageRequest.of(0, RECOVERY_BATCH_SIZE));
        expired.forEach(this::recover);
        return expired.size();
    }

    private void recover(TaskExecution execution) {
        String error = "Worker lease expired before a result was received";
        TaskExecutionAttempt attempt = taskExecutionAttemptRepository
                .findByTaskExecutionAndAttemptForUpdate(execution.getId(), execution.getAttemptCount())
                .orElseThrow(() -> new IllegalStateException(
                        "Expired task execution is missing its persisted attempt history"));
        boolean retry = retryPolicy.permitsRetry(
                execution.getAttemptCount(), execution.getTaskDefinition().getMaxRetryAttempts());
        attempt.complete(TaskAttemptStatus.FAILED, null, error, retry);
        workflowMetrics.recordTaskExecution(attempt.getStartedAt(), attempt.getCompletedAt());
        if (retry) {
            execution.scheduleRetry(
                    Instant.now().plus(retryPolicy.delayAfterAttempt(execution.getAttemptCount())), error);
        } else {
            execution.transitionTo(TaskExecutionStatus.FAILED, execution.getWorkerIdentifier(), error);
        }
        taskExecutionAttemptRepository.save(attempt);
        taskExecutionRepository.save(execution);
    }
}
