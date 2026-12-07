package com.workflow.engine.control.scheduler;

import com.workflow.engine.common.config.WorkflowProperties;
import com.workflow.engine.control.service.ExpiredTaskLeaseRecoveryService;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;

@Component
@ConditionalOnProperty(prefix = "workflow.worker", name = "lease-recovery-enabled",
        havingValue = "true", matchIfMissing = true)
public class ExpiredTaskLeaseRecoveryJob {
    private static final Logger LOGGER = LoggerFactory.getLogger(ExpiredTaskLeaseRecoveryJob.class);
    private final ExpiredTaskLeaseRecoveryService recoveryService;

    public ExpiredTaskLeaseRecoveryJob(ExpiredTaskLeaseRecoveryService recoveryService) {
        this.recoveryService = recoveryService;
    }

    @Scheduled(fixedDelayString = "${workflow.worker.lease-recovery-poll-interval-ms:1000}")
    public void recoverExpiredLeases() {
        int recovered = recoveryService.recoverExpiredLeases();
        if (recovered > 0) {
            LOGGER.warn("Recovered {} expired task execution leases", recovered);
        }
    }
}
