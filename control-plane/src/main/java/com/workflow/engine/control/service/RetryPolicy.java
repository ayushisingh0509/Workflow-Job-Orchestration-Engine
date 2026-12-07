package com.workflow.engine.control.service;

import com.workflow.engine.common.config.WorkflowProperties;
import java.time.Duration;
import org.springframework.stereotype.Component;

@Component
public class RetryPolicy {
    private final WorkflowProperties.Retry properties;

    public RetryPolicy(WorkflowProperties workflowProperties) {
        this.properties = workflowProperties.getRetry();
    }

    public boolean permitsRetry(int attemptsMade, int taskMaximumRetries) {
        return attemptsMade <= Math.min(properties.getMaxAttempts(), taskMaximumRetries);
    }

    public Duration delayAfterAttempt(int attemptsMade) {
        double delayMs = properties.getInitialDelayMs()
                * Math.pow(properties.getBackoffMultiplier(), Math.max(0, attemptsMade - 1));
        long boundedDelayMs = (long) Math.min(properties.getMaxDelayMs(), delayMs);
        return Duration.ofMillis(Math.max(1, boundedDelayMs));
    }
}
