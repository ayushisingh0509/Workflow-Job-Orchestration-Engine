package com.workflow.engine.control.service;

import static org.junit.jupiter.api.Assertions.assertEquals;

import com.workflow.engine.common.config.WorkflowProperties;
import java.time.Duration;
import org.junit.jupiter.api.Test;

class RetryPolicyTest {
    @Test
    void appliesExponentialBackoffAndMaximumDelayAndRetryCount() {
        WorkflowProperties properties = new WorkflowProperties();
        properties.getRetry().setMaxAttempts(3);
        properties.getRetry().setInitialDelayMs(100);
        properties.getRetry().setBackoffMultiplier(2);
        properties.getRetry().setMaxDelayMs(250);
        RetryPolicy policy = new RetryPolicy(properties);

        assertEquals(Duration.ofMillis(100), policy.delayAfterAttempt(1));
        assertEquals(Duration.ofMillis(200), policy.delayAfterAttempt(2));
        assertEquals(Duration.ofMillis(250), policy.delayAfterAttempt(3));
        assertEquals(true, policy.permitsRetry(3, 5));
        assertEquals(false, policy.permitsRetry(4, 5));
        assertEquals(false, policy.permitsRetry(1, 0));
    }
}
