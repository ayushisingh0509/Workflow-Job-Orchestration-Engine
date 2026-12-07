package com.workflow.engine.common.config;

import jakarta.validation.Valid;
import jakarta.validation.constraints.Min;
import jakarta.validation.constraints.NotBlank;
import jakarta.validation.constraints.AssertTrue;
import jakarta.validation.constraints.DecimalMin;
import org.springframework.boot.context.properties.ConfigurationProperties;
import org.springframework.validation.annotation.Validated;

@Validated
@ConfigurationProperties(prefix = "workflow")
public class WorkflowProperties {

    @NotBlank
    private String role = "unset";

    @Valid
    private Messaging messaging = new Messaging();

    @Valid
    private Coordination coordination = new Coordination();

    @Valid
    private Worker worker = new Worker();

    @Valid
    private Scheduler scheduler = new Scheduler();

    @Valid
    private MessagingTopics topics = new MessagingTopics();

    @Valid
    private Outbox outbox = new Outbox();

    @Valid
    private Retry retry = new Retry();

    @Valid
    private Metrics metrics = new Metrics();

    public String getRole() {
        return role;
    }

    public void setRole(String role) {
        this.role = role;
    }

    public Messaging getMessaging() {
        return messaging;
    }

    public void setMessaging(Messaging messaging) {
        this.messaging = messaging;
    }

    public Coordination getCoordination() {
        return coordination;
    }

    public void setCoordination(Coordination coordination) {
        this.coordination = coordination;
    }

    public Worker getWorker() {
        return worker;
    }

    public void setWorker(Worker worker) {
        this.worker = worker;
    }

    public Scheduler getScheduler() {
        return scheduler;
    }

    public void setScheduler(Scheduler scheduler) {
        this.scheduler = scheduler;
    }

    public MessagingTopics getTopics() {
        return topics;
    }

    public void setTopics(MessagingTopics topics) {
        this.topics = topics;
    }

    public Outbox getOutbox() {
        return outbox;
    }

    public void setOutbox(Outbox outbox) {
        this.outbox = outbox;
    }

    public Retry getRetry() {
        return retry;
    }

    public void setRetry(Retry retry) {
        this.retry = retry;
    }

    public Metrics getMetrics() {
        return metrics;
    }

    public void setMetrics(Metrics metrics) {
        this.metrics = metrics;
    }

    public static class Messaging {
        @NotBlank
        private String taskTopic = "workflow.tasks";

        @NotBlank
        private String consumerGroup = "workflow-workers";

        public String getTaskTopic() {
            return taskTopic;
        }

        public void setTaskTopic(String taskTopic) {
            this.taskTopic = taskTopic;
        }

        public String getConsumerGroup() {
            return consumerGroup;
        }

        public void setConsumerGroup(String consumerGroup) {
            this.consumerGroup = consumerGroup;
        }
    }

    public static class Coordination {
        @NotBlank
        private String redisKeyPrefix = "workflow:";

        public String getRedisKeyPrefix() {
            return redisKeyPrefix;
        }

        public void setRedisKeyPrefix(String redisKeyPrefix) {
            this.redisKeyPrefix = redisKeyPrefix;
        }
    }

    public static class Worker {
        @NotBlank
        private String identifier = "worker";

        @NotBlank
        private String controlPlaneUrl = "http://localhost:8080";

        @Min(1)
        private int maxConcurrency = 4;

        @Min(100)
        private long heartbeatIntervalMs = 5000;

        @Min(1000)
        private long registryTtlMs = 20000;

        @Min(1000)
        private long leaseDurationMs = 30000;

        @Min(100)
        private long leaseHeartbeatIntervalMs = 5000;

        private boolean leaseRecoveryEnabled = true;

        @Min(100)
        private long leaseRecoveryPollIntervalMs = 1000;

        @Min(1000)
        private long gracefulShutdownMs = 30000;

        @Min(1000)
        private long heartbeatTimeoutMs = 15000;

        @Min(100)
        private long healthMonitorPollIntervalMs = 5000;

        @Min(1000)
        private long healthMonitorLockLeaseMs = 30000;

        private boolean healthMonitorEnabled = true;

        public String getIdentifier() {
            return identifier;
        }

        public void setIdentifier(String identifier) {
            this.identifier = identifier;
        }

        public String getControlPlaneUrl() {
            return controlPlaneUrl;
        }

        public void setControlPlaneUrl(String controlPlaneUrl) {
            this.controlPlaneUrl = controlPlaneUrl;
        }

        public int getMaxConcurrency() {
            return maxConcurrency;
        }

        public void setMaxConcurrency(int maxConcurrency) {
            this.maxConcurrency = maxConcurrency;
        }

        public long getHeartbeatIntervalMs() {
            return heartbeatIntervalMs;
        }

        public void setHeartbeatIntervalMs(long heartbeatIntervalMs) {
            this.heartbeatIntervalMs = heartbeatIntervalMs;
        }

        public long getRegistryTtlMs() {
            return registryTtlMs;
        }

        public void setRegistryTtlMs(long registryTtlMs) {
            this.registryTtlMs = registryTtlMs;
        }

        public long getLeaseDurationMs() {
            return leaseDurationMs;
        }

        public void setLeaseDurationMs(long leaseDurationMs) {
            this.leaseDurationMs = leaseDurationMs;
        }

        public long getLeaseHeartbeatIntervalMs() {
            return leaseHeartbeatIntervalMs;
        }

        public void setLeaseHeartbeatIntervalMs(long leaseHeartbeatIntervalMs) {
            this.leaseHeartbeatIntervalMs = leaseHeartbeatIntervalMs;
        }

        public boolean isLeaseRecoveryEnabled() {
            return leaseRecoveryEnabled;
        }

        public void setLeaseRecoveryEnabled(boolean leaseRecoveryEnabled) {
            this.leaseRecoveryEnabled = leaseRecoveryEnabled;
        }

        public long getLeaseRecoveryPollIntervalMs() {
            return leaseRecoveryPollIntervalMs;
        }

        public void setLeaseRecoveryPollIntervalMs(long leaseRecoveryPollIntervalMs) {
            this.leaseRecoveryPollIntervalMs = leaseRecoveryPollIntervalMs;
        }

        public long getGracefulShutdownMs() {
            return gracefulShutdownMs;
        }

        public void setGracefulShutdownMs(long gracefulShutdownMs) {
            this.gracefulShutdownMs = gracefulShutdownMs;
        }

        public long getHeartbeatTimeoutMs() {
            return heartbeatTimeoutMs;
        }

        public void setHeartbeatTimeoutMs(long heartbeatTimeoutMs) {
            this.heartbeatTimeoutMs = heartbeatTimeoutMs;
        }

        public long getHealthMonitorPollIntervalMs() {
            return healthMonitorPollIntervalMs;
        }

        public void setHealthMonitorPollIntervalMs(long healthMonitorPollIntervalMs) {
            this.healthMonitorPollIntervalMs = healthMonitorPollIntervalMs;
        }

        public long getHealthMonitorLockLeaseMs() {
            return healthMonitorLockLeaseMs;
        }

        public void setHealthMonitorLockLeaseMs(long healthMonitorLockLeaseMs) {
            this.healthMonitorLockLeaseMs = healthMonitorLockLeaseMs;
        }

        public boolean isHealthMonitorEnabled() {
            return healthMonitorEnabled;
        }

        public void setHealthMonitorEnabled(boolean healthMonitorEnabled) {
            this.healthMonitorEnabled = healthMonitorEnabled;
        }

        @AssertTrue(message = "worker registry and lease TTLs must exceed their heartbeat intervals")
        public boolean isLeaseAndRegistryTimingValid() {
            return registryTtlMs > heartbeatIntervalMs && leaseDurationMs > leaseHeartbeatIntervalMs;
        }
    }

    public static class Scheduler {
        private boolean enabled = true;

        @Min(100)
        private long pollIntervalMs = 1000;

        @Min(1)
        private int maxConcurrentTasks = 100;

        public boolean isEnabled() {
            return enabled;
        }

        public void setEnabled(boolean enabled) {
            this.enabled = enabled;
        }

        public long getPollIntervalMs() {
            return pollIntervalMs;
        }

        public void setPollIntervalMs(long pollIntervalMs) {
            this.pollIntervalMs = pollIntervalMs;
        }

        public int getMaxConcurrentTasks() {
            return maxConcurrentTasks;
        }

        public void setMaxConcurrentTasks(int maxConcurrentTasks) {
            this.maxConcurrentTasks = maxConcurrentTasks;
        }
    }

    public static class MessagingTopics {
        @NotBlank
        private String taskRequests = "task-execution-requests";

        @NotBlank
        private String taskResults = "task-execution-results";

        @NotBlank
        private String workflowLifecycle = "workflow-lifecycle-events";

        @NotBlank
        private String workerConsumerGroup = "workflow-workers";

        @NotBlank
        private String controlPlaneConsumerGroup = "workflow-control-plane";

        private boolean taskConsumerEnabled;

        private boolean resultConsumerEnabled = true;

        public String getTaskRequests() {
            return taskRequests;
        }

        public void setTaskRequests(String taskRequests) {
            this.taskRequests = taskRequests;
        }

        public String getTaskResults() {
            return taskResults;
        }

        public void setTaskResults(String taskResults) {
            this.taskResults = taskResults;
        }

        public String getWorkflowLifecycle() {
            return workflowLifecycle;
        }

        public void setWorkflowLifecycle(String workflowLifecycle) {
            this.workflowLifecycle = workflowLifecycle;
        }

        public String getWorkerConsumerGroup() {
            return workerConsumerGroup;
        }

        public void setWorkerConsumerGroup(String workerConsumerGroup) {
            this.workerConsumerGroup = workerConsumerGroup;
        }

        public String getControlPlaneConsumerGroup() {
            return controlPlaneConsumerGroup;
        }

        public void setControlPlaneConsumerGroup(String controlPlaneConsumerGroup) {
            this.controlPlaneConsumerGroup = controlPlaneConsumerGroup;
        }

        public boolean isTaskConsumerEnabled() {
            return taskConsumerEnabled;
        }

        public void setTaskConsumerEnabled(boolean taskConsumerEnabled) {
            this.taskConsumerEnabled = taskConsumerEnabled;
        }

        public boolean isResultConsumerEnabled() {
            return resultConsumerEnabled;
        }

        public void setResultConsumerEnabled(boolean resultConsumerEnabled) {
            this.resultConsumerEnabled = resultConsumerEnabled;
        }
    }

    public static class Outbox {
        private boolean enabled = true;

        @Min(100)
        private long pollIntervalMs = 500;

        @Min(1)
        private int batchSize = 50;

        @Min(1)
        private int maxAttempts = 5;

        @Min(1000)
        private long leaseMs = 30000;

        public boolean isEnabled() {
            return enabled;
        }

        public void setEnabled(boolean enabled) {
            this.enabled = enabled;
        }

        public long getPollIntervalMs() {
            return pollIntervalMs;
        }

        public void setPollIntervalMs(long pollIntervalMs) {
            this.pollIntervalMs = pollIntervalMs;
        }

        public int getBatchSize() {
            return batchSize;
        }

        public void setBatchSize(int batchSize) {
            this.batchSize = batchSize;
        }

        public int getMaxAttempts() {
            return maxAttempts;
        }

        public void setMaxAttempts(int maxAttempts) {
            this.maxAttempts = maxAttempts;
        }

        public long getLeaseMs() {
            return leaseMs;
        }

        public void setLeaseMs(long leaseMs) {
            this.leaseMs = leaseMs;
        }

    }

    public static class Retry {
        @Min(0)
        private int maxAttempts = 5;

        @Min(1)
        private long initialDelayMs = 1000;

        @DecimalMin("1.0")
        private double backoffMultiplier = 2.0;

        @Min(1)
        private long maxDelayMs = 300000;

        public int getMaxAttempts() {
            return maxAttempts;
        }

        public void setMaxAttempts(int maxAttempts) {
            this.maxAttempts = maxAttempts;
        }

        public long getInitialDelayMs() {
            return initialDelayMs;
        }

        public void setInitialDelayMs(long initialDelayMs) {
            this.initialDelayMs = initialDelayMs;
        }

        public double getBackoffMultiplier() {
            return backoffMultiplier;
        }

        public void setBackoffMultiplier(double backoffMultiplier) {
            this.backoffMultiplier = backoffMultiplier;
        }

        public long getMaxDelayMs() {
            return maxDelayMs;
        }

        public void setMaxDelayMs(long maxDelayMs) {
            this.maxDelayMs = maxDelayMs;
        }

        @AssertTrue(message = "retry maximum delay must be at least the initial delay and multiplier must be finite")
        public boolean isRetryConfigurationValid() {
            return maxDelayMs >= initialDelayMs
                    && Double.isFinite(backoffMultiplier)
                    && backoffMultiplier >= 1.0;
        }

    }

    public static class Metrics {
        @Min(1000)
        private long refreshIntervalMs = 5000;

        public long getRefreshIntervalMs() {
            return refreshIntervalMs;
        }

        public void setRefreshIntervalMs(long refreshIntervalMs) {
            this.refreshIntervalMs = refreshIntervalMs;
        }
    }
}
