package com.workflow.engine.worker.coordination;

import com.workflow.engine.common.config.WorkflowProperties;
import com.workflow.engine.common.dto.WorkerRegistrationRequest;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.dao.DataAccessException;
import org.springframework.context.SmartLifecycle;
import org.springframework.web.client.RestClientException;
import org.springframework.stereotype.Component;

@Component
public class WorkerRegistrationLifecycle implements SmartLifecycle {
    private static final Logger LOGGER = LoggerFactory.getLogger(WorkerRegistrationLifecycle.class);
    private final WorkerRegistry workerRegistry;
    private final WorkerControlPlaneClient controlPlaneClient;
    private final WorkflowProperties properties;
    private volatile boolean running;
    private ScheduledExecutorService heartbeatExecutor;

    public WorkerRegistrationLifecycle(WorkerRegistry workerRegistry,
                                       WorkerControlPlaneClient controlPlaneClient,
                                       WorkflowProperties properties) {
        this.workerRegistry = workerRegistry;
        this.controlPlaneClient = controlPlaneClient;
        this.properties = properties;
    }

    @Override
    public synchronized void start() {
        if (running) {
            return;
        }
        controlPlaneClient.registerWorker(new WorkerRegistrationRequest(
                properties.getWorker().getIdentifier(), properties.getWorker().getMaxConcurrency()));
        try {
            workerRegistry.register();
        } catch (DataAccessException exception) {
            LOGGER.warn("Redis is unavailable; worker registration remains durable in the control plane",
                    exception);
        }
        heartbeatExecutor = Executors.newSingleThreadScheduledExecutor(runnable -> {
            Thread thread = new Thread(runnable, "worker-registry-heartbeat");
            thread.setDaemon(true);
            return thread;
        });
        heartbeatExecutor.scheduleWithFixedDelay(
                this::heartbeat, properties.getWorker().getHeartbeatIntervalMs(),
                properties.getWorker().getHeartbeatIntervalMs(), TimeUnit.MILLISECONDS);
        running = true;
        LOGGER.info("Registered worker {} with concurrency {}",
                properties.getWorker().getIdentifier(), properties.getWorker().getMaxConcurrency());
    }

    @Override
    public synchronized void stop() {
        if (!running) {
            return;
        }
        running = false;
        heartbeatExecutor.shutdownNow();
        try {
            try {
                controlPlaneClient.unregisterWorker(properties.getWorker().getIdentifier());
            } catch (RestClientException exception) {
                LOGGER.warn("Unable to mark worker {} as draining in the control plane",
                        properties.getWorker().getIdentifier(), exception);
            }
            try {
                workerRegistry.unregister();
            } catch (DataAccessException exception) {
                LOGGER.warn("Unable to remove worker {} from Redis; its registration will expire",
                        properties.getWorker().getIdentifier(), exception);
            }
            LOGGER.info("Unregistered worker {}", properties.getWorker().getIdentifier());
        } finally {
            heartbeatExecutor = null;
        }
    }

    @Override
    public void stop(Runnable callback) {
        try {
            stop();
        } finally {
            callback.run();
        }
    }

    @Override
    public boolean isRunning() {
        return running;
    }

    @Override
    public int getPhase() {
        return -100;
    }

    private synchronized void heartbeat() {
        if (!running) {
            return;
        }
        try {
            controlPlaneClient.heartbeatWorker(properties.getWorker().getIdentifier());
        } catch (RestClientException exception) {
            LOGGER.error("Worker {} failed to persist its control-plane heartbeat",
                    properties.getWorker().getIdentifier(), exception);
        }
        try {
            workerRegistry.heartbeat();
        } catch (DataAccessException exception) {
            LOGGER.error("Worker {} failed to refresh its registry heartbeat",
                    properties.getWorker().getIdentifier(), exception);
        }
    }
}
