package com.workflow.engine.worker.coordination;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.workflow.engine.common.config.WorkflowProperties;
import com.workflow.engine.worker.dto.WorkerRegistration;
import java.time.Duration;
import java.time.Instant;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.stereotype.Component;

@Component
public class WorkerRegistry {
    private final StringRedisTemplate redisTemplate;
    private final ObjectMapper objectMapper;
    private final WorkflowProperties properties;
    private final Instant startedAt = Instant.now();

    public WorkerRegistry(StringRedisTemplate redisTemplate,
                          ObjectMapper objectMapper,
                          WorkflowProperties properties) {
        this.redisTemplate = redisTemplate;
        this.objectMapper = objectMapper;
        this.properties = properties;
    }

    public void register() {
        writeRegistration(Instant.now());
    }

    public void heartbeat() {
        writeRegistration(Instant.now());
    }

    public void unregister() {
        redisTemplate.delete(registryKey());
    }

    String registryKey() {
        return properties.getCoordination().getRedisKeyPrefix()
                + "workers:" + properties.getWorker().getIdentifier();
    }

    private void writeRegistration(Instant heartbeatAt) {
        WorkerRegistration registration = new WorkerRegistration(
                properties.getWorker().getIdentifier(),
                "ACTIVE",
                properties.getWorker().getMaxConcurrency(),
                startedAt,
                heartbeatAt);
        try {
            redisTemplate.opsForValue().set(
                    registryKey(),
                    objectMapper.writeValueAsString(registration),
                    Duration.ofMillis(properties.getWorker().getRegistryTtlMs()));
        } catch (JsonProcessingException exception) {
            throw new IllegalStateException("Unable to serialize worker registration", exception);
        }
    }
}
