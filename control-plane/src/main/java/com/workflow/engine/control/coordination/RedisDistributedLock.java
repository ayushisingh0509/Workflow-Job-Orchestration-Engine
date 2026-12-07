package com.workflow.engine.control.coordination;

import com.workflow.engine.common.config.WorkflowProperties;
import java.time.Duration;
import java.util.List;
import java.util.Optional;
import java.util.UUID;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.data.redis.core.script.DefaultRedisScript;
import org.springframework.stereotype.Component;

@Component
public class RedisDistributedLock {
    private static final DefaultRedisScript<Long> RELEASE_IF_OWNER = new DefaultRedisScript<>(
            "if redis.call('get', KEYS[1]) == ARGV[1] then "
                    + "return redis.call('del', KEYS[1]) else return 0 end",
            Long.class);

    private final StringRedisTemplate redisTemplate;
    private final String keyPrefix;

    public RedisDistributedLock(StringRedisTemplate redisTemplate, WorkflowProperties properties) {
        this.redisTemplate = redisTemplate;
        this.keyPrefix = properties.getCoordination().getRedisKeyPrefix() + "locks:";
    }

    public Optional<LockHandle> tryAcquire(String lockName, Duration lease) {
        String key = keyPrefix + lockName;
        String token = UUID.randomUUID().toString();
        if (Boolean.TRUE.equals(redisTemplate.opsForValue().setIfAbsent(key, token, lease))) {
            return Optional.of(new LockHandle(key, token));
        }
        return Optional.empty();
    }

    public boolean release(LockHandle lock) {
        return Long.valueOf(1).equals(redisTemplate.execute(
                RELEASE_IF_OWNER, List.of(lock.key()), lock.token()));
    }

    public record LockHandle(String key, String token) {
    }
}
