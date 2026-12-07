package com.workflow.engine.control.coordination;

import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyList;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import com.workflow.engine.common.config.WorkflowProperties;
import java.time.Duration;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.ArgumentCaptor;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.data.redis.core.ValueOperations;
import org.springframework.data.redis.core.script.RedisScript;

@ExtendWith(MockitoExtension.class)
class RedisDistributedLockTest {
    @Mock
    private StringRedisTemplate redisTemplate;
    @Mock
    private ValueOperations<String, String> valueOperations;

    @Test
    void acquiresWithAnExpiringUniqueTokenAndOnlyReportsOwnerRelease() {
        when(redisTemplate.opsForValue()).thenReturn(valueOperations);
        when(valueOperations.setIfAbsent(anyString(), anyString(), any(Duration.class)))
                .thenReturn(true, false);
        when(redisTemplate.execute(any(RedisScript.class), anyList(), any()))
                .thenReturn(0L);
        RedisDistributedLock lockService = new RedisDistributedLock(redisTemplate, new WorkflowProperties());

        var acquired = lockService.tryAcquire("worker-health", Duration.ofSeconds(30));

        assertTrue(acquired.isPresent());
        assertTrue(lockService.tryAcquire("worker-health", Duration.ofSeconds(30)).isEmpty());
        assertFalse(lockService.release(acquired.orElseThrow()));
        ArgumentCaptor<String> tokenCaptor = ArgumentCaptor.forClass(String.class);
        verify(valueOperations, times(2)).setIfAbsent(
                org.mockito.ArgumentMatchers.eq("workflow:locks:worker-health"),
                tokenCaptor.capture(),
                org.mockito.ArgumentMatchers.eq(Duration.ofSeconds(30)));
        assertNotEquals(tokenCaptor.getAllValues().get(0), tokenCaptor.getAllValues().get(1));
        verify(redisTemplate).execute(any(RedisScript.class),
                org.mockito.ArgumentMatchers.eq(java.util.List.of("workflow:locks:worker-health")),
                org.mockito.ArgumentMatchers.eq(acquired.orElseThrow().token()));
    }
}
