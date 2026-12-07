package com.workflow.engine.worker.messaging;

import com.workflow.engine.common.messaging.KafkaEventCodec;
import org.springframework.boot.autoconfigure.condition.ConditionalOnBean;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

@Configuration(proxyBeanMethods = false)
public class WorkerKafkaConsumerConfiguration {
    @Bean
    @ConditionalOnBean(TaskExecutionRequestHandler.class)
    TaskExecutionRequestListener taskExecutionRequestListener(
            KafkaEventCodec eventCodec, TaskExecutionRequestHandler requestHandler) {
        return new TaskExecutionRequestListener(eventCodec, requestHandler);
    }
}
