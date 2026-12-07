package com.workflow.engine.worker;

import com.workflow.engine.common.config.KafkaInfrastructureConfiguration;
import com.workflow.engine.common.config.WorkflowProperties;
import com.workflow.engine.common.messaging.KafkaEventCodec;
import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.boot.context.properties.EnableConfigurationProperties;
import org.springframework.context.annotation.Import;

@SpringBootApplication
@EnableConfigurationProperties(WorkflowProperties.class)
@Import({KafkaInfrastructureConfiguration.class, KafkaEventCodec.class})
public class WorkerRuntimeApplication {

    public static void main(String[] args) {
        SpringApplication.run(WorkerRuntimeApplication.class, args);
    }
}
