package com.workflow.engine.control;

import com.workflow.engine.common.config.KafkaInfrastructureConfiguration;
import com.workflow.engine.common.config.WorkflowProperties;
import com.workflow.engine.common.messaging.KafkaEventCodec;
import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.boot.context.properties.EnableConfigurationProperties;
import org.springframework.context.annotation.Import;
import org.springframework.scheduling.annotation.EnableScheduling;

@SpringBootApplication
@EnableConfigurationProperties(WorkflowProperties.class)
@EnableScheduling
@Import({KafkaInfrastructureConfiguration.class, KafkaEventCodec.class})
public class ControlPlaneApplication {

    public static void main(String[] args) {
        SpringApplication.run(ControlPlaneApplication.class, args);
    }
}
