package com.workflow.engine.worker.messaging;

import com.workflow.engine.common.config.WorkflowProperties;
import com.workflow.engine.common.event.TaskExecutionResultEvent;
import com.workflow.engine.common.messaging.KafkaEventCodec;
import java.util.concurrent.CompletableFuture;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.support.SendResult;
import org.springframework.stereotype.Component;

@Component
public class TaskExecutionResultPublisher {
    private final KafkaTemplate<String, String> kafkaTemplate;
    private final KafkaEventCodec eventCodec;
    private final WorkflowProperties workflowProperties;

    public TaskExecutionResultPublisher(KafkaTemplate<String, String> kafkaTemplate,
                                        KafkaEventCodec eventCodec,
                                        WorkflowProperties workflowProperties) {
        this.kafkaTemplate = kafkaTemplate;
        this.eventCodec = eventCodec;
        this.workflowProperties = workflowProperties;
    }

    public CompletableFuture<SendResult<String, String>> publish(TaskExecutionResultEvent event) {
        if (event == null || event.eventId() == null || event.taskExecutionId() == null) {
            throw new IllegalArgumentException("Task result event and its identifiers are required");
        }
        return kafkaTemplate.send(workflowProperties.getTopics().getTaskResults(),
                event.taskExecutionId().toString(), eventCodec.encode(event));
    }
}
