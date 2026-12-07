package com.workflow.engine.control.messaging;

import com.workflow.engine.common.event.TaskExecutionResultEvent;
import com.workflow.engine.common.messaging.KafkaEventCodec;
import com.workflow.engine.control.service.TaskExecutionResultProcessor;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;

@Component
public class TaskExecutionResultListener {
    private static final Logger LOGGER = LoggerFactory.getLogger(TaskExecutionResultListener.class);
    private final KafkaEventCodec eventCodec;
    private final TaskExecutionResultProcessor resultProcessor;

    public TaskExecutionResultListener(KafkaEventCodec eventCodec,
                                       TaskExecutionResultProcessor resultProcessor) {
        this.eventCodec = eventCodec;
        this.resultProcessor = resultProcessor;
    }

    @KafkaListener(
            topics = "${workflow.topics.task-results}",
            groupId = "${workflow.topics.control-plane-consumer-group}",
            autoStartup = "${workflow.topics.result-consumer-enabled:true}")
    public void receive(String payload) {
        TaskExecutionResultEvent event = eventCodec.decode(payload, TaskExecutionResultEvent.class);
        resultProcessor.process(event);
        LOGGER.info("Processed task result event {} for task execution {}",
                event.eventId(), event.taskExecutionId());
    }
}
