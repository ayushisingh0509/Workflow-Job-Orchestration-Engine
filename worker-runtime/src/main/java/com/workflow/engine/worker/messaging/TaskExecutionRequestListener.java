package com.workflow.engine.worker.messaging;

import com.workflow.engine.common.event.TaskExecutionRequestEvent;
import com.workflow.engine.common.messaging.KafkaEventCodec;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.kafka.annotation.KafkaListener;

public class TaskExecutionRequestListener {
    private static final Logger LOGGER = LoggerFactory.getLogger(TaskExecutionRequestListener.class);
    private final KafkaEventCodec eventCodec;
    private final TaskExecutionRequestHandler requestHandler;

    public TaskExecutionRequestListener(KafkaEventCodec eventCodec,
                                        TaskExecutionRequestHandler requestHandler) {
        this.eventCodec = eventCodec;
        this.requestHandler = requestHandler;
    }

    @KafkaListener(
            topics = "${workflow.topics.task-requests}",
            groupId = "${workflow.topics.worker-consumer-group}",
            concurrency = "${workflow.worker.max-concurrency:4}",
            autoStartup = "${workflow.topics.task-consumer-enabled:false}")
    public void receive(String payload) {
        TaskExecutionRequestEvent event = eventCodec.decode(payload, TaskExecutionRequestEvent.class);
        if (event.eventId() == null || event.taskExecutionId() == null || event.attempt() < 1) {
            throw new IllegalArgumentException("Task execution request is missing required identifiers");
        }
        requestHandler.handle(event);
        LOGGER.info("Accepted task execution request {} for task execution {}",
                event.eventId(), event.taskExecutionId());
    }
}
