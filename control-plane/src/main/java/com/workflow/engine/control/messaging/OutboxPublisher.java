package com.workflow.engine.control.messaging;

import com.workflow.engine.common.config.WorkflowProperties;
import com.workflow.engine.control.dto.OutboxDispatch;
import com.workflow.engine.control.service.OutboxClaimService;
import com.workflow.engine.control.service.OutboxStateService;
import java.time.Duration;
import java.util.List;
import java.util.concurrent.CompletionException;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.support.SendResult;
import org.springframework.stereotype.Component;

@Component
public class OutboxPublisher {
    private static final Logger LOGGER = LoggerFactory.getLogger(OutboxPublisher.class);
    private final OutboxClaimService outboxClaimService;
    private final OutboxStateService outboxStateService;
    private final KafkaTemplate<String, String> kafkaTemplate;
    private final WorkflowProperties workflowProperties;

    public OutboxPublisher(OutboxClaimService outboxClaimService,
                           OutboxStateService outboxStateService,
                           KafkaTemplate<String, String> kafkaTemplate,
                           WorkflowProperties workflowProperties) {
        this.outboxClaimService = outboxClaimService;
        this.outboxStateService = outboxStateService;
        this.kafkaTemplate = kafkaTemplate;
        this.workflowProperties = workflowProperties;
    }

    public int publishBatch() {
        List<OutboxDispatch> events = outboxClaimService.claimBatch();
        events.forEach(this::publish);
        return events.size();
    }

    private void publish(OutboxDispatch event) {
        boolean deadLetter = event.attempts() >= workflowProperties.getOutbox().getMaxAttempts();
        String topic = deadLetter ? event.deadLetterTopic() : event.topic();
        try {
            kafkaTemplate.send(topic, event.messageKey(), event.payload())
                    .whenComplete((result, failure) -> handleResult(event, deadLetter, result, failure));
        } catch (RuntimeException exception) {
            handleFailure(event, exception);
        }
    }

    private void handleResult(OutboxDispatch event,
                              boolean deadLetter,
                              SendResult<String, String> result,
                              Throwable failure) {
        if (failure == null) {
            try {
                if (outboxStateService.published(event.eventId(), event.claimToken(), deadLetter)) {
                    LOGGER.info("Published outbox event {} to topic {}", event.eventId(),
                            deadLetter ? event.deadLetterTopic() : event.topic());
                } else {
                    LOGGER.debug("Ignored stale publication callback for outbox event {}", event.eventId());
                }
            } catch (RuntimeException exception) {
                LOGGER.error("Unable to persist publication state for outbox event {}", event.eventId(),
                        exception);
            }
            return;
        }
        handleFailure(event, unwrap(failure));
    }

    private void handleFailure(OutboxDispatch event, Throwable failure) {
        long backoffSeconds = Math.min(1L << Math.min(event.attempts(), 8), 300L);
        try {
            boolean updated = outboxStateService.failed(
                    event.eventId(), event.claimToken(), failure.getMessage(), Duration.ofSeconds(backoffSeconds));
            if (!updated) {
                LOGGER.debug("Ignored stale failure callback for outbox event {}", event.eventId());
                return;
            }
        } catch (RuntimeException exception) {
            LOGGER.error("Unable to release failed outbox event {}", event.eventId(), exception);
            return;
        }
        LOGGER.warn("Kafka publication failed for outbox event {}; retrying", event.eventId(), failure);
    }

    private Throwable unwrap(Throwable failure) {
        if (failure instanceof CompletionException && failure.getCause() != null) {
            return failure.getCause();
        }
        return failure;
    }
}
