package com.workflow.engine.control.messaging;

import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;

@Component
@ConditionalOnProperty(prefix = "workflow.outbox", name = "enabled", havingValue = "true", matchIfMissing = true)
public class OutboxPollingJob {
    private final OutboxPublisher outboxPublisher;

    public OutboxPollingJob(OutboxPublisher outboxPublisher) {
        this.outboxPublisher = outboxPublisher;
    }

    @Scheduled(fixedDelayString = "${workflow.outbox.poll-interval-ms:500}")
    public void publishOutbox() {
        outboxPublisher.publishBatch();
    }
}
