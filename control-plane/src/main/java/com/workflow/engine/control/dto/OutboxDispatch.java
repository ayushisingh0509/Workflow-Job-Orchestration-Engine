package com.workflow.engine.control.dto;

import java.util.UUID;

public record OutboxDispatch(
        UUID eventId,
        UUID claimToken,
        String topic,
        String messageKey,
        String payload,
        int attempts) {

    public String deadLetterTopic() {
        return topic + ".DLT";
    }
}
