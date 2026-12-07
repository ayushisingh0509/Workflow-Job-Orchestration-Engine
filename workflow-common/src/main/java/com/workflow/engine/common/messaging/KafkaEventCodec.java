package com.workflow.engine.common.messaging;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.workflow.engine.common.event.EventSerializationException;
import org.springframework.stereotype.Component;

@Component
public class KafkaEventCodec {
    private final ObjectMapper objectMapper;

    public KafkaEventCodec(ObjectMapper objectMapper) {
        this.objectMapper = objectMapper;
    }

    public String encode(Object event) {
        try {
            return objectMapper.writeValueAsString(event);
        } catch (JsonProcessingException exception) {
            throw new EventSerializationException("Unable to serialize Kafka event", exception);
        }
    }

    public <T> T decode(String payload, Class<T> eventType) {
        try {
            return objectMapper.readValue(payload, eventType);
        } catch (JsonProcessingException exception) {
            throw new EventSerializationException(
                    "Unable to deserialize Kafka event as " + eventType.getSimpleName(), exception);
        }
    }
}
