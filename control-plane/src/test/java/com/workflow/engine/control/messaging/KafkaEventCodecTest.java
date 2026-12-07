package com.workflow.engine.control.messaging;

import static org.junit.jupiter.api.Assertions.assertEquals;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.json.JsonMapper;
import com.fasterxml.jackson.datatype.jsr310.JavaTimeModule;
import com.workflow.engine.common.event.TaskExecutionRequestEvent;
import com.workflow.engine.common.messaging.KafkaEventCodec;
import java.time.Instant;
import java.util.Map;
import java.util.UUID;
import org.junit.jupiter.api.Test;

class KafkaEventCodecTest {
    @Test
    void serializesAndDeserializesTypedTaskRequests() {
        ObjectMapper mapper = JsonMapper.builder().addModule(new JavaTimeModule()).build();
        KafkaEventCodec codec = new KafkaEventCodec(mapper);
        TaskExecutionRequestEvent event = new TaskExecutionRequestEvent(
                UUID.randomUUID(), UUID.randomUUID(), UUID.randomUUID(), UUID.randomUUID(),
                UUID.randomUUID(), "send-email", "java", 800, "CRITICAL", 30,
                Map.of("recipient", "user@example.test"), 2, Instant.parse("2026-01-01T10:15:30Z"));

        TaskExecutionRequestEvent decoded = codec.decode(codec.encode(event), TaskExecutionRequestEvent.class);

        assertEquals(event, decoded);
    }
}
