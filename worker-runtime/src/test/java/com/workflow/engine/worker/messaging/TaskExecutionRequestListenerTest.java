package com.workflow.engine.worker.messaging;

import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import com.workflow.engine.common.event.TaskExecutionRequestEvent;
import com.workflow.engine.common.messaging.KafkaEventCodec;
import java.time.Instant;
import java.util.Map;
import java.util.UUID;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;

@ExtendWith(MockitoExtension.class)
class TaskExecutionRequestListenerTest {
    @Mock
    private KafkaEventCodec eventCodec;
    @Mock
    private TaskExecutionRequestHandler requestHandler;

    @Test
    void decodesAndDelegatesRequestsToTheExecutionHandler() {
        String payload = "{\"request\":true}";
        TaskExecutionRequestEvent event = new TaskExecutionRequestEvent(
                UUID.randomUUID(), UUID.randomUUID(), UUID.randomUUID(), UUID.randomUUID(),
                UUID.randomUUID(), "task", "java", 0, "LOW", 30, Map.of(), 1, Instant.now());
        when(eventCodec.decode(payload, TaskExecutionRequestEvent.class)).thenReturn(event);
        TaskExecutionRequestListener listener = new TaskExecutionRequestListener(eventCodec, requestHandler);

        listener.receive(payload);

        verify(requestHandler).handle(event);
    }
}
