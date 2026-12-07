package com.workflow.engine.control.messaging;

import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import com.workflow.engine.common.event.TaskExecutionResultEvent;
import com.workflow.engine.common.event.TaskResultStatus;
import com.workflow.engine.common.messaging.KafkaEventCodec;
import com.workflow.engine.control.service.TaskExecutionResultProcessor;
import java.time.Instant;
import java.util.UUID;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;

@ExtendWith(MockitoExtension.class)
class TaskExecutionResultListenerTest {
    @Mock
    private KafkaEventCodec eventCodec;
    @Mock
    private TaskExecutionResultProcessor resultProcessor;

    @Test
    void decodesAndProcessesTaskResultEvents() {
        String payload = "{\"event\":\"task-result\"}";
        TaskExecutionResultEvent event = new TaskExecutionResultEvent(
                UUID.randomUUID(), UUID.randomUUID(), TaskResultStatus.SUCCEEDED, 1, "worker-1",
                UUID.randomUUID(), Instant.now(), null, null);
        when(eventCodec.decode(payload, TaskExecutionResultEvent.class)).thenReturn(event);
        TaskExecutionResultListener listener = new TaskExecutionResultListener(eventCodec, resultProcessor);

        listener.receive(payload);

        verify(resultProcessor).process(event);
    }
}
