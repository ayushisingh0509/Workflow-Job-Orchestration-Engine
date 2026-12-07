package com.workflow.engine.control.messaging;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import com.workflow.engine.common.config.WorkflowProperties;
import com.workflow.engine.control.dto.OutboxDispatch;
import com.workflow.engine.control.service.OutboxClaimService;
import com.workflow.engine.control.service.OutboxStateService;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.support.SendResult;

@ExtendWith(MockitoExtension.class)
class OutboxPublisherTest {
    @Mock
    private OutboxClaimService outboxClaimService;
    @Mock
    private OutboxStateService outboxStateService;
    @Mock
    private KafkaTemplate<String, String> kafkaTemplate;
    @Mock
    private SendResult<String, String> sendResult;

    @Test
    void marksOutboxEventPublishedOnlyAfterKafkaAcknowledges() {
        UUID eventId = UUID.randomUUID();
        UUID claimToken = UUID.randomUUID();
        OutboxDispatch event = new OutboxDispatch(eventId, claimToken, "task-requests", "execution-1", "{}", 0);
        when(outboxClaimService.claimBatch()).thenReturn(List.of(event));
        when(kafkaTemplate.send("task-requests", "execution-1", "{}"))
                .thenReturn(CompletableFuture.completedFuture(sendResult));
        when(outboxStateService.published(eventId, claimToken, false)).thenReturn(true);
        WorkflowProperties properties = new WorkflowProperties();
        OutboxPublisher publisher = new OutboxPublisher(
                outboxClaimService, outboxStateService, kafkaTemplate, properties);

        assertEquals(1, publisher.publishBatch());

        verify(outboxStateService).published(eventId, claimToken, false);
        verify(outboxStateService, never()).failed(
                org.mockito.ArgumentMatchers.eq(eventId),
                org.mockito.ArgumentMatchers.any(),
                org.mockito.ArgumentMatchers.any(),
                org.mockito.ArgumentMatchers.any());
    }

    @Test
    void recordsPublicationFailureForRetry() {
        UUID eventId = UUID.randomUUID();
        UUID claimToken = UUID.randomUUID();
        OutboxDispatch event = new OutboxDispatch(eventId, claimToken, "task-requests", "execution-1", "{}", 0);
        when(outboxClaimService.claimBatch()).thenReturn(List.of(event));
        when(kafkaTemplate.send("task-requests", "execution-1", "{}"))
                .thenReturn(CompletableFuture.failedFuture(new IllegalStateException("broker unavailable")));
        when(outboxStateService.failed(
                org.mockito.ArgumentMatchers.eq(eventId),
                org.mockito.ArgumentMatchers.eq(claimToken),
                org.mockito.ArgumentMatchers.eq("broker unavailable"),
                org.mockito.ArgumentMatchers.any())).thenReturn(true);
        OutboxPublisher publisher = new OutboxPublisher(
                outboxClaimService, outboxStateService, kafkaTemplate, new WorkflowProperties());

        publisher.publishBatch();

        verify(outboxStateService).failed(
                org.mockito.ArgumentMatchers.eq(eventId),
                org.mockito.ArgumentMatchers.eq(claimToken),
                org.mockito.ArgumentMatchers.eq("broker unavailable"),
                org.mockito.ArgumentMatchers.any());
        verify(outboxStateService, never()).published(eventId, claimToken, false);
    }

    @Test
    void routesExhaustedOutboxEventsToTheDeadLetterTopic() {
        UUID eventId = UUID.randomUUID();
        UUID claimToken = UUID.randomUUID();
        OutboxDispatch event = new OutboxDispatch(eventId, claimToken, "task-requests", "execution-1", "{}", 5);
        when(outboxClaimService.claimBatch()).thenReturn(List.of(event));
        when(kafkaTemplate.send("task-requests.DLT", "execution-1", "{}"))
                .thenReturn(CompletableFuture.completedFuture(sendResult));
        when(outboxStateService.published(eventId, claimToken, true)).thenReturn(true);
        OutboxPublisher publisher = new OutboxPublisher(
                outboxClaimService, outboxStateService, kafkaTemplate, new WorkflowProperties());

        publisher.publishBatch();

        verify(outboxStateService).published(eventId, claimToken, true);
    }
}
