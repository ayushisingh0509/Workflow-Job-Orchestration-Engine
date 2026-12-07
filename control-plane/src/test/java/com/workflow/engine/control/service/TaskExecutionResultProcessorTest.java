package com.workflow.engine.control.service;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import com.workflow.engine.common.event.TaskExecutionResultEvent;
import com.workflow.engine.common.event.TaskFailureDisposition;
import com.workflow.engine.common.event.TaskResultStatus;
import com.workflow.engine.control.entity.TaskDefinition;
import com.workflow.engine.control.entity.TaskExecution;
import com.workflow.engine.control.entity.TaskExecutionAttempt;
import com.workflow.engine.control.entity.Workflow;
import com.workflow.engine.control.entity.WorkflowExecution;
import com.workflow.engine.control.enums.TaskAttemptStatus;
import com.workflow.engine.control.enums.TaskExecutionStatus;
import com.workflow.engine.control.enums.WorkflowStatus;
import com.workflow.engine.control.repository.OutboxEventRepository;
import com.workflow.engine.control.repository.ProcessedEventRepository;
import com.workflow.engine.control.repository.SchedulerLockRepository;
import com.workflow.engine.control.repository.TaskDefinitionRepository;
import com.workflow.engine.control.repository.TaskExecutionRepository;
import com.workflow.engine.control.repository.TaskExecutionAttemptRepository;
import com.workflow.engine.control.repository.WorkflowExecutionRepository;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.workflow.engine.common.config.WorkflowProperties;
import java.time.Instant;
import java.util.Map;
import java.util.Optional;
import java.util.UUID;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;

@ExtendWith(MockitoExtension.class)
class TaskExecutionResultProcessorTest {
    @Mock
    private SchedulerLockRepository schedulerLockRepository;
    @Mock
    private ProcessedEventRepository processedEventRepository;
    @Mock
    private TaskExecutionRepository taskExecutionRepository;
    @Mock
    private TaskExecutionAttemptRepository taskExecutionAttemptRepository;
    @Mock
    private TaskDefinitionRepository taskDefinitionRepository;
    @Mock
    private WorkflowExecutionRepository workflowExecutionRepository;
    @Mock
    private OutboxEventRepository outboxEventRepository;
    @Mock
    private OutboxEventFactory outboxEventFactory;
    @Mock
    private WorkflowMetrics workflowMetrics;

    @Test
    void ignoresPreviouslyProcessedResultEvents() {
        UUID eventId = UUID.randomUUID();
        when(processedEventRepository.existsById(eventId)).thenReturn(true);
        var processor = new TaskExecutionResultProcessor(
                schedulerLockRepository,
                processedEventRepository,
                taskExecutionRepository,
                taskExecutionAttemptRepository,
                taskDefinitionRepository,
                workflowExecutionRepository,
                outboxEventRepository,
                outboxEventFactory,
                new ObjectMapper(),
                new RetryPolicy(new WorkflowProperties()),
                workflowMetrics);

        processor.process(new TaskExecutionResultEvent(
                eventId, UUID.randomUUID(), TaskResultStatus.SUCCEEDED, 1,
                "worker-1", UUID.randomUUID(), Instant.now(), null, java.util.Map.of()));

        verify(schedulerLockRepository).lockGlobalScheduling();
        verify(taskExecutionRepository, never()).findByIdForUpdate(org.mockito.ArgumentMatchers.any());
        verify(processedEventRepository, never()).saveAndFlush(org.mockito.ArgumentMatchers.any());
    }

    @Test
    void ignoresResultsFromAnAttemptThatWasAlreadyRetried() {
        Workflow workflow = new Workflow("orders", null);
        workflow.update("orders", null, WorkflowStatus.ACTIVE);
        TaskDefinition definition = new TaskDefinition(workflow, "send", "java", 0, "{}", 30, 2);
        TaskExecution execution = new TaskExecution(new WorkflowExecution(workflow), definition);
        execution.transitionTo(TaskExecutionStatus.SCHEDULED, null, null);
        execution.transitionTo(TaskExecutionStatus.RUNNING, "worker-1", null);
        UUID leaseToken = UUID.randomUUID();
        TaskExecutionAttempt attempt = new TaskExecutionAttempt(execution, "worker-1", leaseToken);
        attempt.complete(TaskAttemptStatus.FAILED, null, "retry");
        execution.transitionTo(TaskExecutionStatus.RETRYING, "worker-1", "retry");
        execution.transitionTo(TaskExecutionStatus.SCHEDULED, null, null);
        UUID eventId = UUID.randomUUID();
        UUID taskExecutionId = UUID.randomUUID();
        when(processedEventRepository.existsById(eventId)).thenReturn(false);
        when(taskExecutionRepository.findByIdForUpdate(taskExecutionId)).thenReturn(Optional.of(execution));
        when(taskExecutionAttemptRepository.findByTaskExecutionAndAttemptForUpdate(
                org.mockito.ArgumentMatchers.any(), org.mockito.ArgumentMatchers.eq(1)))
                .thenReturn(Optional.of(attempt));
        var processor = new TaskExecutionResultProcessor(
                schedulerLockRepository,
                processedEventRepository,
                taskExecutionRepository,
                taskExecutionAttemptRepository,
                taskDefinitionRepository,
                workflowExecutionRepository,
                outboxEventRepository,
                outboxEventFactory,
                new ObjectMapper(),
                new RetryPolicy(new WorkflowProperties()),
                workflowMetrics);

        processor.process(new TaskExecutionResultEvent(
                eventId, taskExecutionId, TaskResultStatus.SUCCEEDED, 1,
                "worker-1", UUID.randomUUID(), Instant.now(), null, java.util.Map.of()));

        assertEquals(TaskExecutionStatus.SCHEDULED, execution.getStatus());
        verify(taskExecutionRepository, never()).save(execution);
    }

    @Test
    void persistsSuccessfulResultAndCompletesItsWorkflow() {
        Workflow workflow = new Workflow("orders", null);
        workflow.update("orders", null, WorkflowStatus.ACTIVE);
        TaskDefinition definition = new TaskDefinition(workflow, "send", "NO_OP", 0, "{}", 30, 0);
        WorkflowExecution workflowExecution = new WorkflowExecution(workflow);
        workflowExecution.transitionTo(com.workflow.engine.control.enums.ExecutionStatus.RUNNING, null);
        TaskExecution execution = new TaskExecution(workflowExecution, definition);
        execution.transitionTo(TaskExecutionStatus.SCHEDULED, null, null);
        UUID leaseToken = UUID.randomUUID();
        execution.transitionTo(TaskExecutionStatus.RUNNING, "worker-a", null);
        execution.assignLease(leaseToken, Instant.now().plusSeconds(30));
        TaskExecutionAttempt attempt = new TaskExecutionAttempt(execution, "worker-a", leaseToken);
        UUID taskExecutionId = UUID.randomUUID();
        UUID eventId = UUID.randomUUID();
        when(processedEventRepository.existsById(eventId)).thenReturn(false);
        when(taskExecutionRepository.findByIdForUpdate(taskExecutionId)).thenReturn(Optional.of(execution));
        when(taskExecutionAttemptRepository.findByTaskExecutionAndAttemptForUpdate(
                org.mockito.ArgumentMatchers.isNull(), org.mockito.ArgumentMatchers.eq(1)))
                .thenReturn(Optional.of(attempt));
        when(taskExecutionRepository.findAllByWorkflowExecutionId(workflowExecution.getId()))
                .thenReturn(java.util.List.of(execution));
        when(taskDefinitionRepository.countByWorkflowId(workflow.getId())).thenReturn(1L);
        when(outboxEventFactory.workflowLifecycle(org.mockito.ArgumentMatchers.any(), org.mockito.ArgumentMatchers.any(),
                org.mockito.ArgumentMatchers.any())).thenReturn(org.mockito.Mockito.mock(
                        com.workflow.engine.control.entity.OutboxEvent.class));
        when(outboxEventRepository.save(org.mockito.ArgumentMatchers.any())).thenAnswer(
                invocation -> invocation.getArgument(0));
        TaskExecutionResultProcessor processor = new TaskExecutionResultProcessor(
                schedulerLockRepository,
                processedEventRepository,
                taskExecutionRepository,
                taskExecutionAttemptRepository,
                taskDefinitionRepository,
                workflowExecutionRepository,
                outboxEventRepository,
                outboxEventFactory,
                new ObjectMapper(),
                new RetryPolicy(new WorkflowProperties()),
                workflowMetrics);

        processor.process(new TaskExecutionResultEvent(
                eventId, taskExecutionId, TaskResultStatus.SUCCEEDED, 1,
                "worker-a", leaseToken, Instant.now(), null, Map.of("completed", true)));

        assertEquals(TaskExecutionStatus.SUCCEEDED, execution.getStatus());
        assertEquals(TaskAttemptStatus.SUCCEEDED, attempt.getStatus());
        assertNotNull(attempt.getCompletedAt());
        assertEquals("{\"completed\":true}", execution.getResultDetails());
        assertEquals(com.workflow.engine.control.enums.ExecutionStatus.SUCCEEDED, workflowExecution.getStatus());
        verify(taskExecutionRepository).save(execution);
        verify(workflowExecutionRepository).save(workflowExecution);
    }

    @Test
    void persistsRetryableFailureAndSchedulesItWithBackoff() {
        Workflow workflow = new Workflow("orders", null);
        workflow.update("orders", null, WorkflowStatus.ACTIVE);
        TaskDefinition definition = new TaskDefinition(workflow, "send", "NO_OP", 0, "{}", 30, 2);
        WorkflowExecution workflowExecution = new WorkflowExecution(workflow);
        workflowExecution.transitionTo(com.workflow.engine.control.enums.ExecutionStatus.RUNNING, null);
        TaskExecution execution = new TaskExecution(workflowExecution, definition);
        execution.transitionTo(TaskExecutionStatus.SCHEDULED, null, null);
        execution.transitionTo(TaskExecutionStatus.RUNNING, "worker-a", null);
        UUID leaseToken = UUID.randomUUID();
        execution.assignLease(leaseToken, Instant.now().plusSeconds(30));
        TaskExecutionAttempt attempt = new TaskExecutionAttempt(execution, "worker-a", leaseToken);
        UUID taskExecutionId = UUID.randomUUID();
        UUID eventId = UUID.randomUUID();
        when(processedEventRepository.existsById(eventId)).thenReturn(false);
        when(taskExecutionRepository.findByIdForUpdate(taskExecutionId)).thenReturn(Optional.of(execution));
        when(taskExecutionAttemptRepository.findByTaskExecutionAndAttemptForUpdate(
                org.mockito.ArgumentMatchers.isNull(), org.mockito.ArgumentMatchers.eq(1)))
                .thenReturn(Optional.of(attempt));
        WorkflowProperties properties = new WorkflowProperties();
        properties.getRetry().setInitialDelayMs(1000);
        TaskExecutionResultProcessor processor = new TaskExecutionResultProcessor(
                schedulerLockRepository, processedEventRepository, taskExecutionRepository,
                taskExecutionAttemptRepository, taskDefinitionRepository, workflowExecutionRepository,
                outboxEventRepository, outboxEventFactory, new ObjectMapper(), new RetryPolicy(properties),
                workflowMetrics);

        processor.process(new TaskExecutionResultEvent(
                eventId, taskExecutionId, TaskResultStatus.FAILED, 1, "worker-a", leaseToken,
                Instant.now(), "temporary failure", Map.of(), TaskFailureDisposition.RETRYABLE));

        assertEquals(TaskExecutionStatus.RETRYING, execution.getStatus());
        assertEquals(true, attempt.isRetryable());
        org.junit.jupiter.api.Assertions.assertTrue(execution.getNextAttemptAt().isAfter(Instant.now()));
    }

    @Test
    void doesNotRetryNonRetryableFailures() {
        Workflow workflow = new Workflow("orders", null);
        workflow.update("orders", null, WorkflowStatus.ACTIVE);
        TaskDefinition definition = new TaskDefinition(workflow, "send", "NO_OP", 0, "{}", 30, 2);
        WorkflowExecution workflowExecution = new WorkflowExecution(workflow);
        workflowExecution.transitionTo(com.workflow.engine.control.enums.ExecutionStatus.RUNNING, null);
        TaskExecution execution = new TaskExecution(workflowExecution, definition);
        execution.transitionTo(TaskExecutionStatus.SCHEDULED, null, null);
        execution.transitionTo(TaskExecutionStatus.RUNNING, "worker-a", null);
        UUID leaseToken = UUID.randomUUID();
        execution.assignLease(leaseToken, Instant.now().plusSeconds(30));
        TaskExecutionAttempt attempt = new TaskExecutionAttempt(execution, "worker-a", leaseToken);
        UUID taskExecutionId = UUID.randomUUID();
        UUID eventId = UUID.randomUUID();
        when(processedEventRepository.existsById(eventId)).thenReturn(false);
        when(taskExecutionRepository.findByIdForUpdate(taskExecutionId)).thenReturn(Optional.of(execution));
        when(taskExecutionAttemptRepository.findByTaskExecutionAndAttemptForUpdate(
                org.mockito.ArgumentMatchers.isNull(), org.mockito.ArgumentMatchers.eq(1)))
                .thenReturn(Optional.of(attempt));
        when(taskExecutionRepository.findAllByWorkflowExecutionId(workflowExecution.getId()))
                .thenReturn(java.util.List.of(execution));
        when(taskDefinitionRepository.countByWorkflowId(workflow.getId())).thenReturn(1L);
        when(outboxEventFactory.workflowLifecycle(org.mockito.ArgumentMatchers.any(),
                org.mockito.ArgumentMatchers.any(), org.mockito.ArgumentMatchers.any()))
                .thenReturn(org.mockito.Mockito.mock(
                        com.workflow.engine.control.entity.OutboxEvent.class));
        when(outboxEventRepository.save(org.mockito.ArgumentMatchers.any()))
                .thenAnswer(invocation -> invocation.getArgument(0));
        WorkflowProperties properties = new WorkflowProperties();
        TaskExecutionResultProcessor processor = new TaskExecutionResultProcessor(
                schedulerLockRepository, processedEventRepository, taskExecutionRepository,
                taskExecutionAttemptRepository, taskDefinitionRepository, workflowExecutionRepository,
                outboxEventRepository, outboxEventFactory, new ObjectMapper(), new RetryPolicy(properties),
                workflowMetrics);

        processor.process(new TaskExecutionResultEvent(
                eventId, taskExecutionId, TaskResultStatus.FAILED, 1, "worker-a", leaseToken,
                Instant.now(), "invalid task configuration", Map.of(), TaskFailureDisposition.NON_RETRYABLE));

        assertEquals(TaskExecutionStatus.FAILED, execution.getStatus());
        assertEquals(false, attempt.isRetryable());
    }
}
