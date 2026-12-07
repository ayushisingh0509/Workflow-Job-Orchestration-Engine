package com.workflow.engine.control.service;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyCollection;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import com.workflow.engine.common.config.WorkflowProperties;
import com.workflow.engine.control.dag.WorkflowGraph;
import com.workflow.engine.control.dto.SchedulingResult;
import com.workflow.engine.control.entity.OutboxEvent;
import com.workflow.engine.control.entity.TaskDefinition;
import com.workflow.engine.control.entity.TaskExecution;
import com.workflow.engine.control.entity.WorkflowExecution;
import com.workflow.engine.control.enums.ExecutionStatus;
import com.workflow.engine.control.enums.TaskPriority;
import com.workflow.engine.control.enums.TaskExecutionStatus;
import com.workflow.engine.control.repository.OutboxEventRepository;
import com.workflow.engine.control.repository.SchedulerLockRepository;
import com.workflow.engine.control.repository.TaskDefinitionRepository;
import com.workflow.engine.control.repository.TaskExecutionRepository;
import com.workflow.engine.control.repository.WorkflowExecutionRepository;
import java.time.Instant;
import java.util.List;
import java.util.UUID;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.ArgumentCaptor;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;

@ExtendWith(MockitoExtension.class)
class TaskSchedulingServiceTest {
    @Mock
    private SchedulerLockRepository schedulerLockRepository;
    @Mock
    private WorkflowExecutionRepository workflowExecutionRepository;
    @Mock
    private TaskDefinitionRepository taskDefinitionRepository;
    @Mock
    private TaskExecutionRepository taskExecutionRepository;
    @Mock
    private OutboxEventRepository outboxEventRepository;
    @Mock
    private WorkflowDagService workflowDagService;
    @Mock
    private OutboxEventFactory outboxEventFactory;
    @Mock
    private WorkflowMetrics workflowMetrics;

    private final WorkflowProperties properties = new WorkflowProperties();
    private TaskSchedulingService service;

    @BeforeEach
    void setUp() {
        properties.getScheduler().setMaxConcurrentTasks(1);
        service = new TaskSchedulingService(
                schedulerLockRepository,
                workflowExecutionRepository,
                taskDefinitionRepository,
                taskExecutionRepository,
                outboxEventRepository,
                workflowDagService,
                outboxEventFactory,
                properties,
                workflowMetrics);
    }

    @Test
    void schedulesHighestPriorityFirstAndPersistsOtherReadyTasksForAvailableCapacity() {
        UUID workflowId = UUID.randomUUID();
        UUID executionId = UUID.randomUUID();
        UUID highPriorityId = UUID.randomUUID();
        UUID lowPriorityId = UUID.randomUUID();
        var workflow = org.mockito.Mockito.mock(com.workflow.engine.control.entity.Workflow.class);
        WorkflowExecution execution = org.mockito.Mockito.mock(WorkflowExecution.class);
        when(workflow.getId()).thenReturn(workflowId);
        when(execution.getId()).thenReturn(executionId);
        when(execution.getWorkflow()).thenReturn(workflow);
        when(execution.getStatus()).thenReturn(ExecutionStatus.QUEUED);

        TaskDefinition lowPriority = definition(lowPriorityId, TaskPriority.LOW);
        TaskDefinition highPriority = definition(highPriorityId, TaskPriority.CRITICAL);
        List<TaskDefinition> definitions = List.of(lowPriority, highPriority);
        when(workflowExecutionRepository.findAllByStatusIn(anyCollection())).thenReturn(List.of(execution));
        when(taskDefinitionRepository.findAllByWorkflowId(workflowId)).thenReturn(definitions);
        when(workflowDagService.validateAndLoad(workflowId)).thenReturn(
                WorkflowGraph.create(List.of(lowPriorityId, highPriorityId), List.of()));
        when(taskExecutionRepository.findAllByWorkflowExecutionId(executionId)).thenReturn(List.of());
        when(taskExecutionRepository.countByStatusIn(anyCollection())).thenReturn(0L);
        when(taskDefinitionRepository.countByWorkflowId(workflowId)).thenReturn(2L);
        when(taskExecutionRepository.saveAndFlush(any(TaskExecution.class)))
                .thenAnswer(invocation -> invocation.getArgument(0));
        when(taskExecutionRepository.save(any(TaskExecution.class)))
                .thenAnswer(invocation -> invocation.getArgument(0));
        when(outboxEventFactory.taskRequest(any(TaskExecution.class))).thenReturn(
                org.mockito.Mockito.mock(OutboxEvent.class));
        when(outboxEventFactory.workflowLifecycle(any(), any(), any())).thenReturn(
                org.mockito.Mockito.mock(OutboxEvent.class));
        when(outboxEventRepository.save(any(OutboxEvent.class)))
                .thenAnswer(invocation -> invocation.getArgument(0));

        SchedulingResult result = service.scheduleReadyTasks();

        assertEquals(1, result.scheduledTasks());
        assertEquals(1, result.waitingForCapacity());
        assertEquals(0, result.skippedTasks());
        ArgumentCaptor<TaskExecution> scheduled = ArgumentCaptor.forClass(TaskExecution.class);
        org.mockito.Mockito.verify(taskExecutionRepository).saveAndFlush(scheduled.capture());
        assertEquals(highPriorityId, scheduled.getValue().getTaskDefinition().getId());
        verify(schedulerLockRepository).lockGlobalScheduling();
        verify(taskExecutionRepository).save(org.mockito.ArgumentMatchers.argThat(
                task -> task.getTaskDefinition().getId().equals(lowPriorityId)
                        && task.getStatus() == TaskExecutionStatus.QUEUED));
    }

    @Test
    void doesNotScheduleRetryBeforeItsPersistedBackoffExpires() {
        UUID workflowId = UUID.randomUUID();
        UUID executionId = UUID.randomUUID();
        UUID taskId = UUID.randomUUID();
        var workflow = org.mockito.Mockito.mock(com.workflow.engine.control.entity.Workflow.class);
        WorkflowExecution execution = org.mockito.Mockito.mock(WorkflowExecution.class);
        TaskDefinition definition = org.mockito.Mockito.mock(TaskDefinition.class);
        when(definition.getId()).thenReturn(taskId);
        TaskExecution retryingTask = org.mockito.Mockito.mock(TaskExecution.class);
        when(workflow.getId()).thenReturn(workflowId);
        when(execution.getId()).thenReturn(executionId);
        when(execution.getWorkflow()).thenReturn(workflow);
        when(workflowExecutionRepository.findAllByStatusIn(anyCollection())).thenReturn(List.of(execution));
        when(taskDefinitionRepository.findAllByWorkflowId(workflowId)).thenReturn(List.of(definition));
        when(workflowDagService.validateAndLoad(workflowId)).thenReturn(
                WorkflowGraph.create(List.of(taskId), List.of()));
        when(taskExecutionRepository.findAllByWorkflowExecutionId(executionId)).thenReturn(List.of(retryingTask));
        when(retryingTask.getTaskDefinition()).thenReturn(definition);
        when(retryingTask.getStatus()).thenReturn(TaskExecutionStatus.RETRYING);
        when(retryingTask.getNextAttemptAt()).thenReturn(Instant.now().plusSeconds(30));
        when(taskExecutionRepository.countByStatusIn(anyCollection())).thenReturn(0L);
        when(taskDefinitionRepository.countByWorkflowId(workflowId)).thenReturn(1L);

        SchedulingResult result = service.scheduleReadyTasks();

        assertEquals(0, result.scheduledTasks());
        assertEquals(0, result.waitingForCapacity());
        org.mockito.Mockito.verify(taskExecutionRepository, org.mockito.Mockito.never())
                .saveAndFlush(any(TaskExecution.class));
    }

    private TaskDefinition definition(UUID id, TaskPriority level) {
        TaskDefinition definition = org.mockito.Mockito.mock(TaskDefinition.class);
        when(definition.getId()).thenReturn(id);
        when(definition.getPriorityLevel()).thenReturn(level);
        return definition;
    }
}
