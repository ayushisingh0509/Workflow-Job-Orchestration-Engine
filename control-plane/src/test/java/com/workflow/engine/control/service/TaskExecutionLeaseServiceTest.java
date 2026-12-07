package com.workflow.engine.control.service;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import com.workflow.engine.common.config.WorkflowProperties;
import com.workflow.engine.common.dto.TaskClaimRequest;
import com.workflow.engine.common.dto.TaskLeaseHeartbeatRequest;
import com.workflow.engine.control.entity.TaskDefinition;
import com.workflow.engine.control.entity.TaskExecution;
import com.workflow.engine.control.entity.TaskExecutionAttempt;
import com.workflow.engine.control.entity.Workflow;
import com.workflow.engine.control.entity.WorkflowExecution;
import com.workflow.engine.control.enums.TaskExecutionStatus;
import com.workflow.engine.control.enums.WorkflowStatus;
import com.workflow.engine.control.repository.SchedulerLockRepository;
import com.workflow.engine.control.repository.TaskExecutionRepository;
import com.workflow.engine.control.repository.TaskExecutionAttemptRepository;
import java.time.Instant;
import java.util.Optional;
import java.util.UUID;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;

@ExtendWith(MockitoExtension.class)
class TaskExecutionLeaseServiceTest {
    @Mock
    private SchedulerLockRepository schedulerLockRepository;
    @Mock
    private TaskExecutionRepository taskExecutionRepository;
    @Mock
    private TaskExecutionAttemptRepository taskExecutionAttemptRepository;

    @Test
    void onlyOneWorkerCanClaimAnAttemptAndOnlyItsLeaseCanBeRenewed() {
        Workflow workflow = new Workflow("orders", null);
        workflow.update("orders", null, WorkflowStatus.ACTIVE);
        TaskDefinition definition = new TaskDefinition(workflow, "send", "NO_OP", 0, "{}", 30, 1);
        TaskExecution execution = new TaskExecution(new WorkflowExecution(workflow), definition);
        execution.transitionTo(TaskExecutionStatus.SCHEDULED, null, null);
        UUID taskExecutionId = UUID.randomUUID();
        when(taskExecutionRepository.findByIdForUpdate(taskExecutionId)).thenReturn(Optional.of(execution));
        when(taskExecutionRepository.saveAndFlush(any(TaskExecution.class))).thenAnswer(
                invocation -> invocation.getArgument(0));
        when(taskExecutionAttemptRepository.saveAndFlush(any(TaskExecutionAttempt.class))).thenAnswer(
                invocation -> invocation.getArgument(0));
        WorkflowProperties properties = new WorkflowProperties();
        TaskExecutionLeaseService service = new TaskExecutionLeaseService(
                schedulerLockRepository, taskExecutionRepository, taskExecutionAttemptRepository, properties,
                org.mockito.Mockito.mock(WorkflowMetrics.class));

        var claim = service.claim(taskExecutionId, new TaskClaimRequest(1, "worker-a"));
        var competingClaim = service.claim(taskExecutionId, new TaskClaimRequest(1, "worker-b"));

        assertTrue(claim.accepted());
        assertNotNull(claim.leaseToken());
        assertEquals(TaskExecutionStatus.RUNNING, execution.getStatus());
        assertEquals(1, execution.getAttemptCount());
        assertEquals("worker-a", execution.getWorkerIdentifier());
        assertFalse(competingClaim.accepted());
        verify(taskExecutionAttemptRepository).saveAndFlush(any(TaskExecutionAttempt.class));

        var renewed = service.heartbeat(taskExecutionId,
                new TaskLeaseHeartbeatRequest(claim.leaseToken(), "worker-a"));
        var staleHeartbeat = service.heartbeat(taskExecutionId,
                new TaskLeaseHeartbeatRequest(UUID.randomUUID(), "worker-a"));

        assertTrue(renewed.renewed());
        assertFalse(staleHeartbeat.renewed());
        verify(schedulerLockRepository, org.mockito.Mockito.times(2)).lockGlobalScheduling();
        verify(taskExecutionRepository).save(eq(execution));
    }

    @Test
    void expiredLeaseMovesTaskIntoRetryingState() {
        Workflow workflow = new Workflow("orders", null);
        workflow.update("orders", null, WorkflowStatus.ACTIVE);
        TaskDefinition definition = new TaskDefinition(workflow, "send", "NO_OP", 0, "{}", 30, 1);
        TaskExecution execution = new TaskExecution(new WorkflowExecution(workflow), definition);
        execution.transitionTo(TaskExecutionStatus.SCHEDULED, null, null);
        execution.transitionTo(TaskExecutionStatus.RUNNING, "worker-a", null);
        UUID leaseToken = UUID.randomUUID();
        execution.assignLease(leaseToken, Instant.now().minusSeconds(1));
        TaskExecutionAttempt attempt = new TaskExecutionAttempt(execution, "worker-a", leaseToken);
        when(taskExecutionAttemptRepository.findByTaskExecutionAndAttemptForUpdate(any(), eq(1)))
                .thenReturn(Optional.of(attempt));
        when(taskExecutionRepository.findExpiredLeasesForUpdate(any(), any())).thenReturn(
                java.util.List.of(execution));
        when(taskExecutionRepository.save(any(TaskExecution.class))).thenAnswer(
                invocation -> invocation.getArgument(0));
        when(taskExecutionAttemptRepository.save(any(TaskExecutionAttempt.class))).thenAnswer(
                invocation -> invocation.getArgument(0));
        ExpiredTaskLeaseRecoveryService recoveryService =
                new ExpiredTaskLeaseRecoveryService(
                        schedulerLockRepository, taskExecutionRepository, taskExecutionAttemptRepository,
                        new RetryPolicy(new WorkflowProperties()),
                        org.mockito.Mockito.mock(WorkflowMetrics.class));

        assertEquals(1, recoveryService.recoverExpiredLeases());
        assertEquals(TaskExecutionStatus.RETRYING, execution.getStatus());
        assertEquals(null, execution.getLeaseToken());
        assertEquals(com.workflow.engine.control.enums.TaskAttemptStatus.FAILED, attempt.getStatus());
        verify(schedulerLockRepository).lockGlobalScheduling();
    }
}
