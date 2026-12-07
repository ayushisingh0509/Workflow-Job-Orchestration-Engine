package com.workflow.engine.control.entity;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertThrows;

import com.workflow.engine.control.enums.TaskExecutionStatus;
import com.workflow.engine.control.enums.WorkflowStatus;
import com.workflow.engine.control.exception.InvalidStateTransitionException;
import org.junit.jupiter.api.Test;

class TaskExecutionStateTest {
    @Test
    void tracksAttemptsAndPreventsRetriesBeyondDefinitionLimit() {
        Workflow workflow = new Workflow("orders", null);
        workflow.update("orders", null, WorkflowStatus.ACTIVE);
        TaskDefinition definition = new TaskDefinition(workflow, "send", "http", 0, "{}", 30, 1);
        WorkflowExecution workflowExecution = new WorkflowExecution(workflow);
        TaskExecution execution = new TaskExecution(workflowExecution, definition);

        execution.transitionTo(TaskExecutionStatus.SCHEDULED, null, null);
        execution.transitionTo(TaskExecutionStatus.RUNNING, "worker-1", null);
        execution.transitionTo(TaskExecutionStatus.RUNNING, "worker-1", null);
        assertEquals(1, execution.getAttemptCount());
        execution.transitionTo(TaskExecutionStatus.RETRYING, "worker-1", "temporary failure");
        execution.transitionTo(TaskExecutionStatus.SCHEDULED, null, null);
        execution.transitionTo(TaskExecutionStatus.RUNNING, "worker-2", null);

        assertEquals(2, execution.getAttemptCount());
        assertThrows(InvalidStateTransitionException.class,
                () -> execution.transitionTo(TaskExecutionStatus.RETRYING, "worker-2", "temporary failure"));
    }

    @Test
    void recordsCompletionAndRejectsTransitionFromTerminalState() {
        Workflow workflow = new Workflow("orders", null);
        workflow.update("orders", null, WorkflowStatus.ACTIVE);
        TaskDefinition definition = new TaskDefinition(workflow, "send", "http", 0, "{}", 30, 0);
        TaskExecution execution = new TaskExecution(new WorkflowExecution(workflow), definition);
        execution.transitionTo(TaskExecutionStatus.SCHEDULED, null, null);
        execution.transitionTo(TaskExecutionStatus.RUNNING, "worker-1", null);
        execution.transitionTo(TaskExecutionStatus.SUCCEEDED, "worker-1", null);

        assertNotNull(execution.getStartedAt());
        assertNotNull(execution.getCompletedAt());
        assertThrows(InvalidStateTransitionException.class,
                () -> execution.transitionTo(TaskExecutionStatus.RUNNING, "worker-2", null));
    }
}
