package com.workflow.engine.control.entity;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

import com.workflow.engine.control.enums.WorkflowStatus;
import org.junit.jupiter.api.Test;

class WorkflowStateTest {
    @Test
    void allowsOnlyDefinedWorkflowTransitions() {
        Workflow workflow = new Workflow("orders", null);

        workflow.update("orders", null, WorkflowStatus.ACTIVE);

        assertEquals(WorkflowStatus.ACTIVE, workflow.getStatus());
        assertThrows(IllegalStateException.class,
                () -> workflow.update("orders", null, WorkflowStatus.DRAFT));
    }

    @Test
    void archivedWorkflowCannotBeEdited() {
        Workflow workflow = new Workflow("orders", null);
        workflow.update("orders", null, WorkflowStatus.ARCHIVED);

        assertThrows(IllegalStateException.class,
                () -> workflow.update("renamed", null, WorkflowStatus.ARCHIVED));
    }
}
