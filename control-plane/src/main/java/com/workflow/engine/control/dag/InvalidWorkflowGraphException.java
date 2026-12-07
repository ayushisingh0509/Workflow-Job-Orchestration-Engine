package com.workflow.engine.control.dag;

public class InvalidWorkflowGraphException extends IllegalArgumentException {
    public InvalidWorkflowGraphException(String message) {
        super(message);
    }
}
