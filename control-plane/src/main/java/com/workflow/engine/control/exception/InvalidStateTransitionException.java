package com.workflow.engine.control.exception;

public class InvalidStateTransitionException extends IllegalStateException {
    public InvalidStateTransitionException(String message) {
        super(message);
    }
}
