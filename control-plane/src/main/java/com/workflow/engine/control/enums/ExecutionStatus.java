package com.workflow.engine.control.enums;

public enum ExecutionStatus {
    QUEUED,
    RUNNING,
    SUCCEEDED,
    FAILED,
    CANCELLED;

    public boolean isActive() {
        return this == QUEUED || this == RUNNING;
    }

    public boolean canTransitionTo(ExecutionStatus target) {
        if (this == target) {
            return true;
        }
        return switch (this) {
            case QUEUED -> target == RUNNING || target == SUCCEEDED || target == FAILED || target == CANCELLED;
            case RUNNING -> target == SUCCEEDED || target == FAILED || target == CANCELLED;
            case SUCCEEDED, FAILED, CANCELLED -> false;
        };
    }
}
