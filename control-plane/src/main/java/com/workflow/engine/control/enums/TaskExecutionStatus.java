package com.workflow.engine.control.enums;

public enum TaskExecutionStatus {
    QUEUED,
    SCHEDULED,
    RUNNING,
    RETRYING,
    SUCCEEDED,
    FAILED,
    TIMED_OUT,
    SKIPPED,
    CANCELLED;

    public boolean isActive() {
        return this == QUEUED || this == SCHEDULED || this == RUNNING || this == RETRYING;
    }

    public boolean canTransitionTo(TaskExecutionStatus target) {
        if (this == target) {
            return true;
        }
        return switch (this) {
            case QUEUED -> target == SCHEDULED || target == SKIPPED || target == CANCELLED;
            case SCHEDULED -> target == RUNNING || target == SUCCEEDED || target == FAILED || target == CANCELLED;
            case RUNNING -> target == RETRYING || target == SUCCEEDED || target == FAILED
                    || target == TIMED_OUT || target == CANCELLED;
            case RETRYING -> target == SCHEDULED || target == FAILED || target == CANCELLED;
            case SUCCEEDED, FAILED, TIMED_OUT, SKIPPED, CANCELLED -> false;
        };
    }
}
