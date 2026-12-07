package com.workflow.engine.control.enums;

public enum WorkflowStatus {
    DRAFT,
    ACTIVE,
    PAUSED,
    ARCHIVED;

    public boolean canTransitionTo(WorkflowStatus target) {
        if (this == target) {
            return true;
        }
        return switch (this) {
            case DRAFT -> target == ACTIVE || target == ARCHIVED;
            case ACTIVE -> target == PAUSED || target == ARCHIVED;
            case PAUSED -> target == ACTIVE || target == ARCHIVED;
            case ARCHIVED -> false;
        };
    }

    public boolean isEditable() {
        return this == DRAFT;
    }
}
