package com.workflow.engine.control.dag;

public enum TaskReadiness {
    READY,
    WAITING,
    BLOCKED,
    IN_PROGRESS,
    CLAIMED,
    COMPLETED
}
