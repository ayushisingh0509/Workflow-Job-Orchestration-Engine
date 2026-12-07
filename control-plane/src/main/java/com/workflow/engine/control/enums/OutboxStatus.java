package com.workflow.engine.control.enums;

public enum OutboxStatus {
    PENDING,
    IN_FLIGHT,
    PUBLISHED,
    DEAD_LETTERED
}
