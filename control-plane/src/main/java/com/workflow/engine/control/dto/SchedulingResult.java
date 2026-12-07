package com.workflow.engine.control.dto;

public record SchedulingResult(int scheduledTasks, int waitingForCapacity, int skippedTasks) {
}
