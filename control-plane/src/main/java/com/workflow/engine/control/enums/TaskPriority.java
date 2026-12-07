package com.workflow.engine.control.enums;

public enum TaskPriority {
    CRITICAL(750, 4),
    HIGH(500, 3),
    NORMAL(250, 2),
    LOW(0, 1);

    private final int minimumScore;
    private final int schedulingRank;

    TaskPriority(int minimumScore, int schedulingRank) {
        this.minimumScore = minimumScore;
        this.schedulingRank = schedulingRank;
    }

    public int getSchedulingRank() {
        return schedulingRank;
    }

    public static TaskPriority fromScore(int score) {
        if (score >= CRITICAL.minimumScore) {
            return CRITICAL;
        }
        if (score >= HIGH.minimumScore) {
            return HIGH;
        }
        if (score >= NORMAL.minimumScore) {
            return NORMAL;
        }
        return LOW;
    }
}
