package com.workflow.engine.worker.dto;

import java.time.Instant;

public record WorkerRegistration(
        String workerIdentifier,
        String status,
        int maxConcurrency,
        Instant startedAt,
        Instant lastHeartbeatAt) {
}
