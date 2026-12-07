package com.workflow.engine.common.dto;

import java.time.Instant;

public record HealthResponse(String role, String status, Instant timestamp) {
}
