package com.workflow.engine.common.dto;

import java.time.Instant;

public record TaskLeaseHeartbeatResponse(boolean renewed, Instant leaseExpiresAt) {
}
