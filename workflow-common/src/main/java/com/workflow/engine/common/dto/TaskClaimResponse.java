package com.workflow.engine.common.dto;

import java.time.Instant;
import java.util.UUID;

public record TaskClaimResponse(boolean accepted, UUID leaseToken, Instant leaseExpiresAt) {
    public static TaskClaimResponse rejected() {
        return new TaskClaimResponse(false, null, null);
    }
}
