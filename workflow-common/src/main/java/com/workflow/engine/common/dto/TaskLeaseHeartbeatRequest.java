package com.workflow.engine.common.dto;

import jakarta.validation.constraints.NotBlank;
import jakarta.validation.constraints.NotNull;
import java.util.UUID;

public record TaskLeaseHeartbeatRequest(
        @NotNull UUID leaseToken,
        @NotBlank String workerIdentifier) {
}
