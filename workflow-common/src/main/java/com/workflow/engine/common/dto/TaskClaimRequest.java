package com.workflow.engine.common.dto;

import jakarta.validation.constraints.Min;
import jakarta.validation.constraints.NotBlank;
import java.util.UUID;

public record TaskClaimRequest(
        @Min(1) int attempt,
        @NotBlank String workerIdentifier) {
}
