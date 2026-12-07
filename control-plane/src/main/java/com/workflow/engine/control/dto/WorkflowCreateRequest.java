package com.workflow.engine.control.dto;

import jakarta.validation.constraints.NotBlank;
import jakarta.validation.constraints.Size;
import io.swagger.v3.oas.annotations.media.Schema;

@Schema(description = "A new workflow definition in the DRAFT state.")
public record WorkflowCreateRequest(
        @NotBlank @Size(max = 160) String name,
        @Size(max = 4000) String description) {
}
