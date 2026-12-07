package com.workflow.engine.control.dto;

import com.workflow.engine.control.enums.WorkflowStatus;
import jakarta.validation.constraints.NotBlank;
import jakarta.validation.constraints.NotNull;
import jakarta.validation.constraints.Size;
import io.swagger.v3.oas.annotations.media.Schema;

@Schema(description = "Workflow definition changes guarded by the current optimistic-lock version.")
public record WorkflowUpdateRequest(
        @NotBlank @Size(max = 160) String name,
        @Size(max = 4000) String description,
        @NotNull WorkflowStatus status,
        @NotNull Long version) {
}
