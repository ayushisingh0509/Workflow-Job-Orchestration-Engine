package com.workflow.engine.control.controller;

import com.workflow.engine.control.dto.WorkflowExecutionResponse;
import com.workflow.engine.control.service.WorkflowExecutionService;
import io.swagger.v3.oas.annotations.Operation;
import io.swagger.v3.oas.annotations.tags.Tag;
import java.net.URI;
import java.util.UUID;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;

@RestController
@RequestMapping("/api/v1/workflows/{workflowId}/executions")
@Tag(name = "Workflow executions", description = "Start, inspect, and cancel workflow runs.")
public class WorkflowExecutionController {
    private final WorkflowExecutionService workflowExecutionService;

    public WorkflowExecutionController(WorkflowExecutionService workflowExecutionService) {
        this.workflowExecutionService = workflowExecutionService;
    }

    @PostMapping
    @Operation(summary = "Start a workflow execution")
    public ResponseEntity<WorkflowExecutionResponse> start(@PathVariable UUID workflowId) {
        WorkflowExecutionResponse response = workflowExecutionService.start(workflowId);
        return ResponseEntity.created(URI.create(
                "/api/v1/workflows/" + workflowId + "/executions/" + response.id())).body(response);
    }

    @GetMapping("/{executionId}")
    @Operation(summary = "Get workflow execution status")
    public WorkflowExecutionResponse get(@PathVariable UUID workflowId,
                                         @PathVariable UUID executionId) {
        return workflowExecutionService.get(workflowId, executionId);
    }

    @PostMapping("/{executionId}/cancel")
    @Operation(summary = "Cancel a workflow execution")
    public WorkflowExecutionResponse cancel(@PathVariable UUID workflowId,
                                            @PathVariable UUID executionId) {
        return workflowExecutionService.cancel(workflowId, executionId);
    }
}
