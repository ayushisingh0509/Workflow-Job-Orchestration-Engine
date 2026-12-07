package com.workflow.engine.control.controller;

import com.workflow.engine.control.dto.PageResponse;
import com.workflow.engine.control.dto.WorkflowCreateRequest;
import com.workflow.engine.control.dto.WorkflowResponse;
import com.workflow.engine.control.dto.WorkflowUpdateRequest;
import com.workflow.engine.control.service.WorkflowService;
import jakarta.validation.Valid;
import io.swagger.v3.oas.annotations.Operation;
import io.swagger.v3.oas.annotations.tags.Tag;
import java.net.URI;
import java.util.UUID;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.DeleteMapping;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.PutMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;

@RestController
@RequestMapping("/api/v1/workflows")
@Tag(name = "Workflows", description = "Create, update, inspect, and delete workflow definitions.")
public class WorkflowController {
    private final WorkflowService workflowService;

    public WorkflowController(WorkflowService workflowService) {
        this.workflowService = workflowService;
    }

    @PostMapping
    @Operation(summary = "Create a workflow definition")
    public ResponseEntity<WorkflowResponse> create(@Valid @RequestBody WorkflowCreateRequest request) {
        WorkflowResponse response = workflowService.create(request);
        return ResponseEntity.created(URI.create("/api/v1/workflows/" + response.id())).body(response);
    }

    @GetMapping
    @Operation(summary = "List workflow definitions")
    public PageResponse<WorkflowResponse> list(
            @RequestParam(defaultValue = "0") int page,
            @RequestParam(defaultValue = "20") int size) {
        return workflowService.list(page, size);
    }

    @GetMapping("/{id}")
    @Operation(summary = "Get a workflow definition")
    public WorkflowResponse get(@PathVariable UUID id) {
        return workflowService.get(id);
    }

    @PutMapping("/{id}")
    @Operation(summary = "Update a workflow definition")
    public WorkflowResponse update(@PathVariable UUID id,
                                   @Valid @RequestBody WorkflowUpdateRequest request) {
        return workflowService.update(id, request);
    }

    @DeleteMapping("/{id}")
    @Operation(summary = "Delete a workflow definition")
    public ResponseEntity<Void> delete(@PathVariable UUID id) {
        workflowService.delete(id);
        return ResponseEntity.noContent().build();
    }
}
