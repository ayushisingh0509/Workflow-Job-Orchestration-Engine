package com.workflow.engine.control.controller;

import com.workflow.engine.control.dto.TaskDefinitionCreateRequest;
import com.workflow.engine.control.dto.TaskDefinitionResponse;
import com.workflow.engine.control.dto.PageResponse;
import com.workflow.engine.control.service.TaskDefinitionService;
import io.swagger.v3.oas.annotations.Operation;
import io.swagger.v3.oas.annotations.tags.Tag;
import jakarta.validation.Valid;
import java.net.URI;
import java.util.UUID;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;

@RestController
@RequestMapping("/api/v1/workflows/{workflowId}/tasks")
@Tag(name = "Task definitions", description = "Define workflow tasks and their DAG dependencies.")
public class TaskDefinitionController {
    private final TaskDefinitionService taskDefinitionService;

    public TaskDefinitionController(TaskDefinitionService taskDefinitionService) {
        this.taskDefinitionService = taskDefinitionService;
    }

    @PostMapping
    @Operation(summary = "Create a task definition")
    public ResponseEntity<TaskDefinitionResponse> create(
            @PathVariable UUID workflowId,
            @Valid @RequestBody TaskDefinitionCreateRequest request) {
        TaskDefinitionResponse response = taskDefinitionService.create(workflowId, request);
        return ResponseEntity.created(URI.create(
                "/api/v1/workflows/" + workflowId + "/tasks/" + response.id())).body(response);
    }

    @GetMapping
    @Operation(summary = "List task definitions")
    public PageResponse<TaskDefinitionResponse> list(
            @PathVariable UUID workflowId,
            @RequestParam(defaultValue = "0") int page,
            @RequestParam(defaultValue = "20") int size) {
        return taskDefinitionService.list(workflowId, page, size);
    }
}
