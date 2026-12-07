package com.workflow.engine.control.controller;

import com.workflow.engine.common.dto.TaskClaimRequest;
import com.workflow.engine.common.dto.TaskClaimResponse;
import com.workflow.engine.common.dto.TaskLeaseHeartbeatRequest;
import com.workflow.engine.common.dto.TaskLeaseHeartbeatResponse;
import com.workflow.engine.control.service.TaskExecutionLeaseService;
import io.swagger.v3.oas.annotations.Operation;
import io.swagger.v3.oas.annotations.tags.Tag;
import jakarta.validation.Valid;
import java.util.UUID;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;

@RestController
@RequestMapping("/internal/v1/task-executions/{taskExecutionId}")
@Tag(name = "Worker coordination (internal)", description = "Internal worker lease and ownership endpoints.")
public class InternalTaskExecutionController {
    private final TaskExecutionLeaseService taskExecutionLeaseService;

    public InternalTaskExecutionController(TaskExecutionLeaseService taskExecutionLeaseService) {
        this.taskExecutionLeaseService = taskExecutionLeaseService;
    }

    @PostMapping("/claim")
    @Operation(summary = "Claim a scheduled task attempt")
    public ResponseEntity<TaskClaimResponse> claim(
            @PathVariable UUID taskExecutionId,
            @Valid @RequestBody TaskClaimRequest request) {
        TaskClaimResponse response = taskExecutionLeaseService.claim(taskExecutionId, request);
        return ResponseEntity.ok(response);
    }

    @PostMapping("/lease/heartbeat")
    @Operation(summary = "Renew a task execution lease")
    public ResponseEntity<TaskLeaseHeartbeatResponse> heartbeat(
            @PathVariable UUID taskExecutionId,
            @Valid @RequestBody TaskLeaseHeartbeatRequest request) {
        return ResponseEntity.ok(taskExecutionLeaseService.heartbeat(taskExecutionId, request));
    }
}
