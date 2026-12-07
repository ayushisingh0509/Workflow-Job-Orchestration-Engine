package com.workflow.engine.control.controller;

import com.workflow.engine.common.dto.WorkerRegistrationRequest;
import com.workflow.engine.control.service.WorkerInstanceService;
import io.swagger.v3.oas.annotations.Operation;
import io.swagger.v3.oas.annotations.tags.Tag;
import jakarta.validation.Valid;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.DeleteMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.PutMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;

@RestController
@RequestMapping("/internal/v1/workers")
@Tag(name = "Worker coordination (internal)", description = "Worker registration and health heartbeat endpoints.")
public class InternalWorkerController {
    private final WorkerInstanceService workerInstanceService;

    public InternalWorkerController(WorkerInstanceService workerInstanceService) {
        this.workerInstanceService = workerInstanceService;
    }

    @PostMapping
    @Operation(summary = "Register a worker")
    public ResponseEntity<Void> register(@Valid @RequestBody WorkerRegistrationRequest request) {
        workerInstanceService.register(request);
        return ResponseEntity.noContent().build();
    }

    @PutMapping("/{workerIdentifier}/heartbeat")
    @Operation(summary = "Record a worker heartbeat")
    public ResponseEntity<Void> heartbeat(@PathVariable String workerIdentifier) {
        workerInstanceService.heartbeat(workerIdentifier);
        return ResponseEntity.noContent().build();
    }

    @DeleteMapping("/{workerIdentifier}")
    @Operation(summary = "Mark a worker as draining")
    public ResponseEntity<Void> unregister(@PathVariable String workerIdentifier) {
        workerInstanceService.unregister(workerIdentifier);
        return ResponseEntity.noContent().build();
    }
}
