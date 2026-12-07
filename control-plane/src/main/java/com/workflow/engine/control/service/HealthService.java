package com.workflow.engine.control.service;

import com.workflow.engine.common.config.WorkflowProperties;
import com.workflow.engine.common.dto.HealthResponse;
import java.time.Instant;
import org.springframework.stereotype.Service;

@Service
public class HealthService {
    private final WorkflowProperties workflowProperties;

    public HealthService(WorkflowProperties workflowProperties) {
        this.workflowProperties = workflowProperties;
    }

    public HealthResponse currentStatus() {
        return new HealthResponse(workflowProperties.getRole(), "UP", Instant.now());
    }
}
