package com.workflow.engine.worker.service;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.mockito.Mockito.when;

import com.workflow.engine.common.config.WorkflowProperties;
import com.workflow.engine.common.dto.HealthResponse;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.InjectMocks;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;

@ExtendWith(MockitoExtension.class)
class HealthServiceTest {
    @Mock
    private WorkflowProperties workflowProperties;

    @InjectMocks
    private HealthService healthService;

    @Test
    void reportsConfiguredRoleAndHealthyStatus() {
        when(workflowProperties.getRole()).thenReturn("worker-runtime");

        HealthResponse response = healthService.currentStatus();

        assertEquals("worker-runtime", response.role());
        assertEquals("UP", response.status());
        assertNotNull(response.timestamp());
    }
}
