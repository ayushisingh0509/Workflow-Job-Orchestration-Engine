package com.workflow.engine.worker;

import static org.junit.jupiter.api.Assertions.assertNotNull;

import com.workflow.engine.worker.coordination.WorkerRegistry;
import com.workflow.engine.worker.coordination.WorkerControlPlaneClient;
import com.workflow.engine.worker.execution.WorkerTaskExecutionCoordinator;
import com.workflow.engine.worker.messaging.TaskExecutionRequestListener;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.mock.mockito.MockBean;

@SpringBootTest(properties = {
        "spring.kafka.admin.auto-create=false",
        "workflow.topics.task-consumer-enabled=false"
})
class WorkerRuntimeContextTest {
    @MockBean
    private WorkerRegistry workerRegistry;

    @MockBean
    private WorkerControlPlaneClient workerControlPlaneClient;

    @Autowired
    private WorkerTaskExecutionCoordinator coordinator;

    @Autowired
    private TaskExecutionRequestListener requestListener;

    @Test
    void wiresExecutionCoordinatorAndKafkaConsumerWithoutRequiringExternalServices() {
        assertNotNull(coordinator);
        assertNotNull(requestListener);
    }
}
