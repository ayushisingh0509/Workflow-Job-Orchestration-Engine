package com.workflow.engine.control.integration;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.post;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.put;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.workflow.engine.common.config.WorkflowProperties;
import com.workflow.engine.common.dto.TaskClaimRequest;
import com.workflow.engine.common.dto.TaskLeaseHeartbeatRequest;
import com.workflow.engine.common.event.TaskExecutionRequestEvent;
import com.workflow.engine.common.messaging.KafkaEventCodec;
import com.workflow.engine.control.ControlPlaneApplication;
import com.workflow.engine.control.entity.TaskExecution;
import com.workflow.engine.control.enums.ExecutionStatus;
import com.workflow.engine.control.enums.TaskExecutionStatus;
import com.workflow.engine.control.repository.TaskExecutionAttemptRepository;
import com.workflow.engine.control.repository.TaskExecutionRepository;
import com.workflow.engine.control.repository.WorkflowExecutionRepository;
import com.workflow.engine.control.messaging.OutboxPublisher;
import com.workflow.engine.control.service.TaskExecutionLeaseService;
import com.workflow.engine.control.service.TaskSchedulingService;
import com.workflow.engine.worker.coordination.WorkerControlPlaneClient;
import com.workflow.engine.worker.execution.NoOpTaskExecutor;
import com.workflow.engine.worker.execution.TaskExecutorRegistry;
import com.workflow.engine.worker.execution.WorkerTaskExecutionCoordinator;
import com.workflow.engine.worker.messaging.TaskExecutionResultPublisher;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.UUID;
import org.apache.kafka.clients.consumer.Consumer;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.autoconfigure.web.servlet.AutoConfigureMockMvc;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.http.MediaType;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.test.context.EmbeddedKafka;
import org.springframework.kafka.test.EmbeddedKafkaBroker;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.test.annotation.DirtiesContext;
import org.springframework.test.web.servlet.MockMvc;
import org.springframework.test.web.servlet.MvcResult;
import org.springframework.test.context.ActiveProfiles;
import org.mockito.Mockito;

@SpringBootTest(
        classes = ControlPlaneApplication.class,
        properties = {
                "spring.datasource.url=jdbc:h2:mem:workflow-e2e;MODE=PostgreSQL;DB_CLOSE_DELAY=-1;DATABASE_TO_LOWER=TRUE",
                "spring.datasource.username=sa",
                "spring.datasource.password=",
                "spring.datasource.driver-class-name=org.h2.Driver",
                "spring.jpa.open-in-view=false",
                "spring.jpa.hibernate.ddl-auto=validate",
                "spring.flyway.enabled=true",
                "spring.kafka.admin.auto-create=false",
                "spring.kafka.consumer.auto-offset-reset=earliest",
                "workflow.scheduler.enabled=false",
                "workflow.outbox.enabled=false",
                "workflow.worker.lease-recovery-enabled=false",
                "workflow.worker.health-monitor-enabled=false",
                "workflow.topics.result-consumer-enabled=true",
                "workflow.topics.control-plane-consumer-group=workflow-e2e-control-plane"
        })
@AutoConfigureMockMvc
@ActiveProfiles("test")
@EmbeddedKafka(
        partitions = 1,
        topics = {"task-execution-requests", "task-execution-results", "workflow-lifecycle-events"},
        bootstrapServersProperty = "spring.kafka.bootstrap-servers")
@DirtiesContext(classMode = DirtiesContext.ClassMode.AFTER_CLASS)
class WorkflowKafkaEndToEndIntegrationTest {
    private static final String WORKER_ID = "e2e-worker";

    @Autowired
    private MockMvc mockMvc;
    @Autowired
    private ObjectMapper objectMapper;
    @Autowired
    private KafkaEventCodec eventCodec;
    @Autowired
    private EmbeddedKafkaBroker embeddedKafka;
    @Autowired
    private KafkaTemplate<String, String> kafkaTemplate;
    @Autowired
    private JdbcTemplate jdbcTemplate;
    @Autowired
    private TaskSchedulingService taskSchedulingService;
    @Autowired
    private OutboxPublisher outboxPublisher;
    @Autowired
    private TaskExecutionLeaseService taskExecutionLeaseService;
    @Autowired
    private TaskExecutionRepository taskExecutionRepository;
    @Autowired
    private TaskExecutionAttemptRepository taskExecutionAttemptRepository;
    @Autowired
    private WorkflowExecutionRepository workflowExecutionRepository;

    @Test
    void createsSchedulesExecutesAndCompletesDependentTasksThroughKafka() throws Exception {
        jdbcTemplate.update("DELETE FROM outbox_events");
        jdbcTemplate.update("DELETE FROM processed_events");
        jdbcTemplate.update("DELETE FROM worker_instances");
        jdbcTemplate.update("DELETE FROM workflows");

        JsonNode workflow = createWorkflow();
        UUID workflowId = UUID.fromString(workflow.get("id").asText());
        UUID firstTaskId = createTask(workflowId, "first", List.of());
        UUID secondTaskId = createTask(workflowId, "second", List.of(firstTaskId));
        activateWorkflow(workflowId);
        UUID workflowExecutionId = startExecution(workflowId);

        WorkflowProperties workerProperties = new WorkflowProperties();
        workerProperties.getWorker().setIdentifier(WORKER_ID);
        workerProperties.getWorker().setLeaseDurationMs(10_000);
        workerProperties.getWorker().setLeaseHeartbeatIntervalMs(1_000);
        WorkerControlPlaneClient workerControlPlane = Mockito.mock(WorkerControlPlaneClient.class);
        Mockito.when(workerControlPlane.claim(Mockito.any(), Mockito.eq(WORKER_ID)))
                .thenAnswer(invocation -> {
                    TaskExecutionRequestEvent event = invocation.getArgument(0);
                    return taskExecutionLeaseService.claim(event.taskExecutionId(),
                            new TaskClaimRequest(event.attempt(), WORKER_ID));
                });
        Mockito.when(workerControlPlane.heartbeat(Mockito.any(), Mockito.eq(WORKER_ID), Mockito.any()))
                .thenAnswer(invocation -> {
                    TaskExecutionRequestEvent event = invocation.getArgument(0);
                    UUID leaseToken = invocation.getArgument(2);
                    return taskExecutionLeaseService.heartbeat(event.taskExecutionId(),
                            new TaskLeaseHeartbeatRequest(leaseToken, WORKER_ID));
                });
        WorkerTaskExecutionCoordinator worker = new WorkerTaskExecutionCoordinator(
                workerControlPlane,
                new TaskExecutorRegistry(List.of(new NoOpTaskExecutor())),
                new TaskExecutionResultPublisher(kafkaTemplate, eventCodec, workerProperties),
                workerProperties,
                new io.micrometer.core.instrument.simple.SimpleMeterRegistry());
        worker.start();

        Properties consumerProperties = new Properties();
        consumerProperties.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, embeddedKafka.getBrokersAsString());
        consumerProperties.put(ConsumerConfig.GROUP_ID_CONFIG, "e2e-worker-" + UUID.randomUUID());
        consumerProperties.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class);
        consumerProperties.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class);
        consumerProperties.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");
        consumerProperties.put(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, false);

        try (Consumer<String, String> consumer = new KafkaConsumer<>(consumerProperties)) {
            consumer.subscribe(List.of("task-execution-requests"));

            assertEquals(1, taskSchedulingService.scheduleReadyTasks().scheduledTasks());
            assertTrue(outboxPublisher.publishBatch() > 0);
            executeNextRequest(consumer, worker);
            awaitTaskStatus(firstTaskId, workflowExecutionId, TaskExecutionStatus.SUCCEEDED);

            assertEquals(1, taskSchedulingService.scheduleReadyTasks().scheduledTasks());
            assertTrue(outboxPublisher.publishBatch() > 0);
            executeNextRequest(consumer, worker);
            awaitTaskStatus(secondTaskId, workflowExecutionId, TaskExecutionStatus.SUCCEEDED);
        } finally {
            worker.stop();
        }

        assertEquals(ExecutionStatus.SUCCEEDED,
                workflowExecutionRepository.findById(workflowExecutionId).orElseThrow().getStatus());
        assertEquals(1, taskExecutionAttemptRepository.countByTaskExecutionId(taskExecutionId(firstTaskId,
                workflowExecutionId)));
        assertEquals(1, taskExecutionAttemptRepository.countByTaskExecutionId(taskExecutionId(secondTaskId,
                workflowExecutionId)));

        mockMvc.perform(get("/api/v1/workflows/{workflowId}/executions/{executionId}",
                        workflowId, workflowExecutionId))
                .andExpect(status().isOk())
                .andExpect(org.springframework.test.web.servlet.result.MockMvcResultMatchers
                        .jsonPath("$.status").value("SUCCEEDED"));
    }

    private JsonNode createWorkflow() throws Exception {
        MvcResult response = mockMvc.perform(post("/api/v1/workflows")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content("""
                                {"name":"Kafka end-to-end"}
                                """))
                .andExpect(status().isCreated())
                .andReturn();
        return objectMapper.readTree(response.getResponse().getContentAsString());
    }

    private UUID createTask(UUID workflowId, String name, List<UUID> dependencies) throws Exception {
        MvcResult response = mockMvc.perform(post("/api/v1/workflows/{workflowId}/tasks", workflowId)
                        .contentType(MediaType.APPLICATION_JSON)
                        .content(objectMapper.writeValueAsString(Map.of(
                                "name", name,
                                "taskType", "NO_OP",
                                "priority", 10,
                                "configuration", Map.of(),
                                "timeoutSeconds", 10,
                                "maxRetryAttempts", 0,
                                "dependsOnTaskIds", dependencies))))
                .andExpect(status().isCreated())
                .andReturn();
        return UUID.fromString(objectMapper.readTree(response.getResponse().getContentAsString())
                .get("id").asText());
    }

    private void activateWorkflow(UUID workflowId) throws Exception {
        JsonNode current = objectMapper.readTree(mockMvc.perform(get("/api/v1/workflows/{id}", workflowId))
                .andExpect(status().isOk()).andReturn().getResponse().getContentAsString());
        mockMvc.perform(put("/api/v1/workflows/{id}", workflowId)
                        .contentType(MediaType.APPLICATION_JSON)
                        .content(objectMapper.writeValueAsString(Map.of(
                                "name", current.get("name").asText(),
                                "status", "ACTIVE",
                                "version", current.get("version").asLong()))))
                .andExpect(status().isOk());
    }

    private UUID startExecution(UUID workflowId) throws Exception {
        MvcResult response = mockMvc.perform(post("/api/v1/workflows/{workflowId}/executions", workflowId))
                .andExpect(status().isCreated())
                .andReturn();
        return UUID.fromString(objectMapper.readTree(response.getResponse().getContentAsString())
                .get("id").asText());
    }

    private void executeNextRequest(Consumer<String, String> consumer,
                                    WorkerTaskExecutionCoordinator worker) throws Exception {
        long deadline = System.nanoTime() + Duration.ofSeconds(15).toNanos();
        while (System.nanoTime() < deadline) {
            for (ConsumerRecord<String, String> record : consumer.poll(Duration.ofMillis(200))) {
                worker.handle(objectMapper.readValue(record.value(), TaskExecutionRequestEvent.class));
                return;
            }
        }
        throw new AssertionError("Timed out waiting for a task execution request on Kafka");
    }

    private void awaitTaskStatus(UUID taskDefinitionId,
                                 UUID workflowExecutionId,
                                 TaskExecutionStatus expectedStatus) throws InterruptedException {
        long deadline = System.nanoTime() + Duration.ofSeconds(15).toNanos();
        while (System.nanoTime() < deadline) {
            TaskExecution task = taskExecutionRepository.findAllByWorkflowExecutionId(workflowExecutionId).stream()
                    .filter(candidate -> candidate.getTaskDefinition().getId().equals(taskDefinitionId))
                    .findFirst()
                    .orElse(null);
            if (task != null && task.getStatus() == expectedStatus) {
                return;
            }
            Thread.sleep(50);
        }
        throw new AssertionError("Task " + taskDefinitionId + " did not reach " + expectedStatus);
    }

    private UUID taskExecutionId(UUID taskDefinitionId, UUID workflowExecutionId) {
        return taskExecutionRepository.findAllByWorkflowExecutionId(workflowExecutionId).stream()
                .filter(task -> task.getTaskDefinition().getId().equals(taskDefinitionId))
                .map(TaskExecution::getId)
                .findFirst()
                .orElseThrow();
    }
}
