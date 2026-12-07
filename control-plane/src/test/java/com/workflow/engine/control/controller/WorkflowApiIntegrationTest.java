package com.workflow.engine.control.controller;

import static org.hamcrest.Matchers.hasSize;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.delete;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.post;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.put;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.jsonPath;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.workflow.engine.common.dto.TaskClaimRequest;
import com.workflow.engine.common.dto.TaskClaimResponse;
import com.workflow.engine.common.dto.WorkerRegistrationRequest;
import com.workflow.engine.control.entity.TaskDefinition;
import com.workflow.engine.control.entity.TaskDependency;
import com.workflow.engine.control.entity.TaskExecution;
import com.workflow.engine.control.entity.TaskExecutionAttempt;
import com.workflow.engine.control.entity.Workflow;
import com.workflow.engine.control.entity.WorkflowExecution;
import com.workflow.engine.control.enums.ExecutionStatus;
import com.workflow.engine.control.enums.TaskExecutionStatus;
import com.workflow.engine.control.enums.WorkflowStatus;
import com.workflow.engine.control.enums.TaskAttemptStatus;
import com.workflow.engine.control.enums.WorkerHealthStatus;
import com.workflow.engine.control.repository.TaskDefinitionRepository;
import com.workflow.engine.control.repository.TaskDependencyRepository;
import com.workflow.engine.control.repository.TaskExecutionRepository;
import com.workflow.engine.control.repository.TaskExecutionAttemptRepository;
import com.workflow.engine.control.repository.WorkflowExecutionRepository;
import com.workflow.engine.control.repository.WorkflowRepository;
import com.workflow.engine.control.service.ExpiredTaskLeaseRecoveryService;
import com.workflow.engine.control.service.TaskExecutionLeaseService;
import com.workflow.engine.control.service.TaskSchedulingService;
import com.workflow.engine.control.service.WorkerHealthService;
import com.workflow.engine.control.service.WorkerInstanceService;
import java.sql.Timestamp;
import java.time.Instant;
import java.util.UUID;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.autoconfigure.web.servlet.AutoConfigureMockMvc;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.http.MediaType;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.test.context.ActiveProfiles;
import org.springframework.test.web.servlet.MockMvc;
import org.springframework.test.web.servlet.MvcResult;

@SpringBootTest
@AutoConfigureMockMvc
@ActiveProfiles("test")
class WorkflowApiIntegrationTest {
    @Autowired
    private MockMvc mockMvc;

    @Autowired
    private ObjectMapper objectMapper;

    @Autowired
    private JdbcTemplate jdbcTemplate;

    @Autowired
    private WorkflowRepository workflowRepository;

    @Autowired
    private WorkflowExecutionRepository workflowExecutionRepository;

    @Autowired
    private TaskDefinitionRepository taskDefinitionRepository;

    @Autowired
    private TaskExecutionRepository taskExecutionRepository;

    @Autowired
    private TaskExecutionAttemptRepository taskExecutionAttemptRepository;

    @Autowired
    private TaskDependencyRepository taskDependencyRepository;

    @Autowired
    private ExpiredTaskLeaseRecoveryService expiredTaskLeaseRecoveryService;

    @Autowired
    private TaskExecutionLeaseService taskExecutionLeaseService;

    @Autowired
    private TaskSchedulingService taskSchedulingService;

    @Autowired
    private WorkerHealthService workerHealthService;

    @Autowired
    private WorkerInstanceService workerInstanceService;

    @BeforeEach
    void clearDatabase() {
        jdbcTemplate.update("DELETE FROM outbox_events");
        jdbcTemplate.update("DELETE FROM processed_events");
        jdbcTemplate.update("DELETE FROM worker_instances");
        jdbcTemplate.update("DELETE FROM workflows");
    }

    @Test
    void startingWorkflowPersistsLifecycleEventInOutbox() throws Exception {
        JsonNode workflow = createWorkflow("Outbox workflow");
        UUID workflowId = UUID.fromString(workflow.get("id").asText());

        mockMvc.perform(put("/api/v1/workflows/{id}", workflowId)
                        .contentType(MediaType.APPLICATION_JSON)
                        .content("""
                                {"name":"Outbox workflow","description":null,"status":"ACTIVE","version":0}
                                """))
                .andExpect(status().isOk());

        mockMvc.perform(post("/api/v1/workflows/{workflowId}/executions", workflowId))
                .andExpect(status().isCreated())
                .andExpect(jsonPath("$.status").value("QUEUED"));
        org.junit.jupiter.api.Assertions.assertEquals(1,
                jdbcTemplate.queryForObject(
                        "SELECT COUNT(*) FROM outbox_events WHERE event_type = 'QUEUED'",
                        Integer.class));
    }

    @Test
    void publishesOpenApiDocumentWithExecutionAndProblemDetailsSchemas() throws Exception {
        mockMvc.perform(get("/api-docs"))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.paths['/api/v1/workflows/{id}'].get").exists())
                .andExpect(jsonPath("$.paths['/api/v1/workflows/{workflowId}/executions/{executionId}'].get").exists())
                .andExpect(jsonPath("$.components.schemas.ProblemDetail").exists());
    }

    @Test
    void registersHeartbeatsAndUnregistersWorkerInstances() throws Exception {
        String workerId = "worker-api-test";
        String request = objectMapper.writeValueAsString(new WorkerRegistrationRequest(workerId, 3));

        mockMvc.perform(post("/internal/v1/workers")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content(request))
                .andExpect(status().isNoContent());
        org.junit.jupiter.api.Assertions.assertEquals("ACTIVE", jdbcTemplate.queryForObject(
                "SELECT status FROM worker_instances WHERE worker_identifier = ?",
                String.class, workerId));

        mockMvc.perform(put("/internal/v1/workers/{workerId}/heartbeat", workerId))
                .andExpect(status().isNoContent());
        mockMvc.perform(delete("/internal/v1/workers/{workerId}", workerId))
                .andExpect(status().isNoContent());
        org.junit.jupiter.api.Assertions.assertEquals("DRAINING", jdbcTemplate.queryForObject(
                "SELECT status FROM worker_instances WHERE worker_identifier = ?",
                String.class, workerId));
    }

    @Test
    void detectsUnresponsiveWorkersAndRecoversTheirExpiredTasksOnlyOnce() throws Exception {
        String workerId = "worker-failure-test";
        workerInstanceService.register(new WorkerRegistrationRequest(workerId, 2));
        jdbcTemplate.update("UPDATE worker_instances SET last_heartbeat_at = ? WHERE worker_identifier = ?",
                Timestamp.from(Instant.now().minusSeconds(60)), workerId);

        Workflow workflow = new Workflow("Worker failure workflow", null);
        workflow.update(workflow.getName(), null, WorkflowStatus.ACTIVE);
        workflow = workflowRepository.saveAndFlush(workflow);
        WorkflowExecution execution = workflowExecutionRepository.saveAndFlush(new WorkflowExecution(workflow));
        execution.transitionTo(ExecutionStatus.RUNNING, null);
        execution = workflowExecutionRepository.saveAndFlush(execution);
        TaskDefinition definition = taskDefinitionRepository.saveAndFlush(
                new TaskDefinition(workflow, "work", "NO_OP", 0, "{}", 30, 2));
        TaskExecution task = new TaskExecution(execution, definition);
        task.transitionTo(TaskExecutionStatus.SCHEDULED, null, null);
        task.transitionTo(TaskExecutionStatus.RUNNING, workerId, null);
        UUID leaseToken = UUID.randomUUID();
        task.assignLease(leaseToken, Instant.now().minusSeconds(10));
        task = taskExecutionRepository.saveAndFlush(task);
        taskExecutionAttemptRepository.saveAndFlush(new TaskExecutionAttempt(task, workerId, leaseToken));

        org.junit.jupiter.api.Assertions.assertEquals(1, workerHealthService.markUnresponsiveWorkers());
        org.junit.jupiter.api.Assertions.assertEquals(WorkerHealthStatus.UNAVAILABLE,
                workerInstanceServiceStatus(workerId));

        CountDownLatch ready = new CountDownLatch(2);
        CountDownLatch start = new CountDownLatch(1);
        ExecutorService recoverers = Executors.newFixedThreadPool(2);
        try {
            Future<Integer> first = recoverers.submit(() -> recoverAfter(start, ready));
            Future<Integer> second = recoverers.submit(() -> recoverAfter(start, ready));
            org.junit.jupiter.api.Assertions.assertTrue(ready.await(5, TimeUnit.SECONDS));
            start.countDown();

            org.junit.jupiter.api.Assertions.assertEquals(
                    1, first.get(10, TimeUnit.SECONDS) + second.get(10, TimeUnit.SECONDS));
        } finally {
            recoverers.shutdownNow();
        }

        TaskExecution recovered = taskExecutionRepository.findById(task.getId()).orElseThrow();
        UUID recoveredTaskId = task.getId();
        TaskExecutionAttempt attempt = taskExecutionAttemptRepository.findAll().stream()
                .filter(candidate -> candidate.getTaskExecution().getId().equals(recoveredTaskId)
                        && candidate.getAttemptNumber() == 1)
                .findFirst()
                .orElseThrow();
        org.junit.jupiter.api.Assertions.assertEquals(TaskExecutionStatus.RETRYING, recovered.getStatus());
        org.junit.jupiter.api.Assertions.assertTrue(recovered.getNextAttemptAt().isAfter(Instant.now()));
        org.junit.jupiter.api.Assertions.assertEquals(TaskAttemptStatus.FAILED, attempt.getStatus());
        org.junit.jupiter.api.Assertions.assertTrue(attempt.isRetryable());
        org.junit.jupiter.api.Assertions.assertEquals(1, taskExecutionAttemptRepository.countByTaskExecutionId(task.getId()));
    }

    @Test
    void cancellingWorkflowRevokesRunningLeaseAndCancelsPendingTasks() throws Exception {
        Workflow workflow = new Workflow("Cancellation workflow", null);
        workflow.update(workflow.getName(), null, WorkflowStatus.ACTIVE);
        workflow = workflowRepository.saveAndFlush(workflow);
        WorkflowExecution execution = new WorkflowExecution(workflow);
        execution.transitionTo(ExecutionStatus.RUNNING, null);
        execution = workflowExecutionRepository.saveAndFlush(execution);
        TaskDefinition pendingDefinition = taskDefinitionRepository.saveAndFlush(
                new TaskDefinition(workflow, "pending", "NO_OP", 0, "{}", 30, 0));
        TaskDefinition runningDefinition = taskDefinitionRepository.saveAndFlush(
                new TaskDefinition(workflow, "running", "NO_OP", 0, "{}", 30, 0));
        TaskExecution pending = taskExecutionRepository.saveAndFlush(new TaskExecution(execution, pendingDefinition));
        TaskExecution running = new TaskExecution(execution, runningDefinition);
        running.transitionTo(TaskExecutionStatus.SCHEDULED, null, null);
        running.transitionTo(TaskExecutionStatus.RUNNING, "worker-cancel-test", null);
        UUID leaseToken = UUID.randomUUID();
        running.assignLease(leaseToken, Instant.now().plusSeconds(30));
        running = taskExecutionRepository.saveAndFlush(running);
        taskExecutionAttemptRepository.saveAndFlush(
                new TaskExecutionAttempt(running, "worker-cancel-test", leaseToken));

        mockMvc.perform(post("/api/v1/workflows/{workflowId}/executions/{executionId}/cancel",
                        workflow.getId(), execution.getId()))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.status").value("CANCELLED"));

        org.junit.jupiter.api.Assertions.assertEquals(TaskExecutionStatus.CANCELLED,
                taskExecutionRepository.findById(pending.getId()).orElseThrow().getStatus());
        TaskExecution cancelled = taskExecutionRepository.findById(running.getId()).orElseThrow();
        org.junit.jupiter.api.Assertions.assertEquals(TaskExecutionStatus.CANCELLED, cancelled.getStatus());
        org.junit.jupiter.api.Assertions.assertNull(cancelled.getLeaseToken());
        org.junit.jupiter.api.Assertions.assertFalse(taskExecutionLeaseService.heartbeat(
                running.getId(), new com.workflow.engine.common.dto.TaskLeaseHeartbeatRequest(
                        leaseToken, "worker-cancel-test")).renewed());
        UUID cancelledTaskId = running.getId();
        org.junit.jupiter.api.Assertions.assertEquals(TaskAttemptStatus.CANCELLED,
                taskExecutionAttemptRepository.findAll().stream()
                        .filter(attempt -> attempt.getTaskExecution().getId().equals(cancelledTaskId)
                                && attempt.getAttemptNumber() == 1)
                        .findFirst()
                        .orElseThrow().getStatus());
        org.junit.jupiter.api.Assertions.assertEquals(1, jdbcTemplate.queryForObject(
                "SELECT COUNT(*) FROM outbox_events WHERE event_type = 'CANCELLED'",
                Integer.class));
    }

    @Test
    void createsWorkflowTasksAndDependenciesThenUpdatesAndDeletes() throws Exception {
        JsonNode workflow = createWorkflow("Order processing");
        UUID workflowId = UUID.fromString(workflow.get("id").asText());
        org.junit.jupiter.api.Assertions.assertEquals("DRAFT", workflow.get("status").asText());
        org.junit.jupiter.api.Assertions.assertEquals(0, workflow.get("version").asLong());

        String firstTask = """
                {
                  "name": "validate-order",
                  "taskType": "http",
                  "priority": 10,
                  "configuration": {"endpoint": "https://example.test/orders"},
                  "timeoutSeconds": 30,
                  "maxRetryAttempts": 2
                }
                """;
        MvcResult firstTaskResult = mockMvc.perform(post("/api/v1/workflows/{id}/tasks", workflowId)
                        .contentType(MediaType.APPLICATION_JSON)
                        .content(firstTask))
                .andExpect(status().isCreated())
                .andExpect(jsonPath("$.configuration.endpoint").value("https://example.test/orders"))
                .andReturn();
        UUID firstTaskId = UUID.fromString(objectMapper.readTree(
                firstTaskResult.getResponse().getContentAsString()).get("id").asText());

        String secondTask = """
                {
                  "name": "reserve-stock",
                  "taskType": "java",
                  "priority": 5,
                  "configuration": {},
                  "timeoutSeconds": 60,
                  "maxRetryAttempts": 1,
                  "dependsOnTaskIds": ["%s"]
                }
                """.formatted(firstTaskId);
        mockMvc.perform(post("/api/v1/workflows/{id}/tasks", workflowId)
                        .contentType(MediaType.APPLICATION_JSON)
                        .content(secondTask))
                .andExpect(status().isCreated())
                .andExpect(jsonPath("$.dependsOnTaskIds[0]").value(firstTaskId.toString()));

        mockMvc.perform(get("/api/v1/workflows/{id}/tasks", workflowId))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.content", hasSize(2)))
                .andExpect(jsonPath("$.content[0].name").value("validate-order"))
                .andExpect(jsonPath("$.content[1].dependsOnTaskIds[0]").value(firstTaskId.toString()))
                .andExpect(jsonPath("$.totalElements").value(2));

        MvcResult workflowAfterTaskCreation = mockMvc.perform(get("/api/v1/workflows/{id}", workflowId))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.version").value(2))
                .andReturn();
        long currentVersion = objectMapper.readTree(
                workflowAfterTaskCreation.getResponse().getContentAsString()).get("version").asLong();

        mockMvc.perform(put("/api/v1/workflows/{id}", workflowId)
                        .contentType(MediaType.APPLICATION_JSON)
                        .content("""
                                {
                                  "name": "Order processing v2",
                                  "description": "Order lifecycle",
                                  "status": "ACTIVE",
                                  "version": %d
                                }
                                """.formatted(currentVersion)))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.status").value("ACTIVE"))
                .andExpect(jsonPath("$.version").value(3));

        mockMvc.perform(get("/api/v1/workflows?page=0&size=1"))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.content", hasSize(1)))
                .andExpect(jsonPath("$.totalElements").value(1));

        mockMvc.perform(delete("/api/v1/workflows/{id}", workflowId))
                .andExpect(status().isNoContent());
        org.junit.jupiter.api.Assertions.assertFalse(workflowRepository.existsById(workflowId));
    }

    @Test
    void rejectsStaleUpdatesAndInvalidTransitions() throws Exception {
        JsonNode workflow = createWorkflow("Stateful workflow");
        UUID workflowId = UUID.fromString(workflow.get("id").asText());

        mockMvc.perform(put("/api/v1/workflows/{id}", workflowId)
                        .contentType(MediaType.APPLICATION_JSON)
                        .content("""
                                {"name":"Active workflow","description":null,"status":"ACTIVE","version":0}
                                """))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.version").value(1));

        mockMvc.perform(put("/api/v1/workflows/{id}", workflowId)
                        .contentType(MediaType.APPLICATION_JSON)
                        .content("""
                                {"name":"Stale update","description":null,"status":"ACTIVE","version":0}
                                """))
                .andExpect(status().isConflict());

        mockMvc.perform(put("/api/v1/workflows/{id}", workflowId)
                        .contentType(MediaType.APPLICATION_JSON)
                        .content("""
                                {"name":"Invalid transition","description":null,"status":"DRAFT","version":1}
                                """))
                .andExpect(status().isConflict());
    }

    @Test
    void preventsDeletionWhileAnExecutionIsActive() throws Exception {
        JsonNode workflowJson = createWorkflow("Running workflow");
        UUID workflowId = UUID.fromString(workflowJson.get("id").asText());
        Workflow workflow = workflowRepository.findById(workflowId).orElseThrow();
        workflow.update(workflow.getName(), workflow.getDescription(), WorkflowStatus.ACTIVE);
        workflow = workflowRepository.saveAndFlush(workflow);
        WorkflowExecution execution = workflowExecutionRepository.save(new WorkflowExecution(workflow));
        execution.transitionTo(ExecutionStatus.RUNNING, null);
        execution = workflowExecutionRepository.saveAndFlush(execution);
        TaskDefinition taskDefinition = taskDefinitionRepository.saveAndFlush(
                new TaskDefinition(workflow, "work", "java", 0, "{}", 30, 2));
        TaskExecution taskExecution = new TaskExecution(execution, taskDefinition);
        taskExecution.transitionTo(TaskExecutionStatus.SCHEDULED, null, null);
        taskExecution.transitionTo(TaskExecutionStatus.RUNNING, "worker-1", null);
        taskExecution = taskExecutionRepository.saveAndFlush(taskExecution);
        org.junit.jupiter.api.Assertions.assertEquals(1, taskExecution.getAttemptCount());
        org.junit.jupiter.api.Assertions.assertEquals(TaskExecutionStatus.RUNNING, taskExecution.getStatus());

        mockMvc.perform(delete("/api/v1/workflows/{id}", workflowId))
                .andExpect(status().isConflict())
                .andExpect(jsonPath("$.detail").value(
                        "Workflow cannot be deleted while it has active executions"));

        org.junit.jupiter.api.Assertions.assertTrue(workflowRepository.existsById(workflowId));
    }

    @Test
    void recoversExpiredWorkerLeaseFromPersistedTaskState() throws Exception {
        JsonNode workflowJson = createWorkflow("Lease recovery workflow");
        UUID workflowId = UUID.fromString(workflowJson.get("id").asText());
        Workflow workflow = workflowRepository.findById(workflowId).orElseThrow();
        workflow.update(workflow.getName(), workflow.getDescription(), WorkflowStatus.ACTIVE);
        workflow = workflowRepository.saveAndFlush(workflow);
        WorkflowExecution execution = new WorkflowExecution(workflow);
        execution.transitionTo(ExecutionStatus.RUNNING, null);
        execution = workflowExecutionRepository.saveAndFlush(execution);
        TaskDefinition definition = taskDefinitionRepository.saveAndFlush(
                new TaskDefinition(workflow, "work", "NO_OP", 0, "{}", 30, 1));
        TaskExecution taskExecution = new TaskExecution(execution, definition);
        taskExecution.transitionTo(TaskExecutionStatus.SCHEDULED, null, null);
        taskExecution.transitionTo(TaskExecutionStatus.RUNNING, "worker-a", null);
        UUID leaseToken = UUID.randomUUID();
        taskExecution.assignLease(leaseToken, java.time.Instant.now().minusSeconds(1));
        taskExecution = taskExecutionRepository.saveAndFlush(taskExecution);
        taskExecutionAttemptRepository.saveAndFlush(
                new TaskExecutionAttempt(taskExecution, "worker-a", leaseToken));

        org.junit.jupiter.api.Assertions.assertEquals(1, expiredTaskLeaseRecoveryService.recoverExpiredLeases());

        TaskExecution recovered = taskExecutionRepository.findById(taskExecution.getId()).orElseThrow();
        org.junit.jupiter.api.Assertions.assertEquals(TaskExecutionStatus.RETRYING, recovered.getStatus());
        org.junit.jupiter.api.Assertions.assertNull(recovered.getLeaseToken());
    }

    @Test
    void concurrentWorkersCannotClaimTheSameTaskAttempt() throws Exception {
        JsonNode workflowJson = createWorkflow("Concurrent claims workflow");
        UUID workflowId = UUID.fromString(workflowJson.get("id").asText());
        Workflow workflow = workflowRepository.findById(workflowId).orElseThrow();
        workflow.update(workflow.getName(), workflow.getDescription(), WorkflowStatus.ACTIVE);
        workflow = workflowRepository.saveAndFlush(workflow);
        WorkflowExecution execution = workflowExecutionRepository.saveAndFlush(new WorkflowExecution(workflow));
        TaskDefinition definition = taskDefinitionRepository.saveAndFlush(
                new TaskDefinition(workflow, "work", "NO_OP", 0, "{}", 30, 0));
        TaskExecution taskExecution = new TaskExecution(execution, definition);
        taskExecution.transitionTo(TaskExecutionStatus.SCHEDULED, null, null);
        taskExecution = taskExecutionRepository.saveAndFlush(taskExecution);
        UUID taskExecutionId = taskExecution.getId();
        CountDownLatch ready = new CountDownLatch(2);
        CountDownLatch start = new CountDownLatch(1);
        ExecutorService workers = Executors.newFixedThreadPool(2);
        try {
            Future<TaskClaimResponse> first = workers.submit(
                    () -> claimAfter(start, ready, taskExecutionId, "worker-a"));
            Future<TaskClaimResponse> second = workers.submit(
                    () -> claimAfter(start, ready, taskExecutionId, "worker-b"));
            org.junit.jupiter.api.Assertions.assertTrue(ready.await(5, TimeUnit.SECONDS));
            start.countDown();

            int acceptedClaims = (first.get(10, TimeUnit.SECONDS).accepted() ? 1 : 0)
                    + (second.get(10, TimeUnit.SECONDS).accepted() ? 1 : 0);
            org.junit.jupiter.api.Assertions.assertEquals(1, acceptedClaims);
            org.junit.jupiter.api.Assertions.assertEquals(
                    1, taskExecutionAttemptRepository.countByTaskExecutionId(taskExecutionId));
        } finally {
            workers.shutdownNow();
        }
    }

    @Test
    void concurrentSchedulingPassesScheduleEachReadyExecutionOnlyOnce() throws Exception {
        Workflow workflow = new Workflow("Concurrent scheduling workflow", "integration test");
        workflow.update(workflow.getName(), workflow.getDescription(), WorkflowStatus.ACTIVE);
        workflow = workflowRepository.saveAndFlush(workflow);
        TaskDefinition definition = taskDefinitionRepository.saveAndFlush(
                new TaskDefinition(workflow, "work", "NO_OP", 900, "{}", 30, 0));
        workflowExecutionRepository.saveAndFlush(new WorkflowExecution(workflow));
        workflowExecutionRepository.saveAndFlush(new WorkflowExecution(workflow));

        CountDownLatch ready = new CountDownLatch(2);
        CountDownLatch start = new CountDownLatch(1);
        ExecutorService schedulers = Executors.newFixedThreadPool(2);
        try {
            Future<Integer> first = schedulers.submit(() -> scheduleAfter(start, ready));
            Future<Integer> second = schedulers.submit(() -> scheduleAfter(start, ready));
            org.junit.jupiter.api.Assertions.assertTrue(ready.await(5, TimeUnit.SECONDS));
            start.countDown();

            int scheduledTasks = first.get(10, TimeUnit.SECONDS) + second.get(10, TimeUnit.SECONDS);
            org.junit.jupiter.api.Assertions.assertEquals(2, scheduledTasks);
            org.junit.jupiter.api.Assertions.assertEquals(2, jdbcTemplate.queryForObject(
                    "SELECT COUNT(*) FROM task_executions WHERE task_definition_id = ? AND status = 'SCHEDULED'",
                    Integer.class, definition.getId()));
            org.junit.jupiter.api.Assertions.assertEquals(2, jdbcTemplate.queryForObject(
                    "SELECT COUNT(*) FROM outbox_events WHERE event_type = 'TaskExecutionRequested'",
                    Integer.class));
        } finally {
            schedulers.shutdownNow();
        }
    }

    @Test
    void refusesToActivateWorkflowWithCircularDependencies() throws Exception {
        JsonNode workflowJson = createWorkflow("Cyclic workflow");
        UUID workflowId = UUID.fromString(workflowJson.get("id").asText());
        Workflow workflow = workflowRepository.findById(workflowId).orElseThrow();
        TaskDefinition first = taskDefinitionRepository.saveAndFlush(
                new TaskDefinition(workflow, "first", "java", 0, "{}", 30, 0));
        TaskDefinition second = taskDefinitionRepository.saveAndFlush(
                new TaskDefinition(workflow, "second", "java", 0, "{}", 30, 0));
        taskDependencyRepository.saveAllAndFlush(java.util.List.of(
                new TaskDependency(first, second),
                new TaskDependency(second, first)));

        mockMvc.perform(put("/api/v1/workflows/{id}", workflowId)
                        .contentType(MediaType.APPLICATION_JSON)
                        .content("""
                                {"name":"Cyclic workflow","description":"integration test",
                                 "status":"ACTIVE","version":0}
                                """))
                .andExpect(status().isConflict())
                .andExpect(jsonPath("$.detail").value("Workflow dependencies contain a cycle"));

        org.junit.jupiter.api.Assertions.assertEquals(
                "DRAFT", workflowRepository.findById(workflowId).orElseThrow().getStatus().name());
    }

    @Test
    void rejectsDependenciesFromAnotherWorkflowAndInvalidTaskInput() throws Exception {
        UUID workflowId = UUID.fromString(createWorkflow("First workflow").get("id").asText());
        UUID otherWorkflowId = UUID.fromString(createWorkflow("Second workflow").get("id").asText());
        MvcResult task = mockMvc.perform(post("/api/v1/workflows/{id}/tasks", otherWorkflowId)
                        .contentType(MediaType.APPLICATION_JSON)
                        .content("""
                                {"name":"external","taskType":"java","priority":0,
                                 "configuration":{},"timeoutSeconds":1,"maxRetryAttempts":0}
                                """))
                .andExpect(status().isCreated())
                .andReturn();
        String externalTaskId = objectMapper.readTree(task.getResponse().getContentAsString())
                .get("id").asText();

        mockMvc.perform(post("/api/v1/workflows/{id}/tasks", workflowId)
                        .contentType(MediaType.APPLICATION_JSON)
                        .content("""
                                {"name":"invalid-dependency","taskType":"java","priority":0,
                                 "configuration":{},"timeoutSeconds":1,"maxRetryAttempts":0,
                                 "dependsOnTaskIds":["%s"]}
                                """.formatted(externalTaskId)))
                .andExpect(status().isBadRequest());

        mockMvc.perform(post("/api/v1/workflows/{id}/tasks", workflowId)
                        .contentType(MediaType.APPLICATION_JSON)
                        .content("""
                                {"name":"","taskType":"java","priority":0,
                                 "configuration":{},"timeoutSeconds":0,"maxRetryAttempts":0}
                                """))
                .andExpect(status().isBadRequest())
                .andExpect(jsonPath("$.errors").exists());
    }

    private JsonNode createWorkflow(String name) throws Exception {
        MvcResult result = mockMvc.perform(post("/api/v1/workflows")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content(objectMapper.writeValueAsString(
                                java.util.Map.of("name", name, "description", "integration test"))))
                .andExpect(status().isCreated())
                .andReturn();
        return objectMapper.readTree(result.getResponse().getContentAsString());
    }

    private TaskClaimResponse claimAfter(CountDownLatch start,
                                         CountDownLatch ready,
                                         UUID taskExecutionId,
                                         String workerIdentifier) throws Exception {
        ready.countDown();
        if (!start.await(5, TimeUnit.SECONDS)) {
            throw new IllegalStateException("Timed out waiting to start the concurrent claim test");
        }
        return taskExecutionLeaseService.claim(
                taskExecutionId, new TaskClaimRequest(1, workerIdentifier));
    }

    private int recoverAfter(CountDownLatch start, CountDownLatch ready) throws Exception {
        ready.countDown();
        if (!start.await(5, TimeUnit.SECONDS)) {
            throw new IllegalStateException("Timed out waiting to start the concurrent recovery test");
        }
        return expiredTaskLeaseRecoveryService.recoverExpiredLeases();
    }

    private WorkerHealthStatus workerInstanceServiceStatus(String workerId) {
        return WorkerHealthStatus.valueOf(jdbcTemplate.queryForObject(
                "SELECT status FROM worker_instances WHERE worker_identifier = ?",
                String.class, workerId));
    }

    private int scheduleAfter(CountDownLatch start, CountDownLatch ready) throws Exception {
        ready.countDown();
        if (!start.await(5, TimeUnit.SECONDS)) {
            throw new IllegalStateException("Timed out waiting to start the concurrent scheduling test");
        }
        return taskSchedulingService.scheduleReadyTasks().scheduledTasks();
    }
}
