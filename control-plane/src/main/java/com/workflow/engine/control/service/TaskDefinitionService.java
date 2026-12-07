package com.workflow.engine.control.service;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.core.type.TypeReference;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.workflow.engine.control.dto.PageResponse;
import com.workflow.engine.control.dto.TaskDefinitionCreateRequest;
import com.workflow.engine.control.dto.TaskDefinitionResponse;
import com.workflow.engine.control.entity.TaskDefinition;
import com.workflow.engine.control.entity.TaskDependency;
import com.workflow.engine.control.entity.Workflow;
import com.workflow.engine.control.exception.InvalidRequestException;
import com.workflow.engine.control.exception.WorkflowNotFoundException;
import com.workflow.engine.control.repository.TaskDefinitionRepository;
import com.workflow.engine.control.repository.TaskDependencyRepository;
import com.workflow.engine.control.repository.WorkflowRepository;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import org.springframework.data.domain.Page;
import org.springframework.data.domain.PageRequest;
import org.springframework.data.domain.Sort;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

@Service
@Transactional
public class TaskDefinitionService {
    private static final int MAX_PAGE_SIZE = 100;
    private static final TypeReference<Map<String, Object>> CONFIGURATION_TYPE = new TypeReference<>() {
    };

    private final WorkflowRepository workflowRepository;
    private final TaskDefinitionRepository taskDefinitionRepository;
    private final TaskDependencyRepository taskDependencyRepository;
    private final ObjectMapper objectMapper;

    public TaskDefinitionService(WorkflowRepository workflowRepository,
                                 TaskDefinitionRepository taskDefinitionRepository,
                                 TaskDependencyRepository taskDependencyRepository,
                                 ObjectMapper objectMapper) {
        this.workflowRepository = workflowRepository;
        this.taskDefinitionRepository = taskDefinitionRepository;
        this.taskDependencyRepository = taskDependencyRepository;
        this.objectMapper = objectMapper;
    }

    public TaskDefinitionResponse create(UUID workflowId, TaskDefinitionCreateRequest request) {
        Workflow workflow = workflowRepository.findById(workflowId)
                .orElseThrow(() -> new WorkflowNotFoundException("Workflow " + workflowId + " was not found"));
        if (!workflow.getStatus().isEditable()) {
            throw new InvalidRequestException("Tasks can only be added to workflows in DRAFT status");
        }

        List<UUID> dependencyIds = request.dependsOnTaskIds() == null
                ? List.of() : request.dependsOnTaskIds();
        if (new HashSet<>(dependencyIds).size() != dependencyIds.size()) {
            throw new InvalidRequestException("dependsOnTaskIds must not contain duplicates");
        }
        List<TaskDefinition> parents = dependencyIds.isEmpty()
                ? List.of()
                : taskDefinitionRepository.findAllByIdInAndWorkflowId(dependencyIds, workflowId);
        if (parents.size() != dependencyIds.size()) {
            throw new InvalidRequestException(
                    "Every dependency must identify a task in the same workflow");
        }

        TaskDefinition task = taskDefinitionRepository.saveAndFlush(new TaskDefinition(
                workflow,
                request.name(),
                request.taskType(),
                request.priority(),
                serializeConfiguration(request.configuration()),
                request.timeoutSeconds(),
                request.maxRetryAttempts()));

        List<TaskDependency> dependencies = parents.stream()
                .map(parent -> new TaskDependency(parent, task))
                .toList();
        if (!dependencies.isEmpty()) {
            taskDependencyRepository.saveAll(dependencies);
        }
        workflow.markDefinitionChanged();
        workflowRepository.flush();

        return toResponse(task, dependencyIds);
    }

    @Transactional(readOnly = true)
    public PageResponse<TaskDefinitionResponse> list(UUID workflowId, int page, int size) {
        if (!workflowRepository.existsById(workflowId)) {
            throw new WorkflowNotFoundException("Workflow " + workflowId + " was not found");
        }
        int safePage = Math.max(page, 0);
        int safeSize = Math.max(1, Math.min(size, MAX_PAGE_SIZE));
        Page<TaskDefinition> taskPage = taskDefinitionRepository
                .findAllByWorkflowIdOrderByPriorityDescNameAsc(workflowId,
                        PageRequest.of(safePage, safeSize,
                                Sort.by(Sort.Direction.DESC, "priority").and(Sort.by("name"))));
        List<TaskDefinition> tasks = taskPage.getContent();
        if (tasks.isEmpty()) {
            return new PageResponse<>(List.of(), taskPage.getNumber(), taskPage.getSize(),
                    taskPage.getTotalElements(), taskPage.getTotalPages());
        }
        Map<UUID, List<UUID>> dependencyIdsByTaskId = new HashMap<>();
        taskDependencyRepository.findAllByDependentTaskIdIn(
                        tasks.stream().map(TaskDefinition::getId).toList())
                .forEach(dependency -> dependencyIdsByTaskId
                        .computeIfAbsent(dependency.getDependentTask().getId(), ignored -> new ArrayList<>())
                        .add(dependency.getParentTask().getId()));
        List<TaskDefinitionResponse> content = tasks.stream()
                .map(task -> toResponse(task,
                        dependencyIdsByTaskId.getOrDefault(task.getId(), List.of())))
                .toList();
        return new PageResponse<>(content, taskPage.getNumber(), taskPage.getSize(),
                taskPage.getTotalElements(), taskPage.getTotalPages());
    }

    private String serializeConfiguration(Map<String, Object> configuration) {
        try {
            return objectMapper.writeValueAsString(configuration == null ? Map.of() : configuration);
        } catch (JsonProcessingException exception) {
            throw new InvalidRequestException("Task configuration must be valid JSON data");
        }
    }

    private TaskDefinitionResponse toResponse(TaskDefinition task, List<UUID> dependencyIds) {
        try {
            Map<String, Object> configuration = objectMapper.readValue(
                    task.getConfiguration(), CONFIGURATION_TYPE);
            return new TaskDefinitionResponse(task.getId(), task.getWorkflow().getId(), task.getName(),
                    task.getTaskType(), task.getPriority(), configuration, task.getTimeoutSeconds(),
                    task.getMaxRetryAttempts(), dependencyIds);
        } catch (JsonProcessingException exception) {
            throw new IllegalStateException("Stored task configuration is not valid JSON", exception);
        }
    }
}
