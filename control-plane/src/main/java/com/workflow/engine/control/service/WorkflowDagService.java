package com.workflow.engine.control.service;

import com.workflow.engine.control.dag.DagValidationService;
import com.workflow.engine.control.dag.DependencyEdge;
import com.workflow.engine.control.dag.WorkflowGraph;
import com.workflow.engine.control.repository.TaskDefinitionRepository;
import com.workflow.engine.control.repository.TaskDependencyRepository;
import java.util.UUID;
import org.springframework.stereotype.Service;

@Service
public class WorkflowDagService {
    private final TaskDefinitionRepository taskDefinitionRepository;
    private final TaskDependencyRepository taskDependencyRepository;
    private final DagValidationService dagValidationService;

    public WorkflowDagService(TaskDefinitionRepository taskDefinitionRepository,
                              TaskDependencyRepository taskDependencyRepository,
                              DagValidationService dagValidationService) {
        this.taskDefinitionRepository = taskDefinitionRepository;
        this.taskDependencyRepository = taskDependencyRepository;
        this.dagValidationService = dagValidationService;
    }

    public WorkflowGraph validateAndLoad(UUID workflowId) {
        var taskIds = taskDefinitionRepository.findAllByWorkflowId(workflowId).stream()
                .map(task -> task.getId())
                .toList();
        var dependencies = taskDependencyRepository.findAllForWorkflow(workflowId).stream()
                .map(dependency -> new DependencyEdge(
                        dependency.getParentTask().getId(), dependency.getDependentTask().getId()))
                .toList();
        return dagValidationService.validate(taskIds, dependencies);
    }
}
