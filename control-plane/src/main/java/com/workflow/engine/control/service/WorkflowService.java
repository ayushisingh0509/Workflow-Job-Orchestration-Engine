package com.workflow.engine.control.service;

import com.workflow.engine.control.dto.PageResponse;
import com.workflow.engine.control.dto.WorkflowCreateRequest;
import com.workflow.engine.control.dto.WorkflowResponse;
import com.workflow.engine.control.dto.WorkflowUpdateRequest;
import com.workflow.engine.control.entity.Workflow;
import com.workflow.engine.control.enums.ExecutionStatus;
import com.workflow.engine.control.enums.WorkflowStatus;
import com.workflow.engine.control.exception.ResourceConflictException;
import com.workflow.engine.control.exception.WorkflowNotFoundException;
import com.workflow.engine.control.repository.WorkflowExecutionRepository;
import com.workflow.engine.control.repository.WorkflowRepository;
import java.util.List;
import java.util.UUID;
import org.springframework.data.domain.Page;
import org.springframework.data.domain.PageRequest;
import org.springframework.data.domain.Sort;
import org.springframework.orm.ObjectOptimisticLockingFailureException;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

@Service
@Transactional
public class WorkflowService {
    private static final int MAX_PAGE_SIZE = 100;
    private static final List<ExecutionStatus> ACTIVE_EXECUTION_STATUSES =
            List.of(ExecutionStatus.QUEUED, ExecutionStatus.RUNNING);

    private final WorkflowRepository workflowRepository;
    private final WorkflowExecutionRepository workflowExecutionRepository;
    private final WorkflowDagService workflowDagService;

    public WorkflowService(WorkflowRepository workflowRepository,
                           WorkflowExecutionRepository workflowExecutionRepository,
                           WorkflowDagService workflowDagService) {
        this.workflowRepository = workflowRepository;
        this.workflowExecutionRepository = workflowExecutionRepository;
        this.workflowDagService = workflowDagService;
    }

    public WorkflowResponse create(WorkflowCreateRequest request) {
        Workflow workflow = workflowRepository.save(new Workflow(request.name(), request.description()));
        return toResponse(workflow);
    }

    @Transactional(readOnly = true)
    public PageResponse<WorkflowResponse> list(int page, int size) {
        int safePage = Math.max(page, 0);
        int safeSize = Math.max(1, Math.min(size, MAX_PAGE_SIZE));
        Page<Workflow> workflows = workflowRepository.findAllByOrderByCreatedAtDesc(
                PageRequest.of(safePage, safeSize, Sort.by(Sort.Direction.DESC, "createdAt")));
        return new PageResponse<>(workflows.getContent().stream().map(this::toResponse).toList(),
                workflows.getNumber(), workflows.getSize(), workflows.getTotalElements(),
                workflows.getTotalPages());
    }

    @Transactional(readOnly = true)
    public WorkflowResponse get(UUID id) {
        return toResponse(findWorkflow(id));
    }

    public WorkflowResponse update(UUID id, WorkflowUpdateRequest request) {
        Workflow workflow = findWorkflow(id);
        if (workflow.getVersion() != request.version()) {
            throw new ObjectOptimisticLockingFailureException(Workflow.class, id);
        }
        if (request.status() == WorkflowStatus.ACTIVE) {
            workflowDagService.validateAndLoad(id);
        }
        workflow.update(request.name(), request.description(), request.status());
        workflowRepository.flush();
        return toResponse(workflow);
    }

    public void delete(UUID id) {
        Workflow workflow = workflowRepository.findByIdForUpdate(id)
                .orElseThrow(() -> new WorkflowNotFoundException("Workflow " + id + " was not found"));
        if (workflowExecutionRepository.existsByWorkflowIdAndStatusIn(id, ACTIVE_EXECUTION_STATUSES)) {
            throw new ResourceConflictException("Workflow cannot be deleted while it has active executions");
        }
        workflowRepository.deleteWorkflowById(id);
    }

    private Workflow findWorkflow(UUID id) {
        return workflowRepository.findById(id)
                .orElseThrow(() -> new WorkflowNotFoundException("Workflow " + id + " was not found"));
    }

    private WorkflowResponse toResponse(Workflow workflow) {
        return new WorkflowResponse(workflow.getId(), workflow.getName(), workflow.getDescription(),
                workflow.getStatus(), workflow.getVersion(), workflow.getCreatedAt(), workflow.getUpdatedAt());
    }
}
