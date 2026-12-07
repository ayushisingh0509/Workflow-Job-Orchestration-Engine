package com.workflow.engine.control.dag;

import java.util.Collection;
import java.util.UUID;
import org.springframework.stereotype.Service;

@Service
public class DagValidationService {
    private final DagValidator dagValidator;

    public DagValidationService(DagValidator dagValidator) {
        this.dagValidator = dagValidator;
    }

    public WorkflowGraph validate(Collection<UUID> taskIds, Collection<DependencyEdge> dependencies) {
        return dagValidator.validateAndBuild(taskIds, dependencies);
    }
}
