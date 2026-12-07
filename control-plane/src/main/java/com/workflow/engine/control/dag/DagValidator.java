package com.workflow.engine.control.dag;

import java.util.Collection;
import java.util.UUID;

public interface DagValidator {
    WorkflowGraph validateAndBuild(Collection<UUID> taskIds, Collection<DependencyEdge> dependencies);
}
