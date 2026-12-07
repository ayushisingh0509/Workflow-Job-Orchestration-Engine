package com.workflow.engine.control.dag;

import java.util.UUID;

public record DependencyEdge(UUID prerequisiteTaskId, UUID dependentTaskId) {
}
