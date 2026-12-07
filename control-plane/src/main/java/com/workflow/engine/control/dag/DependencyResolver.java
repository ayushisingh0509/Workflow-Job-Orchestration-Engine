package com.workflow.engine.control.dag;

import com.workflow.engine.control.enums.TaskExecutionStatus;
import java.util.List;
import java.util.Map;
import java.util.UUID;

public interface DependencyResolver {
    Map<UUID, TaskReadiness> evaluate(Map<UUID, TaskExecutionStatus> executionStatuses);

    List<UUID> getImmediatelyExecutableTaskIds(Map<UUID, TaskExecutionStatus> executionStatuses);
}
