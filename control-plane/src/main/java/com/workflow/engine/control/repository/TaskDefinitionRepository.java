package com.workflow.engine.control.repository;

import com.workflow.engine.control.entity.TaskDefinition;
import java.util.Collection;
import java.util.List;
import java.util.UUID;
import org.springframework.data.domain.Page;
import org.springframework.data.domain.Pageable;
import org.springframework.data.jpa.repository.JpaRepository;

public interface TaskDefinitionRepository extends JpaRepository<TaskDefinition, UUID> {
    List<TaskDefinition> findAllByWorkflowId(UUID workflowId);

    long countByWorkflowId(UUID workflowId);

    Page<TaskDefinition> findAllByWorkflowIdOrderByPriorityDescNameAsc(UUID workflowId, Pageable pageable);

    List<TaskDefinition> findAllByIdInAndWorkflowId(Collection<UUID> ids, UUID workflowId);
}
