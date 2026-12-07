package com.workflow.engine.control.service;

import com.workflow.engine.common.config.WorkflowProperties;
import com.workflow.engine.control.dto.OutboxDispatch;
import com.workflow.engine.control.entity.OutboxEvent;
import com.workflow.engine.control.enums.OutboxStatus;
import com.workflow.engine.control.repository.OutboxEventRepository;
import java.time.Duration;
import java.time.Instant;
import java.util.List;
import org.springframework.data.domain.PageRequest;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

@Service
public class OutboxClaimService {
    private final OutboxEventRepository outboxEventRepository;
    private final WorkflowProperties workflowProperties;

    public OutboxClaimService(OutboxEventRepository outboxEventRepository,
                              WorkflowProperties workflowProperties) {
        this.outboxEventRepository = outboxEventRepository;
        this.workflowProperties = workflowProperties;
    }

    @Transactional
    public List<OutboxDispatch> claimBatch() {
        var outboxProperties = workflowProperties.getOutbox();
        List<OutboxEvent> events = outboxEventRepository.findClaimable(
                OutboxStatus.PENDING,
                OutboxStatus.IN_FLIGHT,
                Instant.now(),
                PageRequest.of(0, outboxProperties.getBatchSize()));
        Duration lease = Duration.ofMillis(outboxProperties.getLeaseMs());
        return events.stream()
                .map(event -> {
                    event.claim(lease);
                    return new OutboxDispatch(event.getEventId(), event.getClaimToken(), event.getTopic(),
                            event.getMessageKey(), event.getPayload(), event.getAttempts());
                })
                .toList();
    }
}
