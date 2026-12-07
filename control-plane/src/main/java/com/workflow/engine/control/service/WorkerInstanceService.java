package com.workflow.engine.control.service;

import com.workflow.engine.common.dto.WorkerRegistrationRequest;
import com.workflow.engine.control.entity.WorkerInstance;
import com.workflow.engine.control.exception.WorkflowNotFoundException;
import com.workflow.engine.control.repository.WorkerInstanceRepository;
import java.time.Instant;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

@Service
public class WorkerInstanceService {
    private final WorkerInstanceRepository workerInstanceRepository;

    public WorkerInstanceService(WorkerInstanceRepository workerInstanceRepository) {
        this.workerInstanceRepository = workerInstanceRepository;
    }

    @Transactional
    public void register(WorkerRegistrationRequest request) {
        Instant now = Instant.now();
        var existing = workerInstanceRepository.findByIdentifierForUpdate(request.workerIdentifier());
        WorkerInstance worker;
        if (existing.isPresent()) {
            worker = existing.get();
            worker.register(request.maxConcurrency(), now);
        } else {
            worker = new WorkerInstance(request.workerIdentifier(), request.maxConcurrency(), now);
        }
        workerInstanceRepository.save(worker);
    }

    @Transactional
    public void heartbeat(String workerIdentifier) {
        WorkerInstance worker = findForUpdate(workerIdentifier);
        worker.heartbeat(Instant.now());
    }

    @Transactional
    public void unregister(String workerIdentifier) {
        workerInstanceRepository.findByIdentifierForUpdate(workerIdentifier)
                .ifPresent(worker -> worker.markDraining(Instant.now()));
    }

    private WorkerInstance findForUpdate(String workerIdentifier) {
        return workerInstanceRepository.findByIdentifierForUpdate(workerIdentifier)
                .orElseThrow(() -> new WorkflowNotFoundException(
                        "Worker " + workerIdentifier + " is not registered"));
    }
}
