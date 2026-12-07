package com.workflow.engine.control.entity;

import com.workflow.engine.control.enums.WorkerHealthStatus;
import java.time.Instant;
import jakarta.persistence.Column;
import jakarta.persistence.Entity;
import jakarta.persistence.EnumType;
import jakarta.persistence.Enumerated;
import jakarta.persistence.Id;
import jakarta.persistence.Index;
import jakarta.persistence.Table;
import jakarta.persistence.Version;

@Entity
@Table(name = "worker_instances", indexes = {
        @Index(name = "idx_worker_instances_health", columnList = "status, last_heartbeat_at")
})
public class WorkerInstance {
    @Id
    @Column(name = "worker_identifier", nullable = false, length = 200)
    private String workerIdentifier;

    @Column(name = "max_concurrency", nullable = false)
    private int maxConcurrency;

    @Column(name = "started_at", nullable = false)
    private Instant startedAt;

    @Column(name = "last_heartbeat_at", nullable = false)
    private Instant lastHeartbeatAt;

    @Enumerated(EnumType.STRING)
    @Column(nullable = false, length = 24)
    private WorkerHealthStatus status;

    @Version
    @Column(nullable = false)
    private long version;

    protected WorkerInstance() {
    }

    public WorkerInstance(String workerIdentifier, int maxConcurrency, Instant now) {
        this.workerIdentifier = workerIdentifier;
        this.maxConcurrency = maxConcurrency;
        this.startedAt = now;
        this.lastHeartbeatAt = now;
        this.status = WorkerHealthStatus.ACTIVE;
    }

    public void register(int maxConcurrency, Instant now) {
        this.maxConcurrency = maxConcurrency;
        this.startedAt = now;
        heartbeat(now);
    }

    public void heartbeat(Instant now) {
        this.lastHeartbeatAt = now;
        this.status = WorkerHealthStatus.ACTIVE;
    }

    public void markUnavailable() {
        this.status = WorkerHealthStatus.UNAVAILABLE;
    }

    public void markDraining(Instant now) {
        this.lastHeartbeatAt = now;
        this.status = WorkerHealthStatus.DRAINING;
    }

    public String getWorkerIdentifier() {
        return workerIdentifier;
    }

    public int getMaxConcurrency() {
        return maxConcurrency;
    }

    public Instant getStartedAt() {
        return startedAt;
    }

    public Instant getLastHeartbeatAt() {
        return lastHeartbeatAt;
    }

    public WorkerHealthStatus getStatus() {
        return status;
    }

    public long getVersion() {
        return version;
    }
}
