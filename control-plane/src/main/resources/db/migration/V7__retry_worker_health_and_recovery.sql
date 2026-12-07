ALTER TABLE task_executions ADD COLUMN next_attempt_at TIMESTAMP WITH TIME ZONE;
UPDATE task_executions
SET next_attempt_at = CURRENT_TIMESTAMP
WHERE status = 'RETRYING';
ALTER TABLE task_executions
    ADD CONSTRAINT ck_task_execution_retry_schedule
    CHECK (status <> 'RETRYING' OR next_attempt_at IS NOT NULL);

ALTER TABLE task_execution_attempts
    ADD COLUMN retryable BOOLEAN NOT NULL DEFAULT FALSE;

CREATE TABLE worker_instances (
    worker_identifier VARCHAR(200) PRIMARY KEY,
    max_concurrency INTEGER NOT NULL,
    started_at TIMESTAMP WITH TIME ZONE NOT NULL,
    last_heartbeat_at TIMESTAMP WITH TIME ZONE NOT NULL,
    status VARCHAR(24) NOT NULL,
    version BIGINT NOT NULL DEFAULT 0,
    CONSTRAINT ck_worker_instances_concurrency CHECK (max_concurrency > 0),
    CONSTRAINT ck_worker_instances_status CHECK (status IN ('ACTIVE', 'UNAVAILABLE', 'DRAINING'))
);

CREATE INDEX idx_worker_instances_health ON worker_instances (status, last_heartbeat_at);
