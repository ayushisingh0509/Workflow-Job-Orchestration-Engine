CREATE TABLE task_execution_attempts (
    id UUID PRIMARY KEY,
    task_execution_id UUID NOT NULL REFERENCES task_executions (id) ON DELETE CASCADE,
    attempt_number INTEGER NOT NULL,
    status VARCHAR(24) NOT NULL,
    worker_identifier VARCHAR(200) NOT NULL,
    lease_token UUID NOT NULL,
    started_at TIMESTAMP WITH TIME ZONE NOT NULL,
    completed_at TIMESTAMP WITH TIME ZONE,
    result_details TEXT,
    error_details TEXT,
    version BIGINT NOT NULL DEFAULT 0,
    CONSTRAINT uk_task_execution_attempt_number UNIQUE (task_execution_id, attempt_number),
    CONSTRAINT ck_task_execution_attempt_status
        CHECK (status IN ('RUNNING', 'SUCCEEDED', 'FAILED', 'TIMED_OUT', 'CANCELLED')),
    CONSTRAINT ck_task_execution_attempt_number CHECK (attempt_number > 0)
);

CREATE INDEX idx_task_execution_attempt_execution
    ON task_execution_attempts (task_execution_id);
