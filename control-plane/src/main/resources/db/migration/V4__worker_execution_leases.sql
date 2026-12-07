ALTER TABLE task_executions ADD COLUMN lease_token UUID;
ALTER TABLE task_executions ADD COLUMN lease_expires_at TIMESTAMP WITH TIME ZONE;
ALTER TABLE task_executions ADD COLUMN result_details TEXT;

ALTER TABLE task_executions DROP CONSTRAINT ck_task_executions_status;
ALTER TABLE task_executions
    ADD CONSTRAINT ck_task_executions_status
    CHECK (status IN (
        'QUEUED', 'SCHEDULED', 'RUNNING', 'RETRYING', 'SUCCEEDED',
        'FAILED', 'TIMED_OUT', 'SKIPPED', 'CANCELLED'
    ));

CREATE INDEX idx_task_executions_expired_lease
    ON task_executions (status, lease_expires_at);
