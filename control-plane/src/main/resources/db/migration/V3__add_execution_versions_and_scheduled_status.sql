ALTER TABLE workflow_executions ADD COLUMN version BIGINT NOT NULL DEFAULT 0;
ALTER TABLE task_executions ADD COLUMN version BIGINT NOT NULL DEFAULT 0;

ALTER TABLE task_executions DROP CONSTRAINT ck_task_executions_status;
ALTER TABLE task_executions
    ADD CONSTRAINT ck_task_executions_status
    CHECK (status IN ('QUEUED', 'SCHEDULED', 'RUNNING', 'RETRYING', 'SUCCEEDED', 'FAILED', 'SKIPPED', 'CANCELLED'));
