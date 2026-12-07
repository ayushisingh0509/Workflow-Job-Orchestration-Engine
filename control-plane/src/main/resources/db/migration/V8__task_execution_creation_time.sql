ALTER TABLE task_executions ADD COLUMN created_at TIMESTAMP WITH TIME ZONE;
UPDATE task_executions SET created_at = COALESCE(started_at, completed_at, CURRENT_TIMESTAMP);
ALTER TABLE task_executions ALTER COLUMN created_at SET NOT NULL;
