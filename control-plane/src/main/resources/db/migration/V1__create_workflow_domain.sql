CREATE TABLE workflows (
    id UUID PRIMARY KEY,
    name VARCHAR(160) NOT NULL,
    description TEXT,
    status VARCHAR(24) NOT NULL,
    version BIGINT NOT NULL DEFAULT 0,
    created_at TIMESTAMP WITH TIME ZONE NOT NULL,
    updated_at TIMESTAMP WITH TIME ZONE NOT NULL,
    CONSTRAINT ck_workflows_status CHECK (status IN ('DRAFT', 'ACTIVE', 'PAUSED', 'ARCHIVED'))
);

CREATE INDEX idx_workflows_created_at ON workflows (created_at);

CREATE TABLE task_definitions (
    id UUID PRIMARY KEY,
    workflow_id UUID NOT NULL REFERENCES workflows (id) ON DELETE CASCADE,
    task_name VARCHAR(160) NOT NULL,
    task_type VARCHAR(100) NOT NULL,
    priority INTEGER NOT NULL,
    configuration TEXT NOT NULL,
    timeout_seconds BIGINT NOT NULL,
    max_retry_attempts INTEGER NOT NULL,
    CONSTRAINT ck_task_definitions_priority CHECK (priority BETWEEN 0 AND 1000),
    CONSTRAINT ck_task_definitions_timeout CHECK (timeout_seconds > 0),
    CONSTRAINT ck_task_definitions_retries CHECK (max_retry_attempts BETWEEN 0 AND 100)
);

CREATE INDEX idx_task_definitions_workflow ON task_definitions (workflow_id);
CREATE INDEX idx_task_definitions_workflow_priority ON task_definitions (workflow_id, priority);

CREATE TABLE task_dependencies (
    id UUID PRIMARY KEY,
    parent_task_id UUID NOT NULL REFERENCES task_definitions (id) ON DELETE CASCADE,
    dependent_task_id UUID NOT NULL REFERENCES task_definitions (id) ON DELETE CASCADE,
    CONSTRAINT uk_task_dependency_pair UNIQUE (parent_task_id, dependent_task_id),
    CONSTRAINT ck_task_dependency_not_self CHECK (parent_task_id <> dependent_task_id)
);

CREATE INDEX idx_task_dependencies_parent ON task_dependencies (parent_task_id);
CREATE INDEX idx_task_dependencies_dependent ON task_dependencies (dependent_task_id);

CREATE TABLE workflow_executions (
    id UUID PRIMARY KEY,
    workflow_id UUID NOT NULL REFERENCES workflows (id) ON DELETE CASCADE,
    status VARCHAR(24) NOT NULL,
    started_at TIMESTAMP WITH TIME ZONE,
    completed_at TIMESTAMP WITH TIME ZONE,
    error_details TEXT,
    CONSTRAINT ck_workflow_executions_status
        CHECK (status IN ('QUEUED', 'RUNNING', 'SUCCEEDED', 'FAILED', 'CANCELLED'))
);

CREATE INDEX idx_workflow_executions_workflow_status ON workflow_executions (workflow_id, status);

CREATE TABLE task_executions (
    id UUID PRIMARY KEY,
    workflow_execution_id UUID NOT NULL REFERENCES workflow_executions (id) ON DELETE CASCADE,
    task_definition_id UUID NOT NULL REFERENCES task_definitions (id) ON DELETE CASCADE,
    status VARCHAR(24) NOT NULL,
    attempt_count INTEGER NOT NULL DEFAULT 0,
    started_at TIMESTAMP WITH TIME ZONE,
    completed_at TIMESTAMP WITH TIME ZONE,
    worker_identifier VARCHAR(200),
    error_details TEXT,
    CONSTRAINT ck_task_executions_status
        CHECK (status IN ('QUEUED', 'RUNNING', 'RETRYING', 'SUCCEEDED', 'FAILED', 'SKIPPED', 'CANCELLED')),
    CONSTRAINT ck_task_executions_attempts CHECK (attempt_count >= 0),
    CONSTRAINT uk_task_execution_definition UNIQUE (workflow_execution_id, task_definition_id)
);

CREATE INDEX idx_task_executions_workflow_execution ON task_executions (workflow_execution_id);
CREATE INDEX idx_task_executions_status ON task_executions (status);
