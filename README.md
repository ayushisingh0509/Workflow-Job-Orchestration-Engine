# Distributed Workflow Engine

A Java 21 / Spring Boot foundation for a distributed workflow and job orchestration engine. The repository is a Maven multi-module project with independently runnable control-plane and worker-runtime applications.

## Architecture

- **`workflow-common`** — shared validated configuration, typed Kafka event DTOs, serialization, and topic/error-handler configuration.
- **`control-plane`** — workflow/task REST APIs, DAG validation, priority scheduling, execution state transitions, Spring Data JPA persistence, Flyway migrations, and the transactional outbox.
- **`worker-runtime`** — separately scalable Spring Boot worker with Redis registration/heartbeats, PostgreSQL-backed lease claims via the control plane, registered task executors, and Kafka result reporting.

The applications are separately packaged executable JARs and Docker images. Both expose `GET /api/v1/health` and Spring Boot Actuator health at `/actuator/health`; Actuator readiness/liveness probe paths are enabled. OpenAPI is available at `/api-docs` and Swagger UI at `/swagger-ui.html`.

The control plane exposes:

- `POST /api/v1/workflows`, `GET /api/v1/workflows`, `GET /api/v1/workflows/{id}`, `PUT /api/v1/workflows/{id}`, and `DELETE /api/v1/workflows/{id}`.
- `POST /api/v1/workflows/{id}/tasks` and `GET /api/v1/workflows/{id}/tasks`.
- `POST /api/v1/workflows/{id}/executions` starts an execution; `POST /api/v1/workflows/{id}/executions/{executionId}/cancel` cancels it.

Workflow and task list responses are paginated (`page`, `size`, maximum size 100). Workflow updates require the current `version` and enforce valid status transitions. Adding a task advances the workflow version. Task creation accepts `dependsOnTaskIds`, which must refer to existing tasks in the same draft workflow. Workflows cannot be deleted while queued or running executions exist. Errors use RFC 9457 `ProblemDetail` responses.

Flyway creates the workflows, task definitions, task dependencies, workflow executions, task executions, scheduler lock, outbox, and processed-event tables, including foreign keys, cascade rules, uniqueness constraints and supporting indexes. Hibernate validates this schema at startup.

Workflow activation validates its task graph. The DAG engine uses Kahn's algorithm with deterministic task-ID tie-breaking, rejects unknown/self/duplicate edges and cycles, and computes readiness from execution states. Failed, skipped, or cancelled dependencies block their descendants; ready tasks are atomically claimed once per dependency-resolution instance. Topological ordering takes `O((V + E) log V)` with deterministic priority-queue ordering; dependency readiness evaluation takes `O(V + E)` time and `O(V + E)` space.

## Scheduling and Kafka message lifecycle

Start a workflow execution with `POST /api/v1/workflows/{workflowId}/executions`. The control plane validates the DAG and atomically stores the queued execution with a `QUEUED` workflow lifecycle event in the outbox. The scheduler takes a database-backed global lock, finds DAG-ready tasks, sorts them by priority tier (CRITICAL, HIGH, NORMAL, LOW), then score and stable identifiers, and enforces `workflow.scheduler.max-concurrent-tasks`. Tasks waiting for capacity remain persisted as `QUEUED`.

When capacity is available, a task execution moves to `SCHEDULED` and its request is written to the outbox in the same database transaction. The outbox publisher claims events with a lease and sends asynchronously to Kafka after the claim transaction ends. Claim tokens fence callbacks from expired publishers so they cannot overwrite a newer claim's state. Broker acknowledgement marks an event published; it does not mark the task successful. Publication failures retry with exponential delay, then task requests are routed to the request dead-letter topic and marked failed. Kafka consumers retry failed records with exponential backoff before routing them to the corresponding dead-letter topic. Topics are `task-execution-requests`, `task-execution-results`, and `workflow-lifecycle-events`, each with a corresponding `.DLT` topic.

Workers claim each request through the control plane's internal API. The control plane locks the persisted task row, verifies the scheduled attempt, records the worker and lease, and rejects duplicate or stale claims. Workers refresh task leases while running; expired leases are recovered and retried or failed according to the retry limit. Final results include the lease token and are applied only to the matching worker attempt. Result events are transactionally deduplicated by event ID and stored with task execution state. Redis holds expiring worker registrations; PostgreSQL remains the durable execution and ownership store.

## Failure recovery and cancellation

The control plane applies retryable failures using persisted `next_attempt_at` timestamps and exponential backoff (`initial-delay-ms * multiplier^(attempt-1)`, capped at `max-delay-ms`). A task's `maxRetryAttempts` and the global `workflow.retry.max-attempts` both limit retries after the first attempt. Non-retryable failures become terminal immediately; worker timeouts and lease expiry are retryable by default. Retry eligibility and attempt outcomes are stored in PostgreSQL so restart does not lose a pending retry.

Workers register and heartbeat through the control-plane API; worker health (`ACTIVE`, `UNAVAILABLE`, `DRAINING`) and last-heartbeat timestamps are persisted in PostgreSQL. The health monitor marks workers unavailable after `workflow.worker.heartbeat-timeout-ms`, but does not itself reassign running work. A separate lease-recovery poller takes the database scheduling lock and recovers only tasks whose persisted ownership lease has expired. Redis optionally serializes health scans with a TTL lock whose unique token is checked on release; if Redis is unavailable, the durable database lock remains authoritative. Redis is not the execution-state store.

Cancel an execution with `POST /api/v1/workflows/{workflowId}/executions/{executionId}/cancel`. Queued, scheduled, and retrying tasks are cancelled in the same database transaction. Running attempts are marked cancelled and their leases revoked; workers observe revocation on their next lease heartbeat and stop cooperatively. Cancellation cannot undo external side effects that have already happened.

Kafka delivery remains at least once. Stable event IDs and database constraints prevent duplicate state updates and concurrent claims, but cannot guarantee exactly-once effects in arbitrary external systems. Custom handlers must use idempotency keys or otherwise make external effects safe to repeat.

The worker supports `NO_OP`, `SIMULATED`, `DELAY`, and `CUSTOM_HANDLER` task types. Simulation and delay settings are JSON task configuration; custom handlers are named Spring-managed `CustomTaskHandler` implementations, not dynamically loaded code. Arbitrary shell commands and user-supplied code are not executed. Custom handlers should make external effects idempotent by task execution ID and honor thread interruption for timeout and shutdown handling.

`WORKFLOW_WORKER_MAX_CONCURRENCY` sets each worker's Kafka listener/executor concurrency. `WORKER_ID` can assign a stable identifier; otherwise each process generates a unique ID. The worker requires `CONTROL_PLANE_URL`, Kafka, and Redis. Kafka delivery is at least once, so database lease claims prevent duplicate concurrent attempts while handlers remain responsible for idempotent external effects.

## Prerequisites

- JDK 21
- Maven 3.9+
- Docker with Docker Compose v2 (for the containerized local stack)

## Build and test

From the repository root:

```shell
mvn clean verify
```

## Run locally

Start PostgreSQL, Redis and Kafka first, then launch either application. The local profile defaults to PostgreSQL at `localhost:5432`, Redis at `localhost:6379` and Kafka at `localhost:29092`. Configure `DB_URL`, `DB_USERNAME`, `DB_PASSWORD`, `REDIS_HOST`, `REDIS_PORT`, `REDIS_PASSWORD` and `KAFKA_BOOTSTRAP_SERVERS` as needed.

Build the modules and executable JARs:

```shell
mvn -pl control-plane,worker-runtime -am package
```

Run the control plane:

```shell
java -jar control-plane/target/control-plane-1.0.0-SNAPSHOT.jar
```

Run the worker runtime in a separate process:

```shell
java -jar worker-runtime/target/worker-runtime-1.0.0-SNAPSHOT-exec.jar
```

The local profile is selected by default. Override it with `SPRING_PROFILES_ACTIVE` if needed. Set `WORKER_ID` uniquely for each manually launched worker; by default the worker generates an ID.

## Run the Docker Compose stack

Copy `.env.example` to `.env`, update the local development passwords, and start the services:

```shell
docker compose up --build --scale worker-runtime=2
```

Compose starts PostgreSQL, Redis (password-protected), Kafka in single-node KRaft mode, the control plane, and two worker instances. The control plane is available at `http://localhost:8080`; worker HTTP ports are internal to the Compose network. Increase worker capacity with `docker compose up --build --scale worker-runtime=3`; all instances share a Kafka consumer group and register independently in Redis. The Kafka external listener is `localhost:29092`. Stop the stack with `docker compose down`; add `-v` only when intentionally deleting local database and Redis volumes.

The Compose credentials are for local development only. Use managed secrets and appropriately secured broker/database configurations outside local development.

## Configuration

Each application has `local` and `docker` Spring profiles. Runtime settings can be overridden with environment variables. Worker settings include `WORKER_ID`, `CONTROL_PLANE_URL`, `WORKER_HEARTBEAT_INTERVAL_MS`, `WORKER_REGISTRY_TTL_MS`, `WORKER_TASK_LEASE_DURATION_MS`, `WORKER_TASK_LEASE_HEARTBEAT_MS`, and `WORKER_GRACEFUL_SHUTDOWN_MS`. Retry behavior is configured with `WORKFLOW_RETRY_MAX_ATTEMPTS`, `WORKFLOW_RETRY_INITIAL_DELAY_MS`, `WORKFLOW_RETRY_BACKOFF_MULTIPLIER`, and `WORKFLOW_RETRY_MAX_DELAY_MS`. Worker health monitoring is configured with `WORKFLOW_WORKER_HEARTBEAT_TIMEOUT_MS`, `WORKFLOW_WORKER_HEALTH_MONITOR_ENABLED`, `WORKFLOW_WORKER_HEALTH_MONITOR_POLL_MS`, and `WORKFLOW_WORKER_HEALTH_LOCK_LEASE_MS`. The worker consumer group and topic remain configurable through the existing `WORKFLOW_*` variables. These properties are validated at startup.

## Architecture

```mermaid
flowchart LR
    Client[REST client] --> API[Control plane API and DAG scheduler]
    API --> DB[(PostgreSQL)]
    DB --> Outbox[Transactional outbox publisher]
    Outbox --> Kafka[(Kafka)]
    Kafka --> Requests[Task execution requests]
    Requests --> Workers[Worker instances]
    Workers -->|claim and lease heartbeat| API
    Workers -->|task results| Kafka
    Kafka --> Results[Idempotent result consumer]
    Results --> DB
    Outbox --> Lifecycle[Workflow lifecycle events]
    Redis[(Redis: ephemeral coordination)] -.-> API
    Redis -.-> Workers
```

PostgreSQL is the source of truth for workflow definitions, executions, task state, attempts, worker health, idempotency records, and outbox events. Redis is used for expiring worker presence and token-owned coordination locks; losing Redis does not erase durable execution state. Kafka transports task requests, task results, and workflow lifecycle events. Workers are independent Spring Boot instances and can be scaled horizontally.

## API example

The control plane listens on port `8080`. Create a draft workflow:

```shell
curl -X POST http://localhost:8080/api/v1/workflows \
  -H "Content-Type: application/json" \
  -d '{"name":"example-pipeline","description":"A small dependent workflow"}'
```

Copy the returned `id` into `WORKFLOW_ID`, then create a task. Add dependent tasks by passing their IDs in `dependsOnTaskIds`:

```shell
WORKFLOW_ID="paste-workflow-id"
curl -X POST "http://localhost:8080/api/v1/workflows/${WORKFLOW_ID}/tasks" \
  -H "Content-Type: application/json" \
  -d '{"name":"first","taskType":"NO_OP","priority":100,"configuration":{},"timeoutSeconds":30,"maxRetryAttempts":2,"dependsOnTaskIds":[]}'
```

Create a second task with the first task's returned ID in `dependsOnTaskIds`. Fetch the workflow to obtain its current `version`, then activate it using an optimistic-lock update:

```shell
FIRST_TASK_ID="paste-first-task-id"
curl -X POST "http://localhost:8080/api/v1/workflows/${WORKFLOW_ID}/tasks" \
  -H "Content-Type: application/json" \
  -d "{\"name\":\"second\",\"taskType\":\"NO_OP\",\"priority\":100,\"configuration\":{},\"timeoutSeconds\":30,\"maxRetryAttempts\":2,\"dependsOnTaskIds\":[\"${FIRST_TASK_ID}\"]}"
curl "http://localhost:8080/api/v1/workflows/${WORKFLOW_ID}"
```

Set `WORKFLOW_VERSION` to the version returned by the GET request:

```shell
WORKFLOW_VERSION="paste-current-version"
curl -X PUT "http://localhost:8080/api/v1/workflows/${WORKFLOW_ID}" \
  -H "Content-Type: application/json" \
  -d "{\"name\":\"example-pipeline\",\"description\":\"A small dependent workflow\",\"status\":\"ACTIVE\",\"version\":${WORKFLOW_VERSION}}"
```

Start an execution and poll its persisted status:

```shell
curl -X POST "http://localhost:8080/api/v1/workflows/${WORKFLOW_ID}/executions"
curl "http://localhost:8080/api/v1/workflows/${WORKFLOW_ID}/executions/paste-execution-id"
```

The status endpoint returns the execution state and persisted task execution history. Cancel an execution with `POST /api/v1/workflows/{workflowId}/executions/{executionId}/cancel`. Full endpoint schemas and interactive requests are available through Swagger UI.

## Monitoring

Both applications expose health and readiness at `/actuator/health` and Prometheus metrics at `/actuator/prometheus`. The control-plane metrics endpoint includes:

| Metric | Type / meaning |
| --- | --- |
| `workflow.workers.active` | Active workers by persisted heartbeat health |
| `workflow.tasks.pending` | Queued, scheduled, and retrying tasks |
| `workflow.tasks.running` | Tasks with an active worker owner |
| `workflow.executions.successful` | Persisted successful workflow executions |
| `workflow.executions.failed` | Persisted failed workflow executions |
| `workflow.tasks.retry.attempts` | Persisted attempts beyond the first attempt |
| `workflow.tasks.scheduled` | Task requests committed to the outbox |
| `workflow.task.attempt.duration` | Full persisted task attempt duration |
| `workflow.task.queue.wait` | Task creation to first worker claim |
| `workflow.execution.completion.duration` | Workflow start to terminal completion |

Workers additionally publish `workflow.task.execution.duration`, measuring time spent inside task handlers, and `workflow.task.queue.wait`, measuring request enqueue to worker claim. Database-derived gauges refresh on a configurable interval; timers publish histogram data suitable for Prometheus aggregation. `/actuator/metrics` is available for individual metric inspection.

## Testing and verification

Run the full unit and integration test suite, including H2-backed persistence tests and an embedded-Kafka workflow/worker integration test:

```shell
mvn clean test
mvn package
```

The Kafka end-to-end test creates a workflow with dependent tasks, schedules them, consumes requests through worker task executors, publishes results, and verifies persisted execution history. It runs without a Docker daemon. Testcontainers are not currently configured in this repository; PostgreSQL, Redis, and multi-process/container behavior should also be exercised with the Compose stack in an environment with Docker available.

Validate Compose configuration without starting containers:

```shell
docker compose --env-file .env.example config --quiet
```

Then start the stack and inspect readiness:

```shell
docker compose up --build --scale worker-runtime=2
curl http://localhost:8080/actuator/health/readiness
```

## Load testing

The [load-test setup](load-test/README.md) contains a k6 workload that creates and executes 500 workflows by default. To measure a 500-task burst, use one task per workflow, set the scheduler limit to at least 500, and provision aggregate worker concurrency for the intended load before starting the services. Run `k6 run -e WORKFLOWS=500 -e TASKS_PER_WORKFLOW=1 -e VUS=50 load-test/workflow-load.js`; capture the k6 summary, Prometheus metrics, database resource use, host details, worker count, and all concurrency settings together.

No measured benchmark result is claimed here. The workload and procedure are reproducible, but actual throughput and latency depend on the host, database, broker, worker configuration, and workload and must be measured in the target environment.

## Known limitations

- Kafka is at-least-once. Persisted event IDs and leases protect engine state, but external custom-handler side effects must be idempotent; exactly-once business effects across arbitrary systems are not guaranteed.
- Running-task cancellation and shutdown are cooperative. A handler that ignores interruption can continue running, and already-committed external effects cannot be rolled back.
- Worker heartbeat status is a health signal; task ownership and recovery are determined by durable database leases. A worker marked unavailable does not trigger reassignment until the task lease expires.
- The Compose Kafka broker is a single-node local-development setup, not a production availability topology. Local example credentials are not production secrets.
- Workers support only the built-in safe task types and named application-provided custom handlers. Arbitrary shell commands and user-provided code are deliberately unsupported.
- The load-test script has not been run to produce repository benchmark results. Container startup, service health checks, and multi-container end-to-end behavior require a running Docker daemon.
