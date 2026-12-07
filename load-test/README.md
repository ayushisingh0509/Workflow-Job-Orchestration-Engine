# Reproducible workflow load test

This k6 scenario creates workflows through the public API, adds `TASKS_PER_WORKFLOW` tasks in a dependency chain, activates each workflow, starts it, and polls the persisted execution-status endpoint until completion or timeout. Use one task per workflow to create independent concurrently runnable work; increase the task count to measure dependency-resolution overhead.

## Run

Start the Compose stack with enough scheduler and worker capacity for the target. For a 500-task burst, configure `WORKFLOW_SCHEDULER_MAX_CONCURRENCY=500`, scale worker instances, and size their `WORKFLOW_WORKER_MAX_CONCURRENCY` so total worker capacity is intentional. Recreate services after changing environment variables. The default Compose worker concurrency is deliberately modest and is not a 500-concurrent-task benchmark profile.

Run k6 locally or via its official container:

```shell
k6 run -e BASE_URL=http://localhost:8080 -e WORKFLOWS=500 -e TASKS_PER_WORKFLOW=1 -e VUS=50 -e MAX_WAIT_SECONDS=300 load-test/workflow-load.js
```

Save machine-readable output for comparison:

```shell
k6 run --summary-export=load-test-summary.json -e WORKFLOWS=500 -e TASKS_PER_WORKFLOW=1 -e VUS=50 load-test/workflow-load.js
```

The summary reports HTTP request latency/failure, workflow setup duration, and end-to-end execution latency. During the run, capture scheduling and queue behavior from `http://localhost:8080/actuator/prometheus`, and database resource behavior from PostgreSQL monitoring. Record host CPU/memory, Docker versions, worker count/concurrency, and configuration alongside the summary. Do not compare results unless the environment and workload settings match.

No measured benchmark result is included in this repository yet. The local Docker daemon must be running to execute the distributed 500-task workload; the script and measurement procedure do not constitute a performance claim.
