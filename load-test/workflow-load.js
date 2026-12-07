import http from 'k6/http';
import { check, sleep } from 'k6';
import { Rate, Trend } from 'k6/metrics';

const baseUrl = __ENV.BASE_URL || 'http://localhost:8080';
const workflows = Number(__ENV.WORKFLOWS || 500);
const taskCount = Number(__ENV.TASKS_PER_WORKFLOW || 1);
const virtualUsers = Number(__ENV.VUS || 50);
const maxWaitSeconds = Number(__ENV.MAX_WAIT_SECONDS || 300);
const pollIntervalSeconds = Number(__ENV.POLL_INTERVAL_SECONDS || 1);

const workflowSetupDuration = new Trend('workflow_setup_duration_ms');
const workflowCompletionDuration = new Trend('workflow_completion_duration_ms');
const workflowFailures = new Rate('workflow_execution_failures');

export const options = {
  scenarios: {
    workflow_executions: {
      executor: 'shared-iterations',
      vus: virtualUsers,
      iterations: workflows,
      maxDuration: `${maxWaitSeconds + 300}s`,
    },
  },
  thresholds: {
    http_req_failed: ['rate<0.01'],
    workflow_execution_failures: ['rate<0.01'],
  },
};

const params = {
  headers: { 'Content-Type': 'application/json' },
  timeout: '30s',
};

export default function () {
  const iterationId = `${__VU}-${__ITER}-${Date.now()}`;
  const setupStart = Date.now();
  const created = http.post(
    `${baseUrl}/api/v1/workflows`,
    JSON.stringify({ name: `load-${iterationId}`, description: 'Reproducible k6 workload' }),
    params,
  );
  if (!check(created, { 'workflow created': (response) => response.status === 201 })) {
    workflowFailures.add(true);
    return;
  }

  const workflowId = JSON.parse(created.body).id;
  let prerequisiteIds = [];
  for (let index = 0; index < taskCount; index += 1) {
    const task = http.post(
      `${baseUrl}/api/v1/workflows/${workflowId}/tasks`,
      JSON.stringify({
        name: `task-${index}`,
        taskType: 'NO_OP',
        priority: 10,
        configuration: {},
        timeoutSeconds: 30,
        maxRetryAttempts: 0,
        dependsOnTaskIds: prerequisiteIds,
      }),
      params,
    );
    if (!check(task, { 'task created': (response) => response.status === 201 })) {
      workflowFailures.add(true);
      return;
    }
    prerequisiteIds = [JSON.parse(task.body).id];
  }

  const current = http.get(`${baseUrl}/api/v1/workflows/${workflowId}`, params);
  if (!check(current, { 'workflow loaded': (response) => response.status === 200 })) {
    workflowFailures.add(true);
    return;
  }
  const workflowVersion = JSON.parse(current.body).version;
  const activated = http.put(
    `${baseUrl}/api/v1/workflows/${workflowId}`,
    JSON.stringify({
      name: `load-${iterationId}`,
      description: 'Reproducible k6 workload',
      status: 'ACTIVE',
      version: workflowVersion,
    }),
    params,
  );
  if (!check(activated, { 'workflow activated': (response) => response.status === 200 })) {
    workflowFailures.add(true);
    return;
  }

  const started = http.post(`${baseUrl}/api/v1/workflows/${workflowId}/executions`, null, params);
  if (!check(started, { 'workflow execution started': (response) => response.status === 201 })) {
    workflowFailures.add(true);
    return;
  }
  workflowSetupDuration.add(Date.now() - setupStart);
  const executionId = JSON.parse(started.body).id;

  const completionStart = Date.now();
  const deadline = completionStart + maxWaitSeconds * 1000;
  let status = 'QUEUED';
  while (Date.now() < deadline && (status === 'QUEUED' || status === 'RUNNING')) {
    const response = http.get(
      `${baseUrl}/api/v1/workflows/${workflowId}/executions/${executionId}`,
      params,
    );
    if (!check(response, { 'execution status retrieved': (result) => result.status === 200 })) {
      workflowFailures.add(true);
      return;
    }
    status = JSON.parse(response.body).status;
    if (status === 'QUEUED' || status === 'RUNNING') {
      sleep(pollIntervalSeconds);
    }
  }

  const succeeded = status === 'SUCCEEDED';
  workflowFailures.add(!succeeded);
  if (succeeded) {
    workflowCompletionDuration.add(Date.now() - completionStart);
  }
  check(status, { 'workflow completed successfully': (value) => value === 'SUCCEEDED' });
}
