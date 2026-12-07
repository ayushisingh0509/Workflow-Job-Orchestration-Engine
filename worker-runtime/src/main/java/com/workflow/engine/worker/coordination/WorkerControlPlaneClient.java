package com.workflow.engine.worker.coordination;

import com.workflow.engine.common.config.WorkflowProperties;
import com.workflow.engine.common.dto.TaskClaimRequest;
import com.workflow.engine.common.dto.TaskClaimResponse;
import com.workflow.engine.common.dto.TaskLeaseHeartbeatRequest;
import com.workflow.engine.common.dto.TaskLeaseHeartbeatResponse;
import com.workflow.engine.common.dto.WorkerRegistrationRequest;
import com.workflow.engine.common.event.TaskExecutionRequestEvent;
import java.net.http.HttpClient;
import java.time.Duration;
import org.springframework.http.client.JdkClientHttpRequestFactory;
import org.springframework.stereotype.Component;
import org.springframework.web.client.RestClient;

@Component
public class WorkerControlPlaneClient {
    private final RestClient restClient;

    public WorkerControlPlaneClient(RestClient.Builder restClientBuilder, WorkflowProperties properties) {
        JdkClientHttpRequestFactory requestFactory =
                new JdkClientHttpRequestFactory(HttpClient.newBuilder()
                        .connectTimeout(Duration.ofSeconds(2))
                        .build());
        requestFactory.setReadTimeout(Duration.ofSeconds(5));
        this.restClient = restClientBuilder
                .baseUrl(properties.getWorker().getControlPlaneUrl())
                .requestFactory(requestFactory)
                .build();
    }

    public TaskClaimResponse claim(TaskExecutionRequestEvent event, String workerIdentifier) {
        TaskClaimResponse response = restClient.post()
                .uri("/internal/v1/task-executions/{id}/claim", event.taskExecutionId())
                .body(new TaskClaimRequest(event.attempt(), workerIdentifier))
                .retrieve()
                .body(TaskClaimResponse.class);
        if (response == null) {
            throw new IllegalStateException("Control plane returned an empty task claim response");
        }
        return response;
    }

    public TaskLeaseHeartbeatResponse heartbeat(TaskExecutionRequestEvent event,
                                                 String workerIdentifier,
                                                 java.util.UUID leaseToken) {
        TaskLeaseHeartbeatResponse response = restClient.post()
                .uri("/internal/v1/task-executions/{id}/lease/heartbeat", event.taskExecutionId())
                .body(new TaskLeaseHeartbeatRequest(leaseToken, workerIdentifier))
                .retrieve()
                .body(TaskLeaseHeartbeatResponse.class);
        if (response == null) {
            throw new IllegalStateException("Control plane returned an empty lease heartbeat response");
        }
        return response;
    }

    public void registerWorker(WorkerRegistrationRequest request) {
        restClient.post()
                .uri("/internal/v1/workers")
                .body(request)
                .retrieve()
                .toBodilessEntity();
    }

    public void heartbeatWorker(String workerIdentifier) {
        restClient.put()
                .uri("/internal/v1/workers/{workerIdentifier}/heartbeat", workerIdentifier)
                .retrieve()
                .toBodilessEntity();
    }

    public void unregisterWorker(String workerIdentifier) {
        restClient.delete()
                .uri("/internal/v1/workers/{workerIdentifier}", workerIdentifier)
                .retrieve()
                .toBodilessEntity();
    }
}
