package com.workflow.engine.control.entity;

import com.workflow.engine.control.enums.OutboxStatus;
import jakarta.persistence.Column;
import jakarta.persistence.Entity;
import jakarta.persistence.EnumType;
import jakarta.persistence.Enumerated;
import jakarta.persistence.Id;
import jakarta.persistence.Index;
import jakarta.persistence.Table;
import java.time.Duration;
import java.time.Instant;
import java.util.UUID;

@Entity
@Table(name = "outbox_events", indexes = {
        @Index(name = "idx_outbox_events_delivery", columnList = "status, next_attempt_at, created_at")
})
public class OutboxEvent {
    @Id
    @Column(name = "event_id", nullable = false, updatable = false)
    private UUID eventId;

    @Column(name = "event_type", nullable = false, length = 100)
    private String eventType;

    @Column(name = "aggregate_id", nullable = false)
    private UUID aggregateId;

    @Column(nullable = false, length = 249)
    private String topic;

    @Column(name = "message_key", nullable = false, length = 200)
    private String messageKey;

    @Column(nullable = false, columnDefinition = "text")
    private String payload;

    @Enumerated(EnumType.STRING)
    @Column(nullable = false, length = 24)
    private OutboxStatus status;

    @Column(nullable = false)
    private int attempts;

    @Column(name = "created_at", nullable = false, updatable = false)
    private Instant createdAt;

    @Column(name = "next_attempt_at", nullable = false)
    private Instant nextAttemptAt;

    @Column(name = "lease_expires_at")
    private Instant leaseExpiresAt;

    @Column(name = "claim_token")
    private UUID claimToken;

    @Column(name = "published_at")
    private Instant publishedAt;

    @Column(name = "last_error", columnDefinition = "text")
    private String lastError;

    protected OutboxEvent() {
    }

    public OutboxEvent(UUID eventId, String eventType, UUID aggregateId,
                       String topic, String messageKey, String payload) {
        this.eventId = eventId;
        this.eventType = eventType;
        this.aggregateId = aggregateId;
        this.topic = topic;
        this.messageKey = messageKey;
        this.payload = payload;
        this.status = OutboxStatus.PENDING;
        this.createdAt = Instant.now();
        this.nextAttemptAt = this.createdAt;
    }

    public void claim(Duration lease) {
        this.status = OutboxStatus.IN_FLIGHT;
        this.leaseExpiresAt = Instant.now().plus(lease);
        this.claimToken = UUID.randomUUID();
    }

    public void markPublished() {
        this.status = OutboxStatus.PUBLISHED;
        this.publishedAt = Instant.now();
        this.leaseExpiresAt = null;
        this.claimToken = null;
        this.lastError = null;
    }

    public void markDeadLettered() {
        this.status = OutboxStatus.DEAD_LETTERED;
        this.leaseExpiresAt = null;
        this.claimToken = null;
    }

    public void markFailed(String error, Duration backoff) {
        this.attempts++;
        this.status = OutboxStatus.PENDING;
        this.leaseExpiresAt = null;
        this.claimToken = null;
        this.nextAttemptAt = Instant.now().plus(backoff);
        this.lastError = error == null ? "Kafka publication failed" : error.substring(0, Math.min(error.length(), 4000));
    }

    public UUID getEventId() {
        return eventId;
    }

    public String getEventType() {
        return eventType;
    }

    public UUID getAggregateId() {
        return aggregateId;
    }

    public String getTopic() {
        return topic;
    }

    public String getMessageKey() {
        return messageKey;
    }

    public String getPayload() {
        return payload;
    }

    public OutboxStatus getStatus() {
        return status;
    }

    public int getAttempts() {
        return attempts;
    }

    public Instant getCreatedAt() {
        return createdAt;
    }

    public Instant getNextAttemptAt() {
        return nextAttemptAt;
    }

    public Instant getLeaseExpiresAt() {
        return leaseExpiresAt;
    }

    public UUID getClaimToken() {
        return claimToken;
    }

    public boolean isClaimedBy(UUID token) {
        return status == OutboxStatus.IN_FLIGHT && token != null && token.equals(claimToken);
    }

    public Instant getPublishedAt() {
        return publishedAt;
    }

    public String getLastError() {
        return lastError;
    }
}
