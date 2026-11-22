package io.github.vovten.eventflow.example.web.dto;

import java.time.Instant;
import java.util.UUID;

/**
 * Lifecycle and retry state of a retry-test event.
 */
public record RetryTestStatus(UUID eventId,
                              String eventType,
                              String status,
                              int retryCount,
                              Instant createdAt,
                              Instant updatedAt,
                              String errorDetails,
                              RetryTaskView processingRetry,
                              RetryTaskView deliveryRetry) {
}
