package io.github.vovten.eventflow.example.web.dto;

import io.github.vovten.eventflow.lifecycle.retry.store.RetryTask;

import java.time.Instant;

/**
 * Read-only view of a durable retry row.
 */
public record RetryTaskView(String kind,
                            int attempt,
                            String state,
                            String reason,
                            String policyName,
                            Instant nextAttemptAt,
                            String lastErrorType,
                            String lastError) {

    public static RetryTaskView from(RetryTask task) {
        return new RetryTaskView(
                task.retryKind().name(),
                task.attempt(),
                task.state().name(),
                task.reason().name(),
                task.policyName(),
                task.nextAttemptAt(),
                task.lastErrorType(),
                task.lastError()
        );
    }
}
