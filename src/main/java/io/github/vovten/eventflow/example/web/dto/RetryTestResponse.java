package io.github.vovten.eventflow.example.web.dto;

import java.util.UUID;

/**
 * Response of a retry-test start request.
 */
public record RetryTestResponse(String testId, UUID eventId, int failuresBeforeSuccess,
                                String retryPolicy) {
}
