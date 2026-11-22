package io.github.vovten.eventflow.example.web.dto;

import java.util.UUID;

/**
 * Response of a manual-retry request.
 */
public record ManualRetryResponse(UUID eventId, String message) {
}
