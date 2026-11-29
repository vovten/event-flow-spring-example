package io.github.vovten.eventflow.example.fixture;

import java.time.Instant;

/**
 * Plain payload with numeric and temporal fields used to verify JSON precision
 * and ISO timestamp round-trips.
 */
public record SerdeProbeEvent(double amount, long count, Instant occurredAt) {
}
