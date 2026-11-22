/**
 * Spring Boot entry point for the event-flow example application.
 *
 * <p>{@link io.github.vovten.eventflow.example.DomainOrderEvent} intentionally
 * lives in this root package: it is the legacy outer event used by the
 * {@code domain-legacy} orders scenario. It has the same simple name as
 * {@link io.github.vovten.eventflow.example.event.DomainOrderEvent}, which is the
 * current inner event handled by the order listener.
 */
package io.github.vovten.eventflow.example;
