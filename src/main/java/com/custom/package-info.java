/**
 * Deliberate "external package" fixture for the event-flow example.
 *
 * <p>{@link com.custom.BroadCastOrderCreatedEvent} must stay outside the
 * application base package to demonstrate cross-package event registration:
 * {@code event-flow.dispatcher.deserialization.allowed-event-packages} and
 * {@code EventTypeRegistry.allowPackage("com.custom")}. Moving it into
 * {@code io.github.vovten.eventflow.example} would invalidate that scenario.
 */
package com.custom;
