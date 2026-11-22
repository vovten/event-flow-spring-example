package io.github.vovten.eventflow.example.fixture;

import io.github.vovten.eventflow.event.Event;
import io.github.vovten.eventflow.lifecycle.EventLifecycle;

/**
 * Event handled by two listeners that both fail until the configured budget is
 * exhausted. Used to verify all-failure re-execution.
 */
public record MultiFailEvent(int failuresBeforeSuccess, String marker) implements Event {

    @Override
    public Class<?> type() {
        return MultiFailEvent.class;
    }

    @Override
    public EventLifecycle lifecycle() {
        return EventLifecycle.MANAGED;
    }
}
