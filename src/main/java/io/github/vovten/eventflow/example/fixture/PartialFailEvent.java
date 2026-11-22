package io.github.vovten.eventflow.example.fixture;

import io.github.vovten.eventflow.event.Event;
import io.github.vovten.eventflow.lifecycle.EventLifecycle;

/**
 * Event handled by one healthy listener and one failing listener. Used to
 * verify per-handler retry isolation and the absence of a false SuccessAck.
 */
public record PartialFailEvent(int failuresBeforeSuccess, String marker) implements Event {

    @Override
    public Class<?> type() {
        return PartialFailEvent.class;
    }

    @Override
    public EventLifecycle lifecycle() {
        return EventLifecycle.MANAGED;
    }
}
