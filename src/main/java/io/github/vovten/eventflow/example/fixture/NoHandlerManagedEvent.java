package io.github.vovten.eventflow.example.fixture;

import io.github.vovten.eventflow.event.Event;
import io.github.vovten.eventflow.lifecycle.EventLifecycle;

/**
 * MANAGED event without a listener. Used to verify the {@code NoHandlerAck}
 * path and the {@code DEAD/NO_HANDLER} transition.
 */
public record NoHandlerManagedEvent(String marker) implements Event {

    @Override
    public Class<?> type() {
        return NoHandlerManagedEvent.class;
    }

    @Override
    public EventLifecycle lifecycle() {
        return EventLifecycle.MANAGED;
    }
}
