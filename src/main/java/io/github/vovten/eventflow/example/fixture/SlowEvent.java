package io.github.vovten.eventflow.example.fixture;

import io.github.vovten.eventflow.event.Event;
import io.github.vovten.eventflow.lifecycle.EventLifecycle;

/**
 * Internal event whose listener sleeps for {@code delayMs}. Used to observe
 * in-flight processing and local retry behaviour.
 */
public record SlowEvent(long delayMs, String marker) implements Event {

    @Override
    public Class<?> type() {
        return SlowEvent.class;
    }

    @Override
    public EventLifecycle lifecycle() {
        return EventLifecycle.MANAGED;
    }
}
