package io.github.vovten.eventflow.example.fixture;

import io.github.vovten.eventflow.event.Event;
import io.github.vovten.eventflow.lifecycle.EventLifecycle;

/**
 * Internal event whose listener blocks until explicitly released. Used to
 * verify the accepted-but-not-finished watchdog path.
 */
public record HangEvent(String marker) implements Event {

    @Override
    public Class<?> type() {
        return HangEvent.class;
    }

    @Override
    public EventLifecycle lifecycle() {
        return EventLifecycle.MANAGED;
    }
}
