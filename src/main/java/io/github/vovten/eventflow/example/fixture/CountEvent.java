package io.github.vovten.eventflow.example.fixture;

import io.github.vovten.eventflow.event.Event;
import io.github.vovten.eventflow.lifecycle.EventLifecycle;

/**
 * Simple managed event used for idempotency, duplicate and repeated-publish
 * checks.
 */
public record CountEvent(String marker) implements Event {

    @Override
    public Class<?> type() {
        return CountEvent.class;
    }

    @Override
    public EventLifecycle lifecycle() {
        return EventLifecycle.MANAGED;
    }
}
