package io.github.vovten.eventflow.example.fixture;

import io.github.vovten.eventflow.channel.EventChannel;
import io.github.vovten.eventflow.channel.ExternalEventChannel;
import io.github.vovten.eventflow.event.Event;
import io.github.vovten.eventflow.lifecycle.EventLifecycle;

import java.util.List;

/**
 * Oversized external event used to verify the producer-side size limit and the
 * bounded, future-based error contract.
 */
public record LargeExternalEvent(String payload) implements Event {

    @Override
    public Class<?> type() {
        return LargeExternalEvent.class;
    }

    @Override
    public EventLifecycle lifecycle() {
        return EventLifecycle.MANAGED;
    }

    @Override
    public List<Class<? extends EventChannel>> channels() {
        return List.of(ExternalEventChannel.class);
    }
}
