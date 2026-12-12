package io.github.vovten.eventflow.example.fixture;

import io.github.vovten.eventflow.channel.EventChannel;
import io.github.vovten.eventflow.event.Event;
import io.github.vovten.eventflow.lifecycle.EventLifecycle;

import java.util.List;

/**
 * PERSISTED event routed exclusively to {@link FixtureDeadEndChannel}. Every
 * publish attempt fails deterministically, while the store status stays
 * {@code UNDEFINED} for the whole lifecycle (ADR-0005: PERSISTED failures are
 * observable only through metrics, never through statuses). Used by the
 * publish-failure metrics scenarios ({@code PF-*}).
 */
public record DeadEndPersistedEvent(String marker) implements Event {

    @Override
    public Class<?> type() {
        return DeadEndPersistedEvent.class;
    }

    @Override
    public EventLifecycle lifecycle() {
        return EventLifecycle.PERSISTED;
    }

    @Override
    public List<Class<? extends EventChannel>> channels() {
        return List.of(FixtureDeadEndChannel.class);
    }
}