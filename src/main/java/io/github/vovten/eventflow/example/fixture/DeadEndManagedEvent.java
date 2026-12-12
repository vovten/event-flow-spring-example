package io.github.vovten.eventflow.example.fixture;

import io.github.vovten.eventflow.channel.EventChannel;
import io.github.vovten.eventflow.event.Event;
import io.github.vovten.eventflow.lifecycle.EventLifecycle;

import java.util.List;

/**
 * MANAGED event routed exclusively to {@link FixtureDeadEndChannel}. The
 * channel has no configured transport bean, so every publish attempt fails
 * deterministically with {@code EventPublisherConfigException}. Used by the
 * publish-failure metrics scenarios ({@code PF-*}): the failure is observable
 * via the {@code eventflow.publish.failures} counter and the {@code FAILED}
 * store status without any external infrastructure failure.
 */
public record DeadEndManagedEvent(String marker) implements Event {

    @Override
    public Class<?> type() {
        return DeadEndManagedEvent.class;
    }

    @Override
    public EventLifecycle lifecycle() {
        return EventLifecycle.MANAGED;
    }

    @Override
    public List<Class<? extends EventChannel>> channels() {
        return List.of(FixtureDeadEndChannel.class);
    }
}