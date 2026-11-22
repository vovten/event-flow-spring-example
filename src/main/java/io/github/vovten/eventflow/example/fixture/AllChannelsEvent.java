package io.github.vovten.eventflow.example.fixture;

import io.github.vovten.eventflow.channel.BroadcastEventChannel;
import io.github.vovten.eventflow.channel.EventChannel;
import io.github.vovten.eventflow.channel.ExternalEventChannel;
import io.github.vovten.eventflow.channel.InternalEventChannel;
import io.github.vovten.eventflow.event.Event;
import io.github.vovten.eventflow.lifecycle.EventLifecycle;

import java.util.List;

/**
 * Managed event routed to all three channels: internal, external and broadcast.
 */
public record AllChannelsEvent(String marker) implements Event {

    @Override
    public Class<?> type() {
        return AllChannelsEvent.class;
    }

    @Override
    public EventLifecycle lifecycle() {
        return EventLifecycle.MANAGED;
    }

    @Override
    public List<Class<? extends EventChannel>> channels() {
        return List.of(InternalEventChannel.class, ExternalEventChannel.class,
                BroadcastEventChannel.class);
    }
}
