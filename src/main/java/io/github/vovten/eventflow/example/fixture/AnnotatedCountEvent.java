package io.github.vovten.eventflow.example.fixture;

import io.github.vovten.eventflow.channel.ExternalEventChannel;
import io.github.vovten.eventflow.channel.InternalEventChannel;
import io.github.vovten.eventflow.event.annotation.Event;
import io.github.vovten.eventflow.lifecycle.EventLifecycle;

/**
 * POJO event configured through the {@code @Event} annotation: internal and
 * external channels, PERSISTED lifecycle.
 */
@Event(channels = {InternalEventChannel.class, ExternalEventChannel.class},
        lifecycle = EventLifecycle.PERSISTED)
public record AnnotatedCountEvent(String marker) {
}
