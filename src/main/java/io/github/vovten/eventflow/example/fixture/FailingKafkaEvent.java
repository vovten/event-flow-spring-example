package io.github.vovten.eventflow.example.fixture;

import io.github.vovten.eventflow.channel.EventChannel;
import io.github.vovten.eventflow.channel.ExternalEventChannel;
import io.github.vovten.eventflow.event.Event;
import io.github.vovten.eventflow.lifecycle.EventLifecycle;

import java.util.List;

/**
 * External event whose listener always fails. Used to verify that the Kafka
 * offset is not committed before the processing retry/ack completes.
 */
public record FailingKafkaEvent(String marker) implements Event {

    @Override
    public Class<?> type() {
        return FailingKafkaEvent.class;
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
