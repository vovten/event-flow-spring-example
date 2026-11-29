package io.github.vovten.eventflow.example.event;

import io.github.vovten.eventflow.channel.EventChannel;
import io.github.vovten.eventflow.channel.ExternalEventChannel;
import io.github.vovten.eventflow.event.Event;
import io.github.vovten.eventflow.lifecycle.EventLifecycle;

import java.util.List;

/**
 * Managed variant of {@link ExternalOrderCreatedEvent} for Kafka lifecycle load tests.
 * <p>
 * Routed through the external channel (Kafka in the load profile) and tracked with
 * {@code AcceptedAck}/{@code SuccessAck}, unlike the PERSISTED default external event.
 */
public class ExternalManagedOrderCreatedEvent implements Event {

    private Long orderId;

    public ExternalManagedOrderCreatedEvent() {
    }

    public ExternalManagedOrderCreatedEvent(Long orderId) {
        this.orderId = orderId;
    }

    @Override
    public Class<? extends Event> type() {
        return ExternalManagedOrderCreatedEvent.class;
    }

    public Long getOrderId() {
        return orderId;
    }

    public void setOrderId(Long orderId) {
        this.orderId = orderId;
    }

    @Override
    public List<Class<? extends EventChannel>> channels() {
        return List.of(ExternalEventChannel.class);
    }

    @Override
    public EventLifecycle lifecycle() {
        return EventLifecycle.MANAGED;
    }
}
