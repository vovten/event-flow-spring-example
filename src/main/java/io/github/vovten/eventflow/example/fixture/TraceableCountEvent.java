package io.github.vovten.eventflow.example.fixture;

import io.github.vovten.eventflow.example.event.AbstractTraceableEvent;
import io.github.vovten.eventflow.lifecycle.EventLifecycle;

/**
 * Legacy traceable event created by extending {@link AbstractTraceableEvent}.
 *
 * @deprecated kept only to verify the deprecated traceable-event path.
 */
@Deprecated
public class TraceableCountEvent extends AbstractTraceableEvent {

    private String marker;

    public TraceableCountEvent() {
    }

    public TraceableCountEvent(String marker) {
        this.marker = marker;
    }

    @Override
    public Class<?> type() {
        return TraceableCountEvent.class;
    }

    @Override
    public EventLifecycle lifecycle() {
        return EventLifecycle.MANAGED;
    }

    public String getMarker() {
        return marker;
    }

    public void setMarker(String marker) {
        this.marker = marker;
    }
}
