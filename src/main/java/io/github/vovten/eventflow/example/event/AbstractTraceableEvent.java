package io.github.vovten.eventflow.example.event;

import com.fasterxml.jackson.annotation.JsonAlias;
import com.fasterxml.jackson.annotation.JsonCreator;
import com.fasterxml.jackson.annotation.JsonGetter;
import com.fasterxml.jackson.annotation.JsonProperty;
import io.github.vovten.eventflow.event.TraceableEvent;

import java.time.Instant;
import java.util.Objects;
import java.util.UUID;

/**
 * Application-side replacement for the removed library {@code AbstractTraceableEvent}.
 * <p>
 * The 2.0.0 release removed the deprecated base class in favour of {@code Envelope}
 * composition. The example still exercises the traceable-event wire format, so the
 * minimal implementation lives here instead of in the library.
 */
public abstract class AbstractTraceableEvent implements TraceableEvent {

    private final UUID eventId;
    private final UUID processId;
    private final Instant occurredAt;

    protected AbstractTraceableEvent() {
        this.eventId = UUID.randomUUID();
        this.processId = null;
        this.occurredAt = Instant.now();
    }

    protected AbstractTraceableEvent(UUID processId) {
        this.eventId = UUID.randomUUID();
        this.processId = processId;
        this.occurredAt = Instant.now();
    }

    protected AbstractTraceableEvent(UUID processId, Instant occurredAt) {
        this.eventId = UUID.randomUUID();
        this.processId = processId;
        this.occurredAt = Objects.requireNonNull(occurredAt, "occurredAt must not be null");
    }

    protected AbstractTraceableEvent(Instant occurredAt) {
        this.eventId = UUID.randomUUID();
        this.processId = null;
        this.occurredAt = Objects.requireNonNull(occurredAt, "occurredAt must not be null");
    }

    @JsonCreator
    protected AbstractTraceableEvent(
            @JsonProperty("eventId") @JsonAlias("uid") UUID eventId,
            @JsonProperty("processId") @JsonAlias("traceId") UUID processId,
            @JsonProperty("occurredAt") Instant occurredAt) {
        this.eventId = Objects.requireNonNull(eventId, "eventId must not be null");
        this.processId = processId;
        this.occurredAt = Objects.requireNonNull(occurredAt, "occurredAt must not be null");
    }

    @JsonGetter("eventId")
    @Override
    public UUID eventId() {
        return eventId;
    }

    @JsonGetter("processId")
    @Override
    public UUID processId() {
        return processId;
    }

    @JsonGetter("occurredAt")
    @Override
    public Instant occurredAt() {
        return occurredAt;
    }

    @Override
    public boolean equals(Object o) {
        if (this == o) {
            return true;
        }
        if (o == null || getClass() != o.getClass()) {
            return false;
        }
        AbstractTraceableEvent that = (AbstractTraceableEvent) o;
        return eventId.equals(that.eventId);
    }

    @Override
    public int hashCode() {
        return eventId.hashCode();
    }

    @Override
    public String toString() {
        return String.format("%s{eventId=%s, processId=%s, occurredAt=%s, type=%s}",
                getClass().getSimpleName(), eventId, processId, occurredAt, type().getSimpleName());
    }
}
