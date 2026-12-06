package io.github.vovten.eventflow.example.fixture;

import io.github.vovten.eventflow.EventListener;
import io.github.vovten.eventflow.event.Envelope;
import org.springframework.context.annotation.Profile;
import org.springframework.stereotype.Component;

/**
 * Listeners for every event-creation style used by the publication scenarios.
 */
@Component
@Profile("fixtures")
public class PublicationListeners {

    private final FixtureRuntimeState state;

    public PublicationListeners(FixtureRuntimeState state) {
        this.state = state;
    }

    @EventListener
    public void onPojo(Envelope<PojoCountPayload> envelope) {
        state.increment("pojo:" + envelope.payload().marker());
    }

    @EventListener
    public void onAnnotated(Envelope<AnnotatedCountEvent> envelope) {
        state.increment("annotated:" + envelope.payload().marker());
    }

    @EventListener
    public void onAllChannels(Envelope<AllChannelsEvent> envelope) {
        state.increment("all:" + envelope.payload().marker());
    }

    @EventListener(TraceableCountEvent.class)
    public void onTraceable(TraceableCountEvent event) {
        state.increment("traceable:" + event.getMarker());
    }
}
