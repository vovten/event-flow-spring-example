package io.github.vovten.eventflow.example.fixture;

import io.github.vovten.eventflow.EventListener;
import io.github.vovten.eventflow.event.Envelope;
import org.springframework.context.annotation.Profile;
import org.springframework.stereotype.Component;

/**
 * Listener fixtures covering slow, hanging, all-failure, partial-failure, and
 * counting scenarios.
 */
@Component
@Profile("fixtures")
public class FixtureListeners {

    private final FixtureRuntimeState state;

    public FixtureListeners(FixtureRuntimeState state) {
        this.state = state;
    }

    @EventListener(FailingKafkaEvent.class)
    public void onFailingKafka(Envelope<FailingKafkaEvent> envelope) {
        throw new IllegalStateException("failing Kafka fixture " + envelope.payload().marker());
    }

    @EventListener(SlowEvent.class)
    public void onSlow(Envelope<SlowEvent> envelope) {
        sleep(envelope.payload().delayMs());
        state.increment("slow:" + envelope.eventId());
    }

    @EventListener(ExternalSlowEvent.class)
    public void onExternalSlow(Envelope<ExternalSlowEvent> envelope) {
        sleep(envelope.payload().delayMs());
        state.increment("externalSlow:" + envelope.eventId());
    }

    @EventListener(HangEvent.class)
    public void onHang(Envelope<HangEvent> envelope) {
        state.awaitHang();
        state.increment("hang:" + envelope.eventId());
    }

    @EventListener(CountEvent.class)
    public void onCount(CountEvent event) {
        state.increment("count:" + event.marker());
    }

    @EventListener(MultiFailEvent.class)
    public void onMultiFailA(Envelope<MultiFailEvent> envelope) {
        failUntilBudget("multiA", envelope, envelope.payload().failuresBeforeSuccess());
    }

    @EventListener(MultiFailEvent.class)
    public void onMultiFailB(Envelope<MultiFailEvent> envelope) {
        failUntilBudget("multiB", envelope, envelope.payload().failuresBeforeSuccess());
    }

    @EventListener(PartialFailEvent.class)
    public void onPartialHealthy(Envelope<PartialFailEvent> envelope) {
        state.increment("partialHealthy:" + envelope.eventId());
    }

    @EventListener(PartialFailEvent.class)
    public void onPartialFailing(Envelope<PartialFailEvent> envelope) {
        failUntilBudget("partialFailing", envelope, envelope.payload().failuresBeforeSuccess());
    }

    private void failUntilBudget(String prefix, Envelope<?> envelope, int failuresBeforeSuccess) {
        String key = prefix + ":" + envelope.eventId();
        if (state.shouldFail(key, failuresBeforeSuccess)) {
            throw new IllegalStateException("Fixture failure for " + key);
        }
        state.increment(prefix + "Success:" + envelope.eventId());
    }

    private static void sleep(long delayMs) {
        if (delayMs <= 0) {
            return;
        }
        try {
            Thread.sleep(delayMs);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new IllegalStateException("interrupted", e);
        }
    }
}
