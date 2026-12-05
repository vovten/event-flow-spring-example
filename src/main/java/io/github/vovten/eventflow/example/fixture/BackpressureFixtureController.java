package io.github.vovten.eventflow.example.fixture;

import io.github.vovten.eventflow.dispatcher.EventDispatcher;
import io.github.vovten.eventflow.dispatcher.HandlerResults;
import io.github.vovten.eventflow.publisher.EventPublisher;
import io.github.vovten.eventflow.transport.SendResults;
import org.springframework.context.annotation.Profile;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;

import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;

/**
 * Test-fixture API for the dispatcher backpressure scenarios ({@code BP-*}).
 * <p>
 * {@link #burst(int, long)} publishes a controllable number of
 * {@link SlowEvent}s through the local-queue channel and reports how many were
 * accepted by the queue versus rejected as queue-full. {@link #dispatch(String, String)}
 * calls {@link EventDispatcher#dispatch(io.github.vovten.eventflow.event.Event,
 * EventDispatcher.DispatchOrigin)} and reports how long the calling thread was
 * blocked, which distinguishes the {@code TRANSPORT} (backpressure) and
 * {@code INTERNAL} (non-blocking) dispatch origins.
 * <p>
 * Active only with the {@code fixtures} profile.
 */
@RestController
@RequestMapping("/api/fixture/backpressure")
@Profile("fixtures")
public class BackpressureFixtureController {

    private final EventPublisher publisher;
    private final EventDispatcher dispatcher;

    public BackpressureFixtureController(EventPublisher publisher, EventDispatcher dispatcher) {
        this.publisher = publisher;
        this.dispatcher = dispatcher;
    }

    /**
     * Publishes {@code count} slow events and reports the queue verdict for each.
     *
     * @param count   number of events to publish
     * @param delayMs handler sleep per event
     * @return accepted/rejected event identifiers and the publish duration
     */
    @PostMapping("/burst")
    public Map<String, Object> burst(@RequestParam int count,
                                     @RequestParam(defaultValue = "1000") long delayMs) {
        long start = System.nanoTime();
        List<UUID> accepted = new ArrayList<>();
        List<UUID> rejected = new ArrayList<>();
        List<UUID> all = new ArrayList<>();
        for (int i = 0; i < count; i++) {
            UUID eventId = UUID.randomUUID();
            all.add(eventId);
            String marker = "bp-" + eventId;
            try {
                SendResults results = publisher.prepare(new SlowEvent(delayMs, marker))
                        .withEventId(eventId)
                        .publish()
                        .join();
                if (results.isAllFailure()) {
                    rejected.add(eventId);
                } else {
                    accepted.add(eventId);
                }
            } catch (RuntimeException e) {
                rejected.add(eventId);
            }
        }
        Map<String, Object> response = new LinkedHashMap<>();
        response.put("requested", count);
        response.put("accepted", accepted.size());
        response.put("rejected", rejected.size());
        response.put("durationMs", elapsedMs(start));
        response.put("eventIds", all);
        response.put("acceptedEventIds", accepted);
        response.put("rejectedEventIds", rejected);
        return response;
    }

    /**
     * Dispatches one {@link CountEvent} with an explicit origin and reports the
     * time the calling thread spent inside {@code dispatch()}.
     *
     * @param origin {@code transport} or {@code internal}
     * @param marker correlation marker for the fixture counter
     * @return elapsed time, whether the future was already done and, when done,
     *         the failure classification
     */
    @PostMapping("/dispatch")
    public Map<String, Object> dispatch(@RequestParam String origin,
                                        @RequestParam String marker) {
        EventDispatcher.DispatchOrigin dispatchOrigin =
                EventDispatcher.DispatchOrigin.valueOf(origin.toUpperCase(Locale.ROOT));
        long start = System.nanoTime();
        CompletableFuture<HandlerResults> future =
                dispatcher.dispatch(new CountEvent(marker), dispatchOrigin);
        Map<String, Object> response = new LinkedHashMap<>();
        response.put("origin", dispatchOrigin.name());
        response.put("marker", marker);
        response.put("elapsedMs", elapsedMs(start));
        response.put("doneAtReturn", future.isDone());
        if (future.isDone()) {
            addFailureDetails(response, future.join());
        }
        return response;
    }

    private static void addFailureDetails(Map<String, Object> response, HandlerResults results) {
        response.put("allSuccess", results.isAllSuccess());
        response.put("allFailure", results.isAllFailure());
        results.getFirstFailure().ifPresent(failure -> {
            response.put("failureKind",
                    failure.failureKind() == null ? null : failure.failureKind().name());
            response.put("retryable", failure.retryable());
            response.put("attempts", failure.attempts());
            response.put("errorDetails", failure.errorDetails());
        });
    }

    private static long elapsedMs(long startNanos) {
        return (System.nanoTime() - startNanos) / 1_000_000;
    }
}
