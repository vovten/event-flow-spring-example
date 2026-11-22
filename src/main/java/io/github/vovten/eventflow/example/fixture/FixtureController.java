package io.github.vovten.eventflow.example.fixture;

import io.github.vovten.eventflow.EventHandler;
import io.github.vovten.eventflow.channel.EventChannel;
import io.github.vovten.eventflow.channel.InternalEventChannel;
import io.github.vovten.eventflow.dispatcher.EventDispatcher;
import io.github.vovten.eventflow.event.Envelope;
import io.github.vovten.eventflow.event.Event;
import io.github.vovten.eventflow.example.event.DomainOrderEvent;
import io.github.vovten.eventflow.lifecycle.AcceptedAck;
import io.github.vovten.eventflow.lifecycle.FailureAck;
import io.github.vovten.eventflow.lifecycle.NoHandlerAck;
import io.github.vovten.eventflow.lifecycle.SuccessAck;
import io.github.vovten.eventflow.lifecycle.store.EventStatus;
import io.github.vovten.eventflow.lifecycle.store.EventStore;
import io.github.vovten.eventflow.lifecycle.store.StoredEvent;
import io.github.vovten.eventflow.publisher.EventPublisher;
import io.github.vovten.eventflow.registry.EventHandlerRegistry;
import io.github.vovten.eventflow.retry.RetryKind;
import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.annotation.Profile;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;

import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.UUID;

/**
 * Test-fixture API. Active only with the {@code fixtures} profile; it is not
 * part of the normal example application surface.
 */
@RestController
@RequestMapping("/api/fixture")
@Profile("fixtures")
public class FixtureController {

    private static final List<Class<? extends EventChannel>> INTERNAL_CHANNELS =
            List.of(InternalEventChannel.class);

    private final EventPublisher publisher;
    private final EventDispatcher dispatcher;
    private final EventStore eventStore;
    private final EventHandlerRegistry registry;
    private final FixtureRuntimeState state;
    private final String serviceName;

    public FixtureController(EventPublisher publisher,
                             EventDispatcher dispatcher,
                             EventStore eventStore,
                             @Qualifier("eventHandlerRegistry") EventHandlerRegistry registry,
                             FixtureRuntimeState state,
                             @Value("${event-flow.publisher.lifecycle.service-name:my-microservice}")
                             String serviceName) {
        this.publisher = publisher;
        this.dispatcher = dispatcher;
        this.eventStore = eventStore;
        this.registry = registry;
        this.state = state;
        this.serviceName = serviceName;
    }

    @PostMapping("/events/no-handler")
    public EventRef noHandler() {
        return new EventRef(publish(new NoHandlerManagedEvent("fixture"), null));
    }

    @PostMapping("/events/slow")
    public EventRef slow(@RequestParam(defaultValue = "1000") long delayMs) {
        return new EventRef(publish(new SlowEvent(delayMs, "fixture"), null));
    }

    @PostMapping("/events/slow-external")
    public EventRef slowExternal(@RequestParam(defaultValue = "3000") long delayMs) {
        return new EventRef(publish(new ExternalSlowEvent(delayMs, "fixture"), null));
    }

    @PostMapping("/events/hang")
    public EventRef hang() {
        return new EventRef(publish(new HangEvent("fixture"), null));
    }

    @PostMapping("/events/multi-fail")
    public EventRef multiFail(@RequestParam(defaultValue = "1") int failures) {
        return new EventRef(publish(new MultiFailEvent(failures, "fixture"), null));
    }

    @PostMapping("/events/partial-fail")
    public EventRef partialFail(@RequestParam(defaultValue = "1") int failures) {
        return new EventRef(publish(new PartialFailEvent(failures, "fixture"), null));
    }

    @PostMapping("/events/count")
    public EventRef count(@RequestParam String marker,
                          @RequestParam(required = false) UUID processId) {
        return new EventRef(publish(new CountEvent(marker), processId));
    }

    @PostMapping("/events/seed")
    public EventRef seed(@RequestParam(defaultValue = "FixtureSeededEvent") String eventType,
                         @RequestParam(defaultValue = "NEW") EventStatus status,
                         @RequestParam(required = false) UUID processId) {
        UUID eventId = UUID.randomUUID();
        eventStore.save(StoredEvent.newEvent(eventId, eventType, serviceName, "{}", processId, status));
        return new EventRef(eventId);
    }

    @PostMapping("/events/repeat")
    public EventRef repeat(@RequestParam UUID eventId,
                           @RequestParam String marker,
                           @RequestParam(defaultValue = "1") int count) {
        for (int i = 0; i < count; i++) {
            publisher.prepare(new CountEvent(marker))
                    .withEventId(eventId)
                    .publish()
                    .join();
        }
        return new EventRef(eventId);
    }

    @PostMapping("/hang/release")
    public Map<String, Object> releaseHang() {
        state.releaseHang();
        return Map.of("released", true);
    }

    @PostMapping("/reset")
    public Map<String, Object> reset() {
        state.reset();
        return Map.of("reset", true);
    }

    @GetMapping("/state")
    public Map<String, Integer> state() {
        return state.snapshot();
    }

    @GetMapping("/wiring")
    public Wiring wiring() {
        return new Wiring(
                publisher.getClass().getName(),
                dispatcher.getClass().getName(),
                eventStore.getClass().getName(),
                registry.getClass().getName()
        );
    }

    @GetMapping("/store/{eventId}")
    public Map<String, Object> stored(@PathVariable UUID eventId) {
        var found = eventStore.findById(eventId);
        if (found.isEmpty()) {
            return Map.of("found", false);
        }
        var event = found.get();
        return Map.of(
                "found", true,
                "eventId", event.eventId(),
                "eventType", event.eventType(),
                "status", event.status().name(),
                "retryCount", event.retryCount(),
                "errorDetails", event.errorDetails() == null ? "" : event.errorDetails()
        );
    }

    @GetMapping("/registry/{kind}")
    public List<String> handlers(@PathVariable String kind) {
        return registry.getHandlers(eventFor(kind)).stream()
                .map(EventHandler::name)
                .toList();
    }

    @PostMapping("/acks/{kind}")
    public EventRef ack(@PathVariable String kind,
                        @RequestParam UUID eventId,
                        @RequestParam(defaultValue = "FixtureEvent") String eventType,
                        @RequestParam(required = false) String service,
                        @RequestParam(defaultValue = "1") int attempt,
                        @RequestParam(defaultValue = "true") boolean retryable,
                        @RequestParam(required = false) UUID processId,
                        @RequestParam(defaultValue = "default") String policyName) {
        String ackService = service == null || service.isBlank() ? serviceName : service;
        Event ack = switch (kind) {
            case "accepted" -> new AcceptedAck(UUID.randomUUID(), eventId, eventType,
                    ackService, attempt, 0L, INTERNAL_CHANNELS, Instant.now());
            case "no-handler" -> new NoHandlerAck(UUID.randomUUID(), eventId, eventType,
                    ackService, attempt, INTERNAL_CHANNELS, Instant.now());
            case "success" -> new SuccessAck(UUID.randomUUID(), eventId, eventType,
                    ackService, INTERNAL_CHANNELS, processId, Instant.now(),
                    RetryKind.PROCESSING, attempt);
            case "failure" -> new FailureAck(UUID.randomUUID(), eventId, eventType,
                    ackService, "fixture failure", INTERNAL_CHANNELS, processId, Instant.now(),
                    RetryKind.PROCESSING, attempt, retryable, List.of(),
                    "java.lang.IllegalStateException", 0L, policyName);
            default -> throw new IllegalArgumentException("Unknown ack kind: " + kind);
        };
        publisher.publish(ack).join();
        return new EventRef(eventId);
    }

    private UUID publish(Event event, UUID processId) {
        UUID eventId = UUID.randomUUID();
        var builder = publisher.prepare(event).withEventId(eventId);
        if (processId != null) {
            builder.withProcessId(processId);
        }
        builder.publish().join();
        return eventId;
    }

    private static Event eventFor(String kind) {
        return switch (kind) {
            case "no-handler" -> new NoHandlerManagedEvent("fixture");
            case "slow" -> new SlowEvent(0, "fixture");
            case "slow-external" -> new ExternalSlowEvent(0, "fixture");
            case "hang" -> new HangEvent("fixture");
            case "multi-fail" -> new MultiFailEvent(0, "fixture");
            case "partial-fail" -> new PartialFailEvent(0, "fixture");
            case "count" -> new CountEvent("fixture");
            case "domain" -> Envelope.of(new DomainOrderEvent(1L));
            default -> throw new IllegalArgumentException("Unknown fixture event: " + kind);
        };
    }

    public record EventRef(UUID eventId) {
    }

    public record Wiring(String publisher, String dispatcher, String eventStore, String registry) {
    }
}
