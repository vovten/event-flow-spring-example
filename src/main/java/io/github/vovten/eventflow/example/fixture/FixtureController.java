package io.github.vovten.eventflow.example.fixture;

import io.github.vovten.eventflow.EventHandler;
import io.github.vovten.eventflow.channel.BroadcastEventChannel;
import io.github.vovten.eventflow.channel.EventChannel;
import io.github.vovten.eventflow.channel.ExternalEventChannel;
import io.github.vovten.eventflow.channel.InternalEventChannel;
import io.github.vovten.eventflow.dispatcher.EventDispatcher;
import io.github.vovten.eventflow.event.Envelope;
import io.github.vovten.eventflow.event.Event;
import io.github.vovten.eventflow.example.event.DomainOrderEvent;
import io.github.vovten.eventflow.example.event.ExternalOrderCreatedEvent;
import io.github.vovten.eventflow.example.infrastructure.kafka.CustomKafkaKeyResolver;
import io.github.vovten.eventflow.example.web.DeliveryFailedException;
import io.github.vovten.eventflow.lifecycle.ack.AcceptedAck;
import io.github.vovten.eventflow.lifecycle.EventLifecyclePublisher;
import io.github.vovten.eventflow.lifecycle.EventLifecyclePublisherOptions;
import io.github.vovten.eventflow.lifecycle.retry.repository.LifecycleRepository;
import io.github.vovten.eventflow.lifecycle.retry.store.EventRetryStore;
import io.github.vovten.eventflow.lifecycle.retry.store.RetryReason;
import io.github.vovten.eventflow.lifecycle.retry.store.RetryTask;
import io.github.vovten.eventflow.lifecycle.ack.FailureAck;
import io.github.vovten.eventflow.lifecycle.ack.NoHandlerAck;
import io.github.vovten.eventflow.lifecycle.ack.SuccessAck;
import io.github.vovten.eventflow.lifecycle.store.EventStatus;
import io.github.vovten.eventflow.lifecycle.store.EventStore;
import io.github.vovten.eventflow.lifecycle.store.StoredEvent;
import io.github.vovten.eventflow.publisher.ChannelEventPublisher;
import io.github.vovten.eventflow.publisher.EventPublisher;
import io.github.vovten.eventflow.registry.EventHandlerRegistry;
import io.github.vovten.eventflow.retry.RetryKind;
import io.github.vovten.eventflow.serialization.EventSerializer;
import io.github.vovten.eventflow.serialization.EventSerializerFactory;
import io.github.vovten.eventflow.transport.SendResults;
import io.github.vovten.eventflow.transport.outgoing.LocalQueueOutTransport;
import io.github.vovten.eventflow.util.EventUtils;
import org.apache.kafka.clients.admin.AdminClient;
import org.apache.kafka.clients.admin.AdminClientConfig;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.annotation.Profile;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.LinkedBlockingDeque;

/**
 * Test-fixture API. Active only with the {@code fixtures} profile; it is not
 * part of the normal example application surface.
 */
@RestController
@RequestMapping("/api/fixture")
@Profile("fixtures")
public class FixtureController {

    private static final Logger log = LoggerFactory.getLogger(FixtureController.class);

    private static final List<Class<? extends EventChannel>> INTERNAL_CHANNELS =
            List.of(InternalEventChannel.class);

    private final EventPublisher publisher;
    private final EventDispatcher dispatcher;
    private final EventStore eventStore;
    private final EventHandlerRegistry registry;
    private final FixtureRuntimeState state;
    private final EventSerializerFactory serializerFactory;
    private final CustomKafkaKeyResolver keyResolver;
    private final String serviceName;
    private final ObjectProvider<LifecycleRepository> lifecycleRepositoryProvider;
    private final ObjectProvider<EventRetryStore> retryStoreProvider;

    public FixtureController(EventPublisher publisher,
                             EventDispatcher dispatcher,
                             EventStore eventStore,
                             @Qualifier("eventHandlerRegistry") EventHandlerRegistry registry,
                             FixtureRuntimeState state,
                             EventSerializerFactory serializerFactory,
                             CustomKafkaKeyResolver keyResolver,
                             @Value("${event-flow.publisher.lifecycle.service-name:my-microservice}")
                             String serviceName,
                             ObjectProvider<LifecycleRepository> lifecycleRepositoryProvider,
                             ObjectProvider<EventRetryStore> retryStoreProvider) {
        this.publisher = publisher;
        this.dispatcher = dispatcher;
        this.eventStore = eventStore;
        this.registry = registry;
        this.state = state;
        this.serializerFactory = serializerFactory;
        this.keyResolver = keyResolver;
        this.serviceName = serviceName;
        this.lifecycleRepositoryProvider = lifecycleRepositoryProvider;
        this.retryStoreProvider = retryStoreProvider;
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

    @PostMapping("/serialization/roundtrip")
    public Map<String, Object> serializationRoundtrip(
            @RequestParam(defaultValue = "myJson") String serializerName,
            @RequestParam String marker,
            @RequestParam(required = false) UUID processId,
            @RequestParam(required = false) String metadata,
            @RequestParam(required = false) String channels) {
        Map<String, String> meta = metadata == null ? Map.of() : Map.of("fixture", metadata);
        List<Class<? extends EventChannel>> channelList =
                channels == null ? null : channelClasses(channels);
        Envelope<CountEvent> envelope = new Envelope<>(UUID.randomUUID(), processId, Instant.now(),
                new CountEvent(marker), meta, channelList);
        EventSerializer serializer = serializerFactory.getByName(serializerName);
        byte[] data = serializer.serialize(envelope);
        Envelope<?> restored = serializer.deserialize(data, Envelope.class);
        Map<String, Object> result = new LinkedHashMap<>();
        result.put("serializer", serializer.getName());
        result.put("detected", serializerFactory.getByData(data).getName());
        result.put("code", serializer.getCode() & 0xFF);
        result.put("firstByte", String.format("0x%02x", data[0] & 0xFF));
        result.put("length", data.length);
        result.put("eventId", restored.eventId().toString());
        result.put("processId", restored.processId() == null ? null : restored.processId().toString());
        result.put("metadata", restored.metadata());
        result.put("payloadClass", restored.payload().getClass().getName());
        result.put("payload", restored.payload().toString());
        result.put("channels", restored.channels().stream().map(Class::getSimpleName).toList());
        return result;
    }

    @PostMapping("/serialization/roundtrip-probe")
    public Map<String, Object> serializationRoundtripProbe(
            @RequestParam double amount,
            @RequestParam long count,
            @RequestParam String occurredAt) {
        EventSerializer serializer = serializerFactory.getByName("myJson");
        Envelope<SerdeProbeEvent> envelope = Envelope.of(
                new SerdeProbeEvent(amount, count, Instant.parse(occurredAt)));
        byte[] data = serializer.serialize(envelope);
        Envelope<?> restored = serializer.deserialize(data, Envelope.class);
        SerdeProbeEvent payload = (SerdeProbeEvent) restored.payload();
        return Map.of(
                "firstByte", String.format("0x%02x", data[0] & 0xFF),
                "amount", payload.amount(),
                "count", payload.count(),
                "occurredAt", payload.occurredAt().toString()
        );
    }

    @PostMapping("/serialization/roundtrip-pojo")
    public Map<String, Object> serializationRoundtripPojo(
            @RequestParam(defaultValue = "myJson") String serializerName,
            @RequestParam String marker) {
        EventSerializer serializer = serializerFactory.getByName(serializerName);
        Envelope<PojoCountPayload> envelope = Envelope.of(new PojoCountPayload(marker));
        byte[] data = serializer.serialize(envelope);
        Envelope<?> restored = serializer.deserialize(data, Envelope.class);
        return Map.of(
                "firstByte", String.format("0x%02x", data[0] & 0xFF),
                "payloadClass", restored.payload().getClass().getName(),
                "payload", restored.payload().toString()
        );
    }

    @PostMapping("/serialization/roundtrip-annotated")
    public Map<String, Object> serializationRoundtripAnnotated(
            @RequestParam(defaultValue = "myJson") String serializerName,
            @RequestParam String marker) {
        EventSerializer serializer = serializerFactory.getByName(serializerName);
        Envelope<AnnotatedCountEvent> envelope = Envelope.of(new AnnotatedCountEvent(marker));
        byte[] data = serializer.serialize(envelope);
        Envelope<?> restored = serializer.deserialize(data, Envelope.class);
        return Map.of(
                "firstByte", String.format("0x%02x", data[0] & 0xFF),
                "payloadClass", restored.payload().getClass().getName(),
                "channels", restored.channels().stream().map(Class::getSimpleName).toList()
        );
    }

    @PostMapping("/publish/external")
    public Map<String, Object> publishExternal(@RequestParam Long orderId,
                                               @RequestParam String marker) {
        publisher.prepare(new io.github.vovten.eventflow.example.event.ExternalOrderCreatedEvent(orderId))
                .withMetadata("fixture", marker)
                .publish()
                .join();
        return Map.of("orderId", orderId, "marker", marker);
    }

    /**
     * Fire-and-forget variant of {@link #publishExternal} used to measure the
     * library ceiling without the Tomcat thread-pool confound.
     * <p>
     * The blocking {@code .join()} in the synchronous fixtures makes the HTTP
     * thread wait for the whole publish path, so a load generator measures the
     * servlet container (200 threads / publish latency) rather than the
     * library. Here the publish is started and abandoned, and the response is
     * returned immediately.
     *
     * @param orderId order identifier passed to the event
     * @param marker  fixture marker stored as event metadata
     * @return the accepted order id and marker
     */
    @PostMapping("/publish/external-async")
    public Map<String, Object> publishExternalAsync(@RequestParam Long orderId,
                                                    @RequestParam String marker) {
        publisher.prepare(new io.github.vovten.eventflow.example.event.ExternalOrderCreatedEvent(orderId))
                .withMetadata("fixture", marker)
                .publish()
                .exceptionally(error -> {
                    log.warn("async publish failed for order {}", orderId, error);
                    return null;
                });
        return Map.of("orderId", orderId, "marker", marker, "mode", "async");
    }

    /**
     * Fire-and-forget variant of {@link #slowExternal} for MANAGED events.
     *
     * @param delayMs handler delay in milliseconds
     * @return the accepted delay
     * @see #publishExternalAsync(Long, String)
     */
    @PostMapping("/events/slow-external-async")
    public Map<String, Object> slowExternalAsync(@RequestParam(defaultValue = "0") long delayMs) {
        publisher.prepare(new ExternalSlowEvent(delayMs, "fixture"))
                .withEventId(UUID.randomUUID())
                .publish()
                .exceptionally(error -> {
                    log.warn("async publish failed for slow event", error);
                    return null;
                });
        return Map.of("delayMs", delayMs, "mode", "async");
    }

    @GetMapping("/key")
    public Map<String, Object> key(@RequestParam String type,
                                   @RequestParam(required = false) Long orderId) {
        Event event = switch (type) {
            case "external" -> Envelope.of(new ExternalOrderCreatedEvent(orderId));
            case "external-null" -> Envelope.of(new ExternalOrderCreatedEvent(null));
            case "count" -> Envelope.of(new CountEvent("key"));
            case "annotated" -> Envelope.of(new AnnotatedCountEvent("key"));
            default -> throw new IllegalArgumentException("Unknown key type: " + type);
        };
        return Map.of("type", type, "key", String.valueOf(keyResolver.resolveKey(event)));
    }

    @PostMapping("/publish/direct")
    public Map<String, Object> publishDirect(@RequestParam String marker) {
        publisher.publish(new CountEvent(marker)).join();
        return Map.of("marker", marker, "mode", "publish(Event)");
    }

    @PostMapping("/publish/pojo")
    public Map<String, Object> publishPojo(@RequestParam String marker) {
        publisher.publish(new PojoCountPayload(marker)).join();
        return Map.of("marker", marker, "mode", "publish(T)");
    }

    @PostMapping("/publish/pojo-process")
    public Map<String, Object> publishPojoProcess(@RequestParam String marker,
                                                  @RequestParam UUID processId) {
        publisher.publish(processId, new PojoCountPayload(marker)).join();
        return Map.of("marker", marker, "mode", "publish(processId, T)");
    }

    @PostMapping("/publish/prepare")
    public Map<String, Object> publishPrepare(@RequestParam String marker,
                                              @RequestParam UUID processId,
                                              @RequestParam String metadata) {
        publisher.prepare(new PojoCountPayload(marker))
                .withProcessId(processId)
                .withMetadata("fixture", metadata)
                .publish()
                .join();
        return Map.of("marker", marker, "mode", "prepare().withMetadata()");
    }

    @PostMapping("/publish/envelope")
    public Map<String, Object> publishEnvelope(@RequestParam String marker) {
        publisher.publish(Envelope.of(new CountEvent(marker))).join();
        return Map.of("marker", marker, "mode", "publish(Envelope)");
    }

    @PostMapping("/publish/envelope/event-id")
    public EventRef publishEnvelopeWithEventId(@RequestParam UUID eventId,
                                               @RequestParam String marker) {
        publisher.publish(Envelope.builder(new CountEvent(marker)).eventId(eventId).build()).join();
        return new EventRef(eventId);
    }

    @PostMapping("/publish/envelope/process")
    public Map<String, Object> publishEnvelopeWithProcess(@RequestParam UUID processId,
                                                          @RequestParam String marker) {
        publisher.publish(Envelope.builder(new CountEvent(marker)).processId(processId).build()).join();
        return Map.of("marker", marker, "processId", processId);
    }

    @PostMapping("/publish/envelope/event-process")
    public EventRef publishEnvelopeWithEventAndProcess(@RequestParam UUID eventId,
                                                       @RequestParam UUID processId,
                                                       @RequestParam String marker) {
        publisher.publish(Envelope.builder(new CountEvent(marker))
                .eventId(eventId).processId(processId).build()).join();
        return new EventRef(eventId);
    }

    @PostMapping("/publish/envelope/channels")
    public Map<String, Object> publishEnvelopeWithChannels(@RequestParam String marker,
                                                           @RequestParam String channels) {
        List<Class<? extends EventChannel>> list = channelClasses(channels);
        @SuppressWarnings("unchecked")
        Class<? extends EventChannel>[] array = list.toArray(new Class[0]);
        publisher.publish(Envelope.of(new CountEvent(marker), array)).join();
        return Map.of("marker", marker, "channels", channels);
    }

    @PostMapping("/publish/envelope/metadata")
    public Map<String, Object> publishEnvelopeWithMetadata(@RequestParam String marker,
                                                           @RequestParam UUID processId,
                                                           @RequestParam String metadata) {
        Envelope<CountEvent> envelope = new Envelope<>(
                UUID.randomUUID(), processId, Instant.now(), new CountEvent(marker),
                Map.of("fixture", metadata));
        publisher.publish(envelope).join();
        return Map.of("marker", marker, "processId", processId);
    }

    @PostMapping("/publish/envelope/pojo")
    public Map<String, Object> publishEnvelopePojo(@RequestParam String marker) {
        publisher.publish(Envelope.of(new PojoCountPayload(marker))).join();
        return Map.of("marker", marker, "mode", "Envelope.of(pojo)");
    }

    @PostMapping("/publish/envelope/annotated")
    public Map<String, Object> publishEnvelopeAnnotated(@RequestParam String marker) {
        publisher.publish(Envelope.of(new AnnotatedCountEvent(marker))).join();
        return Map.of("marker", marker, "mode", "Envelope.of(annotated)");
    }

    @PostMapping("/publish/annotated")
    public Map<String, Object> publishAnnotated(@RequestParam String marker) {
        publisher.publish(new AnnotatedCountEvent(marker)).join();
        return Map.of("marker", marker, "mode", "@Event annotation");
    }

    @PostMapping("/publish/traceable")
    public Map<String, Object> publishTraceable(@RequestParam String marker) {
        publisher.publish(new TraceableCountEvent(marker)).join();
        return Map.of("marker", marker, "mode", "TraceableEvent");
    }

    @PostMapping("/publish/all-channels")
    public Map<String, Object> publishAllChannels(@RequestParam String marker) {
        publisher.publish(new AllChannelsEvent(marker)).join();
        return Map.of("marker", marker, "mode", "all channels");
    }

    @PostMapping("/publish/with-channels")
    public Map<String, Object> publishWithChannels(@RequestParam String marker,
                                                   @RequestParam String channels) {
        publisher.prepare(new CountEvent(marker))
                .withChannels(channelClasses(channels))
                .publish()
                .join();
        return Map.of("marker", marker, "mode", "withChannels");
    }

    @PostMapping("/publish/with-event-id")
    public EventRef publishWithEventId(@RequestParam UUID eventId, @RequestParam String marker) {
        publisher.prepare(new CountEvent(marker)).withEventId(eventId).publish().join();
        return new EventRef(eventId);
    }

    @PostMapping("/publish/with-occurred-at")
    public Map<String, Object> publishWithOccurredAt(@RequestParam String marker,
                                                     @RequestParam String occurredAt) {
        publisher.prepare(new CountEvent(marker))
                .withOccurredAt(Instant.parse(occurredAt))
                .publish()
                .join();
        return Map.of("marker", marker, "occurredAt", occurredAt);
    }

    @PostMapping("/dispatch")
    public Map<String, Object> dispatchDirect(@RequestParam String marker) {
        dispatcher.dispatch(new CountEvent(marker)).join();
        return Map.of("marker", marker, "mode", "dispatcher.dispatch");
    }

    @PostMapping("/events/seed-retry")
    public Map<String, Object> seedRetry(@RequestParam UUID eventId,
                                         @RequestParam(defaultValue = "PROCESSING") RetryKind kind,
                                         @RequestParam(defaultValue = "4") int attempt) {
        EventRetryStore store = retryStoreProvider.getIfAvailable();
        if (store == null) {
            throw new IllegalStateException("Durable retry store is disabled");
        }
        store.schedule(RetryTask.pending(eventId, serviceName, kind, attempt,
                RetryReason.HANDLER_FAILED, Instant.now(), null));
        return Map.of("eventId", eventId, "kind", kind.name(), "attempt", attempt);
    }

    @PostMapping("/events/failing-external")
    public EventRef failingExternal(@RequestParam(defaultValue = "failing") String marker) {
        return new EventRef(publish(new FailingKafkaEvent(marker), null));
    }

    @PostMapping("/publish/large-external")
    public Map<String, Object> publishLargeExternal(@RequestParam(defaultValue = "2000000") int bytes) {
        LargeExternalEvent event = new LargeExternalEvent("x".repeat(bytes));
        var results = publisher.publish(Envelope.of(event)).join();
        Map<String, Object> response = new LinkedHashMap<>();
        response.put("allFailure", results.isAllFailure());
        results.getFirstFailure().ifPresent(failure -> {
            response.put("error", failure.error() == null ? "" : failure.error().getClass().getName());
            response.put("details", failure.errorDetails() == null ? "" : failure.errorDetails());
        });
        return response;
    }

    @PostMapping("/events/seed-aged")
    public EventRef seedAged(@RequestParam(defaultValue = "PUBLISHED") EventStatus status,
                             @RequestParam(defaultValue = "60") long ageSeconds,
                             @RequestParam(defaultValue = "aged") String marker) {
        UUID eventId = UUID.randomUUID();
        String payload = EventUtils.toJson(Envelope.builder(new CountEvent(marker)).eventId(eventId).build());
        Instant old = Instant.now().minusSeconds(ageSeconds);
        eventStore.save(new StoredEvent(eventId, "CountEvent", serviceName, payload,
                FixtureDeadEndChannel.class.getName(), null, status, 0, false, old, old, null));
        return new EventRef(eventId);
    }

    /**
     * Publishes a MANAGED event routed to the dead-end channel: the publish
     * future fails with {@code EventPublisherConfigException} (HTTP 500), the
     * store row ends {@code FAILED} and the publish-failure listener reports
     * the attempt exactly once ({@code PF-*} scenarios).
     *
     * @param marker  correlation marker recorded in the payload
     * @param eventId caller-supplied event identifier, generated when absent
     * @return the event identifier used for the publish
     */
    @PostMapping("/publish-fail/managed")
    public Map<String, Object> publishFailManaged(@RequestParam String marker,
                                                  @RequestParam(required = false) UUID eventId) {
        UUID id = eventId != null ? eventId : UUID.randomUUID();
        publisher.prepare(new DeadEndManagedEvent(marker)).withEventId(id).publish().join();
        return Map.of("eventId", id, "marker", marker, "mode", "dead-end MANAGED");
    }

    /**
     * Publishes a PERSISTED event routed to the dead-end channel: the publish
     * future fails (HTTP 500), the store row stays {@code UNDEFINED} for the
     * whole lifecycle (ADR-0005) and the publish-failure listener reports the
     * attempt with {@code lifecycle=persisted} ({@code PF-*} scenarios).
     *
     * @param marker  correlation marker recorded in the payload
     * @param eventId caller-supplied event identifier, generated when absent
     * @return the event identifier used for the publish
     */
    @PostMapping("/publish-fail/persisted")
    public Map<String, Object> publishFailPersisted(@RequestParam String marker,
                                                    @RequestParam(required = false) UUID eventId) {
        UUID id = eventId != null ? eventId : UUID.randomUUID();
        publisher.prepare(new DeadEndPersistedEvent(marker)).withEventId(id).publish().join();
        return Map.of("eventId", id, "marker", marker, "mode", "dead-end PERSISTED");
    }

    @PostMapping("/delivery/queue-full")
    public Map<String, Object> deliveryQueueFull() {
        LifecycleRepository repository = lifecycleRepositoryProvider.getIfAvailable();
        if (repository == null) {
            throw new IllegalStateException("Durable delivery retries are disabled");
        }
        LinkedBlockingDeque<Event> queue = new LinkedBlockingDeque<>(1);
        EventPublisher origin = new ChannelEventPublisher(
                List.of(new InternalEventChannel(new LocalQueueOutTransport(queue))));
        EventLifecyclePublisher isolated = new EventLifecyclePublisher(origin, eventStore, serviceName,
                repository, new EventLifecyclePublisherOptions(true, Duration.ofMillis(300)));
        String marker = "delivery-" + UUID.randomUUID();
        isolated.prepare(new CountEvent(marker + "-filler"))
                .withEventId(UUID.randomUUID()).publish().join();
        UUID eventId = UUID.randomUUID();
        var results = isolated.prepare(new CountEvent(marker + "-failed"))
                .withEventId(eventId).publish().join();
        queue.clear();
        return Map.of("eventId", eventId, "marker", marker, "allFailure", results.isAllFailure());
    }

    @GetMapping("/committed")
    public Map<String, Object> committed(@RequestParam(defaultValue = "event-flow-group") String group) {
        java.util.Properties props = new java.util.Properties();
        props.put(AdminClientConfig.BOOTSTRAP_SERVERS_CONFIG, "localhost:9092");
        try (AdminClient admin = AdminClient.create(props)) {
            Map<String, Long> offsets = new LinkedHashMap<>();
            admin.listConsumerGroupOffsets(group).partitionsToOffsetAndMetadata().get()
                    .forEach((tp, om) -> offsets.put(tp.topic() + "-" + tp.partition(), om.offset()));
            return Map.of("group", group, "offsets", offsets);
        } catch (Exception e) {
            throw new IllegalStateException("Failed to read committed offsets", e);
        }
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
        if (attempt < 1) {
            throw new IllegalArgumentException("attempt must be >= 1, but was " + attempt);
        }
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
        requireDelivered(publisher.publish(ack).join());
        return new EventRef(eventId);
    }

    private UUID publish(Event event, UUID processId) {
        UUID eventId = UUID.randomUUID();
        var builder = publisher.prepare(event).withEventId(eventId);
        if (processId != null) {
            builder.withProcessId(processId);
        }
        requireDelivered(builder.publish().join());
        return eventId;
    }

    private static void requireDelivered(SendResults results) {
        if (results.isAllFailure()) {
            throw new DeliveryFailedException(false, results.getSummary());
        }
        if (results.isPartialSuccess()) {
            throw new DeliveryFailedException(true, results.getSummary());
        }
    }

    private static List<Class<? extends EventChannel>> channelClasses(String names) {
        List<Class<? extends EventChannel>> channels = new ArrayList<>();
        for (String name : names.split(",")) {
            switch (name.trim()) {
                case "internal" -> channels.add(InternalEventChannel.class);
                case "external" -> channels.add(ExternalEventChannel.class);
                case "broadcast" -> channels.add(BroadcastEventChannel.class);
                default -> throw new IllegalArgumentException("Unknown channel: " + name);
            }
        }
        return channels;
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
