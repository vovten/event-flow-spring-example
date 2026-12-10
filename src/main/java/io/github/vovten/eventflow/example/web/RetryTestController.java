package io.github.vovten.eventflow.example.web;

import io.github.vovten.eventflow.example.event.RetryDemoEvent;
import io.github.vovten.eventflow.example.web.dto.ManualRetryResponse;
import io.github.vovten.eventflow.example.web.dto.RetryTaskView;
import io.github.vovten.eventflow.example.web.dto.RetryTestResponse;
import io.github.vovten.eventflow.example.web.dto.RetryTestStatus;
import io.github.vovten.eventflow.lifecycle.retry.repository.LifecycleRepository;
import io.github.vovten.eventflow.lifecycle.retry.store.EventRetryStore;
import io.github.vovten.eventflow.lifecycle.store.EventStore;
import io.github.vovten.eventflow.lifecycle.store.StoredEvent;
import io.github.vovten.eventflow.publisher.EventPublisher;
import io.github.vovten.eventflow.retry.RetryKind;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;

import java.util.Optional;
import java.util.UUID;

/**
 * REST endpoints for exercising the processing-retry mechanism.
 * <p>
 * The controller publishes {@link RetryDemoEvent} with a configurable failure
 * pattern and exposes the resulting event/retry state. Retry behaviour itself
 * is configured in {@code application.yaml} or the {@code durable} profile.
 */
@RestController
@RequestMapping("/api/retry-tests")
public class RetryTestController {

    private static final String DEFAULT_FAILURES = "2";

    private final EventPublisher eventPublisher;
    private final EventStore eventStore;
    private final ObjectProvider<EventRetryStore> retryStoreProvider;
    private final ObjectProvider<LifecycleRepository> lifecycleRepositoryProvider;
    private final String serviceName;
    private final boolean processingRetryEnabled;

    public RetryTestController(EventPublisher eventPublisher,
                               EventStore eventStore,
                               ObjectProvider<EventRetryStore> retryStoreProvider,
                               ObjectProvider<LifecycleRepository> lifecycleRepositoryProvider,
                               @Value("${event-flow.publisher.lifecycle.service-name:my-microservice}")
                               String serviceName,
                               @Value("${event-flow.publisher.lifecycle.retry.processing.enabled:false}")
                               boolean processingRetryEnabled) {
        this.eventPublisher = eventPublisher;
        this.eventStore = eventStore;
        this.retryStoreProvider = retryStoreProvider;
        this.lifecycleRepositoryProvider = lifecycleRepositoryProvider;
        this.serviceName = serviceName;
        this.processingRetryEnabled = processingRetryEnabled;
    }

    /**
     * Publishes a retry-demo event.
     *
     * @param failures number of handler invocations that must fail before success;
     *                 a negative value makes the listener fail forever
     * @param policy   retry-policy source: {@code default}, {@code method}, {@code type} or {@code custom}
     * @param message  free-form payload for log correlation
     * @return identifiers of the published event and its test run
     */
    @PostMapping
    public RetryTestResponse start(
            @RequestParam(defaultValue = DEFAULT_FAILURES) int failures,
            @RequestParam(defaultValue = RetryDemoEvent.MODE_DEFAULT) String policy,
            @RequestParam(defaultValue = "retry demo") String message) {
        String testId = UUID.randomUUID().toString();
        UUID eventId = UUID.randomUUID();
        RetryDemoEvent event = new RetryDemoEvent(testId, failures, policy, message);
        eventPublisher.prepare(event).withEventId(eventId).publish().join();
        return new RetryTestResponse(testId, eventId, failures, policy);
    }

    /**
     * Returns the current lifecycle status and durable retry rows of an event.
     *
     * @param eventId event identifier returned by {@link #start(int, String, String)}
     * @return event and retry state, or 404 when the event is unknown
     */
    @GetMapping("/{eventId}")
    public ResponseEntity<RetryTestStatus> status(@PathVariable UUID eventId) {
        Optional<StoredEvent> stored = eventStore.findById(eventId);
        if (stored.isEmpty()) {
            return ResponseEntity.notFound().build();
        }
        StoredEvent event = stored.get();
        return ResponseEntity.ok(new RetryTestStatus(
                event.eventId(),
                event.eventType(),
                event.status().name(),
                event.retryCount(),
                event.createdAt(),
                event.updatedAt(),
                event.errorDetails(),
                retryTask(eventId, RetryKind.PROCESSING),
                retryTask(eventId, RetryKind.DELIVERY)
        ));
    }

    /**
     * Resets an event for a manual retry.
     * <p>
     * Requires the processing-retry scheduler, not merely the durable
     * repository. The repository bean is created when either retry domain is
     * enabled, so on the default profile (delivery on, processing off) a
     * repository-backed reset would flip the event to {@code NEW} and insert a
     * {@code PROCESSING} retry row that no scheduler ever consumes, stranding
     * the event permanently. Gate on the processing domain instead.
     *
     * @param eventId event identifier
     * @return confirmation message, 409 when durable retries are disabled
     */
    @PostMapping("/{eventId}/retry")
    public ResponseEntity<ManualRetryResponse> manualRetry(@PathVariable UUID eventId) {
        LifecycleRepository repository = lifecycleRepositoryProvider.getIfAvailable();
        if (repository == null || !processingRetryEnabled) {
            return ResponseEntity.status(HttpStatus.CONFLICT).body(new ManualRetryResponse(
                    eventId, "Durable retries are disabled; enable the 'durable' profile"));
        }
        try {
            boolean scheduled = repository.tryMarkForRetry(eventId, serviceName);
            if (!scheduled) {
                return ResponseEntity.status(HttpStatus.CONFLICT).body(new ManualRetryResponse(
                        eventId, "Manual retry failed: event is unknown or already scheduled"));
            }
            return ResponseEntity.ok(new ManualRetryResponse(eventId, "Event scheduled for manual retry"));
        } catch (RuntimeException e) {
            return ResponseEntity.status(HttpStatus.CONFLICT).body(new ManualRetryResponse(
                    eventId, "Manual retry failed: " + e.getMessage()));
        }
    }

    private RetryTaskView retryTask(UUID eventId, RetryKind retryKind) {
        EventRetryStore retryStore = retryStoreProvider.getIfAvailable();
        if (retryStore == null) {
            return null;
        }
        return retryStore.find(eventId, retryKind).map(RetryTaskView::from).orElse(null);
    }
}
