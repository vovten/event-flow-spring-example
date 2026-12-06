package io.github.vovten.eventflow.example.fixture;

import io.github.vovten.eventflow.channel.EventChannel;
import io.github.vovten.eventflow.channel.InternalEventChannel;
import io.github.vovten.eventflow.lifecycle.store.EventStore;
import io.github.vovten.eventflow.lifecycle.store.StoredEvent;
import io.github.vovten.eventflow.publisher.EventPublisher;
import jakarta.annotation.PostConstruct;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.annotation.Profile;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.transaction.annotation.Transactional;
import org.springframework.transaction.support.TransactionSynchronization;
import org.springframework.transaction.support.TransactionSynchronizationManager;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;

import java.sql.Timestamp;
import java.time.Instant;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;

/**
 * Test-fixture API for the transactional outbox (scenarios {@code OUT-*}).
 * <p>
 * Each method runs inside a real Spring transaction and writes a business row
 * before publishing a managed {@link CountEvent}, so the scenarios can verify
 * that the event store row is committed or rolled back atomically with the
 * business data.
 * <p>
 * {@link #commit} can delay the commit thread inside an {@code afterCommit}
 * callback registered before the event is published. Because commit callbacks
 * run in registration order, the outbox dispatch (registered later, during
 * {@code publish}) is still blocked while the delay sleeps: killing the process
 * during that window simulates a crash between the commit and the dispatch.
 * <p>
 * Active only with the {@code fixtures} profile.
 */
@RestController
@RequestMapping("/api/fixture/outbox")
@Profile("fixtures")
public class OutboxFixtureController {

    private static final List<Class<? extends EventChannel>> INTERNAL_CHANNELS =
            List.of(InternalEventChannel.class);

    private final EventPublisher publisher;
    private final JdbcTemplate jdbc;
    private final EventStore store;
    private final String bizTable;
    private final String storeTable;
    private final String serviceName;

    public OutboxFixtureController(EventPublisher publisher,
                                   JdbcTemplate jdbc,
                                   EventStore store,
                                   @Value("${fixture.outbox.biz-table:outbox_biz}") String bizTable,
                                   @Value("${event-flow.publisher.lifecycle.store.table-name:event_store}")
                                   String storeTable,
                                   @Value("${event-flow.publisher.lifecycle.service-name:my-microservice}")
                                   String serviceName) {
        this.publisher = publisher;
        this.jdbc = jdbc;
        this.store = store;
        this.bizTable = bizTable;
        this.storeTable = storeTable;
        this.serviceName = serviceName;
    }

    /**
     * Verifies the atomic insert-or-ignore capability of the configured
     * {@link EventStore} (outbox plan step 5 / {@code OUT-08}).
     *
     * @return capability flag, the first/second {@code saveOrIgnore} verdicts,
     *         row presence and cleanup status
     */
    @PostMapping("/upsert-probe")
    public Map<String, Object> upsertProbe() {
        UUID eventId = UUID.randomUUID();
        StoredEvent event = StoredEvent.newEvent(
                eventId, "UpsertProbeEvent", serviceName, "{}", null);
        boolean firstInsert = store.saveOrIgnore(event);
        boolean secondInsert = store.saveOrIgnore(event);
        boolean stored = store.findById(eventId).isPresent();
        int removed = jdbc.update("DELETE FROM " + storeTable + " WHERE event_id = ?", eventId);
        Map<String, Object> result = new LinkedHashMap<>();
        result.put("supported", store.supportsInsertOrIgnore());
        result.put("firstInsert", firstInsert);
        result.put("secondInsert", secondInsert);
        result.put("stored", stored);
        result.put("cleanedUp", removed == 1);
        return result;
    }

    @PostConstruct
    void initializeBizTable() {
        jdbc.execute("CREATE TABLE IF NOT EXISTS " + bizTable + " ("
                + "biz_key VARCHAR(128) PRIMARY KEY, "
                + "marker VARCHAR(255), "
                + "created_at TIMESTAMP NOT NULL)");
    }

    /**
     * Commits a business row and an event-store row in one transaction.
     *
     * @param marker            correlation marker recorded by the fixture listener
     * @param eventId           caller-supplied event identifier (lets the harness correlate before commit)
     * @param processId         caller-supplied process identifier
     * @param postCommitDelayMs when positive, blocks the commit thread in {@code afterCommit}
     *                          before the outbox dispatch runs (crash-window scenario)
     * @return identifiers of the committed business row and event
     */
    @Transactional
    @PostMapping("/commit")
    public Map<String, Object> commit(@RequestParam String marker,
                                      @RequestParam UUID eventId,
                                      @RequestParam UUID processId,
                                      @RequestParam(defaultValue = "0") long postCommitDelayMs) {
        insertBusinessRow(eventId, marker);
        if (postCommitDelayMs > 0) {
            delayAfterCommit(postCommitDelayMs);
        }
        publishManaged(eventId, processId, marker);
        return identifiers(eventId, processId, marker);
    }

    /**
     * Commits a business row and publishes the same event identifier twice in one
     * transaction (PostgreSQL duplicate-path check for {@code findById-first}).
     *
     * @param marker    correlation marker recorded by the fixture listener
     * @param eventId   caller-supplied event identifier
     * @param processId caller-supplied process identifier
     * @return identifiers of the committed business row and event
     */
    @Transactional
    @PostMapping("/commit-duplicate")
    public Map<String, Object> commitDuplicate(@RequestParam String marker,
                                               @RequestParam UUID eventId,
                                               @RequestParam UUID processId) {
        insertBusinessRow(eventId, marker);
        publishManaged(eventId, processId, marker);
        publishManaged(eventId, processId, marker);
        return identifiers(eventId, processId, marker);
    }

    /**
     * Writes a business row, publishes the event and forces a rollback. Neither
     * the business row nor the event-store row may survive.
     *
     * @param marker    correlation marker recorded by the fixture listener
     * @param eventId   caller-supplied event identifier
     * @param processId caller-supplied process identifier
     * @return never returns; the transaction is rolled back by the thrown exception
     */
    @Transactional
    @PostMapping("/rollback")
    public Map<String, Object> rollback(@RequestParam String marker,
                                        @RequestParam UUID eventId,
                                        @RequestParam UUID processId) {
        insertBusinessRow(eventId, marker);
        publishManaged(eventId, processId, marker);
        throw new IllegalStateException("outbox fixture: forced business rollback");
    }

    /**
     * Reports whether the business row of an event identifier exists.
     *
     * @param bizKey business key (the event identifier used on commit/rollback)
     * @return {@code found=true} when the business row is committed
     */
    @GetMapping("/biz/{bizKey}")
    public Map<String, Object> businessRow(@PathVariable String bizKey) {
        Integer count = jdbc.queryForObject(
                "SELECT count(*) FROM " + bizTable + " WHERE biz_key = ?", Integer.class, bizKey);
        return Map.of("bizKey", bizKey, "found", count != null && count > 0);
    }

    private void insertBusinessRow(UUID bizKey, String marker) {
        jdbc.update("INSERT INTO " + bizTable + " (biz_key, marker, created_at) VALUES (?, ?, ?)",
                bizKey.toString(), marker, Timestamp.from(Instant.now()));
    }

    private void publishManaged(UUID eventId, UUID processId, String marker) {
        // No join(): the dispatch future completes only after commit.
        publisher.prepare(new CountEvent(marker))
                .withEventId(eventId)
                .withProcessId(processId)
                .withChannels(INTERNAL_CHANNELS)
                .publish();
    }

    private static void delayAfterCommit(long delayMs) {
        TransactionSynchronizationManager.registerSynchronization(new TransactionSynchronization() {
            @Override
            public void afterCommit() {
                try {
                    Thread.sleep(delayMs);
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                }
            }
        });
    }

    private static Map<String, Object> identifiers(UUID eventId, UUID processId, String marker) {
        Map<String, Object> result = new LinkedHashMap<>();
        result.put("eventId", eventId.toString());
        result.put("processId", processId.toString());
        result.put("marker", marker);
        return result;
    }
}
