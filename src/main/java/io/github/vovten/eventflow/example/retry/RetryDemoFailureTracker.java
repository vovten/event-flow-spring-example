package io.github.vovten.eventflow.example.retry;

import io.github.vovten.eventflow.example.event.RetryDemoEvent;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Component;

import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.concurrent.atomic.AtomicInteger;

/**
 * Shared failure simulation for all retry-demo listeners.
 * <p>
 * Attempts are tracked per {@code testId}, so local and durable retries of the
 * same event continue the same failure pattern regardless of which listener
 * (default policy, method-level policy, type-level policy) handles it.
 */
@Component
public class RetryDemoFailureTracker {

    private static final Logger log = LoggerFactory.getLogger(RetryDemoFailureTracker.class);

    /**
     * Maximum number of in-flight test IDs kept in memory. Always-failing
     * events never reach the success path that removes their entry, so an
     * unbounded map would leak memory under a poison-event stream. The LRU
     * bound keeps attempt tracking bounded without affecting recent retries.
     */
    private static final int MAX_TRACKED_TEST_IDS = 10_000;

    private final Map<String, AtomicInteger> attemptsByTestId = Collections.synchronizedMap(
            new LinkedHashMap<>(16, 0.75f, true) {
                @Override
                protected boolean removeEldestEntry(Map.Entry<String, AtomicInteger> eldest) {
                    return size() > MAX_TRACKED_TEST_IDS;
                }
            });

    /**
     * Fails the invocation while the configured failure budget is not exhausted.
     *
     * @param event the retry-demo event
     * @throws IllegalStateException when this invocation must fail
     */
    public void failConfiguredNumberOfTimes(RetryDemoEvent event) {
        int attempt = nextAttempt(event.getTestId());
        int failuresBeforeSuccess = event.getFailuresBeforeSuccess();
        boolean shouldFail = failuresBeforeSuccess < 0 || attempt <= failuresBeforeSuccess;

        if (shouldFail) {
            log.warn("RETRY-DEMO [{}] testId={} invocation={} failing (failuresBeforeSuccess={})",
                    event.getRetryMode(), event.getTestId(), attempt, failuresBeforeSuccess);
            throw new IllegalStateException("Deliberate retry-demo failure #" + attempt
                    + " for testId " + event.getTestId());
        }

        attemptsByTestId.remove(event.getTestId());
        log.info("RETRY-DEMO [{}] testId={} invocation={} succeeded",
                event.getRetryMode(), event.getTestId(), attempt);
    }

    private int nextAttempt(String testId) {
        if (testId == null || testId.isBlank()) {
            throw new IllegalArgumentException("RetryDemoEvent.testId must not be blank");
        }
        synchronized (attemptsByTestId) {
            return attemptsByTestId
                    .computeIfAbsent(testId, key -> new AtomicInteger())
                    .incrementAndGet();
        }
    }
}
