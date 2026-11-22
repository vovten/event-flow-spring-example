package io.github.vovten.eventflow.example.retry;

import ch.qos.logback.classic.Level;
import ch.qos.logback.classic.Logger;
import io.github.vovten.eventflow.example.event.RetryDemoEvent;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.slf4j.LoggerFactory;

import java.lang.reflect.Field;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;

@DisplayName("RetryDemoFailureTracker bounded cache")
class RetryDemoFailureTrackerTest {

    private static final int MAX_TRACKED_TEST_IDS = 10_000;

    @Test
    @DisplayName("bounds always-failing test IDs")
    void boundsAlwaysFailingTestIds() throws Exception {
        RetryDemoFailureTracker tracker = new RetryDemoFailureTracker();
        Logger logger = (Logger) LoggerFactory.getLogger(RetryDemoFailureTracker.class);
        Level previous = logger.getLevel();
        logger.setLevel(Level.OFF);
        try {
            for (int i = 0; i < MAX_TRACKED_TEST_IDS + 50; i++) {
                try {
                    tracker.failConfiguredNumberOfTimes(
                            new RetryDemoEvent("test-" + i, -1, "default", "bounded"));
                } catch (IllegalStateException expected) {
                    // always-failing event
                }
            }
        } finally {
            logger.setLevel(previous);
        }

        Field field = RetryDemoFailureTracker.class.getDeclaredField("attemptsByTestId");
        field.setAccessible(true);
        @SuppressWarnings("unchecked")
        Map<String, ?> attempts = (Map<String, ?>) field.get(tracker);
        assertThat(attempts.size()).isLessThanOrEqualTo(MAX_TRACKED_TEST_IDS);
    }
}
