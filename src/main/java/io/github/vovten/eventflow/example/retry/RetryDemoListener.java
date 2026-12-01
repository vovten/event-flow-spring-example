package io.github.vovten.eventflow.example.retry;

import io.github.vovten.eventflow.EventListener;
import io.github.vovten.eventflow.example.event.RetryDemoEvent;
import org.springframework.stereotype.Component;

/**
 * Retry-demo listener that uses the <b>configured default policy</b>
 * ({@code event-flow.dispatcher.processing-retry.*}).
 * <p>
 * For annotation-based policies see {@link MethodPolicyRetryDemoListener} and
 * {@link TypePolicyRetryDemoListener}.
 */
@Component
public class RetryDemoListener {

    private final RetryDemoFailureTracker failureTracker;

    public RetryDemoListener(RetryDemoFailureTracker failureTracker) {
        this.failureTracker = failureTracker;
    }

    @EventListener
    public void onEvent(RetryDemoEvent event) {
        if (RetryDemoEvent.MODE_DEFAULT.equals(event.getRetryMode())) {
            failureTracker.failConfiguredNumberOfTimes(event);
        }
    }
}
