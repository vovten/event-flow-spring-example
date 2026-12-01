package io.github.vovten.eventflow.example.retry;

import io.github.vovten.eventflow.EventListener;
import io.github.vovten.eventflow.example.event.RetryDemoEvent;
import io.github.vovten.eventflow.retry.policy.RetryPolicy;
import org.springframework.stereotype.Component;

/**
 * Example of a <b>method-level</b> named retry policy.
 * <p>
 * A method-level {@code @RetryPolicy} both declares the named policy and binds
 * it to the annotated listener. The policy can still be tuned from
 * {@code application.yaml} through
 * {@code event-flow.dispatcher.processing-retry.policies.retry-demo-method.*}.
 */
@Component
public class MethodPolicyRetryDemoListener {

    private final RetryDemoFailureTracker failureTracker;

    public MethodPolicyRetryDemoListener(RetryDemoFailureTracker failureTracker) {
        this.failureTracker = failureTracker;
    }

    @EventListener
    @RetryPolicy(
            name = "retry-demo-method",
            totalRetries = 3,
            localMaxRetries = 2,
            initialDelay = "1s",
            multiplier = 2.0,
            maxDelay = "10s",
            jitter = 0.2
    )
    public void onEvent(RetryDemoEvent event) {
        if (RetryDemoEvent.MODE_METHOD.equals(event.getRetryMode())) {
            failureTracker.failConfiguredNumberOfTimes(event);
        }
    }
}
