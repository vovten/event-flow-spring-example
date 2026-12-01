package io.github.vovten.eventflow.example.retry;

import io.github.vovten.eventflow.EventListener;
import io.github.vovten.eventflow.example.event.RetryDemoEvent;
import io.github.vovten.eventflow.retry.policy.RetryPolicy;
import org.springframework.stereotype.Component;

/**
 * Example of a <b>type-level reusable</b> named retry policy.
 * <p>
 * The type-level {@code @RetryPolicy} only declares the policy. The listener
 * references it by name through {@code @EventListener(retryPolicy = "...")}.
 * This is useful when several listeners must share the same policy, or when the
 * policy is defined in a dedicated holder class.
 * <p>
 * The policy can be tuned from {@code application.yaml} through
 * {@code event-flow.dispatcher.processing-retry.policies.retry-demo-type.*}.
 */
@RetryPolicy(
        name = "retry-demo-type",
        totalRetries = 4,
        localMaxRetries = 2,
        initialDelay = "500ms",
        multiplier = 2.0,
        maxDelay = "5s",
        jitter = 0.1
)
@Component
public class TypePolicyRetryDemoListener {

    private final RetryDemoFailureTracker failureTracker;

    public TypePolicyRetryDemoListener(RetryDemoFailureTracker failureTracker) {
        this.failureTracker = failureTracker;
    }

    @EventListener(retryPolicy = "retry-demo-type")
    public void onEvent(RetryDemoEvent event) {
        if (RetryDemoEvent.MODE_TYPE.equals(event.getRetryMode())) {
            failureTracker.failConfiguredNumberOfTimes(event);
        }
    }
}
