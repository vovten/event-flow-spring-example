package io.github.vovten.eventflow.example.retry;

import io.github.vovten.eventflow.EventListener;
import io.github.vovten.eventflow.example.event.RetryDemoEvent;
import org.springframework.stereotype.Component;

/**
 * Example of a listener that references a <b>custom reusable policy</b> by name
 * through {@link EventListener#retryPolicy()}.
 * <p>
 * The policy is declared in {@link CustomRetryPolicyDeclaration} and referenced
 * here as {@code custom-order-policy}. In the default profile the policy is
 * tuned from {@code application.yaml} to show config overrides.
 */
@Component
public class CustomRetryPolicyDemoListener {

    public static final String POLICY_NAME = "custom-order-policy";

    private final RetryDemoFailureTracker failureTracker;

    public CustomRetryPolicyDemoListener(RetryDemoFailureTracker failureTracker) {
        this.failureTracker = failureTracker;
    }

    @EventListener(retryPolicy = POLICY_NAME)
    public void onEvent(RetryDemoEvent event) {
        if (RetryDemoEvent.MODE_CUSTOM.equals(event.getRetryMode())) {
            failureTracker.failConfiguredNumberOfTimes(event);
        }
    }
}
