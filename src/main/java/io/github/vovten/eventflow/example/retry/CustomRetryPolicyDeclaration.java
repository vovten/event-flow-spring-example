package io.github.vovten.eventflow.example.retry;

import io.github.vovten.eventflow.retry.policy.RetryPolicy;
import org.springframework.stereotype.Component;

/**
 * Dedicated holder for a reusable named retry policy.
 * <p>
 * The type-level {@code @RetryPolicy} only declares the policy. Listeners bind
 * it by name with {@code @EventListener(retryPolicy = "custom-order-policy")}.
 * <p>
 * The declaration can be overridden from {@code application.yaml}:
 * <pre>
 * event-flow:
 *   dispatcher:
 *     lifecycle:
 *       retry:
 *         policies:
 *           custom-order-policy:
 *             total-retries: 5
 *             local-max-retries: 2
 *             initial-delay: 500ms
 *             multiplier: 1.5
 *             max-delay: 4s
 *             jitter: 0.0
 * </pre>
 */
@RetryPolicy(
        name = CustomRetryPolicyDemoListener.POLICY_NAME,
        totalRetries = 3,
        localMaxRetries = 2,
        initialDelay = "1s",
        multiplier = 2.0,
        maxDelay = "10s",
        jitter = 0.2
)
@Component
public class CustomRetryPolicyDeclaration {
}
