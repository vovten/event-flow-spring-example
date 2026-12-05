# Defect hunt — retry functionality (2026-12-02)

## DEF-RETRY-01 — NaN multiplier bypasses validation and disables backoff

**Severity:** medium (misconfiguration)
**Component:** `DeliveryRetryOptions`, `ProcessingRetryOptions`, `ResolvedRetryPolicy`
**Branch:** `feature/retry-package-layout` (`3532b31`)
**Status:** fixed in the working tree (not committed)

### Reproduce

Application starts with an invalid non-finite multiplier:

```bash
java -jar target/event-flow-spring-example-0.0.1.jar \
  --server.port=8099 \
  --spring.profiles.active=durable \
  --event-flow.publisher.lifecycle.retry.delivery.multiplier=NaN
```

Observed:

```
Creating DeliveryRetryScheduler: ... multiplier=NaN ...
Started EventFlowApplication
```

The constructor validation uses `if (multiplier < 1.0)`, which is false for `NaN`.
The same pattern exists in `ProcessingRetryOptions` and `ResolvedRetryPolicy`.
The app also starts with `--event-flow.publisher.lifecycle.retry.delivery.jitter=NaN`;
`RetrySchedulerSupport.withJitter` then computes a 0 ms bound and effectively
disables jitter.

### Impact

`backoff(attempt)` computes `retryDelay.toMillis() * Math.pow(NaN, attempt - 1)`;
the cast to `long` yields `0`, so the returned delay is `PT0S`. Durable retries can
spin with no backoff instead of failing fast at startup.

JShell confirmation:

```text
backoff(2)=PT0S
```

### Suggested fix

Reject non-finite values:

```java
if (!Double.isFinite(multiplier) || multiplier < 1.0) {
    throw new IllegalArgumentException("multiplier must be finite and >= 1.0");
}
if (!Double.isFinite(jitter) || jitter < 0.0 || jitter > 1.0) {
    throw new IllegalArgumentException("jitter must be finite and between 0 and 1");
}
```

Add fail-fast configuration tests for `NaN`/`Infinity` in `CFG-05`.
