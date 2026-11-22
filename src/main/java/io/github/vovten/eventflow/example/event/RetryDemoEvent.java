package io.github.vovten.eventflow.example.event;

import io.github.vovten.eventflow.event.Event;
import io.github.vovten.eventflow.lifecycle.EventLifecycle;

/**
 * Event used to verify the processing-retry mechanism.
 * <p>
 * The {@code failuresBeforeSuccess} field controls how many handler invocations
 * must fail before the event is processed successfully:
 * <ul>
 *   <li>{@code 0} — succeed on the first invocation;</li>
 *   <li>{@code N > 0} — fail the first {@code N} invocations, then succeed;</li>
 *   <li>{@code negative} — always fail (used to verify budget exhaustion and dead-lettering).</li>
 * </ul>
 * <p>
 * The {@code retryMode} field selects which retry-policy example handles the
 * event: the configured default policy, a method-level {@code @RetryPolicy},
 * or a type-level reusable named policy referenced from {@code @EventListener}.
 */
public class RetryDemoEvent implements Event {

    public static final String MODE_DEFAULT = "default";
    public static final String MODE_METHOD = "method";
    public static final String MODE_TYPE = "type";
    public static final String MODE_CUSTOM = "custom";

    private String testId;
    private int failuresBeforeSuccess;
    private String retryMode = MODE_DEFAULT;
    private String message;

    public RetryDemoEvent() {
    }

    public RetryDemoEvent(String testId, int failuresBeforeSuccess, String retryMode, String message) {
        this.testId = testId;
        this.failuresBeforeSuccess = failuresBeforeSuccess;
        this.retryMode = retryMode;
        this.message = message;
    }

    @Override
    public Class<? extends Event> type() {
        return RetryDemoEvent.class;
    }

    @Override
    public EventLifecycle lifecycle() {
        return EventLifecycle.MANAGED;
    }

    public String getTestId() {
        return testId;
    }

    public void setTestId(String testId) {
        this.testId = testId;
    }

    public int getFailuresBeforeSuccess() {
        return failuresBeforeSuccess;
    }

    public void setFailuresBeforeSuccess(int failuresBeforeSuccess) {
        this.failuresBeforeSuccess = failuresBeforeSuccess;
    }

    public String getRetryMode() {
        return retryMode;
    }

    public void setRetryMode(String retryMode) {
        this.retryMode = retryMode;
    }

    public String getMessage() {
        return message;
    }

    public void setMessage(String message) {
        this.message = message;
    }

    @Override
    public String toString() {
        return "RetryDemoEvent{" +
                "testId='" + testId + '\'' +
                ", failuresBeforeSuccess=" + failuresBeforeSuccess +
                ", retryMode='" + retryMode + '\'' +
                ", message='" + message + '\'' +
                '}';
    }
}
