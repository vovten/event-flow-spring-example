package io.github.vovten.eventflow.example.fixture;

import org.springframework.context.annotation.Profile;
import org.springframework.stereotype.Component;

import java.util.LinkedHashMap;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

/**
 * Shared, thread-safe state for fixture listeners and assertions.
 */
@Component
@Profile("fixtures")
public class FixtureRuntimeState {

    private final Map<String, AtomicInteger> counters = new ConcurrentHashMap<>();
    private final Map<String, AtomicInteger> attempts = new ConcurrentHashMap<>();
    private final AtomicReference<CountDownLatch> hangLatch =
            new AtomicReference<>(new CountDownLatch(1));

    public int increment(String key) {
        return counters.computeIfAbsent(key, ignored -> new AtomicInteger()).incrementAndGet();
    }

    public int count(String key) {
        AtomicInteger value = counters.get(key);
        return value == null ? 0 : value.get();
    }

    public Map<String, Integer> snapshot() {
        Map<String, Integer> result = new LinkedHashMap<>();
        counters.forEach((key, value) -> result.put(key, value.get()));
        return result;
    }

    public boolean shouldFail(String key, int failuresBeforeSuccess) {
        int attempt = attempts.computeIfAbsent(key, ignored -> new AtomicInteger()).incrementAndGet();
        return failuresBeforeSuccess < 0 || attempt <= failuresBeforeSuccess;
    }

    public void awaitHang() {
        try {
            hangLatch.get().await(60, TimeUnit.SECONDS);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }

    public void releaseHang() {
        hangLatch.get().countDown();
    }

    public void reset() {
        counters.clear();
        attempts.clear();
        hangLatch.set(new CountDownLatch(1));
    }
}
