package io.github.vovten.eventflow.example.fixture;

/**
 * Plain POJO payload published through {@code publisher.publish(payload)} or
 * {@code prepare(payload)}. It is not an {@code Event}; the publisher wraps it
 * in an {@code Envelope}.
 */
public record PojoCountPayload(String marker) {
}
