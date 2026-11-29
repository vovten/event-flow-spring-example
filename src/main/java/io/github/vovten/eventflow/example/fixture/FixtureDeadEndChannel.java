package io.github.vovten.eventflow.example.fixture;

import io.github.vovten.eventflow.channel.EventChannel;
import io.github.vovten.eventflow.event.Event;
import io.github.vovten.eventflow.transport.OutTransport;
import io.github.vovten.eventflow.transport.SendResults;

import java.util.List;
import java.util.concurrent.CompletableFuture;

/**
 * Channel class stored only in fixture metadata. The publisher has no transport
 * for it, so a re-published event fails deterministically (publisher-only mode).
 */
public class FixtureDeadEndChannel implements EventChannel {

    @Override
    public String name() {
        return "fixture-dead-end";
    }

    @Override
    public List<OutTransport> transports() {
        return List.of();
    }

    @Override
    public CompletableFuture<SendResults> send(Event event) {
        return CompletableFuture.completedFuture(SendResults.empty());
    }
}
