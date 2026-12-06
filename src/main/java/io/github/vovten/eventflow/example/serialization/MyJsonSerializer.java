package io.github.vovten.eventflow.example.serialization;

import io.github.vovten.eventflow.event.Event;
import io.github.vovten.eventflow.serialization.EventSerializer;
import io.github.vovten.eventflow.util.EventUtils;
import org.springframework.stereotype.Component;

import java.nio.charset.StandardCharsets;

/**
 * Custom JSON serializer for event serialization.
 * Implements the EventSerializer interface to provide JSON-based serialization
 * and deserialization of events using the event-flow library's utilities.
 */
@Component
public class MyJsonSerializer implements EventSerializer {

    @Override
    public byte[] serialize(Event event) {
        return EventUtils.toJson(event).getBytes(StandardCharsets.UTF_8);
    }

    @Override
    public <T extends Event> T deserialize(byte[] data, Class<T> eventType) {
        return EventUtils.fromJson(new String(data), eventType);
    }

    @Override
    public byte getCode() {
        return 3;
    }

    @Override
    public String getName() {
        return "myJson";
    }
}
