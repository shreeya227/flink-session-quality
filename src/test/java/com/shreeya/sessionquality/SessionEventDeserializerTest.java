package com.shreeya.sessionquality;

import com.shreeya.sessionquality.model.SessionEvent;
import com.shreeya.sessionquality.serde.JsonSerializer;
import com.shreeya.sessionquality.serde.SessionEventDeserializer;
import org.junit.jupiter.api.Test;

import java.nio.charset.StandardCharsets;

import static org.assertj.core.api.Assertions.assertThat;

class SessionEventDeserializerTest {

    private final SessionEventDeserializer deserializer = new SessionEventDeserializer();

    @Test
    void readsAValidEventAndIgnoresUnknownFields() {
        String json = """
                {"sessionId":"s1","userId":"u1","region":"us-east","timestamp":1767225600000,
                 "latencyMs":45,"bitrateKbps":12000,"droppedFrames":1,"totalFrames":60,
                 "clientVersion":"9.1"}
                """;

        SessionEvent event = deserializer.deserialize(bytes(json));

        assertThat(event).isEqualTo(new SessionEvent("s1", "u1", "us-east", 1767225600000L, 45, 12000, 1, 60));
    }

    @Test
    void skipsMalformedJsonInsteadOfFailingTheJob() {
        assertThat(deserializer.deserialize(bytes("{not valid json"))).isNull();
        assertThat(deserializer.deserialize(null)).isNull();
    }

    @Test
    void skipsEventsThatWouldCorruptTheMetrics() {
        // More dropped frames than total frames.
        String impossible = """
                {"sessionId":"s1","region":"us-east","timestamp":1767225600000,
                 "latencyMs":45,"bitrateKbps":12000,"droppedFrames":90,"totalFrames":60}
                """;
        // No region to group by.
        String noRegion = """
                {"sessionId":"s1","timestamp":1767225600000,"latencyMs":45,"totalFrames":60}
                """;

        assertThat(deserializer.deserialize(bytes(impossible))).isNull();
        assertThat(deserializer.deserialize(bytes(noRegion))).isNull();
    }

    @Test
    void outputJsonRoundTripsWithoutInternalFields() {
        SessionEvent event = new SessionEvent("s1", "u1", "us-east", 1767225600000L, 45, 12000, 1, 60);
        String json = new String(new JsonSerializer<SessionEvent>().serialize(event), StandardCharsets.UTF_8);

        assertThat(json).doesNotContain("valid");
        assertThat(deserializer.deserialize(bytes(json))).isEqualTo(event);
    }

    private static byte[] bytes(String s) {
        return s.getBytes(StandardCharsets.UTF_8);
    }
}
