package com.shreeya.sessionquality.serde;

import com.fasterxml.jackson.databind.DeserializationFeature;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.shreeya.sessionquality.model.SessionEvent;
import org.apache.flink.api.common.serialization.DeserializationSchema;
import org.apache.flink.api.common.typeinfo.TypeInformation;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Turns Kafka message bytes into SessionEvents.
 *
 * A malformed or invalid message is logged and skipped by returning null, which Flink's Kafka
 * source treats as "no record". Throwing instead would fail the job and replay the same bad
 * message forever after every restart (a poison pill).
 */
public class SessionEventDeserializer implements DeserializationSchema<SessionEvent> {

    private static final Logger LOG = LoggerFactory.getLogger(SessionEventDeserializer.class);
    private transient ObjectMapper mapper;

    @Override
    public SessionEvent deserialize(byte[] message) {
        if (message == null) {
            return null;
        }
        try {
            SessionEvent event = mapper().readValue(message, SessionEvent.class);
            if (!event.isValid()) {
                LOG.warn("Skipping invalid session event: {}", event);
                return null;
            }
            return event;
        } catch (Exception e) {
            LOG.warn("Skipping malformed session event ({} bytes): {}", message.length, e.getMessage());
            return null;
        }
    }

    @Override
    public boolean isEndOfStream(SessionEvent nextElement) {
        return false;
    }

    @Override
    public TypeInformation<SessionEvent> getProducedType() {
        return TypeInformation.of(SessionEvent.class);
    }

    private ObjectMapper mapper() {
        if (mapper == null) {
            mapper = new ObjectMapper().configure(DeserializationFeature.FAIL_ON_UNKNOWN_PROPERTIES, false);
        }
        return mapper;
    }
}
