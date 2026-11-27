package com.shreeya.sessionquality.serde;

import com.fasterxml.jackson.databind.ObjectMapper;
import org.apache.flink.api.common.serialization.SerializationSchema;

/** Writes any output record as JSON for the Kafka sinks. */
public class JsonSerializer<T> implements SerializationSchema<T> {

    private transient ObjectMapper mapper;

    @Override
    public byte[] serialize(T element) {
        try {
            if (mapper == null) {
                mapper = new ObjectMapper();
            }
            return mapper.writeValueAsBytes(element);
        } catch (Exception e) {
            throw new IllegalStateException("Could not serialize " + element, e);
        }
    }
}
