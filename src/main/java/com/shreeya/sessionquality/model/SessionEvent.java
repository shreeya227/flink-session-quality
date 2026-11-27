package com.shreeya.sessionquality.model;

import com.fasterxml.jackson.annotation.JsonIgnore;

import java.util.Objects;

/**
 * One telemetry sample from a cloud game streaming session, sent every few seconds by the client.
 *
 * Public fields and a no-argument constructor make this a Flink POJO, so Flink serializes it
 * efficiently instead of falling back to Kryo.
 */
public class SessionEvent {

    public String sessionId;
    public String userId;
    public String region;
    /** When the client measured this sample, in epoch milliseconds. This is the event time. */
    public long timestamp;
    public int latencyMs;
    public int bitrateKbps;
    public int droppedFrames;
    public int totalFrames;

    public SessionEvent() {
    }

    public SessionEvent(String sessionId, String userId, String region, long timestamp,
                        int latencyMs, int bitrateKbps, int droppedFrames, int totalFrames) {
        this.sessionId = sessionId;
        this.userId = userId;
        this.region = region;
        this.timestamp = timestamp;
        this.latencyMs = latencyMs;
        this.bitrateKbps = bitrateKbps;
        this.droppedFrames = droppedFrames;
        this.totalFrames = totalFrames;
    }

    /** Rejects samples that would corrupt the metrics instead of letting them flow downstream. */
    @JsonIgnore
    public boolean isValid() {
        return sessionId != null && !sessionId.isBlank()
                && region != null && !region.isBlank()
                && timestamp > 0
                && latencyMs >= 0
                && bitrateKbps >= 0
                && totalFrames > 0
                && droppedFrames >= 0 && droppedFrames <= totalFrames;
    }

    @Override
    public boolean equals(Object o) {
        if (this == o) return true;
        if (!(o instanceof SessionEvent e)) return false;
        return timestamp == e.timestamp && latencyMs == e.latencyMs && bitrateKbps == e.bitrateKbps
                && droppedFrames == e.droppedFrames && totalFrames == e.totalFrames
                && Objects.equals(sessionId, e.sessionId) && Objects.equals(userId, e.userId)
                && Objects.equals(region, e.region);
    }

    @Override
    public int hashCode() {
        return Objects.hash(sessionId, userId, region, timestamp, latencyMs, bitrateKbps, droppedFrames, totalFrames);
    }

    @Override
    public String toString() {
        return "SessionEvent{" + sessionId + ", " + region + ", t=" + timestamp + ", latency=" + latencyMs + "ms}";
    }
}
