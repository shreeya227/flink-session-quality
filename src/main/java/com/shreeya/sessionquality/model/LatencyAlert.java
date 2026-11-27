package com.shreeya.sessionquality.model;

import java.util.Objects;

/** Raised once when a session stays above the latency threshold for several samples in a row. */
public class LatencyAlert {

    public String sessionId;
    public String region;
    /** Event time of the sample that completed the streak. */
    public long timestamp;
    public int consecutiveSamples;
    public int lastLatencyMs;

    public LatencyAlert() {
    }

    public LatencyAlert(String sessionId, String region, long timestamp, int consecutiveSamples, int lastLatencyMs) {
        this.sessionId = sessionId;
        this.region = region;
        this.timestamp = timestamp;
        this.consecutiveSamples = consecutiveSamples;
        this.lastLatencyMs = lastLatencyMs;
    }

    @Override
    public boolean equals(Object o) {
        if (this == o) return true;
        if (!(o instanceof LatencyAlert a)) return false;
        return timestamp == a.timestamp && consecutiveSamples == a.consecutiveSamples
                && lastLatencyMs == a.lastLatencyMs && Objects.equals(sessionId, a.sessionId)
                && Objects.equals(region, a.region);
    }

    @Override
    public int hashCode() {
        return Objects.hash(sessionId, region, timestamp, consecutiveSamples, lastLatencyMs);
    }

    @Override
    public String toString() {
        return "LatencyAlert{" + sessionId + ", t=" + timestamp + ", streak=" + consecutiveSamples
                + ", latency=" + lastLatencyMs + "ms}";
    }
}
