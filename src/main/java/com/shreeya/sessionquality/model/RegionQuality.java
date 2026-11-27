package com.shreeya.sessionquality.model;

/** Stream quality for one region over one event-time window. */
public class RegionQuality {

    public String region;
    public long windowStart;
    public long windowEnd;
    public long events;
    public long sessions;
    public double avgLatencyMs;
    public int maxLatencyMs;
    public double avgBitrateKbps;
    /** Dropped frames divided by total frames across the window, from 0.0 to 1.0. */
    public double dropRate;

    public RegionQuality() {
    }

    @Override
    public String toString() {
        return "RegionQuality{" + region + " [" + windowStart + ", " + windowEnd + "), events=" + events
                + ", sessions=" + sessions + ", avgLatency=" + avgLatencyMs + ", maxLatency=" + maxLatencyMs
                + ", dropRate=" + dropRate + "}";
    }
}
