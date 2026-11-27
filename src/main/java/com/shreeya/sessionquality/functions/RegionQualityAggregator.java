package com.shreeya.sessionquality.functions;

import com.shreeya.sessionquality.model.SessionEvent;
import org.apache.flink.api.common.functions.AggregateFunction;

import java.util.HashSet;
import java.util.Set;

/**
 * Folds each window's events into running totals as they arrive, so Flink keeps one small
 * accumulator per region and window instead of buffering every event until the window closes.
 */
public class RegionQualityAggregator implements AggregateFunction<SessionEvent, RegionQualityAggregator.Acc, RegionQualityAggregator.Acc> {

    /** Running totals for one region and window. */
    public static class Acc {
        public long events;
        public long latencySum;
        public int maxLatency;
        public long bitrateSum;
        public long droppedFrames;
        public long totalFrames;
        public Set<String> sessions = new HashSet<>();
    }

    @Override
    public Acc createAccumulator() {
        return new Acc();
    }

    @Override
    public Acc add(SessionEvent event, Acc acc) {
        acc.events++;
        acc.latencySum += event.latencyMs;
        acc.maxLatency = Math.max(acc.maxLatency, event.latencyMs);
        acc.bitrateSum += event.bitrateKbps;
        acc.droppedFrames += event.droppedFrames;
        acc.totalFrames += event.totalFrames;
        acc.sessions.add(event.sessionId);
        return acc;
    }

    @Override
    public Acc getResult(Acc acc) {
        return acc;
    }

    @Override
    public Acc merge(Acc a, Acc b) {
        a.events += b.events;
        a.latencySum += b.latencySum;
        a.maxLatency = Math.max(a.maxLatency, b.maxLatency);
        a.bitrateSum += b.bitrateSum;
        a.droppedFrames += b.droppedFrames;
        a.totalFrames += b.totalFrames;
        a.sessions.addAll(b.sessions);
        return a;
    }
}
