package com.shreeya.sessionquality.functions;

import com.shreeya.sessionquality.model.RegionQuality;
import org.apache.flink.streaming.api.functions.windowing.ProcessWindowFunction;
import org.apache.flink.streaming.api.windowing.windows.TimeWindow;
import org.apache.flink.util.Collector;

/** Adds the region and window bounds to the pre-aggregated totals and computes the averages. */
public class RegionQualityWindow extends ProcessWindowFunction<RegionQualityAggregator.Acc, RegionQuality, String, TimeWindow> {

    @Override
    public void process(String region, Context context, Iterable<RegionQualityAggregator.Acc> totals,
                        Collector<RegionQuality> out) {
        RegionQualityAggregator.Acc acc = totals.iterator().next();

        RegionQuality quality = new RegionQuality();
        quality.region = region;
        quality.windowStart = context.window().getStart();
        quality.windowEnd = context.window().getEnd();
        quality.events = acc.events;
        quality.sessions = acc.sessions.size();
        quality.avgLatencyMs = round(acc.latencySum / (double) acc.events);
        quality.maxLatencyMs = acc.maxLatency;
        quality.avgBitrateKbps = round(acc.bitrateSum / (double) acc.events);
        quality.dropRate = acc.totalFrames == 0 ? 0.0 : round4(acc.droppedFrames / (double) acc.totalFrames);
        out.collect(quality);
    }

    private static double round(double value) {
        return Math.round(value * 100.0) / 100.0;
    }

    private static double round4(double value) {
        return Math.round(value * 10_000.0) / 10_000.0;
    }
}
