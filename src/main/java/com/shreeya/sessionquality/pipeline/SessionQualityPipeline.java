package com.shreeya.sessionquality.pipeline;

import com.shreeya.sessionquality.functions.HighLatencyDetector;
import com.shreeya.sessionquality.functions.RegionQualityAggregator;
import com.shreeya.sessionquality.functions.RegionQualityWindow;
import com.shreeya.sessionquality.model.LatencyAlert;
import com.shreeya.sessionquality.model.RegionQuality;
import com.shreeya.sessionquality.model.SessionEvent;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.datastream.SingleOutputStreamOperator;
import org.apache.flink.streaming.api.windowing.assigners.TumblingEventTimeWindows;
import org.apache.flink.util.OutputTag;

import java.time.Duration;

/**
 * The processing logic, separate from Kafka so tests can feed it events directly.
 *
 * Input must already carry event-time timestamps and watermarks.
 *
 * Two branches read the same stream:
 *  - stateless windowing: per-region quality for each tumbling event-time window
 *  - stateful detection: per-session alerts for sustained high latency
 * Events that arrive after their window has closed go to a side output instead of being dropped.
 */
public final class SessionQualityPipeline {

    public static final OutputTag<SessionEvent> LATE_EVENTS = new OutputTag<>("late-events") {
    };

    private SessionQualityPipeline() {
    }

    public record Config(Duration windowSize, int latencyThresholdMs, int samplesInARow, Duration stateTtl) {
        public static Config defaults() {
            return new Config(Duration.ofMinutes(1), 150, 3, Duration.ofMinutes(30));
        }

        public Config withThreshold(int thresholdMs, int inARow) {
            return new Config(windowSize, thresholdMs, inARow, stateTtl);
        }
    }

    public record Outputs(DataStream<RegionQuality> regionQuality,
                          DataStream<LatencyAlert> alerts,
                          DataStream<SessionEvent> lateEvents) {
    }

    public static Outputs build(DataStream<SessionEvent> events, Config config) {
        SingleOutputStreamOperator<RegionQuality> regionQuality = events
                .keyBy(event -> event.region)
                .window(TumblingEventTimeWindows.of(config.windowSize()))
                .sideOutputLateData(LATE_EVENTS)
                .aggregate(new RegionQualityAggregator(), new RegionQualityWindow())
                .name("region-quality-per-window")
                .uid("region-quality-per-window");

        DataStream<LatencyAlert> alerts = events
                .keyBy(event -> event.sessionId)
                .process(new HighLatencyDetector(config.latencyThresholdMs(), config.samplesInARow(), config.stateTtl()))
                .name("high-latency-detector")
                .uid("high-latency-detector");

        return new Outputs(regionQuality, alerts, regionQuality.getSideOutput(LATE_EVENTS));
    }
}
