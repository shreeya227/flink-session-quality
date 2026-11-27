package com.shreeya.sessionquality.pipeline;

import com.shreeya.sessionquality.model.SessionEvent;
import org.apache.flink.api.common.eventtime.Watermark;
import org.apache.flink.api.common.eventtime.WatermarkGenerator;
import org.apache.flink.api.common.eventtime.WatermarkOutput;
import org.apache.flink.api.common.eventtime.WatermarkStrategy;

import java.time.Duration;

/**
 * Event-time watermark strategies.
 *
 * A watermark says "no more events older than this are expected", which is what lets a window
 * close. Allowing some out-of-orderness trades a little delay for correctness when samples from
 * mobile networks arrive late.
 */
public final class Watermarks {

    private Watermarks() {
    }

    /**
     * Production strategy: periodic watermarks that trail the newest event time by maxOutOfOrderness.
     * Idle Kafka partitions are ignored after idleTimeout so one quiet partition cannot stall
     * every window.
     */
    public static WatermarkStrategy<SessionEvent> boundedOutOfOrderness(Duration maxOutOfOrderness, Duration idleTimeout) {
        return WatermarkStrategy.<SessionEvent>forBoundedOutOfOrderness(maxOutOfOrderness)
                .withTimestampAssigner((event, recordTimestamp) -> event.timestamp)
                .withIdleness(idleTimeout);
    }

    /**
     * Same bound, but the watermark advances on every event instead of on a timer. The result is
     * deterministic, which tests rely on to check exactly which events count as late.
     */
    public static WatermarkStrategy<SessionEvent> perEventBoundedOutOfOrderness(Duration maxOutOfOrderness) {
        long boundMs = maxOutOfOrderness.toMillis();
        WatermarkStrategy<SessionEvent> strategy = context -> new WatermarkGenerator<>() {
            private long maxTimestamp = Long.MIN_VALUE + boundMs + 1;

            @Override
            public void onEvent(SessionEvent event, long eventTimestamp, WatermarkOutput output) {
                maxTimestamp = Math.max(maxTimestamp, eventTimestamp);
                output.emitWatermark(new Watermark(maxTimestamp - boundMs - 1));
            }

            @Override
            public void onPeriodicEmit(WatermarkOutput output) {
                // Watermarks are emitted per event.
            }
        };
        return strategy.withTimestampAssigner((event, recordTimestamp) -> event.timestamp);
    }
}
