package com.shreeya.sessionquality.functions;

import com.shreeya.sessionquality.model.LatencyAlert;
import com.shreeya.sessionquality.model.SessionEvent;
import org.apache.flink.api.common.functions.OpenContext;
import org.apache.flink.api.common.state.StateTtlConfig;
import org.apache.flink.api.common.state.ValueState;
import org.apache.flink.api.common.state.ValueStateDescriptor;
import org.apache.flink.streaming.api.functions.KeyedProcessFunction;
import org.apache.flink.util.Collector;

import java.time.Duration;

/**
 * Stateful detector, keyed by session: alerts once when a session has N high-latency samples in a
 * row, so one spike does not page anyone but a session that stays bad does.
 *
 * The streak lives in Flink keyed state, so it is included in checkpoints and survives a restart.
 * State expires after a quiet period so sessions that ended do not grow state forever.
 */
public class HighLatencyDetector extends KeyedProcessFunction<String, SessionEvent, LatencyAlert> {

    private final int thresholdMs;
    private final int samplesInARow;
    private final Duration stateTtl;

    private transient ValueState<Integer> streak;

    public HighLatencyDetector(int thresholdMs, int samplesInARow, Duration stateTtl) {
        if (samplesInARow < 1) {
            throw new IllegalArgumentException("samplesInARow must be at least 1");
        }
        this.thresholdMs = thresholdMs;
        this.samplesInARow = samplesInARow;
        this.stateTtl = stateTtl;
    }

    @Override
    public void open(OpenContext openContext) {
        ValueStateDescriptor<Integer> descriptor = new ValueStateDescriptor<>("high-latency-streak", Integer.class);
        descriptor.enableTimeToLive(StateTtlConfig.newBuilder(stateTtl)
                .setUpdateType(StateTtlConfig.UpdateType.OnCreateAndWrite)
                .setStateVisibility(StateTtlConfig.StateVisibility.NeverReturnExpired)
                .build());
        streak = getRuntimeContext().getState(descriptor);
    }

    @Override
    public void processElement(SessionEvent event, Context context, Collector<LatencyAlert> out) throws Exception {
        if (event.latencyMs <= thresholdMs) {
            // A healthy sample ends the streak.
            streak.clear();
            return;
        }

        Integer current = streak.value();
        int next = (current == null ? 0 : current) + 1;
        streak.update(next);

        // Alert exactly once per streak: when it first reaches the limit, not on every sample after.
        if (next == samplesInARow) {
            out.collect(new LatencyAlert(event.sessionId, event.region, event.timestamp, next, event.latencyMs));
        }
    }
}
