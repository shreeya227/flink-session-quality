package com.shreeya.sessionquality;

import com.shreeya.sessionquality.model.LatencyAlert;
import com.shreeya.sessionquality.model.RegionQuality;
import com.shreeya.sessionquality.model.SessionEvent;
import com.shreeya.sessionquality.pipeline.SessionQualityPipeline;
import com.shreeya.sessionquality.pipeline.Watermarks;
import org.apache.flink.runtime.testutils.MiniClusterResourceConfiguration;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.test.junit5.MiniClusterExtension;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.RegisterExtension;

import java.time.Duration;
import java.util.Comparator;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Runs the real job graph on a local Flink mini cluster, with events fed in directly instead of
 * from Kafka. Watermarks advance on every event so lateness is deterministic.
 */
class SessionQualityPipelineTest {

    @RegisterExtension
    static final MiniClusterExtension FLINK = new MiniClusterExtension(
            new MiniClusterResourceConfiguration.Builder()
                    .setNumberTaskManagers(1)
                    .setNumberSlotsPerTaskManager(2)
                    .build());

    private static final long MINUTE = 60_000L;
    /** Start of a window, so window boundaries in the tests are easy to read. */
    private static final long T0 = 1_767_225_600_000L; // 2026-01-01T00:00:00Z

    private static final SessionQualityPipeline.Config CONFIG =
            new SessionQualityPipeline.Config(Duration.ofMinutes(1), 150, 3, Duration.ofMinutes(30));

    @Test
    void computesQualityPerRegionForEachWindow() throws Exception {
        List<SessionEvent> events = List.of(
                event("s1", "us-east", T0 + 1_000, 40, 10_000, 1, 60),
                event("s2", "us-east", T0 + 2_000, 60, 14_000, 2, 60),
                event("s1", "us-east", T0 + 3_000, 80, 12_000, 0, 60),
                event("s3", "eu-west", T0 + 4_000, 100, 8_000, 6, 60),
                // Next window for us-east.
                event("s1", "us-east", T0 + MINUTE + 1_000, 200, 9_000, 3, 60));

        List<RegionQuality> results = run(events).regionQuality().executeAndCollect(10);
        results.sort(Comparator.comparing((RegionQuality q) -> q.region).thenComparingLong(q -> q.windowStart));

        assertThat(results).hasSize(3);

        RegionQuality euWest = results.get(0);
        assertThat(euWest.region).isEqualTo("eu-west");
        assertThat(euWest.events).isEqualTo(1);
        assertThat(euWest.dropRate).isEqualTo(0.1);

        RegionQuality usEastFirst = results.get(1);
        assertThat(usEastFirst.windowStart).isEqualTo(T0);
        assertThat(usEastFirst.windowEnd).isEqualTo(T0 + MINUTE);
        assertThat(usEastFirst.events).isEqualTo(3);
        assertThat(usEastFirst.sessions).isEqualTo(2);
        assertThat(usEastFirst.avgLatencyMs).isEqualTo(60.0);
        assertThat(usEastFirst.maxLatencyMs).isEqualTo(80);
        assertThat(usEastFirst.avgBitrateKbps).isEqualTo(12_000.0);
        assertThat(usEastFirst.dropRate).isEqualTo(round4(3 / 180.0));

        RegionQuality usEastSecond = results.get(2);
        assertThat(usEastSecond.windowStart).isEqualTo(T0 + MINUTE);
        assertThat(usEastSecond.events).isEqualTo(1);
        assertThat(usEastSecond.maxLatencyMs).isEqualTo(200);
    }

    @Test
    void alertsOncePerStreakOfHighLatency() throws Exception {
        List<SessionEvent> events = List.of(
                // A single spike does not alert.
                event("s1", "us-east", T0 + 1_000, 300, 9_000, 0, 60),
                event("s1", "us-east", T0 + 2_000, 50, 9_000, 0, 60),
                // Three in a row alerts once; the fourth bad sample does not alert again.
                event("s1", "us-east", T0 + 3_000, 200, 9_000, 0, 60),
                event("s1", "us-east", T0 + 4_000, 210, 9_000, 0, 60),
                event("s1", "us-east", T0 + 5_000, 220, 9_000, 0, 60),
                event("s1", "us-east", T0 + 6_000, 230, 9_000, 0, 60),
                // A healthy sample resets the streak, so a new streak can alert again.
                event("s1", "us-east", T0 + 7_000, 40, 9_000, 0, 60),
                event("s1", "us-east", T0 + 8_000, 180, 9_000, 0, 60),
                event("s1", "us-east", T0 + 9_000, 190, 9_000, 0, 60),
                event("s1", "us-east", T0 + 10_000, 195, 9_000, 0, 60),
                // Another session's samples do not count toward s1's streak.
                event("s2", "us-east", T0 + 11_000, 400, 9_000, 0, 60),
                event("s2", "us-east", T0 + 12_000, 400, 9_000, 0, 60));

        List<LatencyAlert> alerts = run(events).alerts().executeAndCollect(10);

        assertThat(alerts).containsExactlyInAnyOrder(
                new LatencyAlert("s1", "us-east", T0 + 5_000, 3, 220),
                new LatencyAlert("s1", "us-east", T0 + 10_000, 3, 195));
    }

    @Test
    void routesEventsThatMissTheirWindowToTheLateOutput() throws Exception {
        SessionEvent onTime = event("s1", "us-east", T0 + 1_000, 50, 9_000, 0, 60);
        SessionEvent slightlyLate = event("s1", "us-east", T0 + 2_000, 55, 9_000, 0, 60);
        SessionEvent tooLate = event("s2", "us-east", T0 + 5_000, 70, 9_000, 0, 60);
        List<SessionEvent> events = List.of(
                onTime,
                // Advances the watermark past the first window's end (allowing 5 seconds of disorder).
                event("s1", "us-east", T0 + MINUTE + 10_000, 60, 9_000, 0, 60),
                tooLate);

        List<SessionEvent> late = run(events).lateEvents().executeAndCollect(10);
        assertThat(late).containsExactly(tooLate);

        // Out of order but within the bound: still counted in its window, not late.
        List<SessionEvent> withinBound = List.of(
                event("s1", "us-east", T0 + 4_000, 60, 9_000, 0, 60),
                slightlyLate);
        assertThat(run(withinBound).lateEvents().executeAndCollect(10)).isEmpty();
    }

    private static SessionQualityPipeline.Outputs run(List<SessionEvent> events) {
        StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();
        env.setParallelism(1);
        DataStream<SessionEvent> stream = env.fromData(events)
                .assignTimestampsAndWatermarks(Watermarks.perEventBoundedOutOfOrderness(Duration.ofSeconds(5)));
        return SessionQualityPipeline.build(stream, CONFIG);
    }

    private static SessionEvent event(String session, String region, long timestamp,
                                      int latencyMs, int bitrateKbps, int dropped, int total) {
        return new SessionEvent(session, "user-" + session, region, timestamp, latencyMs, bitrateKbps, dropped, total);
    }

    private static double round4(double value) {
        return Math.round(value * 10_000.0) / 10_000.0;
    }
}
