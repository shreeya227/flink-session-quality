package com.shreeya.sessionquality;

import com.shreeya.sessionquality.model.LatencyAlert;
import com.shreeya.sessionquality.model.RegionQuality;
import com.shreeya.sessionquality.model.SessionEvent;
import com.shreeya.sessionquality.pipeline.SessionQualityPipeline;
import com.shreeya.sessionquality.pipeline.Watermarks;
import com.shreeya.sessionquality.serde.JsonSerializer;
import com.shreeya.sessionquality.serde.SessionEventDeserializer;
import org.apache.flink.api.java.utils.ParameterTool;
import org.apache.flink.connector.base.DeliveryGuarantee;
import org.apache.flink.connector.kafka.sink.KafkaRecordSerializationSchema;
import org.apache.flink.connector.kafka.sink.KafkaSink;
import org.apache.flink.connector.kafka.source.KafkaSource;
import org.apache.flink.connector.kafka.source.enumerator.initializer.OffsetsInitializer;
import org.apache.flink.streaming.api.CheckpointingMode;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.kafka.clients.consumer.OffsetResetStrategy;

import java.time.Duration;

/**
 * Reads session telemetry from Kafka, computes per-region stream quality and per-session
 * latency alerts, and writes both back to Kafka. Late events go to their own topic.
 *
 * Settings come from --flags or environment variables, for example:
 *   flink run target/flink-session-quality-1.0.0.jar --bootstrap-servers kafka:9092
 */
public class SessionQualityJob {

    public static void main(String[] args) throws Exception {
        ParameterTool params = ParameterTool.fromArgs(args);
        String bootstrapServers = setting(params, "bootstrap-servers", "KAFKA_BOOTSTRAP_SERVERS", "localhost:9092");
        String inputTopic = setting(params, "input-topic", "INPUT_TOPIC", "session-events");
        String qualityTopic = setting(params, "quality-topic", "QUALITY_TOPIC", "region-quality");
        String alertsTopic = setting(params, "alerts-topic", "ALERTS_TOPIC", "latency-alerts");
        String lateTopic = setting(params, "late-topic", "LATE_TOPIC", "late-session-events");
        int latencyThresholdMs = Integer.parseInt(setting(params, "latency-threshold-ms", "LATENCY_THRESHOLD_MS", "150"));
        int samplesInARow = Integer.parseInt(setting(params, "samples-in-a-row", "SAMPLES_IN_A_ROW", "3"));

        StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();

        // Fault tolerance: snapshot Kafka offsets, window contents, and detector state every 30
        // seconds. After a crash the job resumes from the last snapshot instead of starting over.
        env.enableCheckpointing(Duration.ofSeconds(30).toMillis(), CheckpointingMode.EXACTLY_ONCE);
        env.getCheckpointConfig().setMinPauseBetweenCheckpoints(Duration.ofSeconds(10).toMillis());
        env.getCheckpointConfig().setCheckpointTimeout(Duration.ofMinutes(2).toMillis());

        KafkaSource<SessionEvent> source = KafkaSource.<SessionEvent>builder()
                .setBootstrapServers(bootstrapServers)
                .setTopics(inputTopic)
                .setGroupId("session-quality")
                // First run starts at the beginning; later runs resume from committed offsets.
                .setStartingOffsets(OffsetsInitializer.committedOffsets(OffsetResetStrategy.EARLIEST))
                .setValueOnlyDeserializer(new SessionEventDeserializer())
                .build();

        DataStream<SessionEvent> events = env.fromSource(
                        source,
                        Watermarks.boundedOutOfOrderness(Duration.ofSeconds(5), Duration.ofMinutes(1)),
                        "session-events")
                .uid("session-events-source");

        SessionQualityPipeline.Outputs outputs = SessionQualityPipeline.build(events, SessionQualityPipeline.Config.defaults()
                .withThreshold(latencyThresholdMs, samplesInARow));

        outputs.regionQuality().sinkTo(kafkaSink(bootstrapServers, qualityTopic, new JsonSerializer<RegionQuality>()))
                .name("region-quality-sink").uid("region-quality-sink");
        outputs.alerts().sinkTo(kafkaSink(bootstrapServers, alertsTopic, new JsonSerializer<LatencyAlert>()))
                .name("latency-alerts-sink").uid("latency-alerts-sink");
        outputs.lateEvents().sinkTo(kafkaSink(bootstrapServers, lateTopic, new JsonSerializer<SessionEvent>()))
                .name("late-events-sink").uid("late-events-sink");

        env.execute("Session quality");
    }

    /**
     * At-least-once delivery: after a restart a few records may be written twice, which consumers
     * can de-duplicate by region and window or by session and timestamp. Exactly-once Kafka sinks
     * need transactions and read_committed consumers, which this demo leaves out.
     */
    private static <T> KafkaSink<T> kafkaSink(String bootstrapServers, String topic, JsonSerializer<T> serializer) {
        return KafkaSink.<T>builder()
                .setBootstrapServers(bootstrapServers)
                .setRecordSerializer(KafkaRecordSerializationSchema.<T>builder()
                        .setTopic(topic)
                        .setValueSerializationSchema(serializer)
                        .build())
                .setDeliveryGuarantee(DeliveryGuarantee.AT_LEAST_ONCE)
                .build();
    }

    private static String setting(ParameterTool params, String flag, String envVar, String fallback) {
        if (params.has(flag)) {
            return params.get(flag);
        }
        String fromEnv = System.getenv(envVar);
        return fromEnv != null && !fromEnv.isBlank() ? fromEnv : fallback;
    }
}
