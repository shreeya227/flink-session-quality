# flink-session-quality

A Flink streaming job in Java that watches playback telemetry from streaming sessions and answers two questions in real time:

1. **How healthy is each region right now?** Every minute, per region: event count, distinct sessions, average and max latency, average bitrate, and frame drop rate.
2. **Which sessions are struggling?** An alert fires when a single session reports high latency several samples in a row, once per streak, so a brief spike does not page anyone.

Events come from Kafka and results go back to Kafka. Events that arrive after their window has closed go to their own topic instead of being silently dropped.

```
                         ┌─ keyBy(region) ─ 1 min event-time window ─ aggregate ──▶ region-quality
session-events (Kafka) ──┤                        └─ too late ─────────────────────▶ late-session-events
                         └─ keyBy(sessionId) ─ KeyedProcessFunction (state + TTL) ──▶ latency-alerts
```

## What it shows

| Concern | How it is handled |
| --- | --- |
| Out-of-order events | Event-time processing with bounded out-of-orderness watermarks (5 s) |
| Quiet Kafka partitions | Watermark idleness (1 min), so one idle partition cannot stall every window |
| Late events | `sideOutputLateData` routes them to a separate topic for inspection or backfill |
| Per-key memory | Keyed `ValueState` with a 30 minute TTL, so finished sessions do not leak state |
| Bad input | The deserializer skips malformed or impossible events (for example more dropped frames than total frames) instead of crashing the job |
| Crashes and restarts | Exactly-once checkpoints every 30 s cover Kafka offsets, window contents, and detector state |
| Efficient windows | Incremental `AggregateFunction`, so a window keeps a small accumulator rather than every event |
| Upgrades | Stable operator `uid`s, so state survives redeploying a new version from a savepoint |

Sinks are at-least-once. After a restart a few results can be written twice; consumers can de-duplicate by region and window start, or by session and timestamp.

## Project layout

```
src/main/java/com/shreeya/sessionquality/
  SessionQualityJob.java          Kafka source and sinks, checkpointing, settings
  pipeline/SessionQualityPipeline Processing logic, independent of Kafka so it can be tested
  pipeline/Watermarks             Production and deterministic test watermark strategies
  functions/                      Window aggregator, window function, latency detector
  model/                          SessionEvent, RegionQuality, LatencyAlert
  serde/                          JSON in and out
  tools/EventGenerator            Sends realistic fake telemetry to Kafka
```

## Tests

The tests run the real job graph on a Flink mini cluster with events fed in directly:

- window results per region, including window boundaries and every metric
- one alert per streak, a reset on a healthy sample, and no cross-session leakage
- late events land in the side output; events within the out-of-orderness bound do not
- malformed and impossible input is skipped

```
mvn verify
```

Requires Java 17 and Maven. CI runs the same command on every push.

## Run it locally

```bash
mvn package -DskipTests
docker compose up -d

# Submit the job to the local Flink cluster (UI at http://localhost:8081)
docker compose exec jobmanager flink run -d /opt/flink/usrlib/flink-session-quality-1.0.0.jar \
  --bootstrap-servers kafka:9092

# Send fake telemetry: about 20 events per second across 4 regions
mvn -q exec:java -Dexec.mainClass=com.shreeya.sessionquality.tools.EventGenerator -Dexec.args=localhost:9094

# Watch the results
docker compose exec kafka /opt/kafka/bin/kafka-console-consumer.sh \
  --bootstrap-server kafka:9092 --topic region-quality
docker compose exec kafka /opt/kafka/bin/kafka-console-consumer.sh \
  --bootstrap-server kafka:9092 --topic latency-alerts
```

The generator makes every fifth session degraded, shuffles timestamps by up to 3 seconds, sends roughly 1 in 500 events two minutes late, and 1 in 1,000 as broken JSON, so every path through the job gets exercised.

## Settings

Pass as flags or environment variables.

| Flag | Environment variable | Default |
| --- | --- | --- |
| `--bootstrap-servers` | `KAFKA_BOOTSTRAP_SERVERS` | `localhost:9092` |
| `--input-topic` | `INPUT_TOPIC` | `session-events` |
| `--quality-topic` | `QUALITY_TOPIC` | `region-quality` |
| `--alerts-topic` | `ALERTS_TOPIC` | `latency-alerts` |
| `--late-topic` | `LATE_TOPIC` | `late-session-events` |
| `--latency-threshold-ms` | `LATENCY_THRESHOLD_MS` | `150` |
| `--samples-in-a-row` | `SAMPLES_IN_A_ROW` | `3` |

## Stack

Java 17, Apache Flink 1.20, Flink Kafka connector 3.3, Jackson, JUnit 5, AssertJ, Docker Compose, GitHub Actions.
