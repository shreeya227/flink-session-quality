package com.shreeya.sessionquality.tools;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.shreeya.sessionquality.model.SessionEvent;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.serialization.StringSerializer;

import java.util.ArrayList;
import java.util.List;
import java.util.Properties;
import java.util.Random;
import java.util.UUID;

/**
 * Sends fake session telemetry to Kafka so the job has something to process locally.
 *
 * Simulates sessions across a few regions. Most samples are healthy; some sessions degrade into a
 * run of high latency, a few samples arrive out of order, and an occasional sample is very late or
 * malformed, so every path through the job gets exercised.
 *
 *   java -cp target/flink-session-quality-1.0.0.jar com.shreeya.sessionquality.tools.EventGenerator localhost:9094
 */
public class EventGenerator {

    private static final String[] REGIONS = {"us-east", "us-west", "eu-west", "ap-northeast"};

    public static void main(String[] args) throws Exception {
        String bootstrapServers = args.length > 0 ? args[0] : "localhost:9094";
        String topic = args.length > 1 ? args[1] : "session-events";
        int eventsPerSecond = args.length > 2 ? Integer.parseInt(args[2]) : 20;

        Properties props = new Properties();
        props.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers);
        props.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());
        props.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());
        props.put(ProducerConfig.ACKS_CONFIG, "all");

        ObjectMapper mapper = new ObjectMapper();
        Random random = new Random();
        List<String[]> sessions = new ArrayList<>();
        for (int i = 0; i < 40; i++) {
            // Every fifth session is degraded and runs hot.
            sessions.add(new String[]{UUID.randomUUID().toString(), "user-" + i, REGIONS[i % REGIONS.length],
                    i % 5 == 0 ? "degraded" : "healthy"});
        }

        try (KafkaProducer<String, String> producer = new KafkaProducer<>(props)) {
            System.out.printf("Sending about %d events per second to %s on %s. Press Ctrl+C to stop.%n",
                    eventsPerSecond, topic, bootstrapServers);
            while (true) {
                for (int i = 0; i < eventsPerSecond; i++) {
                    String[] session = sessions.get(random.nextInt(sessions.size()));
                    long now = System.currentTimeMillis();

                    // A few samples arrive out of order, and roughly 1 in 500 is very late.
                    long timestamp = now - random.nextInt(3_000);
                    if (random.nextInt(500) == 0) {
                        timestamp = now - 120_000;
                    }

                    boolean degraded = session[3].equals("degraded");
                    int latency = degraded ? 140 + random.nextInt(120) : 30 + random.nextInt(60);
                    int totalFrames = 60;
                    int dropped = degraded ? random.nextInt(8) : random.nextInt(2);
                    int bitrate = degraded ? 4_000 + random.nextInt(3_000) : 12_000 + random.nextInt(6_000);

                    String value = random.nextInt(1_000) == 0
                            ? "{not valid json"
                            : mapper.writeValueAsString(new SessionEvent(session[0], session[1], session[2],
                            timestamp, latency, bitrate, dropped, totalFrames));
                    producer.send(new ProducerRecord<>(topic, session[0], value));
                }
                Thread.sleep(1_000);
            }
        }
    }
}
