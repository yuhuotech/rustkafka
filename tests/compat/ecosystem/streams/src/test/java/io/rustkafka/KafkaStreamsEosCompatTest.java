package io.rustkafka;

import org.apache.kafka.clients.admin.AdminClient;
import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.serialization.LongDeserializer;
import org.apache.kafka.common.serialization.Serdes;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.apache.kafka.common.serialization.StringSerializer;
import org.apache.kafka.streams.KafkaStreams;
import org.apache.kafka.streams.StreamsBuilder;
import org.apache.kafka.streams.StreamsConfig;
import org.apache.kafka.streams.kstream.Consumed;
import org.apache.kafka.streams.kstream.Grouped;
import org.apache.kafka.streams.kstream.KStream;
import org.apache.kafka.streams.kstream.Materialized;
import org.apache.kafka.streams.kstream.Produced;
import org.junit.jupiter.api.Test;

import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.UUID;

import static org.junit.jupiter.api.Assertions.*;

public class KafkaStreamsEosCompatTest {
    private static String bootstrap() {
        return System.getProperty("bootstrap", "127.0.0.1:19692");
    }

    @Test
    void statefulWordCountWithRepartitionAndRocksDbChangelog() throws Exception {
        String suffix = UUID.randomUUID().toString().substring(0, 8);
        String inTopic = "streams-wc-in-" + suffix;
        String outTopic = "streams-wc-out-" + suffix;
        String appId = "streams-wc-app-" + suffix;
        Path stateDir = Files.createTempDirectory("rk-kstreams-wc-");

        Properties adminProps = new Properties();
        adminProps.put("bootstrap.servers", bootstrap());
        try (AdminClient admin = AdminClient.create(adminProps)) {
            admin.createTopics(List.of(
                    new NewTopic(inTopic, 3, (short) 1),
                    new NewTopic(outTopic, 3, (short) 1)
            )).all().get();
        }

        StreamsBuilder builder = new StreamsBuilder();
        KStream<String, String> source = builder.stream(inTopic, Consumed.with(Serdes.String(), Serdes.String()));
        source.flatMapValues(line -> Arrays.asList(line.toLowerCase().split("\\s+")))
                .groupBy((k, word) -> word, Grouped.with(Serdes.String(), Serdes.String()))
                .count(Materialized.as("word-counts-store"))
                .toStream()
                .to(outTopic, Produced.with(Serdes.String(), Serdes.Long()));

        Properties sProps = new Properties();
        sProps.put(StreamsConfig.APPLICATION_ID_CONFIG, appId);
        sProps.put(StreamsConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrap());
        sProps.put(StreamsConfig.STATE_DIR_CONFIG, stateDir.toString());
        sProps.put(StreamsConfig.COMMIT_INTERVAL_MS_CONFIG, 200);
        sProps.put(StreamsConfig.STATESTORE_CACHE_MAX_BYTES_CONFIG, 0);
        sProps.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");

        KafkaStreams streams = new KafkaStreams(builder.build(), sProps);
        streams.start();
        try {
            waitForRunning(streams, 15_000);

            Properties pProps = new Properties();
            pProps.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrap());
            pProps.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());
            pProps.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());
            try (KafkaProducer<String, String> producer = new KafkaProducer<>(pProps)) {
                producer.send(new ProducerRecord<>(inTopic, "doc1", "rust kafka streams")).get();
                producer.send(new ProducerRecord<>(inTopic, "doc2", "rust kafka rocksdb")).get();
                producer.send(new ProducerRecord<>(inTopic, "doc3", "rust kafka rust streams")).get();
            }

            Map<String, Long> latestCounts = consumeLatestCounts(outTopic, "wc-verify-" + suffix, Map.of(
                    "rust", 4L, "kafka", 3L, "streams", 2L, "rocksdb", 1L
            ), false);
            assertEquals(4L, latestCounts.get("rust"));
            assertEquals(3L, latestCounts.get("kafka"));
            assertEquals(2L, latestCounts.get("streams"));
            assertEquals(1L, latestCounts.get("rocksdb"));
            System.out.println("  [OK] Kafka Streams Stateful WordCount (RocksDB + Repartition + Changelog) verified: " + latestCounts);
        } finally {
            streams.close(Duration.ofSeconds(10));
        }
    }

    @Test
    void exactlyOnceV2EndToEndStatefulPipeline() throws Exception {
        String suffix = UUID.randomUUID().toString().substring(0, 8);
        String inTopic = "streams-eos-in-" + suffix;
        String outTopic = "streams-eos-out-" + suffix;
        String appId = "streams-eos-app-" + suffix;
        Path stateDir = Files.createTempDirectory("rk-kstreams-eos-");

        Properties adminProps = new Properties();
        adminProps.put("bootstrap.servers", bootstrap());
        try (AdminClient admin = AdminClient.create(adminProps)) {
            admin.createTopics(List.of(
                    new NewTopic(inTopic, 3, (short) 1),
                    new NewTopic(outTopic, 3, (short) 1)
            )).all().get();
        }

        StreamsBuilder builder = new StreamsBuilder();
        builder.stream(inTopic, Consumed.with(Serdes.String(), Serdes.String()))
                .mapValues(v -> Long.parseLong(v))
                .groupByKey(Grouped.with(Serdes.String(), Serdes.Long()))
                .reduce(Long::sum, Materialized.as("eos-sum-store"))
                .toStream()
                .to(outTopic, Produced.with(Serdes.String(), Serdes.Long()));

        Properties sProps = new Properties();
        sProps.put(StreamsConfig.APPLICATION_ID_CONFIG, appId);
        sProps.put(StreamsConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrap());
        sProps.put(StreamsConfig.STATE_DIR_CONFIG, stateDir.toString());
        sProps.put(StreamsConfig.PROCESSING_GUARANTEE_CONFIG, StreamsConfig.EXACTLY_ONCE_V2);
        sProps.put(StreamsConfig.COMMIT_INTERVAL_MS_CONFIG, 200);
        sProps.put(StreamsConfig.STATESTORE_CACHE_MAX_BYTES_CONFIG, 0);
        sProps.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");

        KafkaStreams streams = new KafkaStreams(builder.build(), sProps);
        streams.start();
        try {
            waitForRunning(streams, 15_000);

            Properties pProps = new Properties();
            pProps.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrap());
            pProps.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());
            pProps.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());
            pProps.put(ProducerConfig.ACKS_CONFIG, "all");
            try (KafkaProducer<String, String> producer = new KafkaProducer<>(pProps)) {
                for (int i = 1; i <= 10; i++) {
                    producer.send(new ProducerRecord<>(inTopic, "acct-A", String.valueOf(i))).get();
                    producer.send(new ProducerRecord<>(inTopic, "acct-B", String.valueOf(i * 10))).get();
                }
            }

            Map<String, Long> latestSums = consumeLatestCounts(outTopic, "eos-verify-" + suffix, Map.of(
                    "acct-A", 55L, "acct-B", 550L
            ), true);
            assertEquals(55L, latestSums.get("acct-A"));
            assertEquals(550L, latestSums.get("acct-B"));
            System.out.println("  [OK] Kafka Streams EXACTLY_ONCE_V2 stateful reduce + read_committed verified: " + latestSums);
        } finally {
            streams.close(Duration.ofSeconds(10));
        }
    }

    private static void waitForRunning(KafkaStreams streams, long timeoutMs) throws InterruptedException {
        long deadline = System.currentTimeMillis() + timeoutMs;
        while (streams.state() != KafkaStreams.State.RUNNING && System.currentTimeMillis() < deadline) {
            Thread.sleep(100);
        }
        assertEquals(KafkaStreams.State.RUNNING, streams.state(), "KafkaStreams failed to reach RUNNING state");
    }

    private static Map<String, Long> consumeLatestCounts(
            String topic, String groupId, Map<String, Long> expected, boolean readCommitted
    ) {
        Properties cProps = new Properties();
        cProps.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrap());
        cProps.put(ConsumerConfig.GROUP_ID_CONFIG, groupId);
        cProps.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");
        cProps.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());
        cProps.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, LongDeserializer.class.getName());
        if (readCommitted) {
            cProps.put(ConsumerConfig.ISOLATION_LEVEL_CONFIG, "read_committed");
        }
        Map<String, Long> latest = new HashMap<>();
        try (KafkaConsumer<String, Long> consumer = new KafkaConsumer<>(cProps)) {
            consumer.subscribe(Collections.singletonList(topic));
            long deadline = System.currentTimeMillis() + 20_000;
            while (System.currentTimeMillis() < deadline) {
                ConsumerRecords<String, Long> recs = consumer.poll(Duration.ofMillis(300));
                for (ConsumerRecord<String, Long> r : recs) {
                    latest.put(r.key(), r.value());
                }
                if (expected.entrySet().stream().allMatch(e -> e.getValue().equals(latest.get(e.getKey())))) {
                    break;
                }
            }
        }
        return latest;
    }
}
