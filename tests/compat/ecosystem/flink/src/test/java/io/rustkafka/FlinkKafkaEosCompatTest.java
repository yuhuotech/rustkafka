package io.rustkafka;

import org.apache.flink.api.common.eventtime.WatermarkStrategy;
import org.apache.flink.api.common.serialization.SimpleStringSchema;
import org.apache.flink.api.common.typeinfo.Types;
import org.apache.flink.api.java.tuple.Tuple2;
import org.apache.flink.connector.base.DeliveryGuarantee;
import org.apache.flink.connector.kafka.sink.KafkaRecordSerializationSchema;
import org.apache.flink.connector.kafka.sink.KafkaSink;
import org.apache.flink.connector.kafka.source.KafkaSource;
import org.apache.flink.connector.kafka.source.enumerator.initializer.OffsetsInitializer;
import org.apache.flink.streaming.api.CheckpointingMode;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.kafka.clients.admin.AdminClient;
import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.apache.kafka.common.serialization.StringSerializer;
import org.junit.jupiter.api.Test;

import java.time.Duration;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.UUID;

import static org.junit.jupiter.api.Assertions.*;

public class FlinkKafkaEosCompatTest {
    private static String bootstrap() {
        return System.getProperty("bootstrap", "host.docker.internal:19892");
    }

    @Test
    void flinkStatefulKeyBySumWithKafkaSourceAndExactlyOnce2pcKafkaSink() throws Exception {
        String suffix = UUID.randomUUID().toString().substring(0, 8);
        String inTopic = "flink-eos-in-" + suffix;
        String outTopic = "flink-eos-out-" + suffix;

        Properties adminProps = new Properties();
        adminProps.put("bootstrap.servers", bootstrap());
        try (AdminClient admin = AdminClient.create(adminProps)) {
            admin.createTopics(List.of(
                    new NewTopic(inTopic, 3, (short) 1),
                    new NewTopic(outTopic, 3, (short) 1)
            )).all().get();
        }

        // Produce 12 input events: alpha=60, beta=120, gamma=90
        Properties pProps = new Properties();
        pProps.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrap());
        pProps.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());
        pProps.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());
        try (KafkaProducer<String, String> producer = new KafkaProducer<>(pProps)) {
            String[] events = {
                    "alpha:10", "beta:20", "gamma:30",
                    "alpha:20", "beta:40", "gamma:30",
                    "alpha:15", "beta:35", "gamma:20",
                    "alpha:15", "beta:25", "gamma:10"
            };
            for (int i = 0; i < events.length; i++) {
                String key = events[i].split(":")[0];
                producer.send(new ProducerRecord<>(inTopic, key, events[i])).get();
            }
        }

        StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();
        env.setParallelism(2);
        env.enableCheckpointing(250, CheckpointingMode.EXACTLY_ONCE);

        KafkaSource<String> source = KafkaSource.<String>builder()
                .setBootstrapServers(bootstrap())
                .setTopics(inTopic)
                .setGroupId("flink-group-" + suffix)
                .setStartingOffsets(OffsetsInitializer.earliest())
                .setBounded(OffsetsInitializer.latest())
                .setValueOnlyDeserializer(new SimpleStringSchema())
                .build();

        Properties sinkKafkaProps = new Properties();
        sinkKafkaProps.setProperty("transaction.timeout.ms", "60000");

        KafkaSink<String> sink = KafkaSink.<String>builder()
                .setBootstrapServers(bootstrap())
                .setKafkaProducerConfig(sinkKafkaProps)
                .setRecordSerializer(
                        KafkaRecordSerializationSchema.builder()
                                .setTopic(outTopic)
                                .setValueSerializationSchema(new SimpleStringSchema())
                                .build()
                )
                .setDeliveryGuarantee(DeliveryGuarantee.EXACTLY_ONCE)
                .setTransactionalIdPrefix("flink-eos-tx-" + suffix + "-")
                .build();

        env.fromSource(source, WatermarkStrategy.noWatermarks(), "RustKafkaSource")
                .map(line -> {
                    String[] parts = line.split(":");
                    return Tuple2.of(parts[0], Long.parseLong(parts[1]));
                })
                .returns(Types.TUPLE(Types.STRING, Types.LONG))
                .keyBy(t -> t.f0)
                .sum(1)
                .map(t -> t.f0 + "=" + t.f1)
                .sinkTo(sink);

        env.execute("RustKafka Flink EOS 2PC E2E");

        // Verify read_committed outputs
        Properties cProps = new Properties();
        cProps.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrap());
        cProps.put(ConsumerConfig.GROUP_ID_CONFIG, "flink-verify-" + suffix);
        cProps.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");
        cProps.put(ConsumerConfig.ISOLATION_LEVEL_CONFIG, "read_committed");
        cProps.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());
        cProps.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());

        Map<String, Long> latest = new HashMap<>();
        int totalRecords = 0;
        try (KafkaConsumer<String, String> consumer = new KafkaConsumer<>(cProps)) {
            consumer.subscribe(Collections.singletonList(outTopic));
            long deadline = System.currentTimeMillis() + 15_000;
            while (totalRecords < 12 && System.currentTimeMillis() < deadline) {
                ConsumerRecords<String, String> recs = consumer.poll(Duration.ofMillis(300));
                for (ConsumerRecord<String, String> r : recs) {
                    String[] kv = r.value().split("=");
                    latest.put(kv[0], Long.parseLong(kv[1]));
                    totalRecords++;
                }
            }
        }

        assertEquals(12, totalRecords, "Expected all 12 committed records from Flink EOS 2PC sink");
        assertEquals(60L, latest.get("alpha"));
        assertEquals(120L, latest.get("beta"));
        assertEquals(90L, latest.get("gamma"));
        System.out.println("  [OK] Apache Flink 1.20 KafkaSource + Stateful keyBy.sum + KafkaSink(EXACTLY_ONCE 2PC) verified: " + latest);
    }
}
