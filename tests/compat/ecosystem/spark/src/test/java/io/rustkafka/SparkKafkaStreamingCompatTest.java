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
import org.apache.kafka.common.serialization.StringDeserializer;
import org.apache.kafka.common.serialization.StringSerializer;
import org.apache.spark.sql.Dataset;
import org.apache.spark.sql.Row;
import org.apache.spark.sql.SparkSession;
import org.apache.spark.sql.functions;
import org.apache.spark.sql.streaming.StreamingQuery;
import org.apache.spark.sql.streaming.Trigger;
import org.junit.jupiter.api.Test;

import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.Set;
import java.util.UUID;

import static org.junit.jupiter.api.Assertions.*;

public class SparkKafkaStreamingCompatTest {
    private static String bootstrap() {
        return System.getProperty("bootstrap", "host.docker.internal:19992");
    }

    @Test
    void sparkStructuredStreamingCheckpointResumeAndStatefulAggregation() throws Exception {
        String suffix = UUID.randomUUID().toString().substring(0, 8);
        String inTopic = "spark-in-" + suffix;
        String outTopic = "spark-out-" + suffix;
        String aggTopic = "spark-agg-" + suffix;
        Path ckptTransform = Files.createTempDirectory("rk-spark-ckpt1-");
        Path ckptAgg = Files.createTempDirectory("rk-spark-ckpt2-");

        Properties adminProps = new Properties();
        adminProps.put("bootstrap.servers", bootstrap());
        try (AdminClient admin = AdminClient.create(adminProps)) {
            admin.createTopics(List.of(
                    new NewTopic(inTopic, 3, (short) 1),
                    new NewTopic(outTopic, 3, (short) 1),
                    new NewTopic(aggTopic, 3, (short) 1)
            )).all().get();
        }

        Properties pProps = new Properties();
        pProps.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrap());
        pProps.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());
        pProps.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());

        // Phase 1: produce records 0..9
        try (KafkaProducer<String, String> producer = new KafkaProducer<>(pProps)) {
            for (int i = 0; i < 10; i++) {
                String dept = (i % 2 == 0) ? "dept-a" : "dept-b";
                producer.send(new ProducerRecord<>(inTopic, "k-" + i, dept)).get();
            }
        }

        SparkSession spark = SparkSession.builder()
                .appName("RustKafkaSparkStreamingCompat")
                .master("local[2]")
                .config("spark.ui.enabled", "false")
                .config("spark.sql.shuffle.partitions", "3")
                .getOrCreate();

        try {
            // Micro-batch 1: readStream -> UPPER(value) -> writeStream (AvailableNow + Checkpoint)
            runTransformBatch(spark, inTopic, outTopic, ckptTransform.toString());

            // Phase 2: produce records 10..19, resume from SAME checkpoint (must NOT duplicate 0..9!)
            try (KafkaProducer<String, String> producer = new KafkaProducer<>(pProps)) {
                for (int i = 10; i < 20; i++) {
                    String dept = (i % 2 == 0) ? "dept-a" : "dept-b";
                    producer.send(new ProducerRecord<>(inTopic, "k-" + i, dept)).get();
                }
            }
            runTransformBatch(spark, inTopic, outTopic, ckptTransform.toString());

            // Phase 3: Stateful streaming aggregation groupBy(value).count() -> Kafka sink
            Dataset<Row> rawStream = spark.readStream()
                    .format("kafka")
                    .option("kafka.bootstrap.servers", bootstrap())
                    .option("subscribe", inTopic)
                    .option("startingOffsets", "earliest")
                    .load();

            Dataset<Row> agg = rawStream
                    .selectExpr("CAST(value AS STRING) AS dept")
                    .groupBy("dept")
                    .count()
                    .select(
                            functions.col("dept").as("key"),
                            functions.concat_ws("=", functions.col("dept"), functions.col("count")).as("value")
                    );

            StreamingQuery aggQuery = agg.writeStream()
                    .format("kafka")
                    .option("kafka.bootstrap.servers", bootstrap())
                    .option("topic", aggTopic)
                    .option("checkpointLocation", ckptAgg.toString())
                    .outputMode("update")
                    .trigger(Trigger.AvailableNow())
                    .start();
            aggQuery.awaitTermination(30_000);
        } finally {
            spark.stop();
        }

        // Verify spark-out has EXACTLY 20 records with unique keys k-0..k-19 and UPPER values
        Set<String> seenKeys = new HashSet<>();
        int outCount = 0;
        Properties cProps = new Properties();
        cProps.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrap());
        cProps.put(ConsumerConfig.GROUP_ID_CONFIG, "spark-verify-out-" + suffix);
        cProps.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");
        cProps.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());
        cProps.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());
        try (KafkaConsumer<String, String> consumer = new KafkaConsumer<>(cProps)) {
            consumer.subscribe(Collections.singletonList(outTopic));
            long deadline = System.currentTimeMillis() + 15_000;
            while (outCount < 20 && System.currentTimeMillis() < deadline) {
                ConsumerRecords<String, String> recs = consumer.poll(Duration.ofMillis(300));
                for (ConsumerRecord<String, String> r : recs) {
                    assertTrue(r.value().equals("DEPT-A") || r.value().equals("DEPT-B"),
                            "Unexpected transformed value: " + r.value());
                    assertTrue(seenKeys.add(r.key()), "Checkpoint resume must not duplicate key: " + r.key());
                    outCount++;
                }
            }
            // Extra quick poll to confirm zero duplicates beyond 20
            ConsumerRecords<String, String> extra = consumer.poll(Duration.ofMillis(500));
            assertEquals(0, extra.count(), "Unexpected duplicate records beyond 20");
        }
        assertEquals(20, outCount, "Expected exactly 20 records across 2 checkpointed micro-batches");

        // Verify stateful aggregation counts
        Map<String, Long> aggMap = new HashMap<>();
        cProps.put(ConsumerConfig.GROUP_ID_CONFIG, "spark-verify-agg-" + suffix);
        try (KafkaConsumer<String, String> consumer = new KafkaConsumer<>(cProps)) {
            consumer.subscribe(Collections.singletonList(aggTopic));
            long deadline = System.currentTimeMillis() + 15_000;
            while (aggMap.size() < 2 && System.currentTimeMillis() < deadline) {
                ConsumerRecords<String, String> recs = consumer.poll(Duration.ofMillis(300));
                for (ConsumerRecord<String, String> r : recs) {
                    String[] kv = r.value().split("=");
                    aggMap.put(kv[0], Long.parseLong(kv[1]));
                }
            }
        }
        assertEquals(10L, aggMap.get("dept-a"));
        assertEquals(10L, aggMap.get("dept-b"));
        System.out.println("  [OK] Apache Spark 3.5.4 Structured Streaming (2-phase Checkpoint Resume + Stateful GroupBy) verified: out=20/20, agg=" + aggMap);
    }

    private static void runTransformBatch(SparkSession spark, String inTopic, String outTopic, String ckptDir) throws Exception {
        Dataset<Row> stream = spark.readStream()
                .format("kafka")
                .option("kafka.bootstrap.servers", bootstrap())
                .option("subscribe", inTopic)
                .option("startingOffsets", "earliest")
                .load()
                .selectExpr("CAST(key AS STRING) AS key", "UPPER(CAST(value AS STRING)) AS value");

        StreamingQuery q = stream.writeStream()
                .format("kafka")
                .option("kafka.bootstrap.servers", bootstrap())
                .option("topic", outTopic)
                .option("checkpointLocation", ckptDir)
                .trigger(Trigger.AvailableNow())
                .start();
        q.awaitTermination(30_000);
    }
}
