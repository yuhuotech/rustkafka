package io.rustkafka;

import org.apache.kafka.clients.admin.AdminClient;
import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.clients.consumer.AcknowledgeType;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.clients.consumer.KafkaShareConsumer;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.apache.kafka.common.serialization.StringSerializer;
import org.junit.jupiter.api.Test;

import java.time.Duration;
import java.util.Collections;
import java.util.HashSet;
import java.util.Properties;
import java.util.Set;
import java.util.UUID;

import static org.junit.jupiter.api.Assertions.*;

public class ShareConsumerCompatTest {
    private static String bootstrap() {
        return System.getProperty("bootstrap", "127.0.0.1:19592");
    }

    @Test
    void officialKafka4xShareConsumerExplicitAcceptReleaseRejectAndConcurrentQueue() throws Exception {
        String topic = "kip932-official-4x-" + UUID.randomUUID().toString().substring(0, 8);
        String groupId = "share-grp-4x-" + UUID.randomUUID().toString().substring(0, 8);

        Properties adminProps = new Properties();
        adminProps.put("bootstrap.servers", bootstrap());
        try (AdminClient admin = AdminClient.create(adminProps)) {
            // Single partition shared concurrently by 2 KafkaShareConsumers!
            admin.createTopics(Collections.singletonList(new NewTopic(topic, 1, (short) 1)))
                    .all().get();
        }

        Properties pProps = new Properties();
        pProps.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrap());
        pProps.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());
        pProps.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());
        try (KafkaProducer<String, String> producer = new KafkaProducer<>(pProps)) {
            for (int i = 0; i < 12; i++) {
                producer.send(new ProducerRecord<>(topic, "q-" + i, "val-" + i)).get();
            }
        }

        Properties scProps = new Properties();
        scProps.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrap());
        scProps.put(ConsumerConfig.GROUP_ID_CONFIG, groupId);
        scProps.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());
        scProps.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());
        scProps.put("share.acknowledgement.mode", "explicit");
        scProps.put(ConsumerConfig.MAX_POLL_RECORDS_CONFIG, "4");

        Set<Long> accepted = new HashSet<>();
        Set<Long> rejected = new HashSet<>();
        boolean releasedOnce = false;

        try (KafkaShareConsumer<String, String> c1 = new KafkaShareConsumer<>(scProps);
             KafkaShareConsumer<String, String> c2 = new KafkaShareConsumer<>(scProps)) {
            c1.subscribe(Collections.singletonList(topic));
            c2.subscribe(Collections.singletonList(topic));

            long deadline = System.currentTimeMillis() + 20_000;
            while (accepted.size() + rejected.size() < 12 && System.currentTimeMillis() < deadline) {
                for (KafkaShareConsumer<String, String> c : new KafkaShareConsumer[]{c1, c2}) {
                    ConsumerRecords<String, String> recs = c.poll(Duration.ofMillis(300));
                    for (ConsumerRecord<String, String> r : recs) {
                        if (r.offset() == 3 && !releasedOnce) {
                            // Release offset 3 once so it gets redelivered!
                            c.acknowledge(r, AcknowledgeType.RELEASE);
                            releasedOnce = true;
                        } else if (r.offset() == 7) {
                            // Reject offset 7 so it gets archived and never redelivered
                            c.acknowledge(r, AcknowledgeType.REJECT);
                            rejected.add(r.offset());
                        } else {
                            c.acknowledge(r, AcknowledgeType.ACCEPT);
                            assertTrue(accepted.add(r.offset()),
                                    "Offset " + r.offset() + " must not be accepted twice!");
                        }
                    }
                    if (!recs.isEmpty()) {
                        c.commitSync(Duration.ofSeconds(5));
                    }
                }
            }
        }

        assertTrue(releasedOnce, "Expected offset 3 to be released once and redelivered");
        assertEquals(Set.of(7L), rejected, "Expected offset 7 to be rejected");
        assertEquals(11, accepted.size(), "Expected remaining 11 records (including redelivered offset 3) accepted");
        assertTrue(accepted.contains(3L), "Released offset 3 must be redelivered and accepted");
        System.out.println("  [OK] Official Kafka 4.1.1 KafkaShareConsumer verified concurrent queue, RELEASE redelivery, REJECT archive & ACCEPT!");
    }
}
