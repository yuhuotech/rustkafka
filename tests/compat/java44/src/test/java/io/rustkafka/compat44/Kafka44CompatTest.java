package io.rustkafka.compat44;

import org.apache.kafka.clients.admin.*;
import org.apache.kafka.clients.consumer.*;
import org.apache.kafka.clients.producer.*;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.TopicPartitionReplica;
import org.apache.kafka.common.config.ConfigResource;
import org.apache.kafka.common.errors.GroupIdNotFoundException;
import org.apache.kafka.common.errors.UnknownTopicOrPartitionException;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.apache.kafka.common.serialization.StringSerializer;
import org.junit.jupiter.api.*;

import java.time.Duration;
import java.util.*;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;

import static org.junit.jupiter.api.Assertions.*;

@TestMethodOrder(MethodOrderer.OrderAnnotation.class)
public class Kafka44CompatTest {
    private static String bootstrap;
    private static String jbodTargetDir;
    private static Admin admin;

    private static String uniq(String prefix) {
        return prefix + "-" + UUID.randomUUID().toString().substring(0, 8);
    }

    @BeforeAll
    static void setup() {
        bootstrap = System.getProperty("bootstrap",
                System.getenv().getOrDefault("KAFKA_BOOTSTRAP", "127.0.0.1:29098"));
        jbodTargetDir = System.getProperty("jbod.target.dir", "");
        Properties p = new Properties();
        p.put(AdminClientConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrap);
        p.put(AdminClientConfig.REQUEST_TIMEOUT_MS_CONFIG, "15000");
        p.put(AdminClientConfig.DEFAULT_API_TIMEOUT_MS_CONFIG, "15000");
        admin = Admin.create(p);
    }

    @AfterAll
    static void teardown() {
        if (admin != null) {
            admin.close(Duration.ofSeconds(5));
        }
    }

    @Test
    @Order(1)
    void test01ListConfigResourcesV1AndFilter() throws Exception {
        String topic = uniq("k44-cfg");
        admin.createTopics(List.of(new NewTopic(topic, 2, (short) 1)))
                .all().get(15, TimeUnit.SECONDS);

        // Exact Java 4.4.0 call that previously threw UnsupportedVersionException on v0.1.4/v0.1.5
        Collection<ConfigResource> all = admin.listConfigResources().all().get(15, TimeUnit.SECONDS);
        assertFalse(all.isEmpty(), "listConfigResources() must return real cluster resources");
        assertTrue(
                all.stream().anyMatch(r -> r.type() == ConfigResource.Type.TOPIC && r.name().equals(topic)),
                "listConfigResources() must include created topic " + topic + ", got: " + all
        );
        assertTrue(
                all.stream().anyMatch(r -> r.type() == ConfigResource.Type.BROKER),
                "listConfigResources() must include BROKER resources, got: " + all
        );

        // Type-filtered v1 query
        Collection<ConfigResource> topicsOnly = admin
                .listConfigResources(Set.of(ConfigResource.Type.TOPIC), new ListConfigResourcesOptions())
                .all().get(15, TimeUnit.SECONDS);
        assertTrue(topicsOnly.stream().allMatch(r -> r.type() == ConfigResource.Type.TOPIC));
        assertTrue(topicsOnly.stream().anyMatch(r -> r.name().equals(topic)));

        admin.deleteTopics(List.of(topic)).all().get(15, TimeUnit.SECONDS);
    }

    @Test
    @Order(2)
    void test02ProduceV13Kip848ConsumerFetchV18OffsetCommitFetchV10() throws Exception {
        String topic = uniq("k44-data");
        String group = uniq("k44-grp");
        admin.createTopics(List.of(new NewTopic(topic, 3, (short) 1)))
                .all().get(15, TimeUnit.SECONDS);

        Properties pp = new Properties();
        pp.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrap);
        pp.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());
        pp.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());
        pp.put(ProducerConfig.ACKS_CONFIG, "all");
        pp.put(ProducerConfig.ENABLE_IDEMPOTENCE_CONFIG, "true");
        try (KafkaProducer<String, String> prod = new KafkaProducer<>(pp)) {
            for (int i = 0; i < 12; i++) {
                RecordMetadata md = prod.send(new ProducerRecord<>(topic, i % 3, "k-" + i, "v44-" + i))
                        .get(15, TimeUnit.SECONDS);
                assertTrue(md.offset() >= 0);
            }
        }

        // Kafka 4.4.0 default KIP-848 consumer group protocol + Fetch v18 + OffsetCommit v10 (by TopicId!)
        Properties cp = new Properties();
        cp.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrap);
        cp.put(ConsumerConfig.GROUP_ID_CONFIG, group);
        cp.put(ConsumerConfig.GROUP_PROTOCOL_CONFIG, "consumer");
        cp.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");
        cp.put(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, "false");
        cp.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());
        cp.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());

        List<String> got = new ArrayList<>();
        try (KafkaConsumer<String, String> cons = new KafkaConsumer<>(cp)) {
            cons.subscribe(List.of(topic));
            long deadline = System.currentTimeMillis() + 15_000;
            while (got.size() < 12 && System.currentTimeMillis() < deadline) {
                ConsumerRecords<String, String> recs = cons.poll(Duration.ofMillis(200));
                for (ConsumerRecord<String, String> r : recs) {
                    got.add(r.value());
                }
            }
            assertEquals(12, got.size(), "expected all 12 records via Kafka 4.4.0 KIP-848 consumer");
            cons.commitSync(Duration.ofSeconds(10));
        }

        // Verify OffsetFetch v10 via AdminClient returns exact committed offsets
        Map<TopicPartition, OffsetAndMetadata> committed = admin
                .listConsumerGroupOffsets(group)
                .partitionsToOffsetAndMetadata()
                .get(15, TimeUnit.SECONDS);
        assertEquals(3, committed.size());
        long sum = committed.values().stream().mapToLong(OffsetAndMetadata::offset).sum();
        assertEquals(12L, sum);

        // Verify ConsumerGroupDescribe v1 (API 69) and ListGroups (API 16)
        ConsumerGroupDescription cgd = admin.describeConsumerGroups(List.of(group))
                .all().get(15, TimeUnit.SECONDS).get(group);
        assertNotNull(cgd);
        assertEquals(group, cgd.groupId());

        Collection<GroupListing> listedGroups = admin.listGroups().all().get(15, TimeUnit.SECONDS);
        assertTrue(listedGroups.stream().anyMatch(g -> g.groupId().equals(group)));

        admin.deleteConsumerGroups(List.of(group)).all().get(15, TimeUnit.SECONDS);
        admin.deleteTopics(List.of(topic)).all().get(15, TimeUnit.SECONDS);
    }

    @Test
    @Order(3)
    void test03Kip890TransactionsV2EndTxnV5AndListTransactionsV2() throws Exception {
        String topic = uniq("k44-eos");
        String txId = uniq("k44-tx");
        String group = uniq("k44-eos-grp");
        admin.createTopics(List.of(new NewTopic(topic, 1, (short) 1)))
                .all().get(15, TimeUnit.SECONDS);

        Properties pp = new Properties();
        pp.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrap);
        pp.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());
        pp.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());
        pp.put(ProducerConfig.TRANSACTIONAL_ID_CONFIG, txId);
        pp.put(ProducerConfig.ACKS_CONFIG, "all");

        try (KafkaProducer<String, String> prod = new KafkaProducer<>(pp)) {
            prod.initTransactions();

            // Txn 1: commit + sendOffsetsToTransaction (exercises EndTxn v5 epoch bump + TxnOffsetCommit v6!)
            prod.beginTransaction();
            prod.send(new ProducerRecord<>(topic, 0, "k1", "committed-1")).get(15, TimeUnit.SECONDS);
            prod.sendOffsetsToTransaction(
                    Map.of(new TopicPartition(topic, 0), new OffsetAndMetadata(1L)),
                    new ConsumerGroupMetadata(group)
            );
            prod.commitTransaction();

            // Txn 2 (uses bumped epoch from EndTxn v5!): abort
            prod.beginTransaction();
            prod.send(new ProducerRecord<>(topic, 0, "k2", "aborted-2")).get(15, TimeUnit.SECONDS);
            prod.abortTransaction();

            // Txn 3 (uses bumped epoch again!): commit
            prod.beginTransaction();
            prod.send(new ProducerRecord<>(topic, 0, "k3", "committed-3")).get(15, TimeUnit.SECONDS);
            prod.commitTransaction();
        }

        // Verify read_committed sees ONLY committed-1 and committed-3
        Properties cp = new Properties();
        cp.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrap);
        cp.put(ConsumerConfig.ISOLATION_LEVEL_CONFIG, "read_committed");
        cp.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());
        cp.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());
        List<String> vals = new ArrayList<>();
        try (KafkaConsumer<String, String> cons = new KafkaConsumer<>(cp)) {
            TopicPartition tp = new TopicPartition(topic, 0);
            cons.assign(List.of(tp));
            cons.seekToBeginning(List.of(tp));
            long deadline = System.currentTimeMillis() + 10_000;
            while (vals.size() < 2 && System.currentTimeMillis() < deadline) {
                for (ConsumerRecord<String, String> r : cons.poll(Duration.ofMillis(200))) {
                    vals.add(r.value());
                }
            }
        }
        assertEquals(List.of("committed-1", "committed-3"), vals);

        // ListTransactions v2 with transactionalIdPattern filter!
        Collection<TransactionListing> filtered = admin
                .listTransactions(new ListTransactionsOptions().filterOnTransactionalIdPattern("^" + txId + "$"))
                .all().get(15, TimeUnit.SECONDS);
        assertEquals(1, filtered.size());
        assertEquals(txId, filtered.iterator().next().transactionalId());

        admin.deleteTopics(List.of(topic)).all().get(15, TimeUnit.SECONDS);
    }

    @Test
    @Order(4)
    void test04ShareConsumerV2AndShareGroupOffsetsAdminApis() throws Exception {
        String topic = uniq("k44-share");
        String group = uniq("k44-sgrp");
        admin.createTopics(List.of(new NewTopic(topic, 1, (short) 1)))
                .all().get(15, TimeUnit.SECONDS);

        Properties pp = new Properties();
        pp.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrap);
        pp.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());
        pp.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());
        try (KafkaProducer<String, String> prod = new KafkaProducer<>(pp)) {
            for (int i = 0; i < 4; i++) {
                prod.send(new ProducerRecord<>(topic, 0, "sk-" + i, "sv-" + i)).get(15, TimeUnit.SECONDS);
            }
        }

        // 1. Use official Kafka 4.4.0 KafkaShareConsumer (ShareFetch v2 + ShareAcknowledge v2)
        Properties sp = new Properties();
        sp.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrap);
        sp.put(ConsumerConfig.GROUP_ID_CONFIG, group);
        sp.put(ConsumerConfig.SHARE_ACKNOWLEDGEMENT_MODE_CONFIG, "explicit");
        sp.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());
        sp.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());

        List<String> accepted = new ArrayList<>();
        try (KafkaShareConsumer<String, String> sc = new KafkaShareConsumer<>(sp)) {
            sc.subscribe(List.of(topic));
            long deadline = System.currentTimeMillis() + 15_000;
            while (accepted.size() < 4 && System.currentTimeMillis() < deadline) {
                ConsumerRecords<String, String> batch = sc.poll(Duration.ofMillis(300));
                for (ConsumerRecord<String, String> rec : batch) {
                    accepted.add(rec.value());
                    sc.acknowledge(rec, AcknowledgeType.ACCEPT);
                }
                if (!batch.isEmpty()) {
                    sc.commitSync(Duration.ofSeconds(10));
                }
            }
        }
        assertEquals(4, accepted.size(), "KafkaShareConsumer 4.4.0 must receive and ACCEPT all 4 records");

        // 2. DescribeShareGroups (API 77 v1) & ShareGroupOffsets Admin APIs (90, 91, 92)
        ShareGroupDescription sgd = admin.describeShareGroups(List.of(group))
                .all().get(15, TimeUnit.SECONDS).get(group);
        assertNotNull(sgd);
        assertEquals(group, sgd.groupId());

        TopicPartition tp0 = new TopicPartition(topic, 0);
        Map<TopicPartition, SharePartitionOffsetInfo> listed1 = admin
                .listShareGroupOffsets(Map.of(group, new ListShareGroupOffsetsSpec().topicPartitions(List.of(tp0))))
                .partitionsToOffsetInfo(group)
                .get(15, TimeUnit.SECONDS);
        assertEquals(4L, listed1.get(tp0).startOffset(), "startOffset must advance to 4 after 4 ACCEPTs");

        admin.alterShareGroupOffsets(group, Map.of(tp0, 2L)).all().get(15, TimeUnit.SECONDS);
        Map<TopicPartition, SharePartitionOffsetInfo> listed2 = admin
                .listShareGroupOffsets(Map.of(group, new ListShareGroupOffsetsSpec().topicPartitions(List.of(tp0))))
                .partitionsToOffsetInfo(group)
                .get(15, TimeUnit.SECONDS);
        assertEquals(2L, listed2.get(tp0).startOffset());

        admin.deleteShareGroupOffsets(group, Set.of(topic)).all().get(15, TimeUnit.SECONDS);
        admin.deleteTopics(List.of(topic)).all().get(15, TimeUnit.SECONDS);
    }

    @Test
    @Order(5)
    void test05AdminClusterQuorumFeaturesLogDirsAndValidateOnly() throws Exception {
        // DescribeCluster v2 (with includeFencedBrokers)
        DescribeClusterResult dcr = admin.describeCluster(new DescribeClusterOptions().includeFencedBrokers(true));
        assertFalse(dcr.nodes().get(15, TimeUnit.SECONDS).isEmpty());
        assertNotNull(dcr.clusterId().get(15, TimeUnit.SECONDS));

        // DescribeMetadataQuorum (API 55 v2)
        QuorumInfo qi = admin.describeMetadataQuorum().quorumInfo().get(15, TimeUnit.SECONDS);
        assertTrue(qi.leaderEpoch() >= 1);
        assertFalse(qi.voters().isEmpty());

        // UpdateFeatures (API 57 v2) validateOnly=true
        admin.updateFeatures(
                Map.of("metadata.version", new FeatureUpdate((short) 20, FeatureUpdate.UpgradeType.UPGRADE)),
                new UpdateFeaturesOptions().validateOnly(true)
        ).all().get(15, TimeUnit.SECONDS);

        // CreatePartitions validateOnly=true on nonexistent topic must fail with UnknownTopicOrPartitionException
        ExecutionException ex = assertThrows(ExecutionException.class, () ->
                admin.createPartitions(
                        Map.of(uniq("missing"), NewPartitions.increaseTo(3)),
                        new CreatePartitionsOptions().validateOnly(true)
                ).all().get(15, TimeUnit.SECONDS)
        );
        assertInstanceOf(UnknownTopicOrPartitionException.class, ex.getCause());

        // DescribeStreamsGroups (API 89 v0) real wire framing check
        ExecutionException sgEx = assertThrows(ExecutionException.class, () ->
                admin.describeStreamsGroups(List.of(uniq("missing-streams"))).all().get(15, TimeUnit.SECONDS)
        );
        assertInstanceOf(GroupIdNotFoundException.class, sgEx.getCause());

        // DescribeLogDirs v5 & AlterReplicaLogDirs (API 34) with real data persistence across JBOD move
        String topic = uniq("k44-jbod");
        admin.createTopics(List.of(new NewTopic(topic, 1, (short) 1)))
                .all().get(15, TimeUnit.SECONDS);

        Properties pp = new Properties();
        pp.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrap);
        pp.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());
        pp.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());
        try (KafkaProducer<String, String> prod = new KafkaProducer<>(pp)) {
            prod.send(new ProducerRecord<>(topic, 0, "jbod-k0", "before-move")).get(15, TimeUnit.SECONDS);
        }

        int nodeId = dcr.nodes().get(15, TimeUnit.SECONDS).iterator().next().id();
        Map<Integer, Map<String, LogDirDescription>> dirs = admin
                .describeLogDirs(List.of(nodeId))
                .allDescriptions().get(15, TimeUnit.SECONDS);
        assertFalse(dirs.get(nodeId).isEmpty());
        if (!jbodTargetDir.isEmpty()) {
            TopicPartition tp0 = new TopicPartition(topic, 0);
            admin.alterReplicaLogDirs(Map.of(new TopicPartitionReplica(topic, 0, nodeId), jbodTargetDir))
                    .all().get(15, TimeUnit.SECONDS);

            // Confirm partition is now reported under jbodTargetDir and accepts new writes while retaining old data
            Map<Integer, Map<String, LogDirDescription>> afterDirs = admin
                    .describeLogDirs(List.of(nodeId))
                    .allDescriptions().get(15, TimeUnit.SECONDS);
            LogDirDescription targetDesc = afterDirs.get(nodeId).get(jbodTargetDir);
            assertNotNull(targetDesc, "jbodTargetDir must exist in describeLogDirs");
            assertTrue(targetDesc.replicaInfos().containsKey(tp0), "partition must reside in jbodTargetDir after move");

            try (KafkaProducer<String, String> prod = new KafkaProducer<>(pp)) {
                prod.send(new ProducerRecord<>(topic, 0, "jbod-k1", "after-move")).get(15, TimeUnit.SECONDS);
            }
            Properties cp = new Properties();
            cp.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrap);
            cp.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());
            cp.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());
            List<String> readBack = new ArrayList<>();
            try (KafkaConsumer<String, String> cons = new KafkaConsumer<>(cp)) {
                cons.assign(List.of(tp0));
                cons.seekToBeginning(List.of(tp0));
                long deadline = System.currentTimeMillis() + 10_000;
                while (readBack.size() < 2 && System.currentTimeMillis() < deadline) {
                    for (ConsumerRecord<String, String> r : cons.poll(Duration.ofMillis(200))) {
                        readBack.add(r.value());
                    }
                }
            }
            assertEquals(List.of("before-move", "after-move"), readBack);
        }
        admin.deleteTopics(List.of(topic)).all().get(15, TimeUnit.SECONDS);
    }
}
