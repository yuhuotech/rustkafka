package io.rustkafka.compat;

import org.apache.kafka.clients.admin.*;
import org.apache.kafka.clients.consumer.*;
import org.apache.kafka.clients.producer.*;
import org.apache.kafka.common.ElectionType;
import org.apache.kafka.common.TopicCollection;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.Uuid;
import org.apache.kafka.common.config.ConfigResource;
import org.apache.kafka.common.errors.ElectionNotNeededException;
import org.apache.kafka.common.errors.GroupNotEmptyException;
import org.apache.kafka.common.errors.InvalidPartitionsException;
import org.apache.kafka.common.errors.InvalidTopicException;
import org.apache.kafka.common.errors.ProducerFencedException;
import org.apache.kafka.common.errors.RecordTooLargeException;
import org.apache.kafka.common.errors.TopicExistsException;
import org.apache.kafka.common.errors.UnknownTopicOrPartitionException;
import org.apache.kafka.common.header.Header;
import org.apache.kafka.common.quota.ClientQuotaAlteration;
import org.apache.kafka.common.quota.ClientQuotaEntity;
import org.apache.kafka.common.quota.ClientQuotaFilter;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.apache.kafka.common.serialization.StringSerializer;
import org.junit.jupiter.api.*;

import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.time.Duration;
import java.util.*;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.regex.Pattern;

import static org.junit.jupiter.api.Assertions.*;

@TestMethodOrder(MethodOrderer.MethodName.class)
public class KafkaCompatTest {

    private static String bootstrap;
    private static String targetLabel;
    private static boolean enableKip848;
    private static String runPrefix;
    private static AdminClient admin;

    @BeforeAll
    static void setup() {
        bootstrap = System.getProperty("bootstrap", "127.0.0.1:29092");
        targetLabel = System.getProperty("target.label", "kafka");
        enableKip848 = Boolean.parseBoolean(System.getProperty("enable.kip848", "false"));
        runPrefix = "java-" + UUID.randomUUID().toString().substring(0, 8);
        Properties props = new Properties();
        props.put(AdminClientConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrap);
        props.put(AdminClientConfig.REQUEST_TIMEOUT_MS_CONFIG, "15000");
        props.put(AdminClientConfig.DEFAULT_API_TIMEOUT_MS_CONFIG, "20000");
        admin = AdminClient.create(props);
        System.out.printf("[Java] Running full compatibility suite against %s (%s), kip848=%s%n",
                targetLabel, bootstrap, enableKip848);
    }

    @AfterAll
    static void teardown() {
        if (admin != null) {
            admin.close(Duration.ofSeconds(5));
        }
    }

    private String topic(String suffix) {
        return runPrefix + "-" + suffix;
    }

    private void createTopicAndWait(String name, int partitions, Map<String, String> configs) throws Exception {
        NewTopic nt = new NewTopic(name, partitions, (short) 1);
        if (configs != null && !configs.isEmpty()) {
            nt.configs(configs);
        }
        admin.createTopics(List.of(nt)).all().get(15, TimeUnit.SECONDS);
        for (int i = 0; i < 20; i++) {
            try {
                TopicDescription desc = admin.describeTopics(List.of(name)).allTopicNames().get(5, TimeUnit.SECONDS).get(name);
                if (desc != null && desc.partitions().size() == partitions) {
                    return;
                }
            } catch (Exception ignored) {
            }
            Thread.sleep(100);
        }
    }

    private Properties baseProducerProps() {
        Properties p = new Properties();
        p.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrap);
        p.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());
        p.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());
        p.put(ProducerConfig.REQUEST_TIMEOUT_MS_CONFIG, "15000");
        p.put(ProducerConfig.DELIVERY_TIMEOUT_MS_CONFIG, "30000");
        return p;
    }

    private Properties baseConsumerProps(String groupId) {
        Properties p = new Properties();
        p.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrap);
        p.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());
        p.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());
        p.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");
        p.put(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, "false");
        p.put(ConsumerConfig.SESSION_TIMEOUT_MS_CONFIG, "10000");
        if (groupId != null) {
            p.put(ConsumerConfig.GROUP_ID_CONFIG, groupId);
        }
        return p;
    }

    @Test
    void test01_ClusterMetadataAndLogDirs() throws Exception {
        DescribeClusterResult cluster = admin.describeCluster();
        String clusterId = cluster.clusterId().get(10, TimeUnit.SECONDS);
        assertNotNull(clusterId);
        assertFalse(clusterId.isBlank());
        var nodes = cluster.nodes().get(10, TimeUnit.SECONDS);
        assertFalse(nodes.isEmpty());
        var controller = cluster.controller().get(10, TimeUnit.SECONDS);
        assertNotNull(controller);

        List<Integer> nodeIds = nodes.stream().map(n -> n.id()).toList();
        var logDirs = admin.describeLogDirs(nodeIds).allDescriptions().get(10, TimeUnit.SECONDS);
        assertFalse(logDirs.isEmpty());
    }

    @Test
    void test02_TopicLifecycleCreateListDescribeScaleAndDelete() throws Exception {
        String t = topic("lifecycle");
        createTopicAndWait(t, 3, Map.of("retention.ms", "86400000"));

        ExecutionException dup = assertThrows(ExecutionException.class,
                () -> admin.createTopics(List.of(new NewTopic(t, 3, (short) 1))).all().get(10, TimeUnit.SECONDS));
        assertInstanceOf(TopicExistsException.class, dup.getCause());

        Set<String> listed = admin.listTopics().names().get(10, TimeUnit.SECONDS);
        assertTrue(listed.contains(t));

        TopicDescription desc = admin.describeTopics(List.of(t)).allTopicNames().get(10, TimeUnit.SECONDS).get(t);
        assertEquals(3, desc.partitions().size());
        assertFalse(desc.partitions().get(0).isr().isEmpty());

        admin.createPartitions(Map.of(t, NewPartitions.increaseTo(5))).all().get(10, TimeUnit.SECONDS);
        TopicDescription scaled = null;
        for (int i = 0; i < 30; i++) {
            scaled = admin.describeTopics(List.of(t)).allTopicNames().get(10, TimeUnit.SECONDS).get(t);
            if (scaled.partitions().size() == 5) {
                break;
            }
            Thread.sleep(50);
        }
        assertEquals(5, scaled.partitions().size());

        admin.deleteTopics(List.of(t)).all().get(10, TimeUnit.SECONDS);
        for (int i = 0; i < 20; i++) {
            if (!admin.listTopics().names().get(10, TimeUnit.SECONDS).contains(t)) {
                break;
            }
            Thread.sleep(100);
        }
        assertFalse(admin.listTopics().names().get(10, TimeUnit.SECONDS).contains(t));
    }

    @Test
    void test03_TopicConfigsDescribeAndIncrementalAlter() throws Exception {
        String t = topic("configs");
        createTopicAndWait(t, 1, Map.of());
        ConfigResource res = new ConfigResource(ConfigResource.Type.TOPIC, t);

        admin.incrementalAlterConfigs(Map.of(res, List.of(
                new AlterConfigOp(new ConfigEntry("retention.ms", "3600000"), AlterConfigOp.OpType.SET)
        ))).all().get(10, TimeUnit.SECONDS);

        String actualRet = null;
        for (int i = 0; i < 30; i++) {
            Config cfg = admin.describeConfigs(List.of(res)).all().get(10, TimeUnit.SECONDS).get(res);
            actualRet = cfg.get("retention.ms").value();
            if ("3600000".equals(actualRet)) {
                break;
            }
            Thread.sleep(50);
        }
        assertEquals("3600000", actualRet);

        admin.incrementalAlterConfigs(Map.of(res, List.of(
                new AlterConfigOp(new ConfigEntry("retention.ms", null), AlterConfigOp.OpType.DELETE)
        ))).all().get(10, TimeUnit.SECONDS);

        admin.deleteTopics(List.of(t)).all().get(10, TimeUnit.SECONDS);
    }

    @Test
    void test04_ProduceAllAcksCompressionHeadersAndTombstones() throws Exception {
        String t = topic("codecs");
        createTopicAndWait(t, 2, Map.of());

        List<String> codecs = List.of("none", "gzip", "snappy", "lz4", "zstd");
        int expectedCount = 0;
        long baseTs = System.currentTimeMillis() - 5000;

        for (int i = 0; i < codecs.size(); i++) {
            String codec = codecs.get(i);
            Properties p = baseProducerProps();
            p.put(ProducerConfig.COMPRESSION_TYPE_CONFIG, codec);
            p.put(ProducerConfig.ACKS_CONFIG, i == 0 ? "1" : "all");
            try (KafkaProducer<String, String> prod = new KafkaProducer<>(p)) {
                ProducerRecord<String, String> rec = new ProducerRecord<>(t, 0, baseTs + i * 100L, "k-" + codec, "val-" + codec);
                rec.headers().add("codec", codec.getBytes(StandardCharsets.UTF_8));
                rec.headers().add("seq", String.valueOf(i).getBytes(StandardCharsets.UTF_8));
                RecordMetadata md = prod.send(rec).get(10, TimeUnit.SECONDS);
                assertEquals(0, md.partition());
                assertTrue(md.offset() >= 0);
                expectedCount++;
            }
        }

        Properties p0 = baseProducerProps();
        p0.put(ProducerConfig.ACKS_CONFIG, "0");
        p0.put(ProducerConfig.ENABLE_IDEMPOTENCE_CONFIG, "false");
        try (KafkaProducer<String, String> prod0 = new KafkaProducer<>(p0)) {
            prod0.send(new ProducerRecord<>(t, 1, "fire", "forget")).get(10, TimeUnit.SECONDS);
            prod0.flush();
        }
        try (KafkaProducer<String, String> prod = new KafkaProducer<>(baseProducerProps())) {
            prod.send(new ProducerRecord<>(t, 0, "tombstone-key", null)).get(10, TimeUnit.SECONDS);
            prod.send(new ProducerRecord<>(t, 0, null, "null-key-val")).get(10, TimeUnit.SECONDS);
            expectedCount += 2;
        }

        try (KafkaConsumer<String, String> cons = new KafkaConsumer<>(baseConsumerProps(null))) {
            TopicPartition tp0 = new TopicPartition(t, 0);
            cons.assign(List.of(tp0));
            cons.seekToBeginning(List.of(tp0));
            List<ConsumerRecord<String, String>> got = pollUntilCount(cons, expectedCount, 10_000);
            assertEquals(expectedCount, got.size());

            for (int i = 0; i < codecs.size(); i++) {
                ConsumerRecord<String, String> r = got.get(i);
                assertEquals("k-" + codecs.get(i), r.key());
                assertEquals("val-" + codecs.get(i), r.value());
                Header h = r.headers().lastHeader("codec");
                assertNotNull(h);
                assertEquals(codecs.get(i), new String(h.value(), StandardCharsets.UTF_8));
            }
            assertEquals("tombstone-key", got.get(codecs.size()).key());
            assertNull(got.get(codecs.size()).value());
            assertNull(got.get(codecs.size() + 1).key());
            assertEquals("null-key-val", got.get(codecs.size() + 1).value());
        }

        admin.deleteTopics(List.of(t)).all().get(10, TimeUnit.SECONDS);
    }

    @Test
    void test05_IdempotentProducerAndDescribeProducers() throws Exception {
        String t = topic("idempotent");
        createTopicAndWait(t, 2, Map.of());

        Properties p = baseProducerProps();
        p.put(ProducerConfig.ENABLE_IDEMPOTENCE_CONFIG, "true");
        p.put(ProducerConfig.ACKS_CONFIG, "all");
        try (KafkaProducer<String, String> prod = new KafkaProducer<>(p)) {
            for (int i = 0; i < 20; i++) {
                RecordMetadata md = prod.send(new ProducerRecord<>(t, i % 2, "ik-" + i, "iv-" + i)).get(10, TimeUnit.SECONDS);
                assertEquals(i / 2, md.offset());
            }
        }

        var prodDesc = admin.describeProducers(List.of(new TopicPartition(t, 0))).all().get(10, TimeUnit.SECONDS);
        assertFalse(prodDesc.get(new TopicPartition(t, 0)).activeProducers().isEmpty());

        admin.deleteTopics(List.of(t)).all().get(10, TimeUnit.SECONDS);
    }

    @Test
    void test06_ManualAssignSeekWatermarksAndTimestampLookup() throws Exception {
        String t = topic("seek-ts");
        createTopicAndWait(t, 1, Map.of());
        long t1 = System.currentTimeMillis() - 3000;
        long t2 = t1 + 1000;
        long t3 = t1 + 2000;

        try (KafkaProducer<String, String> prod = new KafkaProducer<>(baseProducerProps())) {
            prod.send(new ProducerRecord<>(t, 0, t1, "k1", "v1")).get(10, TimeUnit.SECONDS);
            prod.send(new ProducerRecord<>(t, 0, t2, "k2", "v2")).get(10, TimeUnit.SECONDS);
            prod.send(new ProducerRecord<>(t, 0, t3, "k3", "v3")).get(10, TimeUnit.SECONDS);
        }

        try (KafkaConsumer<String, String> cons = new KafkaConsumer<>(baseConsumerProps(null))) {
            TopicPartition tp = new TopicPartition(t, 0);
            cons.assign(List.of(tp));
            assertEquals(0L, cons.beginningOffsets(List.of(tp)).get(tp));
            assertEquals(3L, cons.endOffsets(List.of(tp)).get(tp));

            Map<TopicPartition, OffsetAndTimestamp> tsRes = cons.offsetsForTimes(Map.of(tp, t2));
            assertNotNull(tsRes.get(tp));
            assertEquals(1L, tsRes.get(tp).offset());

            cons.seek(tp, 1L);
            List<ConsumerRecord<String, String>> recs = pollUntilCount(cons, 2, 10_000);
            assertEquals(2, recs.size());
            assertEquals("v2", recs.get(0).value());
            assertEquals("v3", recs.get(1).value());

            cons.seekToEnd(List.of(tp));
            assertEquals(3L, cons.position(tp));
        }

        admin.deleteTopics(List.of(t)).all().get(10, TimeUnit.SECONDS);
    }

    @Test
    void test07_ClassicConsumerGroupCommitResumeAndGroupAdmin() throws Exception {
        String t = topic("cg-classic");
        String groupId = runPrefix + "-grp";
        createTopicAndWait(t, 3, Map.of());

        try (KafkaProducer<String, String> prod = new KafkaProducer<>(baseProducerProps())) {
            for (int i = 0; i < 12; i++) {
                prod.send(new ProducerRecord<>(t, i % 3, "gk-" + i, "gv-" + i)).get(10, TimeUnit.SECONDS);
            }
        }

        Properties cp = baseConsumerProps(groupId);
        cp.put("group.protocol", "classic");
        try (KafkaConsumer<String, String> c1 = new KafkaConsumer<>(cp)) {
            c1.subscribe(List.of(t));
            List<ConsumerRecord<String, String>> got = pollUntilCount(c1, 12, 15_000);
            assertEquals(12, got.size());
            c1.commitSync();

            var groups = admin.listConsumerGroups().all().get(10, TimeUnit.SECONDS);
            assertTrue(groups.stream().anyMatch(g -> g.groupId().equals(groupId)));
            var desc = admin.describeConsumerGroups(List.of(groupId)).all().get(10, TimeUnit.SECONDS).get(groupId);
            assertEquals(1, desc.members().size());
        }

        Map<TopicPartition, OffsetAndMetadata> offs =
                admin.listConsumerGroupOffsets(groupId).partitionsToOffsetAndMetadata().get(10, TimeUnit.SECONDS);
        assertEquals(3, offs.size());
        long totalCommitted = offs.values().stream().mapToLong(OffsetAndMetadata::offset).sum();
        assertEquals(12L, totalCommitted);

        try (KafkaProducer<String, String> prod = new KafkaProducer<>(baseProducerProps())) {
            for (int i = 0; i < 3; i++) {
                prod.send(new ProducerRecord<>(t, i, "new-" + i, "nv-" + i)).get(10, TimeUnit.SECONDS);
            }
        }

        try (KafkaConsumer<String, String> c2 = new KafkaConsumer<>(cp)) {
            c2.subscribe(List.of(t));
            List<ConsumerRecord<String, String>> resumed = pollUntilCount(c2, 3, 15_000);
            assertEquals(3, resumed.size());
            assertTrue(resumed.stream().allMatch(r -> r.value().startsWith("nv-")));
            c2.commitSync();
        }

        TopicPartition tp0 = new TopicPartition(t, 0);
        admin.alterConsumerGroupOffsets(groupId, Map.of(tp0, new OffsetAndMetadata(2L))).all().get(10, TimeUnit.SECONDS);
        Map<TopicPartition, OffsetAndMetadata> altered =
                admin.listConsumerGroupOffsets(groupId).partitionsToOffsetAndMetadata().get(10, TimeUnit.SECONDS);
        assertEquals(2L, altered.get(tp0).offset());

        admin.deleteConsumerGroupOffsets(groupId, Set.of(tp0)).all().get(10, TimeUnit.SECONDS);
        admin.deleteConsumerGroups(List.of(groupId)).all().get(10, TimeUnit.SECONDS);
        admin.deleteTopics(List.of(t)).all().get(10, TimeUnit.SECONDS);
    }

    @Test
    void test08_Kip848NextGenConsumerProtocol() throws Exception {
        Assumptions.assumeTrue(enableKip848, "KIP-848 disabled for target " + targetLabel);
        String t = topic("kip848");
        String groupId = runPrefix + "-g848";
        createTopicAndWait(t, 3, Map.of());

        try (KafkaProducer<String, String> prod = new KafkaProducer<>(baseProducerProps())) {
            for (int i = 0; i < 6; i++) {
                prod.send(new ProducerRecord<>(t, i % 3, "k8-" + i, "v8-" + i)).get(10, TimeUnit.SECONDS);
            }
        }

        Properties cp = baseConsumerProps(groupId);
        cp.put("group.protocol", "consumer");
        try (KafkaConsumer<String, String> c = new KafkaConsumer<>(cp)) {
            c.subscribe(List.of(t));
            List<ConsumerRecord<String, String>> got = pollUntilCount(c, 6, 15_000);
            assertEquals(6, got.size());
            c.commitSync();
        }

        admin.deleteTopics(List.of(t)).all().get(10, TimeUnit.SECONDS);
    }

    @Test
    void test09_TransactionsEosCommitAndAbortReadCommitted() throws Exception {
        String t = topic("txn-eos");
        String txnId = runPrefix + "-txn";
        String cgId = runPrefix + "-txn-cg";
        createTopicAndWait(t, 2, Map.of());

        Properties pp = baseProducerProps();
        pp.put(ProducerConfig.TRANSACTIONAL_ID_CONFIG, txnId);
        pp.put(ProducerConfig.ACKS_CONFIG, "all");
        pp.put(ProducerConfig.ENABLE_IDEMPOTENCE_CONFIG, "true");

        try (KafkaProducer<String, String> prod = new KafkaProducer<>(pp)) {
            prod.initTransactions();

            prod.beginTransaction();
            prod.send(new ProducerRecord<>(t, 0, "tx-ok-0", "committed-0"));
            prod.send(new ProducerRecord<>(t, 1, "tx-ok-1", "committed-1"));
            prod.sendOffsetsToTransaction(
                    Map.of(new TopicPartition(t, 0), new OffsetAndMetadata(1L)),
                    new ConsumerGroupMetadata(cgId)
            );
            prod.commitTransaction();

            prod.beginTransaction();
            prod.send(new ProducerRecord<>(t, 0, "tx-bad", "must-not-be-seen"));
            prod.flush();
            prod.abortTransaction();

            prod.beginTransaction();
            prod.send(new ProducerRecord<>(t, 0, "tx-ok-2", "committed-after-abort"));
            prod.commitTransaction();
        }

        Properties cp = baseConsumerProps(null);
        cp.put(ConsumerConfig.ISOLATION_LEVEL_CONFIG, "read_committed");
        try (KafkaConsumer<String, String> cons = new KafkaConsumer<>(cp)) {
            TopicPartition tp0 = new TopicPartition(t, 0);
            cons.assign(List.of(tp0));
            cons.seekToBeginning(List.of(tp0));
            List<ConsumerRecord<String, String>> got = pollUntilCount(cons, 2, 10_000);
            assertEquals(2, got.size());
            assertEquals("committed-0", got.get(0).value());
            assertEquals("committed-after-abort", got.get(1).value());
        }

        Map<TopicPartition, OffsetAndMetadata> txOffs =
                admin.listConsumerGroupOffsets(cgId).partitionsToOffsetAndMetadata().get(10, TimeUnit.SECONDS);
        assertEquals(1L, txOffs.get(new TopicPartition(t, 0)).offset());

        var txns = admin.listTransactions().all().get(10, TimeUnit.SECONDS);
        assertTrue(txns.stream().anyMatch(x -> x.transactionalId().equals(txnId)));
        var txDesc = admin.describeTransactions(List.of(txnId)).all().get(10, TimeUnit.SECONDS).get(txnId);
        assertNotNull(txDesc);
        assertTrue(txDesc.producerId() >= 0);

        admin.deleteTopics(List.of(t)).all().get(10, TimeUnit.SECONDS);
    }

    @Test
    void test10_DeleteRecordsAndClientQuotas() throws Exception {
        String t = topic("del-records");
        createTopicAndWait(t, 1, Map.of());
        TopicPartition tp0 = new TopicPartition(t, 0);

        try (KafkaProducer<String, String> prod = new KafkaProducer<>(baseProducerProps())) {
            for (int i = 0; i < 5; i++) {
                prod.send(new ProducerRecord<>(t, 0, "dk-" + i, "dv-" + i)).get(10, TimeUnit.SECONDS);
            }
        }

        var delRes = admin.deleteRecords(Map.of(tp0, RecordsToDelete.beforeOffset(3L)))
                .lowWatermarks().get(tp0).get(10, TimeUnit.SECONDS);
        assertEquals(3L, delRes.lowWatermark());

        try (KafkaConsumer<String, String> cons = new KafkaConsumer<>(baseConsumerProps(null))) {
            cons.assign(List.of(tp0));
            assertEquals(3L, cons.beginningOffsets(List.of(tp0)).get(tp0));
        }

        ClientQuotaEntity entity = new ClientQuotaEntity(Map.of(ClientQuotaEntity.CLIENT_ID, runPrefix + "-client"));
        admin.alterClientQuotas(List.of(new ClientQuotaAlteration(
                entity, List.of(new ClientQuotaAlteration.Op("producer_byte_rate", 5_000_000.0))
        ))).all().get(10, TimeUnit.SECONDS);

        Map<ClientQuotaEntity, Map<String, Double>> quotas = Map.of();
        for (int i = 0; i < 30; i++) {
            quotas = admin.describeClientQuotas(ClientQuotaFilter.all()).entities().get(10, TimeUnit.SECONDS);
            if (quotas.containsKey(entity)) {
                break;
            }
            Thread.sleep(100);
        }
        assertTrue(quotas.containsKey(entity), "quota entity not found: " + quotas);
        assertEquals(5_000_000.0, quotas.get(entity).get("producer_byte_rate"));

        admin.alterClientQuotas(List.of(new ClientQuotaAlteration(
                entity, List.of(new ClientQuotaAlteration.Op("producer_byte_rate", null))
        ))).all().get(10, TimeUnit.SECONDS);

        admin.deleteTopics(List.of(t)).all().get(10, TimeUnit.SECONDS);
    }

    @Test
    void test11_MultiConsumerLiveRebalanceAndFailover() throws Exception {
        String t = topic("rebal");
        String groupId = runPrefix + "-rebal-grp";
        createTopicAndWait(t, 4, Map.of());

        try (KafkaProducer<String, String> prod = new KafkaProducer<>(baseProducerProps())) {
            for (int i = 0; i < 8; i++) {
                prod.send(new ProducerRecord<>(t, i % 4, "k-" + i, "v-" + i)).get(10, TimeUnit.SECONDS);
            }
        }

        Properties cp = baseConsumerProps(groupId);
        cp.put("group.protocol", "classic");
        cp.put(ConsumerConfig.HEARTBEAT_INTERVAL_MS_CONFIG, "500");
        cp.put(ConsumerConfig.MAX_POLL_INTERVAL_MS_CONFIG, "30000");

        try (KafkaConsumer<String, String> c1 = new KafkaConsumer<>(cp)) {
            c1.subscribe(List.of(t));
            waitForAssignmentCount(c1, 4, 15_000);

            try (KafkaConsumer<String, String> c2 = new KafkaConsumer<>(cp)) {
                c2.subscribe(List.of(t));
                long deadline = System.currentTimeMillis() + 15_000;
                while (System.currentTimeMillis() < deadline) {
                    c1.poll(Duration.ofMillis(100));
                    c2.poll(Duration.ofMillis(100));
                    if (!c1.assignment().isEmpty() && !c2.assignment().isEmpty()
                            && c1.assignment().size() + c2.assignment().size() == 4) {
                        break;
                    }
                }
                assertFalse(c1.assignment().isEmpty(), "c1 should hold partitions after rebalance");
                assertFalse(c2.assignment().isEmpty(), "c2 should hold partitions after rebalance");
                assertEquals(4, c1.assignment().size() + c2.assignment().size());
                Set<TopicPartition> union = new HashSet<>(c1.assignment());
                union.addAll(c2.assignment());
                assertEquals(4, union.size(), "assignments across c1 and c2 must be disjoint");
            }

            waitForAssignmentCount(c1, 4, 15_000);
            assertEquals(4, c1.assignment().size());
        }

        admin.deleteConsumerGroups(List.of(groupId)).all().get(10, TimeUnit.SECONDS);
        admin.deleteTopics(List.of(t)).all().get(10, TimeUnit.SECONDS);
    }

    @Test
    void test12_StaticGroupMembership() throws Exception {
        String t = topic("static-grp");
        String groupId = runPrefix + "-static";
        String instanceId = runPrefix + "-inst-1";
        createTopicAndWait(t, 2, Map.of());

        try (KafkaProducer<String, String> prod = new KafkaProducer<>(baseProducerProps())) {
            prod.send(new ProducerRecord<>(t, 0, "sk0", "sv0")).get(10, TimeUnit.SECONDS);
            prod.send(new ProducerRecord<>(t, 1, "sk1", "sv1")).get(10, TimeUnit.SECONDS);
        }

        Properties cp = baseConsumerProps(groupId);
        cp.put("group.protocol", "classic");
        cp.put(ConsumerConfig.GROUP_INSTANCE_ID_CONFIG, instanceId);

        try (KafkaConsumer<String, String> c1 = new KafkaConsumer<>(cp)) {
            c1.subscribe(List.of(t));
            List<ConsumerRecord<String, String>> got = pollUntilCount(c1, 2, 15_000);
            assertEquals(2, got.size());
            c1.commitSync();
            var desc = admin.describeConsumerGroups(List.of(groupId)).all().get(10, TimeUnit.SECONDS).get(groupId);
            assertEquals(Optional.of(instanceId), desc.members().iterator().next().groupInstanceId());
        }

        try (KafkaProducer<String, String> prod = new KafkaProducer<>(baseProducerProps())) {
            prod.send(new ProducerRecord<>(t, 0, "sk2", "sv2")).get(10, TimeUnit.SECONDS);
        }
        try (KafkaConsumer<String, String> c2 = new KafkaConsumer<>(cp)) {
            c2.subscribe(List.of(t));
            List<ConsumerRecord<String, String>> got = pollUntilCount(c2, 1, 15_000);
            assertEquals(1, got.size());
            assertEquals("sv2", got.get(0).value());
        }

        admin.deleteTopics(List.of(t)).all().get(10, TimeUnit.SECONDS);
    }

    @Test
    void test13_PauseResumeAutoCommitAndLatestReset() throws Exception {
        String t = topic("pause-latest");
        createTopicAndWait(t, 1, Map.of());
        TopicPartition tp0 = new TopicPartition(t, 0);

        try (KafkaProducer<String, String> prod = new KafkaProducer<>(baseProducerProps())) {
            prod.send(new ProducerRecord<>(t, 0, "old", "before-latest")).get(10, TimeUnit.SECONDS);
        }

        Properties cpLatest = baseConsumerProps(runPrefix + "-latest-g");
        cpLatest.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "latest");
        cpLatest.put(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, "true");
        cpLatest.put(ConsumerConfig.AUTO_COMMIT_INTERVAL_MS_CONFIG, "200");
        cpLatest.put("group.protocol", "classic");

        try (KafkaConsumer<String, String> cons = new KafkaConsumer<>(cpLatest)) {
            cons.subscribe(List.of(t));
            waitForAssignmentCount(cons, 1, 15_000);
            assertEquals(1L, cons.position(tp0), "latest reset must advance position to end offset 1");

            cons.pause(List.of(tp0));
            assertTrue(cons.paused().contains(tp0));

            try (KafkaProducer<String, String> prod = new KafkaProducer<>(baseProducerProps())) {
                prod.send(new ProducerRecord<>(t, 0, "new", "after-resume")).get(10, TimeUnit.SECONDS);
            }
            assertEquals(0, cons.poll(Duration.ofMillis(400)).count(), "paused partition must yield 0 records");

            cons.resume(List.of(tp0));
            List<ConsumerRecord<String, String>> got = pollUntilCount(cons, 1, 10_000);
            assertEquals(1, got.size());
            assertEquals("after-resume", got.get(0).value());
        }

        admin.deleteTopics(List.of(t)).all().get(10, TimeUnit.SECONDS);
    }

    @Test
    void test14_RegexPatternTopicSubscription() throws Exception {
        String tA = topic("pat-alpha");
        String tB = topic("pat-beta");
        String tOther = topic("other-ignored");
        createTopicAndWait(tA, 1, Map.of());
        createTopicAndWait(tB, 1, Map.of());
        createTopicAndWait(tOther, 1, Map.of());

        try (KafkaProducer<String, String> prod = new KafkaProducer<>(baseProducerProps())) {
            prod.send(new ProducerRecord<>(tA, "ka", "va")).get(10, TimeUnit.SECONDS);
            prod.send(new ProducerRecord<>(tB, "kb", "vb")).get(10, TimeUnit.SECONDS);
            prod.send(new ProducerRecord<>(tOther, "ko", "vo")).get(10, TimeUnit.SECONDS);
        }

        Properties cp = baseConsumerProps(runPrefix + "-pat-g");
        cp.put("group.protocol", "classic");
        try (KafkaConsumer<String, String> cons = new KafkaConsumer<>(cp)) {
            cons.subscribe(Pattern.compile("^" + Pattern.quote(runPrefix + "-pat-") + ".*"));
            List<ConsumerRecord<String, String>> got = pollUntilCount(cons, 2, 15_000);
            assertEquals(2, got.size());
            Set<String> vals = new HashSet<>();
            for (var r : got) {
                vals.add(r.value());
            }
            assertEquals(Set.of("va", "vb"), vals);
        }

        admin.deleteTopics(List.of(tA, tB, tOther)).all().get(10, TimeUnit.SECONDS);
    }

    @Test
    void test15_AsyncBatchedAndLargePayload512KB() throws Exception {
        String t = topic("large-batch");
        createTopicAndWait(t, 2, Map.of());

        Properties pp = baseProducerProps();
        pp.put(ProducerConfig.LINGER_MS_CONFIG, "10");
        pp.put(ProducerConfig.BATCH_SIZE_CONFIG, "32768");
        pp.put(ProducerConfig.COMPRESSION_TYPE_CONFIG, "lz4");
        CountDownLatch latch = new CountDownLatch(200);
        AtomicInteger callbackErrors = new AtomicInteger(0);
        try (KafkaProducer<String, String> prod = new KafkaProducer<>(pp)) {
            for (int i = 0; i < 200; i++) {
                prod.send(new ProducerRecord<>(t, i % 2, "bk-" + i, "bv-" + i), (md, ex) -> {
                    if (ex != null || md == null) {
                        callbackErrors.incrementAndGet();
                    }
                    latch.countDown();
                });
            }
            assertTrue(latch.await(15, TimeUnit.SECONDS));
            assertEquals(0, callbackErrors.get());
        }

        byte[] large = new byte[512 * 1024];
        new Random(42).nextBytes(large);
        String expectedHex = Base64.getEncoder().encodeToString(MessageDigest.getInstance("SHA-256").digest(large));
        String largeStr = Base64.getEncoder().encodeToString(large);
        Properties lp = baseProducerProps();
        lp.put(ProducerConfig.MAX_REQUEST_SIZE_CONFIG, "2097152");
        try (KafkaProducer<String, String> prod = new KafkaProducer<>(lp)) {
            RecordMetadata md = prod.send(new ProducerRecord<>(t, 0, "big", largeStr)).get(15, TimeUnit.SECONDS);
            assertEquals(100L, md.offset());
        }

        Properties cp = baseConsumerProps(null);
        cp.put(ConsumerConfig.MAX_PARTITION_FETCH_BYTES_CONFIG, "2097152");
        try (KafkaConsumer<String, String> cons = new KafkaConsumer<>(cp)) {
            TopicPartition tp0 = new TopicPartition(t, 0);
            cons.assign(List.of(tp0));
            cons.seek(tp0, 100L);
            List<ConsumerRecord<String, String>> got = pollUntilCount(cons, 1, 10_000);
            assertEquals(1, got.size());
            byte[] decoded = Base64.getDecoder().decode(got.get(0).value());
            String actualHex = Base64.getEncoder().encodeToString(MessageDigest.getInstance("SHA-256").digest(decoded));
            assertEquals(expectedHex, actualHex);
        }

        admin.deleteTopics(List.of(t)).all().get(10, TimeUnit.SECONDS);
    }

    @Test
    void test16_TransactionalZombieFencingAndBoundaryErrors() throws Exception {
        String t = topic("zombie");
        String txnId = runPrefix + "-zombie-txn";
        createTopicAndWait(t, 1, Map.of());

        Properties p1Props = baseProducerProps();
        p1Props.put(ProducerConfig.TRANSACTIONAL_ID_CONFIG, txnId);
        p1Props.put(ProducerConfig.ENABLE_IDEMPOTENCE_CONFIG, "true");
        p1Props.put(ProducerConfig.ACKS_CONFIG, "all");

        try (KafkaProducer<String, String> zombie = new KafkaProducer<>(p1Props)) {
            zombie.initTransactions();
            zombie.beginTransaction();
            zombie.send(new ProducerRecord<>(t, 0, "zk", "zv")).get(10, TimeUnit.SECONDS);

            try (KafkaProducer<String, String> active = new KafkaProducer<>(p1Props)) {
                active.initTransactions();
                active.beginTransaction();
                active.send(new ProducerRecord<>(t, 0, "ak", "av")).get(10, TimeUnit.SECONDS);
                active.commitTransaction();
            }

            assertThrows(ProducerFencedException.class, zombie::commitTransaction);
        }

        ExecutionException badTopic = assertThrows(ExecutionException.class,
                () -> admin.createTopics(List.of(new NewTopic("bad topic!", 1, (short) 1))).all().get(10, TimeUnit.SECONDS));
        assertInstanceOf(InvalidTopicException.class, badTopic.getCause());

        ExecutionException badParts = assertThrows(ExecutionException.class,
                () -> admin.createPartitions(Map.of(t, NewPartitions.increaseTo(1))).all().get(10, TimeUnit.SECONDS));
        assertInstanceOf(InvalidPartitionsException.class, badParts.getCause());

        String activeGrp = runPrefix + "-active-g";
        Properties cp = baseConsumerProps(activeGrp);
        cp.put("group.protocol", "classic");
        try (KafkaConsumer<String, String> cons = new KafkaConsumer<>(cp)) {
            cons.subscribe(List.of(t));
            waitForAssignmentCount(cons, 1, 10_000);
            ExecutionException nonEmpty = assertThrows(ExecutionException.class,
                    () -> admin.deleteConsumerGroups(List.of(activeGrp)).all().get(10, TimeUnit.SECONDS));
            assertInstanceOf(GroupNotEmptyException.class, nonEmpty.getCause());
        }

        var nodes = admin.describeCluster().nodes().get(10, TimeUnit.SECONDS);
        String brokerIdStr = String.valueOf(nodes.iterator().next().id());
        ConfigResource brokerRes = new ConfigResource(ConfigResource.Type.BROKER, brokerIdStr);
        assertNotNull(admin.describeConfigs(List.of(brokerRes)).all().get(10, TimeUnit.SECONDS).get(brokerRes));
        assertNotNull(admin.listPartitionReassignments().reassignments().get(10, TimeUnit.SECONDS));
        try {
            admin.electLeaders(ElectionType.PREFERRED, Set.of(new TopicPartition(t, 0))).all().get(10, TimeUnit.SECONDS);
        } catch (ExecutionException e) {
            assertInstanceOf(ElectionNotNeededException.class, e.getCause(),
                    "electLeaders on already-preferred leader must fail only with ElectionNotNeededException, got: " + e.getCause());
        }

        admin.deleteConsumerGroups(List.of(activeGrp)).all().get(10, TimeUnit.SECONDS);
        admin.deleteTopics(List.of(t)).all().get(10, TimeUnit.SECONDS);
    }

    @Test
    void test17_Kip848MultiConsumerRebalanceAndFailover() throws Exception {
        Assumptions.assumeTrue(enableKip848, "KIP-848 disabled for target " + targetLabel);
        String t = topic("k848-rebal");
        String groupId = runPrefix + "-k848-rebal-g";
        createTopicAndWait(t, 4, Map.of());

        try (KafkaProducer<String, String> prod = new KafkaProducer<>(baseProducerProps())) {
            for (int i = 0; i < 8; i++) {
                prod.send(new ProducerRecord<>(t, i % 4, "k-" + i, "v-" + i)).get(10, TimeUnit.SECONDS);
            }
        }

        Properties cp = baseConsumerProps(groupId);
        cp.put("group.protocol", "consumer");

        try (KafkaConsumer<String, String> c1 = new KafkaConsumer<>(cp)) {
            c1.subscribe(List.of(t));
            waitForAssignmentCount(c1, 4, 15_000);

            try (KafkaConsumer<String, String> c2 = new KafkaConsumer<>(cp)) {
                c2.subscribe(List.of(t));
                long deadline = System.currentTimeMillis() + 20_000;
                while (System.currentTimeMillis() < deadline) {
                    c1.poll(Duration.ofMillis(100));
                    c2.poll(Duration.ofMillis(100));
                    if (!c1.assignment().isEmpty() && !c2.assignment().isEmpty()
                            && c1.assignment().size() + c2.assignment().size() == 4) {
                        break;
                    }
                }
                assertFalse(c1.assignment().isEmpty(), "KIP-848 c1 should hold partitions");
                assertFalse(c2.assignment().isEmpty(), "KIP-848 c2 should hold partitions");
                Set<TopicPartition> union = new HashSet<>(c1.assignment());
                union.addAll(c2.assignment());
                assertEquals(4, union.size(), "KIP-848 assignments must be disjoint across 4 partitions");
            }

            waitForAssignmentCount(c1, 4, 20_000);
            assertEquals(4, c1.assignment().size());
        }

        admin.deleteTopics(List.of(t)).all().get(10, TimeUnit.SECONDS);
    }

    @Test
    void test18_EosReadProcessWriteMultiTopicAndReadUncommitted() throws Exception {
        String src = topic("eos-src");
        String dst1 = topic("eos-dst1");
        String dst2 = topic("eos-dst2");
        String cg = runPrefix + "-eos-cg";
        String txnId = runPrefix + "-eos-rpw";
        createTopicAndWait(src, 1, Map.of());
        createTopicAndWait(dst1, 1, Map.of());
        createTopicAndWait(dst2, 1, Map.of());

        try (KafkaProducer<String, String> seed = new KafkaProducer<>(baseProducerProps())) {
            for (int i = 0; i < 4; i++) {
                seed.send(new ProducerRecord<>(src, 0, "sk-" + i, "sv-" + i)).get(10, TimeUnit.SECONDS);
            }
        }

        Properties pp = baseProducerProps();
        pp.put(ProducerConfig.TRANSACTIONAL_ID_CONFIG, txnId);
        pp.put(ProducerConfig.ENABLE_IDEMPOTENCE_CONFIG, "true");
        pp.put(ProducerConfig.ACKS_CONFIG, "all");

        Properties cpSrc = baseConsumerProps(cg);
        cpSrc.put("group.protocol", "classic");
        cpSrc.put(ConsumerConfig.ISOLATION_LEVEL_CONFIG, "read_committed");

        try (KafkaConsumer<String, String> inCons = new KafkaConsumer<>(cpSrc);
             KafkaProducer<String, String> txProd = new KafkaProducer<>(pp)) {
            txProd.initTransactions();
            inCons.subscribe(List.of(src));
            List<ConsumerRecord<String, String>> input = pollUntilCount(inCons, 4, 15_000);
            assertEquals(4, input.size());

            // Atomic consume-transform-produce across 2 destination topics + offset commit
            txProd.beginTransaction();
            for (var rec : input) {
                txProd.send(new ProducerRecord<>(dst1, 0, rec.key(), "d1:" + rec.value()));
                txProd.send(new ProducerRecord<>(dst2, 0, rec.key(), "d2:" + rec.value()));
            }
            txProd.sendOffsetsToTransaction(
                    Map.of(new TopicPartition(src, 0), new OffsetAndMetadata(4L)),
                    inCons.groupMetadata()
            );
            txProd.commitTransaction();

            // Aborted transaction on dst1 -> visible to read_uncommitted, hidden from read_committed
            txProd.beginTransaction();
            txProd.send(new ProducerRecord<>(dst1, 0, "abort-k", "aborted-only-uncommitted"));
            txProd.flush();
            txProd.abortTransaction();

            txProd.beginTransaction();
            txProd.send(new ProducerRecord<>(dst1, 0, "tail-k", "tail-committed"));
            txProd.commitTransaction();
        }

        // read_uncommitted sees all 6 records (4 committed + 1 aborted + 1 tail)
        Properties cpUn = baseConsumerProps(null);
        cpUn.put(ConsumerConfig.ISOLATION_LEVEL_CONFIG, "read_uncommitted");
        try (KafkaConsumer<String, String> consUn = new KafkaConsumer<>(cpUn)) {
            TopicPartition tp = new TopicPartition(dst1, 0);
            consUn.assign(List.of(tp));
            consUn.seekToBeginning(List.of(tp));
            List<ConsumerRecord<String, String>> got = pollUntilCount(consUn, 6, 10_000);
            assertTrue(got.stream().anyMatch(r -> "aborted-only-uncommitted".equals(r.value())),
                    "read_uncommitted must expose aborted records");
        }

        // read_committed sees ONLY 5 committed records on dst1 and 4 on dst2
        Properties cpRc = baseConsumerProps(null);
        cpRc.put(ConsumerConfig.ISOLATION_LEVEL_CONFIG, "read_committed");
        try (KafkaConsumer<String, String> consRc = new KafkaConsumer<>(cpRc)) {
            TopicPartition tp1 = new TopicPartition(dst1, 0);
            TopicPartition tp2 = new TopicPartition(dst2, 0);
            consRc.assign(List.of(tp1));
            consRc.seekToBeginning(List.of(tp1));
            List<ConsumerRecord<String, String>> got1 = pollUntilCount(consRc, 5, 10_000);
            assertEquals(5, got1.size());
            assertFalse(got1.stream().anyMatch(r -> "aborted-only-uncommitted".equals(r.value())));

            consRc.assign(List.of(tp2));
            consRc.seekToBeginning(List.of(tp2));
            List<ConsumerRecord<String, String>> got2 = pollUntilCount(consRc, 4, 10_000);
            assertEquals(4, got2.size());
        }

        Map<TopicPartition, OffsetAndMetadata> srcOffs =
                admin.listConsumerGroupOffsets(cg).partitionsToOffsetAndMetadata().get(10, TimeUnit.SECONDS);
        assertEquals(4L, srcOffs.get(new TopicPartition(src, 0)).offset());

        admin.deleteConsumerGroups(List.of(cg)).all().get(10, TimeUnit.SECONDS);
        admin.deleteTopics(List.of(src, dst1, dst2)).all().get(10, TimeUnit.SECONDS);
    }

    @Test
    void test19_LongPollingFetchWakeupAndMessageTooLarge() throws Exception {
        String t = topic("longpoll-limit");
        createTopicAndWait(t, 1, Map.of("max.message.bytes", "2048"));
        TopicPartition tp0 = new TopicPartition(t, 0);

        // 1. Oversized message (> 2048 bytes) rejected by broker with RecordTooLargeException
        Properties lp = baseProducerProps();
        lp.put(ProducerConfig.MAX_REQUEST_SIZE_CONFIG, "1048576");
        try (KafkaProducer<String, String> prod = new KafkaProducer<>(lp)) {
            String oversized = "X".repeat(8192);
            ExecutionException ex = assertThrows(ExecutionException.class,
                    () -> prod.send(new ProducerRecord<>(t, 0, "big", oversized)).get(10, TimeUnit.SECONDS));
            assertInstanceOf(RecordTooLargeException.class, ex.getCause());
        }

        // 2. Consumer long-poll (fetch.max.wait.ms=4000) wakes immediately when producer writes
        Properties cp = baseConsumerProps(null);
        cp.put(ConsumerConfig.FETCH_MIN_BYTES_CONFIG, "1");
        cp.put(ConsumerConfig.FETCH_MAX_WAIT_MS_CONFIG, "4000");
        try (KafkaConsumer<String, String> cons = new KafkaConsumer<>(cp)) {
            cons.assign(List.of(tp0));
            cons.seek(tp0, 0L);
            // Warm up metadata before timing long-poll
            cons.poll(Duration.ofMillis(50));

            Thread writer = new Thread(() -> {
                try {
                    Thread.sleep(250);
                    try (KafkaProducer<String, String> p = new KafkaProducer<>(baseProducerProps())) {
                        p.send(new ProducerRecord<>(t, 0, "wk", "wake-now")).get(5, TimeUnit.SECONDS);
                    }
                } catch (Exception ignored) {
                }
            });
            long start = System.currentTimeMillis();
            writer.start();
            List<ConsumerRecord<String, String>> got = pollUntilCount(cons, 1, 5_000);
            long elapsed = System.currentTimeMillis() - start;
            writer.join(5_000);
            assertEquals(1, got.size());
            assertEquals("wake-now", got.get(0).value());
            assertTrue(elapsed < 3_000, "long-poll should wake immediately upon produce, took " + elapsed + "ms");
        }

        admin.deleteTopics(List.of(t)).all().get(10, TimeUnit.SECONDS);
    }

    @Test
    void test20_DescribeTopicByUuidAndRemoveStaticMember() throws Exception {
        String t = topic("uuid-rm");
        String grp = runPrefix + "-rm-static";
        String inst = runPrefix + "-rm-inst";
        createTopicAndWait(t, 2, Map.of());

        // DescribeTopics by TopicId (UUID) per KIP-516
        TopicDescription byName = admin.describeTopics(List.of(t)).allTopicNames().get(10, TimeUnit.SECONDS).get(t);
        Uuid tid = byName.topicId();
        assertNotNull(tid);
        assertNotEquals(Uuid.ZERO_UUID, tid);
        TopicDescription byId = admin.describeTopics(TopicCollection.ofTopicIds(List.of(tid)))
                .allTopicIds().get(10, TimeUnit.SECONDS).get(tid);
        assertEquals(t, byId.name());
        assertEquals(2, byId.partitions().size());

        // Static member closes without LeaveGroup -> remains active until explicit RemoveMembersFromConsumerGroup
        Properties cp = baseConsumerProps(grp);
        cp.put("group.protocol", "classic");
        cp.put(ConsumerConfig.GROUP_INSTANCE_ID_CONFIG, inst);
        cp.put(ConsumerConfig.SESSION_TIMEOUT_MS_CONFIG, "30000");
        try (KafkaConsumer<String, String> c = new KafkaConsumer<>(cp)) {
            c.subscribe(List.of(t));
            waitForAssignmentCount(c, 2, 10_000);
        }

        admin.removeMembersFromConsumerGroup(
                grp,
                new RemoveMembersFromConsumerGroupOptions(Set.of(new MemberToRemove(inst)))
        ).all().get(10, TimeUnit.SECONDS);

        // Now group is empty and deletable immediately
        admin.deleteConsumerGroups(List.of(grp)).all().get(10, TimeUnit.SECONDS);
        admin.deleteTopics(List.of(t)).all().get(10, TimeUnit.SECONDS);
    }

    @Test
    void test21_DuplicateHeadersEmptyVsNullOffsetResetNoneAndUnknownTopic() throws Exception {
        String t = topic("edge-recs");
        createTopicAndWait(t, 1, Map.of());
        TopicPartition tp0 = new TopicPartition(t, 0);

        try (KafkaProducer<String, String> prod = new KafkaProducer<>(baseProducerProps())) {
            ProducerRecord<String, String> dupHdr = new ProducerRecord<>(t, 0, "", "");
            dupHdr.headers().add("trace", "hop1".getBytes(StandardCharsets.UTF_8));
            dupHdr.headers().add("trace", "hop2".getBytes(StandardCharsets.UTF_8));
            prod.send(dupHdr).get(10, TimeUnit.SECONDS);
            prod.send(new ProducerRecord<>(t, 0, null, null)).get(10, TimeUnit.SECONDS);
        }

        try (KafkaConsumer<String, String> cons = new KafkaConsumer<>(baseConsumerProps(null))) {
            cons.assign(List.of(tp0));
            cons.seekToBeginning(List.of(tp0));
            List<ConsumerRecord<String, String>> got = pollUntilCount(cons, 2, 10_000);
            assertEquals(2, got.size());

            // Exact "" vs null distinction
            assertEquals("", got.get(0).key());
            assertEquals("", got.get(0).value());
            List<String> traces = new ArrayList<>();
            for (Header h : got.get(0).headers().headers("trace")) {
                traces.add(new String(h.value(), StandardCharsets.UTF_8));
            }
            assertEquals(List.of("hop1", "hop2"), traces, "duplicate header keys must keep order");

            assertNull(got.get(1).key());
            assertNull(got.get(1).value());
        }

        // auto.offset.reset=none raises NoOffsetForPartitionException on brand new group
        Properties cpNone = baseConsumerProps(runPrefix + "-none-g");
        cpNone.put("group.protocol", "classic");
        cpNone.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "none");
        try (KafkaConsumer<String, String> cons = new KafkaConsumer<>(cpNone)) {
            cons.subscribe(List.of(t));
            assertThrows(NoOffsetForPartitionException.class, () -> {
                long deadline = System.currentTimeMillis() + 10_000;
                while (System.currentTimeMillis() < deadline) {
                    cons.poll(Duration.ofMillis(200));
                }
            });
        }

        // Unknown topic returns UnknownTopicOrPartitionException
        ExecutionException unk = assertThrows(ExecutionException.class,
                () -> admin.describeTopics(List.of(runPrefix + "-does-not-exist"))
                        .allTopicNames().get(10, TimeUnit.SECONDS));
        assertInstanceOf(UnknownTopicOrPartitionException.class, unk.getCause());

        admin.deleteTopics(List.of(t)).all().get(10, TimeUnit.SECONDS);
    }

    @Test
    void test22_KeyHashPartitioningOrderingAndConfigOps() throws Exception {
        String t = topic("key-order");
        createTopicAndWait(t, 4, Map.of());

        List<String> keys = List.of("order-alpha", "order-beta", "order-gamma");
        Map<String, Integer> keyPartition = new HashMap<>();
        try (KafkaProducer<String, String> prod = new KafkaProducer<>(baseProducerProps())) {
            for (int seq = 0; seq < 10; seq++) {
                for (String k : keys) {
                    RecordMetadata md = prod.send(new ProducerRecord<>(t, k, k + "-" + seq))
                            .get(10, TimeUnit.SECONDS);
                    Integer prev = keyPartition.putIfAbsent(k, md.partition());
                    if (prev != null) {
                        assertEquals(prev, md.partition(), "same key must hash to identical partition");
                    }
                }
            }
        }

        try (KafkaConsumer<String, String> cons = new KafkaConsumer<>(baseConsumerProps(null))) {
            List<TopicPartition> tps = List.of(
                    new TopicPartition(t, 0), new TopicPartition(t, 1),
                    new TopicPartition(t, 2), new TopicPartition(t, 3));
            cons.assign(tps);
            cons.seekToBeginning(tps);
            List<ConsumerRecord<String, String>> got = pollUntilCount(cons, 30, 10_000);
            assertEquals(30, got.size());
            Map<String, List<String>> byKey = new HashMap<>();
            for (var r : got) {
                byKey.computeIfAbsent(r.key(), k -> new ArrayList<>()).add(r.value());
            }
            for (String k : keys) {
                List<String> expected = new ArrayList<>();
                for (int seq = 0; seq < 10; seq++) {
                    expected.add(k + "-" + seq);
                }
                assertEquals(expected, byKey.get(k), "per-key FIFO order must be preserved");
            }
        }

        admin.deleteTopics(List.of(t)).all().get(10, TimeUnit.SECONDS);
    }

    private void waitForAssignmentCount(KafkaConsumer<String, String> cons, int expected, long timeoutMs) {
        long deadline = System.currentTimeMillis() + timeoutMs;
        while (cons.assignment().size() != expected && System.currentTimeMillis() < deadline) {
            cons.poll(Duration.ofMillis(100));
        }
        assertEquals(expected, cons.assignment().size(), "timed out waiting for partition assignment");
    }

    private List<ConsumerRecord<String, String>> pollUntilCount(
            KafkaConsumer<String, String> cons, int expected, long timeoutMs) {
        List<ConsumerRecord<String, String>> out = new ArrayList<>();
        long deadline = System.currentTimeMillis() + timeoutMs;
        while (out.size() < expected && System.currentTimeMillis() < deadline) {
            ConsumerRecords<String, String> batch = cons.poll(Duration.ofMillis(250));
            for (ConsumerRecord<String, String> r : batch) {
                out.add(r);
            }
        }
        return out;
    }
}
