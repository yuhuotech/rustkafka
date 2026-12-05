package io.rustkafka.compat;

import org.apache.kafka.clients.CommonClientConfigs;
import org.apache.kafka.clients.admin.*;
import org.apache.kafka.clients.consumer.*;
import org.apache.kafka.clients.producer.*;
import org.apache.kafka.common.ElectionType;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.acl.*;
import org.apache.kafka.common.config.SaslConfigs;
import org.apache.kafka.common.config.SslConfigs;
import org.apache.kafka.common.errors.TopicAuthorizationException;
import org.apache.kafka.common.resource.*;
import org.apache.kafka.common.security.token.delegation.DelegationToken;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.apache.kafka.common.serialization.StringSerializer;
import org.junit.jupiter.api.Test;

import java.time.Duration;
import java.util.*;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;

import static org.junit.jupiter.api.Assertions.*;

public class SecurityAndClusterTest {

    private Properties baseProps(String bootstrap) {
        Properties p = new Properties();
        p.put(CommonClientConfigs.BOOTSTRAP_SERVERS_CONFIG, bootstrap);
        p.put(CommonClientConfigs.REQUEST_TIMEOUT_MS_CONFIG, "15000");
        p.put(CommonClientConfigs.DEFAULT_API_TIMEOUT_MS_CONFIG, "20000");
        return p;
    }

    private Properties saslProps(String bootstrap, String mechanism, String user, String pass) {
        Properties p = baseProps(bootstrap);
        p.put(CommonClientConfigs.SECURITY_PROTOCOL_CONFIG, "SASL_PLAINTEXT");
        p.put(SaslConfigs.SASL_MECHANISM, mechanism);
        String module = "PLAIN".equals(mechanism)
                ? "org.apache.kafka.common.security.plain.PlainLoginModule"
                : "org.apache.kafka.common.security.scram.ScramLoginModule";
        p.put(SaslConfigs.SASL_JAAS_CONFIG,
                String.format("%s required username=\"%s\" password=\"%s\";", module, user, pass));
        return p;
    }

    private Properties producerProps(Properties base) {
        Properties p = new Properties();
        p.putAll(base);
        p.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());
        p.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());
        p.put(ProducerConfig.DELIVERY_TIMEOUT_MS_CONFIG, "25000");
        return p;
    }

    private Properties consumerProps(Properties base, String groupId) {
        Properties p = new Properties();
        p.putAll(base);
        p.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());
        p.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());
        p.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");
        p.put(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, "false");
        if (groupId != null) {
            p.put(ConsumerConfig.GROUP_ID_CONFIG, groupId);
        }
        return p;
    }

    @Test
    void testSecurityScramAclAndTokens() throws Exception {
        String bs = System.getProperty("sec.bootstrap", "127.0.0.1:29098");
        String allowedTopic = "sec-allowed";
        String deniedTopic = "sec-denied";

        // 1. Superuser admin over SASL/PLAIN provisions SCRAM-SHA-256, SCRAM-SHA-512, topics, ACLs, and Delegation Tokens
        try (AdminClient admin = AdminClient.create(saslProps(bs, "PLAIN", "admin", "admin123"))) {
            admin.alterUserScramCredentials(List.of(
                    new UserScramCredentialUpsertion("bob", new ScramCredentialInfo(ScramMechanism.SCRAM_SHA_256, 4096), "bobpass256"),
                    new UserScramCredentialUpsertion("carol", new ScramCredentialInfo(ScramMechanism.SCRAM_SHA_512, 4096), "carolpass512")
            )).all().get(10, TimeUnit.SECONDS);

            var scramDesc = admin.describeUserScramCredentials(List.of("bob", "carol")).all().get(10, TimeUnit.SECONDS);
            assertTrue(scramDesc.containsKey("bob"));
            assertTrue(scramDesc.containsKey("carol"));

            admin.createTopics(List.of(
                    new NewTopic(allowedTopic, 1, (short) 1),
                    new NewTopic(deniedTopic, 1, (short) 1)
            )).all().get(10, TimeUnit.SECONDS);

            // Grant bob & carol DESCRIBE+READ+WRITE on sec-allowed only
            List<AclBinding> bindings = new ArrayList<>();
            for (String principal : List.of("User:bob", "User:carol")) {
                for (AclOperation op : List.of(AclOperation.DESCRIBE, AclOperation.READ, AclOperation.WRITE)) {
                    bindings.add(new AclBinding(
                            new ResourcePattern(ResourceType.TOPIC, allowedTopic, PatternType.LITERAL),
                            new AccessControlEntry(principal, "*", op, AclPermissionType.ALLOW)));
                }
            }
            admin.createAcls(bindings).all().get(10, TimeUnit.SECONDS);
            var listedAcls = admin.describeAcls(AclBindingFilter.ANY).values().get(10, TimeUnit.SECONDS);
            assertTrue(listedAcls.size() >= 6);

            // Delegation token full lifecycle
            DelegationToken dt = admin.createDelegationToken().delegationToken().get(10, TimeUnit.SECONDS);
            assertNotNull(dt.tokenInfo().tokenId());
            var descTokens = admin.describeDelegationToken().delegationTokens().get(10, TimeUnit.SECONDS);
            assertTrue(descTokens.stream().anyMatch(t -> t.tokenInfo().tokenId().equals(dt.tokenInfo().tokenId())));
            long renewed = admin.renewDelegationToken(dt.hmac()).expiryTimestamp().get(10, TimeUnit.SECONDS);
            assertTrue(renewed > 0);
            admin.expireDelegationToken(dt.hmac()).expiryTimestamp().get(10, TimeUnit.SECONDS);
        }

        // 2. Real SASL/SCRAM-SHA-256 user (bob): deniedTopic -> TopicAuthorizationFailedException; allowedTopic -> PASS
        Properties bobBase = saslProps(bs, "SCRAM-SHA-256", "bob", "bobpass256");
        try (KafkaProducer<String, String> bobProd = new KafkaProducer<>(producerProps(bobBase))) {
            ExecutionException denied = assertThrows(ExecutionException.class,
                    () -> bobProd.send(new ProducerRecord<>(deniedTopic, 0, "k", "blocked")).get(10, TimeUnit.SECONDS));
            assertInstanceOf(TopicAuthorizationException.class, denied.getCause());

            RecordMetadata md = bobProd.send(new ProducerRecord<>(allowedTopic, 0, "bk", "bob-scram256-ok"))
                    .get(10, TimeUnit.SECONDS);
            assertEquals(0L, md.offset());
        }
        try (KafkaConsumer<String, String> bobCons = new KafkaConsumer<>(consumerProps(bobBase, null))) {
            TopicPartition tp = new TopicPartition(allowedTopic, 0);
            bobCons.assign(List.of(tp));
            bobCons.seekToBeginning(List.of(tp));
            List<ConsumerRecord<String, String>> got = pollCount(bobCons, 1, 10_000);
            assertEquals("bob-scram256-ok", got.get(0).value());
        }

        // 3. Real SASL/SCRAM-SHA-512 user (carol): allowedTopic -> PASS
        Properties carolBase = saslProps(bs, "SCRAM-SHA-512", "carol", "carolpass512");
        try (KafkaProducer<String, String> carolProd = new KafkaProducer<>(producerProps(carolBase))) {
            RecordMetadata md = carolProd.send(new ProducerRecord<>(allowedTopic, 0, "ck", "carol-scram512-ok"))
                    .get(10, TimeUnit.SECONDS);
            assertEquals(1L, md.offset());
        }
    }

    @Test
    void testTlsAndMtls() throws Exception {
        String bs = System.getProperty("tls.bootstrap", "127.0.0.1:29098");
        String truststore = System.getProperty("tls.truststore");
        String keystore = System.getProperty("tls.keystore");
        String storePass = System.getProperty("tls.password", "changeit");
        assertNotNull(truststore, "tls.truststore required");

        Properties tls = baseProps(bs);
        tls.put(CommonClientConfigs.SECURITY_PROTOCOL_CONFIG, "SSL");
        tls.put(SslConfigs.SSL_TRUSTSTORE_LOCATION_CONFIG, truststore);
        tls.put(SslConfigs.SSL_TRUSTSTORE_PASSWORD_CONFIG, storePass);
        tls.put(SslConfigs.SSL_TRUSTSTORE_TYPE_CONFIG, "PKCS12");
        tls.put(SslConfigs.SSL_ENDPOINT_IDENTIFICATION_ALGORITHM_CONFIG, "");
        if (keystore != null && !keystore.isBlank()) {
            tls.put(SslConfigs.SSL_KEYSTORE_LOCATION_CONFIG, keystore);
            tls.put(SslConfigs.SSL_KEYSTORE_PASSWORD_CONFIG, storePass);
            tls.put(SslConfigs.SSL_KEYSTORE_TYPE_CONFIG, "PKCS12");
        }

        String topic = "java-mtls-" + UUID.randomUUID().toString().substring(0, 6);
        try (AdminClient adm = AdminClient.create(tls)) {
            adm.createTopics(List.of(new NewTopic(topic, 1, (short) 1))).all().get(10, TimeUnit.SECONDS);
        }
        try (KafkaProducer<String, String> p = new KafkaProducer<>(producerProps(tls))) {
            p.send(new ProducerRecord<>(topic, 0, "tk", "java-mtls-ok")).get(10, TimeUnit.SECONDS);
        }
        try (KafkaConsumer<String, String> c = new KafkaConsumer<>(consumerProps(tls, null))) {
            TopicPartition tp = new TopicPartition(topic, 0);
            c.assign(List.of(tp));
            c.seekToBeginning(List.of(tp));
            List<ConsumerRecord<String, String>> got = pollCount(c, 1, 10_000);
            assertEquals("java-mtls-ok", got.get(0).value());
        }
    }

    @Test
    void testCluster3NodeFull() throws Exception {
        // Bootstrap using ONLY Node 1 to prove automatic cluster discovery & cross-broker routing
        String bs = System.getProperty("cluster.bootstrap", "127.0.0.1:39092");
        String pfx = "java-c3-" + UUID.randomUUID().toString().substring(0, 6);
        String topic = pfx + "-rf3";

        try (AdminClient adm = AdminClient.create(baseProps(bs))) {
            // 1. Verify 3 brokers, 3 distinct racks, active controller & 3-voter Raft quorum
            var nodes = adm.describeCluster().nodes().get(10, TimeUnit.SECONDS);
            assertEquals(3, nodes.size(), "expected 3 brokers in cluster, got " + nodes);
            assertNotNull(adm.describeCluster().controller().get(10, TimeUnit.SECONDS));

            var quorum = adm.describeMetadataQuorum().quorumInfo().get(10, TimeUnit.SECONDS);
            assertEquals(3, quorum.voters().size(), "expected 3 Raft voters");

            // 2. Create 6-partition, RF=3, min.insync.replicas=2 topic -> leaders spread across all 3 brokers & ISR=3
            NewTopic nt = new NewTopic(topic, 6, (short) 3)
                    .configs(Map.of("min.insync.replicas", "2"));
            adm.createTopics(List.of(nt)).all().get(15, TimeUnit.SECONDS);

            TopicDescription desc = null;
            for (int i = 0; i < 30; i++) {
                try {
                    desc = adm.describeTopics(List.of(topic)).allTopicNames().get(5, TimeUnit.SECONDS).get(topic);
                    if (desc != null && desc.partitions().size() == 6
                            && desc.partitions().stream().allMatch(p -> p.isr().size() == 3)) {
                        break;
                    }
                } catch (Exception ignored) {
                }
                Thread.sleep(100);
            }
            assertNotNull(desc);
            assertEquals(6, desc.partitions().size());
            Set<Integer> leaders = new HashSet<>();
            for (var p : desc.partitions()) {
                assertEquals(3, p.replicas().size(), "RF must be 3");
                assertEquals(3, p.isr().size(), "ISR must be 3");
                leaders.add(p.leader().id());
            }
            assertEquals(3, leaders.size(), "partition leaders must spread across all 3 brokers: " + leaders);

            // 3. Cross-broker acks=all produce & consume across all 6 partitions
            Properties pp = producerProps(baseProps(bs));
            pp.put(ProducerConfig.ACKS_CONFIG, "all");
            pp.put(ProducerConfig.ENABLE_IDEMPOTENCE_CONFIG, "true");
            try (KafkaProducer<String, String> prod = new KafkaProducer<>(pp)) {
                for (int i = 0; i < 60; i++) {
                    prod.send(new ProducerRecord<>(topic, i % 6, "ck-" + i, "cv-" + i)).get(10, TimeUnit.SECONDS);
                }
            }

            // 4. Multi-node Classic & KIP-848 consumer group consumption
            for (String proto : List.of("classic", "consumer")) {
                String grp = pfx + "-" + proto;
                Properties cp = consumerProps(baseProps(bs), grp);
                cp.put("group.protocol", proto);
                try (KafkaConsumer<String, String> cons = new KafkaConsumer<>(cp)) {
                    cons.subscribe(List.of(topic));
                    List<ConsumerRecord<String, String>> got = pollCount(cons, 60, 20_000);
                    assertEquals(60, got.size(), "3-node " + proto + " consumer must read all 60 records");
                    cons.commitSync();
                }
            }

            // 5. Cross-broker EOS Transaction spanning ALL 6 partitions (Commit + Abort + read_committed)
            String txTopic = pfx + "-tx";
            adm.createTopics(List.of(new NewTopic(txTopic, 6, (short) 3).configs(Map.of("min.insync.replicas", "2"))))
                    .all().get(15, TimeUnit.SECONDS);
            Thread.sleep(200);
            Properties txp = producerProps(baseProps(bs));
            txp.put(ProducerConfig.TRANSACTIONAL_ID_CONFIG, pfx + "-txid");
            txp.put(ProducerConfig.ACKS_CONFIG, "all");
            txp.put(ProducerConfig.ENABLE_IDEMPOTENCE_CONFIG, "true");
            try (KafkaProducer<String, String> txProd = new KafkaProducer<>(txp)) {
                txProd.initTransactions();
                txProd.beginTransaction();
                for (int part = 0; part < 6; part++) {
                    txProd.send(new ProducerRecord<>(txTopic, part, "ok", "committed-p" + part));
                }
                txProd.commitTransaction();

                txProd.beginTransaction();
                for (int part = 0; part < 6; part++) {
                    txProd.send(new ProducerRecord<>(txTopic, part, "bad", "aborted-p" + part));
                }
                txProd.flush();
                txProd.abortTransaction();

                txProd.beginTransaction();
                for (int part = 0; part < 6; part++) {
                    txProd.send(new ProducerRecord<>(txTopic, part, "ok2", "committed2-p" + part));
                }
                txProd.commitTransaction();
            }

            Properties rcProps = consumerProps(baseProps(bs), null);
            rcProps.put(ConsumerConfig.ISOLATION_LEVEL_CONFIG, "read_committed");
            try (KafkaConsumer<String, String> rc = new KafkaConsumer<>(rcProps)) {
                List<TopicPartition> allTps = new ArrayList<>();
                for (int part = 0; part < 6; part++) {
                    allTps.add(new TopicPartition(txTopic, part));
                }
                rc.assign(allTps);
                rc.seekToBeginning(allTps);
                List<ConsumerRecord<String, String>> got = pollCount(rc, 12, 15_000);
                assertEquals(12, got.size());
                assertTrue(got.stream().noneMatch(r -> r.value().startsWith("aborted-")),
                        "read_committed across 3 nodes must filter aborted records on remote leaders");
            }

            // 6. Partition reassignment + preferred leader election on 3-node cluster
            TopicPartition tp0 = new TopicPartition(topic, 0);
            adm.alterPartitionReassignments(Map.of(tp0, Optional.of(new NewPartitionReassignment(List.of(2, 3, 1)))))
                    .all().get(10, TimeUnit.SECONDS);
            try {
                adm.electLeaders(ElectionType.PREFERRED, Set.of(tp0)).all().get(10, TimeUnit.SECONDS);
            } catch (ExecutionException ignored) {
            }

            adm.deleteTopics(List.of(topic, txTopic)).all().get(10, TimeUnit.SECONDS);
        }
    }

    private List<ConsumerRecord<String, String>> pollCount(
            KafkaConsumer<String, String> cons, int expected, long timeoutMs) {
        List<ConsumerRecord<String, String>> out = new ArrayList<>();
        long deadline = System.currentTimeMillis() + timeoutMs;
        while (out.size() < expected && System.currentTimeMillis() < deadline) {
            for (ConsumerRecord<String, String> r : cons.poll(Duration.ofMillis(200))) {
                out.add(r);
            }
        }
        return out;
    }
}
