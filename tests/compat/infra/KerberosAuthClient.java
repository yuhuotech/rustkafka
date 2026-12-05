import org.apache.kafka.clients.admin.AdminClient;
import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.errors.TopicAuthorizationException;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.apache.kafka.common.serialization.StringSerializer;

import java.time.Duration;
import java.util.Collections;
import java.util.Properties;
import java.util.concurrent.ExecutionException;

public class KerberosAuthClient {
    public static void main(String[] args) throws Exception {
        String mode = args[0]; // "super" or "denied"
        String bootstrap = args[1];
        String topic = args[2];
        String jaasConfig = args[3];

        Properties base = new Properties();
        base.put("bootstrap.servers", bootstrap);
        base.put("security.protocol", "SASL_PLAINTEXT");
        base.put("sasl.mechanism", "GSSAPI");
        base.put("sasl.kerberos.service.name", "kafka");
        base.put("sasl.jaas.config", jaasConfig);

        if ("super".equals(mode)) {
            try (AdminClient admin = AdminClient.create(base)) {
                admin.createTopics(Collections.singletonList(new NewTopic(topic, 1, (short) 1)))
                        .all().get();
                System.out.println("  [OK] AdminClient created topic via real MIT KDC + Java JGSS: " + topic);
            }

            Properties pProps = new Properties();
            pProps.putAll(base);
            pProps.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());
            pProps.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());
            pProps.put(ProducerConfig.ACKS_CONFIG, "all");
            try (KafkaProducer<String, String> producer = new KafkaProducer<>(pProps)) {
                for (int i = 0; i < 10; i++) {
                    producer.send(new ProducerRecord<>(topic, "krb-k-" + i, "krb-v-" + i)).get();
                }
                System.out.println("  [OK] KafkaProducer sent 10 records via real MIT KDC + Java JGSS");
            }

            Properties cProps = new Properties();
            cProps.putAll(base);
            cProps.put(ConsumerConfig.GROUP_ID_CONFIG, "krb-real-kdc-group");
            cProps.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");
            cProps.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());
            cProps.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());
            int count = 0;
            try (KafkaConsumer<String, String> consumer = new KafkaConsumer<>(cProps)) {
                consumer.subscribe(Collections.singletonList(topic));
                long deadline = System.currentTimeMillis() + 15_000;
                while (count < 10 && System.currentTimeMillis() < deadline) {
                    ConsumerRecords<String, String> recs = consumer.poll(Duration.ofMillis(300));
                    for (ConsumerRecord<String, String> r : recs) {
                        if (!("krb-k-" + count).equals(r.key()) || !("krb-v-" + count).equals(r.value())) {
                            throw new AssertionError("Record mismatch at " + count + ": " + r.key() + "=" + r.value());
                        }
                        count++;
                    }
                }
            }
            if (count != 10) {
                throw new AssertionError("Expected 10 records, got " + count);
            }
            System.out.println("  [OK] KafkaConsumer verified all 10/10 records via real MIT KDC + Java JGSS");
        } else if ("denied".equals(mode)) {
            Properties pProps = new Properties();
            pProps.putAll(base);
            pProps.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());
            pProps.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());
            pProps.put(ProducerConfig.MAX_BLOCK_MS_CONFIG, "5000");
            try (KafkaProducer<String, String> producer = new KafkaProducer<>(pProps)) {
                producer.send(new ProducerRecord<>(topic, "unauth", "should-fail")).get();
                throw new AssertionError("Expected TopicAuthorizationException for non-superuser bob@RUSTKAFKA.LOCAL");
            } catch (ExecutionException e) {
                if (!(e.getCause() instanceof TopicAuthorizationException)) {
                    throw new AssertionError("Expected TopicAuthorizationException, got: " + e.getCause(), e);
                }
                System.out.println("  [OK] Real MIT KDC principal bob@RUSTKAFKA.LOCAL authenticated as User:bob and properly denied by ACL (" + e.getCause().getMessage() + ")");
            }
        }
    }
}
