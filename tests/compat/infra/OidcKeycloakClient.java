import org.apache.kafka.clients.admin.AdminClient;
import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.errors.SaslAuthenticationException;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.apache.kafka.common.serialization.StringSerializer;

import java.time.Duration;
import java.util.Collections;
import java.util.Properties;
import java.util.concurrent.ExecutionException;

public class OidcKeycloakClient {
    public static void main(String[] args) throws Exception {
        String mode = args[0]; // "valid" or "wrong_aud"
        String bootstrap = args[1];
        String tokenUrl = args[2];
        String clientId = args[3];
        String clientSecret = args[4];
        String topic = args[5];

        Properties base = new Properties();
        base.put("bootstrap.servers", bootstrap);
        base.put("security.protocol", "SASL_PLAINTEXT");
        base.put("sasl.mechanism", "OAUTHBEARER");
        base.put("sasl.login.callback.handler.class",
                "org.apache.kafka.common.security.oauthbearer.OAuthBearerLoginCallbackHandler");
        base.put("sasl.oauthbearer.token.endpoint.url", tokenUrl);
        base.put("sasl.jaas.config",
                "org.apache.kafka.common.security.oauthbearer.OAuthBearerLoginModule required "
                        + "clientId=\"" + clientId + "\" "
                        + "clientSecret=\"" + clientSecret + "\";");

        if ("valid".equals(mode)) {
            try (AdminClient admin = AdminClient.create(base)) {
                admin.createTopics(Collections.singletonList(new NewTopic(topic, 1, (short) 1)))
                        .all().get();
                System.out.println("  [OK] AdminClient authenticated via real Keycloak OIDC RS256 JWKS and created topic: " + topic);
            }

            Properties pProps = new Properties();
            pProps.putAll(base);
            pProps.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());
            pProps.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());
            pProps.put(ProducerConfig.ACKS_CONFIG, "all");
            try (KafkaProducer<String, String> producer = new KafkaProducer<>(pProps)) {
                for (int i = 0; i < 10; i++) {
                    producer.send(new ProducerRecord<>(topic, "oidc-k-" + i, "oidc-v-" + i)).get();
                }
                System.out.println("  [OK] KafkaProducer sent 10 records via real Keycloak OIDC OAUTHBEARER");
            }

            Properties cProps = new Properties();
            cProps.putAll(base);
            cProps.put(ConsumerConfig.GROUP_ID_CONFIG, "oidc-keycloak-group");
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
                        if (!("oidc-k-" + count).equals(r.key()) || !("oidc-v-" + count).equals(r.value())) {
                            throw new AssertionError("Record mismatch at " + count);
                        }
                        count++;
                    }
                }
            }
            if (count != 10) {
                throw new AssertionError("Expected 10 records, got " + count);
            }
            System.out.println("  [OK] KafkaConsumer verified all 10/10 records via real Keycloak OIDC OAUTHBEARER");
        } else if ("wrong_aud".equals(mode)) {
            Properties pProps = new Properties();
            pProps.putAll(base);
            pProps.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());
            pProps.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());
            pProps.put(ProducerConfig.MAX_BLOCK_MS_CONFIG, "5000");
            try (KafkaProducer<String, String> producer = new KafkaProducer<>(pProps)) {
                producer.send(new ProducerRecord<>(topic, "bad", "should-reject")).get();
                throw new AssertionError("Expected SaslAuthenticationException for wrong-audience OIDC client");
            } catch (ExecutionException e) {
                if (!(e.getCause() instanceof SaslAuthenticationException)) {
                    throw new AssertionError("Expected SaslAuthenticationException, got: " + e.getCause(), e);
                }
                System.out.println("  [OK] Wrong-audience Keycloak OIDC token properly rejected (" + e.getCause().getMessage() + ")");
            }
        }
    }
}
