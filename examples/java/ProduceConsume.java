// SPDX-License-Identifier: AGPL-3.0-only
// Copyright (c) 2026 Cubiconix Technologies Private Limited
// Produce 3 records to `hello-java` and read them back with the official kafka-clients library.
//   java -cp 'kafka-clients.jar:slf4j-api.jar:...' ProduceConsume.java     (Java 11+ runs a single source file)
//   BOOTSTRAP=host:port to use another broker.
import java.time.Duration;
import java.util.*;
import org.apache.kafka.clients.admin.*;
import org.apache.kafka.clients.consumer.*;
import org.apache.kafka.clients.producer.*;
import org.apache.kafka.common.errors.TopicExistsException;
import org.apache.kafka.common.serialization.*;

public class ProduceConsume {
    public static void main(String[] args) throws Exception {
        String boot = System.getenv().getOrDefault("BOOTSTRAP", "localhost:9092");
        String topic = System.getenv().getOrDefault("TOPIC", "hello-java");
        Properties p = new Properties();
        p.put("bootstrap.servers", boot);

        try (Admin admin = Admin.create(p)) {
            admin.createTopics(List.of(new NewTopic(topic, 3, (short) 1))).all().get();
        } catch (java.util.concurrent.ExecutionException e) {
            if (!(e.getCause() instanceof TopicExistsException)) throw e;
        }

        p.put("acks", "all");
        try (var producer = new KafkaProducer<>(p, new StringSerializer(), new StringSerializer())) {
            for (int i = 0; i < 3; i++) producer.send(new ProducerRecord<>(topic, "k" + i, "hello " + i)).get();
        }
        System.out.println("produced 3 records");

        p.put("group.id", "example-java");
        p.put("auto.offset.reset", "earliest");
        try (var consumer = new KafkaConsumer<>(p, new StringDeserializer(), new StringDeserializer())) {
            consumer.subscribe(List.of(topic));
            int got = 0;
            long deadline = System.currentTimeMillis() + 30_000;
            while (got < 3 && System.currentTimeMillis() < deadline)
                for (var r : consumer.poll(Duration.ofSeconds(1))) {
                    System.out.printf("consumed %s=%s (partition %d, offset %d)%n", r.key(), r.value(), r.partition(), r.offset());
                    got++;
                }
            if (got < 3) throw new IllegalStateException("timed out waiting for records");
        }
    }
}
