// kafka-clients (the jar shipped in apache/kafka) compat client.
// Usage: java -cp '/opt/kafka/libs/*' Compat.java <bootstrap> <topic>
// Prints one "RESULT <scenario> PASS|FAIL <detail>" line per scenario.
import java.time.Duration;
import java.util.*;
import java.util.concurrent.TimeUnit;
import java.util.stream.*;
import org.apache.kafka.clients.admin.*;
import org.apache.kafka.clients.consumer.*;
import org.apache.kafka.clients.producer.*;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.serialization.*;

public class Compat {
    static final int N = 1000;
    static String boot, topic;

    interface Scenario { String run() throws Exception; }

    static void run(String name, Scenario s) {
        try {
            System.out.println("RESULT " + name + " PASS " + s.run());
        } catch (Throwable e) {
            System.out.println(("RESULT " + name + " FAIL " + e).replace('\n', ' '));
        }
    }

    static Properties props(String... kv) {
        Properties p = new Properties();
        p.put("bootstrap.servers", boot);
        p.put("key.serializer", StringSerializer.class.getName());
        p.put("value.serializer", StringSerializer.class.getName());
        p.put("key.deserializer", StringDeserializer.class.getName());
        p.put("value.deserializer", StringDeserializer.class.getName());
        p.put("request.timeout.ms", "15000");
        p.put("default.api.timeout.ms", "30000");
        p.put("delivery.timeout.ms", "30000");
        p.put("max.block.ms", "30000");
        for (int i = 0; i < kv.length; i += 2) p.put(kv[i], kv[i + 1]);
        return p;
    }

    static List<String> expected() {
        return IntStream.range(0, N).mapToObj(i -> "k-" + i + "=v-" + i).sorted().collect(Collectors.toList());
    }

    static void drain(Consumer<String, String> c) {
        List<String> got = new ArrayList<>();
        long deadline = System.currentTimeMillis() + 30_000;
        while (got.size() < N && System.currentTimeMillis() < deadline)
            for (ConsumerRecord<String, String> r : c.poll(Duration.ofSeconds(1))) got.add(r.key() + "=" + r.value());
        Collections.sort(got);
        if (!got.equals(expected())) throw new IllegalStateException("got " + got.size() + "/" + N + " records or content mismatch");
    }

    public static void main(String[] args) throws Exception {
        boot = args[0];
        topic = args[1];
        try (Admin admin = Admin.create(props())) {
            run("a-connect", () -> {
                int n = admin.describeCluster().nodes().get(30, TimeUnit.SECONDS).size();
                if (n == 0) throw new IllegalStateException("no brokers in metadata");
                return n + " broker(s)";
            });
            run("b-create", () -> {
                admin.createTopics(List.of(new NewTopic(topic, 3, (short) 1))).all().get(30, TimeUnit.SECONDS);
                int p = admin.describeTopics(List.of(topic)).allTopicNames().get(30, TimeUnit.SECONDS).get(topic).partitions().size();
                if (p != 3) throw new IllegalStateException("metadata shows " + p + " partitions");
                return "3 partitions";
            });
            run("c-produce", () -> {
                // defaults: enable.idempotence=true, acks=all
                try (Producer<String, String> p = new KafkaProducer<>(props())) {
                    List<java.util.concurrent.Future<RecordMetadata>> fs = new ArrayList<>();
                    for (int i = 0; i < N; i++) fs.add(p.send(new ProducerRecord<>(topic, "k-" + i, "v-" + i)));
                    for (var f : fs) f.get(30, TimeUnit.SECONDS);
                }
                return N + " acked (idempotent)";
            });
            run("d-consume", () -> {
                try (Consumer<String, String> c = new KafkaConsumer<>(props())) {
                    List<TopicPartition> tps = IntStream.range(0, 3).mapToObj(i -> new TopicPartition(topic, i)).collect(Collectors.toList());
                    c.assign(tps);
                    c.seekToBeginning(tps);
                    drain(c);
                }
                return N + " records match";
            });
            run("e-group", () -> {
                String group = topic + "-group";
                try (Consumer<String, String> c = new KafkaConsumer<>(props("group.id", group,
                        "auto.offset.reset", "earliest", "enable.auto.commit", "false"))) {
                    c.subscribe(List.of(topic));
                    drain(c);
                    c.commitSync();
                }
                long sum = admin.listConsumerGroupOffsets(group).partitionsToOffsetAndMetadata().get(30, TimeUnit.SECONDS)
                        .values().stream().mapToLong(OffsetAndMetadata::offset).sum();
                if (sum != N) throw new IllegalStateException("committed offsets sum to " + sum);
                return "committed";
            });
        }
        System.exit(0);
    }
}
