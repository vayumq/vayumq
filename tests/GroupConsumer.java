// Consumer for tests/consumer-protocol.sh: a kafka-clients consumer in a group, protocol chosen by
// GROUP_PROTOCOL (consumer = KIP-848, classic). Commits synchronously after processing each poll.
// Usage: java -cp '/libs/*' GroupConsumer.java <bootstrap> <topic> <group> <name> <outdir>
// Writes <outdir>/<name>.records ("partition offset value" per record) and <outdir>/<name>.events
// ("ASSIGN|REVOKE|LOST <epoch micros> <topic-partition,...>"). Stops when <outdir>/stop-<name> or
// <outdir>/stop-all exists, or on SIGTERM; both close the consumer, which leaves the group.
import java.io.*;
import java.nio.file.*;
import java.time.*;
import java.util.*;
import java.util.stream.*;
import org.apache.kafka.clients.consumer.*;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.errors.WakeupException;
import org.apache.kafka.common.serialization.StringDeserializer;

public class GroupConsumer {
    static PrintWriter events;

    static long micros() {
        Instant n = Instant.now();
        return n.getEpochSecond() * 1_000_000L + n.getNano() / 1000;
    }

    static synchronized void event(String kind, Collection<TopicPartition> tps) {
        String list = tps.stream().map(TopicPartition::toString).sorted().collect(Collectors.joining(","));
        events.println(kind + " " + micros() + " " + list);
        events.flush();
    }

    public static void main(String[] a) throws Exception {
        String boot = a[0], topic = a[1], group = a[2], name = a[3], out = a[4];
        Properties p = new Properties();
        p.put("bootstrap.servers", boot);
        p.put("group.id", group);
        p.put("group.protocol", System.getenv().getOrDefault("GROUP_PROTOCOL", "consumer"));
        if (System.getenv("GROUP_INSTANCE_ID") != null) p.put("group.instance.id", System.getenv("GROUP_INSTANCE_ID"));
        p.put("key.deserializer", StringDeserializer.class.getName());
        p.put("value.deserializer", StringDeserializer.class.getName());
        p.put("enable.auto.commit", "false");
        p.put("auto.offset.reset", "earliest");
        p.put("max.poll.records", "200");
        p.put("request.timeout.ms", "10000");
        p.put("default.api.timeout.ms", "30000");
        p.put("reconnect.backoff.max.ms", "500");
        events = new PrintWriter(new FileWriter(out + "/" + name + ".events", true));
        PrintWriter records = new PrintWriter(new BufferedWriter(new FileWriter(out + "/" + name + ".records", true)));
        KafkaConsumer<String, String> c = new KafkaConsumer<>(p);
        Thread main = Thread.currentThread();
        Runtime.getRuntime().addShutdownHook(new Thread(() -> {
            c.wakeup();
            try { main.join(30000); } catch (InterruptedException e) { }
        }));
        c.subscribe(List.of(topic), new ConsumerRebalanceListener() {
            public void onPartitionsRevoked(Collection<TopicPartition> tps) { if (!tps.isEmpty()) event("REVOKE", tps); }
            public void onPartitionsAssigned(Collection<TopicPartition> tps) { if (!tps.isEmpty()) event("ASSIGN", tps); }
            public void onPartitionsLost(Collection<TopicPartition> tps) { if (!tps.isEmpty()) event("LOST", tps); }
        });
        long n = 0;
        try {
            while (!Files.exists(Path.of(out, "stop-" + name)) && !Files.exists(Path.of(out, "stop-all"))) {
                ConsumerRecords<String, String> rs = c.poll(Duration.ofMillis(500));
                for (ConsumerRecord<String, String> r : rs) {
                    records.println(r.partition() + " " + r.offset() + " " + r.value());
                    n++;
                }
                records.flush();
                if (rs.isEmpty()) continue;
                Thread.sleep(20); // some processing time, so rebalances happen mid-stream
                try {
                    c.commitSync();
                } catch (CommitFailedException | org.apache.kafka.common.errors.RebalanceInProgressException e) {
                    System.out.println(name + ": commit failed (" + e.getClass().getSimpleName() + "), records will be redelivered");
                }
            }
        } catch (WakeupException e) {
            // SIGTERM
        } finally {
            records.flush();
            c.close(Duration.ofSeconds(20));
            event("CLOSED", List.of());
            System.out.println(name + ": consumed " + n + " records, closed");
        }
    }
}
