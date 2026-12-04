// Exactly-once consume-transform-produce driver for tests/transactions.sh (kafka-clients 4.x).
// Usage: java -cp '/libs/*' Eos.java seed <bootstrap> <topic> <n> <rate/s>
//        java -cp '/libs/*' Eos.java transform <bootstrap> <in> <out> <group> <txn-id> <n> <workdir>
//        java -cp '/libs/*' Eos.java verify <bootstrap> <out> <n> read_committed|read_uncommitted
// seed writes values 0..n-1 (idempotent, acks=all). transform copies them to <out> as "v<i>" in
// transactions that also commit the input offsets; every 5th transaction instead writes
// "aborted-<i>" and is aborted on purpose. Any other failure (a killed broker) aborts or, if that
// fails too, restarts the producer, and the input is rewound to the committed offsets. It stops
// once every input is committed and <workdir>/stop exists. verify prints one PASS/FAIL line.
import java.nio.file.*;
import java.time.Duration;
import java.util.*;
import java.util.stream.*;
import org.apache.kafka.clients.consumer.*;
import org.apache.kafka.clients.producer.*;
import org.apache.kafka.common.KafkaException;
import org.apache.kafka.common.PartitionInfo;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.serialization.*;

public class Eos {
    static Properties props(String boot, String... kv) {
        Properties p = new Properties();
        p.put("bootstrap.servers", boot);
        p.put("key.serializer", StringSerializer.class.getName());
        p.put("value.serializer", StringSerializer.class.getName());
        p.put("key.deserializer", StringDeserializer.class.getName());
        p.put("value.deserializer", StringDeserializer.class.getName());
        p.put("request.timeout.ms", "10000");
        p.put("default.api.timeout.ms", "30000");
        p.put("delivery.timeout.ms", "120000");
        p.put("max.block.ms", "60000");
        for (int i = 0; i < kv.length; i += 2) p.put(kv[i], kv[i + 1]);
        return p;
    }

    static List<TopicPartition> partitions(Consumer<?, ?> c, String topic) {
        for (;;) {
            List<PartitionInfo> ps = c.partitionsFor(topic, Duration.ofSeconds(30));
            if (ps != null && !ps.isEmpty()) return ps.stream().map(p -> new TopicPartition(topic, p.partition())).collect(Collectors.toList());
        }
    }

    public static void main(String[] a) throws Exception {
        switch (a[0]) {
            case "seed" -> seed(a[1], a[2], Integer.parseInt(a[3]), Integer.parseInt(a[4]));
            case "transform" -> transform(a[1], a[2], a[3], a[4], a[5], Integer.parseInt(a[6]), Paths.get(a[7]));
            case "verify" -> verify(a[1], a[2], Integer.parseInt(a[3]), a[4]);
            default -> throw new IllegalArgumentException(a[0]);
        }
    }

    static void seed(String boot, String topic, int n, int rate) throws Exception {
        try (var p = new KafkaProducer<String, String>(props(boot, "acks", "all", "enable.idempotence", "true"))) {
            long t0 = System.currentTimeMillis();
            for (int i = 0; i < n; i++) {
                p.send(new ProducerRecord<>(topic, Integer.toString(i), Integer.toString(i)));
                long due = t0 + 1000L * i / rate;
                long wait = due - System.currentTimeMillis();
                if (wait > 0) Thread.sleep(wait);
            }
            p.flush();
        }
        System.out.println("seeded " + n);
    }

    static KafkaProducer<String, String> producer(String boot, String txnId) {
        for (;;) {
            var p = new KafkaProducer<String, String>(props(boot, "transactional.id", txnId, "transaction.timeout.ms", "15000"));
            try {
                p.initTransactions();
                return p;
            } catch (KafkaException e) {
                System.out.println("initTransactions: " + e);
                p.close(Duration.ZERO);
            }
        }
    }

    static void rewind(Consumer<String, String> c) {
        Map<TopicPartition, OffsetAndMetadata> committed = c.committed(c.assignment());
        for (TopicPartition tp : c.assignment()) {
            OffsetAndMetadata o = committed.get(tp);
            if (o == null) c.seekToBeginning(List.of(tp));
            else c.seek(tp, o.offset());
        }
    }

    static void transform(String boot, String in, String out, String group, String txnId, int n, Path work) throws Exception {
        var c = new KafkaConsumer<String, String>(props(boot, "group.id", group, "isolation.level", "read_committed",
                "enable.auto.commit", "false", "auto.offset.reset", "earliest", "max.poll.records", "20"));
        c.assign(partitions(c, in));
        var p = producer(boot, txnId);
        var meta = new ConsumerGroupMetadata(group);
        long commits = 0, aborts = 0, failures = 0, txns = 0, done = 0;
        while (done < n || !Files.exists(work.resolve("stop"))) {
            ConsumerRecords<String, String> recs;
            try {
                recs = c.poll(Duration.ofMillis(200));
            } catch (KafkaException e) {
                System.out.println("poll: " + e);
                continue;
            }
            if (recs.isEmpty()) continue;
            boolean abort = ++txns % 5 == 0;
            try {
                p.beginTransaction();
                for (ConsumerRecord<String, String> r : recs)
                    p.send(new ProducerRecord<>(out, r.key(), (abort ? "aborted-" : "v") + r.value()));
                if (abort) {
                    p.flush();
                    p.abortTransaction();
                    aborts++;
                    rewind(c);
                    continue;
                }
                Map<TopicPartition, OffsetAndMetadata> next = new HashMap<>();
                for (TopicPartition tp : recs.partitions()) next.put(tp, new OffsetAndMetadata(c.position(tp)));
                p.sendOffsetsToTransaction(next, meta);
                p.commitTransaction();
                commits++;
                done = c.committed(c.assignment()).values().stream().filter(Objects::nonNull).mapToLong(OffsetAndMetadata::offset).sum();
            } catch (KafkaException e) {
                failures++;
                System.out.println("transaction failed, rewinding: " + e);
                try {
                    p.abortTransaction();
                } catch (KafkaException e2) {
                    System.out.println("abort failed, new producer: " + e2);
                    p.close(Duration.ZERO);
                    p = producer(boot, txnId);
                }
                try {
                    rewind(c);
                } catch (KafkaException e3) {
                    System.out.println("rewind: " + e3);
                }
            }
            Files.writeString(work.resolve("progress.tmp"), done + " " + commits + " " + aborts + " " + failures + "\n");
            Files.move(work.resolve("progress.tmp"), work.resolve("progress"), StandardCopyOption.REPLACE_EXISTING);
        }
        p.close();
        c.close();
        System.out.println("transform done: inputs=" + done + " commits=" + commits + " aborts=" + aborts + " failures=" + failures);
    }

    static void verify(String boot, String out, int n, String isolation) {
        var c = new KafkaConsumer<String, String>(props(boot, "isolation.level", isolation, "auto.offset.reset", "earliest"));
        var tps = partitions(c, out);
        c.assign(tps);
        c.seekToBeginning(tps);
        Map<TopicPartition, Long> end = c.endOffsets(tps);
        int[] seen = new int[n];
        long aborted = 0, other = 0, total = 0;
        while (tps.stream().anyMatch(tp -> c.position(tp) < end.get(tp))) {
            for (ConsumerRecord<String, String> r : c.poll(Duration.ofMillis(500))) {
                total++;
                if (r.value().startsWith("aborted-")) aborted++;
                else if (r.value().startsWith("v")) seen[Integer.parseInt(r.value().substring(1))]++;
                else other++;
            }
        }
        c.close();
        long missing = IntStream.of(seen).filter(x -> x == 0).count();
        long dups = IntStream.of(seen).filter(x -> x > 1).count();
        boolean ok = isolation.equals("read_committed") ? missing == 0 && dups == 0 && aborted == 0 && other == 0
                                                        : missing == 0 && aborted > 0;
        System.out.println((ok ? "PASS" : "FAIL") + ": " + isolation + " records=" + total + " distinct=" + (n - missing)
                + "/" + n + " missing=" + missing + " duplicated=" + dups + " aborted=" + aborted);
    }
}
