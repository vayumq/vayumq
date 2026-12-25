// Kafka Streams exactly_once_v2 driver for tests/streams-eos.sh (kafka-streams 4.x).
// Usage: java -cp '/libs/*' Streams.java seed <bootstrap> <topic> <n> <rate/s>
//        java -cp '/libs/*' Streams.java run <bootstrap> <in> <out> <application-id> <replication-factor> [classic|streams]
//        java -cp '/libs/*' Streams.java verify <bootstrap> <out> <n> <timeout-s>
// seed writes values 0..n-1 (idempotent, acks=all) under 7 source keys. run re-keys every value v
// to "k<v % 50>" (a repartition topic) and keeps a count and sum per key (a state store with a
// changelog topic), with the record cache off so every input emits one update. verify reads the
// output with read_committed: under exactly-once each key's counts are 1, 2, 3, ... with no repeat
// and no gap, and the last count and sum are those of its inputs. It prints one PASS/FAIL line.
// run's last argument picks the rebalance protocol (group.protocol, default classic; streams is
// KIP-1071, tests/streams-groups.sh).
import java.nio.file.*;
import java.time.Duration;
import java.util.*;
import org.apache.kafka.clients.consumer.*;
import org.apache.kafka.clients.producer.*;
import org.apache.kafka.common.serialization.*;
import org.apache.kafka.streams.*;
import org.apache.kafka.streams.errors.StreamsUncaughtExceptionHandler;
import org.apache.kafka.streams.kstream.*;

public class Streams {
    static final int KEYS = 50;

    public static void main(String[] a) throws Exception {
        switch (a[0]) {
            case "seed" -> seed(a[1], a[2], Integer.parseInt(a[3]), Integer.parseInt(a[4]));
            case "run" -> run(a[1], a[2], a[3], a[4], a[5], a.length > 6 ? a[6] : "classic");
            case "verify" -> System.exit(verify(a[1], a[2], Integer.parseInt(a[3]), Integer.parseInt(a[4])) ? 0 : 1);
            default -> throw new IllegalArgumentException(a[0]);
        }
    }

    static void seed(String boot, String topic, int n, int rate) throws Exception {
        Properties p = new Properties();
        p.put("bootstrap.servers", boot);
        p.put("acks", "all");
        p.put("enable.idempotence", "true");
        p.put("delivery.timeout.ms", "300000");
        try (var prod = new KafkaProducer<>(p, new StringSerializer(), new StringSerializer())) {
            long t0 = System.nanoTime();
            for (int i = 0; i < n; i++) {
                prod.send(new ProducerRecord<>(topic, "s" + (i % 7), Integer.toString(i)), (m, e) -> {
                    if (e != null) {
                        System.out.println("FAIL: seed send: " + e);
                        System.exit(1);
                    }
                });
                long ahead = (long) i * 1_000_000_000L / rate - (System.nanoTime() - t0);
                if (ahead > 0) Thread.sleep(ahead / 1_000_000);
            }
            prod.flush();
        }
        System.out.println("seeded " + n);
    }

    static void run(String boot, String in, String out, String app, String rf, String protocol) throws Exception {
        Properties p = new Properties();
        p.put("group.protocol", protocol);
        p.put(StreamsConfig.APPLICATION_ID_CONFIG, app);
        p.put(StreamsConfig.BOOTSTRAP_SERVERS_CONFIG, boot);
        p.put(StreamsConfig.PROCESSING_GUARANTEE_CONFIG, StreamsConfig.EXACTLY_ONCE_V2);
        p.put(StreamsConfig.REPLICATION_FACTOR_CONFIG, rf);
        p.put(StreamsConfig.STATESTORE_CACHE_MAX_BYTES_CONFIG, "0");
        p.put(StreamsConfig.COMMIT_INTERVAL_MS_CONFIG, "100");
        p.put(StreamsConfig.NUM_STREAM_THREADS_CONFIG, "2");
        // A fresh state dir per process: a restarted instance restores its stores from the changelogs.
        p.put(StreamsConfig.STATE_DIR_CONFIG, Files.createTempDirectory("streams").toString());
        p.put(StreamsConfig.DEFAULT_KEY_SERDE_CLASS_CONFIG, Serdes.StringSerde.class);
        p.put(StreamsConfig.DEFAULT_VALUE_SERDE_CLASS_CONFIG, Serdes.StringSerde.class);
        p.put(StreamsConfig.producerPrefix("request.timeout.ms"), "10000");
        p.put(StreamsConfig.producerPrefix("transaction.timeout.ms"), "20000");

        StreamsBuilder b = new StreamsBuilder();
        b.<String, String>stream(in)
            .groupBy((k, v) -> "k" + (Integer.parseInt(v) % KEYS))
            .aggregate(() -> "0:0", (k, v, agg) -> {
                String[] c = agg.split(":");
                return (Long.parseLong(c[0]) + 1) + ":" + (Long.parseLong(c[1]) + Long.parseLong(v));
            })
            .toStream()
            .to(out);
        KafkaStreams ks = new KafkaStreams(b.build(), p);
        // A broker killed mid-transaction fences or times out a thread: replace it, as production apps do.
        ks.setUncaughtExceptionHandler(e -> {
            System.out.println("thread died, replacing: " + e);
            return StreamsUncaughtExceptionHandler.StreamThreadExceptionResponse.REPLACE_THREAD;
        });
        ks.setStateListener((now, before) -> System.out.println("state " + before + " -> " + now));
        Runtime.getRuntime().addShutdownHook(new Thread(() -> ks.close(Duration.ofSeconds(10))));
        ks.start();
        Thread.sleep(Long.MAX_VALUE);
    }

    static boolean verify(String boot, String out, int n, int timeoutS) {
        Map<String, Long> wantCount = new HashMap<>();
        Map<String, Long> wantSum = new HashMap<>();
        for (int i = 0; i < n; i++) {
            String k = "k" + (i % KEYS);
            wantCount.merge(k, 1L, Long::sum);
            wantSum.merge(k, (long) i, Long::sum);
        }
        Properties p = new Properties();
        p.put("bootstrap.servers", boot);
        p.put("group.id", "streams-verify-" + System.nanoTime());
        p.put("auto.offset.reset", "earliest");
        p.put("enable.auto.commit", "false");
        p.put("isolation.level", "read_committed");
        Map<String, long[]> last = new HashMap<>(); // key -> {count, sum}
        long records = 0;
        try (var c = new KafkaConsumer<>(p, new StringDeserializer(), new StringDeserializer())) {
            c.subscribe(List.of(out));
            long deadline = System.currentTimeMillis() + timeoutS * 1000L;
            while (System.currentTimeMillis() < deadline) {
                for (var r : c.poll(Duration.ofMillis(500))) {
                    records++;
                    String[] v = r.value().split(":");
                    long count = Long.parseLong(v[0]), sum = Long.parseLong(v[1]);
                    long[] prev = last.getOrDefault(r.key(), new long[] {0, 0});
                    if (count != prev[0] + 1) {
                        System.out.println("FAIL: key " + r.key() + " count " + count + " after " + prev[0]
                            + " at " + r.topic() + "-" + r.partition() + "@" + r.offset() + " (duplicate or lost update)");
                        return false;
                    }
                    last.put(r.key(), new long[] {count, sum});
                }
                boolean done = wantCount.entrySet().stream().allMatch(e -> last.containsKey(e.getKey())
                    && last.get(e.getKey())[0] == e.getValue());
                if (done) break;
            }
        }
        for (var e : wantCount.entrySet()) {
            long[] got = last.getOrDefault(e.getKey(), new long[] {0, 0});
            if (got[0] != e.getValue() || got[1] != wantSum.get(e.getKey())) {
                System.out.println("FAIL: key " + e.getKey() + " has count " + got[0] + " sum " + got[1] + ", want "
                    + e.getValue() + " and " + wantSum.get(e.getKey()));
                return false;
            }
        }
        System.out.println("PASS: " + n + " inputs, " + records + " committed updates over " + KEYS
            + " keys: every count 1..n exactly once, final counts and sums exact");
        return true;
    }
}
