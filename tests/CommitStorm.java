// Load for tests/commit-storm.sh: the OpenMessaging Benchmark Kafka driver's commit pattern. A
// producer sends RATE bytes/s of 1 KiB records while CONSUMERS consumers of one group (classic
// protocol) call commitAsync() after every poll. A monitor reads the group's committed offsets
// every 200 ms and counts any that went backwards.
// Usage: java -cp '/libs/*' CommitStorm.java <bootstrap> <topic> <group> <consumers> <rate> <outdir>
// Runs until <outdir>/stop exists. Commit errors seen while <outdir>/fault exists (a node killed
// on purpose) are counted apart. At the end each consumer commits synchronously and records its
// positions, and the committed offsets must equal them. Prints one "RESULT ..." line.
import java.nio.file.*;
import java.time.Duration;
import java.util.*;
import java.util.concurrent.*;
import java.util.concurrent.atomic.*;
import org.apache.kafka.clients.admin.*;
import org.apache.kafka.clients.consumer.*;
import org.apache.kafka.clients.producer.*;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.serialization.*;

public class CommitStorm {
    static final AtomicLong ok = new AtomicLong(), errors = new AtomicLong(), faultErrors = new AtomicLong(),
        timeouts = new AtomicLong(), backwards = new AtomicLong(), consumed = new AtomicLong();
    static final ConcurrentLinkedQueue<Long> latencies = new ConcurrentLinkedQueue<>();
    static final ConcurrentHashMap<String, AtomicLong> kinds = new ConcurrentHashMap<>();
    static volatile boolean stop;
    static String out;

    static boolean fault() { return Files.exists(Path.of(out, "fault")); }

    public static void main(String[] a) throws Exception {
        String boot = a[0], topic = a[1], group = a[2];
        int consumers = Integer.parseInt(a[3]);
        long rate = Long.parseLong(a[4]);
        out = a[5];
        Thread producer = new Thread(() -> produce(boot, topic, rate));
        producer.start();
        Map<TopicPartition, Long> positions = new ConcurrentHashMap<>();
        CyclicBarrier committed = new CyclicBarrier(consumers);
        List<Thread> threads = new ArrayList<>();
        for (int i = 0; i < consumers; i++) {
            Thread t = new Thread(() -> consume(boot, topic, group, positions, committed));
            t.start();
            threads.add(t);
        }
        Admin admin = Admin.create(Map.of("bootstrap.servers", boot));
        Map<TopicPartition, Long> last = new HashMap<>();
        long started = System.currentTimeMillis(), printed = -1;
        while (!Files.exists(Path.of(out, "stop"))) {
            Thread.sleep(200);
            try {
                var offsets = admin.listConsumerGroupOffsets(group).partitionsToOffsetAndMetadata().get(5, TimeUnit.SECONDS);
                for (var e : offsets.entrySet()) {
                    if (e.getValue() == null) continue;
                    long now = e.getValue().offset();
                    Long before = last.put(e.getKey(), now);
                    if (before != null && now < before) {
                        backwards.incrementAndGet();
                        System.out.println("BACKWARDS " + e.getKey() + " " + before + " -> " + now);
                    }
                }
            } catch (Exception e) {
                // the coordinator moving: read again next time
            }
            long s = (System.currentTimeMillis() - started) / 1000;
            if (s % 10 == 0 && s != printed) {
                System.out.println("t=" + s + "s commits=" + ok.get() + " errors=" + errors.get() + " fault-errors="
                    + faultErrors.get() + " consumed=" + consumed.get());
                printed = s;
            }
        }
        long seconds = (System.currentTimeMillis() - started) / 1000;
        stop = true;
        producer.join();
        for (Thread t : threads) t.join();
        var committedNow = admin.listConsumerGroupOffsets(group).partitionsToOffsetAndMetadata().get(30, TimeUnit.SECONDS);
        int mismatched = 0;
        for (var e : positions.entrySet()) {
            OffsetAndMetadata c = committedNow.get(e.getKey());
            if (c == null || c.offset() != e.getValue()) {
                mismatched++;
                System.out.println("MISMATCH " + e.getKey() + " position " + e.getValue() + " committed " + (c == null ? "none" : c.offset()));
            }
        }
        admin.close();
        List<Long> l = new ArrayList<>(latencies);
        Collections.sort(l);
        long p50 = l.isEmpty() ? -1 : l.get(l.size() / 2), p99 = l.isEmpty() ? -1 : l.get((int) (l.size() * 0.99));
        long max = l.isEmpty() ? -1 : l.get(l.size() - 1);
        System.out.println("ERROR KINDS " + kinds);
        System.out.println("RESULT seconds=" + seconds + " commits=" + ok.get() + " commits_per_s=" + ok.get() / Math.max(1, seconds)
            + " errors=" + errors.get() + " timeouts=" + timeouts.get() + " fault_errors=" + faultErrors.get()
            + " backwards=" + backwards.get() + " partitions=" + positions.size() + " mismatched=" + mismatched
            + " consumed=" + consumed.get() + " p50_ms=" + p50 + " p99_ms=" + p99 + " max_ms=" + max);
    }

    static void produce(String boot, String topic, long rate) {
        Properties p = new Properties();
        p.put("bootstrap.servers", boot);
        p.put("acks", "all");
        p.put("linger.ms", "5");
        p.put("key.serializer", StringSerializer.class.getName());
        p.put("value.serializer", ByteArraySerializer.class.getName());
        byte[] value = new byte[1024];
        long perTick = Math.max(1, rate / 1024 / 100); // records per 10 ms
        try (KafkaProducer<String, byte[]> pr = new KafkaProducer<>(p)) {
            long n = 0, next = System.nanoTime();
            while (!stop) {
                for (int i = 0; i < perTick; i++) pr.send(new ProducerRecord<>(topic, Long.toString(n++), value));
                next += 10_000_000;
                long wait = next - System.nanoTime();
                if (wait > 0) LockSupport_parkNanos(wait);
            }
        }
    }

    static void LockSupport_parkNanos(long n) { java.util.concurrent.locks.LockSupport.parkNanos(n); }

    static void consume(String boot, String topic, String group, Map<TopicPartition, Long> positions, CyclicBarrier committed) {
        Properties p = new Properties();
        p.put("bootstrap.servers", boot);
        p.put("group.id", group);
        p.put("group.protocol", "classic");
        p.put("enable.auto.commit", "false");
        p.put("auto.offset.reset", "earliest");
        p.put("key.deserializer", StringDeserializer.class.getName());
        p.put("value.deserializer", ByteArrayDeserializer.class.getName());
        KafkaConsumer<String, byte[]> c = new KafkaConsumer<>(p);
        c.subscribe(List.of(topic), new ConsumerRebalanceListener() {
            public void onPartitionsRevoked(Collection<TopicPartition> tps) {
                try { c.commitSync(); } catch (Exception e) { System.out.println("commit on revoke: " + e); }
            }
            public void onPartitionsAssigned(Collection<TopicPartition> tps) {}
        });
        while (!stop) {
            ConsumerRecords<String, byte[]> rs = c.poll(Duration.ofMillis(100));
            consumed.addAndGet(rs.count());
            long sent = System.nanoTime();
            boolean inFault = fault();
            c.commitAsync((offsets, e) -> {
                if (e == null) {
                    ok.incrementAndGet();
                    if (!inFault && !fault()) latencies.add((System.nanoTime() - sent) / 1_000_000);
                    return;
                }
                String kind = e.getClass().getSimpleName() + (e.getCause() == null ? "" : "/" + e.getCause().getClass().getSimpleName());
                kinds.computeIfAbsent(kind, k -> new AtomicLong()).incrementAndGet();
                boolean timeout = e instanceof org.apache.kafka.common.errors.TimeoutException
                    || e.getCause() instanceof org.apache.kafka.common.errors.TimeoutException;
                if (timeout) timeouts.incrementAndGet();
                if (inFault || fault()) faultErrors.incrementAndGet(); else errors.incrementAndGet();
                if (errors.get() + faultErrors.get() <= 20) System.out.println("commit failed: " + e);
            });
        }
        // Drain: everything consumed so far committed synchronously, then the positions recorded.
        for (int i = 0; ; i++) {
            try {
                c.commitSync(Duration.ofSeconds(30));
                for (TopicPartition tp : c.assignment()) positions.put(tp, c.position(tp));
                break;
            } catch (Exception e) {
                System.out.println("final commit: " + e);
                if (i == 5) break;
                c.poll(Duration.ofMillis(100));
            }
        }
        try { committed.await(60, TimeUnit.SECONDS); } catch (Exception e) { System.out.println("barrier: " + e); }
        c.close(Duration.ofSeconds(10));
    }
}
