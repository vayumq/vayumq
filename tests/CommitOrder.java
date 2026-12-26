// Load for tests/commit-order.sh: one consumer sends commitAsync for one partition with offsets
// 1, 2, 3, ... without waiting (at most WINDOW unanswered), so many commits are in flight on one
// connection. Checks:
//   - an Admin client (another connection) reads the committed offset every 20 ms: it never goes
//     backwards and is never older than a commit acknowledged before the read started;
//   - classic protocol: every 50 bursts the consumer itself calls committed(), which goes on the
//     same connection after the commits sent so far. Once those are acknowledged (their answers
//     come before the fetch's), the fetched offset must include them, as Kafka answers one request
//     per connection at a time;
//   - at the end: with mode "steady" every commit succeeded and the committed offset is the last
//     one sent; with mode "kill" (the coordinator is killed meanwhile) it is at least the last
//     acknowledged one. Then one commitSync must work.
// Usage: java -cp '/libs/*' CommitOrder.java <bootstrap> <topic> <group> <classic|consumer> <steady|kill> <outdir>
// Runs until <outdir>/stop exists. Prints one "RESULT ..." line.
import java.nio.file.*;
import java.time.Duration;
import java.util.*;
import java.util.concurrent.*;
import java.util.concurrent.atomic.*;
import java.util.concurrent.locks.LockSupport;
import org.apache.kafka.clients.admin.*;
import org.apache.kafka.clients.consumer.*;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.serialization.StringDeserializer;

public class CommitOrder {
    static final int WINDOW = 1000, BURST = 100;
    static volatile long acked = -1; // highest offset whose commit succeeded
    static long seen, errors, outOfOrder, lastCallback, sameConnStale, sameConnChecks;
    static final AtomicLong reads = new AtomicLong(), backwards = new AtomicLong(), stale = new AtomicLong();
    static final List<String> problems = Collections.synchronizedList(new ArrayList<>());
    static volatile boolean stop;

    static void problem(String s) {
        if (problems.size() < 20) problems.add(s);
        System.out.println(s);
    }

    public static void main(String[] a) throws Exception {
        String boot = a[0], topic = a[1], group = a[2], protocol = a[3], mode = a[4], out = a[5];
        TopicPartition tp = new TopicPartition(topic, 0);
        Properties p = new Properties();
        p.put("bootstrap.servers", boot);
        p.put("group.id", group);
        p.put("group.protocol", protocol);
        p.put("enable.auto.commit", "false");
        p.put("key.deserializer", StringDeserializer.class.getName());
        p.put("value.deserializer", StringDeserializer.class.getName());
        p.put("request.timeout.ms", "10000");
        Properties ap = new Properties();
        ap.put("bootstrap.servers", boot);
        ap.put("request.timeout.ms", "5000");
        ap.put("default.api.timeout.ms", "5000");

        try (Admin admin = Admin.create(ap); KafkaConsumer<String, String> c = new KafkaConsumer<>(p)) {
            // Wait until the group's coordinator serves commits: on a new cluster __consumer_offsets
            // is created by the first FindCoordinator, and commits sent meanwhile fail (as on Kafka).
            for (int i = 0; ; i++) {
                try {
                    c.commitSync(Map.of(tp, new OffsetAndMetadata(0)), Duration.ofSeconds(10));
                    acked = 0;
                    break;
                } catch (org.apache.kafka.common.errors.RetriableException e) {
                    if (i == 30) throw e;
                    Thread.sleep(1000);
                }
            }
            Thread monitor = new Thread(() -> {
                long prev = -1;
                while (!stop) {
                    long before = acked;
                    try {
                        long v = fetch(admin, group, tp);
                        reads.incrementAndGet();
                        if (v < prev) { backwards.incrementAndGet(); problem("BACKWARDS admin read " + v + " after " + prev); }
                        if (v < before) { stale.incrementAndGet(); problem("STALE admin read " + v + " < acked " + before); }
                        prev = Math.max(prev, v);
                    } catch (Exception e) { // coordinator down or moving
                    }
                    LockSupport.parkNanos(20_000_000);
                }
            });
            monitor.setDaemon(true); // an exception in main must not leave the JVM running
            monitor.start();
            // Assigned but paused, so poll() only runs callbacks and network I/O, never fetches.
            c.assign(List.of(tp));
            c.seek(tp, 0);
            c.pause(List.of(tp));
            long sent = 0, bursts = 0, t0 = System.currentTimeMillis();
            while (!Files.exists(Path.of(out, "stop"))) {
                for (int i = 0; i < BURST && sent - seen < WINDOW; i++) {
                    long o = ++sent;
                    c.commitAsync(Map.of(tp, new OffsetAndMetadata(o)), (offsets, e) -> answered(o, e, mode));
                }
                c.poll(Duration.ZERO);
                if (sent - seen >= WINDOW) c.poll(Duration.ofMillis(5));
                if (protocol.equals("classic") && ++bursts % 50 == 0) {
                    long s0 = sent;
                    try {
                        OffsetAndMetadata m = c.committed(Set.of(tp), Duration.ofSeconds(15)).get(tp);
                        c.poll(Duration.ZERO); // run the callbacks of the commits answered before the fetch
                        long v = m == null ? -1 : m.offset();
                        if (acked >= s0) {
                            sameConnChecks++;
                            if (v < s0) { sameConnStale++; problem("SAMECONN committed() " + v + " after commit " + s0 + " was acknowledged"); }
                        }
                    } catch (Exception e) {
                        if (mode.equals("steady")) problem("committed() failed: " + e);
                    }
                }
                if (bursts % 2000 == 0) System.out.printf("t=%ds sent=%d acked=%d errors=%d reads=%d%n",
                        (System.currentTimeMillis() - t0) / 1000, sent, acked, errors, reads.get());
            }
            long deadline = System.currentTimeMillis() + 60_000;
            while (seen < sent && System.currentTimeMillis() < deadline) c.poll(Duration.ofMillis(50));
            stop = true;
            monitor.join();
            long fin = -1;
            for (int i = 0; i < 60 && fin < 0; i++) {
                try { fin = fetch(admin, group, tp); } catch (Exception e) { Thread.sleep(1000); }
            }
            String stats = String.format("sent=%d acked=%d errors=%d unanswered=%d final=%d admin_reads=%d sameconn_checks=%d",
                    sent, acked, errors, sent - seen, fin, reads.get(), sameConnChecks);
            if (seen < sent) problem("unanswered commits: " + (sent - seen));
            if (mode.equals("steady")) {
                if (errors > 0) problem(errors + " commits failed");
                if (fin != sent) problem("final committed " + fin + " != last sent " + sent);
            } else if (fin < acked || fin > sent) problem("final committed " + fin + " outside [acked " + acked + ", sent " + sent + "]");
            try {
                c.commitSync(Map.of(tp, new OffsetAndMetadata(sent + 1)), Duration.ofSeconds(30));
                if (fetch(admin, group, tp) != sent + 1) problem("commitSync(" + (sent + 1) + ") not read back");
            } catch (Exception e) {
                problem("commitSync after the run failed: " + e);
            }
            System.out.println("RESULT " + (problems.isEmpty() ? "PASS " : "FAIL ") + stats
                    + (problems.isEmpty() ? "" : " first: " + problems.get(0)));
        }
        System.exit(0);
    }

    // Commit callbacks run on the consumer's thread, in the order the answers arrived.
    static void answered(long o, Exception e, String mode) {
        seen++;
        if (e != null) {
            if (mode.equals("steady")) problem("commit " + o + " failed: " + e + ", cause " + e.getCause());
            else if (errors == 0) System.out.println("first failed commit " + o + ": " + e + ", cause " + e.getCause()); // expected around the kill
            errors++;
            return;
        }
        if (o < lastCallback) { outOfOrder++; problem("callback for " + o + " after " + lastCallback); }
        lastCallback = o;
        acked = Math.max(acked, o);
    }

    static long fetch(Admin admin, String group, TopicPartition tp) throws Exception {
        OffsetAndMetadata m = admin.listConsumerGroupOffsets(group).partitionsToOffsetAndMetadata()
                .get(10, TimeUnit.SECONDS).get(tp);
        return m == null ? -1 : m.offset();
    }
}
