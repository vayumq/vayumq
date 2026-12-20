// SPDX-License-Identifier: AGPL-3.0-only
// Copyright (c) 2026 Cubiconix Technologies Private Limited

// Share-group test client for tests/share-groups.sh (kafka-clients 4.x, run as a .java source).
//   setup   <bootstrap> <topic> <group> <partitions> <rf>  create the topic, group configs
//   produce <bootstrap> <topic> <n>                          keys k0..k<n-1>, acks=all, idempotent
//   consume <bootstrap> <topic> <group> <out file> <crash-after or -1> <ms of work per record>
// Record values: "ok-<i>" is accepted, "reject-<i>" rejected, "poison-<i>" always released.
// The worker writes "<epoch ms> GOT <key> <delivery count>" per record received and, once commitSync
// answers, "ACK <key> <type> ok" or "ACK <key> <type> err <error>" per acknowledgement.
// With crash-after N >= 0 it halts (no ack, no close) after receiving N records.
import java.io.*;
import java.nio.file.*;
import java.time.Duration;
import java.util.*;
import org.apache.kafka.clients.admin.*;
import org.apache.kafka.clients.consumer.*;
import org.apache.kafka.clients.producer.*;
import org.apache.kafka.common.*;
import org.apache.kafka.common.config.ConfigResource;
import org.apache.kafka.common.serialization.*;

public class ShareWorker {
    public static void main(String[] a) throws Exception {
        switch (a[0]) {
            case "setup" -> setup(a[1], a[2], a[3], Integer.parseInt(a[4]), Short.parseShort(a[5]),
                a.length > 6 ? a[6] : "read_uncommitted");
            case "txproduce" -> txproduce(a[1], a[2], Integer.parseInt(a[3]));
            case "produce" -> produce(a[1], a[2], Integer.parseInt(a[3]));
            case "consume" -> consume(a[1], a[2], a[3], a[4], Integer.parseInt(a[5]), Integer.parseInt(a[6]));
            default -> throw new IllegalArgumentException(a[0]);
        }
    }

    static void setup(String boot, String topic, String group, int parts, short rf, String isolation) throws Exception {
        try (Admin admin = Admin.create(Map.of("bootstrap.servers", boot))) {
            for (int i = 0; ; i++) {
                try {
                    admin.createTopics(List.of(new NewTopic(topic, parts, rf))).all().get();
                    break;
                } catch (Exception e) {
                    if (i > 50) throw e;
                    Thread.sleep(500);
                }
            }
            var res = new ConfigResource(ConfigResource.Type.GROUP, group);
            var ops = List.of(
                new AlterConfigOp(new ConfigEntry("share.auto.offset.reset", "earliest"), AlterConfigOp.OpType.SET),
                new AlterConfigOp(new ConfigEntry("share.record.lock.duration.ms", "15000"), AlterConfigOp.OpType.SET),
                new AlterConfigOp(new ConfigEntry("share.isolation.level", isolation), AlterConfigOp.OpType.SET));
            for (int i = 0; ; i++) { // the coordinator may not be elected yet
                try {
                    admin.incrementalAlterConfigs(Map.of(res, ops)).all().get();
                    break;
                } catch (Exception e) {
                    if (i > 60) throw e;
                    Thread.sleep(500);
                }
            }
            var got = admin.describeConfigs(List.of(res)).all().get().get(res);
            System.out.println("group configs: share.auto.offset.reset=" + got.get("share.auto.offset.reset").value()
                + " share.record.lock.duration.ms=" + got.get("share.record.lock.duration.ms").value()
                + " share.isolation.level=" + got.get("share.isolation.level").value());
        }
    }

    static String value(int i) {
        if (i % 50 == 7) return "poison-" + i;
        if (i % 20 == 3) return "reject-" + i;
        return "ok-" + i;
    }

    static void produce(String boot, String topic, int n) throws Exception {
        var p = new Properties();
        p.put("bootstrap.servers", boot);
        p.put("acks", "all");
        p.put("enable.idempotence", "true");
        p.put("delivery.timeout.ms", "120000");
        try (var prod = new KafkaProducer<String, String>(p, new StringSerializer(), new StringSerializer())) {
            List<java.util.concurrent.Future<RecordMetadata>> fs = new ArrayList<>();
            for (int i = 0; i < n; i++) fs.add(prod.send(new ProducerRecord<>(topic, "k" + i, value(i))));
            for (var f : fs) f.get();
        }
        System.out.println("produced " + n);
    }

    // Transactions of 10 records each; every other one is aborted. Values "c-<i>" (committed) or
    // "a-<i>" (aborted), keys k0..k<n-1>; plain (non-transactional) records "ok-<i>" in between.
    static void txproduce(String boot, String topic, int n) throws Exception {
        var p = new Properties();
        p.put("bootstrap.servers", boot);
        p.put("transactional.id", "share-txn-" + topic);
        try (var prod = new KafkaProducer<String, String>(p, new StringSerializer(), new StringSerializer())) {
            prod.initTransactions();
            for (int t = 0; t * 10 < n; t++) {
                boolean abort = t % 2 == 1;
                prod.beginTransaction();
                for (int i = t * 10; i < Math.min(n, t * 10 + 10); i++) {
                    prod.send(new ProducerRecord<>(topic, "k" + i, (abort ? "a-" : "c-") + i));
                }
                if (abort) prod.abortTransaction(); else prod.commitTransaction();
            }
        }
        System.out.println("produced " + n + " in transactions, half aborted");
    }

    static void consume(String boot, String topic, String group, String out, int crashAfter, int delayMs) throws Exception {
        var p = new Properties();
        p.put("bootstrap.servers", boot);
        p.put("group.id", group);
        p.put("share.acknowledgement.mode", "explicit");
        p.put("max.poll.records", "50");
        var file = new PrintWriter(new FileWriter(out, true), true);
        java.util.function.Consumer<String> log = l -> file.println(System.currentTimeMillis() + " " + l);
        int received = 0;
        try (var c = new KafkaShareConsumer<String, String>(p, new StringDeserializer(), new StringDeserializer())) {
            c.subscribe(List.of(topic));
            while (!Files.exists(Path.of(new File(out).getParent(), "stop"))) {
                ConsumerRecords<String, String> recs;
                try {
                    recs = c.poll(Duration.ofMillis(500));
                } catch (Exception e) {
                    log.accept("ERR poll " + e);
                    continue;
                }
                Map<TopicIdPartition, List<String>> pending = new HashMap<>();
                for (var r : recs) {
                    log.accept("GOT " + r.key() + " " + r.deliveryCount().map(String::valueOf).orElse("?"));
                    if (++received == crashAfter) {
                        log.accept("CRASH");
                        Runtime.getRuntime().halt(3);
                    }
                    String v = r.value();
                    var t = v.startsWith("poison") ? AcknowledgeType.RELEASE
                        : v.startsWith("reject") ? AcknowledgeType.REJECT : AcknowledgeType.ACCEPT;
                    if (delayMs > 0) Thread.sleep(delayMs);
                    c.acknowledge(r, t);
                    pending.computeIfAbsent(new TopicIdPartition(Uuid.ZERO_UUID, r.partition(), r.topic()), k -> new ArrayList<>())
                        .add(r.key() + " " + t.name());
                }
                if (pending.isEmpty()) continue;
                Map<TopicIdPartition, Optional<KafkaException>> res;
                try {
                    res = c.commitSync(Duration.ofSeconds(30));
                } catch (Exception e) {
                    for (var l : pending.values()) for (var k : l) log.accept("ACK " + k + " err " + e.getClass().getSimpleName());
                    continue;
                }
                for (var e : pending.entrySet()) {
                    Optional<KafkaException> err = Optional.empty();
                    boolean found = false;
                    for (var r : res.entrySet()) {
                        if (r.getKey().partition() == e.getKey().partition() && r.getKey().topic().equals(e.getKey().topic())) {
                            err = r.getValue();
                            found = true;
                        }
                    }
                    String status = !found ? "err missing" : err.map(x -> "err " + x.getClass().getSimpleName()).orElse("ok");
                    for (var k : e.getValue()) log.accept("ACK " + k + " " + status);
                }
            }
        }
        log.accept("CLOSED");
    }
}
