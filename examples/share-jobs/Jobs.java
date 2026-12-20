// SPDX-License-Identifier: AGPL-3.0-only
// Copyright (c) 2026 Cubiconix Technologies Private Limited

// A delayed job queue with retries from a scheduled topic and a share group (single node).
// Jobs are sent to `vayu.schedule` to run 3 s from now; VayuMQ appends them to `jobs` when due.
// Two workers in the share group `workers` take jobs one by one: a job that fails is released and
// delivered again, a job that can never work is rejected, a job that keeps failing stops after
// share.delivery.count.limit (5) deliveries.
//
//   java -cp "$KAFKA_HOME/libs/*" examples/share-jobs/Jobs.java     (kafka-clients 4.1+; BOOTSTRAP=host:port)
import java.time.Duration;
import java.util.*;
import java.util.concurrent.atomic.AtomicInteger;
import org.apache.kafka.clients.admin.*;
import org.apache.kafka.clients.consumer.*;
import org.apache.kafka.clients.producer.*;
import org.apache.kafka.common.config.ConfigResource;
import org.apache.kafka.common.errors.TopicExistsException;
import org.apache.kafka.common.serialization.*;

public class Jobs {
    static final String BOOT = System.getenv().getOrDefault("BOOTSTRAP", "localhost:9092");

    public static void main(String[] args) throws Exception {
        try (Admin admin = Admin.create(Map.of("bootstrap.servers", BOOT))) {
            try {
                admin.createTopics(List.of(new NewTopic("jobs", 2, (short) 1))).all().get();
            } catch (Exception e) {
                if (!(e.getCause() instanceof TopicExistsException)) throw e;
            }
            // Start at the beginning of `jobs` when the group is new (the default is the end).
            var group = new ConfigResource(ConfigResource.Type.GROUP, "workers");
            var op = new AlterConfigOp(new ConfigEntry("share.auto.offset.reset", "earliest"), AlterConfigOp.OpType.SET);
            admin.incrementalAlterConfigs(Map.of(group, List.of(op))).all().get();
        }

        String run = Long.toString(System.currentTimeMillis() % 100000);
        try (var p = new KafkaProducer<String, String>(Map.of("bootstrap.servers", BOOT, "acks", "all"),
                new StringSerializer(), new StringSerializer())) {
            for (String job : List.of("send-email", "resize-image", "flaky-report", "bad-input", "always-fails")) {
                var r = new ProducerRecord<String, String>("vayu.schedule", run + "-" + job, job);
                r.headers().add("vayu-target", "jobs".getBytes()).add("vayu-deliver-after", "3000".getBytes());
                p.send(r).get();
            }
        }
        System.out.println("scheduled 5 jobs to run in 3 s");

        var done = new AtomicInteger();
        List<Thread> workers = new ArrayList<>();
        for (int w = 1; w <= 2; w++) {
            int id = w;
            var t = new Thread(() -> work(id, run, done));
            t.start();
            workers.add(t);
        }
        for (var t : workers) t.join();
    }

    static void work(int id, String run, AtomicInteger done) {
        var props = Map.<String, Object>of("bootstrap.servers", BOOT, "group.id", "workers",
            "share.acknowledgement.mode", "explicit");
        long until = System.currentTimeMillis() + 60_000;
        try (var c = new KafkaShareConsumer<String, String>(props, new StringDeserializer(), new StringDeserializer())) {
            c.subscribe(List.of("jobs"));
            while (done.get() < 5 && System.currentTimeMillis() < until) {
                for (var r : c.poll(Duration.ofMillis(500))) {
                    if (!r.key().startsWith(run + "-")) { // an older run's job
                        c.acknowledge(r, AcknowledgeType.ACCEPT);
                        continue;
                    }
                    int attempt = r.deliveryCount().orElse((short) 1);
                    AcknowledgeType result = switch (r.value()) {
                        case "flaky-report" -> attempt < 3 ? AcknowledgeType.RELEASE : AcknowledgeType.ACCEPT;
                        case "bad-input" -> AcknowledgeType.REJECT;
                        case "always-fails" -> AcknowledgeType.RELEASE;
                        default -> AcknowledgeType.ACCEPT;
                    };
                    System.out.printf("worker %d: %s attempt %d -> %s%n", id, r.value(), attempt, result);
                    c.acknowledge(r, result);
                    boolean last = r.value().equals("always-fails") && attempt == 5;
                    if (result != AcknowledgeType.RELEASE || last) done.incrementAndGet();
                }
                c.commitSync();
            }
        }
    }
}
