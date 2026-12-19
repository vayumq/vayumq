"""Soak client for tests/soak.sh (confluent-kafka / librdkafka).

  soak.py BOOTSTRAP TOPIC WORKDIR RATE

One idempotent producer (acks=all) writes increasing sequence numbers at RATE records/s; one
consumer-group member reads them back, committing every second. Checked as it goes, for days,
without keeping every record:

- per partition, an idempotent producer's acked records keep their order, so the consumer must
  meet them in that order: skipping past an acked record that it never read is a LOSS;
- a sequence number read again at a higher offset than where it was first read is a DUPLICATE
  in the log (re-reading the same offsets after a rebalance is allowed);
- the run stops when WORKDIR/stop exists; then the consumer drains and every acked record must
  have been read.

Every minute one line of counts goes to stdout; violations go to WORKDIR/violations.
"""
import collections
import os
import sys
import time

from confluent_kafka import Consumer, KafkaException, Producer
from confluent_kafka.admin import AdminClient, NewTopic

PARTITIONS = 3


def main(bootstrap, topic, work, rate):
    admin = AdminClient({"bootstrap.servers": bootstrap})
    # Retention keeps a days-long run's disk bounded; one hour is far longer than consumer lag.
    config = {"retention.ms": "3600000", "segment.bytes": str(16 << 20)}
    for attempt in range(120):  # until all three brokers have registered
        try:
            for f in admin.create_topics([NewTopic(topic, PARTITIONS, 3, config=config)]).values():
                f.result(60)
            break
        except KafkaException as e:
            if "TOPIC_ALREADY_EXISTS" in str(e):
                break
            if attempt == 119:
                raise
            time.sleep(1)

    violations = open(f"{work}/violations", "a")
    stats = collections.Counter()

    def violation(msg):
        stats["violations"] += 1
        violations.write(f"{time.strftime('%F %T')} {msg}\n")
        violations.flush()

    # Acked but not yet read, per partition, in ack order: (seq, offset).
    acked = [collections.deque() for _ in range(PARTITIONS)]
    # Read before its ack arrived: seq -> (partition, offset).
    early = {}
    # Where each seq was first read, for telling a re-read from a duplicate (pruned as we go).
    first_read = {}

    def on_delivery(err, msg):
        if err is not None:
            stats["send_failed"] += 1  # may or may not be in the log; never counted as lost
            return
        stats["acked"] += 1
        seq, p, off = int(msg.value()), msg.partition(), msg.offset()
        if seq in early:
            early.pop(seq)
            return
        acked[p].append((seq, off))

    fatal = []

    def on_error(e):
        # A fatal idempotence error ends the producer: record it, start a new one (below).
        if e.fatal():
            fatal.append(e)

    def new_producer():
        return Producer({
            "error_cb": on_error,
            "bootstrap.servers": bootstrap,
            "acks": "all",
            "enable.idempotence": True,
            "message.timeout.ms": 300000,
            "reconnect.backoff.max.ms": 1000,
            "linger.ms": 5,
            "log_level": 2,
        })

    producer = new_producer()
    consumer = Consumer({
        "bootstrap.servers": bootstrap,
        "group.id": f"soak-{topic}",
        "enable.auto.commit": False,
        "auto.offset.reset": "earliest",
        "session.timeout.ms": 30000,
        "log_level": 2,
    })
    consumer.subscribe([topic])

    def read(msg):
        seq, p, off = int(msg.value()), msg.partition(), msg.offset()
        stats["read"] += 1
        seen = first_read.get(seq)
        if seen is not None:
            if seen != (p, off):
                violation(f"DUPLICATE seq {seq}: at {p}/{seen[1]} and again at {p}/{off}")
            else:
                stats["reread"] += 1
            return
        first_read[seq] = (p, off)
        q = acked[p]
        while q and q[0][1] < off:  # acked records before this offset that were never read
            lost = q.popleft()
            violation(f"LOSS seq {lost[0]}: acked at {p}/{lost[1]}, consumer went on to {p}/{off}")
        if q and q[0][1] == off:
            q.popleft()
        else:
            early[seq] = (p, off)

    seq, start, last_commit, last_report = 0, time.time(), 0.0, time.time()
    stopping = None
    while True:
        now = time.time()
        if stopping is None and os.path.exists(f"{work}/stop"):
            stopping = now
        if stopping is None:
            while seq < (now - start) * rate:
                try:
                    producer.produce(topic, str(seq).encode(), on_delivery=on_delivery)
                    seq += 1
                except BufferError:
                    break
            producer.poll(0)
            if fatal:
                violation(f"producer fatal error {fatal[0]}; starting a new producer")
                fatal.clear()
                producer.flush(5)
                producer = new_producer()
        else:
            producer.flush(1)
        for msg in consumer.consume(500, 0.1):
            if msg.error():
                stats["consume_errors"] += 1
            else:
                read(msg)
        if now - last_commit >= 1:
            try:
                consumer.commit(asynchronous=False)
                stats["commits"] += 1
            except KafkaException:
                stats["commit_errors"] += 1
            last_commit = now
            # Forget first reads well behind the slowest partition's unread acks.
            if len(first_read) > 200000:
                floor = min((q[0][0] for q in acked if q), default=seq) - 100000
                for s in [s for s in first_read if s < floor]:
                    del first_read[s]
        if now - last_report >= 60:
            pending = sum(len(q) for q in acked)
            print(f"{time.strftime('%F %T')} sent={seq} {dict(stats)} unread_acks={pending} early={len(early)}", flush=True)
            last_report = now
        if stopping is not None and not len(producer) and now - stopping > 5:
            if all(not q for q in acked):
                break
            if now - stopping > 300:
                for p, q in enumerate(acked):
                    for s, off in q:
                        violation(f"LOSS seq {s}: acked at {p}/{off}, never read after 5 minutes of draining")
                break
    consumer.close()
    print(f"{time.strftime('%F %T')} done: sent={seq} {dict(stats)}", flush=True)
    sys.exit(1 if stats["violations"] else 0)


if __name__ == "__main__":
    main(sys.argv[1], sys.argv[2], sys.argv[3], float(sys.argv[4]))
