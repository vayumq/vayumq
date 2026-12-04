"""Helpers for tests/consumer-protocol.sh (confluent-kafka / librdkafka).

  consumer_protocol.py check WORKDIR TOPIC         every acked record consumed; no partition owned
                                                   by two consumers at once (from *.events)
  consumer_protocol.py produce BOOTSTRAP TOPIC N   produce values 0..N-1 (acks=all), exit 1 on error
  consumer_protocol.py consume BOOTSTRAP TOPIC GROUP N [MAX_SECS]
                                                   librdkafka consumer, group.protocol=consumer: read
                                                   until N distinct values, commit, print the count
"""
import glob
import os
import sys
import time


def check(work, topic):
    acked = set()
    for line in open(f"{work}/acked"):
        parts = line.split()
        if len(parts) == 3:
            acked.add(parts[2])
    seen, total = set(), 0
    for f in glob.glob(f"{work}/*.records"):
        for line in open(f):
            parts = line.split()
            if len(parts) == 3:
                seen.add(parts[2])
                total += 1
    lost = sorted(acked - seen, key=lambda v: int(v) if v.isdigit() else 0)
    # Ownership intervals per partition, from each consumer's rebalance callbacks.
    intervals = {}  # partition -> [(start, end, consumer)]
    for f in sorted(glob.glob(f"{work}/*.events")):
        name = os.path.basename(f)[:-len(".events")]
        killed = None
        if os.path.exists(f"{work}/{name}.killed"):
            killed = int(open(f"{work}/{name}.killed").read().split()[0])
        owned, last = {}, 0
        for line in open(f):
            parts = line.split()
            kind, at = parts[0], int(parts[1])
            last = at
            tps = parts[2].split(",") if len(parts) > 2 and parts[2] else []
            if kind == "ASSIGN":
                for tp in tps:
                    owned.setdefault(tp, at)
            elif kind in ("REVOKE", "LOST"):
                for tp in tps:
                    if tp in owned:
                        intervals.setdefault(tp, []).append((owned.pop(tp), at, name))
            elif kind == "CLOSED":
                for tp, start in owned.items():
                    intervals.setdefault(tp, []).append((start, at, name))
                owned = {}
        end = killed or max(last, int(time.time() * 1e6))
        for tp, start in owned.items():
            intervals.setdefault(tp, []).append((start, end, name))
    overlaps = []
    for tp, ivs in intervals.items():
        ivs.sort()
        for (s1, e1, n1), (s2, e2, n2) in zip(ivs, ivs[1:]):
            if n1 != n2 and s2 < e1:
                overlaps.append(f"{tp}: {n1} [{s1},{e1}] and {n2} [{s2},{e2}]")
    moves = sum(len(v) for v in intervals.values())
    ok = not lost and not overlaps and acked
    print(f"{'PASS' if ok else 'FAIL'}: acked={len(acked)} consumed_distinct={len(acked & seen)} lost={len(lost)} "
          f"records_read={total} ownership_intervals={moves} partitions={len(intervals)} overlaps={len(overlaps)}")
    for o in overlaps[:10]:
        print("  overlap", o)
    if lost:
        print("  first lost:", lost[:10])
    return 0 if ok else 1


def produce(bootstrap, topic, n):
    from confluent_kafka import Producer
    errors = []
    p = Producer({"bootstrap.servers": bootstrap, "acks": "all", "enable.idempotence": True, "linger.ms": 5})
    for i in range(n):
        p.produce(topic, str(i).encode(), on_delivery=lambda err, msg: err and errors.append(err))
        p.poll(0)
    left = p.flush(60)
    print(f"produced {n}, errors={len(errors)}, unflushed={left}")
    return 1 if errors or left else 0


def consume(bootstrap, topic, group, n, max_secs):
    from confluent_kafka import Consumer
    c = Consumer({
        "bootstrap.servers": bootstrap,
        "group.id": group,
        "group.protocol": "consumer",
        "auto.offset.reset": "earliest",
        "enable.auto.commit": False,
    })
    c.subscribe([topic])
    seen, deadline, assigned = set(), time.time() + max_secs, set()
    while len(seen) < n and time.time() < deadline:
        m = c.poll(1.0)
        assigned |= {f"{tp.topic}-{tp.partition}" for tp in c.assignment()}
        if m is None:
            continue
        if m.error():
            print("error:", m.error())
            continue
        seen.add(m.value().decode())
        c.commit(asynchronous=False)
    c.close()
    print(f"librdkafka group.protocol=consumer: consumed {len(seen)}/{n} distinct, partitions {sorted(assigned)}")
    return 0 if len(seen) >= n else 1


if __name__ == "__main__":
    cmd = sys.argv[1]
    if cmd == "check":
        sys.exit(check(sys.argv[2], sys.argv[3]))
    if cmd == "produce":
        sys.exit(produce(sys.argv[2], sys.argv[3], int(sys.argv[4])))
    if cmd == "consume":
        sys.exit(consume(sys.argv[2], sys.argv[3], sys.argv[4], int(sys.argv[5]),
                         int(sys.argv[6]) if len(sys.argv) > 6 else 120))
    sys.exit(f"unknown command {cmd}")
