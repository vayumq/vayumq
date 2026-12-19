"""Crash-test client for tests/crash.sh (confluent-kafka / librdkafka).

  crash.py produce BOOTSTRAP TOPIC WORKDIR   produce numbered messages until WORKDIR/stop exists, record acks
  crash.py verify  BOOTSTRAP TOPIC WORKDIR   read the topic back and check it against WORKDIR/acked
  crash.py consume BOOTSTRAP TOPIC WORKDIR   read in a group until WORKDIR/stop_consume, check every ack was read

Modelled on Kafka's ducktape produce-consume-validate (tests/kafkatest/tests/produce_consume_validate.py
and kafkatest/utils/util.py:validate_delivery): every acked message must be consumed, and with
idempotence enabled no duplicates are allowed. We also check per-partition order and that each
message sits at the offset its ack reported.
"""
import os
import sys
import time

from confluent_kafka import Consumer, KafkaError, KafkaException, Producer, TopicPartition
from confluent_kafka.admin import AdminClient, NewTopic

PARTITIONS = 3


def produce(bootstrap, topic, work):
    admin = AdminClient({"bootstrap.servers": bootstrap})
    rf = int(os.environ.get("RF", "1"))  # tests/failover.sh: 3
    for f in admin.create_topics([NewTopic(topic, PARTITIONS, rf)]).values():
        try:
            f.result(30)
        except KafkaException as e:
            if "TOPIC_ALREADY_EXISTS" not in str(e):
                raise
    def new_producer():
        return Producer({
            "bootstrap.servers": bootstrap,
            "acks": "all",
            "enable.idempotence": True,
            "message.timeout.ms": 300000,  # ride out broker restarts instead of giving up
            "reconnect.backoff.max.ms": 500,
            "linger.ms": 5,
            "log_level": 2,  # broker restarts make librdkafka log every refused connect
        })

    acked, errors, fatal = [], {}, []
    upgrade = os.environ.get("UPGRADE") == "1"
    last_ack = [-1] * PARTITIONS

    def on_delivery(err, msg):
        if err is None:
            off = msg.offset()  # None when the broker's ack carried no valid offset
            acked.append(f"{msg.partition()} {-1 if off is None else off} {msg.value().decode()}")
            if upgrade:
                last_ack[msg.partition()] = int(msg.value())
        else:
            errors[str(err.name())] = errors.get(str(err.name()), 0) + 1

    def on_fatal(e, p):
        # A fatal idempotence error (e.g. OUT_OF_ORDER_SEQUENCE_NUMBER after a restart) ends the
        # producer session: its unacked messages fail. Record it and carry on with a new producer.
        if not e.args[0].fatal():
            raise e
        fatal.append(e.args[0].name())
        try:
            p.flush(10)  # deliver the failure callbacks of its outstanding messages
        except KafkaException:
            pass
        return new_producer()

    p = new_producer()
    rate = int(os.environ.get("RATE", "20000"))  # msgs/s cap so verification stays quick
    seq, start, last = 0, time.time(), 0
    while not os.path.exists(f"{work}/stop"):
        try:
            if seq > (time.time() - start) * rate:
                p.poll(0.005)
                continue
            try:
                p.produce(topic, str(seq).encode(), partition=seq % PARTITIONS, on_delivery=on_delivery)
                seq += 1
            except BufferError:
                p.poll(0.05)
            p.poll(0)
        except KafkaException as e:
            p = on_fatal(e, p)
        if time.time() - last > 1:
            last = time.time()
            # A growing total alone can hide an outage on one upgraded leader.
            with open(f"{work}/progress.tmp", "w") as f:
                f.write(f"{seq} {len(acked)}" + (f" {min(last_ack)}" if upgrade else "") + "\n")
            os.rename(f"{work}/progress.tmp", f"{work}/progress")
    while True:
        try:
            left = p.flush(300)
            break
        except KafkaException as e:
            p = on_fatal(e, p)
    with open(f"{work}/acked", "w") as f:
        f.write("\n".join(acked) + "\n")
    summary = f"sent={seq} acked={len(acked)} unflushed={left} errors={errors} producer_fatal={','.join(fatal) or None}"
    with open(f"{work}/produced.tmp", "w") as f:
        f.write(summary + "\n")
    os.rename(f"{work}/produced.tmp", f"{work}/produced")
    print(f"producer: {summary}", flush=True)
    # librdkafka retries retriable requests internally. Any final delivery error fails the roll.
    if upgrade and (not seq or seq != len(acked) or left or errors or fatal):
        sys.exit(1)


def verify(bootstrap, topic, work):
    acked = {}  # seq -> (partition, offset)
    for line in open(f"{work}/acked"):
        if line.strip():
            p, o, s = map(int, line.split())
            acked[s] = (p, o)
    # earliest: if a broker dropped the start of the log, read what is left instead of jumping to the end
    c = Consumer({"bootstrap.servers": bootstrap, "group.id": "crash-verify", "enable.auto.commit": False,
                  "auto.offset.reset": "earliest", "log_level": 2,
                  "fetch.max.bytes": 10 << 20})
    def end(p):
        # librdkafka drops its bootstrap connection once it has learned the broker's id, failing a
        # query still on it with _DESTROY_BROKER; ask again.
        for i in range(10):
            try:
                return c.get_watermark_offsets(TopicPartition(topic, p), timeout=30)[1]
            except KafkaException as e:
                if i == 9 or e.args[0].code() != KafkaError._DESTROY_BROKER:
                    raise
                time.sleep(0.5)
    ends = {p: end(p) for p in range(PARTITIONS)}
    c.assign([TopicPartition(topic, p, 0) for p in range(PARTITIONS)])  # 0 = earliest; no retention here
    seen = {}  # seq -> list of (partition, offset)
    last = {p: -1 for p in range(PARTITIONS)}
    order_violations, pos = 0, {p: 0 for p in range(PARTITIONS)}
    idle = time.time()
    while any(pos[p] < ends[p] for p in ends) and time.time() - idle < 60:
        m = c.poll(1)
        if m is None:
            continue
        if m.error():
            raise KafkaException(m.error())
        idle = time.time()
        p, o, s = m.partition(), m.offset(), int(m.value())
        pos[p] = o + 1
        seen.setdefault(s, []).append((p, o))
        if s <= last[p]:
            order_violations += 1
        last[p] = s
    c.close()
    found = sum(1 for s in acked if s in seen)
    lost = sorted(s for s in acked if s not in seen)
    dups = sum(len(v) - 1 for v in seen.values() if len(v) > 1)
    misplaced = sum(1 for s, po in acked.items() if s in seen and po[1] >= 0 and po not in seen[s])
    no_offset = sum(1 for po in acked.values() if po[1] < 0)
    unacked_present = sum(1 for s in seen if s not in acked)  # fine: acks lost in the crash
    ok = not lost and not dups and not order_violations and not misplaced
    fatal = open(f"{work}/produced").read().split("producer_fatal=")[1].strip()
    print(f"\n{'PASS' if ok else 'FAIL'}: acked={len(acked)} found={found} lost={len(lost)} duplicated={dups} "
          f"order_violations={order_violations} wrong_offset={misplaced} acks_without_offset={no_offset} "
          f"producer_fatal={fatal} (read {sum(map(len, seen.values()))} records, {unacked_present} were sent but their ack was lost in a crash)")
    if lost:
        print(f"first lost seqs: {lost[:20]}")
    sys.exit(0 if ok else 1)


def tryproduce(bootstrap, topic, work):
    """tests/failover.sh with 2 of 3 nodes down: acks=all writes must all fail, none may be acked."""
    p = Producer({"bootstrap.servers": bootstrap, "acks": "all", "enable.idempotence": True,
                  "message.timeout.ms": 20000, "log_level": 2})
    acked, errors = [], {}

    def on_delivery(err, msg):
        if err is None:
            acked.append(msg.offset())
        else:
            errors[err.name()] = errors.get(err.name(), 0) + 1

    for i in range(100):
        p.produce(topic, f"x{i}".encode(), partition=i % PARTITIONS, on_delivery=on_delivery)
    p.flush(60)
    print(f"tryproduce: acked={len(acked)} failed={sum(errors.values())} errors={errors}", flush=True)
    sys.exit(0 if not acked and sum(errors.values()) == 100 else 1)


def create(bootstrap, topic, _work):
    admin = AdminClient({"bootstrap.servers": bootstrap})
    for f in admin.create_topics([NewTopic(topic, PARTITIONS, int(os.environ.get("RF", "1")))]).values():
        f.result(30)


def group_half(bootstrap, topic, work):
    """tests/failover.sh: a group member reads half the topic, commits exactly what it read, leaves."""
    total = int(open(f"{work}/group_total").read())
    c = Consumer({"bootstrap.servers": bootstrap, "group.id": "failover-group", "enable.auto.commit": False,
                  "auto.offset.reset": "earliest", "log_level": 2})
    c.subscribe([topic])
    seen, last, start = [], {}, time.time()
    while len(seen) < total // 2 and time.time() - start < 120:
        m = c.poll(1)
        if m is None or m.error():
            continue
        seen.append(m.value().decode())
        last[m.partition()] = m.offset()
    c.commit(offsets=[TopicPartition(topic, p, o + 1) for p, o in last.items()], asynchronous=False)
    c.close()
    open(f"{work}/group_first", "w").write("\n".join(seen) + "\n")
    print(f"group: first member read and committed {len(seen)} of {total}", flush=True)


def group_rest(bootstrap, topic, work):
    """After the coordinator moved: a new member must resume at the committed offsets."""
    total = int(open(f"{work}/group_total").read())
    first = set(open(f"{work}/group_first").read().split())
    c = Consumer({"bootstrap.servers": bootstrap, "group.id": "failover-group", "enable.auto.commit": False,
                  "auto.offset.reset": "earliest", "log_level": 2})
    c.subscribe([topic])
    rest, idle = [], time.time()
    while len(first) + len(rest) < total and time.time() - idle < 60:
        m = c.poll(1)
        if m is None or m.error():
            continue
        idle = time.time()
        rest.append(m.value().decode())
    c.close()
    again = sum(1 for v in rest if v in first)
    missing = total - len(first | set(rest))
    ok = again == 0 and missing == 0
    print(f"{'PASS' if ok else 'FAIL'}: group resumed after coordinator failover: first={len(first)} "
          f"rest={len(rest)} reprocessed={again} missing={missing}", flush=True)
    sys.exit(0 if ok else 1)


def produce_n(bootstrap, topic, work):
    n = 3000
    p = Producer({"bootstrap.servers": bootstrap, "acks": "all", "enable.idempotence": True, "log_level": 2})
    for i in range(n):
        p.produce(topic, f"g{i}".encode(), partition=i % PARTITIONS)
    assert p.flush(60) == 0
    open(f"{work}/group_total", "w").write(str(n))


def consume(bootstrap, topic, work):
    """tests/cluster-ops.sh: a group member reads all along (auto-commit) until WORKDIR/stop_consume
    exists, through node additions, moves and kills; then every acked message must have been read."""
    c = Consumer({"bootstrap.servers": bootstrap, "group.id": "ops-consumer", "enable.auto.commit": True,
                  "auto.offset.reset": "earliest", "log_level": 2})
    c.subscribe([topic])
    seen, n, last = set(), 0, 0
    while not os.path.exists(f"{work}/stop_consume"):
        m = c.poll(0.5)
        if m is not None and not m.error():
            seen.add(int(m.value()))
            n += 1
        if time.time() - last > 1:
            last = time.time()
            with open(f"{work}/consumed.tmp", "w") as f:
                f.write(f"{n} {len(seen)}\n")
            os.rename(f"{work}/consumed.tmp", f"{work}/consumed")
    c.close()
    acked = {int(line.split()[2]) for line in open(f"{work}/acked") if line.strip()}
    missing = len(acked - seen)
    print(f"{'PASS' if not missing else 'FAIL'}: consumer read {n} records ({len(seen)} distinct) while the "
          f"cluster changed; acked but never read: {missing}", flush=True)
    sys.exit(0 if not missing else 1)


if __name__ == "__main__":
    {"produce": produce, "verify": verify, "tryproduce": tryproduce, "create": create, "consume": consume,
     "produce_n": produce_n, "group_half": group_half, "group_rest": group_rest}[sys.argv[1]](*sys.argv[2:5])
