"""confluent-kafka (librdkafka) compat client. Usage: compat.py <bootstrap> <topic>
Prints one "RESULT <scenario> PASS|FAIL <detail>" line per scenario."""
import sys
import time

from confluent_kafka import Consumer, KafkaException, Producer, TopicPartition, OFFSET_BEGINNING
from confluent_kafka.admin import AdminClient, NewTopic

BOOT, TOPIC = sys.argv[1], sys.argv[2]
N = 1000
EXPECTED = sorted((f"k-{i}", f"v-{i}") for i in range(N))
base = {"bootstrap.servers": BOOT}


def run(name, fn):
    try:
        print(f"RESULT {name} PASS {fn() or ''}", flush=True)
    except Exception as e:  # any client error is a scenario failure
        print(f"RESULT {name} FAIL {type(e).__name__}: {e}".replace("\n", " "), flush=True)


admin = AdminClient(base)


def connect():
    md = admin.list_topics(timeout=15)
    assert md.brokers, "no brokers in metadata"
    return f"{len(md.brokers)} broker(s)"


def create():
    admin.create_topics([NewTopic(TOPIC, 3, 1)])[TOPIC].result(15)
    for _ in range(20):  # metadata can lag creation briefly, even on Apache Kafka
        parts = len(admin.list_topics(TOPIC, timeout=15).topics[TOPIC].partitions)
        if parts == 3:
            break
        time.sleep(0.5)
    assert parts == 3, f"metadata shows {parts} partitions"
    return "3 partitions"


def produce():
    errs, acked = [], [0]

    def cb(err, _msg):
        if err:
            errs.append(err)
        else:
            acked[0] += 1

    p = Producer({**base, "acks": "all"})
    for k, v in EXPECTED:
        p.produce(TOPIC, key=k, value=v, on_delivery=cb)
        p.poll(0)
    left = p.flush(30)
    assert not errs, f"delivery errors: {errs[:3]}"
    assert left == 0 and acked[0] == N, f"acked {acked[0]}/{N}, {left} undelivered"
    return f"{N} acked"


def drain(c):
    got, deadline = [], time.time() + 30
    while len(got) < N and time.time() < deadline:
        m = c.poll(1)
        if m is None:
            continue
        if m.error():
            raise KafkaException(m.error())
        got.append((m.key().decode(), m.value().decode()))
    assert sorted(got) == EXPECTED, f"got {len(got)}/{N} records or content mismatch"
    return got


def consume():
    # librdkafka requires group.id even for assign(); no group APIs are used without commits.
    c = Consumer({**base, "group.id": TOPIC + "-assign", "enable.auto.commit": False})
    c.assign([TopicPartition(TOPIC, p, OFFSET_BEGINNING) for p in range(3)])
    try:
        drain(c)
    finally:
        c.close()
    return f"{N} records match"


def group():
    c = Consumer({**base, "group.id": TOPIC + "-group", "enable.auto.commit": False, "auto.offset.reset": "earliest"})
    c.subscribe([TOPIC])
    try:
        drain(c)
        c.commit(asynchronous=False)
        committed = c.committed([TopicPartition(TOPIC, p) for p in range(3)], timeout=15)
        total = sum(tp.offset for tp in committed)
        assert total == N, f"committed offsets sum to {total}"
    finally:
        c.close()
    return "committed"


run("a-connect", connect)
run("b-create", create)
run("c-produce", produce)
run("d-consume", consume)
run("e-group", group)
