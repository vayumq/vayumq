# Partition scale check (tests/scale.sh). Subcommands, all against BOOTSTRAP:
#   create PREFIX TOPICS PARTS   create TOPICS topics of PARTS partitions, RF 3
#   leaders PREFIX               print "<partitions> <with leader>" for topics starting with PREFIX
#   write PREFIX                 one acked record to every partition
#   read PREFIX                  read every partition back; print "<partitions> <read>"
import sys, time
from confluent_kafka import Consumer, Producer, TopicPartition
from confluent_kafka.admin import AdminClient, NewTopic

cmd, bootstrap, prefix = sys.argv[1], sys.argv[2], sys.argv[3]
admin = AdminClient({"bootstrap.servers": bootstrap})

def parts():
    md = admin.list_topics(timeout=60)
    return [(t.topic, p.id, p.leader) for t in md.topics.values() if t.topic.startswith(prefix) for p in t.partitions.values()]

def create(n, size, deadline):
    for batch in range(0, n, 20):
        fs = admin.create_topics([NewTopic(f"{prefix}{i}", size, 3) for i in range(batch, min(n, batch + 20))], request_timeout=120)
        for t, f in fs.items():
            try:
                f.result()
            except Exception as e:
                if "TOPIC_ALREADY_EXISTS" in str(e):
                    continue
                if "INVALID_REPLICATION_FACTOR" in str(e) and time.time() < deadline:
                    time.sleep(2)  # nodes still registering after start
                    return create(n, size, deadline)
                sys.exit(f"create {t}: {e}")
if cmd == "create":
    create(int(sys.argv[4]), int(sys.argv[5]), time.time() + 120)
elif cmd == "leaders":
    ps = parts()
    print(len(ps), sum(1 for _, _, l in ps if l >= 0))
elif cmd == "write":
    p = Producer({"bootstrap.servers": bootstrap, "acks": "all", "enable.idempotence": True, "linger.ms": 20})
    failed = []
    cb = lambda err, msg: err and failed.append(err)
    for t, i, _ in parts():
        p.produce(t, value=f"{t}/{i}".encode(), partition=i, on_delivery=cb)
        p.poll(0)
    left = p.flush(300)
    if failed or left:
        sys.exit(f"write: {len(failed)} failed, {left} not delivered, first: {failed[:1]}")
    print("written")
elif cmd == "read":
    ps = parts()
    c = Consumer({"bootstrap.servers": bootstrap, "group.id": f"scale-{time.time()}", "enable.auto.commit": False})
    c.assign([TopicPartition(t, i, 0) for t, i, _ in ps])
    want = {f"{t}/{i}" for t, i, _ in ps}
    got, end = set(), time.time() + 600
    while want - got and time.time() < end:
        for m in c.consume(1000, 2):
            if not m.error():
                got.add(m.value().decode())
    print(len(want), len(want & got))
