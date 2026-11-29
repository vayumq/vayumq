"""cdc-verify TOPIC: read a CDC topic from the start and check it against what was committed in Postgres.
Expected counts per op come from the commands the CDC session ran (EXPECTED env, JSON).
Every change carries a unique vayu-cdc-pos header (snapshot rows: their key); a repeat is a duplicate."""
import json, os, sys, collections
from confluent_kafka import Consumer, TopicPartition
topic, expected = sys.argv[1], json.loads(os.environ["EXPECTED"])
c = Consumer({"bootstrap.servers": "localhost:9492", "group.id": "cdc-verify", "enable.auto.commit": False, "log_level": 2})
end = c.get_watermark_offsets(TopicPartition(topic, 0), timeout=30)[1]
c.assign([TopicPartition(topic, 0, 0)])
ops, seen, dups, pos = collections.Counter(), set(), 0, 0
while pos < end:
    m = c.poll(5)
    if m is None or m.error():
        continue
    pos = m.offset() + 1
    if m.value() is None:
        ops["tombstone"] += 1
        continue
    v = json.loads(m.value())
    h = dict(m.headers() or [])
    # snapshot rows share one position (the snapshot's), so they are identified by their key
    ident = (v["op"], m.key() if v["op"] == "r" else h.get("vayu-cdc-pos"))
    dups += ident in seen
    seen.add(ident)
    ops[v["op"]] += 1
c.close()
names = {"r": "snapshot", "c": "insert", "u": "update", "d": "delete"}
missed = sum(max(0, n - ops[o]) for o, n in expected.items())
for o in "rcud":
    print(f"  {names[o]:<9} committed {expected.get(o, 0):>6}   events {ops[o]:>6}")
print(f"  events {end}, missed {missed}, duplicated {dups}" + ("   PASS" if not missed and not dups and all(ops[o] == n for o, n in expected.items()) else "   FAIL"))
