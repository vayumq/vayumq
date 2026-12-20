# SPDX-License-Identifier: AGPL-3.0-only
# Copyright (c) 2026 Cubiconix Technologies Private Limited
"""Produce 3 records to `hello-python` and read them back with confluent-kafka (librdkafka).

    pip install confluent-kafka
    python produce_consume.py            # BOOTSTRAP=host:port to use another broker
"""
import os

from confluent_kafka import Consumer, Producer
from confluent_kafka.admin import AdminClient, NewTopic

BOOT = os.environ.get("BOOTSTRAP", "localhost:9092")
TOPIC = os.environ.get("TOPIC", "hello-python")

# Create the topic (ignore "already exists").
admin = AdminClient({"bootstrap.servers": BOOT})  # keep a reference: the futures need it alive
fut = admin.create_topics([NewTopic(TOPIC, 3, 1)])[TOPIC]
try:
    fut.result(15)
except Exception as e:
    if "TOPIC_ALREADY_EXISTS" not in str(e):
        raise

p = Producer({"bootstrap.servers": BOOT, "acks": "all"})
for i in range(3):
    p.produce(TOPIC, key=f"k{i}", value=f"hello {i}")
assert p.flush(15) == 0, "not every record was acknowledged"
print("produced 3 records")

c = Consumer({"bootstrap.servers": BOOT, "group.id": "example-py", "auto.offset.reset": "earliest"})
c.subscribe([TOPIC])
got = 0
while got < 3:
    m = c.poll(10)
    if m is None:
        raise SystemExit("timed out waiting for records")
    if m.error():
        raise SystemExit(m.error())
    print(f"consumed {m.key().decode()}={m.value().decode()} (partition {m.partition()}, offset {m.offset()})")
    got += 1
c.close()
