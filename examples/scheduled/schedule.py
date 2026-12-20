# SPDX-License-Identifier: AGPL-3.0-only
# Copyright (c) 2026 Cubiconix Technologies Private Limited
"""Scheduled delivery with a plain Kafka client: send a record now, VayuMQ delivers it in 5 s.

Produce to the `vayu.schedule` topic with a `vayu-target` header (the destination topic) and
`vayu-deliver-after` (milliseconds) or `vayu-deliver-at` (epoch ms or ISO-8601).

    pip install confluent-kafka
    python schedule.py                   # BOOTSTRAP=host:port to use another broker
"""
import os
import time
import uuid

from confluent_kafka import Consumer, Producer
from confluent_kafka.admin import AdminClient, NewTopic

BOOT = os.environ.get("BOOTSTRAP", "localhost:9092")
TARGET = "reminders"

admin = AdminClient({"bootstrap.servers": BOOT})  # keep a reference: the futures need it alive
fut = admin.create_topics([NewTopic(TARGET, 1, 1)])[TARGET]
try:
    fut.result(15)  # the target topic must exist
except Exception as e:
    if "TOPIC_ALREADY_EXISTS" not in str(e):
        raise

# Start reading the target at its end, so only the new reminder shows up.
c = Consumer({"bootstrap.servers": BOOT, "group.id": f"example-schedule-{uuid.uuid4()}", "auto.offset.reset": "latest"})
c.subscribe([TARGET])
while not c.assignment():
    c.poll(0.2)

errors = []
p = Producer({"bootstrap.servers": BOOT, "acks": "all"})
p.produce(
    "vayu.schedule",
    key="order-42",
    value="payment retry",
    headers={"vayu-target": TARGET, "vayu-deliver-after": "5000"},
    on_delivery=lambda err, _msg: err and errors.append(err),  # a bad header is rejected here
)
p.flush(15)
assert not errors, errors
sent = time.time()
print("scheduled 'payment retry' for 5 s from now")

while True:
    m = c.poll(1)
    if m is not None and not m.error():
        print(f"delivered to {TARGET} after {time.time() - sent:.1f} s: {m.key().decode()}={m.value().decode()}")
        break
    if time.time() - sent > 30:
        raise SystemExit("not delivered within 30 s")
c.close()
