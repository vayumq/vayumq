# SPDX-License-Identifier: AGPL-3.0-only
# Copyright (c) 2026 Cubiconix Technologies Private Limited
# For tests/http-proxy.sh: confluent-kafka reads the Avro records the HTTP Proxy wrote to
# "orders", then writes one with AvroSerializer for the HTTP consumer to read.
import sys

from confluent_kafka import Consumer, Producer
from confluent_kafka.schema_registry import SchemaRegistryClient
from confluent_kafka.schema_registry.avro import AvroDeserializer, AvroSerializer
from confluent_kafka.serialization import MessageField, SerializationContext

registry_url, broker, schema = sys.argv[1:4]
registry = SchemaRegistryClient({"url": registry_url})
ctx = SerializationContext("orders", MessageField.VALUE)

c = Consumer({"bootstrap.servers": broker, "group.id": "py-check", "auto.offset.reset": "earliest"})
c.subscribe(["orders"])
decode = AvroDeserializer(registry)
got = []
for _ in range(60):
    m = c.poll(1)
    if m is not None and not m.error():
        got.append(decode(m.value(), ctx))
    if len(got) == 4:
        break
c.close()
want = [
    {"id": 1, "note": "tagged"},
    {"id": 2, "note": "plain"},
    {"id": 3, "note": None},
    {"id": 4, "note": None},
]
assert got == want, got

p = Producer({"bootstrap.servers": broker})
encode = AvroSerializer(registry, schema)
p.produce("orders", value=encode({"id": 100, "note": "from confluent-kafka"}, ctx))
assert p.flush(30) == 0
print("confluent-kafka read", len(got), "HTTP records and wrote one")
