# SPDX-License-Identifier: AGPL-3.0-only
# Copyright (c) 2026 Cubiconix Technologies Private Limited

"""Pinned confluent-kafka client and concurrent checks for schema-registry.sh."""

import base64
import http.client
import json
import sys
import time
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from urllib.error import HTTPError
from urllib.parse import urlsplit
from urllib.request import Request, urlopen

from confluent_kafka import Consumer, Producer, TopicPartition
from confluent_kafka.schema_registry import Schema, SchemaReference, SchemaRegistryClient
from confluent_kafka.schema_registry.avro import AvroDeserializer, AvroSerializer
from confluent_kafka.schema_registry.json_schema import JSONDeserializer, JSONSerializer
from confluent_kafka.schema_registry.protobuf import ProtobufDeserializer, ProtobufSerializer
from confluent_kafka.serialization import MessageField, SerializationContext
from google.protobuf import descriptor_pb2, descriptor_pool, message_factory, timestamp_pb2


def api(url, body=None, method=None):
    data = json.dumps(body).encode() if body is not None else None
    req = Request(url, data, {"Content-Type": "application/octet-stream"}, method=method)
    with urlopen(req, timeout=35) as result:
        assert result.headers.get_content_type() == "application/vnd.schemaregistry.v1+json"
        return json.load(result)


def roundtrip(url, broker):
    schema = '{"type":"record","name":"Event","fields":[{"name":"n","type":"int"}]}'
    serializer = AvroSerializer(SchemaRegistryClient({"url": url}), schema)
    context = SerializationContext("events", MessageField.VALUE)
    payload = serializer({"n": 32}, context)
    producer = Producer({"bootstrap.servers": broker, "acks": "all"})
    producer.produce("events", value=payload, partition=0)
    assert producer.flush(15) == 0
    consumer = Consumer({"bootstrap.servers": broker, "group.id": "registry", "enable.auto.commit": False})
    consumer.assign([TopicPartition("events", 0, 0)])
    try:
        message = consumer.poll(15)
        assert message is not None and message.error() is None, message
        deserialize = AvroDeserializer(SchemaRegistryClient({"url": url}))
        assert deserialize(message.value(), context) == {"n": 32}
    finally:
        consumer.close()
    # Send just the headers so an early 413 cannot race a client still sending 16 MiB.
    conn = http.client.HTTPConnection(urlsplit(url).netloc, timeout=10)
    conn.request("POST", "/subjects/x/versions", headers={"Content-Length": str((16 << 20) + 1)})
    result = conn.getresponse()
    assert result.status == 413 and json.load(result)["error_code"] == 413
    conn.close()
    print("PASS AvroSerializer to Kafka to AvroDeserializer and 16 MiB limit")


def protobuf(url, broker):
    file_proto = descriptor_pb2.FileDescriptorProto
    field = descriptor_pb2.FieldDescriptorProto
    pool = descriptor_pool.Default()
    dep = file_proto(name="types/customer.proto", package="shop", syntax="proto3")
    customer = dep.message_type.add(name="Customer")
    customer.field.add(name="name", number=1, label=field.LABEL_OPTIONAL, type=field.TYPE_STRING)
    pool.AddSerializedFile(dep.SerializeToString())
    order = file_proto(name="order.proto", package="shop", syntax="proto3")
    order.dependency.extend([dep.name, timestamp_pb2.DESCRIPTOR.name])
    fields = order.message_type.add(name="Order").field
    fields.add(name="customer", number=1, label=field.LABEL_OPTIONAL,
               type=field.TYPE_MESSAGE, type_name=".shop.Customer")
    fields.add(name="created", number=2, label=field.LABEL_OPTIONAL,
               type=field.TYPE_MESSAGE, type_name=".google.protobuf.Timestamp")
    descriptor = pool.AddSerializedFile(order.SerializeToString())
    registered = file_proto.FromString(descriptor.serialized_pb)
    Order = message_factory.GetMessageClass(descriptor.message_types_by_name["Order"])
    item = Order(customer={"name": "Asha"}, created=timestamp_pb2.Timestamp(seconds=1700000000))
    context = SerializationContext("orders", MessageField.VALUE)
    encode = ProtobufSerializer(Order, SchemaRegistryClient({"url": url}), {"skip.known.types": True})
    payload = encode(item, context)
    producer = Producer({"bootstrap.servers": broker, "acks": "all"})
    producer.produce("orders", value=payload, partition=0)
    assert producer.flush(15) == 0
    consumer = Consumer({"bootstrap.servers": broker, "group.id": "orders", "enable.auto.commit": False})
    consumer.assign([TopicPartition("orders", 0, 0)])
    try:
        message = consumer.poll(15)
        assert message is not None and message.error() is None, message
        decode = ProtobufDeserializer(Order, conf={"use.latest.version": True},
                                      schema_registry_client=SchemaRegistryClient({"url": url}))
        assert decode(message.value(), context) == item
    finally:
        consumer.close()

    subject = url + "/subjects/orders-value"
    versions = subject + "/versions"
    original = api(versions + "/1")
    assert original["schemaType"] == "PROTOBUF" and "message Order" in original["schema"]
    refs = [{"name": dep.name, "subject": dep.name, "version": 1}]
    assert original["references"] == refs, original
    ident = original["id"]
    assert api(url + "/subjects/types%2Fcustomer.proto/versions/1/referencedby") == [ident]
    body = {"schemaType": "PROTOBUF", "schema": original["schema"], "references": refs}
    for result in (api(versions + "/latest?format=serialized"),
                   api(f"{url}/schemas/ids/{ident}?format=serialized"),
                   api(subject + "?format=serialized", body)):
        assert file_proto.FromString(base64.b64decode(result["schema"], validate=True)) == registered
    assert api(versions, body) == {"id": ident}
    api(url + "/config/orders-value", {"compatibility": "BACKWARD"}, "PUT")
    changed = file_proto()
    changed.CopyFrom(order)
    changed.message_type[0].field[0].number = 3
    body["schema"] = base64.b64encode(changed.SerializeToString()).decode()
    try:
        api(versions, body)
    except HTTPError as err:
        assert err.code == 409 and json.load(err)["error_code"] == 409
    else:
        raise AssertionError("BACKWARD accepted a changed Protobuf tag")
    fields.add(name="count", number=3, label=field.LABEL_OPTIONAL, type=field.TYPE_INT32)
    body["schema"] = base64.b64encode(order.SerializeToString()).decode()
    assert api(versions, body)["id"] != ident
    assert api(versions) == [1, 2]
    print("PASS ProtobufSerializer to Kafka to ProtobufDeserializer, imports, serialized descriptors and evolution")


def json_roundtrip(url, broker):
    registry = SchemaRegistryClient({"url": url})
    draft = "https://json-schema.org/draft/2020-12/schema"
    name = "address.json"
    address = {"$schema": draft, "title": "Address", "type": "object",
               "properties": {"city": {"type": "string"}}, "required": ["city"]}
    registry.register_schema("addresses", Schema(json.dumps(address), "JSON"))
    ref = SchemaReference(name, "addresses", 1)
    properties = {"address": {"$ref": name}, "weight": {"type": "number"}}
    schema = {"$schema": draft, "title": "Shipment", "type": "object", "properties": properties}
    encode = JSONSerializer(Schema(json.dumps(schema), "JSON", [ref]), registry)
    context = SerializationContext("shipments", MessageField.VALUE)
    shipment = {"address": {"city": "Pune"}, "weight": 2.5}
    producer = Producer({"bootstrap.servers": broker, "acks": "all"})
    producer.produce("shipments", value=encode(shipment, context), partition=0)
    assert producer.flush(15) == 0
    consumer = Consumer({"bootstrap.servers": broker, "group.id": "shipments", "enable.auto.commit": False})
    consumer.assign([TopicPartition("shipments", 0, 0)])
    try:
        message = consumer.poll(15)
        assert message is not None and message.error() is None, message
        decode = JSONDeserializer(None, schema_registry_client=SchemaRegistryClient({"url": url}))
        assert decode(message.value(), context) == shipment
    finally:
        consumer.close()

    versions = url + "/subjects/shipments-value/versions"
    first = api(versions + "/1")
    refs = [{"name": name, "subject": "addresses", "version": 1}]
    assert first["schemaType"] == "JSON" and first["references"] == refs
    assert api(url + "/subjects/addresses/versions/1/referencedby") == [first["id"]]
    api(url + "/config/shipments-value", {"compatibility": "BACKWARD"}, "PUT")

    def register(candidate):
        return api(versions, {"schemaType": "JSON", "schema": json.dumps(candidate), "references": refs})

    optional = dict(schema, properties=dict(properties, note={"type": "string"}))
    for incompatible in [dict(optional, required=["note"]),
                         dict(schema, properties=dict(properties, weight={"type": "integer"}))]:
        try:
            register(incompatible)
        except HTTPError as err:
            assert err.code == 409 and json.load(err)["error_code"] == 409
        else:
            raise AssertionError(f"BACKWARD accepted {incompatible}")
    assert register(optional)["id"] != first["id"]
    assert api(versions) == [1, 2]
    print("PASS JSONSerializer to Kafka to JSONDeserializer, references and evolution")


def copy(url, broker):
    # Karapace core/schema_registry.py send_schema_message and send_config_message.
    producer = Producer({"bootstrap.servers": broker, "acks": "all"})
    for kind, value in [
        ("NOOP", {}),
        ("CONFIG", {"compatibilityLevel": "FORWARD"}),
        ("MODE", {"mode": "READWRITE", "subject": "copy"}),
        ("SCHEMA", {"subject": "copy", "version": 7, "id": 113, "schema": '"bytes"', "deleted": False}),
    ]:
        key = {"keytype": kind}
        if kind != "NOOP":
            key["subject"] = "copy"
        if kind == "SCHEMA":
            key["version"] = 7
        key["magic"] = int(kind == "SCHEMA")
        producer.produce("_schemas", key=json.dumps(key, separators=(",", ":")), value=json.dumps(value), partition=0)
    assert producer.flush(15) == 0
    assert api(url + "/subjects/copy/versions/latest")["id"] == 113
    assert api(url + "/schemas/ids/113")["schema"] == '"bytes"'
    assert api(url + "/config/copy")["compatibilityLevel"] == "FORWARD"
    assert api(url + "/mode/copy")["mode"] == "READWRITE"
    assert api(url + "/subjects/copy/versions", {"schema": '"string"'})["id"] == 114
    print("PASS migrated Kafka keys and values, including a version gap")


def write(a, b):
    api(a + "/config", {"compatibility": "NONE"}, "PUT")
    assert api(b + "/config")["compatibilityLevel"] == "NONE"

    def writer(i):
        here, other = (a, b) if i == 0 else (b, a)
        slowest = 0
        with open(f"/work/acks{i}", "w", buffering=1) as log:
            for n in range(100):
                subject = f"s{n % 4}"
                text = json.dumps({"name": f"Event{i}_{n}", "type": "record", "fields": []})
                start = time.monotonic()
                deadline = start + 60
                while True:
                    try:
                        ident = api(f"{here}/subjects/{subject}/versions", {"schema": text})["id"]
                        break
                    except HTTPError as err:
                        if err.code != 500 or time.monotonic() > deadline:
                            raise
                        time.sleep(0.1)
                slowest = max(slowest, time.monotonic() - start)
                print(json.dumps([ident, subject, text]), file=log)
                # No retry or polling for visibility on the other node.
                assert api(f"{other}/schemas/ids/{ident}")["schema"] == text
                if n == 30:
                    Path("/work/mid").touch()
                time.sleep(0.015)
        return slowest

    with ThreadPoolExecutor(2) as pool:
        stall = max(pool.map(writer, [0, 1]))
    assert stall > 0.5, "no write observed failover"
    print(f"PASS 200 writes, immediate cross-node reads, longest write {stall:.2f}s")


def verify(*urls):
    expected = {}
    for i in [0, 1]:
        for line in Path(f"/work/acks{i}").read_text().splitlines():
            ident, subject, text = json.loads(line)
            assert ident not in expected
            expected[ident] = (subject, text)
    assert len(expected) == 200
    baseline = None
    for url in urls:
        state = {}
        assert sorted(api(url + "/subjects")) == ["s0", "s1", "s2", "s3"]
        for subject in api(url + "/subjects"):
            path = f"{url}/subjects/{subject}/versions"
            versions = api(path)
            assert versions == list(range(1, 51))
            for version in versions:
                entry = api(f"{path}/{version}")
                assert (entry["subject"], entry["version"]) == (subject, version)
                ident = entry["id"]
                assert ident not in state and expected[ident] == (subject, entry["schema"])
                state[ident] = entry
        assert state.keys() == expected.keys()
        if baseline is not None:
            assert baseline == state
        baseline = state
    print("PASS all three nodes agree, 200 distinct IDs, 50 versions per subject, zero lost acknowledgements")


if __name__ == "__main__":
    commands = {"roundtrip": roundtrip, "protobuf": protobuf, "json": json_roundtrip,
                "copy": copy, "write": write, "verify": verify}
    commands[sys.argv[1]](*sys.argv[2:])
