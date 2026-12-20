# Avro Schema Registry

Start the registry alongside the Kafka listener.

```sh
vayu start --data-dir ./data --schema-registry
curl -fsS http://127.0.0.1:8081/schemas/types
```

The registry is off by default. The flag alone binds to `127.0.0.1:8081`. To choose a
different address, pass `--schema-registry 127.0.0.1:18081` or set
`VAYUMQ_SCHEMA_REGISTRY=127.0.0.1:18081`. In a cluster, enable the flag on each broker
that should accept HTTP requests. Any of these brokers can handle reads and writes.

The registry uses HTTPS when the broker has `--ssl-cert` and `--ssl-key`. Both are required
on a non-loopback address. Create a SASL user with `vayu user add` before using that
address. Once users exist, even loopback requests require HTTP Basic. Failed logins count
toward the broker's IP rate limit. Every logged-in user has full registry access.
The console's insecure and write settings have no effect here. Restrict Kafka access to
`_schemas` separately, since a Kafka producer can bypass REST validation.

## Register and retrieve a schema

```sh
url=http://127.0.0.1:8081
curl -fsS -H 'Content-Type: application/json' \
  -d '{"schema":"{\"type\":\"record\",\"name\":\"Event\",\"fields\":[{\"name\":\"n\",\"type\":\"int\"}]}"}' \
  "$url/subjects/events-value/versions"
curl -fsS "$url/subjects/events-value/versions/latest"
```

The default is BACKWARD. A new reader must handle the last live writer schema. Set
`compatibility` with `PUT /config` or `PUT /config/{subject}`. FORWARD reverses the
direction, FULL checks both and NONE skips the check. The `_TRANSITIVE` suffix checks
all live versions. To preview a change, send the registration body to
`POST /compatibility/subjects/{subject}/versions?verbose=true`.

Registration and lookup compare the schema type, references and full schema JSON.
Whitespace and JSON object key order do not affect the ID. Changing a default, a
`doc` string, aliases or field order changes the schema. Identical schemas share an
ID across subjects. Percent-encode a subject as one URL path component, including any slash.

The registry preserves submitted text by default. With `?normalize=true` on registration,
it stores the schema as compact JSON with sorted keys, the form it compares schemas in.
Unlike Confluent's normalization, it does not expand names or simplify primitive types, so
`{"type":"int"}` and `"int"` are different schemas.

To reference a named type, register it first and include a `references` array alongside
`schema`, for example `[{"name":"shop.Customer","subject":"customers","version":1}]`.
Version `-1` resolves to the current latest version at registration. Remove referencing
versions first. DELETE soft-deletes a version or subject and keeps the ID readable.
Repeat DELETE with `?permanent=true` to remove the records. A permanent deletion can
make old messages undecodable.

## Java

Use the Confluent `io.confluent:kafka-avro-serializer` artifact for your client version.
For a producer with string keys and Avro values, set the following properties.

```properties
bootstrap.servers=localhost:9092
key.serializer=org.apache.kafka.common.serialization.StringSerializer
value.serializer=io.confluent.kafka.serializers.KafkaAvroSerializer
schema.registry.url=http://127.0.0.1:8081
```

For a consumer use `key.deserializer=org.apache.kafka.common.serialization.StringDeserializer`
and `value.deserializer=io.confluent.kafka.serializers.KafkaAvroDeserializer` with the
same registry URL. For Basic login set `basic.auth.credentials.source=USER_INFO`
and `schema.registry.basic.auth.user.info` to the user's `name:password`. Use HTTPS and
configure the registry truststore for a private CA.

## Python

Install `confluent-kafka[avro,schemaregistry]==2.16.2`. This example sends a value to
an existing `events` topic. The deserializer accepts the bytes from a consumed message.

```python
from confluent_kafka import Producer
from confluent_kafka.schema_registry import SchemaRegistryClient
from confluent_kafka.schema_registry.avro import AvroDeserializer, AvroSerializer
from confluent_kafka.serialization import MessageField, SerializationContext

registry = SchemaRegistryClient({"url": "http://127.0.0.1:8081"})
schema = '{"type":"record","name":"Event","fields":[{"name":"n","type":"int"}]}'
encode = AvroSerializer(registry, schema)
decode = AvroDeserializer(registry)
context = SerializationContext("events", MessageField.VALUE)
producer = Producer({"bootstrap.servers": "localhost:9092"})
producer.produce("events", value=encode({"n": 32}, context))
producer.flush()
# In the consumer loop, call decode(message.value(), context).
```

For Basic login add `basic.auth.user.info` to the registry client settings. Use an
HTTPS URL and set `ssl.ca.location` for a private CA. Kafka listener credentials are
configured separately in both languages.

## Migrate a registry

1. Stop writes to the source registry and back up its single-partition `_schemas` topic.
2. Start the destination registry once to create `_schemas`. Check that the destination
   is empty. Keep registry clients disconnected during the copy.
3. Mirror the topic into `_schemas` with Kafka MirrorMaker or a byte-preserving Kafka
   consumer and producer. Preserve partition order, exact key bytes, values and null
   tombstones. Disable any topic name prefix for this topic. Copy records, not segment files.
4. Compare subjects, versions, references, schema IDs and compatibility settings at both
   ends before switching clients. The IDs in old Kafka messages must still resolve.

For REST imports, set `{"mode":"IMPORT"}` with `PUT /mode` on an empty registry or
`PUT /mode/{subject}` on an empty subject. Include the original positive `id` and
`version` in each registration. Import dependencies first. Switch back to READWRITE
when done. READONLY blocks data and configuration writes. Subject settings override
global settings.

## Storage and limits

- One compacted partition, replicated on up to three brokers. Each node rebuilds an
  in-memory index and catches up to the leader's high watermark before serving a request.
  A write waits for all in-sync replicas. A leader change can delay requests or return
  error 50002. Check the resulting state before retrying a delete.
- Replay skips malformed `_schemas` records. Each node logs the skipped offset at
  most once per minute. Check the source data if you see this warning during migration.
- Avro only. JSON Schema and Protobuf registration return 42201. Request bodies are
  limited to 16 MiB. The API covers the endpoints in this guide and schema ID, subject,
  version, configuration and mode lookups. Contexts, rules and per-subject ACLs are absent.
- One request at a time updates each node's index. There is no snapshot. Startup cost
  depends on the retained log. Keep the topic at one partition with compact-only cleanup.
- The console's `/metrics` exposes `vayu_schema_registry_schemas` (retained IDs),
  `vayu_schema_registry_subjects` (live subjects) and
  `vayu_schema_registry_request_errors_total`. Gauges reflect the last local replay.
