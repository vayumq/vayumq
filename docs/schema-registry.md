# Schema Registry for Avro, Protobuf and JSON Schema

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

## Avro

Avro is the default schema type. Registration and lookup compare the schema type,
references and full schema JSON.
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

### Java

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

### Python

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

## Protobuf

Set `schemaType` to `PROTOBUF`. Submit either proto2 or proto3 text, as the Java
`KafkaProtobufSerializer` does, or a base64-encoded binary `FileDescriptorProto`,
as Python's `ProtobufSerializer` does. A descriptor represents one file. Register
each dependency first. Set each reference's `name` to the exact import path.
The subject can have a different name.

```sh
curl -fsS -H 'Content-Type: application/json' \
  -d '{"schemaType":"PROTOBUF","schema":"syntax = \"proto3\"; package shop; message Customer { string name = 1; }"}' \
  "$url/subjects/customers/versions"
curl -fsS -H 'Content-Type: application/json' \
  -d '{"schemaType":"PROTOBUF","schema":"syntax = \"proto3\"; import \"types/customer.proto\"; import \"google/protobuf/timestamp.proto\"; message Order { shop.Customer customer = 1; google.protobuf.Timestamp created = 2; }","references":[{"name":"types/customer.proto","subject":"customers","version":1}]}' \
  "$url/subjects/orders-value/versions"
curl -fsS "$url/subjects/orders-value/versions/latest?format=serialized"
```

The registry resolves references recursively from `_schemas`. Well-known types
such as `google/protobuf/timestamp.proto` need only an import. With
`confluent-kafka[protobuf,schemaregistry]==2.16.2`, set `skip.known.types` to
`True` on the serializer to skip registering these files. Other imports, including
`google/type/` files, need references. Version `-1` pins the latest live version.
Use `GET /subjects/{subject}/versions/{version}/referencedby` to find dependent IDs.
Delete live dependents first or deletion returns 42206.

By default the registry preserves text and prints binary submissions as
`.proto` text. The same compiled schema and references share an ID across both
formats. Comments, whitespace and the root file name do not affect identity.
With `?normalize=true` the registry stores printed text with options sorted by
name, unambiguous local field types shortened and maps in `map<K, V>` syntax.

Use `?format=serialized` on `GET /schemas/ids/{id}`,
`GET /subjects/{subject}/versions/{version}` or `POST /subjects/{subject}`
to get base64 in the response's `schema` field. Avro ignores this parameter.
For binary submissions the record also retains the original descriptor bytes,
including the file name. Text submissions compile with a generated file name.
The response contains one descriptor, so imported schemas still require resolution.

Compatibility follows Karapace. For example, adding a field is compatible under
BACKWARD. Renumbering an existing field or changing it from `int32` to `string`
is incompatible. The check follows message fields into referenced files.
It does not check application semantics, service changes or message indexes
embedded in previously serialized Kafka values. Keep message order stable.

Editions and descriptor sets are unsupported. Invalid schemas, undefined options
and missing imports return 42201. Imports never read the broker's filesystem.

## JSON Schema

Set `schemaType` to `JSON`. The `schema` string must contain an object or a boolean.
The registry validates it against the meta-schema for draft 4, 6, 7, 2019-09 or
2020-12. Set `$schema` to the draft URI. Missing or unfamiliar URIs select draft 7,
as in Karapace. Invalid JSON, invalid schemas and unresolved references return
42201. Clients validate the records they send. The broker does not validate
Kafka values against registered schemas.

Register each dependency first. The following requests register a definition
and then use it in a shipment.

```sh
curl -fsS -H 'Content-Type: application/json' \
  -d '{"schemaType":"JSON","schema":"{\"definitions\":{\"city\":{\"type\":\"string\"}}}"}' \
  "$url/subjects/addresses/versions"
curl -fsS -H 'Content-Type: application/json' \
  -d '{"schemaType":"JSON","schema":"{\"type\":\"object\",\"properties\":{\"city\":{\"$ref\":\"address.json#/definitions/city\"}}}","references":[{"name":"address.json","subject":"addresses","version":1}]}' \
  "$url/subjects/shipments-value/versions"
curl -fsS "$url/subjects/addresses/versions/1/referencedby"
```

A `$ref` can name an entire document, a local JSON Pointer such as `#/$defs/city`,
or a pointer in a named reference. Names match exactly within each document.
Resolution follows the stored references recursively without network or file
access. Version `-1` pins the latest live version. Remove dependents first or
deletion returns 42206. URI resolution against `$id`, named anchors and cycles
made up solely of references are unsupported.

Identity includes references and the complete schema with sorted object keys.
Whitespace and key order have no effect on the ID. Array order matters. The
registry keeps the submitted text unless `?normalize=true` requests compact,
sorted JSON. Pointers and draft keywords keep their original spelling.

Compatibility follows Karapace's structural checks. Under BACKWARD, widening
`integer` to `number` passes. Narrowing it, tightening a bound, removing an enum
choice or requiring a new property without a default fails. A typed optional
property can be added to an open object. Closed and partially open objects also
check property names against `patternProperties` and `additionalProperties`.
The comparison follows references, matches union branches independently of order
and compares `prefixItems` and `dependentRequired` with their draft 7 equivalents.
Use `?verbose=true` on the compatibility endpoint for reasons and schema paths.

These checks do not prove that every old record validates. For example, Karapace
treats the boolean schemas `true` and `false` as compatible with each other.
The comparison does not evaluate `const`, `format` or conditionals. It rejects
comparisons involving `unevaluatedProperties`, `unevaluatedItems`, `$dynamicRef`,
`$dynamicAnchor`, `$recursiveRef`, `$recursiveAnchor` or `$vocabulary`. Use NONE
to skip compatibility checks. Comparisons stop at 64 nested schema pairs or
100,000 pair comparisons per direction.

## In the console

Start the broker with `--console` and `--schema-registry`. The **Schemas** page lists
subjects with their type, latest version, ID and compatibility level. A subject page shows
each version, a line diff between two versions, references, and the schemas that refer to
the version. With `--console-allow-writes` you can register a version, change the
compatibility level and delete. Registration runs the registry's compatibility check first
and shows its messages when the check fails. A permanent delete asks you to type the
subject name. A read-only console can still run compatibility checks.

The message browser decodes records in the Schema Registry wire format (byte 0, then the
schema ID) to JSON and names the schema ID, subject and version. Values up to 1 MiB are
decoded. When a record does not decode, for example because its schema ID is unknown, the
browser shows the stored bytes and the reason. Data masking rules (console Settings) also apply
to the decoded JSON. If a pattern rule changes the stored bytes, the record is shown masked
but not decoded. If a field rule hides part of a decoded value, the raw bytes are not shown.

The console reaches the registry inside the broker process. A standalone `vayu console` or
a console pointed at another cluster does not show schemas.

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
- Request bodies are limited to 16 MiB. The API covers the endpoints in this guide and schema ID, subject,
  version, configuration and mode lookups. Contexts, rules and per-subject ACLs are absent.
- One request at a time updates each node's index. There is no snapshot. Startup cost
  depends on the retained log. Keep the topic at one partition with compact-only cleanup.
- The console's `/metrics` exposes `vayu_schema_registry_schemas` (retained IDs),
  `vayu_schema_registry_subjects` (live subjects) and
  `vayu_schema_registry_request_errors_total`. Gauges reflect the last local replay.
