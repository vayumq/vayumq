# HTTP Proxy

Produce, consume and read topic metadata over HTTP. The API is the REST Proxy v2 API used by
Confluent REST Proxy and Karapace, so existing HTTP clients and scripts work unchanged.

```sh
vayu start --data-dir ./data --schema-registry --http-proxy
curl -fsS http://127.0.0.1:8082/topics
```

The proxy is off by default. The flag alone binds to `127.0.0.1:8082`. To choose another
address, pass `--http-proxy 127.0.0.1:18082` or set `VAYUMQ_HTTP_PROXY`. In a cluster,
enable it on every broker that should accept HTTP requests. Any of them can serve any topic:
requests for partitions led by other brokers go over the internal port.

## Logins and ACLs

The proxy uses HTTPS when the broker has `--ssl-cert` and `--ssl-key`, and both are required
on a non-loopback address. Once SASL users exist (`vayu user add`), every request needs HTTP
Basic with a user's name and password, even on loopback. Without users, loopback requests run
as `User:ANONYMOUS`.

Each request runs on the broker's own Apache Kafka® request handler as the logged-in user. ACLs,
quotas and audit events apply exactly as they do for that user's Kafka clients: a user sees
only the topics it may describe, writes only where it has Write, and its consumer instances
need Read on their group. A topic the user may not describe answers 404, as in Karapace.
A consumer instance belongs to the user that created it, and instance names are per user.

## Produce

```sh
p=http://127.0.0.1:8082
vayu topic create events --partitions 3
curl -fsS -H 'Content-Type: application/vnd.kafka.json.v2+json' \
  -d '{"records":[{"key":"user-1","value":{"clicks":3}},{"value":{"clicks":1},"partition":2}]}' \
  "$p/topics/events"
```

The answer lists each record's partition and offset. `POST /topics/{topic}/partitions/{p}`
writes every record to one partition. Records with a key go to the partition the Kafka Java
client would pick (murmur2), so HTTP and Kafka producers keep a key's order. Keyless records
spread over the partitions. Records are acknowledged by all in-sync replicas (`acks=all`).
Each record may carry `headers`: `[{"name":"trace","value":"<base64>"}]`.

The embedded format comes from the Content-Type:

| Content-Type | Keys and values |
| --- | --- |
| `application/vnd.kafka.binary.v2+json` | base64 strings (also `application/json`) |
| `application/vnd.kafka.json.v2+json` | any JSON, stored as JSON text |
| `application/vnd.kafka.avro.v2+json` | Avro, with a schema |
| `application/vnd.kafka.protobuf.v2+json` | Protobuf (the schema's first message), proto3 JSON |
| `application/vnd.kafka.jsonschema.v2+json` | JSON validated against a JSON Schema |

The three schema formats need `--schema-registry` on the same broker. Give the schema with
`value_schema` (and `key_schema`): the proxy registers it under `{topic}-value` (`{topic}-key`)
like a Confluent serializer, or reuses its id. Or give `value_schema_id`. Records are written
in the Confluent wire format, so Confluent and Karapace deserializers read them:

```sh
curl -fsS -H 'Content-Type: application/vnd.kafka.avro.v2+json' -d '{
  "value_schema": "{\"type\":\"record\",\"name\":\"Order\",\"fields\":[{\"name\":\"id\",\"type\":\"long\"},{\"name\":\"note\",\"type\":[\"null\",\"string\"],\"default\":null}]}",
  "records": [{"value": {"id": 1, "note": "gift"}}, {"value": {"id": 2}}]
}' "$p/topics/orders"
```

Avro unions accept a plain value or the Avro JSON form `{"string":"gift"}`. Bytes and fixed
values are strings of characters U+0000 to U+00FF. A record that does not match its schema
rejects the whole request with 422 (`error_code` 42205) before anything is written.

## Consume

```sh
curl -fsS -H 'Content-Type: application/vnd.kafka.v2+json' \
  -d '{"name":"c1","format":"json","auto.offset.reset":"earliest"}' "$p/consumers/analytics"
curl -fsS -X POST -H 'Content-Type: application/vnd.kafka.v2+json' \
  -d '{"topics":["events"]}' "$p/consumers/analytics/instances/c1/subscription"
curl -fsS -H 'Accept: application/vnd.kafka.json.v2+json' \
  "$p/consumers/analytics/instances/c1/records?timeout=3000"
curl -fsS -X DELETE "$p/consumers/analytics/instances/c1"
```

A subscribed instance is a member of its consumer group with the KIP-848 consumer protocol.
The group coordinator assigns partitions, so instances on several brokers share a group with
each other and with Kafka consumers. The group shows in `kafka-consumer-groups.sh` like any
other. `topic_pattern` subscribes by regular expression instead of `topics`.

- `format`: `binary` (default), `json`, `avro`, `protobuf` or `jsonschema`. The `Accept`
  header of a records request must match it.
- `auto.offset.reset`: `earliest` (default) or `latest`, for partitions without a committed offset.
- `auto.commit.enable`: `true` (default) commits the positions after every records request.
  With `false`, commit with `POST .../offsets`: an empty body commits the current positions,
  `{"offsets":[{"topic":"events","partition":0,"offset":41}]}` commits 41 as the last
  record read (the next read starts at 42).
- `consumer.request.timeout.ms`: how long a records request waits for data when none is
  given in `?timeout=` (default 1000, at most 30000). `?max_bytes=` limits one answer.

Other instance endpoints: `GET .../subscription`, `DELETE .../subscription` (leave the group),
`POST/GET .../assignments` (read fixed partitions without group membership), `POST .../positions`
(seek), `POST .../positions/beginning` and `.../positions/end`, and `GET .../offsets` (committed
offsets). An instance unused for 5 minutes leaves its group and is deleted. A proxy holds at most 10,000
instances, 1,000 per user; past that, creating one answers 429 (error code 42901).

## Metadata

| Request | Answer |
| --- | --- |
| `GET /topics` | topic names |
| `GET /topics/{topic}` | configs and partitions |
| `GET /topics/{topic}/partitions[/{p}]` | leader and replicas, with `in_sync` |
| `GET /topics/{topic}/partitions/{p}/offsets` | `beginning_offset` and `end_offset` |
| `GET /brokers` | broker ids |

Errors are JSON with `error_code` and `message`, using the REST Proxy codes (40401 topic not
found, 40402 partition not found, 40403 consumer instance not found, 40902 instance exists,
42205 invalid record, 40801 schema not available).

Prometheus `/metrics` on the admin API (`vayu start --admin`) has `vayu_http_proxy_requests_total`,
`vayu_http_proxy_request_errors_total`, `vayu_http_proxy_records_produced_total` and
`vayu_http_proxy_records_consumed_total`.

## Limits

- No v3 API (cluster administration over HTTP); use the Kafka admin API or [VayuMQ Console](https://github.com/vayumq/console).
- Requests from one user to one broker share one internal connection and run in order.
- Consumer instances live in the broker's memory. After a broker restart, create them again;
  committed offsets are kept in the group.
- A records request holds its instance for up to 30 seconds.
