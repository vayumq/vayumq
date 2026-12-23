# vayumq-client

The small async Kafka-protocol client that VayuMQ's own tools use: the `vayu` CLI, the web
console and the CDC connector. One connection per `Conn`, ApiVersions negotiation, TLS
(rustls) and SASL PLAIN / SCRAM-SHA-256/512, RecordBatch v2 encode and decode, and the
request helpers those tools need.

It is not a general-purpose Kafka client: there is no partitioner, no batching and no
leader routing; callers pick the broker and partition themselves.

Licensed under AGPL-3.0-only, like the rest of VayuMQ.
