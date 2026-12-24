# vayumq-client

The small async Apache Kafka® protocol client that VayuMQ's own tools use: the `vayu` CLI and
`vayu mcp`, VayuMQ Console (`vayu-console`) and VayuMQ Connect (`vayu-connect`). One connection
per `Conn`, ApiVersions negotiation, TLS (rustls) and SASL PLAIN / SCRAM-SHA-256/512,
RecordBatch v2 encode and decode, the request helpers those tools need (including read_committed fetch and ListOffsets), and a
transactional producer (KIP-98) for exactly-once writes (`txn::TxnProducer`).

It is not a general-purpose Kafka client: there is no partitioner and no batching, and only
the transactional producer finds partition leaders itself; with `Conn` the caller picks the
broker and partition.

Licensed under AGPL-3.0-only, like the rest of VayuMQ.
