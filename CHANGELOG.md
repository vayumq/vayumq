# Changelog

All notable changes to VayuMQ are listed here. The format follows
[Keep a Changelog](https://keepachangelog.com/en/1.1.0/), and versions follow
[Semantic Versioning](https://semver.org/spec/v2.0.0.html) (pre-1.0: a minor version may break things).

## [Unreleased] - 0.1.0

First public release. Single node.

### Added

- **Kafka wire protocol** for Kafka 4.x clients: Produce, Fetch, Metadata, ApiVersions, ListOffsets,
  CreateTopics, DeleteTopics, CreatePartitions, DescribeConfigs, IncrementalAlterConfigs,
  DescribeCluster, DescribeLogDirs, DescribeClientQuotas, InitProducerId (idempotent producers),
  SaslHandshake/SaslAuthenticate, Create/Describe/DeleteAcls, Describe/AlterUserScramCredentials, and the classic consumer group protocol
  (FindCoordinator, JoinGroup, SyncGroup, Heartbeat, LeaveGroup, OffsetCommit, OffsetFetch,
  ListGroups, DescribeGroups, DeleteGroups). Verified with the Java client, the Kafka CLI tools,
  librdkafka (Python), franz-go and kafkajs: 25/25 scenarios pass (`compat/`).
- **Storage**: segment files with sparse offset and time indexes, fsync before every ack (group
  commit), checkpointed crash recovery, size and time retention, produce validation in Kafka's
  order with Kafka's error codes, gzip/snappy/lz4/zstd batches.
- **Log compaction** with tombstones and a crash-safe segment swap; Kafka Connect runs on it
  (its internal topics are compacted).
- **Scheduled topics**: produce to `vayu.schedule` with a `vayu-target` and a `vayu-deliver-at` or
  `vayu-deliver-after` header, from any Kafka client; delivered once, also across crashes.
- **Built-in Postgres CDC** (`vayu cdc add|list|remove`): consistent snapshot plus pgoutput
  streaming into topics as Debezium-compatible JSON, exactly once across broker crashes.
- **Security**: PLAINTEXT, SSL, SASL_PLAINTEXT and SASL_SSL listeners (rustls, optional mTLS);
  SASL PLAIN and SCRAM-SHA-256/512; Kafka-style ACLs (`vayu acl`, `kafka-acls.sh`); SCRAM user APIs.
- **Web console**, built in (`vayu start --console`) or standalone for any Kafka-compatible
  cluster (`vayu console`, Apache Kafka and Redpanda too): live traffic, topics and config editing,
  message browser with live tail, produce, consumer lag and offset reset with dry run, brokers,
  ACL editor, data masking, login. Prometheus `/metrics`.
- **MCP server** (`vayu mcp`, `vayu start --mcp`) so AI agents can list, read and (when allowed)
  write topics; read-only by default.
- **`vayu` CLI**: `start`, `topic`, `produce`, `consume`, `user`, `acl`, `cdc`, `console`, `mcp`,
  `bench` (load test any Kafka-compatible broker), `version`.
- Docker image (distroless, non-root), `install.sh`, documentation site (separate repo, vayumq.github.io).
- Proof suite: unit and property tests, protocol fuzzer, kill -9 crash test, client compatibility
  matrix, Kafka Connect and Debezium end-to-end runs (`docs/proof/`).

### Known limits

- Single node: no replication yet. Do not run critical production workloads on it yet.
- No transactions (exactly-once producers across partitions) and no KIP-848 consumer protocol yet.

[Unreleased]: https://github.com/vayumq/vayumq/commits/main
