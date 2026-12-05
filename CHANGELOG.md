# Changelog

All notable changes to VayuMQ are listed here. The format follows
[Keep a Changelog](https://keepachangelog.com/en/1.1.0/), and versions follow
[Semantic Versioning](https://semver.org/spec/v2.0.0.html) (pre-1.0: a minor version may break things).

## [Unreleased]

## [0.1.0] - 2026-12-04

First public release.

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
- **Replication** (`vayu start --node-id N --peers ...`): Raft metadata quorum, Kafka-style ISR,
  high watermark and leader epochs, acks=all failover with no acked record lost (`tests/failover.sh`).
  Users and ACLs replicate through Raft; node-to-node traffic can be mutual TLS.
- **Cluster operations**: add and remove nodes (`vayu cluster add-node|remove-node|status`;
  removal drains the node first), partition reassignment with `kafka-reassign-partitions.sh`
  (throttled, never slowing acks=all), preferred and unclean leader election
  (`kafka-leader-election.sh`) and automatic leader rebalancing, rolling-upgrade checks, and a
  disk-full guard (`--min-free-disk-bytes`). Proven under kill -9 mid-move (`tests/cluster-ops.sh`).
- **Transactions and exactly-once**: transactional producers (KIP-890 transactions V2, and V1 for
  older clients), read_committed consumers, `kafka-transactions.sh` list/describe, producer-id expiry
  (`producer.id.expiration.ms`); on a single node and in a cluster.
- **KIP-848 consumer protocol**: `group.protocol=consumer` clients (Java 4.x, librdkafka), with the
  uniform and range server-side assignors, ConsumerGroupDescribe, and online upgrade and downgrade between classic and consumer groups
  (rolling restart onto `group.protocol=consumer` without downtime).
- **Share groups (queues, KIP-932)**: `KafkaShareConsumer` and `kafka-share-groups.sh`; per-record
  acknowledge (accept, release, reject), delivery limits, read_committed; state survives coordinator
  and leader failover.
- **MCP**: works with any Kafka-compatible cluster (requests go to partition leaders and group
  coordinators); new tools search_messages, cluster_health, diagnose_group, reset_group_offsets;
  console masking rules apply; audit log (`--audit-log`, `--mcp-audit-log`); delete_topic needs a
  confirmation.
- **Signed releases**: binaries and the image carry build-provenance attestations and an SBOM
  (`gh attestation verify`).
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

- Scheduled topics and CDC run on a single node only; every node is a Raft voter; one log
  directory per broker; rebalancing counts partitions, not load. Do not run critical production workloads on it yet.
- Share groups have no scheduled (delayed) delivery yet.

[Unreleased]: https://github.com/vayumq/vayumq/compare/v0.1.0...HEAD
[0.1.0]: https://github.com/vayumq/vayumq/releases/tag/v0.1.0
