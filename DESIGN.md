# VayuMQ design

**VayuMQ is a native, open-source, Apache Kafka®-compatible message broker written in Rust.**
It is not a wrapper, a fork or a mirror of Kafka. It speaks the Kafka wire protocol, so existing Kafka apps in any language work by changing one URL. The Kafka protocol codec (`crates/vayumq-protocol`, our maintained copy of kafka-protocol-rs) only encodes and decodes the wire format; server, storage, groups and everything else are VayuMQ's own code.

## Problem statement

Teams stitch together 3–4 separate systems to handle event data:

| Need | Typical tool today |
|---|---|
| Event streaming, logs, replay | Kafka / MSK |
| Database changes into topics (CDC) | Kafka Connect + Debezium (a separate JVM cluster) |
| Delayed jobs: retries, reminders, timeouts | RabbitMQ / Redis / SQS / cron |
| Message schemas | Schema Registry (another service) |

Each one has to be installed, monitored, secured, upgraded and paid for, and each needs its own expertise. Small and mid-size teams, especially in India, don't have those experts. On top of that, default settings in popular brokers can lose acknowledged data on a crash.

AI apps (Nov 2026) make it worse: LLM calls fail and get rate-limited (they need delayed retries), RAG indexes go stale unless database changes flow to the vector DB, and agents need a durable, replayable log of what they did.

## USP

> **VayuMQ: Kafka-compatible streaming, scheduled messages and schemas in one open binary, with database change capture alongside (VayuMQ Connect). Safe by default.**

Short form: **Simple. Fast. Proven.**

- **Simple:** one binary (`vayu`) replaces up to 3 systems; VayuMQ Connect replaces Kafka Connect and Debezium for CDC. Drop-in for Kafka. Small distroless Docker image, no JVM, no tuning.
- **Fast:** Rust, no GC pauses, batches stored as received, pipelined requests with grouped fsyncs.
- **Proven:** every claim is backed by a test anyone can rerun; crash tests and (from v1) millions of simulated failures. No data loss is the core promise.

## License

- AGPL-3.0, with a commercial license for companies that can't use the AGPL. Contributors sign a
  CLA, which is what makes the commercial license possible.
- Third-party code is only adapted from Apache-2.0/MIT projects, with their notices kept in
  [NOTICE](NOTICE).

## Community and Enterprise

Decided 2026-12-20 after comparing Apache Kafka (everything free, Apache-2.0), Confluent (Community
License; charges for RBAC, audit logs, Cluster Linking, tiered storage, self-balancing, schema
validation, its console and operator), Redpanda (own licence with a 50-core limit; 13 paid
features, `src/v/features/enterprise_features.h`) and AutoMQ (whole broker Apache-2.0; charges
for its control plane, migration and support).

**The rule.** Community is everything one team needs to run VayuMQ in production, at any size,
safely: if Apache Kafka gives it away, or it protects data or availability, it is Community.
Enterprise is what an organisation buys on top: control across many clusters and teams,
governance and compliance, cross-region and migration, a commercial licence, support and hosting.

**Promises.**
- Community stays AGPL-3.0, with no node, core or throughput limits, no licence keys and no
  trial that expires.
- A feature released in Community never moves to Enterprise.

The two are separate programs from this code, `vayu` and `vayu-enterprise`: see
[docs/editions.md](docs/editions.md).

| | Community (AGPL-3.0, free) | Enterprise (paid) |
|---|---|---|
| Broker | Kafka protocol, replication, transactions, both consumer group protocols, share groups, quotas, compaction | |
| Storage | Local disk; tiered storage on S3; S3 topics (diskless) | Iceberg topics |
| Operations | Add/remove nodes, reassignment, leader rebalancing, auto-repair, maintenance mode, controlled shutdown, rolling upgrades, recovery when a majority is lost, Helm chart, Kubernetes operator | Continuous load balancing (disk, bytes/s, leaders), leader pinning to zones, plan-and-approve rebalances, fleet view of many clusters |
| Security | TLS, mTLS with principal mapping, SASL PLAIN/SCRAM/OAUTHBEARER, Kerberos (when built), ACLs, topic deletion protection, audit events | SSO and RBAC for people, audit search with SIEM export and long retention, FIPS builds, field-level encryption, multi-tenancy |
| Schemas | Schema Registry (Avro, Protobuf, JSON Schema, compatibility, `_schemas` in Confluent's format) | Schema Registry authorization, broker-side schema validation |
| Data movement | Postgres and MySQL CDC (VayuMQ Connect, a separate program), HTTP Proxy, works with Kafka Connect and MirrorMaker 2 | Oracle, SQL Server and DB2 CDC; offset-preserving migration and cluster linking; multi-region replication |
| Built-ins | Scheduled topics, HTTP admin API (`/metrics`), MCP server; web console as a separate program | |
| Business | Community support (GitHub, Discord) | Commercial licence (no AGPL obligations), support with response times, BYOC, managed cloud, Indian compliance pack (RBI/SEBI) |

## How we build

- **Study the proven implementation first.** Before designing a part, we read how Apache Kafka (and
  where useful Apache Iggy, Tansu, openraft, SlateDB, AutoMQ) solves it, and the code names the
  Kafka class it follows, so the two can be read side by side.

## Architecture

| Part | File | Based on |
|---|---|---|
| TCP server, framing, pipelined dispatch, ApiVersions, Metadata, CreateTopics | `src/server.rs` | Kafka `SocketServer` / `KafkaApis` |
| Log storage: segments, sparse `.index`/`.timeindex`, retention, checkpointed recovery; Produce, Fetch, ListOffsets, idempotent producers | `src/data.rs` | Kafka `LogSegment`, `OffsetIndex`, `UnifiedLog`, `LogLoader`; Iggy segments |
| Transactions: coordinator (InitProducerId, AddPartitionsToTxn, AddOffsetsToTxn, EndTxn, Describe/ListTransactions), markers, KIP-890 verification and TV2, LSO / read_committed, producer-id expiry | `src/txn.rs`, `src/txn/state.rs`, `src/data/producer_state.rs` | Kafka `TransactionCoordinator`, `TransactionStateManager`, `TransactionMarkerChannelManager`, `AddPartitionsToTxnManager`, `ProducerStateManager`, `ProducerAppendInfo` |
| MCP server: tools over its own any-Kafka client, audit log, masking, cluster health and group diagnosis | `src/mcp.rs`, `src/mcp/` | MCP specification 2025-11-25 (tools, security best practices); Kafka `TopicCommand` partition-health definitions, `ConsumerGroupCommand` |
| Consumer group coordinator (classic protocol) and durable offsets | `src/group.rs`, `src/group/offsets.rs` | Kafka `GroupMetadataManager`, `ClassicGroup`, `OffsetMetadataManager`; Iggy gateway |
| Log compaction: background cleaner, offset map, crash-safe `.cleaned`/`.swap` replacement, tombstones | `src/data/compact.rs` | Kafka `LogCleaner`, `LogCleanerManager`, `Cleaner`, `SkimpyOffsetMap`, `LocalLog.replaceSegments` |
| Security: listeners (PLAINTEXT/SSL/SASL_PLAINTEXT/SASL_SSL, rustls), SASL PLAIN + SCRAM-SHA-256/512, ACLs + Create/Describe/DeleteAcls, SCRAM user APIs, HTTP Basic login for the HTTP servers | `src/auth/` | Kafka `SaslServerAuthenticator`, `ScramSaslServer`, `ScramFormatter`, `StandardAuthorizer`, `AclApis`, `KafkaApis` checks; Iggy `kafka_wire/sasl.rs` (Apache-2.0) |
| Admin APIs: DescribeConfigs, IncrementalAlterConfigs, DeleteTopics, CreatePartitions, DescribeCluster | `src/admin.rs` | Kafka message specs, Tansu config handling |
| `vayu` CLI (start, topic, produce, consume, bench, version) and its minimal Kafka client | `src/main.rs`, `src/cli.rs`, `crates/vayumq-client`, `src/bench.rs` | Kafka tools, Iggy bench, OMB metrics |
| HTTP admin API (`vayu start --admin`): Prometheus `/metrics`, node overview, scheduler state and 1 s live samples, read-only | `src/admin_api.rs`, `src/metrics.rs` | Redpanda Admin API |
| Kafka message encode/decode | `crates/vayumq-protocol` (our copy of kafka-protocol-rs, MIT/Apache) | vendored, see its README |
| Replication: Raft metadata quorum (openraft), Kafka-style ISR / high watermark / leader epochs, failover, replicated consumer groups (docs/replication.md) | `src/cluster.rs`, `src/cluster/` (`apis.rs` reassignment and elections, `cli.rs` `vayu cluster`), `src/data/replica.rs`, `src/data/disk.rs` | KRaft `ReplicationControlManager`, `Partition.scala`, `ReplicaFetcherThread`, `LeaderEpochFileCache`, `ReassignPartitionsCommand`, `ReplicationQuotaManager` |
| Tiered storage: copy closed segments to S3, remote reads and retention, metadata in Raft (docs/tiered-storage.md) | `src/data/remote.rs`, `Cmd::RemoteLog` in `src/cluster/meta.rs` | `RemoteLogManager`, `TopicBasedRemoteLogMetadataManager`, `RemoteLogSegmentState`, `UnifiedLog` local retention, `LogConfig` remote validation |
| S3 topics (`vayu.storage=s3`): records in the object store, not replicated; shared objects per broker, offsets assigned by a Raft commit, any broker serves any partition (docs/s3-topics.md) | `src/data/s3.rs`, `Cmd::S3` and `Meta::s3` in `src/cluster/meta.rs` | KIP-1150/1163/1164 (WAL segment, batch coordinator commit, orphan scan); AutoMQ `S3Storage`, `CommitStreamSetObjectRequest`, `CompactionManager`; Tansu `produced_batches.rs` |

Compatibility target: Kafka 4.x clients (KRaft era).

Storage modes, chosen per topic: **local** (local disk, replicated, fsync before ack) and **s3**
(the object store, hundreds of ms per produce, no replication traffic). One topic cannot be both.

### S3 topics (since 0.9, metadata level 12)

Kafka's KIP-1150 diskless topics, in VayuMQ's own form. Full description, failure table, numbers
and limits: [docs/s3-topics.md](docs/s3-topics.md).

- **Write path** (KIP-1163 WAL segment; AutoMQ `S3Storage` delta upload): every broker takes
  produce for any S3 partition, validates each batch as the local log would
  (`partition::prepare`, Kafka's `LogValidator`), and collects batches of all partitions for
  250 ms or 8 MiB into one object per broker, grouped by partition. One upload, then one commit,
  at a time per broker, so one connection's batches are committed in order.
- **Offsets** (KIP-1164 `DisklessCommitFile`; AutoMQ `CommitStreamSetObjectRequest`): the commit
  is a Raft metadata command. Applying it on every node, in log order, assigns offsets, runs the
  idempotent producer checks (Kafka's `ProducerAppendInfo.checkSequence`, five batches kept as
  `ProducerStateEntry`, as Tansu's `produced_batches.rs` keeps them in object-store metadata)
  and records index entries: offsets to (object, byte range). The Raft log is the batch
  coordinator: no second log, no new service.
- **Ack:** only after the PUT returned and the commit was applied on the answering broker.
- **Read path** (KIP-1163 fetch: find batches, ranged GET, offsets written in): any broker reads
  its applied copy of the index, GETs the object (cached whole, one GET for all its partitions)
  or a range of a merged one, and sets each batch's base offset. Consumers with `client.rack` are
  sent to a broker in their rack (KIP-392).
- **Upkeep** (KIP-1165 merging; AutoMQ `CompactionManager`; KIP-1164 file cleaner and orphan
  scan): small entries are merged per partition (compare-and-set command), retention drops
  entries, objects whose live bytes reach 0 are deleted after a grace period, and orphans
  (uploaded, never committed) are swept after a sweep mark in the metadata makes their commit
  impossible.
- **Fencing:** offsets are only ever assigned by applying the Raft log, so a broker cut off from
  the majority can't commit; there are no partition leaders or epochs to fence.
- **Not in v1:** transactions (refused with INVALID_RECORD), compaction, share groups, producer
  rack routing. See the limits in the doc.

## Roadmap

| Stage | Scope |
|---|---|
| **0.1** (first release) | Kafka 4.x wire protocol (produce/fetch, idempotent producers, classic consumer groups, admin and ACL APIs); segments, retention, compaction; TLS, SASL PLAIN/SCRAM, ACLs; **scheduled topics**; **built-in Postgres CDC**; **web console** (built in, and standalone for Apache Kafka and Redpanda); **MCP server** (any Kafka cluster; search, health and group diagnosis; masking; audit log); **transactions and exactly-once** (KIP-890 TV2 and TV1, read_committed, producer-id expiry); **KIP-848 consumer protocol** (server-side assignors, online upgrade and downgrade with classic groups); **share groups** (KIP-932 queues, read_committed); **3-node replication** (Raft metadata quorum, ISR, leader epochs, failover; users and ACLs replicated; mutual TLS between nodes); **cluster operations** (add/remove nodes, throttled reassignment, leader election and rebalancing, OffsetForLeaderEpoch, DescribeTopicPartitions, rolling-upgrade checks, disk-full guard); `vayu` CLI and bench; crash, failover and fuzz tests; 5-client compatibility suite |
| **0.2** | **DeleteRecords** and **OffsetDelete** (Kafka Streams purging, `--delete-offsets`); retry backoff for share groups; console: delete records and group offsets, partition moves, diagnostics bundle; built-in console on a cluster reaches every node (request forwarding); Kafka Streams exactly-once and N-1 rolling-upgrade tests |
| **0.3** | Scheduled topics and built-in Postgres CDC in cluster mode; leader leases for client reads and writes; Helm chart; Prometheus lag, ISR and replication metrics with a Grafana dashboard; SASL/OAUTHBEARER; audit events; Kafka ACL semantics on every resource type with CIDR hosts; connection limits and `connection_creation_rate` IP quotas; Jepsen's Kafka test suite in the repo |
| **0.4** | Partitioned `__consumer_offsets` and `__transaction_state` with compaction; rack-aware replica placement (`--broker-rack`); replacing a node that lost its disk; CLI retries across leader changes; rolling upgrade 0.2 -> 0.3 -> 0.4 and rollback tested; follower fetching (KIP-392); controlled shutdown; auto-repair of a broker that stays down (`--auto-repair-after-secs`); a bound on request memory; incremental fetch sessions (KIP-227); startup checks and a crash record |
| **0.5** | **Schema Registry** (Confluent-compatible REST API, Avro/Protobuf/JSON Schema with compatibility checks, stored in `_schemas` in Confluent's format); **HTTP Proxy** (produce and consume over REST); recovering a partition that lost its majority; `ssl.principal.mapping.rules`; maintenance mode; cancelling a decommission; a Schemas page in the console; Kafka Connect, MirrorMaker 2 and Kafka Streams end to end. Tested across 3 separate servers on AWS (kill -9, network cuts, restarts: 0 lost). Still to do: a multi-day soak |
| **0.6** | The web console, Postgres CDC and the Helm chart move to their own programs, and MCP to its own process (`vayu mcp`); read-only HTTP admin API (`vayu start --admin`) for `/metrics`; topic `compression.type` |
| **0.7** | Broker-only nodes (`add-node --broker-only`); several data dirs per broker (`--data-dirs`); SASL GSSAPI (Kerberos); `request_percentage` and `controller_mutation_rate` client quotas; delegation tokens; eligible leader replicas (KIP-966); journal durability log (`--durability-log journal`) |
| **0.8** | Kafka Streams groups (KIP-1071); tiered storage on S3 (KIP-405, `--remote-storage-bucket`); named listeners with their own advertised addresses; less CPU per byte with acks=all; compat suite with Java clients 2.8 to 3.7 and librdkafka 1.9 |
| **0.9** (now) | S3 topics (`vayu.storage=s3`, KIP-1150 diskless topics); automatic `min.insync.replicas` that Terraform plans cleanly; `-b` takes several addresses; docs at docs.vayumq.com |
| **Next** | S3 topics v2 (transactions, producer rack routing, pipelined uploads); Kubernetes operator; deterministic simulation testing; scheduled delivery for share groups; MCP over OAuth for remote agents |
| **Then** | Topic deletion protection; cluster self-test (disk and network); migration tool; MySQL CDC; large payloads (claim-check to S3); an independent Jepsen analysis (we run Jepsen's test suite ourselves: [results](tests/jepsen/README.md)) |
| **Enterprise** | See [Community and Enterprise](#community-and-enterprise) |

## New features beyond Kafka

### Scheduled topics (delayed delivery)

A message is delivered to its target topic at a chosen time: payment retries, reminders, order timeouts. Kafka, Redpanda and AutoMQ don't have this; Pulsar (`deliverAt`), RabbitMQ (plugin) and SQS (max 15 min) do.

- No new SDK: the producer sends to `vayu.schedule` with standard Kafka headers `vayu-deliver-at` (timestamp) and `vayu-target` (topic). Any Kafka client can do this today.
- Must survive crashes (durable schedule store), never deliver twice (idempotent move), and scale to millions of pending messages (time-bucketed index, not one timer each).
- Study first: Pulsar's delayed delivery tracker design, Kafka's timing wheel (`server-common/.../timer`).

### CDC (change data capture)

Database changes stream into topics with VayuMQ Connect, a separate program that works with any Kafka-compatible cluster. Until 0.5 it was built into the broker; [docs/cdc.md](docs/cdc.md) covers moving.

- Debezium on Kafka Connect also works (verified for Postgres and MySQL); VayuMQ Connect is the simpler option: no Connect cluster, no JVM.
- Postgres (logical replication, pgoutput) today; MySQL (binlog) is planned. Enterprise: Oracle, SQL Server, DB2, which banks run.

### MCP server

`vayu mcp` (stdio, or Streamable HTTP with `--http`) exposes Model Context Protocol tools so AI agents can list/create topics, produce, consume from an offset or time, and inspect consumer lag. It runs as its own process, a Kafka client of any cluster, never inside the broker. Study first: the official MCP specification and SDKs, Confluent's open-source MCP server tool set (behaviour only). Safe by default: read-only unless write tools are enabled explicitly.

### Web console

A modern, very lightweight UI that runs as its own program, like Redpanda Console; the broker carries no UI. Since 0.6 it is its own program (`vayu-console`), and each broker serves what the Kafka protocol does not carry (Prometheus `/metrics`, scheduler state, live samples) on its read-only admin API, `vayu start --admin`.

### Large payloads (claim-check), planned

Messages above a size threshold are stored in S3-compatible storage and replaced by a reference; consumers using `vayu` (and a small serializer for popular clients) get the original bytes transparently. Use cases: images, audio, documents for AI pipelines. Study first: the claim-check pattern as implemented in existing Kafka serializers.

## Testing: proof, not promises

Every claim we make must be backed by a test anyone can rerun.

1. **Unit tests** (`cargo test`): storage, segments, retention, recovery, idempotence, group state machine, offset persistence, client encoding.
2. **Client compatibility matrix** (`compat/run.sh`): Java, Kafka CLI, Python (librdkafka), Go (franz-go), Node (kafkajs) run the same scenarios against VayuMQ and against real Apache Kafka as a baseline.
3. **Crash tests:** kill -9 the broker repeatedly during heavy writes, restart, verify every acknowledged message is present exactly once and in order.
4. **Protocol fuzzing:** random, truncated and mutated frames must never crash or hang the broker.
5. **Head-to-head scoreboard** (`bench/`): compatibility, throughput/latency, crash safety and footprint against Kafka, Redpanda, AutoMQ, Nisshi and Iggy on the same hardware. Check each competitor's license for benchmark-publication limits before publishing.
6. **Deterministic simulation** (v1): the whole cluster runs in a simulated world with injected crashes, network splits and disk faults, millions of runs, reproducible from a seed.
7. **Jepsen** (v2): independent correctness testing, report published.
8. **Benchmarks:** built-in `vayu bench` plus OpenMessaging Benchmark with full configs and 12h+ runs.

## Rules

- Never lose acknowledged data. Safe defaults (fsync before ack).
- Verify, never assume: every feature, number and claim is checked by running it (tests, real clients, real databases) before it ships or is written down.
- Simple to install, simple to run, simple to maintain: one binary, sane defaults, no required tuning, no extra services. If a feature adds operational complexity, it needs a very good reason.
- Only advertise an API version once its handler is real and tested.
- Match Kafka's validation rules exactly (for example one record batch per partition per produce).
- Mark deliberate shortcuts with `// Limit: <limit>, <upgrade path>`.
