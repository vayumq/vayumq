# VayuMQ design

**VayuMQ is a native, open-source, Kafka-compatible message broker written in Rust.**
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

> **VayuMQ: all your event data in one open binary. Kafka-compatible streaming, scheduled messages, database change capture and schemas, safe by default.**

Short form: **Simple. Fast. Proven.**

- **Simple:** one binary (`vayu`) replaces up to 4 systems. Drop-in for Kafka. Small distroless Docker image, no JVM, no tuning.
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

| | Community (AGPL-3.0, free) | Enterprise (paid) |
|---|---|---|
| Broker | Kafka protocol, replication, transactions, both consumer group protocols, share groups, quotas, compaction | |
| Storage | Local disk; tiered storage on S3 | Iceberg topics |
| Operations | Add/remove nodes, reassignment, leader rebalancing, auto-repair, maintenance mode, controlled shutdown, rolling upgrades, recovery when a majority is lost, Helm chart, Kubernetes operator | Continuous load balancing (disk, bytes/s, leaders), leader pinning to zones, plan-and-approve rebalances, fleet view of many clusters |
| Security | TLS, mTLS with principal mapping, SASL PLAIN/SCRAM/OAUTHBEARER, Kerberos (when built), ACLs, topic deletion protection, audit events | SSO and RBAC for people, audit search with SIEM export and long retention, FIPS builds, field-level encryption, multi-tenancy |
| Schemas | Schema Registry (Avro, Protobuf, JSON Schema, compatibility, `_schemas` in Confluent's format) | Schema Registry authorization, broker-side schema validation |
| Data movement | Postgres and MySQL CDC, HTTP Proxy, works with Kafka Connect and MirrorMaker 2 | Oracle, SQL Server and DB2 CDC; offset-preserving migration and cluster linking; multi-region replication |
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
| MCP server: tools over the console's any-Kafka client, audit log, masking, cluster health and group diagnosis | `src/mcp.rs`, `src/mcp/` | MCP specification 2025-11-25 (tools, security best practices); Kafka `TopicCommand` partition-health definitions, `ConsumerGroupCommand` |
| Consumer group coordinator (classic protocol) and durable offsets | `src/group.rs`, `src/group/offsets.rs` | Kafka `GroupMetadataManager`, `ClassicGroup`, `OffsetMetadataManager`; Iggy gateway |
| Log compaction: background cleaner, offset map, crash-safe `.cleaned`/`.swap` replacement, tombstones | `src/data/compact.rs` | Kafka `LogCleaner`, `LogCleanerManager`, `Cleaner`, `SkimpyOffsetMap`, `LocalLog.replaceSegments` |
| Security: listeners (PLAINTEXT/SSL/SASL_PLAINTEXT/SASL_SSL, rustls), SASL PLAIN + SCRAM-SHA-256/512, ACLs + Create/Describe/DeleteAcls, SCRAM user APIs, console login | `src/auth/` | Kafka `SaslServerAuthenticator`, `ScramSaslServer`, `ScramFormatter`, `StandardAuthorizer`, `AclApis`, `KafkaApis` checks; Iggy `kafka_wire/sasl.rs` (Apache-2.0) |
| Built-in Postgres CDC (`vayu cdc add`): pgoutput logical replication, consistent exported snapshot, Debezium-compatible JSON, exactly-once via per-record position headers | `src/cdc/` | Postgres protocol docs; Debezium `PgOutputMessageDecoder`, `PostgresChangeRecordEmitter`, `WalPositionLocator` (Apache-2.0) |
| Admin APIs: DescribeConfigs, IncrementalAlterConfigs, DeleteTopics, CreatePartitions, DescribeCluster | `src/admin.rs` | Kafka message specs, Tansu config handling |
| `vayu` CLI (start, topic, produce, consume, bench, version) and its minimal Kafka client | `src/main.rs`, `src/cli.rs`, `crates/vayumq-client`, `src/bench.rs` | Kafka tools, Iggy bench, OMB metrics |
| Web console: a separate program for any Kafka-compatible cluster (`vayu console -b host:9092`, being rewritten as vayumq/console; VayuMQ / Apache Kafka / Redpanda, several clusters switchable). Live traffic over SSE, topics (partitions, config editing), message browser (server-side filters, live tail, export), produce, groups/lag with offset reset (dry-run preview), brokers, ACL editor, Settings (clusters, display, server-side data masking) in a 0600 TOML file; enterprise hook trait (`docs/enterprise-console.md`) | `src/console.rs` (HTTP, auth, routing, settings API), `src/console/{remote,ops,settings}.rs` (Kafka-protocol backend, scan/reset/ACL logic, settings + masking), `ui/` (Preact + htm vendored, no build step) | Kafka UI (Kafbat) and AKHQ screens; MCP HTTP safety model |
| HTTP admin API (`vayu start --admin`): Prometheus `/metrics`, node overview, scheduler state and 1 s live samples, read-only | `src/admin_api.rs`, `src/metrics.rs` | Redpanda Admin API |
| Kafka message encode/decode | `crates/vayumq-protocol` (our copy of kafka-protocol-rs, MIT/Apache) | vendored, see its README |
| Replication: Raft metadata quorum (openraft), Kafka-style ISR / high watermark / leader epochs, failover, replicated consumer groups (docs/replication.md) | `src/cluster.rs`, `src/cluster/` (`apis.rs` reassignment and elections, `cli.rs` `vayu cluster`), `src/data/replica.rs`, `src/data/disk.rs` | KRaft `ReplicationControlManager`, `Partition.scala`, `ReplicaFetcherThread`, `LeaderEpochFileCache`, `ReassignPartitionsCommand`, `ReplicationQuotaManager` |

Compatibility target: Kafka 4.x clients (KRaft era).

Storage modes (later, chosen per topic): **fast** (local disk + Raft) and **cheap** (S3, higher latency). One topic cannot be both.

## Roadmap

| Stage | Scope |
|---|---|
| **0.1** (first release) | Kafka 4.x wire protocol (produce/fetch, idempotent producers, classic consumer groups, admin and ACL APIs); segments, retention, compaction; TLS, SASL PLAIN/SCRAM, ACLs; **scheduled topics**; **built-in Postgres CDC**; **web console** (built in, and standalone for Apache Kafka and Redpanda); **MCP server** (any Kafka cluster; search, health and group diagnosis; masking; audit log); **transactions and exactly-once** (KIP-890 TV2 and TV1, read_committed, producer-id expiry); **KIP-848 consumer protocol** (server-side assignors, online upgrade and downgrade with classic groups); **share groups** (KIP-932 queues, read_committed); **3-node replication** (Raft metadata quorum, ISR, leader epochs, failover; users and ACLs replicated; mutual TLS between nodes); **cluster operations** (add/remove nodes, throttled reassignment, leader election and rebalancing, OffsetForLeaderEpoch, DescribeTopicPartitions, rolling-upgrade checks, disk-full guard); `vayu` CLI and bench; crash, failover and fuzz tests; 5-client compatibility suite |
| **0.2** | **DeleteRecords** and **OffsetDelete** (Kafka Streams purging, `--delete-offsets`); retry backoff for share groups; console: delete records and group offsets, partition moves, diagnostics bundle; built-in console on a cluster reaches every node (request forwarding); Kafka Streams exactly-once and N-1 rolling-upgrade tests |
| **0.3** | Scheduled topics and built-in Postgres CDC in cluster mode; leader leases for client reads and writes; Helm chart; Prometheus lag, ISR and replication metrics with a Grafana dashboard; SASL/OAUTHBEARER; audit events; Kafka ACL semantics on every resource type with CIDR hosts; connection limits and `connection_creation_rate` IP quotas; Jepsen's Kafka test suite in the repo |
| **0.4** | Partitioned `__consumer_offsets` and `__transaction_state` with compaction; rack-aware replica placement (`--broker-rack`); replacing a node that lost its disk; CLI retries across leader changes; rolling upgrade 0.2 -> 0.3 -> 0.4 and rollback tested; follower fetching (KIP-392); controlled shutdown; auto-repair of a broker that stays down (`--auto-repair-after-secs`); a bound on request memory; incremental fetch sessions (KIP-227); startup checks and a crash record |
| **0.5** (now) | **Schema Registry** (Confluent-compatible REST API, Avro/Protobuf/JSON Schema with compatibility checks, stored in `_schemas` in Confluent's format); **HTTP Proxy** (produce and consume over REST); recovering a partition that lost its majority; `ssl.principal.mapping.rules`; maintenance mode; cancelling a decommission; a Schemas page in the console; Kafka Connect, MirrorMaker 2 and Kafka Streams end to end; Jepsen on 0.4. Tested across 3 separate servers on AWS (kill -9, network cuts, restarts: 0 lost). Still to do: a multi-day soak |
| **0.6** | Tiered storage on S3; Kubernetes operator; deterministic simulation testing; scheduled delivery for share groups; MCP over OAuth for remote agents |
| **Then** | Kerberos (GSSAPI); topic deletion protection; Request-time and controller mutation quotas; cluster self-test (disk and network); migration tool; MySQL CDC; large payloads (claim-check to S3); an independent Jepsen analysis (we run Jepsen's test suite ourselves: [results](tests/jepsen/README.md)) |
| **Enterprise** | See [Community and Enterprise](#community-and-enterprise) |

## New features beyond Kafka

### Scheduled topics (delayed delivery)

A message is delivered to its target topic at a chosen time: payment retries, reminders, order timeouts. Kafka, Redpanda and AutoMQ don't have this; Pulsar (`deliverAt`), RabbitMQ (plugin) and SQS (max 15 min) do.

- No new SDK: the producer sends to `vayu.schedule` with standard Kafka headers `vayu-deliver-at` (timestamp) and `vayu-target` (topic). Any Kafka client can do this today.
- Must survive crashes (durable schedule store), never deliver twice (idempotent move), and scale to millions of pending messages (time-bucketed index, not one timer each).
- Study first: Pulsar's delayed delivery tracker design, Kafka's timing wheel (`server-common/.../timer`).

### Built-in CDC (change data capture)

Database changes stream into topics without running a Kafka Connect cluster: `vayu cdc add postgres://... --tables orders,payments`.

- Debezium on Kafka Connect also works (verified for Postgres and MySQL); built-in CDC is the simpler option: no Connect cluster, no JVM.
- Postgres (logical replication, pgoutput) is built in today; MySQL (binlog) is planned. Enterprise: Oracle, SQL Server, DB2, which banks run.
- Snapshot then stream, Debezium-compatible JSON, exactly once across crashes; details in [docs/cdc.md](docs/cdc.md).

### MCP server

`vayu mcp` (stdio, or Streamable HTTP with `--http`) exposes Model Context Protocol tools so AI agents can list/create topics, produce, consume from an offset or time, and inspect consumer lag. It runs as its own process, a Kafka client of any cluster, never inside the broker. Study first: the official MCP specification and SDKs, Confluent's open-source MCP server tool set (behaviour only). Safe by default: read-only unless write tools are enabled explicitly.

### Web console

A modern, very lightweight UI that runs as its own program, like Redpanda Console; the broker carries no UI. Since 0.6 it is being rewritten in a separate repository (vayumq/console), and each broker serves what the Kafka protocol does not carry (Prometheus `/metrics`, scheduler state, live samples) on its read-only admin API, `vayu start --admin`.

- Lightweight: no heavy SPA framework; small bundle (target under 200 KB), fast on low-end laptops and phones; live updates over Server-Sent Events.
- Modern look: clean, light and dark themes, keyboard-first, saffron accent from the logo.
- Screens: topics, message browser (search by key, time, offset), consumer groups and lag, live throughput, scheduled messages, MCP/agent activity, and broker health (including crash-safety status).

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
