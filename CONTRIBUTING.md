# Contributing to VayuMQ

VayuMQ is a Kafka-compatible broker written from scratch in Rust. Almost every part has a
counterpart in Apache Kafka, and the code names that counterpart so you can read the two side by
side. This page is the map.

## Before you start

- **CLA.** VayuMQ is AGPL-3.0 and also sold under a commercial license, so every contributor signs
  the [Contributor License Agreement](CLA.md) once, before the first pull request is merged: you
  keep your copyright, and Cubiconix Technologies Private Limited may ship your change under both
  licenses. The CLA bot asks on your first pull request; you sign by replying with one comment.
  Contributing for your employer? See the [Corporate CLA](CORPORATE_CLA.md).
- **Branches.** Work happens on `dev`; open pull requests against `dev`. `main` holds released
  code only: `dev` is merged into it and tagged for each release.
- Bigger changes: open an issue or a discussion first, so we can agree on the approach.
- Security problems: never in a public issue; see [SECURITY.md](SECURITY.md).
- Be kind: [Code of Conduct](CODE_OF_CONDUCT.md).

## Dev setup

You need Rust (the version is pinned in `rust-toolchain.toml`; [rustup](https://rustup.rs) installs
it on first build), and Docker for the compatibility and crash tests.

```sh
cargo build --release              # target/release/vayu
target/release/vayu start --data-dir /tmp/vayu-dev --admin   # broker on :9092, /metrics on http://127.0.0.1:9644
```

Optional helpers: [`just`](https://github.com/casey/just) (`just` lists the tasks in `justfile`),
[`cargo-deny`](https://github.com/EmbarkStudios/cargo-deny) and [`typos`](https://github.com/crate-ci/typos),
which CI runs as well. Before you push:

```sh
cargo fmt --all
cargo clippy --all-targets --locked -- -D warnings
CARGO_INCREMENTAL=0 cargo test --release --locked
```

New source files start with the two-line SPDX header used everywhere else
(`// SPDX-License-Identifier: AGPL-3.0-only` and `// Copyright (c) 2026 Cubiconix Technologies Private Limited`).

## Code map

| File | What it does | Kafka equivalent |
|---|---|---|
| `src/main.rs` | CLI parsing (`vayu start`, `topic`, `produce`, ...), wires the broker together | `kafka.Kafka`, `KafkaRaftServer` |
| `src/server.rs` | TCP/TLS listeners, request framing, pipelined dispatch, ApiVersions, Metadata, CreateTopics | `SocketServer`, `KafkaApis`, `ControllerApis.createTopics` |
| `src/data.rs` | Topic registry (`Store`), retention/checkpoint task, Produce/Fetch/ListOffsets/InitProducerId handlers | `LogManager`, `ReplicaManager`, `KafkaApis` data path |
| `src/data/partition.rs` | One partition: append, fsync + high watermark, read, retention, crash recovery | `UnifiedLog`, `LocalLog`, `LogLoader` |
| `src/data/segment.rs` | Segment files, sparse offset/time indexes, RecordBatch header | `LogSegment`, `OffsetIndex`, `TimeIndex` |
| `src/data/producer_state.rs` | Idempotent producer sequence/epoch rules, recovery checkpoint | `ProducerStateManager`, `ProducerAppendInfo` |
| `src/data/config.rs` | Topic configs, defaults, validation; topic name rules | `LogConfig`, `TopicConfig`, `Topic` |
| `src/data/validate.rs` | Produce validation, in Kafka's order with Kafka's error codes | `LogValidator`, `ProduceRequest.validateRecords` |
| `src/data/replica.rs` | Replication inside a partition: high watermark, ISR changes, leader epoch cache, follower append and truncation | `Partition`, `LeaderEpochFileCache`, `AbstractFetcherThread` |
| `src/cluster.rs`, `src/cluster/{meta,raft,rpc}.rs` | Multi-node mode: metadata state + rules, openraft quorum, heartbeats/fencing, reconcile, follower fetchers, internal transport | `ReplicationControlManager`, KRaft, `ReplicaManager`, `ReplicaFetcherThread` |
| `src/cluster/apis.rs`, `src/cluster/cli.rs` | Cluster-ops Kafka APIs (reassignment, ElectLeaders, Add/RemoveRaftVoter, DescribeQuorum, OffsetForLeaderEpoch, DescribeTopicPartitions, DescribeLogDirs) and `vayu cluster` | `ControllerApis`, `KafkaApis`, `ReassignPartitionsCommand`, `MetadataQuorumCommand` |
| `src/data/disk.rs` | Disk-full guard: refuse writes below `--min-free-disk-bytes` | none (Kafka takes the log dir offline) |
| `src/data/compact.rs` | Log compaction (offset map, cleaning, crash-safe swap) | `LogCleaner`, `Cleaner`, `SkimpyOffsetMap` |
| `src/group.rs` | Group coordinator: request handlers, groups map, timer task | `GroupCoordinatorService`, `GroupMetadataManager` |
| `src/group/state.rs` | Classic group state machine (pure, no I/O) | `ClassicGroup`, `ClassicGroupState` |
| `src/group/offsets.rs` | Durable committed offsets and group membership (append-only log) | `OffsetMetadataManager`, `__consumer_offsets` |
| `src/admin.rs` | DescribeConfigs, IncrementalAlterConfigs, DeleteTopics, CreatePartitions, DescribeCluster | `ConfigAdminManager`, `ReplicationControlManager` |
| `src/auth/` | SASL (PLAIN, SCRAM), ACLs, per-API authorization, TLS | `SaslServerAuthenticator`, `StandardAuthorizer`, `AclApis` |
| `src/schedule.rs` | Scheduled (delayed) delivery through `vayu.schedule` | none in Kafka (Pulsar's delayed delivery) |
| `src/cdc/` | Built-in Postgres CDC: replication client, pgoutput decoder, Debezium-style events, exactly-once resume | Debezium PostgreSQL connector (Kafka Connect) |
| `src/console.rs`, `src/console/*.rs`, `ui/` | Web console (`vayu console`, moving to the separate vayumq/console) | Kafka UI / AKHQ |
| `src/admin_api.rs` | Read-only HTTP admin API (`vayu start --admin`): `/metrics`, node facts | Redpanda Admin API |
| `src/mcp.rs` | MCP server for AI agents | none |
| `crates/vayumq-client`, `src/cli.rs`, `src/bench.rs` | Small Kafka client (a library crate, `crate::client` in the broker), CLI commands, load generator | `kafka-console-*`, `kafka-producer-perf-test` |
| `src/metrics.rs` | Lock-free counters for the admin API and `/metrics` | Kafka metrics |
| `examples/`, `compat/`, `tests/`, `bench/`, `docs/proof/` | Example clients, client matrix, crash/fuzz tests, scoreboard, proof scripts and raw output | |

Every source file starts with a `//!` comment: what it does, which Kafka classes it follows and
the invariants it keeps. Read that first.

## How a Produce request flows through the code

1. `server::serve` reads one length-prefixed frame per request from the socket.
2. `server::handle` decodes the header and body (`crates/vayumq-protocol`, our copy of the kafka-protocol crate) and dispatches on the API.
3. `auth::apis::produce` removes partitions the client may not WRITE (they are answered later).
   `schedule::reject_invalid` removes bad `vayu.schedule` records.
4. `data::produce`, for each partition:
   - `validate::request` checks the request framing (exactly one v2 batch),
   - `Partition::append` runs `validate::batch` (LogValidator rules), checks producer sequence
     and epoch (`Log::check_seq`), rolls the segment if needed, writes the batch at the end of
     the active segment and updates the indexes (`Log::track`).
   This happens right away, in request order, so pipelined requests keep their order.
5. A task per partition runs `Partition::make_durable`: one fsync covers every append waiting
   on it (group commit). After the fsync the high watermark moves, and only then can consumers
   see the data. If the fsync fails the process exits (`fatal`) before anyone is acked.
6. The reply future waits for those tasks and is queued; the connection's writer task sends
   replies in request order.

Fetch is the mirror image: `data::fetch` reads whole batches below the high watermark with
`Partition::read`, long-polling on `Store::appended` until `min_bytes` or `max_wait_ms`.

## Running the tests

| What | Command | Notes |
|---|---|---|
| Unit + property tests | `CARGO_INCREMENTAL=0 cargo test --release --bin vayu` | ~2 min; includes child-process fault tests (disk full, fsync failure, fd exhaustion) |
| Fuzz | `FUZZ_PORT_BASE=21650 cargo test --release --test fuzz` | starts brokers on FUZZ_PORT_BASE..+3; pick your own base when running beside other checkouts |
| Client compatibility | `VAYUMQ_LISTEN=127.0.0.1:9492 target/release/vayu start` then `BOOTSTRAP=localhost:9492 compat/run.sh` | Java, librdkafka (Python), franz-go, kafkajs in Docker; 25 scenarios plus a perf test |
| Crash (kill -9) | `PORT=9492 KILLS=5 tests/crash.sh` | idempotent acks=all producer; must report 0 lost, 0 duplicated |
| 3-node cluster | `tests/cluster.sh` | ports 29192-29393, data in /var/tmp/vayu-repl; replicas must be byte-identical |
| Failover (kill -9 the leader) | `ROUNDS=10 tests/failover.sh` | must report 0 lost, 0 duplicated; groups resume; nothing acked with 2 of 3 down |
| Scheduled delivery failover | `CARGO_BUILD_JOBS=2 cargo build --release` then `tests/schedule-cluster.sh` | Reuses the binary (`VAYU_BIN` overrides the path), times each phase and checks when records become visible after kill and pause |
| Lint | `cargo fmt --all --check && cargo clippy --all-targets -- -D warnings` | CI fails on any warning |
| Dependencies | `cargo deny check` | licenses, advisories, sources (`deny.toml`) |
| Examples | `python examples/python/produce_consume.py` (etc.) | see [`examples/`](examples/) |

Property tests use `proptest`. A failure prints the minimal input and saves it under
`proptest-regressions/`, which is replayed first on the next run; keep those files.

## Coding rules

- **Never lose acked data.** Nothing is acknowledged or shown to a consumer before it is
  fsynced. On an fsync error, exit; never retry (a retried fsync can report success for lost
  pages). On a write error, fail the request and take the partition offline until restart.
- **Reference first.** Before designing or fixing anything, read how Apache Kafka does it (or
  another Apache-2.0/MIT project such as Iggy or openraft), and name the class or test in a comment. Match Kafka's error
  codes and check order: clients depend on them. Never read or copy GPL/AGPL code owned by
  others, or Redpanda source.
- **Port Kafka's tests.** A new edge-case test names the Kafka test it follows
  (`/// LogLoaderTest.testCorruptIndexRebuild`). A bug fix comes with a test that fails without it.
- **No panics from network input.** Bad bytes from a client are an error code, never an
  `unwrap`. `expect("invariant: ...")` is only for things the code itself guarantees, and says
  why it holds. `lock().unwrap()` is fine (a poisoned lock means a bug already panicked).
- **Plain code.** Short functions, plain names, comments that say why. No abstraction with one
  user, no config for a value nobody changes.
- **Limit notes.** A deliberate shortcut with a known limit gets a `// Limit:` comment
  naming the limit and the upgrade path, e.g.
  `// Limit: one global Notify, per-partition wakeups if many idle consumers`.
- No `unsafe`.
