<p align="center">
  <picture>
    <source media="(prefers-color-scheme: dark)" srcset="assets/logo-dark.svg">
    <img src="assets/logo.svg" alt="VayuMQ" width="380">
  </picture>
</p>

<h3 align="center">All your event data in one open binary.</h3>

<p align="center">
  Kafka-compatible streaming, queues, exactly-once transactions, scheduled messages,<br>
  built-in Postgres CDC and a web console.<br>
  One Rust binary, <code>vayu</code>. Existing Kafka clients work unchanged.
</p>

<p align="center">
  <a href="https://github.com/vayumq/vayumq/actions/workflows/ci.yml"><img src="https://github.com/vayumq/vayumq/actions/workflows/ci.yml/badge.svg" alt="CI"></a>
  <a href="https://github.com/vayumq/vayumq/releases/latest"><img src="https://img.shields.io/github/v/release/vayumq/vayumq" alt="Latest release"></a>
  <a href="LICENSE"><img src="https://img.shields.io/badge/license-AGPL--3.0-blue" alt="License: AGPL-3.0"></a>
  <img src="https://img.shields.io/badge/status-early%20%C2%B7%20replication%20new-orange" alt="Status: early, replication is new">
  <br>
  <a href="https://discord.gg/brnpkXtCba"><img src="https://img.shields.io/badge/Discord-join-5865F2?logo=discord&logoColor=white" alt="Join us on Discord"></a>
  <a href="https://join.slack.com/t/vayumqworkspace/shared_invite/zt-4jw9li3o0-tWbfVRhmNfl6SwMQkuZ8jw"><img src="https://img.shields.io/badge/Slack-join-4A154B?logo=slack&logoColor=white" alt="Join us on Slack"></a>
  <a href="https://ko-fi.com/vayumq"><img src="https://img.shields.io/badge/Ko--fi-support-FF5E5B?logo=ko-fi&logoColor=white" alt="Support us on Ko-fi"></a>
</p>

<p align="center">
  <a href="https://vayumq.github.io/demo/"><b>▶ Try the live console demo</b></a> ·
  <a href="https://vayumq.github.io/quickstart/">Quickstart</a> ·
  <a href="https://vayumq.github.io">Docs</a> ·
  <a href="https://vayumq.com">Website</a>
</p>

<p align="center"><img src="docs/demo/hero.webp" alt="VayuMQ: one binary between your producers and consumer groups (animated)" width="900"></p>

> [!WARNING]
> **Early release.** Every acknowledged write is fsynced to disk and survives `kill -9`. Replication
> across 3+ nodes is new: proven by kill -9 failover tests on one machine, not yet by network-partition
> or Jepsen-style testing.
> Don't run critical production workloads on it yet. See [Status and limits](#status-and-limits).

## Why VayuMQ

Teams often run three or four systems for event data: Kafka for streams, Kafka Connect + Debezium
for database changes, RabbitMQ/SQS for job queues and delayed jobs, plus a UI. VayuMQ puts them in one
binary that speaks the Kafka protocol:

- **Simple:** one binary, or a small distroless Docker image. No JVM, no ZooKeeper, no tuning.
- **Safe by default:** nothing is acknowledged before it is fsynced to disk.
- **Proven:** every claim below links to a test you can rerun.

## Quickstart

**Install** (Linux or macOS, x86_64 or ARM; downloads a checksum-verified binary, no Rust needed):

```sh
curl -fsSL https://raw.githubusercontent.com/vayumq/vayumq/main/install.sh | sh   # installs to ~/.local/bin/vayu
vayu start --console                                                              # broker on :9092, console on http://127.0.0.1:9080
echo hello | vayu produce demo && vayu consume demo --from-beginning --max-messages 1
```

**With Docker:**

```sh
docker run -d --name vayumq -p 9092:9092 -v vayu-data:/data ghcr.io/vayumq/vayumq
echo hello | docker exec -i vayumq vayu produce demo && docker exec vayumq vayu consume demo --from-beginning --max-messages 1
```

**From source** (needs [Rust](https://rustup.rs)): `git clone https://github.com/vayumq/vayumq && cd vayumq && ./install.sh`
(or `cargo install --locked --git https://github.com/vayumq/vayumq`).

Any Kafka client or tool works by pointing it at `localhost:9092`, for example
`kafka-console-producer.sh --bootstrap-server localhost:9092 --topic demo`.
Runnable clients for Python, Go, Node and Java are in [`examples/`](examples/).

## Features

| | |
|---|---|
| **Kafka compatible** | Kafka 4.x wire protocol: produce/fetch, idempotent producers, transactions and exactly-once (KIP-890), consumer groups (classic and the KIP-848 protocol), share groups (queues, KIP-932), admin and ACL APIs, compaction, retention. The Java client, Kafka CLI tools, librdkafka, franz-go and kafkajs pass the [compatibility suite](compat/). [Guide](https://vayumq.github.io/guides/kafka-compatibility/) |
| **Scheduled topics** | Deliver a record at a chosen time (retries with backoff, reminders, timeouts) from any Kafka client: produce to `vayu.schedule` with a `vayu-deliver-after` header. Survives crashes, never delivers twice. [Guide](https://vayumq.github.io/guides/scheduled-topics/) · [example](examples/scheduled/schedule.py) |
| **Queues (share groups)** | Kafka share groups (KIP-932): consumers share partitions, each record goes to one consumer at a time and is acknowledged one by one (accept, release, reject), with redelivery and a delivery limit for poison records. Works with `KafkaShareConsumer` and `kafka-share-groups.sh`. [Docs](docs/share-groups.md) |
| **Built-in Postgres CDC** | `vayu cdc add shop postgres://cdc@db/app --tables public.orders`: snapshot, then every committed change as Debezium-compatible JSON, exactly once across crashes. No Kafka Connect cluster. [Guide](docs/cdc.md) · [example](examples/cdc/run.sh) |
| **Debezium and Kafka Connect** | Prefer the standard stack? Kafka Connect and Debezium 3.7 (Postgres and MySQL) run on VayuMQ unchanged, verified across broker `kill -9`s. [Guide](https://vayumq.github.io/guides/compaction-connect/) |
| **Web console** | `vayu start --console` for this broker, or `vayu console -b kafka1:9092` as a **standalone console for Apache Kafka and Redpanda** too: live data flow, topics, message browser with live tail, consumer lag and offset reset with dry run, delete records, partition moves, ACLs, data masking, diagnostics bundle. [Guide](https://vayumq.github.io/guides/console/) |
| **MCP for AI agents** | `vayu mcp` lets Claude, Cursor and other agents inspect any Kafka-compatible cluster: read and search messages, check cluster health, and diagnose lagging consumer groups in plain words. Read-only unless you allow writes; console masking rules apply; every call can go to an audit log. [Guide](https://vayumq.github.io/guides/mcp/) |
| **Replication** | `vayu start --node-id N --peers ...`: a Raft metadata quorum with Kafka-style ISR, high watermark and leader epochs; acks=all survives losing a node. Users and ACLs are replicated too, and node-to-node traffic can be mutual TLS. Add and remove nodes (`vayu cluster add-node`), move partitions with `kafka-reassign-partitions.sh`, rebalance leaders. [Guide](https://vayumq.github.io/guides/cluster/) |
| **Security** | TLS (rustls, optional mTLS), SASL PLAIN and SCRAM-SHA-256/512, Kafka-style ACLs managed with `vayu acl` or `kafka-acls.sh`, console login. [Guide](https://vayumq.github.io/guides/security/) |
| **Built-in benchmark** | `vayu bench` load-tests any Kafka-compatible broker and reports throughput and latency percentiles the way `kafka-producer-perf-test` does. |

<p align="center">
  <a href="https://vayumq.github.io/demo/"><img src="docs/screenshots/overview-desktop-dark.png" alt="VayuMQ console: live data flow from producers through topics to consumer groups, with lag and durability (click for the live demo)" width="900"></a>
</p>

## Proof

Every number here comes from a run you can repeat; the screenshots and raw output are in
[`docs/proof/`](docs/proof/). Measured on 2026-11-28 on a laptop (Intel Core i3-1215U, 8 threads,
15 GiB RAM, NVMe SSD) that was running other jobs at the same time, so treat throughput as a floor.

| What | Result | Rerun |
|---|---|---|
| Client compatibility | **25/25** scenarios pass across Java, Kafka CLI tools, librdkafka (Python), franz-go, kafkajs, plus `kafka-producer-perf-test` | `compat/run.sh` |
| Crash safety | 5 × `kill -9` during writes: **340,216 acked, 0 lost, 0 duplicated**, all in order | `tests/crash.sh` |
| 3-node failover | 10 × `kill -9` of the partition leader under acks=all load: **799,358 acked, 0 lost, 0 duplicated**; consumer group resumed with 0 reprocessed; with 2 of 3 nodes down, 0 writes acked (2026-12-04) | `tests/failover.sh` |
| Transactions | 3 nodes, 4 rounds of `kill -9` of the transaction coordinator and partition leaders: read_committed sees **6,000/6,000 exactly once, 0 aborted** (2026-12-04) | `tests/transactions.sh` |
| Cluster operations | add a node, move partitions to it with a `kill -9` mid-move, remove a node, all under acks=all load: **107,800 acked, 0 lost, 0 duplicated**, replicas byte-identical (2026-12-04) | `tests/cluster-ops.sh` |
| Queues (share groups) | 3,000 records, 4 × `kill -9` of the coordinator and leaders: nothing delivered again after an acknowledgement; read_committed **100/100 committed, 0 aborted** (2026-12-04) | `tests/share-groups.sh` |
| KIP-848 consumer protocol | coordinator and leader `kill -9`s: **54,611 acked, 54,611 consumed, 0 lost**, no partition owned twice (2026-12-04) | `tests/consumer-protocol.sh` |
| Cluster security | users and ACLs changed through any node apply on every node; a deleted user stays deleted after restarts; node-to-node mutual TLS refuses plain TCP, other CAs and unauthorized certificates | `tests/cluster-security.sh`, `tests/cluster-tls.sh` |
| Protocol fuzzing | 20,000 malformed and mutated frames + 5,000 SASL cases: **no crash, no hang** | `cargo test --release --test fuzz` |
| Kafka Connect | worker restart resumes from compacted topics: **600 lines in, 600 out, none duplicated** | `docs/proof/connect.sh` |
| Debezium (Postgres + MySQL) | **19/19 and 21/21 records exactly once** across a worker restart and 2 broker `kill -9`s | `docs/proof/debezium.sh` |
| Throughput | 1 KiB records, acks=all, fsync before ack: **121,561 records/s (118.7 MB/s)** from one producer | `vayu bench --num-records 1000000 --record-size 1024 --acks all` |
| Latency | at a fixed 50,000 records/s: end-to-end **p50 3.7 ms, p99 69.8 ms** | `vayu bench --throughput 50000 --consumers 2 --duration 30` |

<p align="center">
  <img src="docs/proof/compat.png" alt="Compatibility matrix: every client and scenario PASS" width="440">
  <img src="docs/proof/crash.png" alt="Crash test: 0 lost, 0 duplicated after 5 kill -9" width="440">
</p>

More: [unit tests](docs/proof/cargo-test.png) · [fuzzer](docs/proof/fuzz.png) · [Kafka Connect](docs/proof/connect.png) ·
[Debezium](docs/proof/debezium.png) · [benchmark](docs/proof/bench.png).

## Architecture

<p align="center">
  <picture>
    <source media="(prefers-color-scheme: dark)" srcset="docs/diagrams/01-system-overview-dark.png">
    <img src="docs/diagrams/01-system-overview.png" alt="VayuMQ system overview" width="900">
  </picture>
</p>

<p align="center">
  <picture>
    <source media="(prefers-color-scheme: dark)" srcset="docs/diagrams/10-cluster-dark.png">
    <img src="docs/diagrams/10-cluster.png" alt="A 3-node VayuMQ cluster: Raft metadata quorum, partition leaders and followers, failover, adding and removing nodes" width="900">
  </picture>
</p>

One process: Kafka listeners (plain/TLS/SASL) → request pipeline → per-partition append-only
segment logs with group-commit fsync → fetch, consumer and share groups, transactions, scheduler, CDC
connectors, console and MCP on top. In a cluster, a Raft quorum holds the metadata and every
partition is replicated Kafka-style (leader, followers, ISR). The wire format comes from [`crates/vayumq-protocol`](crates/vayumq-protocol/), our maintained copy of
[`kafka-protocol-rs`](https://github.com/tychedelia/kafka-protocol-rs) (MIT/Apache); server, storage, groups and everything else are VayuMQ's own code, written against Kafka's
behaviour and tests. More: [DESIGN.md](DESIGN.md) and the diagrams of the
[write path](docs/diagrams/02-write-path.png), [read path](docs/diagrams/03-read-path.png),
[storage layout](docs/diagrams/04-storage-layout.png), [consumer groups](docs/diagrams/05-consumer-groups.png),
[scheduled topics](docs/diagrams/06-scheduled-topics.png), [compaction](docs/diagrams/07-compaction-swap.png),
[security](docs/diagrams/08-security-handshake.png), [testing](docs/diagrams/09-how-we-prove-it.png) and the
[cluster](docs/diagrams/10-cluster.png).

## Commands

| Command | What it does |
|---|---|
| `vayu start` | Run the broker. `--listen` (`VAYUMQ_LISTEN`, default `0.0.0.0:9092`), `--data-dir` (`VAYUMQ_DATA_DIR`, default `./data`), `--advertised-host`/`--advertised-port`, `--console [ADDR]`, `--mcp [ADDR]`, TLS/SASL/ACL flags (`vayu start --help`) |
| `vayu topic create\|list\|describe\|delete` | Manage topics |
| `vayu produce <topic>` | One record per stdin line; `--parse-key --key-separator ':'`, `--partition`, `--acks`, `--deliver-after 5s` |
| `vayu consume <topic>` | `--from-beginning`, `--partition`, `--offset`, `--max-messages`, `--timeout-ms`, `--print-key`, `--print-offset` |
| `vayu cdc add\|list\|remove` | Built-in Postgres change data capture |
| `vayu cluster status\|add-node\|remove-node` | Grow, shrink and inspect a cluster (`remove-node` moves the node's replicas off first) |
| `vayu user`, `vayu acl` | SCRAM users and ACLs |
| `vayu console` | Standalone web console for any Kafka-compatible cluster (`-b name=host:port`, several times) |
| `vayu mcp` | MCP server on stdio for AI agents |
| `vayu bench` | Load test any Kafka-compatible broker |

Client commands take `-b/--bootstrap host:port` (env `VAYU_BOOTSTRAP`, default `localhost:9092`).
Documentation: **[vayumq.github.io](https://vayumq.github.io)** (source in [vayumq/vayumq.github.io](https://github.com/vayumq/vayumq.github.io)).

## Status and limits

VayuMQ is early. What works is tested hard (see [Proof](#proof)); what is missing is listed here.

- **Replication is new.** `vayu start --node-id N --peers ...` runs a cluster that replicates every
  partition (Raft metadata quorum, Kafka-style ISR and leader epochs; [guide](https://vayumq.github.io/guides/cluster/),
  [design and limits](docs/replication.md)). Proven by `tests/cluster.sh` (replicas byte-identical) and
  `tests/failover.sh` (10 × `kill -9` of the leader under acks=all load: 0 acked records lost or
  duplicated; consumer groups resume at their committed offsets; with 2 of 3 nodes down no write is
  acked). Users and ACLs are replicated, and node-to-node traffic can be mutual TLS. Nodes can be
  added and removed and partitions moved while writes continue (`tests/cluster-ops.sh`: kill -9
  mid-move, 0 acked records lost). Not done yet: scheduled topics and CDC in cluster mode.
  Without `--peers` VayuMQ is a single node exactly as before.
- **Transactions and exactly-once** (`transactional.id`, read_committed, KIP-890 transactions V2)
  work on a single node and in a cluster ([docs/transactions.md](docs/transactions.md)), proven by
  `tests/transactions.sh` under `kill -9` of the transaction coordinator and partition leaders.
- **Share groups (queues, KIP-932)** and the **KIP-848 consumer protocol** (`group.protocol=consumer`)
  work on a single node and in a cluster ([docs/share-groups.md](docs/share-groups.md),
  [docs/consumer-groups.md](docs/consumer-groups.md)), proven under `kill -9` of the coordinator and
  partition leaders (`tests/share-groups.sh`, `tests/consumer-protocol.sh`).
- **Not yet for critical production.** Fine for development, testing, CI and internal tools; run a
  3-node cluster for workloads that must survive losing a machine. Run it, break it, tell us.

## Roadmap

| Now | Next | Then |
|---|---|---|
| The remaining admin APIs (AlterConfigs, client quotas), Helm chart, deterministic simulation testing | Scheduled delivery for share groups, MCP over OAuth for remote agents, scheduled topics and CDC in cluster mode | Tiered storage on S3, Schema Registry (Confluent-compatible API), quotas, Iceberg topics, migration tool, Kubernetes operator, Jepsen |

Full roadmap: [DESIGN.md](DESIGN.md#roadmap).

## What is in this repository

| Folder | What |
|---|---|
| [`src/`](src/) | the broker and the `vayu` CLI: Kafka protocol server, storage, consumer groups, replication, scheduler, CDC, console backend |
| [`ui/`](ui/) | the web console's front end, compiled into the `vayu` binary (no separate install) |
| [`crates/vayumq-protocol/`](crates/vayumq-protocol/) | Kafka wire-protocol encoding and decoding |
| [`tests/`](tests/), [`compat/`](compat/) | crash, cluster, failover and fuzz tests; client compatibility suite |
| [`examples/`](examples/) | Python, Go, Node and Java clients, scheduled messages, CDC |
| [`docs/`](docs/) | design notes, diagrams and proof of every claim above |

The documentation website lives in its own repository,
[vayumq/vayumq.github.io](https://github.com/vayumq/vayumq.github.io).

## Contributing and community

Contributions are welcome: start with [CONTRIBUTING.md](CONTRIBUTING.md) (code map, tests, the
CLA) and the [Code of Conduct](CODE_OF_CONDUCT.md). Report security problems privately as
described in [SECURITY.md](SECURITY.md).

- Questions and ideas: [GitHub Discussions](https://github.com/vayumq/vayumq/discussions)
- Bugs and feature requests: [GitHub Issues](https://github.com/vayumq/vayumq/issues)
- Chat with the team and other users: [Discord](https://discord.gg/brnpkXtCba) or [Slack](https://join.slack.com/t/vayumqworkspace/shared_invite/zt-4jw9li3o0-tWbfVRhmNfl6SwMQkuZ8jw)
- Like VayuMQ? Star the repo, or support the work on [Ko-fi](https://ko-fi.com/vayumq)

## License

VayuMQ is licensed under the [GNU AGPL v3.0](LICENSE) (`AGPL-3.0-only`). You can run, modify and
redistribute it freely; if you offer a modified VayuMQ to others over a network, you share your changes
under the same license. A **commercial license** is available for companies that can't use the AGPL:
ask in [GitHub Discussions](https://github.com/vayumq/vayumq/discussions) or contact the maintainers
of the [vayumq organization](https://github.com/vayumq). Third-party notices: [NOTICE](NOTICE).

**Does AGPL affect my applications?** No. Your producers, consumers and services talk to VayuMQ over
the Kafka protocol; they are separate programs and stay under your own license. The AGPL only asks
something of you if you **modify VayuMQ itself** and let others use that modified version over a
network: then you share those changes to VayuMQ. Running VayuMQ unmodified, internally or in
production, needs nothing more. If you redistribute the `vayu` binary itself (for example inside a
product you ship), include its license and point to this source code.

## Trademarks

VayuMQ is developed by Cubiconix Technologies Private Limited. Apache®, Apache Kafka®, Kafka® and Apache
Pulsar® are trademarks of the Apache Software Foundation. PostgreSQL® is a trademark of the PostgreSQL
Community Association of Canada. Other product names are trademarks of their owners and are used here
only to describe compatibility. VayuMQ is not affiliated with or endorsed by any of them.
