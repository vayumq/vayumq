<picture>
  <source media="(prefers-color-scheme: dark)" srcset="assets/logo-dark.svg">
  <img src="assets/logo.svg" alt="VayuMQ" width="260">
</picture>

A Kafka-compatible event broker in a single Rust binary.

[![CI](https://github.com/vayumq/vayumq/actions/workflows/ci.yml/badge.svg)](https://github.com/vayumq/vayumq/actions/workflows/ci.yml)
[![Release](https://img.shields.io/github/v/release/vayumq/vayumq)](https://github.com/vayumq/vayumq/releases/latest)
[![License](https://img.shields.io/badge/license-AGPL--3.0-blue)](LICENSE)

VayuMQ speaks the Kafka protocol, so the clients and tools you already use connect to it
unchanged. It also covers the jobs that usually need more systems next to Kafka: work queues,
delayed delivery, Postgres change data capture and a web console. Every write is on disk
before it is acknowledged.

[Documentation](https://vayumq.github.io) · [Quickstart](https://vayumq.github.io/quickstart/) ·
[Live demo](https://vayumq.github.io/demo/)

[![VayuMQ in 26 seconds: one-line install, orders produced and consumed live, the web console, then the leader of a three-node cluster killed under load with every acknowledged record read back](docs/demo.gif)](https://vayumq.com/#demo)

[Watch the full 3-minute demo](https://vayumq.com/#demo): Postgres CDC, Claude Code and Codex over MCP, a load test and `kill -9`.

## Install

```sh
curl -fsSL https://vayumq.com/install.sh | sh
```

Linux and macOS, x86_64 and ARM. The script downloads a release binary, checks its checksum and
installs `vayu` to `~/.local/bin`, adding it to your PATH. Open a new terminal afterwards. Or
run the Docker image:

```sh
docker run -d -p 9092:9092 -v vayu-data:/data ghcr.io/vayumq/vayumq
```

To build from source, run `cargo install --locked --git https://github.com/vayumq/vayumq`.

At startup `vayu` raises its open-file limit as far as the system allows and warns when it is
below 65536 (each log segment keeps 3 files open) or when memory looks too small for
`--queued-max-request-bytes`. If a run dies from a panic or a storage error, the reason goes to
`<data-dir>/crash.log` and the next start prints it once. SIGTERM stops a cluster node cleanly,
handing its partitions to other replicas first.

## Get started

```sh
vayu start --console
echo hello | vayu produce demo
vayu consume demo --from-beginning --max-messages 1
```

The broker listens on `localhost:9092` and the console on <http://127.0.0.1:9080>. Any Kafka client
works too; there are examples for Python, Go, Node and Java in [`examples/`](examples/).

### A three-node cluster

On one machine, each node gets its own client port, internal port and data directory:

```sh
PEERS=1@127.0.0.1:9193,2@127.0.0.1:9293,3@127.0.0.1:9393
vayu start --node-id 1 --peers $PEERS --listen 0.0.0.0:9092 --data-dir n1 > n1.log 2>&1 &
vayu start --node-id 2 --peers $PEERS --listen 0.0.0.0:9192 --data-dir n2 > n2.log 2>&1 &
vayu start --node-id 3 --peers $PEERS --listen 0.0.0.0:9292 --data-dir n3 > n3.log 2>&1 &
vayu cluster status
vayu topic create orders --partitions 3 --replication-factor 3
vayu topic describe orders
```

On separate hosts, use the same `--peers` list with each host's address and add
`--advertised-host`. See the [cluster guide](https://vayumq.github.io/guides/cluster/) and
[replication design](docs/replication.md).

### Kubernetes

From the repo root, `helm install vayumq ./deploy/helm/vayumq --set replicas=3` starts a
three-node cluster. See the [chart README](deploy/helm/vayumq/README.md) for TLS, SASL,
metrics and upgrades.

<a href="https://vayumq.github.io/demo/"><img src="docs/screenshots/overview-desktop-dark.png" alt="The VayuMQ console: messages flowing from producers through topics to consumer groups" width="860"></a>

## What it does

- **Kafka protocol.** Produce and fetch, idempotent producers, transactions and exactly-once,
  both consumer group protocols, admin and ACL APIs, compaction, retention and quotas. Tested with
  the Java client, the Kafka CLI tools, librdkafka, franz-go and kafkajs.
  [Compatibility guide](https://vayumq.github.io/guides/kafka-compatibility/)
- **Queues.** Kafka share groups (KIP-932): each record goes to one consumer and is acknowledged on
  its own, with redelivery and a limit for poison messages. [Docs](docs/share-groups.md)
- **Schema Registry.** `vayu start --schema-registry` serves Avro, Protobuf and JSON Schema.
  It checks compatibility and resolves references from the replicated `_schemas` topic. The console
  shows subjects, versions and diffs, and decodes schema-encoded records. [Guide](docs/schema-registry.md)
- **HTTP Proxy.** `vayu start --http-proxy` produces and consumes over HTTP with the REST Proxy v2
  API, in every schema format, as the logged-in user. [Guide](docs/http-proxy.md)
- **Scheduled delivery.** Produce to `vayu.schedule` with a `vayu-deliver-after` header and the
  record arrives when due. In a cluster, new partition leaders resume exactly-once delivery from
  replicated intents after a crash or broker pause, within the producer ID expiration window.
  A record the target topic would refuse is refused when scheduled. If the target's config changes
  so that it refuses one later, that record is skipped, logged and counted
  (`vayu_schedule_undeliverable_total`). [Guide](https://vayumq.github.io/guides/scheduled-topics/)
- **Postgres CDC.** `vayu cdc add` snapshots tables, then streams every committed change as
  Debezium-compatible JSON. No Kafka Connect needed, though Connect and Debezium work too.
- **Kafka Connect and MirrorMaker 2** run against a 3-node cluster in the test suite, with a
  broker killed and the worker restarted mid-run, and every record checked at the other end.
  [Guide](docs/cdc.md)
- **Console.** Topics, a message browser, consumer lag, offset resets and ACLs. It also runs
  standalone against Apache Kafka and Redpanda. [Guide](https://vayumq.github.io/guides/console/)
- **Clustering.** A Raft metadata quorum with Kafka-style replication, mutual TLS between nodes,
  and adding or removing nodes online. Leaders serve clients only while they hold a
  [heartbeat lease](docs/replication.md#client-read-and-write-leases), so a paused or cut-off
  leader stops answering before another is elected. Initial
  [coordinator discovery](docs/replication.md#consumer-groups) waits for enough brokers to
  replicate the coordinator topic. [Guide](https://vayumq.github.io/guides/cluster/)
- **Cluster operations.** Racks or availability zones (`--broker-rack`) spread each partition's
  replicas, and consumers can read from a replica in their own zone (KIP-392) to save
  cross-zone traffic. SIGTERM moves a node's partitions away before it stops, so a rolling
  restart pauses each partition for about a second. With `--auto-repair-after-secs`, the
  partitions of a node that stays down get a new replica on a live node without manual steps.
  Request memory is capped (`--queued-max-request-bytes`), and Java and Go consumers use
  incremental fetch sessions (KIP-227). [Replication design](docs/replication.md)
- **Security.** TLS, SASL PLAIN, SCRAM and OAUTHBEARER, and Kafka ACLs on every resource type, with
  CIDR hosts. Per-IP and broker connection limits and `connection_creation_rate` quotas.
  [ACLs and connection limits](docs/security.md#acls). Use SASL_SSL for bearer tokens.
  Configure OIDC with an HTTPS key endpoint and exact issuer and audience checks using
  `--oauthbearer-jwks-url`, `--oauthbearer-expected-issuer` and `--oauthbearer-expected-audience`.
  Use `--oauthbearer-jwks-refresh-ms`, `--oauthbearer-principal-claim` and
  `--oauthbearer-clock-skew-seconds` to tune validation. `--connections-max-reauth-ms` caps
  session length alongside token expiry. Reserve `--oauthbearer-allow-http-jwks` (loopback HTTP)
  and `--oauthbearer-allow-unsecured` (unsigned tokens) for separate local tests.
  [OAUTHBEARER setup and flags](docs/security.md) · [Security guide](https://vayumq.github.io/guides/security/)
- **[Audit events](docs/security.md#audit-events).** Off by default. Use `vayu start --audit-log events.jsonl`
  to append JSON lines or `vayu start --audit-topic` for the internal `__vayu_audit` topic.
  Both record SASL login results, denied permissions, admin changes and built-in MCP calls.
  Monitor `vayu_audit_events_dropped_total` for delivery failures.
- **MCP.** `vayu mcp` lets AI agents inspect any Kafka-compatible cluster. It is read-only unless
  you allow writes. [Guide](https://vayumq.github.io/guides/mcp/)
- **Monitoring.** The built-in console serves Prometheus `/metrics`. The Grafana 11+ overview
  covers cluster health, traffic, request latency, consumer lag and replication.
  Scrape each broker under the same Prometheus job.
  [Dashboard and metric reference](deploy/grafana/README.md)

## Testing

The tests break the broker on purpose and check that no acknowledged write is lost. Every test
below is a script you can run yourself.

| Test | What it does | Result |
|---|---|---|
| [`tests/crash.sh`](tests/crash.sh) | `kill -9` a single node under load, 5 times | 340,216 acked, 0 lost, 0 duplicated |
| [`tests/failover.sh`](tests/failover.sh) | `kill -9` the partition leader of a 3-node cluster, 10 times | 799,358 acked, 0 lost, 0 duplicated |
| [`tests/partition.sh`](tests/partition.sh) | Cut, slow and pause network links between nodes, 82 rounds | 6,536,860 acked, 0 lost, 0 duplicated |
| [`tests/jepsen/`](tests/jepsen/) | Jepsen's Kafka test suite, 5 nodes: partitions, kill, pause, transactions | 0.3.0 release: queue valid: 99,928 ok operations; 35 kills, 27 pauses, 60 partitions; transactions valid: 33,833 ok operations; 26 kills, 31 pauses, 64 partitions; list-append valid (Elle, strict serializable): 27,180 ok operations; 16 kills, 16 pauses, 30 partitions |
| [`tests/transactions.sh`](tests/transactions.sh) | `kill -9` the transaction coordinator and leaders | 6,000 of 6,000 read exactly once |
| [`compat/run.sh`](compat/) | 25 scenarios across 5 Kafka clients, plus a perf test | 26 of 26 pass |
| [`compat/admin-scripts.sh`](compat/README.md#admin-scripts) | Apache Kafka 4.3.1 admin tools against a 3-node cluster, output checked | 18 of 18 scenarios pass |
| [`tests/upgrade.sh`](tests/upgrade.sh) | Rolling upgrade 0.4.0 → 0.5.0 under load, with rollbacks before and after finalizing | 220,552 acked, 0 lost, 0 duplicated |
| [`tests/controlled-shutdown.sh`](tests/controlled-shutdown.sh) | SIGTERM each node of a 3-node cluster in turn under load | longest pause 1.9 s; 54,050 acked, 0 lost, 0 duplicated |
| [`tests/auto-repair.sh`](tests/auto-repair.sh) | `kill -9` a node and leave it down | full replicas again 20 s after the kill (10 s timeout); 30,306 acked, 0 lost |
| [`tests/rack.sh`](tests/rack.sh) | Two zones; a consumer in zone 2, then its replica killed | 12.2 MB read in-zone, under 1 KB from other zones; every record read once after the kill |
| [`tests/fuzz.rs`](tests/fuzz.rs) | 25,000 malformed requests | no crash, no hang |

Raw output for these runs is in [`docs/proof/raw/`](docs/proof/raw/). How the tests work is
explained in [DESIGN.md](DESIGN.md#testing-proof-not-promises).

### Jepsen

We run [Jepsen's Kafka test suite](tests/jepsen/) ourselves against 5 nodes in Docker on one
machine. This is not an independent Jepsen analysis.

- On the 0.3.0 development branch the queue workload (30 min, network partitions, kill -9 and
  SIGSTOP) and the transactional workload (30 min) were valid: 73,196 and 36,189 successful
  operations.
- The stricter list-append workload, which checks strict serializability, found stale reads:
  a leader restarted in the same epoch could report an end offset older than acknowledged
  writes, and a deposed leader could serve reads for under a second. Both are fixed in 0.3.0, the first
  by a high-watermark guard on ListOffsets and the second by leader leases.
  [Analysis](tests/jepsen/stale-read.md)
- With leases, list-append was valid in 2 of 2 15-minute runs.
- On the release commit all three workloads were valid: queue (30 min) 99,928 ok operations,
  transactions (30 min) 33,833, list-append (15 min, Elle, strict serializable) 27,180, under
  77 kills, 74 pauses and 154 network partitions in total.

## Status

**0.5.0 is ready for production pilots.** Use it for development, CI, internal tools and
workloads you can pilot first. For business-critical production, start with a pilot and talk
to us: [vayumq.com/enterprise](https://vayumq.com/enterprise/).

- **Single node and clusters** are both tested for every release: crashes, `kill -9`
  failover, network faults, controlled restarts, auto-repair, rack failover, rolling upgrades
  with rollback, and Jepsen's Kafka test suite (valid on 0.3.0).
  [Design and limits](docs/replication.md)
- **Run clusters the usual way:** 3 or more nodes in separate racks or zones, `acks=all` and
  `min.insync.replicas=2`, SIGTERM for restarts, and `--auto-repair-after-secs 900` for nodes
  that die for good.
- **Scheduled delivery and Postgres CDC** run on a single node or a cluster; a new leader
  takes over on failover. [CDC guide](docs/cdc.md)
- **Across separate servers:** 3 VMs on AWS, one node each, a producer on a fourth. 12 rounds
  of kill -9, 30-second network cuts (iptables) and restarts per run: 3,698,766 and 3,702,657
  records acknowledged with acks=all, every one read back, 0 lost, 0 duplicated, 0 out of order.
- **Not proven yet:** there is no independent Jepsen analysis (our own Jepsen runs pass on
  current code); the longest finished soak is 16 hours, on an early 0.4 build (a 3-day soak is
  running on AWS).
- **Not supported yet:** Kerberos (GSSAPI), delegation tokens, Kafka Streams groups (KIP-1071),
  tiered storage, eligible leader replicas (KIP-966), `request_percentage` and
  `controller_mutation_rate` quotas. A cluster upgraded from 0.3 keeps one partition each in
  `__consumer_offsets` and `__transaction_state`.
  [Full list](docs/replication.md#not-done-yet-honest-list)

The roadmap is in [DESIGN.md](DESIGN.md#roadmap).

## Contributing

Start with [CONTRIBUTING.md](CONTRIBUTING.md). Ask questions in
[Discussions](https://github.com/vayumq/vayumq/discussions) or on
[Discord](https://discord.gg/brnpkXtCba), and report bugs in
[Issues](https://github.com/vayumq/vayumq/issues). Report security problems privately as described in
[SECURITY.md](SECURITY.md).

## License

VayuMQ is licensed under [AGPL-3.0](LICENSE). Applications that talk to VayuMQ over the Kafka protocol are
separate programs, and the AGPL does not apply to them. If you change VayuMQ itself and offer it
to others over a network, you must share those changes. A commercial license is available at
[vayumq.com/enterprise](https://vayumq.com/enterprise/).

VayuMQ is developed by Cubiconix Technologies Private Limited.

Community stays AGPL-3.0: no node, core or throughput limits, no licence keys, no expiring
trials, and a feature released in Community never moves to Enterprise. What is in each:
[Community and Enterprise](DESIGN.md#community-and-enterprise).
