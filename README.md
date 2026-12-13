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

[![Watch the 2-minute demo: install, live orders, Postgres CDC, Claude Code and Codex over MCP, load test and kill -9](docs/demo.jpg)](https://vayumq.com/#demo)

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

## Kubernetes

From the repo root, run `helm install vayumq ./deploy/helm/vayumq`.
See the [chart README](deploy/helm/vayumq/README.md) for a three-node install and configuration.

## Get started

```sh
vayu start --console
echo hello | vayu produce demo
vayu consume demo --from-beginning --max-messages 1
```

The broker listens on `localhost:9092` and the console on <http://127.0.0.1:9080>. Any Kafka client
works too; there are examples for Python, Go, Node and Java in [`examples/`](examples/).

<a href="https://vayumq.github.io/demo/"><img src="docs/screenshots/overview-desktop-dark.png" alt="The VayuMQ console: messages flowing from producers through topics to consumer groups" width="860"></a>

## What it does

- **Kafka protocol.** Produce and fetch, idempotent producers, transactions and exactly-once,
  both consumer group protocols, admin and ACL APIs, compaction, retention and quotas. Tested with
  the Java client, the Kafka CLI tools, librdkafka, franz-go and kafkajs.
  [Compatibility guide](https://vayumq.github.io/guides/kafka-compatibility/)
- **Queues.** Kafka share groups (KIP-932): each record goes to one consumer and is acknowledged on
  its own, with redelivery and a limit for poison messages. [Docs](docs/share-groups.md)
- **Scheduled delivery.** Produce to `vayu.schedule` with a `vayu-deliver-after` header and the
  record arrives when due. In a cluster, new partition leaders resume exactly-once delivery from
  replicated intents after a crash or broker pause, within the producer ID expiration window.
  [Guide](https://vayumq.github.io/guides/scheduled-topics/)
- **Postgres CDC.** `vayu cdc add` snapshots tables, then streams every committed change as
  Debezium-compatible JSON. No Kafka Connect needed, though Connect and Debezium work too.
  [Guide](docs/cdc.md)
- **Console.** Topics, a message browser, consumer lag, offset resets and ACLs. It also runs
  standalone against Apache Kafka and Redpanda. [Guide](https://vayumq.github.io/guides/console/)
- **Clustering.** A Raft metadata quorum with Kafka-style replication, mutual TLS between nodes,
  and adding or removing nodes online. Initial [coordinator discovery](docs/replication.md#consumer-groups)
  waits for enough brokers to replicate the coordinator topic.
  [Guide](https://vayumq.github.io/guides/cluster/)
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
| [`tests/jepsen/`](tests/jepsen/) | Jepsen's Kafka test suite, 5 nodes: partitions, kill, pause, transactions | queue workload valid in 11 of 11 runs |
| [`tests/transactions.sh`](tests/transactions.sh) | `kill -9` the transaction coordinator and leaders | 6,000 of 6,000 read exactly once |
| [`compat/run.sh`](compat/) | 25 scenarios across 5 Kafka clients | 25 of 25 pass |
| [`tests/fuzz.rs`](tests/fuzz.rs) | 25,000 malformed requests | no crash, no hang |

Raw output for these runs is in [`docs/proof/raw/`](docs/proof/raw/). How the tests work is
explained in [DESIGN.md](DESIGN.md#testing-proof-not-promises).

## Status

VayuMQ is early. Use it for development, CI and internal tools, but not for critical production
yet.

- A single node is the most tested setup.
- Clustering is new. It has been tested with crashes, network faults and Jepsen's test suite on
  one machine, but not by an independent Jepsen analysis. [Design and limits](docs/replication.md)
- Scheduled delivery and built-in Postgres CDC both run on a single node or a cluster.
  In a cluster, the CDC state partition leader runs the connectors. A new leader takes over
  on failover. [CDC guide](docs/cdc.md)
- Not supported yet: delegation tokens, Kafka Streams groups (KIP-1071) and request-rate quotas.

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
