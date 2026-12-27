<picture>
  <source media="(prefers-color-scheme: dark)" srcset="assets/logo-dark.svg">
  <img src="assets/logo.svg" alt="VayuMQ" width="260">
</picture>

An Apache Kafka®-compatible event broker in a single Rust binary.

[![CI](https://github.com/vayumq/vayumq/actions/workflows/ci.yml/badge.svg)](https://github.com/vayumq/vayumq/actions/workflows/ci.yml)
[![Release](https://img.shields.io/github/v/release/vayumq/vayumq)](https://github.com/vayumq/vayumq/releases/latest)
[![License](https://img.shields.io/badge/license-AGPL--3.0-blue)](LICENSE)

Your Kafka clients and tools connect to it unchanged. Every write is on disk before it is acknowledged.

[Documentation](https://vayumq.github.io) · [Quickstart](https://vayumq.github.io/quickstart/) · [Releases](https://github.com/vayumq/vayumq/releases)

## Install

```sh
curl -fsSL https://vayumq.com/install.sh | sh
```

Or with Docker:

```sh
docker run -d -p 9092:9092 -v vayu-data:/data ghcr.io/vayumq/vayumq
```

Kubernetes: [vayumq/helm-charts](https://github.com/vayumq/helm-charts).

## Get started

```sh
vayu start
echo hello | vayu produce demo
vayu consume demo --from-beginning --max-messages 1
```

Any Kafka client works. Examples for Python, Go, Node and Java are in [`examples/`](examples/).
To run a cluster, see the [cluster guide](https://vayumq.github.io/guides/cluster/).

## Features

- Kafka protocol: transactions, exactly-once, both consumer group protocols, Kafka Streams groups, compaction, quotas, ACLs
- Queues with Kafka share groups (KIP-932)
- Scheduled delivery
- Schema Registry and HTTP Proxy, built in and optional
- Tiered storage: older data moves to S3 or an S3-compatible store
- S3 topics: a topic's records live only in S3, no replication traffic, brokers added in seconds
- Raft clustering, racks, follower fetching, named listeners, rolling upgrades
- TLS, SASL (PLAIN, SCRAM, OAUTHBEARER; GSSAPI in the Kerberos builds), audit log
- Prometheus metrics and a Grafana dashboard

Related projects: [VayuMQ Console](https://github.com/vayumq/console) and [VayuMQ Connect](https://github.com/vayumq/connect) (Postgres CDC).

## Testing

Every release is tested with `kill -9`, network faults and rolling upgrades under load, and no
acknowledged record may be lost. Results and how to run the tests: [docs/testing.md](docs/testing.md).

## Status

0.8.1 is ready for production pilots. What is not supported yet:
[docs/replication.md](docs/replication.md#not-done-yet-honest-list).

## Community

[Discussions](https://github.com/vayumq/vayumq/discussions) · [Discord](https://discord.gg/brnpkXtCba) ·
[Issues](https://github.com/vayumq/vayumq/issues) · [Contributing](CONTRIBUTING.md) · [Security](SECURITY.md)

## License

[AGPL-3.0](LICENSE). Apps that connect over the Kafka protocol are not affected. A commercial
license is available at [vayumq.com/enterprise](https://vayumq.com/enterprise/).
Developed by Cubiconix Technologies Private Limited.
