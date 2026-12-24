# Testing


The tests break the broker on purpose and check that no acknowledged write is lost. Every test
below is a script you can run yourself.

| Test | What it does | Result |
|---|---|---|
| [`tests/crash.sh`](../tests/crash.sh) | `kill -9` a single node under load, 5 times | 340,216 acked, 0 lost, 0 duplicated |
| [`tests/failover.sh`](../tests/failover.sh) | `kill -9` the partition leader of a 3-node cluster, 10 times | 799,358 acked, 0 lost, 0 duplicated |
| [`tests/partition.sh`](../tests/partition.sh) | Cut, slow and pause network links between nodes, 82 rounds | 6,536,860 acked, 0 lost, 0 duplicated |
| [`tests/jepsen/`](../tests/jepsen/) | Jepsen's Kafka test suite, 5 nodes: partitions, kill, pause, transactions | 0.3.0 release: queue valid: 99,928 ok operations; 35 kills, 27 pauses, 60 partitions; transactions valid: 33,833 ok operations; 26 kills, 31 pauses, 64 partitions; list-append valid (Elle, strict serializable): 27,180 ok operations; 16 kills, 16 pauses, 30 partitions |
| [`tests/transactions.sh`](../tests/transactions.sh) | `kill -9` the transaction coordinator and leaders | 6,000 of 6,000 read exactly once |
| [`compat/run.sh`](../compat/) | 25 scenarios across 5 Kafka clients, plus a perf test | 26 of 26 pass |
| [`compat/admin-scripts.sh`](../compat/README.md#admin-scripts) | Apache Kafka 4.3.1 admin tools against a 3-node cluster, output checked | 18 of 18 scenarios pass |
| [`tests/upgrade.sh`](../tests/upgrade.sh) | Rolling upgrade 0.4.0 → 0.5.0 under load, with rollbacks before and after finalizing | 220,552 acked, 0 lost, 0 duplicated |
| [`tests/controlled-shutdown.sh`](../tests/controlled-shutdown.sh) | SIGTERM each node of a 3-node cluster in turn under load | longest pause 1.9 s; 54,050 acked, 0 lost, 0 duplicated |
| [`tests/auto-repair.sh`](../tests/auto-repair.sh) | `kill -9` a node and leave it down | full replicas again 20 s after the kill (10 s timeout); 30,306 acked, 0 lost |
| [`tests/rack.sh`](../tests/rack.sh) | Two zones; a consumer in zone 2, then its replica killed | 12.2 MB read in-zone, under 1 KB from other zones; every record read once after the kill |
| [`tests/fuzz.rs`](../tests/fuzz.rs) | 25,000 malformed requests | no crash, no hang |

Raw output for these runs is in [`docs/proof/raw/`](proof/raw/). How the tests work is
explained in [DESIGN.md](../DESIGN.md#testing-proof-not-promises).

## Jepsen

We run [Jepsen's Kafka test suite](../tests/jepsen/) ourselves against 5 nodes in Docker on one
machine. This is not an independent Jepsen analysis.

- On the 0.3.0 development branch the queue workload (30 min, network partitions, kill -9 and
  SIGSTOP) and the transactional workload (30 min) were valid: 73,196 and 36,189 successful
  operations.
- The stricter list-append workload, which checks strict serializability, found stale reads:
  a leader restarted in the same epoch could report an end offset older than acknowledged
  writes, and a deposed leader could serve reads for under a second. Both are fixed in 0.3.0, the first
  by a high-watermark guard on ListOffsets and the second by leader leases.
  [Analysis](../tests/jepsen/stale-read.md)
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
  [Design and limits](replication.md)
- **Run clusters the usual way:** 3 or more nodes in separate racks or zones, `acks=all` and
  `min.insync.replicas=2`, SIGTERM for restarts, and `--auto-repair-after-secs 900` for nodes
  that die for good.
- **Scheduled delivery and Postgres CDC** run on a single node or a cluster; a new leader
  takes over on failover. [CDC guide](cdc.md)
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
  [Full list](replication.md#not-done-yet-honest-list)

The roadmap is in [DESIGN.md](../DESIGN.md#roadmap).

## Status in detail

**0.5.0 is ready for production pilots.** Use it for development, CI, internal tools and
workloads you can pilot first. For business-critical production, start with a pilot and talk
to us: [vayumq.com/enterprise](https://vayumq.com/enterprise/).

- **Single node and clusters** are both tested for every release: crashes, `kill -9`
  failover, network faults, controlled restarts, auto-repair, rack failover, rolling upgrades
  with rollback, and Jepsen's Kafka test suite (valid on 0.3.0).
  [Design and limits](replication.md)
- **Run clusters the usual way:** 3 or more nodes in separate racks or zones, `acks=all` and
  `min.insync.replicas=2`, SIGTERM for restarts, and `--auto-repair-after-secs 900` for nodes
  that die for good.
- **Scheduled delivery and Postgres CDC** run on a single node or a cluster; a new leader
  takes over on failover. [CDC guide](cdc.md)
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
  [Full list](replication.md#not-done-yet-honest-list)

The roadmap is in [DESIGN.md](../DESIGN.md#roadmap).

