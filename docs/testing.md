# Testing

The tests break the broker on purpose and check that no acknowledged write is lost. Every test
below is a script you can run yourself.

| Test | What it does | Result |
|---|---|---|
| [`tests/crash.sh`](../tests/crash.sh) | `kill -9` a single node under load, 5 times | 340,216 acked, 0 lost, 0 duplicated |
| [`tests/crash.sh`](../tests/crash.sh) with `POWERCUT=1` | 20 power cuts under load: [LazyFS](https://github.com/dsrhaslab/lazyfs) (the tool Jepsen uses) drops every write not yet fsynced | 1,649,998 acked, 1,649,998 found, 0 lost, 0 duplicated, 0 out of order |
| [`tests/kill-all.sh`](../tests/kill-all.sh) | `kill -9` every node of a 3-node cluster at once (or one, then the rest), restart in a random order, 20 rounds | 1,261,555 acked, 1,261,555 found, 0 lost, 0 duplicated, 0 out of order |
| [`tests/jepsen/`](../tests/jepsen/) with `VAYU_JEPSEN_SKEW` | Jepsen's queue test, two nodes on skewed clocks (+300 s running 10% fast, -180 s running 10% slow), partitions, kill, pause | 0.9.2: 6 of 6 runs valid (up to 7 whole-cluster kills per run). 0.9.1 and 0.9.0 failed it: acked records lost or unreadable after a whole-cluster crash |
| [`tests/scale.sh`](../tests/scale.sh) | 10,000 partitions on 3 nodes (RF 3): one record into each, restart every node, `kill -9` one | every record read back; leaders again 1 s after the kill |
| [`tests/failover.sh`](../tests/failover.sh) | `kill -9` the partition leader of a 3-node cluster, 10 times | 799,358 acked, 0 lost, 0 duplicated |
| [`tests/partition.sh`](../tests/partition.sh) | Cut, slow and pause network links between nodes, 82 rounds | 6,536,860 acked, 0 lost, 0 duplicated |
| [`tests/jepsen/`](../tests/jepsen/) | Jepsen's Apache Kafka® test suite, 5 nodes: partitions, kill, pause, transactions | 0.9.0 (2026-12-31): queue valid: 9,021 ok operations; 12 kills, 12 pauses, 20 partitions; transactions valid: 7,299 ok operations; 22 kills, 20 pauses, 40 partitions; list-append valid (Elle, strict serializable): 6,124 ok operations; 8 kills, 14 pauses, 20 partitions. 0.3.0 release (longer runs): queue valid: 99,928 ok operations; 35 kills, 27 pauses, 60 partitions; transactions valid: 33,833 ok operations; 26 kills, 31 pauses, 64 partitions; list-append valid (Elle, strict serializable): 27,180 ok operations; 16 kills, 16 pauses, 30 partitions |
| [`tests/transactions.sh`](../tests/transactions.sh) | `kill -9` the transaction coordinator and leaders | 6,000 of 6,000 read exactly once |
| [`compat/run.sh`](../compat/) | 50 scenarios across 10 Kafka clients (Java 2.8, 3.0, 3.6, 3.7 and 4.3; librdkafka 1.9 and 2.16; Go; Node), plus a perf test and a transaction test on each Java version | 57 of 57 pass |
| [`compat/admin-scripts.sh`](../compat/README.md#admin-scripts) | Apache Kafka 4.3.1 admin tools against a 3-node cluster, output checked | 18 of 18 scenarios pass |
| [`tests/upgrade.sh`](../tests/upgrade.sh) | Rolling upgrade 0.4.0 → 0.5.0 under load, with rollbacks before and after finalizing | 220,552 acked, 0 lost, 0 duplicated |
| [`tests/upgrade.sh`](../tests/upgrade.sh) | Rolling upgrade 0.7.0 → 0.8.0 under load, with rollbacks before and after finalizing | 158,678 read, every ack read, 0 lost, 0 duplicated |
| [`tests/upgrade.sh`](../tests/upgrade.sh) | Rolling upgrade 0.9.1 → 0.9.2 under load (metadata level 14 → 15), with rollbacks before and after finalizing | 148,463 acked, every ack read, 0 lost, 0 duplicated, replicas byte-identical |
| [`tests/upgrade.sh`](../tests/upgrade.sh) | Rolling upgrade 0.9.0 → 0.9.2 under load (metadata level 12 → 15) | 72,371 acked, every ack read, 0 lost, 0 duplicated, replicas byte-identical |
| [`tests/tiered-storage.sh`](../tests/tiered-storage.sh) | 3 nodes copying old segments to S3 (MinIO), `kill -9` the leader twice during uploads, then restart a node | 156,594 acked, all read back from offset 0 unchanged, 0 lost, 0 duplicated |
| [`tests/tiered-storage.sh`](../tests/tiered-storage.sh) with `S3_BUCKET` | The same test against a real AWS S3 bucket (ap-south-1) from an EC2 instance role | 159,536 acked, all read back from S3 unchanged after 2 leader kills and a restart, 57 segments copied and expired, 0 tiering errors |
| [`tests/commit-storm.sh`](../tests/commit-storm.sh) | 4 consumers commit after every poll on 100 partitions; `kill -9` the group coordinator | 202,686 commits, 0 timeouts, committed offsets never went backwards, 100 of 100 partitions match |
| [`tests/commit-order.sh`](../tests/commit-order.sh) | One consumer sends commits for one partition without waiting; 1 node, 3 nodes, and 3 nodes with the coordinator killed (`kill -9`); classic and consumer protocols | 1,205,185 commits; the committed offset never went backwards or behind an acknowledged commit, and ended at the last one sent |
| [`tests/streams-groups.sh`](../tests/streams-groups.sh) | Kafka Streams with `group.protocol=streams` and exactly-once, 1 and 3 nodes, kills and scaling | pass |
| [`tests/listeners.sh`](../tests/listeners.sh) | 3 named listeners per node (one SASL) under different host names | each listener's clients see only their own addresses |
| [`tests/elr.sh`](../tests/elr.sh) | 3 nodes, min.insync.replicas=2: stop both followers (one while the ISR is still at 2), `kill -9` the leader, restart the crashed leader and the stale follower | no leader until the eligible replica is back, then it leads; 19,208 acked, 0 lost, 0 duplicated |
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

**0.9.2 is ready for production pilots.** Use it for development, CI, internal tools and
workloads you can pilot first. For business-critical production, start with a pilot and talk
to us: [vayumq.com/enterprise](https://vayumq.com/enterprise/).

- **Single node and clusters** are both tested for every release: crashes, `kill -9`
  failover, network faults, controlled restarts, auto-repair, rack failover, rolling upgrades
  with rollback, whole-cluster crashes and power cuts, and Jepsen's Kafka test suite (valid on
  0.9.2, also with skewed clocks).
  [Design and limits](replication.md)
- **Run clusters the usual way:** 3 or more nodes in separate racks or zones, `acks=all` and
  `min.insync.replicas=2`, SIGTERM for restarts, and `--auto-repair-after-secs 900` for nodes
  that die for good.
- **Scheduled delivery** runs on a single node or a cluster; a new leader takes over on
  failover.
- **Across separate servers:** 3 VMs on AWS, one node each, a producer on a fourth. 12 rounds
  of kill -9, 30-second network cuts (iptables) and restarts per run: 3,698,766 and 3,702,657
  records acknowledged with acks=all, every one read back, 0 lost, 0 duplicated, 0 out of order.
- **3-day soak:** 3 nodes on AWS, 408 kills and restarts (340 `kill -9`), on a 0.4.0 build:
  51,840,315 records acknowledged, every one read back once and in order, 0 lost, no leak.
- **Not proven yet:** there is no independent Jepsen analysis (we run Jepsen's suite ourselves;
  it is valid on 0.9.2), and no finished multi-day soak of 0.9 (a 3-day soak of a 0.9.1 build
  started on 2027-01-01; the finished 3-day soak above was on 0.4.0).
  No deterministic simulation yet; disk faults (disk full, fsync
  failure, corruption) are tested on one broker.
- **Not supported yet:** a cluster upgraded from 0.3 keeps one partition each in
  `__consumer_offsets` and `__transaction_state`.
  [Known gaps](https://docs.vayumq.com/guides/kafka-compatibility/#known-gaps)

The roadmap is in [DESIGN.md](../DESIGN.md#roadmap).
