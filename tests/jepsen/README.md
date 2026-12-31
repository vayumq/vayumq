# Jepsen

Runs [Jepsen's Apache Kafka® test suite](https://github.com/jepsen-io/redpanda) against a 5-node VayuMQ
cluster in Docker. The suite talks to VayuMQ with the official Java client, exactly as it talks to
Kafka and Redpanda; `vayumq.clj` only tells it how to install, start, kill and pause `vayu`.

This is Jepsen's test suite run by us, not an independent Jepsen analysis.

```sh
tests/jepsen/run.sh -s --nemesis partition,kill,pause --time-limit 300
tests/jepsen/run.sh -s --txn --nemesis partition,kill,pause --time-limit 600
tests/jepsen/run.sh -s --workload list-append --nemesis partition,kill,pause --time-limit 300
```

`-s` is the suite's safe settings: acks=all, idempotent producers, read_committed, replication
factor 3. Needs Docker and about 3 GB of free memory. Results go to `/var/tmp/vayu-jepsen/store`.
Clock faults are not run: the containers share the host clock.

## Results for 0.9.0 (2026-12-31, one machine, 5 containers)

All with `-s`, `--nemesis partition,kill,pause`, on the 0.9.0 code (main `5598da7`, no code change since the `v0.9.0` tag).

| Workload | Length | Result |
|---|---|---|
| queue | 300 s | valid: 9,021 ok operations; 12 kills, 12 pauses, 20 partitions |
| queue, transactions | 600 s | valid: 7,299 ok operations; 22 kills, 20 pauses, 40 partitions |
| list-append | 300 s | valid (Elle, strict serializable): 6,124 ok operations; 8 kills, 14 pauses, 20 partitions |

## Results for 0.3.0 (one machine, 5 containers)

All with `-s`, `--nemesis partition,kill,pause`.

| Workload | Commit | Length | Result |
|---|---|---|---|
| queue, `--rate 200 --concurrency 20` | dev `7120eb7` | 1800 s | valid: 73,196 ok operations; 29 kills, 34 pauses, 57 partitions |
| queue, transactions, `--rate 100 --concurrency 20` | dev `7120eb7` | 1800 s | valid: 36,189 ok operations |
| list-append, `--rate 100 --concurrency 20` | dev `7120eb7` | 900 s | invalid: stale reads after a restart in the same leader epoch ([analysis](stale-read.md)) |
| list-append | `aec8921` (restart guard) | | invalid: sub-second reads from a deposed leader |
| list-append | `a099cff` (leader leases) | 900 s, 2 runs | valid, 2 of 2 |
| queue | release `e6f5fc0` | 2026-12-13 | valid: 99,928 ok operations; 35 kills, 27 pauses, 60 partitions |
| queue, transactions | release `e6f5fc0` | 2026-12-13 | valid: 33,833 ok operations; 26 kills, 31 pauses, 64 partitions |
| list-append | release `e6f5fc0` | 2026-12-13 | valid (Elle, strict serializable): 27,180 ok operations; 16 kills, 16 pauses, 30 partitions |

## Results for 0.2 (2026-12-08, one machine, 5 containers)

Queue workload (every acked message must be read, in order, with no duplicates). All valid:

| Faults | Length | |
|---|---|---|
| partition | 300 s | valid |
| kill | 300 s | valid |
| pause (SIGSTOP) | 300 s | valid |
| partition, kill, pause | 600 s | valid |
| transactions; partition, kill, pause | 600 s | valid |
| transactions, subscribe; partition, kill, pause | 600 s | valid |
| partition, kill, pause every 5 s | 600 s | valid |
| transactions; kill all nodes at once | 400 s | valid |
| majority-ring and leader-isolating partitions | 400 s | valid |
| transactions, subscribe; crashing clients; partition, kill, pause | 600 s | valid |
| transactions; pause and kill all nodes or a majority | 400 s | valid |

**list-append** checks strict serializability, which Kafka does not promise for reads.

- The first run found a real bug: right after a leader change, ListOffsets could return an end
  offset older than an acknowledged write. Kafka refuses that case with OFFSET_NOT_AVAILABLE
  (KIP-207). VayuMQ now does the same.
- The rerun found one remaining stale read. A leader that had been paused (SIGSTOP) served one
  read from its old state in the 40 ms after it resumed, before it learned it had been replaced.
  Kafka has the same window: it has no leader leases.
- The [2026-12-12 run](stale-read.md) also exposed a restart in the same leader epoch.
  ListOffsets now waits for the high watermark to reach the log end at leadership activation
  by returning a retriable error.
- 0.3.0 closes the deposed-leader window with
  [leader leases](../../docs/replication.md#client-read-and-write-leases): a leader serves
  clients only within 3.5 s of a heartbeat the controller acknowledged, and the controller
  elects a replacement only after the 5 s session has expired. Kafka has no such lease.

**abort** is invalid for every Kafka-compatible broker. The workload expects a consumer to rewind
after an aborted transaction, but the suite's client never rewinds (the seek is commented out in
`queue.clj`'s `safe-abort!`).
