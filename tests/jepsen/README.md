# Jepsen

Runs [Jepsen's Kafka test suite](https://github.com/jepsen-io/redpanda) against a 5-node VayuMQ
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

## Results (2026-12-08, one laptop, 5 containers)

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
  by returning a retriable error. The deposed-leader window above remains.

**abort** is invalid for every Kafka-compatible broker. The workload expects a consumer to rewind
after an aborted transaction, but the suite's client never rewinds (the seek is commented out in
`queue.clj`'s `safe-abort!`).
