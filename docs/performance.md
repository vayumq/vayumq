# Performance notes

Where the broker spends CPU on the produce and replication path, what changed for 0.8, and what
was tried and left out. Measure before changing any of it.

## Where the CPU went (0.8 before these changes)

Profile of one broker at 300 MB/s (3 nodes, 100 partitions, 1 KiB records, acks=all, RF=3, fsync
before ack), time including callees:

| | share |
|---|---|
| follower loop (`cluster::follow`: fetch, append, fsync wait) | 23-24% |
| client connections (`server::serve_in`) | about 22% |
| fsync tasks on the tokio blocking pool | 17% |
| leader side of follower fetches (internal RPC server) | 13-14% |
| tokio workers parking and waking | 11-12% |

Two lines in such a profile mislead:

- `BlockingTask<...worker::Launch>` (about 79%) is tokio's worker threads, which run inside the
  blocking pool. It is not `spawn_blocking` work.
- The blocking task named after `coord_log::Log::append` is the fsync of the data partitions. Its
  closure (`move || file.sync_data()`) is identical to the one in the partition fsync, the linker
  folds them into one function, and the binary has no separate symbol for the partition one. It
  is not offset commits.

Per produced batch and partition, the leader spawned a task, sent the fsync to the blocking pool
and back, woke the waiting task after the fsync and again after the followers caught up, and woke
the request's reply after that. Each follower had its own fetch loop and connection per
partition, with a blocking-pool fsync per fetch.

## What changed

- **fsync threads per data dir** (`data/partition.rs`, `Syncer`). An append queues its partition;
  one of at most 8 threads of the data dir fsyncs everything written to it so far, records it
  durable, moves the high watermark and wakes the waiters itself. A partition is queued at most
  once, and waiters that arrive during an fsync share the next one. Kafka fsyncs inline on its
  request and fetcher threads (`UnifiedLog.append`, `flush` when `flush.messages` is reached);
  iggy runs one durability barrier per group of queued writes with a bounded number of file syncs
  at once (`core/partitions/src/persistence.rs`, `append_batch`, `FILE_SYNC_CONCURRENCY`).
- **No task per partition per produce** (`data::produce_txn`). The fsync is queued as the batch
  is appended, so a reply that is dropped no longer needs a detached task to finish it. The
  request waits in one future, partition by partition with one shared deadline, and with acks=all
  only for the high watermark, which never passes what is fsynced on the leader. Kafka parks the
  request in the produce purgatory and completes it when the high watermark moves
  (`DelayedProduce`, `ReplicaManager` `checkAndComplete`).
- **Replica fetch copies** (`cluster/rpc.rs`, `cluster.rs` `decode_fetched`). The reply goes out in
  one vectored write instead of being copied behind its length, and the follower keeps the
  batches in the buffer it read into instead of zeroing one and copying out of it.

Durability is unchanged: the default is still fsync before ack on every in-sync replica, and
nothing is acked or shown to consumers before its fsync.

### Measured

One 8-core laptop shared with other work, 3 nodes on one machine, data on tmpfs (so disk
latency does not drown the hand-off cost), 4 tokio workers per node like a 4-vCPU host, 100
partitions, RF=3, acks=all, 1 KiB records at 60 MB/s, 4 consumers of one group calling
`commitAsync` after every poll. Broker CPU (user + system) and context switches over 30 s, 3
interleaved runs each:

| | CPU s per GB | context switches per GB | p99 produce |
|---|---|---|---|
| before | 11.3 (11.0-11.5) | 352k (350k-357k) | 1.9 ms |
| after | 10.3 (9.9-10.3) | 327k (315k-330k) | 1.9 ms |

tmpfs makes fsync nearly free, so this shows only the hand-off part. The same test on the laptop's
own NVMe drive (shared with other work) saturates the disk at 11-17 MB/s with second-long
latencies, close to how the CPU climbed near saturation on AWS. There, 3 interleaved runs each:

| | CPU s per GB | context switches per GB |
|---|---|---|
| before | 23.8 (18.4-31.5) | 342k (210k-446k) |
| after | 15.1 (14.5-17.6) | 180k (177k-259k) |

Throughput was not lower (13.5-15.7 MB/s after, 11.1-17.2 before). The spread is wide: treat it
as a direction, not a number.

## Tried and left out

**One fetch for all the partitions a follower takes from one leader** (Kafka's replica fetcher
thread, `AbstractFetcherThread`): one request, reply and fsync wait per round instead of per
partition. It cut context switches by about 10% but cost 20-30% more broker CPU in the test above,
at 20 and 60 MB/s: each round touched every followed partition (position, roles, a JSON entry
each way, the leader re-reading every partition on each wakeup), and with small batches rounds
are about as frequent as batches. It would need Kafka's incremental fetch sessions (KIP-227:
only partitions with news travel) to pay off.
