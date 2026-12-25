# Node journal (`--durability-log journal`)

Status: behind a flag. The default (`partition`) is unchanged.

## Why

With fsync before ack, every produce fdatasyncs each partition it wrote. A request that touches
8 partitions costs 8 fdatasyncs, and the disk can do only so many. The journal makes it one: every
acked batch is also appended to one file per node, and that file is the only one fdatasynced
before the ack. Segments are still written as today (page cache) and fsynced in the background.

Kafka has no journal (it acks before fsync by default). The writer loop (drain the queue, one
write, one fdatasync, wake every waiter) is the idea of Iggy's per-partition WAL writer, applied
to one file per node; Iggy itself has no journal shared across partitions. Nothing was copied;
the format and code are our own.

## Write path

1. The append writes the batch to its segment (page cache), under the partition lock, as today.
2. Still under the lock, it appends a journal record to an in-memory queue and remembers the
   queue position (LSN) of its partition's last record.
3. One writer thread drains the queue: one `pwrite` of everything queued, one `fdatasync`, then it
   publishes the new durable LSN. Producers that arrive during a round go into the next one.
   A produce queues its partitions one after the other and holds the writer meanwhile: a
   writer woken from idle waits for the produces still queuing (at most 1 ms), so that one
   request's partitions share one fdatasync. Without this, in-flight 1 gained nothing (two
   fdatasyncs per request); a fixed 50 µs quiet window helped only in some runs.
4. `make_durable` waits for the durable LSN to pass the partition's last LSN, then moves
   `durable` and the high watermark as today. If the partition has a batch that skipped the
   journal (below) and is not fsynced yet, it fsyncs the segment instead, as `partition` does. acks=1 and acks=all keep their meaning: the
   leader's ack waits for its journal fsync; acks=all also waits for the ISR, whose followers
   journal their own appends the same way.

## Many producers: skip the journal

The journal wins when the disk waits on fsync round trips: one fdatasync instead of one per
partition. With many requests in flight the disk is busy with bytes instead, and the journal
writes every batch twice (journal now, segment in the background), so the same disk acks about
half as much. Per-partition group commit then batches well on its own: each partition's fsync
covers every request waiting on it. So when more than 8 produce requests wait for their ack, new
batches skip the journal and are acked by their segment's fsync, exactly as in `partition` mode.

A batch that skipped the journal is not in it, so a later journal record of the same partition
could be replayed after a power loss onto a log that lost the skipped batch, leaving a gap. To
rule that out, a partition keeps skipping until a segment fsync has covered its last skipped
batch (`Log::skipped` below `Log::synced`). Every journal record therefore follows a log that is
durable without it, and replay appends contiguously as before.

The threshold sits between the workloads measured: one producer with 5 requests in flight is
faster with the journal; 4 producers with 5 in flight each (20 requests) are faster without it.

More journals (one per partition group, each with its own writer and fsync stream) were tried
first and dropped: they do not reduce the bytes written twice, and they split one request across
several fdatasyncs again, which loses the in-flight 1 gain. Iggy
(core/partitions/src/persistence.rs, `append_batch`) and Redpanda (`consensus::flush_log`,
src/v/raft/consensus.cc) spread fsyncs the same way `partition` does: one log and one group
commit per partition.

## Ack before fsync

Topics with `flush.messages` above 1 (ack before fsync) skip the journal. Switching a topic back
to fsync before ack fsyncs its active segment first, so the journal never has to cover writes
acked before an fsync.

## Record

    len u32 | crc32c u32 | kind u8 | topic id 16 bytes | partition i32 | generation u32 | batch

`crc32c` covers everything after it, the batch's base offset included (the batch's own CRC does
not cover it). `kind` says whether the batch's leader epoch is real (replicated partitions) and
must go into the epoch cache on replay. The generation is the partition's truncation count
(below).

Files are `journal/<seq>.journal`, a new one after 64 MiB. A new file is followed by an fsync of
the directory before anything in it is acked.

## Trimming

A journal file can go once every batch in it is in an fsynced segment. Segments are fsynced on
roll and by the 10 s checkpoint pass (`maintenance`). Every record was written to its segment
before it was queued, so: once a file is closed, the next checkpoint pass that finishes without
error makes all of it redundant. The pass deletes the files that were closed when it started.

## Truncation

A follower that truncates (diverged log, reassignment) must not get the cut batches back from the
journal. Each partition has a generation, stored in `<partition>/journal-generation` and in each
record. Truncation fsyncs the segment, writes generation + 1, then cuts. Replay skips records of
an older generation. A crash between the two steps leaves the segment uncut and durable, which is
the state before the truncation; the fetcher truncates again.

Deleted topics: records name the topic id, so records of a deleted topic, or of an older topic
with the same name, match nothing and are skipped. DeleteRecords and retention only move the log
start or drop whole fsynced segments; replay restores the log start from its file afterwards.
Compaction rewrites only sealed, fsynced segments, whose records replay skips.

## Recovery

On start, before serving, and whether or not the flag is set:

1. Each partition recovers its segments as today (checkpoint, CRC scan of the tail).
2. Journal files are read in order. Each record is checked (length, CRC); a file stops at its
   first bad record (a torn tail: never acked). The record's partition is looked up by topic id
   and index; unknown partitions and older generations are skipped.
3. A batch that ends below the partition's log end is already there: skipped. One that starts at
   or after it is appended (followers may have offset gaps after compaction). One that overlaps
   the log end cannot happen; it is logged and the partition's later records are skipped.
4. Touched partitions are fsynced and checkpointed, then the journal files are deleted.

A crash during replay leaves the journal in place; the next start replays again and skips what
is already there.

## Crash model

| Crash point | What survives | Result |
|---|---|---|
| before the journal fsync | maybe the segment bytes | not acked; may be kept, as today |
| after the journal fsync, segment bytes lost (power loss) | journal record | replayed |
| torn journal write | a prefix of a round | CRC stops replay at the tear; nothing torn was acked |
| during replay | journal, partly replayed segments | replay again; done batches are skipped |
| after a truncation | generation file, cut segment | old records skipped |
| a batch skipped the journal (busy) | the segment up to its fsync, which came before its ack | later records of the partition start at or after that point, no gap |
| journal write or fsync fails (disk full, I/O error) | | the broker exits before acking, as an fsync failure does today |

A `kill -9` keeps the page cache, so `tests/crash.sh` only checks that the journal path acks and
recovers correctly; the unit tests drop unsynced segment bytes on purpose to test replay.

## What it changes for readers

Followers and consumers read segments as today. Followers may read batches before the leader's
journal fsync, as they read them before its segment fsync today. Consumers see nothing above the
high watermark, which moves only after the journal fsync (and the ISR). Zero-copy fetch sends
from segment files in the page cache as today.

## Limits

- One journal per data dir, one writer thread.
- The journal holds up to one checkpoint interval (10 s) of writes, plus the open file.
- A build without the journal ignores it. After a crash, start a build with the journal once
  (with or without the flag: replay runs on every start) before going back to an older one.
- Under load the journal is `partition` mode (see Many producers), so it is no faster there.
  The threshold of 8 requests is fixed; it was measured on one disk only.

## Measured

One 8-core laptop, QLC NVMe, ext4. `vayu bench`, 8 partitions, 1 KB records, acks=all, 10 s
after 2 s warmup, a fresh broker per run, 3 interleaved runs, MB/s:

| | `partition` | `journal` | median |
|---|---|---|---|
| 1 producer, in-flight 1 | 35.5, 35.1, 15.4* | 48.6, 47.5, 48.9 | +38% |
| 1 producer, in-flight 5 | 126.7, 127.7, 126.7 | 112.8*, 183.9, 182.8 | +44% |
| 20 producers | 690, 701, 29* | 673, 195*, 709 | -3% |

\* The disk stalled for seconds (all fsyncs ~1 s) after earlier runs had written ~10 GB; it hit
both modes. Three more 20-producer pairs: `partition` 70*, 36*, 709; `journal` 68*, 710, 41*.
Without the stalled runs, 20 producers average 700 MB/s with `partition` and 697 with `journal`:
the same within noise, as expected from the same code path. Before the skip, `journal` measured
360 MB/s against 604 there, because the disk wrote every byte twice.
