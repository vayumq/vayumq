# S3 topics

An S3 topic keeps its records in S3 or an S3-compatible store (MinIO, Ceph, R2), not on broker
disks, and does not replicate them between brokers: the object store keeps them durable. This is
Apache Kafka® KIP-1150's "diskless topics", the design WarpStream, AutoMQ and Aiven Inkless use.

What you get: no cross-zone replication traffic, no large disks, and brokers that hold no
partition data, so adding or removing one takes seconds. What it costs: latency. An acks=all
produce to an S3 topic waits for an object upload and a metadata commit, so it takes hundreds of
milliseconds, not a few. Normal topics keep the fast local-disk path; choose per topic.

```sh
# Every broker of the cluster, same bucket (see docs/tiered-storage.md for credentials).
vayu start ... --peers ... --remote-storage-bucket my-bucket [--remote-storage-prefix vayu/prod] \
  [--remote-storage-region eu-west-1] [--remote-storage-endpoint http://minio:9000]

kafka-topics.sh --bootstrap-server localhost:9092 --create --topic clicks --partitions 12 \
  --config vayu.storage=s3
```

## Topic config

| Config | Default | Meaning |
|---|---|---|
| `vayu.storage` | `local` | `s3`: records live in the object store. Set at creation only. |
| `retention.ms`, `retention.bytes` | | As for any topic; applied to whole stored chunks. |
| `compression.type`, `message.timestamp.type`, `max.message.bytes` | | As for any topic. |

Refused: `vayu.storage=s3` on a single node (it needs the cluster's Raft metadata), without
`--remote-storage-bucket`, or before every node runs a release with S3 topics (metadata level
12); with `cleanup.policy=compact`; with `remote.storage.enable=true` (everything is in the
store already); changing `vayu.storage` after creation. Replication factor, replica
assignment, reassignment and leader elections do not apply: an S3 topic has no replicas.

## How it works

- **Write.** Any broker takes produce for any partition. Each broker collects the batches it is
  sent, from every S3 partition, for up to 250 ms or 8 MiB, validates them as for a normal topic,
  and uploads them as **one object** (`<prefix>/_s3/<ms>-<uuid>`), grouped by partition. One PUT
  per broker per interval, however many partitions: that keeps request costs low.
- **Commit.** Then one metadata command through Raft (`Cmd::S3`, `S3Op::Commit`) lists the
  object's batches. Applying it, in log order on every node, assigns each batch its offsets,
  checks idempotent producers' sequences (duplicates get their original offsets back), and
  adds an index entry: offsets `base..=last` are bytes `pos..pos+len` of the object.
- **Ack.** A produce is answered only after the PUT succeeded and the commit was applied, with
  the offsets the commit gave. acks=0, 1 and all all wait for both; durability is the object
  store's. A failed upload or commit answers the produce with a retriable error.
- **Read.** Any broker serves any partition: it looks up the entry holding the offset in its
  copy of the metadata, fetches the object (once, then from a 256 MiB in-memory cache, so one GET
  serves every partition in the object) or a byte range of a merged object, and writes the real
  base offsets into the batches it returns. A consumer with `client.rack` that reaches a broker
  outside its rack is sent to one inside it (KIP-392 preferred read replica), so reads need no
  cross-zone traffic either.
- **Metadata.** For an S3 partition, Metadata names a live broker as leader (spread by
  partition) and every live broker as replica and in-sync, leader epoch 0. When brokers come
  and go, clients just move.
- **Merging.** Each broker looks after some partitions (the one Metadata names as leader). Every
  10 s it merges a partition's small entries older than 30 s into one object for that
  partition, up to 64 MiB, with a sparse (offset, position) index at its end for ranged reads,
  then swaps the index entries (`S3Op::Merge`, compare-and-set: refused if the entries changed).
  This keeps the index small and the old shared objects can go.
- **Retention.** The same broker drops whole entries from the front past `retention.ms` (by
  their max timestamp) or `retention.bytes` (`S3Op::Trim`). DeleteRecords moves the log start
  the same way.
- **Deleting objects.** The metadata counts each object's live bytes. At 0 (merged, past
  retention, its topic deleted) it is dead; the controller deletes it 2 minutes later, so reads
  that looked it up just before still finish, then forgets it.
- **Orphans.** A broker that crashes between its upload and its commit leaves an object no
  entry names. Every 5 minutes the controller first records a sweep in the metadata (`S3Op::Sweep`:
  objects named more than 10 minutes ago that are not committed by now never will be, any later
  commit of one is refused), then deletes such objects. The order makes it safe: an object is
  either committed before the sweep and kept, or refused after it.

## Failures

| Case | What happens |
|---|---|
| Broker crash before the PUT | Nothing acked; the producer retries on another broker. |
| Crash between PUT and commit | Nothing acked; the object is an orphan, swept after 10 min. |
| Crash after the commit, before the answer | Committed but not acked; an idempotent producer's retry is a duplicate and gets the original offsets. |
| Commit proposal retried by the RPC layer | Applied once (the object id is checked). |
| Object store slow or down | Uploads fail or time out: produce gets KAFKA_STORAGE_ERROR (retriable); reads of uncached data fail the same way. Nothing is acked or lost. Waiting batches are capped at 64 MiB per broker, then produce is refused until uploads catch up. |
| Raft majority lost | Commits can't apply: produce fails, never acks. Reads of what is committed go on. |
| Split brain | A broker cut off from the Raft majority can upload but never commit; offsets are only ever assigned by the Raft log, so two brokers can't hand out the same offset. No leader epochs are needed. |
| Broker added or removed | It holds no data. Metadata spreads partitions over the live brokers again. |

## Latency and cost

Measured with `tests/s3-topics.sh` on one machine with MinIO in Docker (so the PUT is fast and
local; on AWS S3 a PUT is typically 50-200 ms p99, more under load):

- Produce, acks=all, one record at a time: p50 268 ms, p99 284 ms, max 371 ms. A normal topic
  with replication factor 3 on the same cluster: p50 2 ms, p99 13 ms.
- A 3-node cluster at 3000 records/s over 3 partitions for about 45 s, with two brokers killed
  with `kill -9` in turn and a fourth added and removed: 130,237 records acked, all read back
  once and in order. 356 objects (about 6 MB); merging left 34 of them about 165 s after the
  load stopped (30 s until entries are merged, then 2 minutes before the old objects are deleted).
- Requests counted by the three brokers since their last restart, including the 200
  single-record produces: 488 PUTs, 161 GETs,
  362 DELETE requests.

What to expect on real S3: produce p50 about 300-500 ms and p99 up to about 1 s (250 ms linger,
then the PUT, then a Raft commit), which matches the targets KIP-1163 states. Consumers see a
record once it is committed, so end-to-end latency is the same order. Requests: one PUT per broker
per 250 ms while it receives writes (about 10 million a month per busy broker, about $50 at S3
standard prices), plus GETs: one per object per broker that serves reads of it (then cached),
and merge traffic. No cross-zone replication bytes.

## Limits (v1)

- **No transactions.** A transactional produce to an S3 topic gets INVALID_RECORD. Kafka's own
  diskless work defers them too (KIP-1163). Idempotent producers work.
- No compaction (`cleanup.policy=compact`), no share groups, no scheduled delivery into an S3
  topic, no tiered storage on top (it is all remote already).
- Cluster mode only; one object store for the cluster.
- One upload and commit in flight per broker: throughput per broker is about 8 MiB per upload
  round trip. More brokers add throughput.
- The index lives in the Raft metadata. Merging keeps it to about one entry per 16-64 MiB per
  partition plus the last minute or so of small entries; a cluster storing very many terabytes
  in S3 topics would want it in a separate log, as KIP-1164's coordinator does.
- Producers always go to the broker Metadata names for the partition, not one in their own zone
  (Kafka's KIP-1163 adds a rack field to Metadata for that); consumers do pick one in their zone.
- Read cache: FIFO by bytes, no request coalescing: two fetches of an uncached object at once
  make two GETs.
- Merging reads and writes whole entries in memory (up to 64 MiB at a time); ListOffsets by
  timestamp reads a whole entry.
- Producer state expires after a fixed 24 h idle (Kafka's producer.id.expiration.ms default).

## Sources

Read for this design: Apache Kafka KIP-1150 (diskless topics), KIP-1163 (diskless core: the
shared WAL segment, buffering and upload, offsets written in on read) and KIP-1164 (the batch
coordinator's commit, idempotence checks, duplicates and orphan files); AutoMQ
(`S3Storage.java` upload and commit, `CommitStreamSetObjectRequest.java`,
`CompactionManager.java` for merging stream set objects); Tansu (`produced_batches.rs`:
idempotent batches kept per partition in object-store metadata); SlateDB (object store use,
fencing writers through a manifest, which the Raft log replaces here). Ideas only from the Aiven
Inkless docs; no Inkless, Confluent or WarpStream code was read.
