# Tiered storage

VayuMQ can keep old log segments in S3 or an S3-compatible store (MinIO, Ceph, R2) and only the
recent ones on local disk, as Apache Kafka® tiered storage does (KIP-405). Consumers read old
offsets as before: the broker fetches them from the bucket.

```sh
# Every broker, same bucket. Credentials come from the usual AWS chain: AWS_ACCESS_KEY_ID /
# AWS_SECRET_ACCESS_KEY, web identity (EKS), ECS task role, or the EC2 instance role.
vayu start ... --remote-storage-bucket my-bucket [--remote-storage-prefix vayu/prod] \
  [--remote-storage-region eu-west-1] [--remote-storage-endpoint http://minio:9000]

# Per topic: keep 1 hour locally, 30 days in all.
kafka-topics.sh --bootstrap-server localhost:9092 --create --topic events \
  --config remote.storage.enable=true --config local.retention.ms=3600000 --config retention.ms=2592000000
kafka-get-offsets.sh --bootstrap-server localhost:9092 --topic events --time earliest-local
```

Flags also read `VAYUMQ_REMOTE_STORAGE_BUCKET`, `_PREFIX`, `_REGION` and `_ENDPOINT`. Without
a bucket, tiered storage is off and creating a tiered topic is refused.

## Topic configs

| Config | Default | Meaning |
|---|---|---|
| `remote.storage.enable` | `false` | Copy closed segments to the bucket. Can't be turned off again (as in Kafka). |
| `local.retention.ms` | `-2` | How long a copied segment stays on local disk. `-2`: `retention.ms`. |
| `local.retention.bytes` | `-2` | Local size limit per partition. `-2`: `retention.bytes`. |
| `retention.ms`, `retention.bytes` | | Total retention, local plus remote. Remote segments past it are deleted. |

Refused, with Kafka's messages: `remote.storage.enable=true` with `cleanup.policy=compact`
(compaction rewrites segments that are already copied); `local.retention.*` of `-1` or larger
than `retention.*` when that is limited; turning it off; turning it on when the broker has no
bucket.

## How it works

- **Copy.** Every 5 s the leader of each tiered partition copies closed segments whose last
  offset is below the last stable offset (so at or below the high watermark, and the aborted
  transaction list is final), oldest first, from the first offset not yet copied. Each segment
  goes up as six objects: `.log`, `.index`, `.timeindex`, `.txnindex` (aborted transactions),
  `.snapshot` (producer state at the segment's end) under
  `<prefix>/<topic>-<topic id>/<partition>/<base offset>-<uuid>`.
  Only the leader copies (RLMCopyTask).
- **Metadata.** Each partition's list of remote segments is in the Raft metadata (a single node
  keeps it in `remote-log-segments` in the partition dir). Each segment entry goes through
  `Copying` -> `Ready` -> `Deleting` -> removed, as Kafka's COPY_SEGMENT_STARTED/FINISHED and
  DELETE_SEGMENT_STARTED/FINISHED. Every change carries the leader id and leader epoch and is
  refused if they are stale, so an old leader can't mark a copy done or delete anything.
- **Crash safety.** A copy is recorded as `Copying` before the upload and `Ready` after it, and
  each attempt uses a new uuid in the object names. A crash or leader change mid-upload leaves a
  `Copying` entry: the next leader deletes its objects and copies the segment again. Readers only
  see `Ready` segments, so a half-written copy is never read, and no offset is listed twice.
  Deletion is `Deleting` first, then the objects, then the entry. If the metadata were lost the
  objects are left behind, never deleted blindly (there is no bucket sweep).
- **Local deletion.** A local segment is deleted only when a `Ready` remote copy covers all of
  its offsets and local retention says so. Followers delete up to the leader's local log start,
  and never past what the remote copies cover.
- **Reads.** Fetch below the local log start is served from the remote segment holding the
  offset: its offset index finds the position, then a ranged GET reads at most the fetch limit.
  Aborted transactions come from its `.txnindex`, so `read_committed` works. The indexes of the
  last 512 segments read are cached in memory. Followers can serve remote reads too
  (`client.rack` fetching).
- **ListOffsets.** `earliest` (-2) is the first offset still readable, remote included;
  `earliest-local` (-4) the local log start; `latest-tiered` (-5, ListOffsets v9+) the last
  remote offset. `earliest-pending-upload` (-6) is computed but needs ListOffsets v11, which
  VayuMQ does not offer yet. By timestamp, remote segments are searched first.
- **Remote retention.** The leader deletes remote segments older than `retention.ms`, the oldest
  while local plus remote size exceeds `retention.bytes`, and those below a DeleteRecords
  offset. DeleteRecords records the new log start in the metadata before the local log moves.
- **Validity.** A remote segment counts only while its leader epoch is in the current leader's
  epoch history with the same end (Kafka's isRemoteSegmentWithinLeaderEpochs). Readable segments
  must be contiguous down from the local log start: `earliest` stops at the first gap.
- **Topic deletion** deletes the topic's objects (best effort).

## Why the metadata is in Raft

Kafka keeps remote segment metadata in a replicated internal topic, `__remote_log_metadata`
(TopicBasedRemoteLogMetadataManager). KIP-405 rejected keeping it only in the object store:
listing a bucket is slow and not consistent everywhere, and a leader change would need it. In
VayuMQ the cluster metadata is already a replicated, fenced log (Raft), applied by every node,
so the remote segment list lives there, next to the partition's leader and epoch it is fenced
by. It survives leader changes and restarts the same way the ISR does. Its size is one entry per
remote segment (about 150 bytes); with 1 GiB segments that is small.

## Upgrade

The new metadata command and topic configs need metadata level 11. A cluster takes tiered topics
once every node runs a release with tiered storage and the level is finalized. Level 10 is used
by streams groups on another branch; this branch must merge after it.

## What could break, and what covers it

| Area | Risk | Handling |
|---|---|---|
| Replication | A new follower can't fetch offsets that are only remote | It gets OFFSET_OUT_OF_RANGE with the leader's local log start and starts there. Kafka sends OFFSET_MOVED_TO_TIERED_STORAGE (109) and also restores producer state and leader epochs from the remote copy; VayuMQ does not (see Limits). |
| Leader change | Two leaders copy the same segment | Epoch fence on every change; the stale one's entries are cleaned by the new leader. Overlapping `Ready` copies are allowed and read correctly. |
| Unclean election | Remote segments from the lost lineage | Not read and not deleted (epoch check). |
| Crash recovery | Upload half done; local deleted before upload done | `Copying` entries cleaned; local deletion waits for `Ready`. |
| Compaction | Rewrites copied data | Refused on tiered topics. |
| Transactions | Aborted list of a copied segment changes | Copies stop at the LSO; `.txnindex` uploaded. |
| DeleteRecords | Remote reads below the new start | Start recorded in metadata first; remote retention removes segments below it. |
| JBOD | Moving a partition between dirs | The remote list and producer snapshots move with it. |

## Limits

- S3-compatible stores only (no Azure Blob or GCS yet; `object_store` supports both, so adding
  them is a flag).
- No remote read caching of segment data, only indexes; each remote fetch is one ranged GET.
- Share groups read the local log only.
- A follower that restarts from an empty disk starts at the leader's local log start; producer
  state is not restored from the remote snapshot, so idempotent producers older than the local
  log are not known to it.
- Copy and expiry run once every 5 s per partition, one segment at a time; no copy rate limit
  (Kafka's `remote.log.manager.copy.max.bytes.per.second`).
- An old leader still uploading when a new leader cleans its `Copying` entry may leave objects
  behind (no data loss; they are never read).

## Sources

Read for this design: Apache Kafka (`core/.../log/remote/RemoteLogManager.java` copy and
expiration tasks, `storage/.../log/remote/metadata/storage/` RLMM and its state machine,
`RemoteLogSegmentState`, `UnifiedLog` local/remote retention and `fetchOffsetByTimestamp`,
`LogConfig` remote storage validation, `ListOffsetsRequest` -4/-5/-6, error 109
OFFSET_MOVED_TO_TIERED_STORAGE) and SlateDB (use of the `object_store` crate). Ideas only from
AutoMQ and Inkless. No code was copied from Redpanda, and none from Confluent or WarpStream was
read.
