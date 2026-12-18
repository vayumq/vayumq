# Share groups (queues)

VayuMQ supports Kafka share groups (KIP-932, "queues for Kafka", GA in Kafka 4.1+). Consumers in
a share group read the same partitions together: each record goes to one consumer at a time, and
each consumer acknowledges records one by one. A record that is not acknowledged in time goes to
another consumer. Unmodified Kafka clients work: `KafkaShareConsumer` (kafka-clients 4.1+) and
`kafka-share-groups.sh`.

```sh
# Records produced before the group existed are not read unless the group starts at the earliest offset:
kafka-configs.sh --bootstrap-server localhost:9092 --alter --entity-type groups --entity-name jobs \
  --add-config share.auto.offset.reset=earliest
kafka-console-share-consumer.sh --bootstrap-server localhost:9092 --topic orders --group jobs
kafka-share-groups.sh --bootstrap-server localhost:9092 --list
kafka-share-groups.sh --bootstrap-server localhost:9092 --describe --group jobs [--members|--state]
kafka-share-groups.sh --bootstrap-server localhost:9092 --reset-offsets --group jobs --topic orders --to-earliest --execute
kafka-share-groups.sh --bootstrap-server localhost:9092 --delete --group jobs
```

## How it works

- **Acquire.** A ShareFetch acquires available records for the consumer for
  `share.record.lock.duration.ms` (30 s). Each acquisition counts one delivery.
- **Acknowledge.** `ACCEPT` (done), `RELEASE` (deliver again), `REJECT` (never deliver again; the
  record is archived). Acknowledgements ride on the next ShareFetch or go in a ShareAcknowledge
  (`commitSync`). An acknowledgement is answered only after it is durable.
- **Retries.** A released record, or one whose lock ran out (consumer crashed or too slow), is
  delivered again. After `share.delivery.count.limit` deliveries (5) it is archived instead, so a
  poison record stops. A record already delivered `ceil(limit / 2)` times is delivered alone, so
  it cannot take a whole batch down with it.
- **Session end.** When a consumer closes, or its connection drops, the records it holds are
  released at once (not after the lock timeout).
- **Window.** Per partition the in-flight window runs from the share-partition start offset (SPSO,
  everything before it is done) to the end offset (SPEO). At most
  `share.partition.max.record.locks` (2000) records are in flight per partition.
- **Assignment.** The coordinator assigns partitions (Kafka's simple assignor): each member
  gets a share of the subscribed partitions; with more members than partitions, partitions are
  shared. Members never wait for a rebalance.

## Durability and failover

The state of each share partition (SPSO plus the state and delivery count of each in-flight record)
lives in the same log as committed consumer offsets: `consumer_offsets.log` on a single node,
the group's partition of `__consumer_offsets` (replicated, acks=all) in a cluster. The group's
coordinator is also its share coordinator; the partition leader holds the in-memory share partition and writes its
state there over the internal port.

- Every acknowledgement, release and lock expiry is written before it takes effect. Acquiring
  is not written (Kafka does not either), so after a crash or a leader change records that were
  acquired but not acknowledged are delivered again, and the delivery still counts.
- An accepted or rejected record is never delivered again.
- A new partition leader reads the state with its leader epoch, which fences the old leader's
  writes. Altering the offsets bumps the state epoch, which fences leaders holding the old state.
- Members are not persisted: after the coordinator moves, consumers rejoin (the client does this).

## Settings

Group configs (`kafka-configs.sh --entity-type groups --entity-name <group>`), with Kafka's
defaults and limits:

| Config | Default | Range |
|---|---|---|
| `share.auto.offset.reset` | `latest` | `latest`, `earliest`, `by_duration:<ISO-8601 duration>` |
| `share.record.lock.duration.ms` | 30000 | 15000 to 60000 |
| `share.delivery.count.limit` | 5 | 2 to 10 |
| `share.partition.max.record.locks` | 2000 | 100 to 4000 |
| `share.session.timeout.ms` | 45000 | 45000 to 60000 |
| `share.heartbeat.interval.ms` | 5000 | 5000 to 15000 |
| `share.isolation.level` | `read_uncommitted` | `read_committed`, `read_uncommitted` |
| `vayu.share.retry.backoff.ms` (VayuMQ) | 0 (off) | 0 to 3600000 |
| `vayu.share.retry.backoff.max.ms` (VayuMQ) | 600000 | 0 to 86400000 |

With `share.isolation.level=read_committed` consumers get only committed transactional records:
reads stop at the last stable offset and records of aborted transactions are archived, never
delivered (as Kafka's SharePartition does).

`share.auto.offset.reset` takes effect when the group first reads a partition. Other changes take
effect for a partition the next time its state is written.

## Delayed jobs with retries

A scheduled topic plus a share group gives you a delayed job queue with retries, with nothing but
Kafka clients:

1. Produce the job to `vayu.schedule` with the headers `vayu-target: jobs` and
   `vayu-deliver-after: <ms>` (or `vayu-deliver-at`). VayuMQ appends it to `jobs` when it is due.
2. Workers read `jobs` in one share group. A worker `ACCEPT`s a job that succeeded, `RELEASE`s a
   job to retry it, and `REJECT`s a job that can never succeed. A crashed worker's jobs are
   retried after the lock timeout.
3. Set `vayu.share.retry.backoff.ms` on the group to retry later rather than at once: a released
   or timed-out job waits `backoff × 2^(attempt − 1)`, at most `vayu.share.retry.backoff.max.ms`,
   before any worker gets it again. Other jobs are not held up behind it.
   `share.delivery.count.limit` caps the attempts, after which the job is archived.

```sh
kafka-configs.sh --bootstrap-server localhost:9092 --entity-type groups --entity-name workers \
  --alter --add-config vayu.share.retry.backoff.ms=1000,vayu.share.retry.backoff.max.ms=60000
```

With 1 s and the default 5 deliveries, a failing job runs at 0 s, 1 s, 3 s, 7 s and 15 s, then
is archived ([tests/share-backoff.sh](../tests/share-backoff.sh) checks this with Kafka's
`KafkaShareConsumer`). A new partition leader after a failover redelivers waiting jobs at once
(the wait is not persisted; delivery counts are).

See [`examples/share-jobs/`](../examples/share-jobs/). Scheduled topics work on a single node
only for now (see [replication.md](replication.md)); share groups work on both.

## Kafka compatibility

| API | Versions |
|---|---|
| ShareGroupHeartbeat, ShareGroupDescribe, ShareFetch, ShareAcknowledge | 1 |
| DescribeShareGroupOffsets, AlterShareGroupOffsets, DeleteShareGroupOffsets | 0 |

ApiVersions advertises feature `share.version` = 1. ACLs are checked as in Kafka: READ on the
group and the topic to fetch and acknowledge, DESCRIBE on the topics to subscribe, DESCRIBE on
the group to describe it, DELETE on the group to delete its offsets.

## Limits

- ShareFetch/ShareAcknowledge v2 (the `RENEW` acknowledgement, KIP-1222) and
  DescribeShareGroupOffsets v1 (lag) are not supported. Clients fall back to v1/v0, so
  `kafka-share-groups.sh --describe` shows the start offset but not the lag.
- No dead-letter queue (`share.version` 2, KIP-1191). Archived records are skipped.
- The simple assignor is balanced but not sticky. Rack ids are not used.
- Every write stores the share partition's whole in-flight state (at most
  `share.partition.max.record.locks` records), not a delta.
- Group config changes reach a partition leader with its next state write.
