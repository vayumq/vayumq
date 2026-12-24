# Transactions and exactly-once

VayuMQ implements Apache Kafka® transactions as Kafka 4.x does, so unmodified clients get exactly-once
consume-transform-produce: `transactional.id`, `initTransactions`, `beginTransaction`,
`sendOffsetsToTransaction`, `commitTransaction` / `abortTransaction`, and `isolation.level=read_committed`
consumers. Both transaction protocols work:

- **Transactions V2 (KIP-890)**, the default: the broker finalizes the `transaction.version`
  feature at 2 in ApiVersions, so Java 4.x clients produce with Produce v12 (the partition joins
  the transaction on produce, no AddPartitionsToTxn round trip), use AddPartitionsToTxn v5,
  TxnOffsetCommit v5 and EndTxn v5, and every transaction ends with an epoch bump.
- **Transactions V1**: older clients, librdkafka, and any client when the broker runs with
  `--transaction-version 0`. AddPartitionsToTxn v0-3, EndTxn v0-4; the producer epoch only
  changes on InitProducerId.

The same code runs on a single node and in a 3-node cluster; only where the coordinator's state
lives differs (below).

## What's there

| API | Versions | Notes |
|---|---|---|
| InitProducerId (with `transactional.id`) | 0-5 | epoch bump and fencing of the previous producer; KIP-360 recovery (`producer_id`/`producer_epoch` set: resume after a fatal error); a still-open transaction of the id is aborted first (`CONCURRENT_TRANSACTIONS` until done) |
| AddPartitionsToTxn | 0-5 | v4+ is the broker-to-coordinator batched form (needs CLUSTER_ACTION), with verify-only entries (KIP-890 part 1) |
| AddOffsetsToTxn | 0-4 | adds `__consumer_offsets` to the transaction |
| TxnOffsetCommit | 0-5 | offsets stay pending until the marker; OffsetFetch with `require_stable` answers `UNSTABLE_OFFSET_COMMIT` meanwhile |
| EndTxn | 0-5 | answers once PrepareCommit / PrepareAbort is durable; markers follow |
| Produce | 3-12 | transactional batches are verified with the coordinator before they are appended (KIP-890) |
| Fetch / ListOffsets | | `read_committed`: data up to the last stable offset (LSO), plus the aborted transactions in the range |
| DescribeTransactions, ListTransactions, DescribeProducers | 0, 0-1, 0 | what `kafka-transactions.sh list / describe / describe-producers` uses |
| WriteTxnMarkers | | not a client API here: markers travel on the internal port (`rpc::TXN`) |

ACLs (with `--authorizer`), as in `KafkaApis`: WRITE on the TRANSACTIONAL_ID for
InitProducerId, AddPartitionsToTxn, AddOffsetsToTxn, EndTxn, TxnOffsetCommit and a
transactional Produce; also WRITE on each topic added, READ on the group for AddOffsetsToTxn and
TxnOffsetCommit; DESCRIBE on the id for DescribeTransactions and ListTransactions (ids you can't
see are left out), and READ on the topic for DescribeProducers. An idempotent producer without a transactional id needs IDEMPOTENT_WRITE on
the cluster, or WRITE on some topic (Kafka's fallback).

## How it works

### The coordinator (`src/txn.rs`, `src/txn/state.rs`)

Kafka equivalents: `TransactionCoordinator`, `TransactionStateManager`, `TransactionMetadata`,
`TransactionMarkerChannelManager`. The state machine (`Empty`, `Ongoing`, `PrepareCommit`,
`PrepareAbort`, `CompleteCommit`, `CompleteAbort`, `PrepareEpochFence`, `Dead`) is a set of pure
functions with unit tests (`txn::state::tests`): a TV1 commit cycle, KIP-360 recovery, fencing
an open transaction on InitProducerId, the TV2 epoch bump on every EndTxn (and the
retry-with-the-old-epoch case), state names.

Every state change is one record, `len u32 | crc32c u32 | JSON [transactional_id, metadata]`, the
same framing as the group coordinator's offsets log:

- **Single node**: appended and fsynced to `transaction_state.log` in the data dir, compacted
  (latest per id) on open and while running. Coordinator epoch 0.
- **Cluster**: appended to the transactional id's partition of the replicated
  `__transaction_state` (`abs(id.hashCode()) % partitions`, as in Kafka; created on the first
  FindCoordinator with key type 1, 16 partitions, the default replication factor,
  `min.insync.replicas=2`, `retention.ms=-1`), acks=all, and compacted while running. Each
  partition's leader coordinates its ids. When a
  node becomes leader it reads the partition back, takes the partition's leader epoch as its
  coordinator epoch, and resumes the transactions it finds in PrepareCommit / PrepareAbort by
  sending their markers again. Until loaded it answers `COORDINATOR_LOAD_IN_PROGRESS`; other nodes
  answer `NOT_COORDINATOR`.

EndTxn: write PrepareCommit / PrepareAbort (TV2: with the bumped epoch), reply, then send a marker
to the leader of every partition in the transaction (data partitions and, after
AddOffsetsToTxn, `__consumer_offsets`), retrying until each one succeeds, then write
CompleteCommit / CompleteAbort. A partition whose topic was deleted counts as done. Every second
the coordinator aborts transactions open longer than their `transaction.timeout.ms` (fencing the
producer, as `abortTimedOutTransactions` does) and forgets ids idle for
`transactional.id.expiration.ms` (7 days).

### The partition side (`src/data/producer_state.rs`, `src/data/partition.rs`)

Kafka equivalents: `ProducerStateManager`, `ProducerAppendInfo`, `UnifiedLog` (LSO,
`collectAbortedTransactions`), `ReplicaManager` (verification guard).

- **Control batches**: a marker is a batch with the transactional and control attributes, base
  sequence -1, one record whose key is `version 0 | type (0 abort, 1 commit)` and value
  `version 0 | coordinator epoch`, byte for byte what Kafka writes. Followers replicate them like
  any batch, so producer state, LSO and aborted list are identical on every replica.
- **Marker checks** (`appendEndTxnMarker`): a marker from an older coordinator epoch is refused
  (`TRANSACTION_COORDINATOR_FENCED`); a TV1 marker needs an epoch >= the producer's, a TV2 marker a
  bumped one (a retry of the same marker is accepted).
- **Verification guard (KIP-890)**: a transactional batch that would start a transaction on a
  partition is only appended after the coordinator confirmed (TV1) or added (TV2) the partition,
  and only if no marker arrived in between: a late retry of an ended transaction can't reopen it
  (a hanging transaction). A non-transactional batch from a producer with an open transaction is
  refused with `INVALID_TXN_STATE`.
- **Last stable offset**: the lowest first offset of any open transaction, or the high watermark.
  `read_committed` fetches stop there, ListOffsets for latest returns it.
- **Aborted transactions index**: `(producer id, first offset, marker offset)` per aborted
  transaction; a `read_committed` fetch lists those that overlap the returned range, and the client
  drops their records.
- **Producer-state snapshot**: the per-partition checkpoint (format v2) holds every producer's
  epoch, recent sequences, last timestamp, coordinator epoch and open transaction, plus the open
  transactions and aborted list, so a restart scans only the log after the checkpoint. Version-1
  checkpoints from older builds still load. A missing or broken checkpoint means a full rescan
  that rebuilds the same state (unit-tested both ways).

### Producer id expiry

As in Kafka: a producer id with no open transaction is forgotten once its last write is older
than `producer.id.expiration.ms` (default 86400000, 1 day). The check runs every
`producer.id.expiration.check.interval.ms` (default 600000, 10 minutes) and when a partition's
producer state is loaded. A producer with an open transaction never expires. Both are broker
flags (`--producer-id-expiration-ms`, `--producer-id-expiration-check-interval-ms`, or
`VAYUMQ_PRODUCER_ID_EXPIRATION_MS` / `..._CHECK_INTERVAL_MS`) and show up, read-only, in
DescribeConfigs for the broker (`kafka-configs.sh --describe --entity-type brokers --entity-name <id> --all`).

### Transactional offsets

TxnOffsetCommit writes the offsets as pending records of the group coordinator's log (the
offsets file on a single node, `__consumer_offsets` in a cluster), keyed by producer id. The
transaction's marker for `__consumer_offsets` makes them committed (or drops them); until then
the group's committed offsets are unchanged and `require_stable` fetches (what `read_committed`
Java consumers send) get `UNSTABLE_OFFSET_COMMIT` and retry. Pending offsets survive restarts and
coordinator failover.

### Compaction

The cleaner (`src/data/compact.rs`, Kafka's `Cleaner` + `CleanedTransactionMetadata`) drops the
records of aborted transactions, never lets them or a control batch shadow a key, and never
cleans past the LSO, so an open transaction is never touched.

## Configuration

| Flag / env | Default | Kafka name |
|---|---|---|
| `--transaction-version` / `VAYUMQ_TRANSACTION_VERSION` | 2 | finalized feature `transaction.version` |
| `--producer-id-expiration-ms` | 86400000 | `producer.id.expiration.ms` |
| `--producer-id-expiration-check-interval-ms` | 600000 | `producer.id.expiration.check.interval.ms` |

Fixed: `transaction.max.timeout.ms` 900000, `transactional.id.expiration.ms` 604800000 (both
shown in DescribeConfigs).

## Tests

- Unit tests: `txn::state::tests` (state machine, TV2 bump, KIP-360, fencing),
  `data::tests::producer_id_expiry`, `last_stable_offset_and_aborted_index` (also across a restart
  from the checkpoint and from a full rescan), `markers_and_verification`,
  `data::compact::tests::aborted_transactions_are_cleaned`, `group::offsets::tests::transactional_commits`.
- `tests/transactions.sh`: on 3 nodes, a Java (kafka-clients 4.3.1) consume-transform-produce
  loop (`tests/Eos.java`) copies 6000 seeded records in transactions that also commit the input
  offsets, aborting every 5th transaction on purpose, while the script kill -9s the transaction
  coordinator and the leader of an output partition in turns (4 rounds by default), waits until
  leadership has moved (a new coordinator epoch), then restarts it. A `read_committed` consumer then sees every input exactly once and no aborted record; a
  `read_uncommitted` one also sees the aborted ones. `kafka-transactions.sh list`, `describe` and
  `describe-producers` show the transactional id. The same flow then runs on a single node.

## Limits

- A cluster upgraded from 0.3 keeps `__transaction_state` at one partition: one coordinator for
  every transactional id. Clusters created on 0.4 get 16.
- Markers are kept forever by compaction (Kafka removes them after `delete.retention.ms` once
  their transaction's data is gone).
- The aborted-transaction list lives in memory and in the checkpoint, pruned by retention; no
  per-segment `.txnindex` files.
- No producer id rotation when a fenced epoch reaches 32767 (it needs 32766 fences of one id).
- ListTransactions v2 (transactional id regex) is not supported.
- Markers and produce verification use a fresh internal connection per call.
- Scheduled topics' redelivery after a restart relies on producer state: a broker down longer
  than `producer.id.expiration.ms` may redeliver a scheduled record once.
