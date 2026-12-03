# Replication

VayuMQ runs as a single node (the default, unchanged) or as a cluster of nodes that replicate
every partition. This note is the design, the guarantees and what is not done yet. How to run a
cluster: [https://vayumq.github.io/guides/cluster/](https://vayumq.github.io/guides/cluster/).

## Shape

Every node runs the same `vayu start`, with two more flags:

```sh
vayu start --node-id 1 --peers 1@host1:9193,2@host2:9193,3@host3:9193 --advertised-host host1
```

`--peers` lists every node and its **internal** address (Raft and replication traffic). Clients
still use `--listen` (9092). There is no separate controller or ZooKeeper-like service: each node
is a Raft voter, and whichever node Raft elects leader is also the controller. Optional:
`--default-replication-factor` (default 3, capped at the node count). Without `--peers` nothing
changes: same code paths, same on-disk format, existing data dirs keep working.

This is Kafka's KRaft architecture in "combined mode" (`process.roles=broker,controller` on every
node), simplified.

| Part | Code | Kafka equivalent (reference/kafka) |
|---|---|---|
| Metadata state and the rules that change it | `src/cluster/meta.rs` | `metadata/.../controller/ReplicationControlManager.java`, `PartitionChangeBuilder.java` (`electLeader`), `placement/StripedReplicaPlacer.java` |
| Metadata quorum | `src/cluster/raft.rs` on the `openraft` crate | `raft/` (KafkaRaftClient), `metadata/` log |
| Broker liveness, fencing | `src/cluster.rs` (`on_heartbeat`, `check_sessions`) | `BrokerHeartbeatManager.java`, `ReplicationControlManager.handleBrokerFenced/Unfenced` |
| Metadata -> local roles, follower fetchers | `src/cluster.rs` (`reconcile`, `follow`) | `ReplicaManager.applyDelta`, `ReplicaFetcherThread`, `AbstractFetcherThread` |
| High watermark, ISR, epochs, truncation | `src/data/replica.rs` | `core/.../cluster/Partition.scala`, `storage/.../epoch/LeaderEpochFileCache.java` |
| Internal transport | `src/cluster/rpc.rs` | the controller and inter-broker listeners |

## Metadata quorum (openraft)

The Raft log carries `Cmd`s (`meta.rs`): `BrokerUp`, `Fence`, `CreateTopic`, `DeleteTopic`,
`AddPartitions`, `SetConfigs`, `AlterIsr`. Every node applies the same commands in the same order
to the same `Meta` (brokers; topics with id, configs and per-partition replicas, leader, leader
epoch, ISR, partition epoch; tombstones of deleted topic ids). `apply` is pure and deterministic:
ids are chosen by the proposer, never in `apply`.

Storage is under `<data-dir>/raft/`: `log` (frames `len | crc32c | JSON entry`, fsynced before
openraft is told), `vote` and `purged` (atomic JSON files), `snapshot` (JSON of `Meta`, written
when openraft snapshots, loaded on start). The metadata log is tiny (topic, ISR and fencing
changes; heartbeats are not written), so entries are also kept in memory and the file is
rewritten on the rare truncate or purge. Shaped like openraft's `examples/log-mem`,
`examples/sm-mem` and `examples/network-v2-http` (MIT OR Apache-2.0); the `AppendReply` wire type
is adapted from `examples/utils/append_reply.rs` (see NOTICE).

All nodes call `Raft::initialize` with the same membership on first start; openraft documents
that as safe (`docs/cluster_control/cluster-formation.md`). Membership is fixed by `--peers`.

**A restarted node does not act on stale metadata.** Until its state machine has applied what the
cluster has committed (`Cluster::caught_up`: `last_applied >= cluster_committed` with a known
leader), it neither heartbeats nor gives its partitions a role; every partition of a cluster node
starts `Offline` and serves nothing until then. This is Kafka's "broker catches up with the
metadata log before it is unfenced". Without it a node restarted fast could believe for a moment
that it still leads a partition.

## Brokers, fencing, leader election

Each node heartbeats the controller every 500 ms over the internal port. The controller keeps the
last heartbeat time in memory (not in Raft, as Kafka). A broker silent for `SESSION_TIMEOUT` =
5 s is fenced (`Cmd::Fence`), which in one step removes it from every ISR it is in (unless it is
the last member) and, for partitions it led, elects a new leader: the first replica in replica
order that is in the ISR and not fenced (`PartitionChangeBuilder.electLeader`). The leader epoch
is bumped. A new controller gives every broker a full session before judging it.

No unclean election, ever: if the last ISR member is fenced the partition has no leader (`-1`,
clients get `LEADER_NOT_AVAILABLE`) and the member stays in the ISR, so when it comes back
(`BrokerUp`) it leads again (KIP-966's "last known leader").

Placement: replicas striped round-robin over unfenced brokers, starting at an offset derived from
the topic name, so leaders spread evenly (`StripedReplicaPlacer`). A replication factor above the
number of live brokers is refused with `INVALID_REPLICATION_FACTOR`.

## Data replication

Kafka's model, pull-based:

- **Leader** appends and validates as on a single node, and stamps its leader epoch into every
  batch's `partitionLeaderEpoch` (outside the CRC).
- **Followers** run one fetcher task per followed partition (`cluster.rs` `follow`) that sends
  `{offset = own log end, last_epoch, leader_epoch, replica}` to the leader over the internal port.
  The leader answers with batches up to its log end (not just its high watermark) and its high
  watermark. The follower appends the batches **byte for byte** (offsets and epochs kept, CRC
  checked), **fsyncs them**, and only then sends the next fetch. So a follower's fetch offset is
  its durable log end.
- **High watermark** = the lowest of {leader's fsynced log end, every other ISR member's last
  fetch offset}, and it only moves while the ISR has at least `min.insync.replicas` members
  (Kafka 4, `Partition.maybeIncrementLeaderHW`). Consumers only see below it.
  This is stricter than Kafka (Kafka followers ack from the page cache): here an offset below the
  high watermark is on disk on every in-sync replica.
- **acks=all** waits until the high watermark covers the batch, while this node is still leader
  in the same epoch (`Partition.checkEnoughReplicasReachOffset`), up to the request's
  `timeout_ms` (`REQUEST_TIMED_OUT`). An ISR below `min.insync.replicas` is refused before the
  append (`NOT_ENOUGH_REPLICAS`) or after it (`NOT_ENOUGH_REPLICAS_AFTER_APPEND`). If leadership
  moves while waiting the produce fails with `NOT_LEADER_OR_FOLLOWER` (never acked from a log
  that may be truncated). **acks=1** is acked once the leader has fsynced.
- **min.insync.replicas** is now a topic config (default 1, as Kafka). A cluster creates every
  topic with replication factor >= 2 with `min.insync.replicas=2` unless the request sets it, so by
  default acks=all survives one lost replica and refuses writes when two are lost.
- **ISR changes** come from the leader (`AlterIsr`, Kafka's AlterPartition), guarded by leader
  epoch and partition epoch: a follower that has not caught up to the leader's log end for
  `REPLICA_LAG_MAX` = 10 s leaves (`getOutOfSyncReplicas`); one whose fetch offset reaches the high
  watermark and the start of the current leader epoch joins (`isFollowerInSync`); one change in
  flight at a time. The controller refuses adding a fenced broker (`INELIGIBLE_REPLICA`).
- Clients that produce, fetch or list offsets on a non-leader get `NOT_LEADER_OR_FOLLOWER`; a
  wrong `current_leader_epoch` gets `FENCED_LEADER_EPOCH` / `UNKNOWN_LEADER_EPOCH`. Fetching past
  the high watermark but within the log returns no data instead of `OFFSET_OUT_OF_RANGE`
  (`UnifiedLog.read`), because a new leader's high watermark can trail what consumers already saw.
- Each node saves its partitions' high watermarks every 2 s (`replication-offset-checkpoint`); on
  restart a partition starts from that (never higher), as Kafka does.

### Leader epochs and truncation (KIP-101, KIP-279, KIP-320)

Each partition keeps `leader-epoch-checkpoint` (Kafka's format: version, count, `epoch offset`
lines): the first offset of each leader epoch. A new leader assigns its epoch at its log end
before writing; a follower records an epoch when the first batch of it arrives. Entries past the
log end are dropped on load.

On every fetch the leader checks the follower's `last_epoch` against its own cache
(`endOffsetFor`, ported from `LeaderEpochFileCache`): if the follower's log can't be a prefix of
the leader's (`epoch < last_epoch || end < offset`), it replies with the diverging epoch and end
offset instead of data. The follower truncates to `truncationOffset`
(`AbstractFetcherThread`), reloads the log (indexes and idempotent-producer state are rebuilt
from the remaining batches) and fetches again. A follower ahead of the leader's log end cuts back
to it; one behind the leader's log start wipes its log and starts there
(`truncateFullyAndStartAt`). Unit tests: `data::tests::replication::*`.

### Idempotent producers across failover

Followers apply every replicated batch to their producer state exactly as the leader did
(`Log::track`), so a new leader already knows each producer's last sequences and dedups a retry
of a batch the old leader had replicated. Truncation reloads the state from what is left.
Producer ids are `node_id << 40 | n` in a cluster, so two brokers never hand out the same id.

## Consumer groups

The group coordinator for every group is the leader of `__consumer_offsets` partition 0 (one
partition, the default replication factor, `min.insync.replicas=2`, created on the first
FindCoordinator). Commits and group metadata are the same records the single node writes to
`consumer_offsets.log` (`group/offsets.rs`), but appended as record values to that partition with
acks=all semantics; they are applied in memory only after the in-sync replicas have them. When a
node becomes the partition's leader it reads the whole partition back and rebuilds groups and
offsets (`GroupMetadataManager.loadGroupsAndOffsets`); until then it answers
`COORDINATOR_LOAD_IN_PROGRESS`, other nodes answer `NOT_COORDINATOR`, and clients re-discover it.

## Node-to-node security

With `--cluster-ssl-cert/key/ca` (or the client `--ssl-*` certificates when all three are set),
every internal connection is mutual TLS: both ends present a certificate the cluster CA signed.
The server then checks the client's principal (`User:<subject DN>`) as Kafka checks
CLUSTER_ACTION on the cluster for inter-broker and controller requests (`KafkaApis`,
`ControllerApis`): with `--authorizer` it must be a super user or allowed ClusterAction. All of
this happens before the first frame is read, so an unauthenticated peer cannot make a node
allocate a frame or reach Raft. Without certificates the port is plain TCP and the node warns at
startup.

## Users and ACLs

SCRAM users and ACLs are part of the replicated metadata (Kafka's `UserScramCredentialRecord` and
`AccessControlEntryRecord` in the KRaft log, `ScramControlManager` / `AclControlManager`). A
change through any node (`vayu user`, `vayu acl`, `kafka-configs.sh`, `kafka-acls.sh`, the
console) is proposed through Raft and applied by every node; `users.json` / `acls.json` become a
local copy. DeleteAcls sends its filters, which are matched against the replicated ACLs when
applied, as Kafka's controller does, so an ACL another node added a moment earlier is not missed.

Before a node first joins, `vayu user add --data-dir` can seed users into its files; each node
merges its files into the cluster once, when it first catches up (what the cluster already has
wins). A node that restarts with an old file therefore cannot bring back a user or ACL deleted
in the meantime. Only salted SCRAM keys are stored, and log lines name users, never keys.

## Guarantees (what the tests prove)

- `tests/cluster.sh`: 3 nodes form a cluster; Metadata lists 3 brokers and the same leaders,
  replicas and ISRs from every node; RF=3 topics get 3 replicas and `min.insync.replicas=2`; RF=4
  is refused; an idempotent acks=all producer's records are all read back, and **the replicas'
  segment files are byte-identical** on all three nodes.
- `tests/failover.sh`: 10 rounds of `kill -9` of the current leader (every third round a
  follower) under continuous idempotent acks=all load, each time waiting for the failover, then
  restarting: **every acked record is found exactly once, in order** (`acked = found, lost 0,
  duplicated 0`). A consumer group commits, its coordinator is killed, and a new member resumes
  exactly at the committed offsets (0 reprocessed, 0 missing). With 2 of 3 nodes down, 100
  acks=all writes all fail and none is acked.
- `tests/cluster-tls.sh`: 3 nodes with mutual TLS form a cluster (RF=3 topic, full ISR, 3000/3000
  records read back) and a node killed with `kill -9` rejoins the ISR; plain TCP, a certificate
  from another CA, and a cluster-CA certificate whose principal may not act as a broker are all
  refused (each for its own logged reason).
- `tests/cluster-security.sh`: users seeded offline on nodes 1 and 3 log in on all three nodes;
  a user added through node 2 logs in on nodes 1 and 3; an ACL added through node 3 is enforced
  through node 1 and, removed through node 2, stops applying; a deleted user stays deleted after
  the node that brought it restarts.
- Unit tests: placement, fencing and election, ISR change validation, users/ACLs replay, one-time
  import and no resurrection, credentials kept out of logs (`cluster/meta.rs`); high
  watermark, min ISR, ISR shrink/expand, epoch cache, divergence truncation end to end, wipe on
  out-of-range, dropping the empty epoch of a brief leader (a bug the 2-of-3-down test found),
  offline-until-assigned (`data/tests.rs` `replication`).

## Not done yet (honest list)

- **Membership changes**: `--peers` is fixed; adding or replacing a node with a new id needs a
  Raft membership change (openraft supports it; no command yet). A node that lost its disk can
  rejoin with the same id and an empty data dir (it re-replicates), but this is not tested yet.
- **Partition reassignment / preferred-leader rebalancing**: leaders stay where failover put them.
- **Scheduled topics (`vayu.schedule`) and built-in CDC are disabled in cluster mode** (warning at
  start); they assume one node owns the topics.
- **Converting an existing single-node data dir into a cluster** is not supported: start the
  cluster on empty data dirs.
- `__consumer_offsets` is a single partition (one coordinator for all groups) and is not
  compacted (it grows with commits; the single-node offsets file is compacted on open).
- Deleting a topic in a cluster does not drop the committed offsets of that topic in groups yet.
- The `vayu` CLI routes produce/consume to partition leaders but does not retry on a leader change.
- Followers don't serve consumers (no KIP-392 rack-aware fetching), no fetch sessions.
- Fixed timings: heartbeat 500 ms, session timeout 5 s, replica lag 10 s, Raft election
  1-2 s. A leader failover takes about 5-9 s in the tests (fencing), Kafka's default is ~9 s.
- Deterministic simulation and Jepsen testing of the cluster are not done; the proof today is the
  kill -9 tests above and the unit tests.

## Dependencies added

| Crate | License | Why |
|---|---|---|
| `openraft` 0.10.1 (`tokio-rt`, `serde`, `type-alias`) | MIT OR Apache-2.0 | Raft for the metadata quorum instead of writing our own; maintained (Databend), used in production (Databend, CnosDB, others), Jepsen-tested in its repo |
| `futures-util` 0.3 | MIT OR Apache-2.0 | the `Stream` helpers openraft's `apply()` takes; already in the tree via hyper/rmcp |
| `uuid` feature `serde` | (already a dependency) | topic ids in the replicated metadata |

openraft brings in a few small crates (anyerror, derive_more, validit, maplit, ...), all MIT
or Apache-2.0. `cargo-deny` is not installed on the dev box this was built on; every one of the
213 crates in `Cargo.lock` was checked against `deny.toml`'s license allow-list from
`cargo metadata` instead. Run `cargo deny check` in CI to confirm.
