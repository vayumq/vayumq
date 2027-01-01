# Replication

VayuMQ runs as a single node (the default, unchanged) or as a cluster of nodes that replicate
every partition. This note is the design, the guarantees and the operating notes. How to run a
cluster: [https://docs.vayumq.com/guides/cluster/](https://docs.vayumq.com/guides/cluster/).

## Shape

Every node runs the same `vayu start`, with two more flags:

```sh
vayu start --node-id 1 --peers 1@host1:9193,2@host2:9193,3@host3:9193 --advertised-host host1
```

`--peers` lists every node and its **internal** address (Raft and replication traffic). Clients
still use `--listen` (9092). There is no separate controller or ZooKeeper-like service: each node
of `--peers` is a Raft voter, and whichever node Raft elects leader is also the controller. Nodes
added later can be broker-only (see [Broker-only nodes](#broker-only-nodes)). Optional:
`--default-replication-factor` (default 3, capped at the node count). Without `--peers` nothing
changes: same code paths, same on-disk format, existing data dirs keep working.

This is Apache Kafka®'s KRaft architecture in "combined mode" (`process.roles=broker,controller` on every
node), simplified.

| Part | Code | Kafka equivalent (reference/kafka) |
|---|---|---|
| Metadata state and the rules that change it | `src/cluster/meta.rs` | `metadata/.../controller/ReplicationControlManager.java`, `PartitionChangeBuilder.java` (`electLeader`), `placement/StripedReplicaPlacer.java` |
| Metadata quorum | `src/cluster/raft.rs` on the `openraft` crate | `raft/` (KafkaRaftClient), `metadata/` log |
| Broker liveness, fencing | `src/cluster.rs` (`on_heartbeat`, `check_sessions`) | `BrokerHeartbeatManager.java`, `ReplicationControlManager.handleBrokerFenced/Unfenced` |
| Metadata -> local roles, follower fetchers | `src/cluster.rs` (`reconcile`, `follow`) | `ReplicaManager.applyDelta`, `ReplicaFetcherThread`, `AbstractFetcherThread` |
| High watermark, ISR, epochs, truncation | `src/data/replica.rs` | `core/.../cluster/Partition.scala`, `storage/.../epoch/LeaderEpochFileCache.java` |
| Internal transport | `src/cluster/rpc.rs` | the controller and inter-broker listeners |
| Membership changes, rebalancing, replication throttle | `src/cluster.rs` (`add_node`, `remove_node`, `rebalance_leaders`, `Throttle`) | `KafkaRaftClient` AddVoterHandler/RemoveVoterHandler (KIP-853), `QuorumController` leader balancing, `ReplicationQuotaManager` |
| Cluster-ops Kafka APIs | `src/cluster/apis.rs` | `ControllerApis` / `KafkaApis` (AlterPartitionReassignments, ListPartitionReassignments, ElectLeaders, AddRaftVoter, RemoveRaftVoter, DescribeQuorum, OffsetForLeaderEpoch, DescribeTopicPartitions, DescribeLogDirs, AlterReplicaLogDirs) |
| `vayu cluster status/add-node/remove-node/cancel-remove/maintenance` | `src/cluster/cli.rs` | `kafka-metadata-quorum.sh`, `kafka-reassign-partitions.sh` |
| Disk-full guard | `src/data/disk.rs` | none (Kafka takes the log dir offline) |
| Several data dirs | `src/data/dirs.rs` | `LogManager` (nextLogDirs, handleLogDirFailure), `ReplicaManager` (alterReplicaLogDirs, describeLogDirs), `ReplicaAlterLogDirsThread` |

## Metadata quorum (openraft)

The Raft log carries `Cmd`s (`meta.rs`): `BrokerUp`, `Fence`, `CreateTopic`, `DeleteTopic`,
`AddPartitions`, `SetConfigs`, `AlterIsr`, users/ACLs, and from metadata level 1 `Reassign`,
`Elect`, `RemoveBroker`, `AdmitBroker`, `SetVersion`, `SetBrokerConfigs`. Every node applies the same commands in the same order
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
that as safe (`docs/cluster_control/cluster-formation.md`). `--peers` is only the initial
membership; after that the membership lives in the Raft log and every node finds the others'
internal addresses there (`Cluster::addr_of`).

## Adding and removing nodes

Kafka's dynamic quorum (KIP-853), with brokers and controllers in one process:

```sh
# on the new host: an empty data dir, --join (never bootstrap a second membership)
vayu start --node-id 4 --peers 4@host4:9193 --join --data-dir /data ...
# from anywhere
vayu cluster add-node 4 host4:9193 -b host1:9092     # AddRaftVoter
vayu cluster add-node 5 host5:9193 --broker-only -b host1:9092   # stores data, never votes
vayu cluster status -b host1:9092                    # DescribeQuorum + Metadata
vayu cluster remove-node 1 -b host2:9092 [--throttle BYTES/S]
vayu cluster cancel-remove 1 -b host2:9092
```

**Add** (`Cluster::add_node`, on the controller): the node must answer on its internal address
with the id it is being added as, have no Raft state yet (a node from another cluster, or an old
member with stale data, is refused: wipe it first) and support the cluster's metadata level. It is
added as a learner, the controller waits (up to 60 s) until it has caught up, then makes it a
voter. openraft runs each change as a joint-consensus change and refuses a second one while the
first is uncommitted (retried for up to 15 s); a controller failover in the middle leaves the old
or the new membership, never a mix. Repeating the command is safe (already a voter at the same
address: done; still a learner: promote). Once a member, the node heartbeats and registers as a
broker like any other. `kafka-metadata-quorum.sh describe --status/--replication` works too.

**Remove** (`Cluster::remove_node`): refused while the node holds any replica, including one a
reassignment is adding (`Cmd::RemoveBroker` checks it inside the state machine, so a topic
created meanwhile can't slip through), and refused when fewer than a majority of the remaining
voters have heartbeated in the last session timeout (never lose the quorum), and for the last
voter. The broker registration goes first (nothing is placed on it any more, its heartbeats no
longer register it: `Meta::removed`), then the Raft membership change. Removing the controller
itself works: openraft hands leadership to the most up-to-date voter once the change commits.
`vayu cluster remove-node` drains first: every partition with a replica on the node is reassigned
to the live broker with the fewest replicas (same position in the replica list, so preferred
leaders shift as little as possible), optionally throttled, then it calls RemoveRaftVoter; rerun
it after an interruption and it continues. Stop the removed process afterwards. Re-adding the
same id later works (`AdmitBroker`) with an empty data dir.

### Broker-only nodes

A large cluster wants a small quorum (3 or 5 voters) and many nodes that only store and serve
partitions: Kafka's `process.roles=broker` next to a controller quorum, where those brokers are
KRaft observers (`raft/.../QuorumState.java:71`: an observer is never a candidate or leader).
`vayu cluster add-node ID ADDR --broker-only` adds the node like any other, but it stays an
openraft learner: it replicates the metadata log, heartbeats, registers as a broker, gets
replicas and leads partitions, but it does not vote, does not count toward commits and is never
elected controller. Losing any number of broker-only nodes never affects the quorum; their
partitions fail over like any broker's. The role lives in the Raft membership, so it survives
restarts. `vayu cluster status` and `kafka-metadata-quorum.sh` list them as broker-only nodes
(DescribeQuorum observers).

- **Promote**: `vayu cluster add-node ID ADDR` on a broker-only node makes it a voter
  (Kafka's AddRaftVoter of an observer).
- **Demote**: `vayu cluster add-node ID ADDR --broker-only` on a voter takes it out of the
  voters and keeps it as a learner (openraft `change_membership(RemoveVoters, retain=true)`,
  Kafka's RemoveRaftVoter, after which the node keeps fetching as an observer). Refused unless
  the voters left have a live majority. Demoting the controller hands leadership to a voter.
- **Remove**: `vayu cluster remove-node` drains it like any node, then removes it from the
  membership. Maintenance mode, `recover` and auto-repair treat it like any broker.
- **Lost disk**: start it again with an empty data dir and run `add-node ... --broker-only`: it
  is fenced (out of every ISR), admitted and catches up, as for a voter.

A demoted controller keeps leading for a moment: openraft leaves a leader removed with
`retain=true` in charge as a learner, so it then hands leadership to the most caught-up voter
(`hand_over_controller`, retried on every controller tick), as Kafka's leader resigns once the
committed voter set lacks it (`RemoveVoterHandler.java:232`). A broker-only node is never
elected. `tests/broker-only.sh` runs 3 voters and 2 broker-only nodes under an acks=all
producer: kill -9 of each broker-only node and of the controller, promote and demote (the
controller included), restarts, then remove-node of a broker-only node; no acked record is
lost, replicas are byte-identical and no broker-only node is ever the controller.

Needs metadata level 9 (every node on 0.7): an older controller would ignore the flag and add a
voter. The request carries a private AddRaftVoter tag; a broker older than 0.7 ignores it, so the
CLI checks the resulting role and says so if the node became a voter.

### Cancelling a decommission

During a drain or after Ctrl-C, run `vayu cluster cancel-remove 1 -b host2:9092`.
The node stays a voter and broker. The command lists active reassignments and sends
AlterPartitionReassignments with null replicas for every partition whose removing list
contains node 1, including moves requested by another tool. A move that would require
an unclean election to revert is refused. Recheck `vayu cluster status` and retry after
the original replicas catch up.

**Replicas already moved stay moved.** Use `kafka-reassign-partitions.sh` to redistribute
replicas. The [preferred-leader rebalancer](#leader-elections-and-balancing) redistributes
leadership within the current assignments. Ctrl-C stops the CLI. It cannot retract a
RemoveRaftVoter already submitted. If the voter has left, start it with an empty data
directory and `--join`, then use `vayu cluster add-node 1 host1:9193`.

At level 6, the CLI stores a drain token and its optional bytes/s limit in the replicated
broker setting `vayu.drain` (IncrementalAlterConfigs). A Kafka flexible request tag on
the moves and RemoveRaftVoter carries the token so a cancelled CLI cannot restart moves
or remove the voter. Cancellation invalidates the token under the membership lock.
The limit uses separate leader and follower buckets per drain on each broker, only
for out-of-sync replicas of partitions moving off that node. Cancellation and removal
clear the limit without modifying operator-managed Kafka throttles. Running remove-node
again replaces the token and rate. Use cluster ALTER, DESCRIBE, ALTER_CONFIGS and
DESCRIBE_CONFIGS permissions and visibility of all topics for these operations.

Use the level 6 CLI for both commands after the cluster finalizes level 6. An older
remove-node process sends unguarded moves and writes shared Kafka throttles. Stop it
before cancelling and check those settings separately. The old configs do not record
who set them.

### Replacing a node

**A node that lost its disk** (a new, empty data dir under the same id and address): start it
with its usual command line, then run `vayu cluster add-node <id> <addr>`. Raft assumes a voter's
vote and log survive a restart, so a voter that forgot them could help elect a leader without
committed entries; Kafka tells voters apart by directory id (KIP-853) for this reason. Here a node
with an empty data dir asks its peers before it bootstraps anything: if the cluster has it as a
broker already, it takes no part (Raft RPCs to it fail, so it neither votes nor acks, and never
heartbeats or serves clients) until the controller admits it. It is fenced like any broker
that stops heartbeating, which takes it out of every ISR. `add-node` on such a voter removes it
from the voters (refused without a live majority of the rest), fences its broker if needed,
admits it and adds it back as a learner, then a voter. Its replica assignments stay: it fetches
its partitions again from the leaders and rejoins each ISR once caught up, with no reassignment
(`tests/disk-loss.sh`). The first start of a new cluster waits until another node of `--peers`
answers, then bootstraps as before. During a rolling upgrade, add nodes only once the controller
runs this version: an older controller never admits them.

### Recovering from losing nodes

These are for nodes that are gone for good (disk and all). A node that only restarts, or comes
back with an empty disk under the same id, needs neither: see above.

**A minority of the voters is lost** (for example 2 of 5). The controller still works. Run

```sh
vayu cluster recover --dead 2,3 --dry-run   # what happens to each partition
vayu cluster recover --dead 2,3             # asks before anything can lose records
```

Each listed node must have missed its heartbeats for a whole session (5 s), so it is fenced;
the command refuses a node that is alive. Then, in one metadata change (`Cmd::Recover`, level 7):

- A partition that still has a live in-sync replica keeps its leader and its data. The lost
  replicas are replaced by the live brokers holding the fewest replicas; they copy from the
  leader as after any reassignment. Nothing is lost.
- A partition whose in-sync replicas were all on lost nodes elects a surviving replica that was
  not in sync (an unclean election). Records it never received are lost.
- A partition with a surviving replica that is only down (not listed) stays offline until that
  node returns, then it leads.
- A partition whose replicas were all on lost nodes starts empty on new brokers, at offset 0.
  Consumers whose committed offset is past the new end follow their `auto.offset.reset`.

With fewer live brokers than a partition's replication factor, it keeps the replicas it can;
the command lists those partitions. Add brokers, then restore the replicas with
`kafka-reassign-partitions.sh`; until then acks=all fails where `min.insync.replicas` (2 on
clusters by default) exceeds the replicas left.

The nodes are then removed from the brokers and from the quorum (refused unless the voters
left have a live majority). Their ids can't register again until a node with that id is added
with `--join` and `vayu cluster add-node`.

**A majority of the voters is lost** (for example 2 of 3). The survivors can never commit
again, so the controller is gone too. On the survivor with the most recent metadata (the
command prints its last log id):

```sh
# stop node 1, then:
vayu cluster force-quorum --data-dir /var/lib/vayu --node-id 1 --voters 1
# start node 1 as before; it becomes the controller
vayu cluster recover --dead 2,3
# add new nodes with --join and vayu cluster add-node
```

`force-quorum` refuses while the node runs (each process locks its data dir). It appends a Raft
membership entry with only the given voters, in a term above any the node has seen; on start
that membership is in effect, the survivors elect a controller among themselves, and it commits
every entry the node had. Metadata changes that only the lost voters had committed are lost:
topics created or reconfigured in the last moments, for example. If several survivors remain,
run it on each with the same `--voters`. Broker-only nodes stay broker-only (they never counted
toward the quorum); a broker-only node may be listed in `--voters` to make it a voter, for example
when every voter is lost and only broker-only nodes remain.

**Never start a lost node with its old data.** Survivors refuse Raft messages from a node the
cluster removed, and leader leases keep it from serving reads or writes, but lost voters that
come back together still hold a quorum of the old membership and could elect each other. To
reuse the machine, empty its data dir and add it again. `tests/majority-loss.sh` runs both
procedures on 5 nodes, including the old node coming back.

## Maintenance mode

For a planned restart, keep the broker's replicas and quorum membership in place.

```sh
vayu cluster maintenance on 2 --timeout 60 -b host1:9092
vayu cluster status -b host1:9092
# After the safe-to-stop message, restart node 2 and wait for its replicas to catch up.
vayu cluster maintenance off 2 -b host1:9092
```

Only one broker may enter maintenance at a time. Entry requires a live broker, another
eligible in-sync replica for each of its partitions, and a live majority of the current
Raft voters without it. Finish or cancel moves to or from that broker first. Check
`min.insync.replicas` separately. A partition can still have a leader while too few
replicas remain for acks=all writes.

Kafka has no maintenance API. IncrementalAlterConfigs on a named BROKER resource
sets `vayu.maintenance=true` or `false` as a single change. DescribeConfigs reads the
replicated state through any node, even while the broker is down. These operations
use cluster ALTER_CONFIGS and DESCRIBE_CONFIGS. The controller obtains lease resignation
before committing the flag and clean leader transfers together. The CLI waits up to
`--timeout` seconds (default 60) for the flag and zero partition leaders. A timeout does
not roll back the operation. Check status before stopping the node.

The broker keeps following and may rejoin ISRs. It receives no new replicas and cannot
lead a partition, even in an explicit unclean election. It can still be Raft controller.
Auto-repair leaves its replicas in place while it is fenced. The flag survives heartbeats,
restarts and controller changes. Turning maintenance off allows the usual preferred-leader
rebalancer to restore leadership once replicas are in sync, subject to its interval,
threshold and enable flag. The console Brokers page and each broker's
`vayu_broker_maintenance{node="2"}` gauge show the state (1 on, 0 off).

## Racks

`vayu start --broker-rack az1` (Kafka's `broker.rack`): each node records its rack in the
metadata at startup, Metadata and DescribeCluster report it, and `kafka-configs.sh --describe
--entity-type brokers` shows it as a static config. Once the cluster runs at metadata level 5,
new topics and partitions spread each partition's replicas over as many racks as there are
(`Meta::place`, the guarantee of Kafka's `StripedReplicaPlacer`): the live brokers are put in
rack-interleaved order, leaders rotate through it, and each further replica is the next broker
whose rack the partition doesn't use yet. Placement runs in the state machine on every node, so it
is deterministic (Kafka's placer shuffles at random on the controller). Without racks it is the
same striping as before. Brokers without a rack count as one more rack. Existing partitions don't
move; reassign them to spread them (`tests/rack.sh`). Surviving the loss of a whole zone also
needs the Raft voters in at least three zones.

**Reading from the nearest replica (KIP-392).** With `--replica-selector rack-aware` (Kafka's
`replica.selector.class` = `RackAwareReplicaSelector`, also accepted by that name; off by
default, as in Kafka), a consumer that sets `client.rack` is sent by the leader to the most
caught-up ISR follower in its rack that holds the offset it asks for (`preferred_read_replica`),
unless the leader is in that rack. The follower serves it up to its own high watermark, which
only holds committed data, so a follower read may lag the leader by one replication round
trip; it never shows uncommitted or later-truncated records. In `tests/rack.sh` an az2 consumer
reads 12000 records almost entirely from the az2 node (12 MB from it, under 1 KB from each
leader in az1).

## Listeners and advertised addresses

Clients of different networks often need different addresses for the same broker: inside
Kubernetes `pod-0.kafka-headless:9092`, outside a load balancer or NodePort. As in Kafka, each
client listener can have a name and its own advertised address:

```sh
vayu start --listen INTERNAL://0.0.0.0:9092,EXTERNAL://0.0.0.0:9094 \
  --advertised-listeners INTERNAL://pod-0.svc:9092,EXTERNAL://lb.example.com:31094 \
  --listener-security-protocol-map INTERNAL:PLAINTEXT,EXTERNAL:SASL_SSL
```

- `--listen` is Kafka's `listeners`, `--advertised-listeners` its `advertised.listeners` and
  `--listener-security-protocol-map` its `listener.security.protocol.map` (env
  `VAYUMQ_LISTEN`, `VAYUMQ_ADVERTISED_LISTENERS`, `VAYUMQ_LISTENER_SECURITY_PROTOCOL_MAP`).
  Names are case-insensitive. A name not in the map must be a protocol (`SASL_SSL://:9093`), as
  before.
- Each connection keeps the listener it came in on. Metadata, DescribeCluster, FindCoordinator
  and the leader hints in ShareFetch and ShareAcknowledge give every broker's address for that
  listener. A broker with no address for it is left out, and its partitions show no leader
  (`LEADER_NOT_AVAILABLE`), as in Kafka.
- Refused at startup: two listeners with the same name, an advertised name that is not in
  `--listen`, an unknown protocol, a name with no protocol, and `0.0.0.0` (or an empty host) as
  an advertised host.
- A listener left out of `--advertised-listeners` advertises `--advertised-host` and its own
  port. The old flags work as before: `--advertised-host` for every listener, `--advertised-port`
  for the first. Kafka advertises nothing for such a listener.
- Each node records its addresses in the metadata at startup under the broker config
  `advertised.listeners` (beside `broker.rack`), with the existing `SetBrokerConfigs` command.
  Older releases keep that key and ignore it, so this needs no new metadata level. During a
  rolling upgrade a node that has not recorded addresses (still on the old release) is given
  with its single registered address on every listener, as before. A record that does not hold
  the node's registered address (the node went back to an older release with other flags) is
  ignored the same way. `kafka-configs.sh --describe --entity-type brokers` shows a node's
  `advertised.listeners`.
- The HTTP proxy, schema registry and admin API talk to the broker in-process; they use the
  first listener.

`tests/listeners.sh` runs three nodes with an INTERNAL, an EXTERNAL and a SASL listener under
different host names, checks that clients of each see only that listener's addresses, and
produces and consumes through each.

## Auto-repair

`--auto-repair-after-secs 900` (off by default; Redpanda's `partition_autobalancing_mode:
continuous` with its 900 s node availability timeout, an Enterprise feature there; Kafka needs
Cruise Control): once a broker has been fenced that long, the controller replaces it in every
partition it holds with an ordinary reassignment, so each partition gets back to its
replication factor without anyone running `kafka-reassign-partitions.sh`. The replacement is a
live broker the partition doesn't use, preferring a rack its other replicas don't cover, then
the broker holding the fewest replicas; the dead broker's position in the replica list is kept.
At most 16 partitions move at a time; partitions without a leader (nothing to copy from) or
already moving wait. The timer counts from when the current controller first saw the broker
fenced, so a controller change starts it again. A broker that comes back after its partitions
moved is no longer their replica and drops their data. Pick a timeout longer than a planned
restart or OS patch takes. `tests/auto-repair.sh`: with a 10 s timeout, a dead node's partitions
are back to two in-sync replicas about 20 s after it died, with no acked record lost.

## Partition reassignment (KIP-455)

`kafka-reassign-partitions.sh --execute/--verify/--cancel` work as against Kafka.
AlterPartitionReassignments proposes `Cmd::Reassign` per partition, applied by the rules of
`ReplicationControlManager.changePartitionReassignment`, `PartitionReassignmentReplicas` and
`PartitionChangeBuilder` (`meta.rs` `settle`):

1. The target is validated (non-empty, no duplicates, every broker registered; replication
   factor unchanged unless the request allows it). The partition's replicas become target +
   replicas being removed, with `adding` / `removing` recorded. No leader change yet.
2. New replicas get a follower role and fetch from the leader from their log start; the leader
   starts tracking them (and refuses fetches from brokers that are not replicas). They join the
   ISR like any follower (`AlterIsr`).
3. Every partition change (an ISR change, fencing, an election) checks for completion: once every
   adding replica is in the ISR and some non-removed replica is too (and, when shrinking the
   replica count, every target replica), replicas become the target and the ISR loses the
   removed ones. If the leader was removed, the first in-sync target replica leads. The leader
   epoch is bumped whenever a replica leaves, so a removed replica is fenced. The removed node
   drops its copy of the partition (Kafka's StopReplica with delete).

A reassignment to a fenced (dead but registered) broker is accepted and waits for it; cancel
with `--cancel`: replicas go back to the original set and adding replicas leave the ISR
(`PartitionReassignmentRevert`). A revert that would need an unclean election (only adding
replicas in sync) is refused, since unclean.leader.election.enable is never on. A node dying
mid-reassignment is just a fenced replica: if it led, the ISR elects another leader and the
reassignment carries on; `tests/cluster-ops.sh` kills one in the middle.

**Throttle** (`kafka-reassign-partitions.sh --throttle`, Kafka's ReplicationQuotaManager): the
tool sets the dynamic broker configs `leader.replication.throttled.rate` /
`follower.replication.throttled.rate` (bytes/s, IncrementalAlterConfigs on BROKER resources,
replicated in `Meta::broker_configs`) and the topic configs `leader.replication.throttled.replicas`
/ `follower.replication.throttled.replicas` (`*` or `partition:broker,...`). A leader delays
fetches of listed partitions from followers that are **not in the ISR** until a token bucket at the
rate allows them and caps each at a second's worth; a follower does the same on its side. In-sync
replicas are never throttled, so acks=all latency is unaffected. `--verify` clears the configs
when everything is done.

## Leader elections and balancing

ElectLeaders (`kafka-leader-election.sh`), `Cmd::Elect`, as `ReplicationControlManager.electLeader`:
**preferred** moves leadership to the first replica if it is in the ISR and unfenced
(`ELECTION_NOT_NEEDED` if it already leads, `PREFERRED_LEADER_NOT_AVAILABLE` otherwise);
**unclean** only applies to a partition without a leader and picks the first live replica even if
it is not in the ISR (ISR := that replica; acked data may be lost: an operator's explicit choice,
`ELIGIBLE_LEADERS_NOT_AVAILABLE` if no replica is alive). With all partitions (null list), those
not needing an election are left out of the answer, as Kafka does.

Automatic rebalancing (`--auto-leader-rebalance-enable`, default true;
`--leader-imbalance-check-interval-seconds`, default 300; `--leader-imbalance-per-broker-percentage`,
default 10): every interval the controller counts, per broker, the partitions whose preferred
replica it is but that another broker leads (preferred replica in the ISR and live, no
reassignment running); above the percentage it runs preferred elections for them. That is the
ZooKeeper-era controller's rule; KRaft dropped the percentage and moves every such partition.

## OffsetForLeaderEpoch and DescribeTopicPartitions

OffsetForLeaderEpoch v2-4 (`Partition.lastOffsetForLeaderEpoch`): the leader answers with the
largest epoch <= the requested one in its epoch cache and where it ends (its log end for the
current epoch), after the same current-leader-epoch checks as Fetch. Consumers use it after a
leader change to detect that their position was truncated (KIP-320). A single node has no epoch
cache and answers `-1, -1`, as its batches carry no leader epoch for a consumer to ask about.
DescribeTopicPartitions (KIP-966) pages through topics in name order with a cursor, at most
`response_partition_limit` (<= 2000) partitions per answer, with each partition's eligible leader
replicas and last known leader (`kafka-topics.sh --describe` prints them as `Elr` and
`LastKnownElr`).

## Rolling upgrades (metadata level)

Kafka's `MetadataVersion` and `FinalizedFeatures` distinguish what a binary supports from
what the cluster has enabled. `QuorumController.updateFeatures` delegates the support
check to `FeatureControlManager.reasonNotSupported`, which checks the ranges in
`BrokerRegistration.supportedFeatures` before writing a `FeatureLevelRecord`.
`ClusterControlManager.processRegistrationFeature` refuses incompatible registrations.
VayuMQ uses one range per broker, from zero to its advertised maximum.

- `meta::LEVEL` is the newest metadata level a binary reads and writes (10: level 1 brought
  reassignment fields, the commands above and dynamic broker configs; level 2 client quotas;
  level 3 client-chosen replicas in `CreateTopic` and `AddPartitions`; level 4 enables leader
  leases; level 5 creates the coordinator topics with 16 partitions and places replicas by rack.
  Level 6 enables `Maintenance`, `SetDrain` and guarded `Reassign` commands; level 7 `Recover`;
  level 8 the topic configs `compression.type`, `compression.gzip.level`,
  `compression.zstd.level`, `flush.messages` and `flush.ms`, which 0.5 refuses. Below level 8, CreateTopics, AlterConfigs and
  IncrementalAlterConfigs refuse them with `INVALID_CONFIG`: "needs every node on 0.6; finalize
  the upgrade first"). Level 9: 0.7, the `request_percentage` and `controller_mutation_rate` client quotas; below it
  AlterClientQuotas refuses it with `INVALID_REQUEST`: "needs every node on 0.7; finalize the
  upgrade first". Level 9 also stores delegation tokens; below it token requests get
  `UNSUPPORTED_VERSION`, as Kafka's do before its metadata version supports them. Level 10 adds no
  command: brokers offer the streams group APIs (KIP-1071) only from it, since a 0.7 coordinator
  would skip a streams group's records, as Kafka offers them once `streams.version` is finalized. Level 14 batches ISR
  changes (`AlterIsrMany`, like Kafka's AlterPartition) and lets a follower fetch many partitions in one
  request (`FETCH_MANY`, used from 500 partitions per leader); after it a node can't go back to 0.9. `Meta::version` is the
  cluster's finalized level, 0 for clusters made before levels existed.
- A command above the finalized level is refused before it reaches the log (`Cluster::propose`
  and the controller both check, `UNSUPPORTED_VERSION`), so a node still on the old binary never
  meets a command it can't parse. New fields are omitted from JSON while empty, so snapshots look
  exactly like the old format until the new features are used.
- Every new heartbeat carries the node's supported level. A controller on an older
  binary can still track liveness via the previous heartbeat RPC. The controller finalizes
  the next level (`Cmd::SetVersion`) once every voter, learner and registered broker has
  reported support in the current controller term. A missing broker delays finalization.
  The Raft log and snapshots preserve the finalized level across restarts. Levels never go down.
- A new cluster starts at its level instead of at 0, as Kafka writes the metadata.version chosen
  at `kafka-storage format` as the first records of an empty metadata log
  (`ActivationRecordsGenerator.recordsForEmptyLog`). While no broker has registered and no level
  is set, the controller asks every voter and learner for its level over the node-info RPC (for
  up to 3 s) and writes the lowest as the first `SetVersion`; it registers no broker until that
  is in the log, then the founders' waiting heartbeats register at once. A node opens its client
  listeners only once it has caught up and its own broker is registered, as Kafka's
  `BrokerServer` waits for registration before `enableRequestProcessing`. So one 0.6 node among 0.7 founders starts the
  cluster at level 8, and it rises to 9 the usual way once that node is upgraded. If a member
  does not answer, or the controller runs an older binary, the cluster starts at 0 and the
  level rises once every node has registered, as before. An existing cluster (any broker ever
  registered) never takes this path.
- A node whose binary is older than the cluster's level stops instead of corrupting state: a
  checksummed Raft log entry it can't parse is an error at startup (never cut off as a torn
  tail), and a snapshot or an applied `SetVersion` above its `LEVEL` exits the process.
  `add-node` refuses a node that reports a lower level than the cluster's. After level 4
  the controller also logs and rejects legacy heartbeats before registration or session
  refresh. A 0.2 broker must be upgraded before it can rejoin.
- Rolling back: until the last node runs the new binary the level can't move, so upgraded nodes
  can go back to the previous release one at a time. Once the controller finalizes the new level
  (every node logs `cluster: metadata level N -> M`) there is no way back: the old binary stops at
  startup with "run a newer VayuMQ" and the node is fine again on the new one. `OLD_VERSION="0.2.0
  0.3.1" ROLLBACK=1 tests/upgrade.sh` runs the whole chain under load with both rollbacks.
  After level 8 a node can no longer go back to 0.5, after level 9 not to 0.6, after level 10 not to 0.7. A single node (no cluster) has no
  finalization step, so the configs work there at once.

Leader leases are gated by level 4. While any node still runs 0.2 the cluster stays below it
and brokers serve Produce, Fetch and ListOffsets without lease checks, as 0.2 did, so a rolling
upgrade in any order keeps serving. Once every voter, learner and broker supports level 4 the
controller finalizes it, every node logs `cluster: leader leases enabled at metadata level 4`,
and the lease rules above apply from then on.

## Disk-full guard

`--min-free-disk-bytes` (default 256 MiB, 0 = off): a task checks the data dir's file system
every second (`statvfs`); below the threshold produce is refused with `KAFKA_STORAGE_ERROR`
(retriable: Kafka clients back off and retry), internal writers (consumer-group commits) too,
and followers pause fetching (they fall out of the ISR rather than fill the disk). Retention and
compaction keep running. Once free space is back above the threshold plus 10% (at most 256 MiB), everything
resumes by itself. If the disk fills anyway (another process), a failed append is cut back to the
last whole batch and that partition goes offline until restart, as before: no segment ever ends
in a partial batch.

## Several data dirs (JBOD)

`--data-dirs /disk1/vayu,/disk2/vayu` (Kafka's `log.dirs`) instead of `--data-dir`: one dir per
disk, no RAID needed. The first one also holds the metadata (topic files, Raft, offsets, the
journal) and must stay first. With one dir nothing changes, on disk either. Code: `src/data/dirs.rs`.

- **Placement**: a new partition goes to the dir with the fewest partitions (LogManager.nextLogDirs).
  The disk guard checks each dir and refuses produce only for partitions in a full one.
- **Identity**: each extra dir gets a `vayu-log-dir` file with its id, and the first dir lists
  them in `log-dirs` (Kafka: `directory.id` in `meta.properties`). A listed dir that is missing,
  unreadable or empty (an unmounted disk's mount point) starts offline. Its partitions are refused
  with `KAFKA_STORAGE_ERROR`, never recreated empty somewhere else. A partition found in two dirs,
  or a non-empty dir without the file, stops the start.
- **A failing disk**: an I/O error in an extra dir (append, fsync, segment roll, checkpoint) takes
  that dir offline, with every partition in it, instead of stopping the broker (Kafka's
  LogDirFailureChannel). Nothing that hit the error is acknowledged. The node reports those replicas
  offline (`ReplicaDirs`, Kafka: OfflineLogDirs in the heartbeat): they leave the ISR (the last
  member stays, as when fenced), leadership moves to another in-sync replica, and Metadata and
  `kafka-topics.sh --describe` list them as offline. The node keeps serving its other dirs. Repair
  the disk and restart the node: the replicas report back and rejoin the ISR once caught up. An
  error in the first dir still stops the broker (Kafka halts when its metadata dir fails).
- **A lost disk**: mount the new one, remove the old id's line from `<first dir>/log-dirs`, restart.
  The node then recreates each lost replica empty once another replica leads the partition and
  this node is out of its ISR, and refetches it. If this node was the last in-sync replica it
  stays offline (and says so in the log): bring the disk back, or elect another replica with
  `kafka-leader-election.sh --election-type UNCLEAN`.
- **Moving a replica between dirs** (AlterReplicaLogDirs, `kafka-reassign-partitions.sh` with
  `log_dirs`): the files are copied to `<dir>/<topic>-<p>.move` while the partition keeps serving,
  then the last few MiB under the partition's lock, then the copy is swapped in. A crash during the
  swap keeps the old copy. `kafka-log-dirs.sh --describe` shows the move as a future replica.
- Reporting replicas offline needs metadata level 9 (every node on 0.7); below it a failed dir's
  partitions are refused but keep their leader until the node restarts. With
  `--durability-log journal` the journal (in the first dir) is kept while a dir is offline, so
  what only it holds is replayed once the dir is back.

`tests/jbod.sh` runs 3 nodes with 2 dirs each: spread, a move under load, one dir failing under
acks=all load (no acked record lost, its partitions led elsewhere, the node serving its other dir),
then the repaired node back in every ISR.

**A restarted node does not act on stale metadata.** Until its state machine has applied what the
cluster has committed (`Cluster::caught_up`: `last_applied >= cluster_committed` with a known
leader), it neither heartbeats nor gives its partitions a role; every partition of a cluster node
starts `Offline` and serves nothing until then. This is Kafka's "broker catches up with the
metadata log before it is unfenced". Without it a node restarted fast could believe for a moment
that it still leads a partition.

## Brokers, fencing, leader election

Each node heartbeats the controller every 500 ms over the internal port. The controller keeps the
last heartbeat time in memory (not in Raft, as Kafka). A broker silent for `SESSION_TIMEOUT` =
5 s is fenced (`Cmd::Fence`), which in one step removes it from every ISR it is in (before level 9 unless it is
the last member) and, for partitions it led, elects a new leader: the first replica in replica
order that is in the ISR and not fenced (`PartitionChangeBuilder.electLeader`). The leader epoch
is bumped. A new controller gives every broker a full session before judging it.

Automatic elections are clean. Before metadata level 9, if the last ISR member is fenced the
partition has no leader (`-1`, clients get `LEADER_NOT_AVAILABLE`) and the member stays in the ISR,
so when it comes back (`BrokerUp`) it leads again.

### Eligible leader replicas (KIP-966)

From metadata level 9 (Kafka's `eligible.leader.replicas.version=1`), as in Kafka 4.1:

- While the ISR is below min.insync.replicas the high watermark does not move, so a replica that
  leaves the ISR then (fenced, controlled shutdown, or shrunk for lag) still has every committed
  record. It goes into the partition's ELR. Once the ISR is back at min.insync.replicas the ELR
  is cleared. Changing a topic's min.insync.replicas clears its ELR too.
- The ISR may now become empty. A partition with an empty ISR elects the first live ELR member in
  replica order; it becomes the ISR. A replica in neither (it left while the ISR was still at
  min.insync.replicas, so it may lack committed records) is never elected by an automatic election.
- When a partition loses its leader the last leader is kept in `LastKnownElr`. If ISR and ELR
  are both empty, that replica leads again when it is back (Kafka's interim unclean recovery).
- A node that stops with SIGTERM fsyncs its logs and writes `.vayu_cleanshutdown` in its data
  dir. A node that starts without it crashed: before its first heartbeat it leaves the ISR and
  ELR of every topic that acks before fsync (`flush.messages` above 1; `Cmd::UncleanShutdown`,
  Kafka's `handleBrokerShutdown` with `isCleanShutdown=false`), as records it acknowledged may be
  gone. Topics that fsync before every ack (the default) keep it: its logs hold all it acked, so
  a whole-cluster crash or power cut leaves every partition electable (metadata level 15; below
  it the node left every ISR and ELR, and after a whole-cluster crash partitions could stay
  without a leader). `tests/kill-all.sh` kills every node at once, many times, under acks=all.

Placement: replicas striped round-robin over unfenced brokers, starting at an offset derived from
the topic name, so leaders spread evenly (`StripedReplicaPlacer`). A replication factor above the
number of live brokers is refused with `INVALID_REPLICATION_FACTOR`.

### Client read and write leases

During a 0.2 to 0.3 roll, Produce, Fetch and ListOffsets continue without lease checks
until the local broker applies level 4. The controller uses the 0.2 session timeout
and moves live leadership without asking for `RESIGN`. Upgraded brokers can already
renew with an upgraded controller. Only `LEASE_HEARTBEAT` counts as lease support.
Check each broker's log for `leader leases enabled at metadata level 4` before relying
on lease protection. The expiry counter exists even before the feature is enabled.

In cluster mode a broker records a monotonic timestamp **before** sending each heartbeat,
including heartbeats to itself. A positive reply grants a lease until `send + 3500 ms`.
The startup assertion requires `lease_ms < session_ms - drift_margin_ms`, here
`3500 < 5000 - 1000`. Even with the broker clock 10% slow and controller clock 10%
fast, `3500 / 0.90 < 5000 / 1.10` in real milliseconds. Heartbeat latency consumes
lease time. Wall clock offsets do not enter the calculation. The bound assumes both
monotonic clocks keep advancing during pauses, as on Linux with SIGSTOP.

The controller confirms its term with openraft ReadIndex before granting a heartbeat.
The broker must have applied at least the returned log index. A local replica must match
the applied topic id, leader and epoch even if reconciliation is behind. Each new controller
term starts with a full session of grace. A proposed fence rechecks the session under
the same lock that excludes grants until the metadata change is applied. Raft rejects a
proposal if the controller term has changed.

Ordinary ISR shrink retains the leader. Preferred elections (manual and automatic),
reassignment (including ISR completion or cancellation) and topic deletion require
acknowledged resignation from any live leader being displaced. Resignation invalidates
the broker's lease, including outstanding heartbeats and client replies. Other partitions
on that broker may have to retry until the next heartbeat. An unreachable leader blocks
a planned handoff until normal fencing. Explicit unclean elections only fill a vacancy.
Removal requires draining all replicas.

**Controlled shutdown.** SIGTERM or Ctrl-C (Kafka's controlled shutdown, Redpanda's drain):
the node stops heartbeating and resigns its lease, so it stops answering as leader at once, and
asks the controller to fence it (`rpc::SHUTDOWN`). That moves its leaderships to other ISR
members and takes it out of every ISR, so acks=all writes don't wait for it. A stopping controller
then hands Raft leadership to the most caught-up voter (openraft `transfer_leader`). The node
exits once it sees itself fenced, at most 10 s later; a restart unfences it with its first
heartbeat. In `tests/controlled-shutdown.sh` every partition takes writes again within 2 s of
the SIGTERM (5-9 s after a kill -9). During a rolling upgrade an older controller doesn't
know the request and the node exits after 10 s, to be fenced by its session timeout as before.
`kill -9`, a crash or a power loss still wait for the session timeout.

Fetch, ListOffsets and Produce check before accessing a partition and again on each
socket write. Expiry returns [Kafka error 6](https://kafka.apache.org/41/javadoc/org/apache/kafka/common/errors/NotLeaderOrFollowerException.html)
so clients can refresh metadata and retry. A partial frame forces disconnect. The counter
`vayu_lease_expired_total` counts refused partition operations. Internal follower fetches
and standalone brokers do not require a lease. The SIGSTOP regression in
`tests/leader-lease.py` uses a prebuilt binary (`VAYU_BIN`) and direct Kafka requests.

References include [etcd Raft's ReadOnlyLeaseBased](https://github.com/etcd-io/raft/blob/main/raft.go),
[TiKV Lease Read](https://tikv.org/blog/lease-read/) for the send-time bound, and
[CockroachDB leader leases and transfers](https://www.cockroachlabs.com/docs/stable/architecture/replication-layer).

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
- **min.insync.replicas** is a topic config. A topic that does not set it uses 2 once it has two
  or more replicas, else 1 (Kafka's default), so by default acks=all survives one lost replica and
  refuses writes when two are lost. The 2 is a cluster default, like Kafka's broker-level
  `min.insync.replicas`, not a topic override: DescribeConfigs reports it as a
  default (`DEFAULT_CONFIG`), and AlterConfigs that replaces a topic's overrides (Terraform) keeps it.
  Topics created by earlier releases carry `min.insync.replicas=2` as an override; deleting that
  override leaves the same value.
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
- A leader remembers the log end when it takes leadership, including after a restart in the
  same epoch (`Partition.makeLeader`). Until the high watermark reaches that offset, ListOffsets
  returns a retriable error for latest and unresolved timestamp lookups (KIP-207). A replica
  joining the ISR must also reach this offset. ISR updates leave the boundary in place.
  The [Jepsen timeline](../tests/jepsen/stale-read.md) shows why the persisted epoch start
  alone is insufficient.

### Acknowledging before fsync (`flush.messages`)

By default every ack waits for fsync, as described above. A topic can trade that for speed with
Kafka's own topic configs:

```
vayu topic create orders --replication-factor 3 --config flush.messages=10000 --config flush.ms=100
```

- `flush.messages` (default **1**: fsync before every ack). Above 1, the leader and the followers
  stop waiting for fsync before they ack or fetch on: the high watermark counts what is written,
  and `acks=all` still waits until every in-sync replica has the batch. Each node then fsyncs a
  partition once `flush.messages` records are waiting, or after `flush.ms`, whichever comes first.
- `flush.ms` (default 100) is the longest an acked record waits for fsync in this mode.
- What you give up: a record is acked while it may be only in memory (the page cache) on every
  replica. A process crash or `kill -9` loses nothing (the kernel still writes it out), and one
  node losing power is covered by the other replicas. Records acked in the last `flush.ms` can
  be lost only if **every** in-sync replica loses power or its OS before its next fsync. This is
  how Apache Kafka behaves by default (Kafka never fsyncs per write) and what Redpanda calls write
  caching.
- Set it back to 1 at any time (`AlterConfigs`): the next ack fsyncs everything written before it.
- Measured on one node, NVMe, 1 KB records, `acks=all` (`vayu bench`, 1 producer): 51 MB/s with
  fsync before ack, 387 MB/s with `flush.messages=10000`; at a fixed 20,000 records/s, p99
  publish latency 10.5 ms and 3.0 ms.
- Internal topics keep the default. A cluster upgraded from an older version applies the setting
  only on nodes that already run this version; older nodes keep fsyncing before every ack.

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

A group's coordinator is the leader of its partition of `__consumer_offsets`: partition
`abs(group.hashCode()) % partitions`, as in Kafka (Java's `String.hashCode`), so groups spread
over the brokers. FindCoordinator creates the topic at the configured default replication
factor, with 16 partitions once every node runs metadata level 5. A cluster that stays below
level 5 (a 0.3 node during a rolling upgrade) creates it with 1 partition after 30 seconds,
because a 0.3 node sends every group to partition 0. A cluster upgraded from 0.3 keeps the
partition count its topic already has. The count is fixed: CreatePartitions on either
coordinator topic is refused, since a new count would move groups away from their state.
Until enough brokers are
registered and unfenced, clients get `COORDINATOR_NOT_AVAILABLE` and should retry. The same
rule applies to `__transaction_state`. With two or more replicas, both topics use
`min.insync.replicas=2`. Existing assignments stay in place. If an earlier release created
too few replicas during startup, check the assignment with `vayu topic describe` and use
[partition reassignment](#partition-reassignment-kip-455) to add replicas.

Commits and group metadata are the same records the single node writes to
`consumer_offsets.log` (`group/offsets.rs`), but appended as record values to the group's
partition with acks=all semantics; they are applied in memory only after the in-sync replicas
have them. When a node becomes a partition's leader it reads the whole partition back and
rebuilds that partition's groups and offsets (`GroupMetadataManager.loadGroupsAndOffsets`); until
then it answers `COORDINATOR_LOAD_IN_PROGRESS` for those groups, other nodes answer
`NOT_COORDINATOR`, and clients re-discover it. Share groups live in the same records, so a share
group's coordinator is chosen the same way. A transaction that commits offsets adds the group's
partition to the transaction (AddOffsetsToTxn); its marker settles the commits pending there.
When a topic is deleted, each coordinator drops the groups' committed offsets for it once its
metadata shows the delete, and again after loading a partition, so a topic created later under
the same name starts with none (commits carry the topic id, so a recreated topic is told apart).

## Transactions

The transaction coordinator of a transactional id is the leader of its partition of
`__transaction_state` (`abs(id.hashCode()) % partitions`, created by FindCoordinator with key type
1 under the [same rules](#consumer-groups)). Its state changes are appended to that partition with
acks=all, the same way group records go to `__consumer_offsets`; a new leader reads them back
(`TransactionStateManager.loadTransactionsForTxnTopicPartition`), uses the partition's leader
epoch as its coordinator epoch, and finishes any transaction it finds in PrepareCommit /
PrepareAbort by sending its markers again. Markers go to each partition's leader over the
internal port (`rpc::TXN`, Kafka's WriteTxnMarkers) carrying that coordinator epoch, so a
partition refuses markers from a deposed coordinator (`TRANSACTION_COORDINATOR_FENCED`). A
transactional produce is verified with the coordinator the same way (KIP-890). Markers are
ordinary control batches in the partition log, replicated like any batch, so every replica
derives the same producer state, last stable offset and aborted-transaction list, and a new
partition leader serves `read_committed` fetches correctly at once. Details:
[transactions.md](transactions.md).

## Node-to-node security

With `--cluster-ssl-cert/key/ca` (or the client `--ssl-*` certificates when all three are set),
every internal connection is mutual TLS: both ends present a certificate the cluster CA signed.
The server applies [SSL principal mapping](security.md#ssl-principal-mapping) and checks the resulting principal as Kafka checks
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

## Metrics on a cluster

Start every node with `--admin` and scrape each one for
[Prometheus metrics](../deploy/grafana/README.md). The active controller reports partition health, and each broker reports its own traffic and leader count. Each broker
reports the lag of the groups it coordinates (the `__consumer_offsets` partitions it leads and has
loaded) from committed offsets and batches high-watermark lookups
to the relevant leaders on the internal ports. Each scrape makes fresh calls with a shared
one-second deadline. After failover, a broker withholds lag until the high watermark of every
offsets partition it coordinates reaches the start of its new leader epoch. A data partition with an unknown
high watermark is also omitted.
Lag requires a commit with the current topic ID. Older commits remain readable through
OffsetFetch and start reporting lag on the next commit.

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
- `tests/partition.sh` (Jepsen-style): every node advertises a proxy port in `--peers` and binds
  its real one with `--cluster-listen`, so all node-to-node traffic passes through
  `tests/nemesis.py`, which can stall any direction of any link (bytes are held, never dropped
  mid-stream, as with a firewall dropping packets that TCP retransmits later) or slow every link.
  Clients still reach every node, so the producer keeps talking to a leader that is cut off.
  Each round, under continuous idempotent acks=all load, one fault for 4-25 s: the leader of
  partition 0 or the Raft controller cut off from both other nodes, the leader able to receive
  but not send, two followers unable to reach each other while the leader sees both, the leader
  cut and healed every half second, 300 ms on every link, or the leader's process paused with
  SIGSTOP (a frozen VM or long GC pause) and resumed still believing it leads; then heal and wait for every ISR to
  be full. Result: **every acked record is found exactly once, in order and at its acked offset,
  and the replicas are byte-identical**. 2026-12-07: 82 rounds (40 mixed with 4-10 s faults, 30
  with 10-25 s faults, 12 pauses of 6-20 s), 6,536,860 acked, 0 lost, 0 duplicated.
- `tests/jepsen/` ([results](../tests/jepsen/README.md)): Jepsen's Kafka test suite
  (jepsen-io/redpanda), run by us against 5 nodes in Docker with partitions, kill -9 and SIGSTOP,
  including transactions, crashing clients and faults on every node at once: the queue workload is
  valid in all 11 configurations (no acked message lost, duplicated or reordered). Its list-append
  workload found a stale end offset after leader changes (fixed: OFFSET_NOT_AVAILABLE, KIP-207),
  stale reads after a restart in the same leader epoch (fixed: the activation-offset guard) and
  sub-second reads from a deposed leader (fixed: the heartbeat lease above). With leases,
  list-append was valid in 2 of 2 15-minute runs; on the release commit:
  valid (Elle, strict serializable): 27,180 ok operations; 16 kills, 16 pauses, 30 partitions.
- `tests/transactions.sh`: a Java exactly-once consume-transform-produce loop runs while the
  transaction coordinator and partition leaders are killed with `kill -9` in turns; a
  `read_committed` consumer then sees **every input exactly once and no aborted record**, a
  `read_uncommitted` one sees the aborted ones; the same on a single node.
- `tests/cluster-tls.sh`: 3 nodes with mutual TLS form a cluster (RF=3 topic, full ISR, 3000/3000
  records read back) and a node killed with `kill -9` rejoins the ISR; plain TCP, a certificate
  from another CA, and a cluster-CA certificate whose principal may not act as a broker are all
  refused (each for its own logged reason).
- `tests/cluster-security.sh`: users seeded offline on nodes 1 and 3 log in on all three nodes;
  a user added through node 2 logs in on nodes 1 and 3; an ACL added through node 3 is enforced
  through node 1 and, removed through node 2, stops applying; a deleted user stays deleted after
  the node that brought it restarts.
- `tests/maintenance.sh` checks leader transfer, placement, fencing and restart under load,
  then preferred leadership and every acknowledged record. `tests/cancel-remove.sh`
  checks cancellation of running and interrupted throttled drains and reads back the data.
- `tests/cluster-ops.sh` (Kafka 4.3.1's own tools against the cluster): under continuous
  idempotent acks=all load and a consuming group, a 4th node is added (`--join` + `add-node`),
  `kafka-reassign-partitions.sh --throttle` moves replicas onto it while a node is `kill -9`ed and
  restarted mid-move, `--verify` completes and clears the throttles, `kafka-leader-election.sh`
  restores preferred leaders, `kafka-metadata-quorum.sh` and `kafka-topics.sh --describe`
  (DescribeTopicPartitions) show the result, node 1 is decommissioned with `remove-node`: every
  acked record is found exactly once and in order, the consumer read every one, each partition's
  replicas are byte-identical and former replicas hold no data.
- Unit tests: reassignment stages, completion, moving the leader, reorder and shrink, cancel and
  the unclean-revert refusal, validation, dead nodes mid-reassignment, preferred and unclean
  elections, broker removal, level gating and old-format JSON (`cluster/meta.rs`); unreadable
  log entries kept vs torn tails cut (`cluster/raft.rs`); token bucket and throttled-replica
  lists (`cluster.rs`); disk-guard hysteresis (`data/disk.rs`).
- Unit tests: placement, fencing and election, ISR change validation, users/ACLs replay, one-time
  import and no resurrection, credentials kept out of logs (`cluster/meta.rs`); high
  watermark, min ISR, ISR shrink/expand, epoch cache, divergence truncation end to end, wipe on
  out-of-range, dropping the empty epoch of a brief leader (a bug the 2-of-3-down test found),
  offline-until-assigned (`data/tests.rs` `replication`).

## Operating notes

Known gaps against Apache Kafka® are listed in one place:
[Kafka compatibility](https://docs.vayumq.com/guides/kafka-compatibility/#known-gaps).

- Broker-only nodes are only added with `add-node`: a new cluster's `--peers` are all voters, and
  there is no controller-only role (every voter also stores partitions). An even voter count
  tolerates no more failures than one less.
- Unclean election only on request, as in Kafka (Kafka has no unclean recovery manager, KIP-966
  part 2, either). A replica on an offline data dir leaves
  the ELR (Kafka may keep it), because a replaced disk's replica comes back empty.
- A move between data dirs that a restart interrupts is dropped (Kafka resumes it); run it again.
- The rebalancer's imbalance percentage counts partitions, not load. It cannot move
  completed replica assignments back after a cancelled drain.
- Scheduled topics use the cluster's default replication factor. A new cluster creates
  `vayu.schedule` and `__vayu_schedule_state` once enough brokers register to meet that factor.
  The schedule partition leader resumes delivery from replicated intents on failover.
  Destination leaders check scheduler ownership against the metadata quorum. If the target or
  quorum is temporarily unavailable, the intent is retried. When metadata elects a new state or
  target leader, the scheduler abandons requests to the previous leader and recovers from
  replicated state. Followers also abandon pending fetches to their previous leader. An intent
  for a deleted target is logged and discarded, even if a new topic has the same name.
- Delivery times use broker wall clocks. Keep broker clocks synchronized. After a backward
  step, a record waits until its due time is reached. Replays rely on the target's producer
  state, which expires after `producer.id.expiration.ms` (one day by default).
- In cluster mode the scheduler manages retention and deletion of its two topics. It advances
  the replicated input log start only past records that are delivered and no longer needed
  for replay. During a rolling upgrade, delivery can pause until the controller and the
  schedule, state and target partition leaders support the scheduler RPC.
- **Converting an existing single-node data dir into a cluster** is not supported: start the
  cluster on empty data dirs.
- `__consumer_offsets` and `__transaction_state` keep the partition count they were created
  with: a cluster upgraded from 0.3 keeps one partition each (one coordinator for all groups
  and all transactional ids); new coordinator topics at level 5 or above get 16. Both are compacted: once
  more than 64 MiB (or more than the live state, if larger) has been written since the last
  compaction, the coordinator appends a snapshot of its live state and moves the log start to it.
  Commits wait while the snapshot is written.
- Fetch sessions (KIP-227)
  are kept per broker, at most 1000, least recently used evicted; a client whose session was
  evicted or whose broker restarted gets `FETCH_SESSION_ID_NOT_FOUND` and starts a new one.
- Fixed timings: heartbeat 500 ms, session timeout 5 s, replica lag 10 s, Raft election
  1-2 s. A leader failover takes about 5-9 s in the tests (fencing), Kafka's default is ~9 s.
- Lease safety requires every broker to have applied metadata level 4. A host
  suspend that stops the monotonic clock violates the drift bound. TCP and scheduling
  can delay delivery after the final check.
- Client quotas are enforced by each broker for its own connections, as in Kafka.
  `request_percentage` charges the time tokio spends running a request's tasks, not a handler
  thread's time. `controller_mutation_rate` is counted by the broker that receives the
  request, not cluster-wide on the controller as in Kafka ([Security](security.md#client-quotas)).
- Delegation tokens: the controller removes expired ones every check interval, as in Kafka.
  A node finds a token by its HMAC with a scan over all tokens (renew, expire), fine for
  thousands, not millions.

## Dependencies added

| Crate | License | Why |
|---|---|---|
| `openraft` 0.10.2 (`tokio-rt`, `serde`, `type-alias`) | MIT OR Apache-2.0 | Raft for the metadata quorum instead of writing our own; maintained (Databend), used in production (Databend, CnosDB, others), Jepsen-tested in its repo |
| `futures-util` 0.3 | MIT OR Apache-2.0 | the `Stream` helpers openraft's `apply()` takes; already in the tree via hyper/rmcp |
| `uuid` feature `serde` | (already a dependency) | topic ids in the replicated metadata |

openraft brings in a few small crates (anyerror, derive_more, validit, maplit, ...), all MIT
or Apache-2.0. CI runs `cargo deny check` (licenses, advisories, sources) on every commit.
