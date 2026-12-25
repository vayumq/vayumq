# Consumer groups

VayuMQ coordinates consumer groups with both of Apache Kafka®'s protocols:

- **classic** (`group.protocol=classic`, every Kafka client): JoinGroup / SyncGroup / Heartbeat /
  LeaveGroup, client-side assignors (`src/group/state.rs`).
- **consumer** (`group.protocol=consumer`, KIP-848, Kafka 4.x clients and librdkafka 2.12+):
  ConsumerGroupHeartbeat / ConsumerGroupDescribe, server-side assignors, incremental rebalances
  (`src/group/consumer.rs`, `src/group/assignor.rs`).
- **streams** (`group.protocol=streams` in Kafka Streams 4.x, KIP-1071): server-side task
  assignment for Kafka Streams apps, see [below](#streams-groups-kip-1071).

Both share committed offsets (OffsetCommit / OffsetFetch), ListGroups, DeleteGroups and the
durable group log. `kafka-consumer-groups.sh --list/--describe/--reset-offsets/--delete` works on
groups of either protocol.

## Reading records from the CLI

`vayu consume` reads partitions directly without joining a group or committing offsets.
For example, `vayu consume orders --from-beginning | jq .` prints JSON records from
the earliest offset. Ctrl-C exits the consumer with status 130, including when a slow
reader fills the pipe. If the reader closes the pipe first, the consumer exits quietly
with status 0 when it next writes.

## The consumer protocol (KIP-848)

Follows Kafka's group coordinator (`group-coordinator/.../GroupMetadataManager.java`,
`modern/consumer/ConsumerGroup.java`, `CurrentAssignmentBuilder.java`, `TargetAssignmentBuilder`,
`assignor/UniformAssignor.java`, `assignor/RangeAssignor.java`).

Each heartbeat:

1. creates or updates the member. A changed subscription (topic names or regex), a changed
   preferred assignor, or a change in the subscribed topics (created, deleted, more partitions)
   bumps the **group epoch**;
2. when the group epoch is above the **assignment epoch**, the group's assignor computes a new
   **target assignment** for every member (assignment epoch = group epoch);
3. moves the member one step towards its target: partitions it must give up are **revoked first**,
   at its current member epoch (state `UNREVOKED_PARTITIONS`, the response lists only what it may
   keep); once the member stops reporting them it moves to the new epoch and gets its new
   partitions, except those another member still owns (`UNRELEASED_PARTITIONS`, handed out when
   released). A partition is never owned by two members at once.

Members: dynamic or static (`group.instance.id`); epoch `-1` leaves, `-2` is a static member
leaving for now (its partitions stay reserved until it rejoins, with any member id, or its
session expires). A member that does not heartbeat within the session timeout, or does not revoke
within its rebalance timeout (`max.poll.interval.ms`), is removed and the group epoch bumped.
Epoch errors as in Kafka: `FENCED_MEMBER_EPOCH`, `UNKNOWN_MEMBER_ID`, `UNRELEASED_INSTANCE_ID`,
`FENCED_INSTANCE_ID`, `UNSUPPORTED_ASSIGNOR`, `INVALID_REGULAR_EXPRESSION`.

Subscriptions: topic names, or a regex (`SubscribedTopicRegex`, matched against whole topic names,
re-resolved at most every 10 s; only topics the member may DESCRIBE match).

Assignors (`--group-consumer-assignors`, Kafka's `group.consumer.assignors`, default
`uniform,range`; a member picks one with `group.remote.assignor`, else the first):

- `uniform`: balanced (partition counts differ by at most one among members that can take them),
  then sticky (members keep what they had as far as balance allows).
- `range`: contiguous ranges per topic, members sorted by instance id (static first) then member
  id; co-partitioned when all members subscribe to the same equally-sized topics.

Offsets: OffsetCommit v9 carries the member epoch. A commit with the member's current epoch is
accepted; a newer one is `STALE_MEMBER_EPOCH`; an older one is accepted only for partitions the
member was assigned at or before that epoch. A consumer-protocol member must use OffsetCommit v9+.
OffsetFetch v9 with a member id checks the epoch the same way.

ACLs, as Kafka: ConsumerGroupHeartbeat needs READ on the group and DESCRIBE on every subscribed
topic name; ConsumerGroupDescribe needs DESCRIBE on the group (and on the topics its assignments
name). ApiVersions advertises both APIs and the finalized feature `group.version=1`.

## Classic and consumer in one group (online upgrade)

`--group-consumer-migration-policy` (Kafka's `group.consumer.migration.policy`, default
`bidirectional`; also `upgrade`, `downgrade`, `disabled`):

- An **empty classic group** is replaced when a consumer-protocol member joins.
- A **classic group with members** (using the `consumer` embedded protocol) is converted when the
  first consumer-protocol member joins (policy `upgrade` or `bidirectional`): its members, their
  last assignment and the generation carry over. Classic members stay in the group: their
  Heartbeat answers `REBALANCE_IN_PROGRESS` when they must catch up, JoinGroup is answered at once
  and SyncGroup returns their server-side assignment (revocation goes through rejoining, as with
  the cooperative protocol). So a rolling restart onto `group.protocol=consumer` needs no downtime.
- An **empty consumer group** becomes a classic group when a classic member joins (policy
  `downgrade` or `bidirectional`).

DescribeGroups answers only classic groups and ConsumerGroupDescribe only consumer groups
(`GROUP_ID_NOT_FOUND` otherwise), as in Kafka; admin clients try both.

## Streams groups (KIP-1071)

Kafka Streams 4.x apps with `group.protocol=streams` use StreamsGroupHeartbeat /
StreamsGroupDescribe (`src/group/streams.rs`, `src/group/task_assignor.rs`, following Kafka's
`streams/` package of the group coordinator). The broker assigns the app's tasks instead of the
client:

- the first member sends the app's topology; the broker checks it against the topics (missing
  source topics, wrong partition counts) and creates the missing repartition and changelog topics
  itself (CREATE on the topic or the cluster, else the heartbeat says so in its status);
- tasks are assigned with Kafka's `sticky` task assignor: stateful tasks first, sticky to their
  previous owner, balanced over processes (instances) and their threads;
- reconciliation as in the consumer protocol: a task is revoked before it moves, and an active
  task runs in at most one member at a time;
- standby replicas with `--group-streams-num-standby-replicas` (0 to 2, default 0); warm-up tasks
  are not used (Kafka assigns none by default either);
- offsets go through OffsetCommit / TxnOffsetCommit (exactly-once) with the member epoch checked
  per task, as for consumer groups.

ListGroups shows them with type `streams`; `kafka-streams-groups.sh --list/--describe/--delete`
works. An empty classic group (offsets only) becomes a streams group when a streams member joins,
and an empty streams group becomes classic again when a classic member joins.

In a cluster the streams APIs are offered once every node runs a version that serves them
(metadata level 10, see [replication.md](replication.md)); before that a client gets
`UNSUPPORTED_VERSION`, as from a Kafka cluster without `streams.version`.

Not supported: topology updates of a running group (as in Kafka 4.3), regex source topics, the
topology description (KIP-1331, StreamsGroupHeartbeat/Describe v1), rack-aware standby placement
and per-group configs.

## Durability and failover

All group types are stored in the same append-only group log as committed offsets
(`src/group/offsets.rs`): `consumer_offsets.log` on a single node, `__consumer_offsets` partition 0
in a cluster (whose leader coordinates every group, see [replication.md](replication.md)). A
consumer or streams group is written as one snapshot record (epochs, members, target and current
assignments) whenever it changes; a heartbeat is answered only once its change is durable, so a
new coordinator (after a restart or a failover) carries on with the same epochs and assignments
and members keep their partitions. Session timeouts restart on load.

## Settings

| Flag (env) | Kafka setting | Default |
|---|---|---|
| `--group-consumer-assignors` (`VAYUMQ_GROUP_CONSUMER_ASSIGNORS`) | `group.consumer.assignors` | `uniform,range` |
| `--group-consumer-migration-policy` (`VAYUMQ_GROUP_CONSUMER_MIGRATION_POLICY`) | `group.consumer.migration.policy` | `bidirectional` |
| `--group-consumer-session-timeout-ms` (`VAYUMQ_GROUP_CONSUMER_SESSION_TIMEOUT_MS`) | `group.consumer.session.timeout.ms` | 45000 |
| `--group-consumer-heartbeat-interval-ms` (`VAYUMQ_GROUP_CONSUMER_HEARTBEAT_INTERVAL_MS`) | `group.consumer.heartbeat.interval.ms` | 5000 |
| `--group-streams-session-timeout-ms` (`VAYUMQ_GROUP_STREAMS_SESSION_TIMEOUT_MS`) | `group.streams.session.timeout.ms` | 45000 |
| `--group-streams-heartbeat-interval-ms` (`VAYUMQ_GROUP_STREAMS_HEARTBEAT_INTERVAL_MS`) | `group.streams.heartbeat.interval.ms` | 5000 |
| `--group-streams-num-standby-replicas` (`VAYUMQ_GROUP_STREAMS_NUM_STANDBY_REPLICAS`) | `group.streams.num.standby.replicas` | 0 |

## Limits

- A consumer or streams group is persisted as a whole snapshot on every change (Kafka writes per-member
  delta records): fine for groups of hundreds of members, heavy for very large groups.
- The target assignment is computed on the heartbeat that needs it (Kafka batches with
  `group.consumer.assignment.interval.ms` and can offload it).
- Each ConsumerGroupHeartbeat builds a view of all topics: O(topics) per heartbeat.
- No per-group config overrides (`consumer.session.timeout.ms` etc. via IncrementalAlterConfigs),
  no custom (pluggable) assignors, no rack-aware assignment, no group size limit.
- Downgrade of a non-empty consumer group to classic (when its last consumer-protocol member
  leaves) is not done: the remaining classic members keep being served by the consumer group.
- OffsetCommit/OffsetFetch v10 (topic ids) are not advertised; clients use v9.
