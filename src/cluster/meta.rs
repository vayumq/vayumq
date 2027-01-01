// SPDX-License-Identifier: AGPL-3.0-only
// Copyright (c) 2026 The VayuMQ Authors

//! Cluster metadata: what every node replicates through Raft, and the pure rules that change it.
//! The role of Kafka's KRaft metadata log (BrokerRegistrationRecord, TopicRecord, PartitionRecord,
//! PartitionChangeRecord, FeatureLevelRecord) and of the controller code that writes it:
//! `metadata/.../ReplicationControlManager.java` (createTopic, handleBrokerFenced /
//! handleBrokerUnfenced, alterPartition, alterPartitionReassignments, electLeaders),
//! `PartitionChangeBuilder.java` (`settle`: complete a reassignment once its new replicas are in
//! sync, then elect: keep a valid leader, else the first replica in the ISR and not fenced; unclean
//! only when asked), `PartitionReassignmentReplicas.java` / `PartitionReassignmentRevert.java` and
//! `StripedReplicaPlacer.java` (replicas spread round-robin over live brokers).
//!
//! Rolling upgrades (Kafka's MetadataVersion and FinalizedFeatures): `Meta::version` is the
//! finalized metadata level. Level 4 gates both client lease checks and controller handoffs.
//! A command newer than it is refused before it reaches the log (`Cmd::level`), so a node running
//! an older binary never meets a command or field it can't read; the controller raises the level
//! only once every node reports it supports it (`cluster.rs` `can_finalize`). New fields are
//! skipped when empty, so the JSON stays what older binaries wrote.
//!
//! No I/O here. `Meta::apply` runs with the same commands in the same order on every node, so
//! every node ends with the same state; it must stay deterministic (no clocks, no randomness:
//! topic ids are chosen by the proposer and travel in the command).
//!
//! Eligible leader replicas (KIP-966, level 9): replicas that left the ISR while it was below
//! min.insync.replicas keep every committed record (the high watermark stops there, replica.rs),
//! so once the ISR is empty one of them may lead (`settle`). A crashed replica leaves them
//! (`Cmd::UncleanShutdown`).
//!
//! Invariants: a partition's leader is in its ISR or is NO_LEADER; ISR and ELR are disjoint
//! replicas; below level 9 the ISR is never empty (the last member stays, leaderless, until it
//! comes back), from level 9 it may be, and then the last leader is kept in `last_known_elr`; the
//! leader epoch grows on every leader change, the partition epoch on every change.

use std::collections::{BTreeMap, BTreeSet};

use serde::{Deserialize, Serialize};
use uuid::Uuid;

use crate::auth::Users;
use crate::auth::acl::{Acl, Filter};
use crate::auth::scram::{Credential, Mechanism};
use crate::data::remote::{RemoteLog, RemoteOp};
use crate::data::s3::{S3Op, S3State};

pub const NO_LEADER: i32 = -1;
/// The newest metadata level this binary reads and writes. Level 1: partition reassignment,
/// leader elections, broker removal, dynamic broker configs (replication throttles). Level 2:
/// client quotas. Level 3: manual replica assignment in CreateTopic and AddPartitions.
/// Level 4: leader leases. Level 5: coordinator topics created with `COORDINATOR_PARTITIONS`,
/// and rack-aware replica placement (`RACK`). Level 6: maintenance and cancellable drains.
/// Level 7: recovering from permanently lost brokers (`Recover`). Level 8 (0.6): the topic configs
/// in `LEVEL_8_CONFIGS` (0.5 refuses them, so it would not create such a topic). Level 9 (0.7): the
/// quota keys in `quota::NEW_KEYS` (0.6 would keep them but not enforce them), delegation tokens,
/// replicas offline on a failed data dir (`ReplicaDirs`) and eligible leader replicas (Kafka's
/// eligible.leader.replicas.version=1: `Part::elr`). Level 10: streams groups (KIP-1071). No
/// command needs it (their records live in `__consumer_offsets`), but a 0.7 coordinator skips those
/// records, so brokers offer the streams APIs only once every node serves them (Kafka gates them on
/// the `streams.version` feature the same way). Level 11: tiered storage, the topic configs in
/// `LEVEL_11_CONFIGS` and remote segment lists (`Cmd::RemoteLog`). Level 12: S3 topics
/// (`vayu.storage=s3`, `Cmd::S3` and `Meta::s3`). Level 13 is reserved. Level 14: batched
/// ISR changes (`Cmd::AlterIsrMany`), and followers fetch all the partitions they follow from one
/// leader in one request (rpc::FETCH_MANY; an older node doesn't serve it). Level 15: a node back
/// from an unclean shutdown leaves the ISR and ELR only of topics that ack before fsync
/// (`flush.messages` above 1); its fsynced logs hold every record it acked.
pub const LEVEL: u32 = 15;
const OPERATIONS_LEVEL: u32 = 6;
const RECOVER_LEVEL: u32 = 7;
const LEVEL_8: u32 = 8;
pub(super) const LEVEL_9: u32 = 9;
const STREAMS_LEVEL: u32 = 10;
const LEVEL_11: u32 = 11;
const LEVEL_12: u32 = 12;
const LEVEL_14: u32 = 14;
const LEVEL_15: u32 = 15;
/// Topic configs from level 12 (S3 topics): a 0.8 node's `validate_config` refuses them.
const LEVEL_12_CONFIGS: &[&str] = &["vayu.storage"];
/// Topic configs from level 11 (tiered storage): a 0.7 node's `validate_config` refuses them.
const LEVEL_11_CONFIGS: &[&str] = &["remote.storage.enable", "local.retention.ms", "local.retention.bytes"];
/// Topic configs from level 8: a 0.5 node's `validate_config` refuses them.
const LEVEL_8_CONFIGS: &[&str] =
    &["compression.type", "compression.gzip.level", "compression.zstd.level", "flush.messages", "flush.ms"];
pub const DRAIN: &str = "vayu.drain";
const MIN_ISR: &str = "min.insync.replicas";
pub const MAINTENANCE: &str = "vayu.maintenance";
pub(super) const LEASE_LEVEL: u32 = 4;
pub(super) const PARTITIONED_LEVEL: u32 = 5;
pub(super) const RACK_LEVEL: u32 = 5;
/// A broker's rack (`--broker-rack`, Kafka's broker.rack), kept with its dynamic configs; each node
/// sets its own at startup (`SetBrokerConfigs`, level 1, so any node can apply it).
pub const RACK: &str = "broker.rack";
/// A broker's client endpoints by listener name, `NAME://host:port,...` (Kafka's
/// advertised.listeners, which its broker registration carries). Kept like `RACK`: each node sets
/// its own at startup with `SetBrokerConfigs`, which every release applies the same way (older ones
/// keep the key and ignore it), so it needs no new metadata level.
pub const ADVERTISED_LISTENERS: &str = "advertised.listeners";
/// Partitions of `__consumer_offsets` and `__transaction_state` when created at level 5 (Kafka's
/// offsets.topic.num.partitions and transaction.state.log.num.partitions default to 50).
pub const COORDINATOR_PARTITIONS: i32 = 16;

/// Protect the input and the intent from ordinary topic retention and compaction.
pub(crate) fn check_schedule_configs(name: &str, configs: &BTreeMap<String, String>) -> Reply {
    if crate::schedule::internal_topic(name) && configs.get("cleanup.policy").is_some_and(|policy| policy != "delete") {
        return err(POLICY_VIOLATION, format!("{name} requires cleanup.policy=delete"));
    }
    if name == crate::schedule::TOPIC
        && (configs.get("retention.ms").is_none_or(|v| v != "-1")
            || configs.get("retention.bytes").is_some_and(|v| v != "-1"))
    {
        return err(POLICY_VIOLATION, format!("{name} requires retention.ms and retention.bytes of -1"));
    }
    Ok(())
}

const UNKNOWN_TOPIC_OR_PARTITION: i16 = 3;
const NOT_LEADER_OR_FOLLOWER: i16 = 6;
const POLICY_VIOLATION: i16 = 44;
const UNSUPPORTED_VERSION: i16 = 35;
const INVALID_CONFIG: i16 = 40;
const TOPIC_ALREADY_EXISTS: i16 = 36;
const INVALID_PARTITIONS: i16 = 37;
const INVALID_REPLICATION_FACTOR: i16 = 38;
const INVALID_REPLICA_ASSIGNMENT: i16 = 39;
const INVALID_REQUEST: i16 = 42;
const FENCED_LEADER_EPOCH: i16 = 74;
const PREFERRED_LEADER_NOT_AVAILABLE: i16 = 80;
const ELIGIBLE_LEADERS_NOT_AVAILABLE: i16 = 83;
const ELECTION_NOT_NEEDED: i16 = 84;
const NO_REASSIGNMENT_IN_PROGRESS: i16 = 85;
const INELIGIBLE_REPLICA: i16 = 107;
const INVALID_UPDATE_VERSION: i16 = 108;

#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
pub struct Meta {
    pub brokers: BTreeMap<i32, Broker>,
    pub topics: BTreeMap<String, Topic>,
    /// Ids of deleted topics, so a node that was down drops its local copy (and only that).
    pub deleted: BTreeSet<Uuid>,
    /// SCRAM users and ACLs, the same on every node (Kafka keeps them in the metadata log as
    /// UserScramCredentialRecord / AccessControlEntryRecord). Only salted keys, never passwords.
    #[serde(default)]
    pub users: Users,
    #[serde(default)]
    pub acls: Vec<Acl>,
    /// Nodes that have imported their pre-cluster `users.json` / `acls.json` (once each, so a
    /// node restarting with an old file never brings back a user or ACL deleted since).
    #[serde(default)]
    pub imported: BTreeSet<i32>,
    /// Finalized metadata level (Kafka's metadata.version); 0 for clusters made before levels.
    #[serde(default, skip_serializing_if = "is_zero")]
    pub version: u32,
    /// A drain belongs to one invocation of remove-node. A retry supersedes it.
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub drains: BTreeMap<i32, Drain>,
    /// At most one broker may be in maintenance. Independent of heartbeat registration.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub maintenance: Option<i32>,
    /// Dynamic broker configs by broker id, -1 = every broker (Kafka's ConfigRecord for BROKER
    /// resources): the replication throttle rates.
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub broker_configs: BTreeMap<i32, BTreeMap<String, String>>,
    /// Brokers removed from the cluster: their heartbeats no longer register them, until a node
    /// with that id is added again.
    #[serde(default, skip_serializing_if = "BTreeSet::is_empty")]
    pub removed: BTreeSet<i32>,
    /// Client quotas (Kafka's ClientQuotaRecord), the same on every node.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub quotas: Vec<crate::quota::Quota>,
    /// Delegation tokens (Kafka's DelegationTokenRecord), without their HMACs.
    #[serde(default, skip_serializing_if = "std::collections::BTreeMap::is_empty")]
    pub tokens: crate::auth::token::Tokens,
    /// ISR transitions applied to the metadata image, carried across controller failover.
    #[serde(default, skip_serializing_if = "IsrChanges::is_empty")]
    pub isr_changes: IsrChanges,
    /// Level 12: the index of every S3 topic (data/s3.rs). Behind an Arc so copies of the
    /// metadata (reconcile, metrics) share it.
    #[serde(default, skip_serializing_if = "is_empty_s3")]
    pub s3: std::sync::Arc<S3State>,
}

fn is_empty_s3(s: &std::sync::Arc<S3State>) -> bool {
    s.is_empty()
}

#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
pub struct IsrChanges {
    pub shrinks: u64,
    pub expands: u64,
}

impl IsrChanges {
    fn is_empty(&self) -> bool {
        self.shrinks == 0 && self.expands == 0
    }

    /// Kafka's ReplicaManager ISR meters count changes, one event per partition and direction.
    fn record(&mut self, before: &Part, after: &Part) {
        if before.isr != after.isr {
            self.shrinks = self.shrinks.saturating_add(u64::from(before.isr.iter().any(|r| !after.isr.contains(r))));
            self.expands = self.expands.saturating_add(u64::from(after.isr.iter().any(|r| !before.isr.contains(r))));
        }
    }
}

fn is_zero(v: &u32) -> bool {
    *v == 0
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct Drain {
    pub token: Uuid,
    pub rate: u64,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct Broker {
    pub host: String,
    pub port: i32,
    /// Missed its heartbeats: leads nothing, in no ISR it could leave.
    pub fenced: bool,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct Topic {
    pub id: Uuid,
    /// Config overrides (as `<topic>.topic` stores them).
    pub configs: BTreeMap<String, String>,
    pub parts: Vec<Part>,
}

#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
pub struct Part {
    pub replicas: Vec<i32>,
    pub leader: i32,
    pub leader_epoch: i32,
    pub isr: Vec<i32>,
    /// Bumped on every change (Kafka's partition epoch), so a stale ISR change is refused.
    pub epoch: i32,
    /// A reassignment in progress (KIP-455): `replicas` is the target followed by `removing`;
    /// `adding` are the target replicas that are not caught up yet.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub adding: Vec<i32>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub removing: Vec<i32>,
    /// Level 9: replicas whose log is on a failed or missing data dir of their broker (KIP-858:
    /// a replica in a directory its broker does not report online is offline). Neither leader
    /// nor joining the ISR until the broker reports the log back (`Cmd::ReplicaDirs`).
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub offline: Vec<i32>,
    /// Level 9: eligible leader replicas (PartitionRegistration.elr): out of the ISR while it was
    /// below min.insync.replicas, so they hold every committed record; one leads if the ISR empties.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub elr: Vec<i32>,
    /// Level 9: the last leader, while there is none (PartitionRegistration.lastKnownElr; Kafka
    /// only keeps the last leader there, useLastKnownLeaderInBalancedRecovery). Elected when it
    /// is back and ISR and ELR are empty.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub last_known_elr: Vec<i32>,
    /// Level 11: segments in remote storage (tiered storage; Kafka keeps them in the replicated
    /// `__remote_log_metadata` topic). Only the leader changes them (`Cmd::RemoteLog`).
    #[serde(default, skip_serializing_if = "RemoteLog::is_empty")]
    pub remote: RemoteLog,
}

/// A partition of an S3 topic: no replicas and no leader; Metadata names a live broker
/// (`Meta::s3_broker`).
fn s3_part() -> Part {
    Part { leader: NO_LEADER, ..Default::default() }
}

impl Part {
    /// Kafka Partition.isUnderReplicated uses the original replication factor during a move.
    pub fn under_replicated(&self) -> bool {
        self.leader != NO_LEADER && self.isr.len() < self.replicas.len() - self.adding.len()
    }

    pub fn reassigning(&self) -> bool {
        !self.adding.is_empty() || !self.removing.is_empty()
    }

    /// The replicas before the reassignment in progress (PartitionReassignmentReplicas.originalReplicas).
    pub fn original(&self) -> Vec<i32> {
        self.replicas.iter().copied().filter(|r| !self.adding.contains(r)).collect()
    }

    /// The replicas after it.
    pub fn target(&self) -> Vec<i32> {
        self.replicas.iter().copied().filter(|r| !self.removing.contains(r)).collect()
    }
}

/// PartitionChangeBuilder.Election.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum Election {
    /// Keep a valid leader, else the first valid replica (every automatic change).
    Online,
    /// The first replica if it is valid (ElectLeaders PREFERRED, auto rebalance).
    Preferred,
    /// Online, else any unfenced replica even outside the ISR: may lose data (ElectLeaders UNCLEAN).
    Unclean,
}

/// One partition's ISR change in `Cmd::AlterIsrMany`.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct IsrChange {
    pub topic: String,
    pub partition: i32,
    pub leader_epoch: i32,
    pub epoch: i32,
    pub isr: Vec<i32>,
}

impl IsrChange {
    fn cmd(&self, leader: i32) -> Cmd {
        Cmd::AlterIsr {
            topic: self.topic.clone(),
            partition: self.partition,
            leader,
            leader_epoch: self.leader_epoch,
            epoch: self.epoch,
            isr: self.isr.clone(),
        }
    }
}

/// `Cmd::AlterIsrMany` refused some of its changes: the message is `[[index, code], ...]`. Internal,
/// never sent to a client.
pub const ISR_REFUSED: i16 = -2;

/// A change to the metadata. Proposed to the Raft leader (the controller), applied everywhere.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub enum Cmd {
    /// A broker registers or comes back from being fenced (BrokerRegistration + unfence).
    BrokerUp {
        node: i32,
        host: String,
        port: i32,
    },
    /// A broker missed its heartbeats (BrokerHeartbeat session timeout).
    Fence {
        node: i32,
    },
    CreateTopic {
        name: String,
        id: Uuid,
        partitions: i32,
        replication_factor: i32,
        configs: BTreeMap<String, String>,
        /// Level 3: each partition's replicas as the client gave them; empty = placed here.
        #[serde(default, skip_serializing_if = "Vec::is_empty")]
        assignment: Vec<Vec<i32>>,
    },
    DeleteTopic {
        name: String,
    },
    AddPartitions {
        name: String,
        total: i32,
        /// Level 3: the new partitions' replicas as the client gave them; empty = placed here.
        #[serde(default, skip_serializing_if = "Vec::is_empty")]
        assignment: Vec<Vec<i32>>,
    },
    /// Replaces the topic's config overrides.
    SetConfigs {
        name: String,
        configs: BTreeMap<String, String>,
    },
    /// A partition leader changes its ISR (AlterPartition); epochs guard against stale requests.
    AlterIsr {
        topic: String,
        partition: i32,
        leader: i32,
        leader_epoch: i32,
        epoch: i32,
        isr: Vec<i32>,
    },
    /// Many ISR changes from one leader in one command, as a Kafka broker's AlterPartition request
    /// carries all its pending changes. Each applies or is refused on its own, exactly like
    /// `AlterIsr`; the refused ones come back as `ISR_REFUSED` with `[[index, code], ...]`.
    /// Level 14.
    AlterIsrMany {
        leader: i32,
        items: Vec<IsrChange>,
    },
    /// Add, replace (Some) or remove (None) SCRAM credentials (AlterUserScramCredentials).
    AlterUsers {
        ops: Vec<(String, Mechanism, Option<Credential>)>,
    },
    /// CreateAcls adds exact entries; DeleteAcls sends its filters, matched here against the
    /// replicated ACLs (as Kafka's controller does), so an ACL another node added a moment ago
    /// is not missed by a node whose copy is behind.
    AlterAcls {
        add: Vec<Acl>,
        remove_matching: Vec<Filter>,
    },
    /// A node's local users/ACLs from before it joined the cluster, merged in once per node;
    /// what the cluster already has wins.
    ImportSecurity {
        node: i32,
        users: Users,
        acls: Vec<Acl>,
    },
    /// Level 1 and up (see `level`).
    /// Start (Some target replicas) or cancel (None) a reassignment (AlterPartitionReassignments).
    Reassign {
        topic: String,
        partition: i32,
        target: Option<Vec<i32>>,
        allow_rf_change: bool,
        /// Level 6: only this drain may submit the move. A null token guards a cancellation.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        drain: Option<(i32, Option<Uuid>)>,
    },
    /// ElectLeaders, and the controller's preferred-leader rebalancing.
    Elect {
        topic: String,
        partition: i32,
        election: Election,
    },
    /// Decommission: the broker's registration goes; refused while it holds any replica.
    RemoveBroker {
        node: i32,
    },
    /// A node with this id is being added (again): its heartbeats register it.
    AdmitBroker {
        node: i32,
    },
    /// Raise the finalized metadata level (only proposed once every node supports it).
    SetVersion {
        level: u32,
    },
    /// Replaces broker `broker`'s (-1: every broker's) dynamic configs.
    SetBrokerConfigs {
        broker: i32,
        configs: BTreeMap<String, String>,
    },
    SetDrain {
        node: i32,
        drain: Option<Drain>,
    },
    Maintenance {
        node: i32,
        on: bool,
    },
    /// Level 7: brokers lost for good (`vayu cluster recover`). Every partition with a replica
    /// on them gets live replicas instead; one that kept no ISR member elects a surviving replica
    /// (unclean), one that kept no replica at all starts empty. Then the brokers are removed.
    Recover {
        dead: Vec<i32>,
    },
    /// Level 2: set or remove client quotas (AlterClientQuotas).
    AlterQuotas {
        ops: Vec<crate::quota::Op>,
    },
    /// Level 9: create, renew, expire or remove delegation tokens.
    AlterTokens {
        change: crate::auth::token::Change,
    },
    /// Level 9: `node`'s logs of these partitions are on a failed or missing data dir
    /// (`offline`), or back (`online`). Kafka's broker heartbeat with OfflineLogDirs
    /// (ReplicationControlManager.handleDirectoriesOffline): out of the ISR (unless the last
    /// member) and leadership moves; back, it is a follower that rejoins once caught up.
    ReplicaDirs {
        node: i32,
        offline: Vec<(String, i32)>,
        online: Vec<(String, i32)>,
    },
    /// Level 9: the node restarted without a clean shutdown (ReplicationControlManager
    /// handleBrokerShutdown with isCleanShutdown=false): out of every ISR and ELR, as logs
    /// acknowledged before fsync may have lost their tail.
    UncleanShutdown {
        node: i32,
    },
    /// Level 11: the leader changes a partition's remote segments (RemoteLogMetadataManager
    /// add/updateRemoteLogSegmentMetadata); refused unless `leader` leads in `leader_epoch`, and
    /// unless the segment is in the state `op` expects.
    RemoteLog {
        topic: String,
        id: Uuid,
        partition: i32,
        leader: i32,
        leader_epoch: i32,
        op: RemoteOp,
    },
    /// Level 12: a change to the S3 topics' index (data/s3.rs): a broker's upload committed,
    /// small entries merged, retention, orphan sweeps and deleted objects.
    S3 {
        op: S3Op,
    },
}

impl Cmd {
    /// The metadata level a command needs: older binaries can't read newer commands, so a
    /// command above the finalized level never enters the log.
    pub fn level(&self) -> u32 {
        match self {
            Cmd::Recover { .. } => RECOVER_LEVEL,
            Cmd::S3 { .. } => LEVEL_12,
            Cmd::AlterIsrMany { .. } => LEVEL_14,
            Cmd::CreateTopic { configs, .. } | Cmd::SetConfigs { configs, .. }
                if configs.keys().any(|k| LEVEL_12_CONFIGS.contains(&k.as_str())) =>
            {
                LEVEL_12
            }
            Cmd::RemoteLog { .. } => LEVEL_11,
            Cmd::CreateTopic { configs, .. } | Cmd::SetConfigs { configs, .. }
                if configs.keys().any(|k| LEVEL_11_CONFIGS.contains(&k.as_str())) =>
            {
                LEVEL_11
            }
            Cmd::CreateTopic { configs, .. } | Cmd::SetConfigs { configs, .. }
                if configs.keys().any(|k| LEVEL_8_CONFIGS.contains(&k.as_str())) =>
            {
                LEVEL_8
            }
            Cmd::AlterQuotas { ops } if new_quota_key(ops).is_some() => LEVEL_9,
            Cmd::AlterTokens { .. } | Cmd::ReplicaDirs { .. } | Cmd::UncleanShutdown { .. } => LEVEL_9,
            Cmd::Reassign { drain: Some(_), .. } | Cmd::SetDrain { .. } | Cmd::Maintenance { .. } => OPERATIONS_LEVEL,
            Cmd::Reassign { .. }
            | Cmd::Elect { .. }
            | Cmd::RemoveBroker { .. }
            | Cmd::AdmitBroker { .. }
            | Cmd::SetBrokerConfigs { .. } => 1,
            Cmd::AlterQuotas { .. } => 2,
            Cmd::CreateTopic { assignment, .. } | Cmd::AddPartitions { assignment, .. } if !assignment.is_empty() => 3,
            // Proposed only once every node supports `level`.
            Cmd::SetVersion { .. } => 0,
            _ => 0,
        }
    }
}

/// A quota key set by `ops` that needs level 9.
fn new_quota_key(ops: &[crate::quota::Op]) -> Option<&str> {
    ops.iter().find(|(_, k, v)| v.is_some() && crate::quota::NEW_KEYS.contains(&k.as_str())).map(|(_, k, _)| k.as_str())
}

/// Ok, or a Kafka error code and message.
pub type Reply = Result<(), (i16, String)>;

fn err(code: i16, msg: impl Into<String>) -> Reply {
    Err((code, msg.into()))
}

impl Meta {
    /// A single node's view: itself, the only broker.
    pub fn single(node: i32) -> Meta {
        let mut m = Meta::default();
        m.brokers.insert(node, Broker { host: String::new(), port: 0, fenced: false });
        m
    }

    /// No broker has ever registered and no level is set: a cluster that has just formed.
    pub fn is_new(&self) -> bool {
        self.version == 0 && self.brokers.is_empty() && self.removed.is_empty()
    }

    /// Every node serves rpc::FETCH_MANY (`cluster::Fetcher`).
    pub(super) fn fetch_many(&self) -> bool {
        self.version >= LEVEL_14
    }

    pub(super) fn leases_enabled(&self) -> bool {
        self.version >= LEASE_LEVEL
    }

    /// Every node routes groups and transactional ids by partition (all run level 5+): a
    /// coordinator topic created now gets `COORDINATOR_PARTITIONS`. Before, a 0.3 node would send
    /// every group to partition 0.
    pub fn partitioned_coordinators(&self) -> bool {
        self.version >= PARTITIONED_LEVEL
    }

    /// Unfenced brokers, by id.
    pub fn live(&self) -> Vec<i32> {
        self.brokers.iter().filter(|(_, b)| !b.fenced).map(|(id, _)| *id).collect()
    }

    /// The broker Metadata names as the leader of partition `p` of the S3 topic `name`: any
    /// broker serves it, so a live one that is not being removed, spread by partition, in `rack`
    /// when one is there. With no rack, also the broker that runs the partition's upkeep.
    pub fn s3_broker(&self, name: &str, p: i32, rack: Option<&str>) -> i32 {
        let live: Vec<i32> = self.eligible().into_iter().filter(|b| !self.drains.contains_key(b)).collect();
        let near: Vec<i32> = live.iter().copied().filter(|b| rack.is_some() && self.rack(*b) == rack).collect();
        let pool = if near.is_empty() { live } else { near };
        let at = (crc32c::crc32c(name.as_bytes()) as usize).wrapping_add(p as usize);
        pool.get(at % pool.len().max(1)).copied().unwrap_or(NO_LEADER)
    }

    /// What Metadata and DescribeTopicPartitions show for partition `p` of `name` if it is in an
    /// S3 topic: a leader (`s3_broker`) and every live broker as replica and in the ISR, so
    /// clients may be sent to any of them (KIP-392 preferred read replica). Leader epoch 0.
    pub fn s3_view(&self, name: &str, p: i32, rack: Option<&str>) -> Option<(i32, Vec<i32>)> {
        let t = self.topics.get(name).filter(|t| crate::data::s3_topic(&t.configs))?;
        (p >= 0 && (p as usize) < t.parts.len()).then(|| (self.s3_broker(name, p, rack), self.live()))
    }

    /// Placement and election candidates. A maintenance follower is still live for ISR updates.
    pub fn eligible(&self) -> Vec<i32> {
        self.live().into_iter().filter(|id| Some(*id) != self.maintenance).collect()
    }

    fn check_maintenance(&self, node: i32) -> Reply {
        if let Some(other) = self.maintenance
            && other != node
        {
            return err(INVALID_REQUEST, format!("node {other} is already in maintenance"));
        }
        if self.drains.contains_key(&node) {
            return err(INVALID_REQUEST, format!("cancel removal of broker {node} first"));
        }
        if self.brokers.get(&node).is_none_or(|b| b.fenced) {
            return err(INVALID_REQUEST, format!("broker {node} is unknown or fenced"));
        }
        for (name, topic) in &self.topics {
            for (i, p) in topic.parts.iter().enumerate() {
                if !p.replicas.contains(&node) {
                    continue;
                }
                if p.reassigning() && (p.removing.contains(&node) || p.adding.contains(&node)) {
                    return err(INVALID_REQUEST, format!("{name}-{i} is moving to or from broker {node}"));
                }
                if !p.isr.iter().any(|r| *r != node && self.brokers.get(r).is_some_and(|b| !b.fenced)) {
                    return err(
                        ELIGIBLE_LEADERS_NOT_AVAILABLE,
                        format!("{name}-{i} has no other eligible leader in its ISR"),
                    );
                }
            }
        }
        Ok(())
    }

    /// Live leaders that must resign before this command. Run the same settlement
    /// rules as apply, including immediate completion, cancellation and the final ISR join.
    /// Ordinary ISR shrink must retain the leader. Fence has its own session barrier.
    /// BrokerUp can only fill vacancies, and RemoveBroker requires an empty assignment.
    pub(super) fn retiring(&self, cmd: &Cmd) -> BTreeSet<i32> {
        if !self.leases_enabled() {
            return BTreeSet::new();
        }
        let (name, index) = match cmd {
            Cmd::Maintenance { node, on: true } => {
                return if self.check_maintenance(*node).is_ok()
                    && self.topics.values().any(|t| t.parts.iter().any(|p| p.leader == *node))
                {
                    BTreeSet::from([*node])
                } else {
                    BTreeSet::new()
                };
            }
            Cmd::UncleanShutdown { node } => {
                return match self.topics.values().any(|t| t.parts.iter().any(|p| p.leader == *node)) {
                    true => BTreeSet::from([*node]),
                    false => BTreeSet::new(),
                };
            }
            Cmd::DeleteTopic { name } => {
                return self
                    .topics
                    .get(name)
                    .into_iter()
                    .flat_map(|t| &t.parts)
                    .map(|p| p.leader)
                    .filter(|l| *l != NO_LEADER)
                    .collect();
            }
            Cmd::AlterIsrMany { leader, items } => {
                return items.iter().flat_map(|c| self.retiring(&c.cmd(*leader))).collect();
            }
            Cmd::Elect { topic, partition, .. }
            | Cmd::Reassign { topic, partition, .. }
            | Cmd::AlterIsr { topic, partition, .. } => (topic, *partition as usize),
            _ => return BTreeSet::new(),
        };
        let Some(p) = self.topics.get(name).and_then(|t| t.parts.get(index)) else {
            return BTreeSet::new();
        };
        if p.leader == NO_LEADER || (matches!(cmd, Cmd::AlterIsr { .. }) && !p.reassigning()) {
            return BTreeSet::new();
        }
        let mut next = self.clone();
        if next.apply(cmd).is_ok() && next.topics[name].parts[index].leader != p.leader {
            return BTreeSet::from([p.leader]);
        }
        BTreeSet::new()
    }

    pub fn apply(&mut self, cmd: &Cmd) -> Reply {
        if cmd.level() > self.version {
            return Err(self.level_error(cmd));
        }
        match cmd {
            Cmd::SetDrain { node, drain } => {
                if let Some(d) = drain {
                    if self.maintenance == Some(*node) {
                        return err(INVALID_REQUEST, format!("broker {node} is in maintenance"));
                    }
                    self.drains.insert(*node, d.clone());
                } else {
                    self.drains.remove(node);
                    // The controller verified this is still a voter. Removal may have
                    // stopped between RemoveBroker and the membership change.
                    self.removed.remove(node);
                }
                Ok(())
            }
            Cmd::Maintenance { node, on } => {
                if *on {
                    self.check_maintenance(*node)?;
                    self.maintenance = Some(*node);
                } else if !self.brokers.contains_key(node) {
                    return err(INVALID_REQUEST, format!("unknown broker {node}"));
                } else if self.maintenance == Some(*node) {
                    self.maintenance = None;
                }
                // As in PartitionChangeBuilder, keep valid leaders and the full ISR.
                self.settle_all(|_| {}, None);
                Ok(())
            }
            Cmd::BrokerUp { node, host, port } => {
                if self.removed.contains(node) {
                    return err(INVALID_REQUEST, format!("broker {node} was removed from the cluster"));
                }
                self.brokers.insert(*node, Broker { host: host.clone(), port: *port, fenced: false });
                // Leaderless partitions whose last ISR member is back get it as leader.
                self.settle_all(|_| {}, None);
                Ok(())
            }
            Cmd::ReplicaDirs { node, offline, online } => {
                let live: BTreeSet<i32> = self.eligible().into_iter().collect();
                for ((topic, i), down) in offline.iter().map(|x| (x, true)).chain(online.iter().map(|x| (x, false))) {
                    let min_isr = self.min_isr(topic);
                    let Ok(p) = Self::part_mut(&mut self.topics, topic, *i) else { continue };
                    if !p.replicas.contains(node) || p.offline.contains(node) == down {
                        continue;
                    }
                    let before = p.clone();
                    if down {
                        p.offline.push(*node);
                        if p.isr.len() > 1 {
                            p.isr.retain(|r| r != node);
                        }
                    } else {
                        p.offline.retain(|r| r != node);
                    }
                    settle(p, &before, &live, Election::Online, min_isr, None);
                    self.isr_changes.record(&before, p);
                }
                Ok(())
            }
            Cmd::Fence { node } => {
                let Some(b) = self.brokers.get_mut(node) else { return Ok(()) };
                b.fenced = true;
                // Out of every ISR (below level 9 unless the last member), and leaderships move.
                let elr = self.elr_enabled();
                self.settle_all(
                    |p| {
                        if p.isr.len() > 1 || elr {
                            p.isr.retain(|r| r != node);
                        }
                    },
                    None,
                );
                Ok(())
            }
            Cmd::UncleanShutdown { node } => {
                // Kafka's handleBrokerShutdown(isCleanShutdown=false) assumes a crash may have lost
                // acked records (Kafka never fsyncs per write). Here a topic fsyncs before every
                // ack by default, so a crashed replica still holds all it acked and stays eligible;
                // taking it out anyway left every partition without a leader once the whole
                // cluster crashed, and an empty ISR could then elect a replica missing the tail.
                let fsynced = self.version >= LEVEL_15;
                self.settle_where(|t| !fsynced || acks_before_fsync(t), |p| p.isr.retain(|r| r != node), Some(*node));
                Ok(())
            }
            Cmd::CreateTopic { name, id, partitions, replication_factor, configs, assignment } => {
                if self.topics.contains_key(name) {
                    return err(TOPIC_ALREADY_EXISTS, format!("Topic '{name}' already exists."));
                }
                if assignment.is_empty() && *partitions < 1 {
                    return err(INVALID_PARTITIONS, "Number of partitions was set to an invalid non-positive value.");
                }
                let mut configs = configs.clone();
                if name == crate::schedule::TOPIC {
                    configs.entry("retention.ms".into()).or_insert_with(|| "-1".into());
                }
                check_schedule_configs(name, &configs)?;
                let parts = match assignment.is_empty() {
                    // S3 topics have no replicas: any broker serves them (data/s3.rs).
                    _ if crate::data::s3_topic(&configs) => {
                        std::sync::Arc::make_mut(&mut self.s3).grow(*id, *partitions as usize);
                        vec![s3_part(); *partitions as usize]
                    }
                    true => self.place(name, 0, *partitions, *replication_factor)?,
                    false => self.assign(0, assignment, None)?,
                };
                self.topics.insert(name.clone(), Topic { id: *id, configs, parts });
                Ok(())
            }
            Cmd::DeleteTopic { name } => {
                if crate::schedule::internal_topic(name) {
                    return err(POLICY_VIOLATION, format!("Cannot delete scheduler topic {name}"));
                }
                let Some(t) = self.topics.remove(name) else {
                    return err(UNKNOWN_TOPIC_OR_PARTITION, format!("unknown topic {name}"));
                };
                self.deleted.insert(t.id);
                if self.s3.logs.contains_key(&t.id) {
                    std::sync::Arc::make_mut(&mut self.s3).drop_topic(t.id);
                }
                Ok(())
            }
            Cmd::AddPartitions { name, total, assignment } => {
                let Some(t) = self.topics.get(name) else {
                    return err(UNKNOWN_TOPIC_OR_PARTITION, format!("unknown topic {name}"));
                };
                let have = t.parts.len() as i32;
                if *total <= have {
                    return err(INVALID_PARTITIONS, not_an_increase(name, have, *total));
                }
                if crate::data::s3_topic(&t.configs) {
                    let id = t.id;
                    std::sync::Arc::make_mut(&mut self.s3).grow(id, *total as usize);
                    let t = self.topics.get_mut(name).expect("invariant: looked up above");
                    t.parts.resize(*total as usize, s3_part());
                    return Ok(());
                }
                // The original replica count while partition 0 is being moved (Kafka: replicas.length).
                let rf = t.parts[0].original().len() as i32;
                let new = match assignment.is_empty() {
                    true => self.place(name, have, total - have, rf)?,
                    false => self.assign(have, assignment, Some(rf as usize))?,
                };
                self.topics.get_mut(name).expect("invariant: looked up above").parts.extend(new);
                Ok(())
            }
            Cmd::SetConfigs { name, configs } => match self.topics.get_mut(name) {
                Some(t) => {
                    check_schedule_configs(name, configs)?;
                    // ConfigurationControlManager.createClearElrRecordsAsNeeded: a new
                    // min.insync.replicas clears the topic's ELRs (removeTopicElrs).
                    if self.version >= LEVEL_9 && t.configs.get(MIN_ISR) != configs.get(MIN_ISR) {
                        for p in t.parts.iter_mut().filter(|p| !p.elr.is_empty() || !p.last_known_elr.is_empty()) {
                            p.elr.clear();
                            p.last_known_elr.clear();
                            p.epoch += 1;
                        }
                    }
                    t.configs = configs.clone();
                    Ok(())
                }
                None => err(UNKNOWN_TOPIC_OR_PARTITION, format!("unknown topic {name}")),
            },
            Cmd::RemoteLog { topic, id, partition, leader, leader_epoch, op } => {
                let Some(p) = self
                    .topics
                    .get_mut(topic)
                    .filter(|t| t.id == *id)
                    .and_then(|t| t.parts.get_mut(usize::try_from(*partition).ok()?))
                else {
                    return err(UNKNOWN_TOPIC_OR_PARTITION, format!("unknown partition {topic}-{partition}"));
                };
                if p.leader != *leader {
                    return err(NOT_LEADER_OR_FOLLOWER, format!("{leader} is not the leader of {topic}-{partition}"));
                }
                if p.leader_epoch != *leader_epoch {
                    return err(FENCED_LEADER_EPOCH, format!("leader epoch {leader_epoch} is not {}", p.leader_epoch));
                }
                p.remote.apply(op).map_err(|e| (INVALID_REQUEST, e))
            }
            Cmd::S3 { op } => std::sync::Arc::make_mut(&mut self.s3).apply(op),
            Cmd::AlterIsr { topic, partition, leader, leader_epoch, epoch, isr } => {
                let min_isr = self.min_isr(topic);
                let fenced: BTreeSet<i32> = self.brokers.iter().filter(|(_, b)| b.fenced).map(|(id, _)| *id).collect();
                let live: BTreeSet<i32> = self.eligible().into_iter().collect();
                let Some(p) = self.topics.get_mut(topic).and_then(|t| t.parts.get_mut(*partition as usize)) else {
                    return err(UNKNOWN_TOPIC_OR_PARTITION, format!("unknown partition {topic}-{partition}"));
                };
                if p.leader != *leader {
                    return err(NOT_LEADER_OR_FOLLOWER, format!("{leader} is not the leader"));
                }
                if p.leader_epoch != *leader_epoch {
                    return err(FENCED_LEADER_EPOCH, format!("leader epoch {leader_epoch} is not {}", p.leader_epoch));
                }
                if p.epoch != *epoch {
                    return err(INVALID_UPDATE_VERSION, format!("partition epoch {epoch} is not {}", p.epoch));
                }
                if !isr.contains(leader) || isr.iter().any(|r| !p.replicas.contains(r)) {
                    return err(INVALID_REQUEST, format!("ISR {isr:?} must hold the leader and only replicas"));
                }
                if let Some(r) = isr.iter().find(|r| !p.isr.contains(r) && fenced.contains(r)) {
                    return err(INELIGIBLE_REPLICA, format!("broker {r} is fenced"));
                }
                if let Some(r) = isr.iter().find(|r| !p.isr.contains(r) && p.offline.contains(r)) {
                    return err(INELIGIBLE_REPLICA, format!("broker {r}'s log is on an offline data dir"));
                }
                let before = p.clone();
                p.isr = isr.clone();
                // A reassignment completes once its new replicas joined the ISR.
                settle(p, &before, &live, Election::Online, min_isr, None);
                self.isr_changes.record(&before, p);
                Ok(())
            }
            Cmd::AlterIsrMany { leader, items } => {
                let refused: Vec<(usize, i16)> = items
                    .iter()
                    .enumerate()
                    .filter_map(|(i, c)| self.apply(&c.cmd(*leader)).err().map(|(code, _)| (i, code)))
                    .collect();
                if refused.is_empty() {
                    Ok(())
                } else {
                    Err((ISR_REFUSED, serde_json::to_string(&refused).expect("invariant: serializes")))
                }
            }
            Cmd::AlterUsers { ops } => {
                for (name, m, cred) in ops {
                    let creds = self.users.entry(name.clone()).or_default();
                    match cred {
                        Some(c) => creds.insert(*m, c.clone()),
                        None => creds.remove(m),
                    };
                }
                self.users.retain(|_, c| !c.is_empty());
                Ok(())
            }
            Cmd::AlterAcls { add, remove_matching } => {
                self.acls.retain(|a| !remove_matching.iter().any(|f| f.matches(a)));
                for a in add {
                    if !self.acls.contains(a) {
                        self.acls.push(a.clone());
                    }
                }
                Ok(())
            }
            Cmd::ImportSecurity { node, users, acls } => {
                if self.imported.insert(*node) {
                    for (name, creds) in users {
                        let have = self.users.entry(name.clone()).or_default();
                        for (m, c) in creds {
                            have.entry(*m).or_insert_with(|| c.clone());
                        }
                    }
                    self.users.retain(|_, c| !c.is_empty());
                    for a in acls {
                        if !self.acls.contains(a) {
                            self.acls.push(a.clone());
                        }
                    }
                }
                Ok(())
            }
            Cmd::Reassign { topic, partition, target, allow_rf_change, drain } => {
                let min_isr = self.min_isr(topic);
                let registered: BTreeSet<i32> = self.brokers.keys().copied().collect();
                let live: BTreeSet<i32> = self.eligible().into_iter().collect();
                let p = Self::part_mut(&mut self.topics, topic, *partition)?;
                if let Some((id, token)) = drain {
                    if self.drains.get(id).map(|d| d.token) != *token || target.is_some() != token.is_some() {
                        return err(INVALID_REQUEST, format!("drain of node {id} cancelled or superseded"));
                    }
                    if target.is_none() && !p.removing.contains(id) {
                        return err(NO_REASSIGNMENT_IN_PROGRESS, format!("no longer moving off node {id}"));
                    }
                    if let Some(to) = target
                        && (p.reassigning()
                            || !p.replicas.contains(id)
                            || to.contains(id)
                            || to.len() != p.replicas.len()
                            || p.replicas.iter().zip(to).any(|(old, new)| old != id && old != new))
                    {
                        return err(INVALID_REQUEST, "partition changed during drain");
                    }
                }
                let mut n = p.clone();
                if let (Some(node), Some(target)) = (self.maintenance, target)
                    && (target.contains(&node) != p.replicas.contains(&node) || target == &[node])
                {
                    return err(
                        INVALID_REPLICA_ASSIGNMENT,
                        format!("cannot move a replica to or from broker {node} in maintenance"),
                    );
                }
                match target {
                    None => revert(&mut n)?,
                    Some(t) => reassign(&mut n, t, *allow_rf_change, &registered)?,
                }
                settle(&mut n, p, &live, Election::Online, min_isr, None);
                self.isr_changes.record(p, &n);
                *p = n;
                Ok(())
            }
            Cmd::Elect { topic, partition, election } => {
                let min_isr = self.min_isr(topic);
                let live: BTreeSet<i32> = self.eligible().into_iter().collect();
                let p = Self::part_mut(&mut self.topics, topic, *partition)?;
                // ReplicationControlManager.electLeader
                let needed = match election {
                    Election::Preferred => p.leader != p.replicas[0],
                    _ => p.leader == NO_LEADER,
                };
                if !needed {
                    return err(ELECTION_NOT_NEEDED, "Leader election not needed for topic partition.");
                }
                let mut n = p.clone();
                settle(&mut n, p, &live, *election, min_isr, None);
                if n.leader == p.leader {
                    return match election {
                        Election::Preferred => err(
                            PREFERRED_LEADER_NOT_AVAILABLE,
                            format!(
                                "Failed to elect leader for partition {topic}-{partition} under strategy PreferredReplicaPartitionLeaderElectionStrategy"
                            ),
                        ),
                        _ => err(
                            ELIGIBLE_LEADERS_NOT_AVAILABLE,
                            format!("Failed to elect leader for partition {topic}-{partition}: no live replica"),
                        ),
                    };
                }
                self.isr_changes.record(p, &n);
                *p = n;
                Ok(())
            }
            Cmd::RemoveBroker { node } => {
                let holding: Vec<String> = self
                    .topics
                    .iter()
                    .flat_map(|(t, topic)| {
                        topic
                            .parts
                            .iter()
                            .enumerate()
                            .filter(|(_, p)| p.replicas.contains(node))
                            .map(move |(i, _)| format!("{t}-{i}"))
                    })
                    .take(5)
                    .collect();
                if !holding.is_empty() {
                    return err(
                        INVALID_REQUEST,
                        format!("broker {node} still holds replicas (of {}); move them away first", holding.join(", ")),
                    );
                }
                if self.maintenance == Some(*node) {
                    self.maintenance = None;
                }
                self.drains.remove(node);
                self.brokers.remove(node);
                self.broker_configs.remove(node);
                self.removed.insert(*node);
                Ok(())
            }
            Cmd::AdmitBroker { node } => {
                self.removed.remove(node);
                Ok(())
            }
            Cmd::Recover { dead } => self.recover(dead),
            Cmd::SetVersion { level } => {
                if *level < self.version {
                    return err(
                        UNSUPPORTED_VERSION,
                        format!("metadata level {} can't go down to {level}", self.version),
                    );
                }
                if *level > self.version {
                    tracing::info!("cluster: metadata level {} -> {level}", self.version);
                }
                if !self.leases_enabled() && *level >= LEASE_LEVEL {
                    tracing::info!("cluster: leader leases enabled at metadata level {level}");
                }
                self.version = *level;
                Ok(())
            }
            Cmd::SetBrokerConfigs { broker, configs } => {
                if configs.is_empty() {
                    self.broker_configs.remove(broker);
                } else {
                    self.broker_configs.insert(*broker, configs.clone());
                }
                Ok(())
            }
            Cmd::AlterQuotas { ops } => {
                crate::quota::apply(&mut self.quotas, ops);
                Ok(())
            }
            Cmd::AlterTokens { change } => {
                crate::auth::token::apply(&mut self.tokens, change);
                Ok(())
            }
        }
    }

    /// `Cmd::Recover`. Deterministic, as every node applies it: replacements are the eligible
    /// brokers holding the fewest replicas (ties by id), counted as they are handed out.
    fn recover(&mut self, dead: &[i32]) -> Reply {
        if dead.is_empty() {
            return err(INVALID_REQUEST, "no broker given");
        }
        let known = |d: &i32| {
            self.brokers.contains_key(d) || self.topics.values().flat_map(|t| &t.parts).any(|p| p.replicas.contains(d))
        };
        if let Some(d) = dead.iter().find(|d| !known(d)) {
            return err(INVALID_REQUEST, format!("broker {d} is neither registered nor holds a replica"));
        }
        if let Some(d) = dead.iter().find(|d| self.brokers.get(d).is_some_and(|b| !b.fenced)) {
            return err(INVALID_REQUEST, format!("broker {d} is not fenced: it is alive or was seen recently"));
        }
        let eligible: Vec<i32> = self.eligible().into_iter().filter(|b| !dead.contains(b)).collect();
        let live: BTreeSet<i32> = eligible.iter().copied().collect();
        let mut load: BTreeMap<i32, usize> = eligible.iter().map(|b| (*b, 0)).collect();
        for p in self.topics.values().flat_map(|t| &t.parts) {
            for r in &p.replicas {
                if let Some(n) = load.get_mut(r) {
                    *n += 1;
                }
            }
        }
        let elr = self.elr_enabled();
        for t in self.topics.values_mut() {
            let min_isr = min_isr(t, elr);
            for p in &mut t.parts {
                if !p.replicas.iter().any(|r| dead.contains(r)) {
                    continue;
                }
                let before = p.clone();
                // A move in progress ends here: keep the target's replication factor, preferring
                // replicas that are in sync over ones still being added.
                let rf = p.target().len();
                let mut keep: Vec<i32> = p.replicas.iter().copied().filter(|r| !dead.contains(r)).collect();
                while keep.len() > rf {
                    let drop = keep.iter().rposition(|r| !p.isr.contains(r)).unwrap_or(keep.len() - 1);
                    keep.remove(drop);
                }
                let survivors = keep.clone();
                while keep.len() < rf {
                    let Some((&to, _)) = load.iter().filter(|(b, _)| !keep.contains(b)).min_by_key(|(b, n)| (**n, **b))
                    else {
                        break; // fewer live brokers than the replication factor: run under-replicated
                    };
                    *load.get_mut(&to).expect("invariant: picked from load") += 1;
                    keep.push(to);
                }
                if keep.is_empty() {
                    return err(INVALID_REQUEST, "no live broker left to hold replicas");
                }
                p.adding.clear();
                p.removing.clear();
                p.isr.retain(|r| keep.contains(r));
                p.elr.retain(|r| keep.contains(r));
                p.last_known_elr.retain(|r| keep.contains(r));
                // With an eligible leader replica left, it leads (once back) instead.
                if p.isr.is_empty() && p.elr.is_empty() {
                    // Unclean: a surviving replica that is alive, else one that is only down (it leads
                    // once it returns), else (none survived) a new, empty one.
                    let r = survivors.iter().find(|r| live.contains(r)).or(survivors.first()).unwrap_or(&keep[0]);
                    p.isr = vec![*r];
                }
                p.replicas = keep;
                if !p.replicas.contains(&p.leader) {
                    p.leader = NO_LEADER;
                }
                settle(p, &before, &live, Election::Online, min_isr, None);
                self.isr_changes.record(&before, p);
            }
        }
        for d in dead {
            if self.maintenance == Some(*d) {
                self.maintenance = None;
            }
            self.drains.remove(d);
            self.brokers.remove(d);
            self.broker_configs.remove(d);
            self.removed.insert(*d);
        }
        Ok(())
    }

    fn part_mut<'a>(
        topics: &'a mut BTreeMap<String, Topic>,
        topic: &str,
        partition: i32,
    ) -> Result<&'a mut Part, (i16, String)> {
        let p = topics
            .get_mut(topic)
            .and_then(|t| t.parts.get_mut(usize::try_from(partition).ok()?))
            .ok_or_else(|| (UNKNOWN_TOPIC_OR_PARTITION, format!("Unable to find partition {topic}:{partition}.")))?;
        if p.replicas.is_empty() {
            return Err((INVALID_REQUEST, format!("{topic}-{partition} is in an S3 topic, which has no replicas")));
        }
        Ok(p)
    }

    /// Runs `change` on every partition, then settles each one that `change` or the brokers'
    /// state (fencing) affects. `unclean`: a broker back from an unclean shutdown.
    fn settle_all(&mut self, change: impl Fn(&mut Part), unclean: Option<i32>) {
        self.settle_where(|_| true, change, unclean)
    }

    /// `settle_all` for the topics `which` picks.
    fn settle_where(&mut self, which: impl Fn(&Topic) -> bool, change: impl Fn(&mut Part), unclean: Option<i32>) {
        let live: BTreeSet<i32> = self.eligible().into_iter().collect();
        let elr = self.elr_enabled();
        for t in self.topics.values_mut().filter(|t| which(t)) {
            let min_isr = min_isr(t, elr);
            for p in &mut t.parts {
                let before = p.clone();
                change(p);
                settle(p, &before, &live, Election::Online, min_isr, unclean);
                self.isr_changes.record(&before, p);
            }
        }
    }

    /// Streams groups are served (Kafka: streams.version >= 1).
    pub fn streams_groups(&self) -> bool {
        self.version >= STREAMS_LEVEL
    }

    /// Eligible leader replicas are on (Kafka: eligible.leader.replicas.version >= 1).
    pub fn elr_enabled(&self) -> bool {
        self.version >= LEVEL_9
    }

    fn min_isr(&self, topic: &str) -> Option<usize> {
        self.topics.get(topic).and_then(|t| min_isr(t, self.elr_enabled()))
    }

    /// A dynamic broker config of `node`: its own, else the cluster default (Kafka's
    /// DynamicBrokerConfig precedence).
    pub fn broker_config(&self, node: i32, key: &str) -> Option<&str> {
        [node, -1].iter().find_map(|b| self.broker_configs.get(b)?.get(key)).map(String::as_str)
    }

    /// Why `cmd` is refused at the current level.
    pub fn level_error(&self, cmd: &Cmd) -> (i16, String) {
        if let Cmd::CreateTopic { configs, .. } | Cmd::SetConfigs { configs, .. } = cmd
            && let Err(e) = self.check_topic_configs(configs.keys())
        {
            return e;
        }
        if let Cmd::AlterQuotas { ops } = cmd
            && let Err(e) = self.check_quota_ops(ops)
        {
            return e;
        }
        let msg = format!(
            "this needs metadata level {} but the cluster is at {}: finish upgrading every node first",
            cmd.level(),
            self.version
        );
        (UNSUPPORTED_VERSION, msg)
    }

    /// Delegation tokens can be stored (level 9: 0.6 nodes can't read them).
    pub fn tokens_allowed(&self) -> bool {
        self.version >= LEVEL_9
    }

    /// Quota keys the finalized level allows (INVALID_REQUEST otherwise, as AlterClientQuotas
    /// answers an unknown key), checked before validate_only answers as well as on propose.
    pub fn check_quota_ops(&self, ops: &[crate::quota::Op]) -> Reply {
        match new_quota_key(ops) {
            Some(k) if self.version < LEVEL_9 => err(
                INVALID_REQUEST,
                format!(
                    "{k} needs every node on 0.7; finalize the upgrade first (metadata level {LEVEL_9}, the cluster is at {})",
                    self.version
                ),
            ),
            _ => Ok(()),
        }
    }

    /// Topic configs the finalized level allows (INVALID_CONFIG otherwise), checked before
    /// validate_only answers as well as on propose.
    pub fn check_topic_configs<'a>(&self, names: impl IntoIterator<Item = &'a String>) -> Reply {
        let names: Vec<&String> = names.into_iter().collect();
        if let Some(k) = names.iter().find(|k| LEVEL_12_CONFIGS.contains(&k.as_str()))
            && self.version < LEVEL_12
        {
            return err(
                INVALID_CONFIG,
                format!(
                    "{k} needs every node on a release with S3 topics; finalize the upgrade first (metadata level {LEVEL_12}, the cluster is at {})",
                    self.version
                ),
            );
        }
        if let Some(k) = names.iter().find(|k| LEVEL_11_CONFIGS.contains(&k.as_str()))
            && self.version < LEVEL_11
        {
            return err(
                INVALID_CONFIG,
                format!(
                    "{k} needs every node on a release with tiered storage; finalize the upgrade first (metadata level {LEVEL_11}, the cluster is at {})",
                    self.version
                ),
            );
        }
        match names.into_iter().find(|k| LEVEL_8_CONFIGS.contains(&k.as_str())) {
            Some(k) if self.version < LEVEL_8 => err(
                INVALID_CONFIG,
                format!(
                    "{k} needs every node on 0.6; finalize the upgrade first (metadata level {LEVEL_8}, the cluster is at {})",
                    self.version
                ),
            ),
            _ => Ok(()),
        }
    }

    /// Every live broker's endpoint for clients of listener `name`, as Kafka's
    /// MetadataCache.getAliveBrokerNodes(listenerName). A broker that recorded its endpoints
    /// (`ADVERTISED_LISTENERS`) but has none named `name` is left out; one that recorded none (an
    /// older release) gives its registered endpoint, for every listener.
    pub fn endpoints(&self, name: &str) -> Vec<(i32, String, i32)> {
        self.brokers
            .iter()
            .filter(|(_, b)| !b.fenced)
            .filter_map(|(id, b)| {
                let recorded = self.broker_configs.get(id).and_then(|c| c.get(ADVERTISED_LISTENERS));
                // Trusted only if it holds the registered endpoint: a node restarted on an older
                // release registers again but leaves the record as it was.
                let eps = recorded
                    .and_then(|r| crate::server::parse_endpoints(r))
                    .filter(|eps| eps.iter().any(|(_, h, p)| *h == b.host && *p == b.port));
                match eps {
                    Some(eps) => eps.into_iter().find(|(n, ..)| n == name).map(|(_, h, p)| (*id, h, p)),
                    None => Some((*id, b.host.clone(), b.port)),
                }
            })
            .collect()
    }

    /// A broker's rack, once placement may use it (level 5: every node places the same way).
    pub fn rack(&self, node: i32) -> Option<&str> {
        if self.version < RACK_LEVEL {
            return None;
        }
        self.broker_configs.get(&node)?.get(RACK).map(String::as_str)
    }

    /// The live brokers in placement order: racks interleaved (rack-1's first broker, rack-2's
    /// first, ..., rack-1's second, ...; racks by name, brokers by id, no rack counting as one
    /// more rack). Without racks: the live brokers by id.
    fn placement_order(&self) -> Vec<i32> {
        let mut racks: BTreeMap<Option<&str>, Vec<i32>> = BTreeMap::new();
        for b in self.eligible() {
            racks.entry(self.rack(b)).or_default().push(b);
        }
        let mut lists: Vec<std::collections::VecDeque<i32>> = racks.into_values().map(Into::into).collect();
        let mut out = vec![];
        while lists.iter().any(|l| !l.is_empty()) {
            out.extend(lists.iter_mut().filter_map(|l| l.pop_front()));
        }
        out
    }

    /// `count` new partitions numbered from `first`, replicas striped over the live brokers: the
    /// leaders (first replica) rotate so each broker leads its share. Starts at a point derived
    /// from the topic name so topics don't all put partition 0 on the same broker. With racks
    /// (Kafka's StripedReplicaPlacer guarantee, made deterministic: every node applies this),
    /// each further replica is the next broker in placement order whose rack this partition
    /// doesn't use yet, so a partition spans min(rf, racks) racks; once every rack is used it
    /// starts over. Without racks that is simply the next broker, as before.
    fn place(&self, name: &str, first: i32, count: i32, rf: i32) -> Result<Vec<Part>, (i16, String)> {
        let live = self.placement_order();
        if rf < 1 || rf as usize > live.len() {
            return Err((
                INVALID_REPLICATION_FACTOR,
                format!(
                    "Unable to replicate the partition {rf} time(s): The target replication factor of {rf} cannot be reached because only {} broker(s) are registered.",
                    live.len()
                ),
            ));
        }
        let start = crc32c::crc32c(name.as_bytes()) as usize;
        Ok((first..first + count)
            .map(|p| {
                let lead = (start + p as usize) % live.len();
                let mut replicas = vec![live[lead]];
                let mut used: BTreeSet<Option<&str>> = BTreeSet::from([self.rack(live[lead])]);
                let racks = live.iter().map(|b| self.rack(*b)).collect::<BTreeSet<_>>().len();
                while replicas.len() < rf as usize {
                    if used.len() == racks {
                        used.clear();
                    }
                    let mut after =
                        (1..live.len()).map(|k| live[(lead + k) % live.len()]).filter(|b| !replicas.contains(b));
                    let next = after
                        .clone()
                        .find(|b| !used.contains(&self.rack(*b)))
                        // The racks not used yet may have no broker left: any unplaced one.
                        .or_else(|| after.next())
                        .expect("invariant: rf <= live brokers");
                    used.insert(self.rack(next));
                    replicas.push(next);
                }
                Part { leader: replicas[0], isr: replicas.clone(), replicas, ..Default::default() }
            })
            .collect())
    }

    /// Partitions numbered from `first` with the replicas a client chose (ReplicationControlManager
    /// createTopic / createPartitions with assignments): each list valid for `check_manual`, with
    /// `rf` replicas (CreateTopics: as many as the first partition). The ISR is the unfenced
    /// replicas, led by the first of them.
    pub fn assign(&self, first: i32, assignment: &[Vec<i32>], rf: Option<usize>) -> Result<Vec<Part>, (i16, String)> {
        let registered: BTreeSet<i32> = self.brokers.keys().copied().collect();
        let live = self.live();
        let rf = rf.or_else(|| assignment.first().map(Vec::len));
        (first..)
            .zip(assignment)
            .map(|(p, replicas)| {
                check_manual(replicas, &registered, rf)?;
                if let Some(node) = self.maintenance.filter(|n| replicas.contains(n)) {
                    return Err((INVALID_REPLICA_ASSIGNMENT, format!("broker {node} is in maintenance")));
                }
                let isr: Vec<i32> = replicas.iter().copied().filter(|r| live.contains(r)).collect();
                let Some(&leader) = isr.first() else {
                    return Err((
                        INVALID_REPLICA_ASSIGNMENT,
                        format!(
                            "All brokers specified in the manual partition assignment for partition {p} are fenced or in controlled shutdown."
                        ),
                    ));
                };
                Ok(Part { replicas: replicas.clone(), leader, isr, ..Default::default() })
            })
            .collect()
    }
}

/// ReplicationControlManager.getTopicEffectiveMinIsr: min.insync.replicas (default
/// `default_min_isr`) capped by the replication factor, when eligible leader replicas are on; None
/// when off.
/// The topic acks before fsync (`flush.messages` above its default 1).
pub(super) fn acks_before_fsync(t: &Topic) -> bool {
    t.configs.get("flush.messages").and_then(|v| v.trim().parse::<i64>().ok()).is_some_and(|n| n > 1)
}

/// Level 15: whether an unclean shutdown of a replica touches this topic (`Cmd::UncleanShutdown`).
impl Meta {
    pub(super) fn unclean_shutdown_matters(&self, t: &Topic) -> bool {
        self.version < LEVEL_15 || acks_before_fsync(t)
    }
}

fn min_isr(t: &Topic, elr: bool) -> Option<usize> {
    let rf = t.parts.first().map_or(1, |p| p.replicas.len());
    // The default follows the replicas in place (not those being added), like the data path.
    let settled = t.parts.first().map_or(1, |p| p.original().len());
    let min = t.configs.get(MIN_ISR).and_then(|v| v.parse().ok()).unwrap_or(crate::data::default_min_isr(settled));
    elr.then_some(min.min(rf))
}

/// PartitionChangeBuilder.build for a partition whose target replicas, ISR, adding and removing
/// are already in `p` (`before` is the registration it replaces): complete the reassignment if its
/// new replicas are in sync (completeReassignmentIfNeeded), track eligible leader replicas
/// (maybePopulateTargetElr), elect (tryElection), keep the last known leader
/// (maybeUpdateLastKnownLeader), then bump the leader epoch when the leader changes or a replica
/// leaves (so removed replicas are fenced), and the partition epoch on any change. `live`:
/// eligible leaders. `min_isr`: the effective min.insync.replicas with ELR on (level 9), else
/// None. `unclean`: a replica back from an unclean shutdown, never in the ELR or elected here.
fn settle(
    p: &mut Part,
    before: &Part,
    live: &BTreeSet<i32>,
    election: Election,
    min_isr: Option<usize>,
    unclean: Option<i32>,
) {
    // An S3 topic's partition: no replicas, no leader (data/s3.rs).
    if p.replicas.is_empty() {
        return;
    }
    if p.reassigning()
        && let Some((replicas, isr)) = completed(p)
    {
        (p.replicas, p.isr) = (replicas, isr);
        p.adding.clear();
        p.removing.clear();
    }
    // JBOD: replicas whose log is on an offline data dir lead nothing (handleDirectoriesOffline
    // makes them unacceptable leaders). Kafka may keep them in the ELR, but VayuMQ recreates a
    // lost replica empty under the same dir identity once the disk is replaced, so an offline
    // replica leaves the ELR and does not join it: availability over losing acked records.
    p.offline.retain(|r| p.replicas.contains(r));
    // PartitionChangeBuilder.java:567 maybePopulateTargetElr: below min ISR, whoever was in the
    // ISR or ELR and is not in the new ISR is (still) eligible, unless it shut down uncleanly.
    // Kafka keeps no ELR when off (maybeUpdateRecordElr, :537). VayuMQ also keeps only replicas.
    match min_isr {
        Some(min) if p.isr.len() < min => {
            let elr: BTreeSet<i32> = p.elr.iter().chain(&before.isr).copied().collect();
            p.elr = elr
                .into_iter()
                .filter(|r| {
                    !p.isr.contains(r) && Some(*r) != unclean && p.replicas.contains(r) && !p.offline.contains(r)
                })
                .collect();
        }
        Some(_) => p.elr.clear(),
        None => {
            p.elr.clear();
            p.last_known_elr.clear();
        }
    }
    // :252-:336 electLeader: the preferred replica, the current leader, then the first valid
    // replica; valid = in the ISR, or in the ELR when the ISR is empty, and acceptable. Then the
    // last known leader if ISR and ELR are empty (canElectLastKnownLeader), then unclean.
    p.elr.retain(|r| !p.offline.contains(r));
    let acceptable = |r: &i32| live.contains(r) && Some(*r) != unclean && !p.offline.contains(r);
    let valid = |r: &i32| (p.isr.contains(r) || (p.isr.is_empty() && p.elr.contains(r))) && acceptable(r);
    let last_known = match before.last_known_elr[..] {
        [l] if min_isr.is_some()
            && p.isr.is_empty()
            && p.elr.is_empty()
            && p.replicas.contains(&l)
            && acceptable(&l) =>
        {
            Some(l)
        }
        _ => None,
    };
    let (elected, unclean_election) = match election {
        Election::Preferred if valid(&p.replicas[0]) => (Some(p.replicas[0]), false),
        _ if valid(&p.leader) => (Some(p.leader), false),
        _ => match (p.replicas.iter().copied().find(|r| valid(r)), last_known) {
            (Some(l), _) => (Some(l), false),
            (None, Some(l)) => (Some(l), true),
            (None, None) if election == Election::Unclean => (p.replicas.iter().copied().find(|r| acceptable(r)), true),
            (None, None) => (None, false),
        },
    };
    p.leader = elected.unwrap_or(NO_LEADER);
    // :339 tryElection: a leader from the ELR becomes the ISR; an unclean one too, and the ELR goes.
    if p.leader != before.leader && p.elr.contains(&p.leader) {
        tracing::info!("leader election: {} leads from the eligible leader replicas {:?}", p.leader, p.elr);
        p.isr = vec![p.leader];
        p.elr.retain(|r| *r != p.leader);
    } else if p.leader != before.leader && unclean_election {
        tracing::warn!("unclean leader election: {} leads without the ISR's data", p.leader);
        p.isr = vec![p.leader];
        p.elr.clear();
    }
    // :526 maybeUpdateLastKnownLeader: remember the leader the partition lost; forget it once
    // there is one again.
    if min_isr.is_some() {
        if p.leader != NO_LEADER {
            p.last_known_elr.clear();
        } else if before.last_known_elr.is_empty() && before.leader != NO_LEADER {
            p.last_known_elr = vec![before.leader];
        }
    }
    if p.leader != before.leader || before.replicas.iter().any(|r| !p.replicas.contains(r)) {
        p.leader_epoch = before.leader_epoch + 1;
    }
    if p != before {
        p.epoch = before.epoch + 1;
    }
}

/// PartitionReassignmentReplicas.maybeCompleteReassignment: (replicas, ISR) once every adding
/// replica is in the ISR and some replica outside `removing` is too; when shrinking the replica
/// count, only once every target replica is in sync (so the ISR doesn't shrink needlessly).
fn completed(p: &Part) -> Option<(Vec<i32>, Vec<i32>)> {
    let isr: Vec<i32> = p.isr.iter().copied().filter(|r| !p.removing.contains(r)).collect();
    let replicas = p.target();
    if isr.is_empty() || replicas.is_empty() || !p.adding.iter().all(|r| isr.contains(r)) {
        return None;
    }
    if p.adding.len() < p.removing.len() && !replicas.iter().all(|r| isr.contains(r)) {
        return None;
    }
    Some((replicas, isr))
}

/// ReplicationControlManager.createPartitions' messages for a count that does not grow the topic.
pub fn not_an_increase(name: &str, have: i32, count: i32) -> String {
    match count == have {
        true => format!("Topic already has {have} partition(s)."),
        false => format!("The topic {name} currently has {have} partition(s); {count} would not be an increase."),
    }
}

/// ReplicationControlManager.changePartitionReassignment + validateManualPartitionAssignment.
fn reassign(p: &mut Part, target: &[i32], allow_rf_change: bool, registered: &BTreeSet<i32>) -> Reply {
    check_manual(target, registered, None)?;
    let rf = p.original().len();
    if !allow_rf_change && target.len() != rf {
        return err(
            INVALID_REPLICATION_FACTOR,
            format!(
                "The replication factor is changed from {rf} to {} but allowReplicationFactorChange is false.",
                target.len()
            ),
        );
    }
    // Sorted, as Kafka's TreeSet; replicas = target then the ones being removed.
    let removing: Vec<i32> = sorted_diff(&p.replicas, target);
    p.adding = sorted_diff(target, &p.replicas);
    p.replicas = target.iter().chain(&removing).copied().collect();
    p.removing = removing;
    Ok(())
}

/// ReplicationControlManager.validateManualPartitionAssignment: a non-empty list of registered
/// brokers, each once, and `rf` of them when given.
fn check_manual(target: &[i32], registered: &BTreeSet<i32>, rf: Option<usize>) -> Reply {
    if target.is_empty() {
        return err(INVALID_REPLICA_ASSIGNMENT, "The manual partition assignment includes an empty replica list.");
    }
    let mut sorted = target.to_vec();
    sorted.sort();
    for (i, b) in sorted.iter().enumerate() {
        if !registered.contains(b) {
            return err(
                INVALID_REPLICA_ASSIGNMENT,
                format!("The manual partition assignment includes broker {b}, but no such broker is registered."),
            );
        }
        if i > 0 && sorted[i - 1] == *b {
            return err(
                INVALID_REPLICA_ASSIGNMENT,
                format!("The manual partition assignment includes the broker {b} more than once."),
            );
        }
    }
    if let Some(rf) = rf
        && target.len() != rf
    {
        return err(
            INVALID_REPLICA_ASSIGNMENT,
            format!(
                "The manual partition assignment includes a partition with {} replica(s), but this is not consistent with previous partitions, which have {rf} replica(s).",
                target.len()
            ),
        );
    }
    Ok(())
}

/// PartitionReassignmentRevert: back to the original replicas; replicas being added leave the
/// ISR. If only those were in sync, reverting needs an unclean election: refused (VayuMQ never
/// enables unclean.leader.election.enable).
fn revert(p: &mut Part) -> Reply {
    if !p.reassigning() {
        return err(NO_REASSIGNMENT_IN_PROGRESS, "No partition reassignment is in progress for this topic-partition.");
    }
    let isr: Vec<i32> = p.isr.iter().copied().filter(|r| !p.adding.contains(r)).collect();
    if isr.is_empty() {
        return err(
            INVALID_REPLICA_ASSIGNMENT,
            "Unable to revert partition assignment because it would require an unclean leader election.",
        );
    }
    (p.replicas, p.isr) = (p.original(), isr);
    p.adding.clear();
    p.removing.clear();
    Ok(())
}

fn sorted_diff(a: &[i32], b: &[i32]) -> Vec<i32> {
    a.iter().copied().filter(|r| !b.contains(r)).collect::<BTreeSet<_>>().into_iter().collect()
}

#[cfg(test)]
mod tests {
    use super::*;

    fn cluster(n: i32) -> Meta {
        let mut m = Meta::default();
        for id in 1..=n {
            m.apply(&Cmd::BrokerUp { node: id, host: "h".into(), port: 9000 + id }).unwrap();
        }
        m
    }

    fn create(m: &mut Meta, name: &str, parts: i32, rf: i32) -> Reply {
        let id = Uuid::new_v4();
        m.apply(&Cmd::CreateTopic {
            name: name.into(),
            id,
            partitions: parts,
            replication_factor: rf,
            configs: Default::default(),
            assignment: vec![],
        })
    }

    fn part(m: &Meta, t: &str, p: usize) -> Part {
        m.topics[t].parts[p].clone()
    }

    fn cred(pw: &str) -> Credential {
        crate::auth::scram::new_credential(Mechanism::Sha512, pw, 4096)
    }

    fn acl(principal: &str, op: i8) -> Acl {
        use crate::auth::acl::*;
        Acl {
            resource_type: TOPIC,
            name: "t".into(),
            pattern: LITERAL,
            principal: principal.into(),
            host: "*".into(),
            operation: op,
            permission: ALLOW,
        }
    }

    fn users(pairs: &[(&str, &Credential)]) -> Users {
        pairs.iter().map(|(n, c)| (n.to_string(), [(Mechanism::Sha512, (*c).clone())].into())).collect()
    }

    /// ScramControlManager.replay: upsert and remove per (user, mechanism); a user with no
    /// mechanism left is gone. Replayed on another copy, the result is the same.
    #[test]
    fn scheduler_topics_reject_unsafe_metadata_changes() {
        use crate::schedule::{STATE_TOPIC, TOPIC};
        let mut m = cluster(3);
        create(&mut m, TOPIC, 1, 3).unwrap();
        create(&mut m, STATE_TOPIC, 1, 3).unwrap();
        assert_eq!(m.topics[TOPIC].configs["retention.ms"], "-1");
        for name in [TOPIC, STATE_TOPIC] {
            let mut configs = m.topics[name].configs.clone();
            configs.insert("cleanup.policy".into(), "compact,delete".into());
            assert_eq!(m.apply(&Cmd::SetConfigs { name: name.into(), configs }).unwrap_err().0, POLICY_VIOLATION);
            assert_eq!(m.apply(&Cmd::DeleteTopic { name: name.into() }).unwrap_err().0, POLICY_VIOLATION);
        }
        for (key, value) in [("retention.bytes", "0"), ("retention.ms", "1")] {
            let mut configs = m.topics[TOPIC].configs.clone();
            configs.insert(key.into(), value.into());
            assert_eq!(m.apply(&Cmd::SetConfigs { name: TOPIC.into(), configs }).unwrap_err().0, POLICY_VIOLATION);
        }
        assert_eq!(
            m.apply(&Cmd::SetConfigs { name: TOPIC.into(), configs: BTreeMap::new() }).unwrap_err().0,
            POLICY_VIOLATION
        );
    }

    #[test]
    fn users_replicate_deterministically() {
        let (a, b) = (cred("a"), cred("b"));
        let cmds = [
            Cmd::AlterUsers { ops: vec![("alice".into(), Mechanism::Sha512, Some(a.clone()))] },
            Cmd::AlterUsers { ops: vec![("bob".into(), Mechanism::Sha512, Some(b.clone()))] },
            Cmd::AlterUsers { ops: vec![("alice".into(), Mechanism::Sha512, None)] },
        ];
        let (mut m1, mut m2) = (Meta::default(), Meta::default());
        for c in &cmds {
            m1.apply(c).unwrap();
            m2.apply(c).unwrap();
        }
        assert_eq!(m1, m2);
        assert_eq!(m1.users, users(&[("bob", &b)]));
    }

    /// A node merges its pre-cluster files once; the cluster's entries win, and a node that
    /// restarts with an old file can't bring back a user deleted since.
    #[test]
    fn import_once_per_node_and_no_resurrection() {
        let (old, new) = (cred("old"), cred("new"));
        let mut m = Meta::default();
        m.apply(&Cmd::AlterUsers { ops: vec![("alice".into(), Mechanism::Sha512, Some(new.clone()))] }).unwrap();
        let file = users(&[("alice", &old), ("carol", &old)]);
        m.apply(&Cmd::ImportSecurity { node: 2, users: file.clone(), acls: vec![acl("User:carol", 3)] }).unwrap();
        assert_eq!(m.users, users(&[("alice", &new), ("carol", &old)]), "cluster's alice wins, carol is merged");
        assert_eq!(m.acls, vec![acl("User:carol", 3)]);

        m.apply(&Cmd::AlterUsers { ops: vec![("carol".into(), Mechanism::Sha512, None)] }).unwrap();
        m.apply(&Cmd::AlterAcls { add: vec![], remove_matching: vec![filter("User:carol")] }).unwrap();
        m.apply(&Cmd::ImportSecurity { node: 2, users: file, acls: vec![acl("User:carol", 3)] }).unwrap();
        assert_eq!(m.users, users(&[("alice", &new)]), "second import from node 2 is ignored");
        assert!(m.acls.is_empty());
        assert_eq!(m.imported, BTreeSet::from([2]));
    }

    fn filter(principal: &str) -> crate::auth::acl::Filter {
        use crate::auth::acl::*;
        Filter {
            resource_type: ANY,
            name: None,
            pattern: ANY,
            principal: Some(principal.into()),
            host: None,
            operation: ANY,
            permission: ANY,
        }
    }

    /// DeleteAcls filters are matched against the replicated ACLs at apply time, so an ACL
    /// added by another node just before is removed too; adds are deduplicated.
    #[test]
    fn acl_filters_match_replicated_state() {
        let mut m = Meta::default();
        m.apply(&Cmd::AlterAcls { add: vec![acl("User:x", 3), acl("User:y", 3)], remove_matching: vec![] }).unwrap();
        m.apply(&Cmd::AlterAcls { add: vec![acl("User:x", 4), acl("User:x", 3)], remove_matching: vec![] }).unwrap();
        assert_eq!(m.acls.len(), 3);
        m.apply(&Cmd::AlterAcls { add: vec![], remove_matching: vec![filter("User:x")] }).unwrap();
        assert_eq!(m.acls, vec![acl("User:y", 3)]);
    }

    /// Metadata snapshots from before users/ACLs were replicated still load.
    #[test]
    fn old_snapshot_loads() {
        let m: Meta = serde_json::from_str(r#"{"brokers":{},"topics":{},"deleted":[]}"#).unwrap();
        assert!(m.users.is_empty() && m.acls.is_empty() && m.imported.is_empty());
    }

    /// Credentials never reach logs: Display of a security command shows names only.
    #[test]
    fn security_commands_log_no_keys() {
        let c = cred("secret");
        let key = serde_json::to_value(&c).unwrap()["stored_key"].as_str().unwrap().to_string();
        let shown = format!(
            "{} {} {:?}",
            Cmd::AlterUsers { ops: vec![("alice".into(), Mechanism::Sha512, Some(c.clone()))] },
            Cmd::ImportSecurity { node: 1, users: users(&[("alice", &c)]), acls: vec![] },
            c
        );
        assert!(shown.contains("alice") && !shown.contains(&key), "{shown}");
    }

    /// Racks (level 5): a partition spans min(rf, racks) racks and leaders stay even; without
    /// racks, or below level 5, placement is exactly the pre-rack striping (older nodes apply the
    /// same commands and must place the same way).
    #[test]
    fn placement_spreads_replicas_over_racks() {
        let racked = |n: i32, rack: &dyn Fn(i32) -> Option<&'static str>, level: u32| {
            let mut m = cluster(n);
            m.version = level;
            for id in 1..=n {
                if let Some(r) = rack(id) {
                    let configs = [(RACK.to_string(), r.to_string())].into();
                    m.apply(&Cmd::SetBrokerConfigs { broker: id, configs }).unwrap();
                }
            }
            m
        };
        let old = |m: &Meta, name: &str, parts: usize, rf: usize| -> Vec<Vec<i32>> {
            let live = m.live();
            let start = crc32c::crc32c(name.as_bytes()) as usize;
            (0..parts).map(|p| (0..rf).map(|i| live[(start + p + i) % live.len()]).collect()).collect()
        };
        let replicas = |m: &Meta, name: &str| -> Vec<Vec<i32>> {
            m.topics[name].parts.iter().map(|p| p.replicas.clone()).collect()
        };
        // No racks at level 5, and racks below level 5: unchanged.
        for (n, level, rack) in [(5, 5, None), (6, 4, Some("a"))] {
            let mut m = racked(n, &|id| rack.map(|r| if id % 2 == 0 { "b" } else { r }), level);
            for (name, rf) in [("x", 1), ("orders", 3), ("events-2", 2)] {
                create(&mut m, name, 7, rf).unwrap();
                assert_eq!(replicas(&m, name), old(&m, name, 7, rf as usize), "{name} rf {rf} level {level}");
            }
        }
        // Six brokers in three racks (ids interleaved oddly), and uneven racks.
        let even = |id: i32| Some(["r1", "r2", "r3", "r1", "r3", "r2"][id as usize - 1]);
        let uneven = |id: i32| {
            Some(if id <= 3 {
                "big"
            } else if id == 4 {
                "small"
            } else {
                "other"
            })
        };
        for rack in [&even as &dyn Fn(i32) -> Option<&'static str>, &uneven] {
            let mut m = racked(6, rack, 5);
            for rf in 1..=6 {
                let name = format!("t{rf}");
                create(&mut m, &name, 12, rf).unwrap();
                let mut leaders = BTreeMap::new();
                for p in &m.topics[&name].parts {
                    let racks: BTreeSet<_> = p.replicas.iter().map(|r| rack(*r)).collect();
                    assert_eq!(p.replicas.iter().collect::<BTreeSet<_>>().len(), rf as usize);
                    assert_eq!(racks.len(), (rf as usize).min(3), "{name}: {:?}", p.replicas);
                    *leaders.entry(p.leader).or_insert(0) += 1;
                }
                assert_eq!(leaders.values().copied().collect::<Vec<_>>(), [2; 6], "{name} leaders");
            }
        }
        // Racks without a broker left to place: any broker fills in, no panic.
        let mut m = racked(
            5,
            &|id| {
                Some(if id == 1 {
                    "a"
                } else if id == 2 {
                    "b"
                } else {
                    "c"
                })
            },
            5,
        );
        create(&mut m, "all", 5, 5).unwrap();
        assert!(m.topics["all"].parts.iter().all(|p| p.replicas.len() == 5));
    }

    /// StripedReplicaPlacerTest-style: every partition gets rf distinct live replicas, leaders spread.
    /// Recover: a partition with a live ISR member keeps its leader and gets a replacement; one
    /// whose ISR died elects its surviving replica (unclean); one with no survivor starts empty
    /// on new brokers. The dead brokers are removed and their ids can't register again.
    #[test]
    fn recover_from_lost_brokers() {
        let mut m = cluster(5);
        m.version = LEVEL;
        let assign = |m: &mut Meta, name: &str, replicas: Vec<i32>| {
            m.apply(&Cmd::CreateTopic {
                name: name.into(),
                id: Uuid::new_v4(),
                partitions: 0,
                replication_factor: 0,
                configs: Default::default(),
                assignment: vec![replicas],
            })
            .unwrap();
        };
        assign(&mut m, "kept", vec![2, 1, 3]);
        assign(&mut m, "unclean", vec![2, 3, 4]);
        assign(&mut m, "lost", vec![2, 3]);
        assign(&mut m, "untouched", vec![1, 4]);
        // Node 4 fell out of unclean's ISR before nodes 2 and 3 died.
        let p = part(&m, "unclean", 0);
        m.apply(&Cmd::AlterIsr {
            topic: "unclean".into(),
            partition: 0,
            leader: 2,
            leader_epoch: p.leader_epoch,
            epoch: p.epoch,
            isr: vec![2, 3],
        })
        .unwrap();
        let untouched = part(&m, "untouched", 0);
        assert!(m.apply(&Cmd::Recover { dead: vec![2, 3] }).is_err(), "2 and 3 are not fenced yet");
        m.apply(&Cmd::Fence { node: 2 }).unwrap();
        m.apply(&Cmd::Fence { node: 3 }).unwrap();
        assert!(m.apply(&Cmd::Recover { dead: vec![9] }).is_err(), "unknown broker");
        let before = part(&m, "kept", 0);
        m.apply(&Cmd::Recover { dead: vec![2, 3] }).unwrap();

        let kept = part(&m, "kept", 0);
        assert_eq!(kept.leader, 1);
        assert_eq!(kept.isr, vec![1]);
        assert_eq!(kept.replicas.len(), 3);
        assert!(kept.replicas.iter().all(|r| [1, 4, 5].contains(r)), "{:?}", kept.replicas);
        assert!(kept.epoch > before.epoch);

        let unclean = part(&m, "unclean", 0);
        assert_eq!((unclean.leader, unclean.isr.clone()), (4, vec![4]));
        assert!(unclean.replicas.iter().all(|r| [1, 4, 5].contains(r)) && unclean.replicas.len() == 3);

        let lost = part(&m, "lost", 0);
        assert_eq!(lost.replicas.len(), 2);
        assert!(lost.replicas.iter().all(|r| [1, 4, 5].contains(r)));
        assert_eq!(lost.isr, vec![lost.leader]);
        assert_eq!(lost.leader, lost.replicas[0]);

        assert_eq!(part(&m, "untouched", 0), untouched);
        assert!(!m.brokers.contains_key(&2) && !m.brokers.contains_key(&3));
        assert!(m.removed.contains(&2) && m.removed.contains(&3));
        assert!(m.apply(&Cmd::BrokerUp { node: 2, host: "h".into(), port: 9002 }).is_err());
        // Replacements spread: no broker got more than its share.
        let mut load = BTreeMap::new();
        for p in m.topics.values().flat_map(|t| &t.parts) {
            for r in &p.replicas {
                *load.entry(*r).or_insert(0) += 1;
            }
        }
        assert!(load.values().max().unwrap() - load.values().min().unwrap() <= 1, "{load:?}");
    }

    /// Endpoints per listener: recorded ones by name, none for a missing name, the registered one
    /// for a broker that recorded none or whose record no longer holds its registration.
    #[test]
    fn endpoints_by_listener() {
        let mut m = Meta { version: LEVEL, ..Default::default() };
        for node in 1..=5 {
            m.apply(&Cmd::BrokerUp { node, host: format!("h{node}"), port: 9000 + node }).unwrap();
        }
        let set = |m: &mut Meta, broker, v: &str| {
            let configs = [(ADVERTISED_LISTENERS.to_string(), v.to_string())].into();
            m.apply(&Cmd::SetBrokerConfigs { broker, configs }).unwrap();
        };
        set(&mut m, 1, "IN://h1:9001,OUT://lb:31001");
        set(&mut m, 3, "IN://h3:9003"); // no OUT listener
        set(&mut m, 4, "IN://old:9004,OUT://lb:31004"); // restarted on an older release elsewhere
        m.apply(&Cmd::Fence { node: 5 }).unwrap();
        let e = |n| m.endpoints(n);
        let ep = |id, h: &str, p| (id, h.to_string(), p);
        assert_eq!(e("IN"), [ep(1, "h1", 9001), ep(2, "h2", 9002), ep(3, "h3", 9003), ep(4, "h4", 9004)]);
        assert_eq!(e("OUT"), [ep(1, "lb", 31001), ep(2, "h2", 9002), ep(4, "h4", 9004)]);
    }

    /// A survivor that is only down (fenced, not declared dead) leads once it is back.
    #[test]
    fn recover_waits_for_a_down_survivor() {
        let mut m = cluster(4);
        m.version = LEVEL;
        m.apply(&Cmd::CreateTopic {
            name: "t".into(),
            id: Uuid::new_v4(),
            partitions: 0,
            replication_factor: 0,
            configs: BTreeMap::from([(MIN_ISR.into(), "1".into())]), // unset: 2 (default_min_isr)
            assignment: vec![vec![1, 2]],
        })
        .unwrap();
        let p = part(&m, "t", 0);
        m.apply(&Cmd::AlterIsr {
            topic: "t".into(),
            partition: 0,
            leader: 1,
            leader_epoch: p.leader_epoch,
            epoch: p.epoch,
            isr: vec![1],
        })
        .unwrap();
        m.apply(&Cmd::Fence { node: 1 }).unwrap();
        m.apply(&Cmd::Fence { node: 2 }).unwrap();
        m.apply(&Cmd::Recover { dead: vec![1] }).unwrap();
        let p = part(&m, "t", 0);
        assert_eq!((p.leader, p.isr.clone()), (NO_LEADER, vec![2]));
        m.apply(&Cmd::BrokerUp { node: 2, host: "h".into(), port: 9002 }).unwrap();
        assert_eq!(part(&m, "t", 0).leader, 2);
    }

    #[test]
    fn placement_spreads_leaders_and_checks_rf() {
        let mut m = cluster(3);
        create(&mut m, "t", 6, 3).unwrap();
        let mut leaders = BTreeMap::new();
        for p in &m.topics["t"].parts {
            let set: BTreeSet<_> = p.replicas.iter().collect();
            assert_eq!(set.len(), 3);
            assert_eq!(p.isr, p.replicas);
            assert_eq!(p.leader, p.replicas[0]);
            *leaders.entry(p.leader).or_insert(0) += 1;
        }
        assert_eq!(leaders.values().copied().collect::<Vec<_>>(), [2, 2, 2]);
        assert_eq!(create(&mut m, "big", 1, 4).unwrap_err().0, INVALID_REPLICATION_FACTOR);
        assert_eq!(create(&mut m, "t", 1, 1).unwrap_err().0, TOPIC_ALREADY_EXISTS);
        assert_eq!(create(&mut m, "z", 0, 1).unwrap_err().0, INVALID_PARTITIONS);
        // A fenced broker gets no new replicas.
        m.apply(&Cmd::Fence { node: 2 }).unwrap();
        create(&mut m, "two", 4, 2).unwrap();
        assert!(m.topics["two"].parts.iter().all(|p| !p.replicas.contains(&2)));
        assert_eq!(create(&mut m, "three", 1, 3).unwrap_err().0, INVALID_REPLICATION_FACTOR);
        m.apply(&Cmd::AddPartitions { name: "two".into(), total: 6, assignment: vec![] }).unwrap();
        assert_eq!(m.topics["two"].parts.len(), 6);
        let again = m.apply(&Cmd::AddPartitions { name: "two".into(), total: 6, assignment: vec![] });
        assert_eq!(again, Err((INVALID_PARTITIONS, "Topic already has 6 partition(s).".into())));
        let fewer = m.apply(&Cmd::AddPartitions { name: "two".into(), total: 2, assignment: vec![] });
        assert_eq!(
            fewer,
            Err((INVALID_PARTITIONS, "The topic two currently has 6 partition(s); 2 would not be an increase.".into()))
        );
    }

    /// ReplicationControlManagerTest.testValidateGoodManualPartitionAssignments /
    /// testValidateBadManualPartitionAssignments / testManualPartitionAssignmentOnAllFencedBrokers /
    /// testCreatePartitionsFailsWithManualAssignmentWithAllFenced: replicas as given, the first
    /// unfenced one leads; Kafka's errors for empty, unknown, repeated, uneven and all-fenced
    /// lists; only from metadata level 3.
    #[test]
    fn manual_assignment() {
        let mut m = cluster(3);
        let cmd = |name: &str, assignment: Vec<Vec<i32>>| Cmd::CreateTopic {
            name: name.into(),
            id: Uuid::new_v4(),
            partitions: assignment.len() as i32,
            replication_factor: assignment.first().map_or(0, |r| r.len() as i32),
            configs: Default::default(),
            assignment,
        };
        assert_eq!(code(m.apply(&cmd("t", vec![vec![2, 3]]))), UNSUPPORTED_VERSION, "needs level 3");
        m.apply(&Cmd::SetVersion { level: LEVEL }).unwrap();
        m.apply(&Cmd::Fence { node: 3 }).unwrap();
        m.apply(&cmd("t", vec![vec![2, 1], vec![3, 2], vec![1, 3]])).unwrap();
        let t = &m.topics["t"];
        let got: Vec<_> = t.parts.iter().map(|p| (p.replicas.clone(), p.leader, p.isr.clone())).collect();
        assert_eq!(got, [(vec![2, 1], 2, vec![2, 1]), (vec![3, 2], 2, vec![2]), (vec![1, 3], 1, vec![1])]);
        let msg = |r: Reply| r.unwrap_err().1;
        assert_eq!(
            msg(m.apply(&cmd("x", vec![vec![]]))),
            "The manual partition assignment includes an empty replica list."
        );
        assert_eq!(
            msg(m.apply(&cmd("x", vec![vec![1, 9]]))),
            "The manual partition assignment includes broker 9, but no such broker is registered."
        );
        assert_eq!(
            msg(m.apply(&cmd("x", vec![vec![1, 2, 1]]))),
            "The manual partition assignment includes the broker 1 more than once."
        );
        assert_eq!(
            msg(m.apply(&cmd("x", vec![vec![1, 2], vec![1]]))),
            "The manual partition assignment includes a partition with 1 replica(s), but this is not consistent with previous partitions, which have 2 replica(s)."
        );
        assert_eq!(
            m.apply(&cmd("x", vec![vec![1], vec![3]])),
            Err((
                INVALID_REPLICA_ASSIGNMENT,
                "All brokers specified in the manual partition assignment for partition 1 are fenced or in controlled shutdown."
                    .into()
            ))
        );
        assert!(!m.topics.contains_key("x"), "a failed create leaves nothing behind");
        // CreatePartitions: numbered after the existing ones, with the topic's replica count.
        let add = |assignment| Cmd::AddPartitions { name: "t".into(), total: 5, assignment };
        assert_eq!(code(m.apply(&add(vec![vec![1, 2], vec![2]]))), INVALID_REPLICA_ASSIGNMENT);
        assert_eq!(
            msg(m.apply(&add(vec![vec![1, 2], vec![3]]))),
            "The manual partition assignment includes a partition with 1 replica(s), but this is not consistent with previous partitions, which have 2 replica(s)."
        );
        m.apply(&add(vec![vec![1, 2], vec![3, 1]])).unwrap();
        let t = &m.topics["t"];
        assert_eq!((t.parts.len(), t.parts[4].replicas.clone(), t.parts[4].leader), (5, vec![3, 1], 1));
    }

    /// ReplicationControlManagerTest.testHandleDirectoriesOffline: a replica on a failed data dir
    /// leaves the ISR (unless the last member) and leadership moves; it can neither lead nor
    /// rejoin until its broker reports the log back. Level 9 only.
    #[test]
    fn replica_dirs_offline_and_back() {
        let mut m = cluster(3);
        create(&mut m, "t", 1, 3).unwrap();
        let p0 = part(&m, "t", 0);
        let [a, b, c] = [p0.replicas[0], p0.replicas[1], p0.replicas[2]];
        let dirs = |node, off: bool| Cmd::ReplicaDirs {
            node,
            offline: if off { vec![("t".into(), 0)] } else { vec![] },
            online: if off { vec![] } else { vec![("t".into(), 0)] },
        };
        m.version = 8;
        assert_eq!(code(m.apply(&dirs(a, true))), UNSUPPORTED_VERSION, "needs level 9");
        m.version = LEVEL;
        m.apply(&dirs(a, true)).unwrap();
        let p = part(&m, "t", 0);
        assert_eq!((p.leader, p.leader_epoch, p.isr.clone(), p.offline.clone()), (b, 1, vec![b, c], vec![a]));
        let rejoin = Cmd::AlterIsr {
            topic: "t".into(),
            partition: 0,
            leader: b,
            leader_epoch: 1,
            epoch: p.epoch,
            isr: vec![a, b, c],
        };
        assert_eq!(code(m.apply(&rejoin)), INELIGIBLE_REPLICA);
        // Back: a follower out of the ISR, which it may join again.
        m.apply(&dirs(a, false)).unwrap();
        let p = part(&m, "t", 0);
        assert_eq!((p.leader, p.offline.clone()), (b, vec![]));
        m.apply(&Cmd::AlterIsr {
            topic: "t".into(),
            partition: 0,
            leader: b,
            leader_epoch: 1,
            epoch: p.epoch,
            isr: vec![a, b, c],
        })
        .unwrap();
        // The last ISR member: leaderless but kept in the ISR; reported back, it leads again.
        m.apply(&Cmd::Fence { node: a }).unwrap();
        m.apply(&Cmd::Fence { node: c }).unwrap();
        m.apply(&dirs(b, true)).unwrap();
        let p = part(&m, "t", 0);
        assert_eq!((p.leader, p.isr.clone(), p.offline.clone()), (NO_LEADER, vec![b], vec![b]));
        m.apply(&dirs(b, false)).unwrap();
        assert_eq!(part(&m, "t", 0).leader, b);
        // Old JSON without the field reads fine.
        m.apply(&dirs(b, true)).unwrap();
        let mut old = serde_json::to_value(part(&m, "t", 0)).unwrap();
        assert_eq!(old["offline"], serde_json::json!([b]));
        old.as_object_mut().unwrap().remove("offline");
        assert!(serde_json::from_value::<Part>(old).unwrap().offline.is_empty());
    }

    /// ReplicationControlManagerTest.testHandleBrokerFenced / PartitionChangeBuilderTest.testElectLeader:
    /// a fenced leader is replaced by the next ISR member in replica order; the epoch moves.
    #[test]
    fn fencing_elects_from_isr_and_keeps_the_last_member() {
        let mut m = cluster(3);
        create(&mut m, "t", 1, 3).unwrap();
        let p0 = part(&m, "t", 0);
        assert!(!p0.under_replicated());
        assert_eq!(m.isr_changes, IsrChanges::default());
        let [a, b, c] = [p0.replicas[0], p0.replicas[1], p0.replicas[2]];
        m.apply(&Cmd::Fence { node: a }).unwrap();
        let p = part(&m, "t", 0);
        assert_eq!((p.leader, p.leader_epoch, p.epoch), (b, 1, 1));
        assert_eq!(p.isr, [b, c]);
        assert!(p.under_replicated());
        assert_eq!(m.isr_changes, IsrChanges { shrinks: 1, expands: 0 });
        // A follower fenced: out of the ISR, leader epoch unchanged.
        m.apply(&Cmd::Fence { node: c }).unwrap();
        let p = part(&m, "t", 0);
        assert_eq!((p.leader, p.leader_epoch, p.epoch, p.isr.clone()), (b, 1, 2, vec![b]));
        // The last ISR member fenced: no leader (no unclean election), but it stays in the ISR.
        m.apply(&Cmd::Fence { node: b }).unwrap();
        let p = part(&m, "t", 0);
        assert_eq!((p.leader, p.isr.clone()), (NO_LEADER, vec![b]));
        assert!(!p.under_replicated(), "Kafka counts only leader partitions");
        assert_eq!(m.isr_changes, IsrChanges { shrinks: 2, expands: 0 });
        // A, which is not in the ISR, coming back elects nothing.
        m.apply(&Cmd::BrokerUp { node: a, host: "h".into(), port: 1 }).unwrap();
        assert_eq!(part(&m, "t", 0).leader, NO_LEADER);
        // B coming back leads again with a new epoch.
        m.apply(&Cmd::BrokerUp { node: b, host: "h".into(), port: 1 }).unwrap();
        let p = part(&m, "t", 0);
        assert_eq!((p.leader, p.leader_epoch), (b, 3));
        assert!(p.under_replicated());
        let restored: Meta = serde_json::from_slice(&serde_json::to_vec(&m).unwrap()).unwrap();
        assert_eq!(restored.isr_changes, IsrChanges { shrinks: 2, expands: 0 });
        let mut old = serde_json::to_value(&m).unwrap();
        old.as_object_mut().unwrap().remove("isr_changes");
        assert_eq!(serde_json::from_value::<Meta>(old).unwrap().isr_changes, IsrChanges::default());
        // Fencing an unknown broker is a no-op.
        let before = m.clone();
        m.apply(&Cmd::Fence { node: 99 }).unwrap();
        assert_eq!(m, before);
    }

    /// S3 topics: level 12; no replicas or leader, so elections, reassignments and fencing leave
    /// them alone; Metadata names a live broker; partitions and deletion follow the index.
    #[test]
    fn s3_topics_have_no_replicas_and_keep_their_index() {
        use crate::data::s3::{Append, ObjId, S3Op};
        let mut m = cluster(3);
        let configs = BTreeMap::from([("vayu.storage".to_string(), "s3".to_string())]);
        let id = Uuid::new_v4();
        let cmd = Cmd::CreateTopic {
            name: "s".into(),
            id,
            partitions: 2,
            replication_factor: 3,
            configs: configs.clone(),
            assignment: vec![],
        };
        m.version = LEVEL_11;
        assert_eq!(cmd.level(), LEVEL_12);
        assert_eq!(m.apply(&cmd).unwrap_err().0, INVALID_CONFIG);
        m.version = LEVEL;
        m.apply(&cmd).unwrap();
        assert!(m.topics["s"].parts.iter().all(|p| p.replicas.is_empty() && p.leader == NO_LEADER));
        assert_eq!(m.s3.logs[&id].len(), 2);
        let (leader, live) = m.s3_view("s", 1, None).unwrap();
        assert!(live.contains(&leader) && live.len() == 3);
        assert!(m.s3_view("s", 2, None).is_none());
        let elect = Cmd::Elect { topic: "s".into(), partition: 0, election: Election::Preferred };
        assert_eq!(m.apply(&elect).unwrap_err().0, INVALID_REQUEST);
        m.apply(&Cmd::Fence { node: leader }).unwrap();
        assert_ne!(m.s3_view("s", 1, None).unwrap().0, leader);
        m.apply(&Cmd::AddPartitions { name: "s".into(), total: 3, assignment: vec![] }).unwrap();
        assert_eq!((m.topics["s"].parts.len(), m.s3.logs[&id].len()), (3, 3));
        let obj = ObjId(1, Uuid::new_v4());
        let append =
            Append { topic: id, partition: 2, pos: 0, pid: -1, epoch: -1, max_ts: 0, batches: vec![(10, -1, 1)] };
        m.apply(&Cmd::S3 { op: S3Op::Commit { node: 1, obj, ts: 1, appends: vec![append] } }).unwrap();
        assert_eq!(m.s3.acks[&1].1, vec![(0, 0)]);
        // A copy shares the index until one of them changes it.
        let copy = m.clone();
        assert!(std::sync::Arc::ptr_eq(&copy.s3, &m.s3));
        m.apply(&Cmd::DeleteTopic { name: "s".into() }).unwrap();
        assert!(m.s3.logs.is_empty() && m.s3.dead.contains_key(&obj));
        assert_eq!(copy.s3.objects[&obj], 10);
    }

    /// Tiered storage: remote segment changes need level 11 and the current leader and epoch;
    /// a leader change keeps the list; the configs need level 11 too.
    #[test]
    fn remote_log_is_fenced_and_survives_leader_change() {
        use crate::data::remote::{RemoteSeg, SegState};
        let mut m = cluster(3);
        create(&mut m, "t", 1, 3).unwrap();
        let (id, p) = (m.topics["t"].id, part(&m, "t", 0));
        let seg =
            RemoteSeg { id: Uuid::new_v4(), base: 0, end: 9, size: 1, max_ts: 0, epoch: 0, state: SegState::Copying };
        let op =
            |leader, leader_epoch, op| Cmd::RemoteLog { topic: "t".into(), id, partition: 0, leader, leader_epoch, op };
        let copy = op(p.leader, p.leader_epoch, RemoteOp::Copy(seg.clone()));
        m.version = LEVEL_9;
        assert_eq!(m.apply(&copy).unwrap_err().0, UNSUPPORTED_VERSION);
        let tiered = BTreeMap::from([("remote.storage.enable".to_string(), "true".to_string())]);
        assert!(m.check_topic_configs(tiered.keys()).is_err());
        assert_eq!(Cmd::SetConfigs { name: "t".into(), configs: tiered.clone() }.level(), LEVEL_11);
        m.version = LEVEL;
        assert!(m.check_topic_configs(tiered.keys()).is_ok());
        m.apply(&copy).unwrap();
        let other = p.replicas.iter().copied().find(|r| *r != p.leader).unwrap();
        assert_eq!(m.apply(&op(other, p.leader_epoch, RemoteOp::Ready(seg.id))).unwrap_err().0, NOT_LEADER_OR_FOLLOWER);
        assert_eq!(
            m.apply(&op(p.leader, p.leader_epoch + 1, RemoteOp::Ready(seg.id))).unwrap_err().0,
            FENCED_LEADER_EPOCH
        );
        let wrong_id = Cmd::RemoteLog {
            topic: "t".into(),
            id: Uuid::new_v4(),
            partition: 0,
            leader: p.leader,
            leader_epoch: p.leader_epoch,
            op: RemoteOp::Ready(seg.id),
        };
        assert_eq!(m.apply(&wrong_id).unwrap_err().0, UNKNOWN_TOPIC_OR_PARTITION);
        assert_eq!(m.apply(&op(p.leader, p.leader_epoch, RemoteOp::Expire(seg.id))).unwrap_err().0, INVALID_REQUEST);
        m.apply(&op(p.leader, p.leader_epoch, RemoteOp::Ready(seg.id))).unwrap();
        // The leader goes: the list stays, and only the new leader in its epoch may change it.
        m.apply(&Cmd::Fence { node: p.leader }).unwrap();
        let q = part(&m, "t", 0);
        assert_ne!(q.leader, p.leader);
        assert_eq!(q.remote.segs.len(), 1);
        assert_eq!(q.remote.segs[0].state, SegState::Ready);
        assert_eq!(
            m.apply(&op(p.leader, p.leader_epoch, RemoteOp::Expire(seg.id))).unwrap_err().0,
            NOT_LEADER_OR_FOLLOWER
        );
        m.apply(&op(q.leader, q.leader_epoch, RemoteOp::Expire(seg.id))).unwrap();
        let json = serde_json::to_value(&m).unwrap();
        assert_eq!(serde_json::from_value::<Meta>(json).unwrap(), m, "the list round-trips through snapshots");
    }

    /// ReplicationControlManagerTest.testAlterPartitionHandleUnknownTopic / InvalidUpdateVersion /
    /// FencedLeaderEpoch / IneligibleReplica.
    #[test]
    fn alter_isr_checks_epochs_and_eligibility() {
        let mut m = cluster(3);
        create(&mut m, "t", 1, 3).unwrap();
        let p = part(&m, "t", 0);
        let (l, f1, f2) = (p.replicas[0], p.replicas[1], p.replicas[2]);
        let alter = |isr: Vec<i32>, le: i32, e: i32| Cmd::AlterIsr {
            topic: "t".into(),
            partition: 0,
            leader: l,
            leader_epoch: le,
            epoch: e,
            isr,
        };
        m.apply(&alter(vec![l, f1], 0, 0)).unwrap();
        assert_eq!((part(&m, "t", 0).isr, part(&m, "t", 0).epoch), (vec![l, f1], 1));
        assert_eq!(m.apply(&alter(vec![l], 0, 0)).unwrap_err().0, INVALID_UPDATE_VERSION);
        assert_eq!(m.apply(&alter(vec![l], 1, 1)).unwrap_err().0, FENCED_LEADER_EPOCH);
        assert_eq!(m.apply(&alter(vec![f1], 0, 1)).unwrap_err().0, INVALID_REQUEST);
        assert_eq!(m.apply(&alter(vec![l, 7], 0, 1)).unwrap_err().0, INVALID_REQUEST);
        m.apply(&Cmd::Fence { node: f2 }).unwrap();
        let e = part(&m, "t", 0).epoch;
        assert_eq!(m.apply(&alter(vec![l, f1, f2], 0, e)).unwrap_err().0, INELIGIBLE_REPLICA);
        m.apply(&Cmd::BrokerUp { node: f2, host: "h".into(), port: 1 }).unwrap();
        m.apply(&alter(vec![l, f1, f2], 0, e)).unwrap();
        assert_eq!(part(&m, "t", 0).isr, [l, f1, f2]);
        let other =
            Cmd::AlterIsr { topic: "t".into(), partition: 0, leader: f1, leader_epoch: 0, epoch: e + 1, isr: vec![f1] };
        assert_eq!(m.apply(&other).unwrap_err().0, NOT_LEADER_OR_FOLLOWER);
        assert_eq!(
            m.apply(&Cmd::AlterIsr {
                topic: "x".into(),
                partition: 0,
                leader: l,
                leader_epoch: 0,
                epoch: 0,
                isr: vec![l]
            })
            .unwrap_err()
            .0,
            UNKNOWN_TOPIC_OR_PARTITION
        );
        assert_eq!(m.isr_changes, IsrChanges { shrinks: 1, expands: 1 });
    }

    fn upgraded(n: i32) -> Meta {
        let mut m = cluster(n);
        m.apply(&Cmd::SetVersion { level: LEVEL }).unwrap();
        m
    }

    fn reassign_cmd(t: &str, target: Option<Vec<i32>>) -> Cmd {
        Cmd::Reassign { topic: t.into(), partition: 0, target, allow_rf_change: true, drain: None }
    }

    fn elect(t: &str, election: Election) -> Cmd {
        Cmd::Elect { topic: t.into(), partition: 0, election }
    }

    /// The leader reports an ISR (AlterPartition) at the partition's current epochs.
    fn set_isr(m: &mut Meta, t: &str, isr: Vec<i32>) -> Reply {
        let p = part(m, t, 0);
        m.apply(&Cmd::AlterIsr {
            topic: t.into(),
            partition: 0,
            leader: p.leader,
            leader_epoch: p.leader_epoch,
            epoch: p.epoch,
            isr,
        })
    }

    /// A topic "t" with one partition on replicas [1, 2, 3], led by 1.
    fn on_123(m: &mut Meta) {
        create(m, "t", 1, 3).unwrap();
        let p = m.topics.get_mut("t").unwrap().parts.get_mut(0).unwrap();
        (p.replicas, p.isr, p.leader) = (vec![1, 2, 3], vec![1, 2, 3], 1);
    }

    fn code(r: Reply) -> i16 {
        r.unwrap_err().0
    }

    /// PartitionChangeBuilderTest.testElectLeader: a live incumbent must resign even
    /// when a reassignment moves it indirectly on the final ISR change.
    #[test]
    fn lease_handoffs_cover_live_leader_changes() {
        let mut m = upgraded(4);
        on_123(&mut m);
        let old = BTreeSet::from([1]);
        assert_eq!(m.retiring(&Cmd::DeleteTopic { name: "t".into() }), old);
        assert_eq!(m.retiring(&reassign_cmd("t", Some(vec![2, 3]))), old);
        m.apply(&reassign_cmd("t", Some(vec![2, 1, 3]))).unwrap();
        assert_eq!(m.retiring(&elect("t", Election::Preferred)), old);
        assert!(m.retiring(&elect("t", Election::Unclean)).is_empty());
        let start = reassign_cmd("t", Some(vec![4, 2, 3]));
        assert!(m.retiring(&start).is_empty());
        m.apply(&start).unwrap();
        let p = part(&m, "t", 0);
        let alter = |isr| Cmd::AlterIsr {
            topic: "t".into(),
            partition: 0,
            leader: 1,
            leader_epoch: p.leader_epoch,
            epoch: p.epoch,
            isr,
        };
        assert!(m.retiring(&alter(vec![1, 2])).is_empty());
        assert_eq!(m.retiring(&alter(vec![1, 2, 3, 4])), old);
    }

    /// ReplicationControlManagerTest.testReassignPartitions, PartitionReassignmentReplicasTest:
    /// stage 1 adds the new replica (replicas = target then removing); stage 2 completes once it
    /// is in the ISR: the removed replica goes, and the leader epoch moves so it is fenced.
    #[test]
    fn reassignment_adds_catches_up_then_removes() {
        let mut m = upgraded(4);
        on_123(&mut m);
        let p0 = part(&m, "t", 0);
        m.apply(&reassign_cmd("t", Some(vec![1, 2, 4]))).unwrap();
        let p = part(&m, "t", 0);
        assert_eq!((p.replicas.clone(), p.adding.clone(), p.removing.clone()), (vec![1, 2, 4, 3], vec![4], vec![3]));
        assert_eq!((p.leader, p.leader_epoch, p.epoch), (1, p0.leader_epoch, p0.epoch + 1), "no leader change yet");
        assert_eq!((p.original(), p.target()), (vec![1, 2, 3], vec![1, 2, 4]));
        assert!(!p.under_replicated(), "a new replica catching up does not increase replication factor");
        // 3 leaving the ISR is not enough: 4 must be in sync first.
        set_isr(&mut m, "t", vec![1, 2]).unwrap();
        assert!(part(&m, "t", 0).reassigning());
        set_isr(&mut m, "t", vec![1, 2, 4]).unwrap();
        let p = part(&m, "t", 0);
        assert_eq!((p.replicas.clone(), p.isr.clone(), p.reassigning()), (vec![1, 2, 4], vec![1, 2, 4], false));
        assert_eq!((p.leader, p.leader_epoch), (1, p0.leader_epoch + 1), "a replica left: epoch bump, same leader");
        // Done: cancelling now finds nothing.
        assert_eq!(code(m.apply(&reassign_cmd("t", None))), NO_REASSIGNMENT_IN_PROGRESS);
    }

    /// Moving the leader's replica away: on completion the first in-sync target replica leads.
    #[test]
    fn reassignment_moves_the_leader() {
        let mut m = upgraded(4);
        on_123(&mut m);
        m.apply(&reassign_cmd("t", Some(vec![4, 2, 3]))).unwrap();
        assert_eq!(part(&m, "t", 0).leader, 1);
        set_isr(&mut m, "t", vec![1, 2, 3, 4]).unwrap();
        let p = part(&m, "t", 0);
        assert_eq!((p.replicas.clone(), p.isr.clone(), p.leader), (vec![4, 2, 3], vec![2, 3, 4], 4));
        assert_eq!(p.leader_epoch, 1);
        assert_eq!(m.isr_changes, IsrChanges { shrinks: 1, expands: 1 }, "same-size ISR replacement");
    }

    /// A pure reorder completes at once; shrinking the replica count waits for every target
    /// replica to be in sync (PartitionReassignmentReplicasTest.testDoesNotCompleteReassignmentIfIsrDoesNotHaveAllTargetReplicas).
    #[test]
    fn reorder_and_shrink() {
        let mut m = upgraded(3);
        on_123(&mut m);
        m.apply(&reassign_cmd("t", Some(vec![3, 2, 1]))).unwrap();
        let p = part(&m, "t", 0);
        assert_eq!((p.replicas.clone(), p.reassigning(), p.leader), (vec![3, 2, 1], false, 1));
        // ISR [1, 3]; shrink to [1, 2]: 2 is not in sync, so it waits.
        set_isr(&mut m, "t", vec![1, 3]).unwrap();
        m.apply(&reassign_cmd("t", Some(vec![1, 2]))).unwrap();
        assert!(part(&m, "t", 0).reassigning());
        set_isr(&mut m, "t", vec![1, 2, 3]).unwrap();
        let p = part(&m, "t", 0);
        assert_eq!((p.replicas.clone(), p.isr.clone(), p.reassigning()), (vec![1, 2], vec![1, 2], false));
    }

    /// ReplicationControlManagerTest.testCancelReassignPartitions / PartitionReassignmentRevertTest:
    /// back to the original replicas, adding ones leave the ISR; a revert that would need an
    /// unclean election is refused.
    #[test]
    fn cancel_reassignment() {
        let mut m = upgraded(5);
        on_123(&mut m);
        m.apply(&reassign_cmd("t", Some(vec![1, 4, 5]))).unwrap();
        // 4 caught up (in the ISR) but 5 did not: still reassigning.
        set_isr(&mut m, "t", vec![1, 2, 3, 4]).unwrap();
        let before = part(&m, "t", 0);
        m.apply(&reassign_cmd("t", None)).unwrap();
        let p = part(&m, "t", 0);
        assert_eq!((p.replicas.clone(), p.isr.clone(), p.reassigning()), (vec![1, 2, 3], vec![1, 2, 3], false));
        assert_eq!(p.leader_epoch, before.leader_epoch + 1, "replicas 4 and 5 left: fenced by the epoch");
        assert_eq!(m.isr_changes, IsrChanges { shrinks: 1, expands: 1 });
        // Only adding replicas in sync: reverting would be unclean.
        m.apply(&reassign_cmd("t", Some(vec![4, 5, 1]))).unwrap();
        set_isr(&mut m, "t", vec![1, 4, 5]).unwrap(); // completes: [4, 5, 1]
        m.apply(&reassign_cmd("t", Some(vec![2, 3]))).unwrap();
        let p = part(&m, "t", 0);
        assert_eq!((p.adding.clone(), p.removing.clone()), (vec![2, 3], vec![1, 4, 5]));
        // 2 catches up, then every original replica dies: only an adding replica is in sync.
        set_isr(&mut m, "t", vec![1, 4, 5, 2]).unwrap();
        for n in [1, 4, 5] {
            m.apply(&Cmd::Fence { node: n }).unwrap();
        }
        assert_eq!((part(&m, "t", 0).leader, part(&m, "t", 0).isr), (2, vec![2]));
        assert_eq!(code(m.apply(&reassign_cmd("t", None))), INVALID_REPLICA_ASSIGNMENT);
    }

    /// validateManualPartitionAssignment and the other refusals; a refused command changes nothing.
    #[test]
    fn reassignment_validation() {
        let mut m = upgraded(3);
        on_123(&mut m);
        let before = m.clone();
        assert_eq!(code(m.apply(&reassign_cmd("t", Some(vec![])))), INVALID_REPLICA_ASSIGNMENT);
        assert_eq!(code(m.apply(&reassign_cmd("t", Some(vec![1, 2, 9])))), INVALID_REPLICA_ASSIGNMENT);
        assert_eq!(code(m.apply(&reassign_cmd("t", Some(vec![1, 2, 2])))), INVALID_REPLICA_ASSIGNMENT);
        assert_eq!(code(m.apply(&reassign_cmd("x", Some(vec![1])))), UNKNOWN_TOPIC_OR_PARTITION);
        let p9 = Cmd::Reassign { topic: "t".into(), partition: 9, target: None, allow_rf_change: true, drain: None };
        assert_eq!(code(m.apply(&p9)), UNKNOWN_TOPIC_OR_PARTITION);
        let rf = Cmd::Reassign {
            topic: "t".into(),
            partition: 0,
            target: Some(vec![1, 2]),
            allow_rf_change: false,
            drain: None,
        };
        assert_eq!(code(m.apply(&rf)), INVALID_REPLICATION_FACTOR);
        assert_eq!(code(m.apply(&reassign_cmd("t", None))), NO_REASSIGNMENT_IN_PROGRESS);
        assert_eq!(m, before);
        // Below metadata level 1 nothing new applies (an old binary could not read it).
        let mut old = cluster(3);
        on_123(&mut old);
        assert_eq!(code(old.apply(&reassign_cmd("t", Some(vec![3, 2, 1])))), UNSUPPORTED_VERSION);
        assert_eq!(code(old.apply(&elect("t", Election::Preferred))), UNSUPPORTED_VERSION);
        assert_eq!(code(old.apply(&Cmd::RemoveBroker { node: 3 })), UNSUPPORTED_VERSION);
        assert_eq!(code(m.apply(&Cmd::SetVersion { level: 0 })), UNSUPPORTED_VERSION, "never downgraded");
    }

    /// Reassignment onto a dead broker is accepted (it is registered) and waits; the dead
    /// broker can't join the ISR; a node dying mid-reassignment, even the leader, keeps the
    /// partition available from the ISR.
    #[test]
    fn reassignment_with_dead_nodes() {
        let mut m = upgraded(4);
        on_123(&mut m);
        m.apply(&Cmd::Fence { node: 4 }).unwrap();
        m.apply(&reassign_cmd("t", Some(vec![1, 2, 4]))).unwrap();
        assert_eq!(code(set_isr(&mut m, "t", vec![1, 2, 3, 4])), INELIGIBLE_REPLICA);
        // The leader dies mid-reassignment: 2 leads, the reassignment stays.
        m.apply(&Cmd::Fence { node: 1 }).unwrap();
        let p = part(&m, "t", 0);
        assert_eq!((p.leader, p.isr.clone(), p.reassigning()), (2, vec![2, 3], true));
        // 4 comes back and catches up: completes with the in-sync target replicas.
        m.apply(&Cmd::BrokerUp { node: 4, host: "h".into(), port: 1 }).unwrap();
        set_isr(&mut m, "t", vec![2, 3, 4]).unwrap();
        let p = part(&m, "t", 0);
        assert_eq!(
            (p.replicas.clone(), p.isr.clone(), p.leader, p.reassigning()),
            (vec![1, 2, 4], vec![2, 4], 2, false)
        );
    }

    /// ReplicationControlManagerTest.testPreferredElectionDoesNotTriggerUncleanElection /
    /// testElectUncleanLeaders and PartitionChangeBuilderTest.testElectLeader.
    #[test]
    fn preferred_and_unclean_elections() {
        let mut m = upgraded(3);
        on_123(&mut m);
        m.topics.get_mut("t").unwrap().configs.insert(MIN_ISR.into(), "1".into()); // unset: 2
        assert_eq!(code(m.apply(&elect("t", Election::Preferred))), ELECTION_NOT_NEEDED);
        m.apply(&Cmd::Fence { node: 1 }).unwrap();
        assert_eq!(part(&m, "t", 0).leader, 2);
        // 1 is back but not in the ISR yet: not available.
        m.apply(&Cmd::BrokerUp { node: 1, host: "h".into(), port: 1 }).unwrap();
        assert_eq!(code(m.apply(&elect("t", Election::Preferred))), PREFERRED_LEADER_NOT_AVAILABLE);
        set_isr(&mut m, "t", vec![2, 3, 1]).unwrap();
        let e = part(&m, "t", 0).leader_epoch;
        m.apply(&elect("t", Election::Preferred)).unwrap();
        assert_eq!((part(&m, "t", 0).leader, part(&m, "t", 0).leader_epoch), (1, e + 1));
        // Unclean: only when there is no leader, and then any live replica, ISR = [it].
        assert_eq!(code(m.apply(&elect("t", Election::Unclean))), ELECTION_NOT_NEEDED);
        for n in [2, 3, 1] {
            m.apply(&Cmd::Fence { node: n }).unwrap();
        }
        // Level 9: the ISR empties into the ELR (min ISR 1), 1 is the last known leader.
        assert_eq!(elr_state(&m, "t"), (NO_LEADER, vec![], vec![1], vec![1]));
        assert_eq!(code(m.apply(&elect("t", Election::Unclean))), ELIGIBLE_LEADERS_NOT_AVAILABLE);
        m.apply(&Cmd::BrokerUp { node: 3, host: "h".into(), port: 1 }).unwrap();
        assert_eq!(part(&m, "t", 0).leader, NO_LEADER, "3 is not in the ISR: no clean election");
        assert_eq!(code(m.apply(&elect("t", Election::Preferred))), PREFERRED_LEADER_NOT_AVAILABLE);
        m.apply(&elect("t", Election::Unclean)).unwrap();
        assert_eq!(elr_state(&m, "t"), (3, vec![3], vec![], vec![]));
    }

    /// Decommission: refused while the broker holds a replica (including one being added), then
    /// its registration goes and its heartbeats can't bring it back until it is admitted again.
    #[test]
    fn remove_broker() {
        let mut m = upgraded(4);
        on_123(&mut m);
        assert_eq!(code(m.apply(&Cmd::RemoveBroker { node: 3 })), INVALID_REQUEST);
        m.apply(&reassign_cmd("t", Some(vec![1, 2, 4]))).unwrap();
        assert_eq!(code(m.apply(&Cmd::RemoveBroker { node: 4 })), INVALID_REQUEST, "4 is being added");
        set_isr(&mut m, "t", vec![1, 2, 3, 4]).unwrap();
        m.apply(&Cmd::RemoveBroker { node: 3 }).unwrap();
        m.apply(&Cmd::RemoveBroker { node: 3 }).unwrap(); // idempotent
        assert!(!m.brokers.contains_key(&3) && m.removed.contains(&3));
        assert_eq!(code(m.apply(&Cmd::BrokerUp { node: 3, host: "h".into(), port: 1 })), INVALID_REQUEST);
        assert_eq!(code(m.apply(&reassign_cmd("t", Some(vec![1, 2, 3])))), INVALID_REPLICA_ASSIGNMENT);
        create(&mut m, "u", 3, 3).unwrap();
        assert!(m.topics["u"].parts.iter().all(|p| !p.replicas.contains(&3)), "nothing placed on it");
        m.apply(&Cmd::AdmitBroker { node: 3 }).unwrap();
        m.apply(&Cmd::BrokerUp { node: 3, host: "h".into(), port: 1 }).unwrap();
        assert!(m.live().contains(&3));
    }

    /// Level 9: request_percentage and controller_mutation_rate wait for every node on 0.7.
    #[test]
    fn new_quota_keys_need_level_9() {
        let mut m = Meta::default();
        m.apply(&Cmd::SetVersion { level: 8 }).unwrap();
        let set = |v| Cmd::AlterQuotas {
            ops: vec![([("user".into(), None)].into(), crate::quota::REQUEST_PERCENTAGE.into(), v)],
        };
        assert_eq!(set(Some(50.0)).level(), 9);
        let (code, msg) = m.apply(&set(Some(50.0))).unwrap_err();
        assert_eq!(code, INVALID_REQUEST);
        assert!(msg.contains("needs every node on 0.7"), "{msg}");
        assert_eq!(set(None).level(), 2, "removing one is always fine");
        m.apply(&Cmd::SetVersion { level: 9 }).unwrap();
        m.apply(&set(Some(50.0))).unwrap();
        assert_eq!(m.quotas[0].values[crate::quota::REQUEST_PERCENTAGE], 50.0);
    }

    /// Delegation tokens are level 9 (a 0.6 node would drop them) and kept without an HMAC.
    #[test]
    fn tokens_need_level_9() {
        use crate::auth::token::{Change, TokenInfo};
        let mut m = Meta::default();
        m.apply(&Cmd::SetVersion { level: 8 }).unwrap();
        assert!(!m.tokens_allowed());
        let info = TokenInfo {
            owner: "User:alice".into(),
            requester: "User:alice".into(),
            renewers: vec![],
            issue_ms: 1,
            expiry_ms: 2,
            max_ms: 3,
        };
        let put = Cmd::AlterTokens { change: Change::Put("t1".into(), info.clone()) };
        assert_eq!(put.level(), 9);
        m.apply(&Cmd::SetVersion { level: 9 }).unwrap();
        assert!(m.tokens_allowed());
        m.apply(&put).unwrap();
        assert_eq!(m.tokens["t1"], info);
        let json = serde_json::to_string(&m).unwrap();
        assert!(json.contains("\"tokens\"") && !json.contains("hmac"));
        m.apply(&Cmd::AlterTokens { change: Change::Remove(vec!["t1".into()]) }).unwrap();
        assert!(m.tokens.is_empty() && !serde_json::to_string(&m).unwrap().contains("\"tokens\""));
    }

    /// Level 8: a 0.5 node refuses the topic configs new in 0.6 (compression.*, flush.*:
    /// validate_config), so they stay out of the log, with INVALID_CONFIG, until every node runs
    /// 0.6 and the level is finalized. Other configs are not gated.
    #[test]
    fn new_topic_configs_need_level_8() {
        let mut m = cluster(3);
        m.apply(&Cmd::SetVersion { level: 7 }).unwrap();
        let with = |k: &str, v: &str| BTreeMap::from([(k.to_string(), v.to_string())]);
        let topic = |name: &str, configs| Cmd::CreateTopic {
            name: name.into(),
            id: Uuid::new_v4(),
            partitions: 1,
            replication_factor: 3,
            configs,
            assignment: vec![],
        };
        m.apply(&topic("plain", with("retention.ms", "5"))).unwrap();
        // Every config 0.6 accepts and 0.5 refuses (TOPIC_CONFIGS v0.5.0..0.6).
        for k in ["compression.type", "compression.gzip.level", "compression.zstd.level", "flush.messages", "flush.ms"]
        {
            let cmd = topic("z", with(k, "3"));
            assert_eq!(cmd.level(), 8);
            let (code, msg) = m.apply(&cmd).unwrap_err();
            assert_eq!(code, INVALID_CONFIG, "{msg}");
            assert!(msg.contains("needs every node on 0.6; finalize the upgrade first"), "{msg}");
            assert_eq!(m.level_error(&cmd).0, INVALID_CONFIG, "what Cluster::propose answers");
            assert_eq!(m.check_topic_configs(with(k, "3").keys()).unwrap_err().0, INVALID_CONFIG, "validate_only");
        }
        let flush = Cmd::SetConfigs { name: "plain".into(), configs: with("flush.messages", "1000") };
        assert_eq!(code(m.apply(&flush)), INVALID_CONFIG);
        let set = Cmd::SetConfigs { name: "plain".into(), configs: with("compression.type", "zstd") };
        assert_eq!(code(m.apply(&set)), INVALID_CONFIG);
        assert!(!m.topics.contains_key("z") && !m.topics["plain"].configs.contains_key("compression.type"));
        m.apply(&Cmd::SetVersion { level: 8 }).unwrap();
        m.apply(&topic("z", with("compression.type", "zstd"))).unwrap();
        m.apply(&set).unwrap();
        assert_eq!(m.topics["plain"].configs["compression.type"], "zstd");
        assert!(m.check_topic_configs(with("compression.zstd.level", "9").keys()).is_ok());
    }

    /// Rolling upgrades: an untouched level-0 state serializes exactly as before (no new keys),
    /// and an old snapshot loads with the new fields empty.
    #[test]
    fn new_fields_stay_invisible_until_used() {
        let mut m = cluster(3);
        create(&mut m, "t", 1, 3).unwrap();
        let json = serde_json::to_string(&m).unwrap();
        for key in ["version", "broker_configs", "removed", "adding", "removing", "quotas", "maintenance", "drains"] {
            assert!(!json.contains(key), "{key} in {json}");
        }
        let back: Meta = serde_json::from_str(&json).unwrap();
        assert_eq!(back, m);
        let q =
            Cmd::AlterQuotas { ops: vec![([("user".into(), None)].into(), "producer_byte_rate".into(), Some(1e6))] };
        assert_eq!(m.apply(&q).unwrap_err().0, UNSUPPORTED_VERSION, "client quotas need level 2");
        m.apply(&Cmd::SetVersion { level: 2 }).unwrap();
        m.apply(&q).unwrap();
        assert_eq!(m.quotas.len(), 1);
        m.apply(&Cmd::SetBrokerConfigs { broker: -1, configs: [("a".into(), "1".into())].into() }).unwrap();
        m.apply(&Cmd::SetBrokerConfigs { broker: 2, configs: [("a".into(), "2".into())].into() }).unwrap();
        assert_eq!(
            (m.broker_config(1, "a"), m.broker_config(2, "a"), m.broker_config(2, "b")),
            (Some("1"), Some("2"), None)
        );
        m.apply(&Cmd::SetBrokerConfigs { broker: 2, configs: Default::default() }).unwrap();
        assert_eq!(m.broker_config(2, "a"), Some("1"));
        assert_eq!(serde_json::from_slice::<Meta>(&serde_json::to_vec(&m).unwrap()).unwrap(), m);
    }

    #[test]
    fn delete_leaves_a_tombstone_and_state_round_trips() {
        let mut m = cluster(2);
        create(&mut m, "t", 2, 2).unwrap();
        let id = m.topics["t"].id;
        m.apply(&Cmd::SetConfigs { name: "t".into(), configs: [("retention.ms".into(), "5".into())].into() }).unwrap();
        assert_eq!(m.topics["t"].configs["retention.ms"], "5");
        m.apply(&Cmd::DeleteTopic { name: "t".into() }).unwrap();
        assert!(m.deleted.contains(&id) && !m.topics.contains_key("t"));
        assert_eq!(m.apply(&Cmd::DeleteTopic { name: "t".into() }).unwrap_err().0, UNKNOWN_TOPIC_OR_PARTITION);
        let json = serde_json::to_vec(&m).unwrap();
        assert_eq!(serde_json::from_slice::<Meta>(&json).unwrap(), m);
    }

    #[test]
    fn maintenance_transfers_leadership_without_removing_followers() {
        let mut m = upgraded(4);
        on_123(&mut m);
        let on = Cmd::Maintenance { node: 1, on: true };
        assert_eq!(m.retiring(&on), BTreeSet::from([1]));
        m.apply(&on).unwrap();
        let p = part(&m, "t", 0);
        assert_eq!((p.leader, p.leader_epoch, p.epoch), (2, 1, 1));
        assert_eq!(p.isr, [1, 2, 3]);
        assert_eq!(p.replicas, p.isr);
        assert_eq!(m.isr_changes, IsrChanges::default());
        assert_eq!(m.live(), [1, 2, 3, 4]);
        assert_eq!(m.eligible(), [2, 3, 4]);
        let snapshot = m.clone();
        m.apply(&on).unwrap();
        assert_eq!(code(m.apply(&Cmd::Maintenance { node: 2, on: true })), INVALID_REQUEST);
        assert_eq!(code(m.apply(&elect("t", Election::Preferred))), PREFERRED_LEADER_NOT_AVAILABLE);
        assert_eq!(code(m.apply(&reassign_cmd("t", Some(vec![4, 2, 3])))), INVALID_REPLICA_ASSIGNMENT);
        assert_eq!(m, snapshot);
        create(&mut m, "new", 3, 3).unwrap();
        m.apply(&Cmd::AddPartitions { name: "new".into(), total: 6, assignment: vec![] }).unwrap();
        assert!(m.topics["new"].parts.iter().all(|p| !p.replicas.contains(&1)));
        assert_eq!(m.assign(0, &[vec![2, 1]], None).unwrap_err().0, INVALID_REPLICA_ASSIGNMENT);
        assert_eq!(code(m.apply(&reassign_cmd("new", Some(vec![1, 2, 3])))), INVALID_REPLICA_ASSIGNMENT);
        m.apply(&Cmd::Fence { node: 1 }).unwrap();
        let mut m: Meta = serde_json::from_slice(&serde_json::to_vec(&m).unwrap()).unwrap();
        m.apply(&Cmd::BrokerUp { node: 1, host: "h".into(), port: 9001 }).unwrap();
        set_isr(&mut m, "t", vec![2, 3, 1]).unwrap();
        assert_eq!(m.maintenance, Some(1));
        assert_eq!(part(&m, "t", 0).leader, 2);
        m.apply(&Cmd::Maintenance { node: 1, on: false }).unwrap();
        m.apply(&elect("t", Election::Preferred)).unwrap();
        assert_eq!(part(&m, "t", 0).leader, 1);
    }

    #[test]
    fn maintenance_requires_an_alternate_isr_and_never_leads_even_unclean() {
        let mut m = upgraded(3);
        on_123(&mut m);
        set_isr(&mut m, "t", vec![1]).unwrap();
        let on = Cmd::Maintenance { node: 1, on: true };
        let old = m.clone();
        assert!(m.retiring(&on).is_empty());
        assert_eq!(code(m.apply(&on)), ELIGIBLE_LEADERS_NOT_AVAILABLE);
        assert_eq!(old, m);
        set_isr(&mut m, "t", vec![1, 2, 3]).unwrap();
        m.apply(&on).unwrap();
        for node in [2, 3] {
            m.apply(&Cmd::Fence { node }).unwrap();
        }
        assert_eq!(part(&m, "t", 0).leader, NO_LEADER);
        assert_eq!(code(m.apply(&elect("t", Election::Unclean))), ELIGIBLE_LEADERS_NOT_AVAILABLE);
        assert_eq!(code(m.apply(&on)), ELIGIBLE_LEADERS_NOT_AVAILABLE);
        m.apply(&Cmd::Maintenance { node: 1, on: false }).unwrap();
        assert_eq!(part(&m, "t", 0).leader, 1);
    }

    #[test]
    fn cancellation_fences_queued_moves_and_preserves_unrelated_reassignments() {
        let mut m = upgraded(4);
        on_123(&mut m);
        let d = Drain { token: Uuid::new_v4(), rate: 1024 };
        let start = Cmd::SetDrain { node: 2, drain: Some(d.clone()) };
        let movement = Cmd::Reassign {
            topic: "t".into(),
            partition: 0,
            target: Some(vec![1, 4, 3]),
            allow_rf_change: false,
            drain: Some((2, Some(d.token))),
        };
        let cancel = Cmd::Reassign {
            topic: "t".into(),
            partition: 0,
            target: None,
            allow_rf_change: false,
            drain: Some((2, None)),
        };
        m.version = 5;
        for cmd in [&movement, &cancel, &start, &Cmd::Maintenance { node: 1, on: true }] {
            assert_eq!(code(m.apply(cmd)), UNSUPPORTED_VERSION);
        }
        let legacy = reassign_cmd("t", None);
        assert!(!serde_json::to_string(&legacy).unwrap().contains("drain"));
        m.apply(&Cmd::SetVersion { level: 6 }).unwrap();
        m.apply(&start).unwrap();
        m.apply(&movement).unwrap();
        assert_eq!(part(&m, "t", 0).removing, [2]);
        let mut m: Meta = serde_json::from_slice(&serde_json::to_vec(&m).unwrap()).unwrap();
        m.apply(&Cmd::SetDrain { node: 2, drain: None }).unwrap();
        m.apply(&cancel).unwrap();
        assert!(m.drains.is_empty());
        assert!(m.brokers.contains_key(&2));
        assert!(part(&m, "t", 0).replicas.contains(&2));
        assert_eq!(code(m.apply(&movement)), INVALID_REQUEST);
        m.apply(&reassign_cmd("t", Some(vec![1, 2, 4]))).unwrap();
        assert_eq!(code(m.apply(&cancel)), NO_REASSIGNMENT_IN_PROGRESS);
        assert_eq!(part(&m, "t", 0).removing, [3]);
    }

    /// Level 9 (ELR on): topic `name`, one partition on `replicas` (the first leads),
    /// min.insync.replicas = `min`.
    fn elr_topic(m: &mut Meta, name: &str, replicas: Vec<i32>, min: usize) {
        m.apply(&Cmd::CreateTopic {
            name: name.into(),
            id: Uuid::new_v4(),
            partitions: 1,
            replication_factor: replicas.len() as i32,
            configs: BTreeMap::from([(MIN_ISR.into(), min.to_string())]),
            assignment: vec![replicas],
        })
        .unwrap();
    }

    fn fence(m: &mut Meta, nodes: &[i32]) {
        for node in nodes {
            m.apply(&Cmd::Fence { node: *node }).unwrap();
        }
    }

    fn up(m: &mut Meta, nodes: &[i32]) {
        for node in nodes {
            m.apply(&Cmd::BrokerUp { node: *node, host: "h".into(), port: 9000 + node }).unwrap();
        }
    }

    /// (leader, ISR, ELR, last known ELR) of `t`-0.
    fn elr_state(m: &Meta, t: &str) -> (i32, Vec<i32>, Vec<i32>, Vec<i32>) {
        let p = part(m, t, 0);
        (p.leader, p.isr, p.elr, p.last_known_elr)
    }

    /// ReplicationControlManagerTest.testEligibleLeaderReplicas_BrokerFence and
    /// PartitionChangeBuilderTest.testEligibleLeaderReplicas_IsrShrinkBelowMinISR: replicas leave
    /// the ISR for the ELR only once it is below min ISR; brokers coming back while the leader
    /// stays change nothing.
    #[test]
    fn elr_fills_below_min_isr() {
        let mut m = upgraded(4);
        elr_topic(&mut m, "t", vec![1, 2, 3, 4], 3);
        fence(&mut m, &[3]);
        assert_eq!(elr_state(&m, "t"), (1, vec![1, 2, 4], vec![], vec![]));
        fence(&mut m, &[4]);
        assert_eq!(elr_state(&m, "t"), (1, vec![1, 2], vec![4], vec![]));
        fence(&mut m, &[2]);
        assert_eq!(elr_state(&m, "t"), (1, vec![1], vec![2, 4], vec![]));
        let before = part(&m, "t", 0);
        up(&mut m, &[2, 3, 4]);
        assert_eq!(part(&m, "t", 0), before);
    }

    /// JBOD x ELR: a replica on an offline data dir leaves the ELR (a replaced disk's replica
    /// comes back empty under the same dir identity), so it is never elected from there, not
    /// even once the dir is reported back.
    #[test]
    fn offline_dir_replica_leaves_the_elr() {
        let mut m = upgraded(4);
        elr_topic(&mut m, "t", vec![1, 2, 3, 4], 3);
        fence(&mut m, &[3, 4, 2]);
        assert_eq!(elr_state(&m, "t"), (1, vec![1], vec![2, 4], vec![]));
        let dirs = |node, off: bool| Cmd::ReplicaDirs {
            node,
            offline: if off { vec![("t".into(), 0)] } else { vec![] },
            online: if off { vec![] } else { vec![("t".into(), 0)] },
        };
        up(&mut m, &[4]);
        m.apply(&dirs(4, true)).unwrap();
        assert_eq!(elr_state(&m, "t"), (1, vec![1], vec![2], vec![]));
        m.apply(&dirs(4, false)).unwrap();
        fence(&mut m, &[1]);
        // 4 is live and its dir is back, but it is in neither the ISR nor the ELR: no leader.
        let (leader, isr, elr, _) = elr_state(&m, "t");
        assert_eq!((leader, isr, elr), (NO_LEADER, vec![], vec![1, 2]));
    }

    /// ReplicationControlManagerTest.testEligibleLeaderReplicas_ShrinkAndExpandIsr and
    /// PartitionChangeBuilderTest.testEligibleLeaderReplicas_IsrExpandAboveMinISR /
    /// IsrAddNewMemberNotInELR: a leader's ISR change keeps the ELR while below min ISR and
    /// clears it once the ISR is back at min ISR.
    #[test]
    fn elr_follows_alter_isr() {
        let mut m = upgraded(4);
        elr_topic(&mut m, "t", vec![1, 2, 3, 4], 3);
        set_isr(&mut m, "t", vec![1]).unwrap();
        assert_eq!(elr_state(&m, "t"), (1, vec![1], vec![2, 3, 4], vec![]));
        set_isr(&mut m, "t", vec![1, 4]).unwrap();
        assert_eq!(elr_state(&m, "t"), (1, vec![1, 4], vec![2, 3], vec![]));
        set_isr(&mut m, "t", vec![1, 4, 2]).unwrap();
        assert_eq!(elr_state(&m, "t"), (1, vec![1, 4, 2], vec![], vec![]));
    }

    /// ReplicationControlManagerTest.testEligibleLeaderReplicas_CleanElection,
    /// PartitionChangeBuilderTest.testEligibleLeaderReplicas_ElrCanBeElected and
    /// IsrCanShrinkToZero: with the ISR empty, a live ELR member leads and becomes the ISR.
    #[test]
    fn elr_member_is_elected_when_the_isr_empties() {
        let mut m = upgraded(4);
        elr_topic(&mut m, "t", vec![1, 2, 3, 4], 3);
        fence(&mut m, &[2, 3, 4]);
        assert_eq!(elr_state(&m, "t"), (1, vec![1], vec![3, 4], vec![]));
        up(&mut m, &[3]);
        let epoch = part(&m, "t", 0).leader_epoch;
        fence(&mut m, &[1]);
        assert_eq!(elr_state(&m, "t"), (3, vec![3], vec![1, 4], vec![]));
        assert_eq!(part(&m, "t", 0).leader_epoch, epoch + 1);
        // Everyone gone: the ISR empties, the last leader is remembered.
        fence(&mut m, &[3]);
        assert_eq!(elr_state(&m, "t"), (NO_LEADER, vec![], vec![1, 3, 4], vec![3]));
    }

    /// ReplicationControlManagerTest.testEligibleLeaderReplicas_ShrinkToEmptyIsr: a clean
    /// shutdown (fencing) of the last ISR member puts it in the ELR and keeps it as the last
    /// known leader; it leads again when back.
    #[test]
    fn clean_shutdown_of_the_last_isr_member() {
        let mut m = upgraded(3);
        elr_topic(&mut m, "t", vec![1, 2, 3], 3);
        fence(&mut m, &[2, 3]);
        assert_eq!(elr_state(&m, "t"), (1, vec![1], vec![2, 3], vec![]));
        fence(&mut m, &[1]);
        assert_eq!(elr_state(&m, "t"), (NO_LEADER, vec![], vec![1, 2, 3], vec![1]));
        up(&mut m, &[1]);
        assert_eq!(elr_state(&m, "t"), (1, vec![1], vec![2, 3], vec![]));
    }

    /// The tests/elr.sh story: a replica that left the ISR while it was still at min ISR (so it
    /// may miss committed records) is never elected; an ELR member is, and the stale one joins
    /// its ISR later, which clears the ELR.
    #[test]
    fn stale_replica_outside_the_elr_is_never_elected() {
        let mut m = upgraded(3);
        elr_topic(&mut m, "t", vec![1, 2, 3], 2);
        fence(&mut m, &[2]);
        assert_eq!(elr_state(&m, "t"), (1, vec![1, 3], vec![], vec![]));
        fence(&mut m, &[3]);
        fence(&mut m, &[1]);
        assert_eq!(elr_state(&m, "t"), (NO_LEADER, vec![], vec![1, 3], vec![1]));
        up(&mut m, &[2]);
        assert_eq!(elr_state(&m, "t"), (NO_LEADER, vec![], vec![1, 3], vec![1]));
        assert_eq!(code(m.apply(&elect("t", Election::Preferred))), PREFERRED_LEADER_NOT_AVAILABLE);
        up(&mut m, &[3]);
        assert_eq!(elr_state(&m, "t"), (3, vec![3], vec![1], vec![]));
        set_isr(&mut m, "t", vec![3, 2]).unwrap();
        assert_eq!(elr_state(&m, "t"), (3, vec![3, 2], vec![], vec![]));
    }

    /// ReplicationControlManagerTest.testEligibleLeaderReplicas_UncleanShutdown and
    /// PartitionChangeBuilderTest.testEligibleLeaderReplicas_RemoveUncleanShutdownReplicasFromElr:
    /// an unclean shutdown takes a replica out of the ELR; the last ISR member shutting down
    /// uncleanly becomes the last known leader.
    #[test]
    fn unclean_shutdown_leaves_the_elr() {
        let mut m = upgraded(4);
        elr_topic(&mut m, "t", vec![1, 2, 3, 4], 3);
        m.topics.get_mut("t").unwrap().configs.insert("flush.messages".into(), "1000".into());
        fence(&mut m, &[2, 3, 4]);
        assert_eq!(elr_state(&m, "t"), (1, vec![1], vec![3, 4], vec![]));
        m.apply(&Cmd::UncleanShutdown { node: 4 }).unwrap();
        assert_eq!(elr_state(&m, "t"), (1, vec![1], vec![3], vec![]));
        m.apply(&Cmd::UncleanShutdown { node: 1 }).unwrap();
        assert_eq!(elr_state(&m, "t"), (NO_LEADER, vec![], vec![3], vec![1]));
        // Not on a node in no ISR or ELR: nothing changes.
        let before = m.clone();
        m.apply(&Cmd::UncleanShutdown { node: 2 }).unwrap();
        assert_eq!(m, before);
    }

    /// Level 15: a topic that fsyncs before every ack keeps a crashed replica in its ISR and ELR
    /// (its logs hold all it acked), so a whole-cluster crash leaves the partition electable;
    /// below level 15 the replica leaves as before (every node of a rolling upgrade agrees).
    #[test]
    fn unclean_shutdown_keeps_fsynced_replicas() {
        let mut m = upgraded(3);
        elr_topic(&mut m, "t", vec![1, 2, 3], 2);
        fence(&mut m, &[1, 2, 3]);
        let before = elr_state(&m, "t");
        for n in [1, 2, 3] {
            m.apply(&Cmd::UncleanShutdown { node: n }).unwrap();
        }
        assert_eq!(elr_state(&m, "t"), before);
        up(&mut m, &[2]);
        assert_ne!(m.topics["t"].parts[0].leader, NO_LEADER, "a replica that has the data leads again");

        let mut old = cluster(3);
        old.apply(&Cmd::SetVersion { level: LEVEL_14 }).unwrap();
        elr_topic(&mut old, "t", vec![1, 2, 3], 2);
        fence(&mut old, &[1, 2, 3]);
        let before = elr_state(&old, "t");
        old.apply(&Cmd::UncleanShutdown { node: 3 }).unwrap();
        assert_ne!(elr_state(&old, "t"), before, "below level 15 the replica leaves");
    }

    /// PartitionChangeBuilderTest.testEligibleLeaderReplicas_ElectLastKnownLeader /
    /// ElectLastKnownLeaderShouldFail / NotEligibleLastKnownLeader and
    /// EligibleLeaderReplicasIntegrationTest.testLastKnownLeaderShouldBeElectedIfEmptyElr: with
    /// ISR and ELR empty, only the last known leader may lead, once it is back.
    #[test]
    fn last_known_leader_is_elected_when_the_elr_empties() {
        let mut m = upgraded(3);
        elr_topic(&mut m, "t", vec![1, 2, 3], 2);
        m.topics.get_mut("t").unwrap().configs.insert("flush.messages".into(), "1000".into());
        fence(&mut m, &[2, 3, 1]);
        assert_eq!(elr_state(&m, "t"), (NO_LEADER, vec![], vec![1, 3], vec![1]));
        m.apply(&Cmd::UncleanShutdown { node: 3 }).unwrap();
        m.apply(&Cmd::UncleanShutdown { node: 1 }).unwrap();
        assert_eq!(elr_state(&m, "t"), (NO_LEADER, vec![], vec![], vec![1]));
        up(&mut m, &[2, 3]);
        assert_eq!(elr_state(&m, "t"), (NO_LEADER, vec![], vec![], vec![1]));
        up(&mut m, &[1]);
        assert_eq!(elr_state(&m, "t"), (1, vec![1], vec![], vec![]));
        // An ELR member alive wins over the last known leader (ElectLastKnownLeaderShouldFail).
        let mut m = upgraded(3);
        elr_topic(&mut m, "t", vec![1, 2, 3], 3);
        m.topics.get_mut("t").unwrap().configs.insert("flush.messages".into(), "1000".into());
        fence(&mut m, &[2, 3, 1]);
        m.apply(&Cmd::UncleanShutdown { node: 1 }).unwrap();
        assert_eq!(elr_state(&m, "t"), (NO_LEADER, vec![], vec![2, 3], vec![1]));
        up(&mut m, &[1]);
        assert_eq!(elr_state(&m, "t"), (NO_LEADER, vec![], vec![2, 3], vec![1]));
        up(&mut m, &[2]);
        assert_eq!(elr_state(&m, "t"), (2, vec![2], vec![3], vec![]));
    }

    /// ReplicationControlManagerTest.testElrsRemovedOnMinIsrUpdate and
    /// testElrsRemovedShouldNotBumpPartitionEpochIfNoChange.
    #[test]
    fn new_min_isr_clears_the_topics_elr() {
        let mut m = upgraded(3);
        elr_topic(&mut m, "foo", vec![1, 2, 3], 2);
        elr_topic(&mut m, "bar", vec![1, 2, 3], 2);
        elr_topic(&mut m, "baz", vec![1, 2, 3], 2);
        let baz = part(&m, "baz", 0).epoch;
        let set = |name: &str, min: &str| Cmd::SetConfigs {
            name: name.into(),
            configs: BTreeMap::from([(MIN_ISR.into(), min.into())]),
        };
        m.apply(&set("baz", "1")).unwrap();
        assert_eq!(part(&m, "baz", 0).epoch, baz);
        fence(&mut m, &[3, 1]);
        assert_eq!(elr_state(&m, "foo"), (2, vec![2], vec![1], vec![]));
        m.apply(&set("foo", "2")).unwrap();
        assert_eq!(elr_state(&m, "foo"), (2, vec![2], vec![1], vec![]), "same value");
        let epoch = part(&m, "foo", 0).epoch;
        m.apply(&set("foo", "1")).unwrap();
        assert_eq!((elr_state(&m, "foo"), part(&m, "foo", 0).epoch), ((2, vec![2], vec![], vec![]), epoch + 1));
        assert_eq!(elr_state(&m, "bar"), (2, vec![2], vec![1], vec![]));
    }

    /// Below level 9 ELR is off: the last ISR member stays (leaderless), no ELR fields are
    /// written (so a 0.6 node reads the same JSON), and UncleanShutdown is refused.
    #[test]
    fn elr_is_off_below_level_9() {
        let mut m = cluster(3);
        m.apply(&Cmd::SetVersion { level: LEVEL_8 }).unwrap();
        elr_topic(&mut m, "t", vec![1, 2, 3], 2);
        fence(&mut m, &[2, 3, 1]);
        assert_eq!(elr_state(&m, "t"), (NO_LEADER, vec![1], vec![], vec![]));
        assert_eq!(code(m.apply(&Cmd::UncleanShutdown { node: 1 })), UNSUPPORTED_VERSION);
        let json = serde_json::to_value(part(&m, "t", 0)).unwrap();
        assert!(json.get("elr").is_none() && json.get("last_known_elr").is_none(), "{json}");
        // A 0.7 image with ELR fields still loads (unknown to nothing) and round-trips.
        let mut m = upgraded(3);
        elr_topic(&mut m, "t", vec![1, 2, 3], 2);
        fence(&mut m, &[2, 3, 1]);
        let back: Meta = serde_json::from_slice(&serde_json::to_vec(&m).unwrap()).unwrap();
        assert_eq!(back, m);
    }

    /// `vayu cluster recover` keeps surviving ELR members (one leads when back) instead of an
    /// unclean election, and forgets dead ones.
    #[test]
    fn recover_keeps_surviving_elr() {
        let mut m = upgraded(4);
        elr_topic(&mut m, "t", vec![1, 2, 3], 2);
        fence(&mut m, &[2, 3, 1]);
        assert_eq!(elr_state(&m, "t"), (NO_LEADER, vec![], vec![1, 3], vec![1]));
        m.apply(&Cmd::Recover { dead: vec![1, 2] }).unwrap();
        let p = part(&m, "t", 0);
        assert_eq!(
            (p.leader, p.isr.clone(), p.elr.clone(), p.last_known_elr.clone()),
            (NO_LEADER, vec![], vec![3], vec![])
        );
        assert!(p.replicas.contains(&3) && p.replicas.contains(&4) && p.replicas.len() == 2, "{p:?}");
        up(&mut m, &[3]);
        assert_eq!(elr_state(&m, "t").0, 3);
    }
}
