// SPDX-License-Identifier: AGPL-3.0-only
// Copyright (c) 2026 Cubiconix Technologies Private Limited

//! Consumer group coordinator: FindCoordinator, the classic protocol (Join/Sync/Heartbeat/Leave),
//! the consumer protocol (KIP-848: ConsumerGroupHeartbeat, ConsumerGroupDescribe),
//! OffsetCommit/OffsetFetch, List/Describe/DeleteGroups. In a cluster the leader of a group's
//! partition of `__consumer_offsets` (`offsets.partition`) coordinates it.
//!
//! The state machine follows Apache Kafka's classic group coordinator
//! (group-coordinator/.../GroupMetadataManager.java `classicGroup*`, classic/ClassicGroup.java,
//! classic/ClassicGroupState.java): Empty -> PreparingRebalance -> CompletingRebalance -> Stable.
//! A parked JoinGroup/SyncGroup is a oneshot sender kept on the member (Kafka's response
//! futures); Kafka's timer keys (heartbeat, join, sync) are deadlines on the member/group,
//! fired by a background tick. Dead is never observable: deleted groups leave the map.
//!
//! Committed offsets and each group's membership as of its last rebalance are durable
//! (`offsets.rs`), so after a restart members keep their ids and generation, as in Kafka.
//!
//! Consumer-protocol groups (`consumer.rs`) and streams groups (`streams.rs`, KIP-1071) live
//! beside classic ones; a group id is one of them (`Registry`), and a classic group becomes a
//! consumer group when the first consumer-protocol member joins (online upgrade). An empty classic
//! group becomes a streams group when a streams member joins, and the reverse, as in Kafka.
//!
//! Layout: `state.rs` (classic), `consumer.rs` (consumer protocol, with `assignor.rs`) and
//! `streams.rs` (with `task_assignor.rs`) are the state machines (pure, no I/O); this file has the `Coordinator` (groups + timer task) and the
//! request handlers, which validate a request, take the groups lock, call into a state machine,
//! write the group's record if it changed (`store`) and await any parked reply.

mod assignor;
mod consumer;
pub(crate) mod offsets;
mod state;
mod streams;
mod task_assignor;

pub use consumer::{Config as ConsumerConfig, Migration};
pub use streams::Config as StreamsConfig;

use std::collections::{BTreeMap, HashMap, HashSet};
use std::path::Path;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use bytes::Bytes;
use kafka_protocol::messages::consumer_group_describe_response::DescribedGroup as ConsumerDescribedGroup;
use kafka_protocol::messages::consumer_group_heartbeat_response::{Assignment, TopicPartitions};
use kafka_protocol::messages::delete_groups_response::DeletableGroupResult;
use kafka_protocol::messages::describe_groups_response::{DescribedGroup, DescribedGroupMember};
use kafka_protocol::messages::find_coordinator_response::Coordinator as FoundCoordinator;
use kafka_protocol::messages::join_group_response::JoinGroupResponseMember;
use kafka_protocol::messages::leave_group_request::MemberIdentity;
use kafka_protocol::messages::leave_group_response::MemberResponse;
use kafka_protocol::messages::list_groups_response::ListedGroup;
use kafka_protocol::messages::offset_commit_response::{OffsetCommitResponsePartition, OffsetCommitResponseTopic};
use kafka_protocol::messages::offset_delete_response::{OffsetDeleteResponsePartition, OffsetDeleteResponseTopic};
use kafka_protocol::messages::offset_fetch_response::{
    OffsetFetchResponseGroup, OffsetFetchResponsePartition, OffsetFetchResponsePartitions, OffsetFetchResponseTopic,
    OffsetFetchResponseTopics,
};
use kafka_protocol::messages::txn_offset_commit_response::{
    TxnOffsetCommitResponsePartition, TxnOffsetCommitResponseTopic,
};
use kafka_protocol::messages::*;
use kafka_protocol::protocol::StrBytes;
use tokio::sync::oneshot;
use tokio::time::Instant;
use uuid::Uuid;

use crate::server::Broker;
use consumer::{ConsumerGroup, Topics};
use offsets::{Committed, GroupMeta, MemberMeta, Meta, Offsets, Stored};
use state::*;
use streams::StreamsGroup;

/// APIs this module answers, with advertised version ranges (what kafka-protocol 0.18 decodes;
/// exercised by compat/run.sh with kafka-clients 4.3, librdkafka 2.16, franz-go and kafkajs).
pub const SUPPORTED: &[(ApiKey, i16, i16)] = &[
    (ApiKey::FindCoordinator, 0, 6),
    (ApiKey::JoinGroup, 0, 9),
    (ApiKey::SyncGroup, 0, 5),
    (ApiKey::Heartbeat, 0, 4),
    (ApiKey::LeaveGroup, 0, 5),
    (ApiKey::OffsetCommit, 2, 9),
    (ApiKey::OffsetFetch, 1, 9),
    (ApiKey::ListGroups, 0, 5),
    (ApiKey::DescribeGroups, 0, 6),
    (ApiKey::DeleteGroups, 0, 2),
    (ApiKey::OffsetDelete, 0, 0),
    (ApiKey::TxnOffsetCommit, 0, 5),
    (ApiKey::ConsumerGroupHeartbeat, 0, 1),
    (ApiKey::ConsumerGroupDescribe, 0, 1),
    // v1 (KIP-1331, Kafka 4.5) is not offered yet.
    (ApiKey::StreamsGroupHeartbeat, 0, 0),
    (ApiKey::StreamsGroupDescribe, 0, 0),
];

/// The streams group APIs, offered only once every node serves them (`server::streams_groups`).
pub const STREAMS_APIS: &[ApiKey] = &[ApiKey::StreamsGroupHeartbeat, ApiKey::StreamsGroupDescribe];

/// The `streams.version` feature level: 1 = streams groups are enabled (Kafka's StreamsVersion).
pub const STREAMS_FEATURE: (&str, i16) = ("streams.version", 1);

/// The `group.version` feature level: 1 = the consumer protocol is enabled (Kafka's GroupVersion).
pub const GROUP_VERSION: i16 = 1;

const UNKNOWN_TOPIC_OR_PARTITION: i16 = 3;
const OFFSET_METADATA_TOO_LARGE: i16 = 12;
const COORDINATOR_LOAD_IN_PROGRESS: i16 = 14;
const COORDINATOR_NOT_AVAILABLE: i16 = 15;
pub(crate) const NOT_COORDINATOR: i16 = 16;
const ILLEGAL_GENERATION: i16 = 22;
const INCONSISTENT_GROUP_PROTOCOL: i16 = 23;
const INVALID_GROUP_ID: i16 = 24;
const UNKNOWN_MEMBER_ID: i16 = 25;
const INVALID_SESSION_TIMEOUT: i16 = 26;
const REBALANCE_IN_PROGRESS: i16 = 27;
const INVALID_REQUEST: i16 = 42;
const NON_EMPTY_GROUP: i16 = 68;
const GROUP_ID_NOT_FOUND: i16 = 69;
const GROUP_SUBSCRIBED_TO_TOPIC: i16 = 86;
const MEMBER_ID_REQUIRED: i16 = 79;
const FENCED_INSTANCE_ID: i16 = 82;
const UNSTABLE_OFFSET_COMMIT: i16 = 88;
const UNSUPPORTED_VERSION: i16 = 35;
const NOT_LEADER_OR_FOLLOWER: i16 = 6;

// Kafka's defaults (GroupCoordinatorConfig.java).
const MIN_SESSION_MS: i32 = 6_000;
const MAX_SESSION_MS: i32 = 1_800_000;
const INITIAL_REBALANCE_DELAY: Duration = Duration::from_secs(3);
const NEW_MEMBER_JOIN_TIMEOUT: Duration = Duration::from_secs(300);
const OFFSET_METADATA_MAX: usize = 4096;
/// Timer resolution for session / rebalance timeouts.
const TICK: Duration = Duration::from_millis(100);

fn s(x: &str) -> StrBytes {
    StrBytes::from_string(x.to_string())
}

fn ms(v: i32) -> Duration {
    Duration::from_millis(v.max(0) as u64)
}

/// Every group this node coordinates, by type; a group id is in at most one map.
// Limit: one lock for every group; shard by group id if coordination becomes the bottleneck
#[derive(Default)]
struct Registry {
    classic: HashMap<String, Group>,
    consumer: HashMap<String, ConsumerGroup>,
    streams: HashMap<String, StreamsGroup>,
}

type Groups = Mutex<Registry>;

pub struct Coordinator {
    groups: Arc<Groups>,
    offsets: Arc<Offsets>,
    /// Cluster mode: the partitions of `__consumer_offsets` whose groups are loaded here, with
    /// the leader epoch they were loaded in.
    loaded: Mutex<HashMap<i32, i32>>,
    /// Share groups (KIP-932), see share.rs.
    pub shares: crate::share::Shares,
    cfg: std::sync::OnceLock<ConsumerConfig>,
    streams_cfg: std::sync::OnceLock<StreamsConfig>,
}

/// Writes the group's metadata record if its state machine asked for one (`Group::take_store`,
/// `ConsumerGroup::take_snapshot`), then lets the group go on. The snapshot is taken as this
/// write queues, so records land in the order their snapshots were taken.
async fn store(groups: &Arc<Groups>, offsets: &Offsets, group: String) -> Result<(), i16> {
    let mut generation = None;
    let snapshot = || {
        let mut gs = groups.lock().unwrap();
        if let Some(g) = gs.classic.get_mut(&group) {
            g.queued = false;
            let (gen_id, meta) = g.take_store()?;
            generation = Some(gen_id);
            return Some(Meta::Classic(meta));
        }
        if let Some(g) = gs.streams.get_mut(&group) {
            return Some(Meta::Consumer(g.take_snapshot()?));
        }
        let snapshot = gs.consumer.get_mut(&group)?.take_snapshot()?;
        Some(Meta::Consumer(snapshot))
    };
    // Not durable: dirty again before any later write decides, so the next heartbeat (whose
    // change was in the snapshot) writes it again instead of answering at once.
    let (gs, id) = (groups.clone(), group.clone());
    let failed = move || {
        let mut gs = gs.lock().unwrap();
        let group = id;
        if let Some(g) = gs.consumer.get_mut(&group) {
            g.dirty = true;
        }
        if let Some(g) = gs.streams.get_mut(&group) {
            g.dirty = true;
        }
    };
    let res = offsets.store_with(&group, snapshot, failed).await;
    if let Err(e) = &res {
        tracing::warn!("group {group}: storing its metadata failed: {e}");
    }
    if let Some(gen_id) = generation
        && let Some(g) = groups.lock().unwrap().classic.get_mut(&group)
    {
        g.stored(gen_id, res.is_ok(), Instant::now());
    }
    // Kafka maps a failed append to NOT_COORDINATOR (appendGroupMetadataErrorToResponseError).
    res.map(|_| ()).map_err(|_| NOT_COORDINATOR)
}

/// The groups of coordinator partition `p` as loaded from their records; those that only hold
/// offsets come back Empty classic groups.
fn restore(offsets: &Offsets, p: i32, cfg: &ConsumerConfig, scfg: &StreamsConfig, now: Instant) -> Registry {
    let mut r = Registry::default();
    for (id, stored) in offsets.groups(p) {
        match stored {
            Stored::None => drop(r.classic.insert(id, Group::new())),
            Stored::Classic(m) => drop(r.classic.insert(id, Group::restore(m, now))),
            // A streams group's record is a consumer group record with a `streams` wrapper.
            Stored::Consumer(snapshot) => match StreamsGroup::restore(&snapshot, scfg, now) {
                Some(g) => drop(r.streams.insert(id, g)),
                None => match ConsumerGroup::restore(&snapshot, cfg, now) {
                    Some(g) => drop(r.consumer.insert(id, g)),
                    None => tracing::error!("group {id}: unreadable consumer group record, skipped"),
                },
            },
        }
    }
    r
}

impl Coordinator {
    /// Loads committed offsets and starts the timer task (needs a tokio runtime).
    pub fn open(dir: &Path) -> anyhow::Result<Coordinator> {
        let offsets = Arc::new(Offsets::open(dir)?);
        // Session timeouts restart from now; `configure` comes right after, before any request.
        let groups = Arc::new(Mutex::new(restore(
            &offsets,
            0,
            &ConsumerConfig::default(),
            &StreamsConfig::default(),
            Instant::now(),
        )));
        let weak = Arc::downgrade(&groups);
        let weak_offsets = Arc::downgrade(&offsets);
        // Limit: fixed 100 ms tick scans every group; a timer wheel if groups number in the 100ks
        tokio::spawn(async move {
            let mut every = tokio::time::interval(TICK);
            every.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
            loop {
                every.tick().await;
                let (Some(groups), Some(offsets)) = (weak.upgrade(), weak_offsets.upgrade()) else { return };
                let now = Instant::now();
                let mut stores = vec![];
                {
                    let mut gs = groups.lock().unwrap();
                    for (id, g) in gs.classic.iter_mut() {
                        g.tick(now);
                        if g.store && !std::mem::replace(&mut g.queued, true) {
                            stores.push(id.clone());
                        }
                    }
                    for (id, g) in gs.consumer.iter_mut() {
                        g.tick(now);
                        if g.dirty && !std::mem::replace(&mut g.queued, true) {
                            stores.push(id.clone());
                        }
                    }
                    for (id, g) in gs.streams.iter_mut() {
                        g.tick(now);
                        if g.dirty && !std::mem::replace(&mut g.queued, true) {
                            stores.push(id.clone());
                        }
                    }
                }
                for id in stores {
                    let (groups, offsets) = (groups.clone(), offsets.clone());
                    tokio::spawn(async move { store(&groups, &offsets, id).await });
                }
            }
        });
        Ok(Coordinator {
            groups,
            offsets,
            loaded: Mutex::new(HashMap::new()),
            cfg: std::sync::OnceLock::new(),
            streams_cfg: std::sync::OnceLock::new(),
            shares: Default::default(),
        })
    }

    /// Sets the consumer protocol settings (`group.consumer.*`); once, before serving.
    pub fn configure(&self, cfg: ConsumerConfig) {
        let _ = self.cfg.set(cfg);
    }

    fn cfg(&self) -> &ConsumerConfig {
        self.cfg.get_or_init(ConsumerConfig::default)
    }

    /// Sets the streams group settings (`group.streams.*`); once, before serving.
    pub fn configure_streams(&self, cfg: StreamsConfig) {
        let _ = self.streams_cfg.set(cfg);
    }

    fn streams_cfg(&self) -> &StreamsConfig {
        self.streams_cfg.get_or_init(StreamsConfig::default)
    }

    /// Cluster mode: route records to the replicated partitions; nothing is served until loaded.
    pub fn set_sink(&self, sink: crate::cluster::Sink) {
        self.offsets.set_sink(sink);
        *self.groups.lock().unwrap() = Registry::default();
    }

    /// Cluster mode: the partition count of `__consumer_offsets`.
    pub fn set_partitions(&self, n: i32) {
        self.offsets.set_partitions(n);
    }

    /// Cluster mode: this node became coordinator of partition `p` (its leader in `epoch`): load
    /// its groups and offsets from the partition's records.
    pub fn load(&self, p: i32, frames: &[u8], epoch: i32) {
        self.offsets.reload(p, frames, epoch);
        let loaded = restore(&self.offsets, p, self.cfg(), self.streams_cfg(), Instant::now());
        let n = loaded.classic.len() + loaded.consumer.len() + loaded.streams.len();
        {
            let mut groups = self.groups.lock().unwrap();
            groups.retain(|id| self.offsets.partition(id) != p);
            groups.classic.extend(loaded.classic);
            groups.consumer.extend(loaded.consumer);
            groups.streams.extend(loaded.streams);
        }
        tracing::info!(
            "group coordinator: loaded {n} groups from {}-{p} (leader epoch {epoch})",
            crate::cluster::OFFSETS_TOPIC
        );
        self.loaded.lock().unwrap().insert(p, epoch);
    }

    /// Cluster mode: no longer coordinator of partition `p`; its parked joins are dropped
    /// (clients find the new coordinator).
    pub fn unload(&self, p: i32) {
        if self.loaded.lock().unwrap().remove(&p).is_some() {
            self.groups.lock().unwrap().retain(|id| self.offsets.partition(id) != p);
            self.offsets.unload(p);
            tracing::info!("group coordinator: {}-{p} moved to another node", crate::cluster::OFFSETS_TOPIC);
        }
    }

    /// A transaction marker for offsets partition `p` (Kafka: GroupCoordinator.completeTransaction):
    /// the producer's pending transactional commits there apply or are dropped. Err is the error
    /// for the marker's sender: this node is not its (loaded) coordinator, or the write failed.
    pub async fn complete_txn(
        &self,
        b: &Broker,
        pid: i64,
        epoch: i16,
        tv2: bool,
        commit: bool,
        p: i32,
    ) -> Result<(), i16> {
        if partition_not_served(b, p).is_some() {
            return Err(NOT_LEADER_OR_FOLLOWER);
        }
        match self.offsets.end_txn(pid, epoch, tv2, commit, p).await {
            Ok(0) => Ok(()),
            Ok(code) => Err(code),
            Err(e) => {
                tracing::warn!("ending transaction of producer {pid} in the offsets log: {e}");
                Err(NOT_LEADER_OR_FOLLOWER)
            }
        }
    }

    /// The leader epoch partition `p` was loaded in, if it is loaded here.
    pub fn loaded_epoch(&self, p: i32) -> Option<i32> {
        self.loaded.lock().unwrap().get(&p).copied()
    }

    /// Every partition loaded here, with its leader epoch.
    pub(crate) fn loaded(&self) -> HashMap<i32, i32> {
        self.loaded.lock().unwrap().clone()
    }

    pub(crate) fn offsets(&self) -> &Offsets {
        &self.offsets
    }

    /// A classic, consumer-protocol or streams group of this id exists (a share group can't take
    /// its id).
    pub(crate) fn has_group(&self, group: &str) -> bool {
        let g = self.groups.lock().unwrap();
        g.classic.contains_key(group) || g.consumer.contains_key(group) || g.streams.contains_key(group)
    }
}

/// Cluster mode: the error for a request about `group` this node can't serve now (Kafka's
/// NOT_COORDINATOR / COORDINATOR_LOAD_IN_PROGRESS); None when it is the group's loaded coordinator.
pub(crate) fn not_serving(b: &Broker, group: &str) -> Option<i16> {
    b.cluster.as_ref()?;
    partition_not_served(b, b.groups.offsets.partition(group))
}

/// The `__consumer_offsets` partition of a group, from cluster metadata (None: the topic does not
/// exist yet); 0 on a single node.
pub(crate) fn offsets_partition(b: &Broker, group: &str) -> Option<i32> {
    match &b.cluster {
        None => Some(0),
        Some(c) => c.topic_info(crate::cluster::OFFSETS_TOPIC).map(|(_, n)| crate::cluster::partition_for(group, n)),
    }
}

/// `not_serving` for coordinator partition `p`.
pub(crate) fn partition_not_served(b: &Broker, p: i32) -> Option<i16> {
    b.cluster.as_ref()?;
    match b.store.replica_role(crate::cluster::OFFSETS_TOPIC, p) {
        Some((crate::data::Role::Leader, e)) if b.groups.loaded_epoch(p) == Some(e) => None,
        Some((crate::data::Role::Leader, _)) => Some(COORDINATOR_LOAD_IN_PROGRESS),
        _ => Some(NOT_COORDINATOR),
    }
}

/// How a JoinGroup was taken: parked in a classic group, or answered by a consumer group (to send
/// once its record is written).
enum Joined {
    Parked(oneshot::Receiver<JoinGroupResponse>),
    Answered(JoinGroupResponse),
}

impl Coordinator {
    /// Writes the group's metadata record if a state change asked for one.
    async fn persist(&self, group: &str) -> Result<(), i16> {
        store(&self.groups, &self.offsets, group.to_string()).await
    }

    /// Drops every group's committed offsets of a deleted topic (admin::delete_topic).
    pub async fn delete_topic_offsets(&self, topic: &str) -> std::io::Result<()> {
        self.offsets.delete_topic(topic).await
    }

    /// Cluster mode: drops the offsets of deleted topics in every partition loaded here
    /// (`Offsets::drop_deleted`). Err: a write failed; the caller retries on its next pass.
    pub async fn drop_deleted_topics(&self, live: &HashMap<String, uuid::Uuid>) -> std::io::Result<()> {
        let loaded: Vec<i32> = self.loaded.lock().unwrap().keys().copied().collect();
        for p in loaded {
            self.offsets.drop_deleted(p, live).await?;
        }
        Ok(())
    }

    fn join(&self, r: JoinGroupRequest, version: i16, client: (String, String), topics: &dyn Fn() -> Topics) -> Joined {
        let (tx, rx) = oneshot::channel();
        let group_id = r.group_id.0.to_string();
        let member_id = r.member_id.to_string();
        if group_id.is_empty() {
            return Joined::Answered(join_err(INVALID_GROUP_ID, &member_id));
        }
        if !(MIN_SESSION_MS..=MAX_SESSION_MS).contains(&r.session_timeout_ms) {
            return Joined::Answered(join_err(INVALID_SESSION_TIMEOUT, &member_id));
        }
        let j = Join {
            member_id,
            instance_id: r.group_instance_id.map(|i| i.to_string()),
            protocol_type: r.protocol_type.to_string(),
            protocols: r.protocols.into_iter().map(|p| (p.name.to_string(), p.metadata)).collect(),
            session: ms(r.session_timeout_ms),
            // v0 has no rebalance timeout; Kafka uses the session timeout (JoinGroupRequest.java).
            rebalance: ms(if version == 0 { r.session_timeout_ms } else { r.rebalance_timeout_ms }),
            client_id: client.0,
            client_host: client.1,
        };
        let now = Instant::now();
        let cfg = self.cfg();
        let mut guard = self.groups.lock().unwrap();
        let groups = &mut *guard;
        // GroupMetadataManager.getOrMaybeCreateClassicGroup: an empty streams group becomes a
        // classic group, a non-empty one refuses.
        if let Some(sg) = groups.streams.get(&group_id) {
            if !sg.members.is_empty() {
                return Joined::Answered(join_err(INCONSISTENT_GROUP_PROTOCOL, &j.member_id));
            }
            groups.streams.remove(&group_id);
            tracing::info!("group {group_id}: empty streams group converted to a classic group");
        }
        if let Some(cg) = groups.consumer.get_mut(&group_id) {
            if cg.can_downgrade(cfg) {
                // An empty consumer group becomes a classic one (maybeDeleteEmptyConsumerGroup).
                groups.consumer.remove(&group_id);
                tracing::info!("group {group_id}: empty consumer group converted to a classic group");
            } else if cfg.migration == Migration::Disabled {
                return Joined::Answered(join_err(INCONSISTENT_GROUP_PROTOCOL, &j.member_id));
            } else {
                let resp = cg.join_classic(&j, version, &topics(), cfg, now);
                return Joined::Answered(resp.unwrap_or_else(|(code, _)| join_err(code, &j.member_id)));
            }
        }
        // Only an unknown member id creates a group (getOrMaybeCreateClassicGroup).
        if !groups.classic.contains_key(&group_id) && !j.member_id.is_empty() {
            return Joined::Answered(join_err(UNKNOWN_MEMBER_ID, &j.member_id));
        }
        let g = groups.classic.entry(group_id).or_insert_with(Group::new);
        if j.member_id.is_empty() {
            g.join_new(j, version, tx, now)
        } else {
            g.join_existing(j, tx, now)
        }
        Joined::Parked(rx)
    }
}

impl Registry {
    /// GroupMetadataManager.consumerGroupHeartbeat: a leave, or a heartbeat to the consumer
    /// group, creating it (or upgrading a classic group) when a member joins.
    fn consumer_heartbeat(
        &mut self,
        group: &str,
        r: consumer::Heartbeat,
        topics: &Topics,
        describable: &dyn Fn(&str) -> bool,
        cfg: &ConsumerConfig,
        now: Instant,
    ) -> Result<consumer::HeartbeatOk, consumer::Error> {
        let not_found = || (GROUP_ID_NOT_FOUND, format!("group {group} is not a consumer group"));
        if self.streams.contains_key(group) {
            return Err((GROUP_ID_NOT_FOUND, format!("Group {group} is not a consumer group.")));
        }
        if r.epoch == consumer::LEAVE_EPOCH || r.epoch == consumer::STATIC_LEAVE_EPOCH {
            let g = self.consumer.get_mut(group).ok_or_else(not_found)?;
            return g.leave(&r.member_id, r.instance_id.as_deref(), r.epoch);
        }
        if let Some(g) = self.consumer.get_mut(group) {
            return g.heartbeat(r, topics, describable, cfg, now);
        }
        if r.epoch != 0 {
            return Err(not_found());
        }
        // getOrMaybeCreateConsumerGroup: a new group, or one converted from a classic group. It
        // replaces the classic group only once the joining member was accepted.
        let mut g = match self.classic.get(group) {
            Some(c) if !c.members.is_empty() && !cfg.upgrade() => {
                return Err((
                    GROUP_ID_NOT_FOUND,
                    format!("cannot upgrade classic group {group}: online upgrade is disabled"),
                ));
            }
            Some(c) if !c.members.is_empty() => ConsumerGroup::from_classic(c, topics, cfg, now)?,
            _ => ConsumerGroup::default(),
        };
        let ok = g.heartbeat(r, topics, describable, cfg, now)?;
        if let Some(mut c) = self.classic.remove(group) {
            c.fail_parked(REBALANCE_IN_PROGRESS);
            tracing::info!(
                "group {group}: converted from a classic group ({} members) to a consumer group",
                c.members.len()
            );
        }
        g.dirty = true;
        self.consumer.insert(group.to_string(), g);
        Ok(ok)
    }

    /// GroupMetadataManager.streamsGroupHeartbeat: a leave (`leave`: epoch -1/-2 with the
    /// shutdown flag), or a heartbeat creating the group when a member joins. An empty classic
    /// group (offsets only) becomes a streams group, as getOrCreateStreamsGroup.
    fn streams_heartbeat(
        &mut self,
        group: &str,
        r: streams::Heartbeat,
        topics: &Topics,
        cfg: &StreamsConfig,
        now: Instant,
    ) -> Result<streams::HeartbeatOk, streams::Error> {
        let not_streams = || (GROUP_ID_NOT_FOUND, format!("Group {group} is not a streams group."));
        let not_found = || (GROUP_ID_NOT_FOUND, format!("Streams group {group} not found."));
        if self.consumer.contains_key(group) || self.classic.get(group).is_some_and(|c| c.state != State::Empty) {
            return Err(not_streams());
        }
        if r.epoch == streams::LEAVE_EPOCH || r.epoch == streams::STATIC_LEAVE_EPOCH {
            let g = self.streams.get_mut(group).ok_or_else(not_found)?;
            let epoch = g.leave(&r.member_id, r.instance_id.as_deref(), r.epoch, r.shutdown_application)?;
            return Ok(streams::HeartbeatOk {
                member_id: r.member_id,
                epoch,
                assignment: None,
                status: vec![],
                endpoint_epoch: 0,
                endpoints: None,
                to_create: vec![],
            });
        }
        // Applied to a copy, kept only if the heartbeat succeeds (Kafka drops the records of a
        // failed one).
        // Limit: copies the group per heartbeat; apply in place with an undo log if groups get large
        let mut g = match self.streams.get(group) {
            Some(g) => g.clone(),
            None if r.epoch == 0 => StreamsGroup::new(),
            None => return Err(not_found()),
        };
        let ok = g.heartbeat(r, topics, cfg, now)?;
        if self.classic.remove(group).is_some() {
            tracing::info!("group {group}: empty classic group converted to a streams group");
        }
        self.streams.insert(group.to_string(), g);
        Ok(ok)
    }
}

// ---------------------------------------------------------------------------
// API handlers

pub async fn find_coordinator(b: &Broker, r: FindCoordinatorRequest, v: i16) -> FindCoordinatorResponse {
    // Group (0) and transaction (1) keys: share groups (2) aren't supported, and Kafka answers an
    // unsupported key type with INVALID_REQUEST (KafkaApis.getCoordinator), which clients don't retry.
    // A cluster: the leader of a group's partition of __consumer_offsets coordinates it, the
    // leader of a transactional id's partition of __transaction_state coordinates that (each topic
    // created on first use, as Kafka does); until it has a leader clients retry
    // COORDINATOR_NOT_AVAILABLE.
    let lookup = |key: &str| {
        let topic = match r.key_type {
            0 => crate::cluster::OFFSETS_TOPIC,
            1 => crate::txn::TXN_TOPIC,
            _ => return (INVALID_REQUEST, -1, String::new(), -1),
        };
        let found = match &b.cluster {
            Some(c) => c.coordinator(topic, key).or_else(|| {
                ensure_topic(c, topic);
                None
            }),
            None => Some((b.node_id, b.host.clone(), b.port)),
        };
        match found {
            Some((node, host, port)) => (0, node, host, port),
            None => (COORDINATOR_NOT_AVAILABLE, -1, String::new(), -1),
        }
    };
    let msg = |code| match code {
        0 => None,
        COORDINATOR_NOT_AVAILABLE => Some(s("the coordinator is not available yet")),
        _ => Some(s("only group and transaction coordinators are supported")),
    };
    if v < 4 {
        let (code, node, host, port) = lookup(&r.key);
        return FindCoordinatorResponse::default()
            .with_error_code(code)
            .with_error_message(msg(code))
            .with_node_id(BrokerId(node))
            .with_host(s(&host))
            .with_port(port);
    }
    let coordinators = r
        .coordinator_keys
        .iter()
        .map(|key| {
            let (code, node, host, port) = lookup(key);
            FoundCoordinator::default()
                .with_key(key.clone())
                .with_node_id(BrokerId(node))
                .with_host(s(&host))
                .with_port(port)
                .with_error_code(code)
                .with_error_message(msg(code))
        })
        .collect();
    FindCoordinatorResponse::default().with_coordinators(coordinators)
}

/// Creates a coordinator topic (`__consumer_offsets`, `__transaction_state`) at the cluster's
/// default replication factor on the first lookup with enough live brokers: with
/// `COORDINATOR_PARTITIONS` once every node runs metadata level 5. A new cluster starts there
/// (`Cluster::found`); a cluster that stays below it (a 0.3 node during a rolling upgrade) gets 1
/// partition after `WAIT`. The count never changes once created, as in Kafka.
pub(crate) fn ensure_topic(c: &Arc<crate::cluster::Cluster>, topic: &'static str) {
    static STARTED: Mutex<Vec<&str>> = Mutex::new(vec![]);
    // Kafka's DefaultAutoTopicCreationManager.creatableTopic uses the configured factor.
    // Wait locally to avoid repeated proposals during startup. Pass the factor explicitly
    // too: if a broker is fenced before placement, the controller must reject the create.
    if c.topic_info(topic).is_some() || !c.default_rf_available() {
        return;
    }
    {
        let mut started = STARTED.lock().unwrap();
        if started.contains(&topic) {
            return;
        }
        started.push(topic);
    }
    const WAIT: Duration = Duration::from_secs(30);
    let c = c.clone();
    tokio::spawn(async move {
        let since = Instant::now();
        while !c.meta().partitioned_coordinators() && since.elapsed() < WAIT {
            tokio::time::sleep(Duration::from_millis(250)).await;
        }
        let n = if c.meta().partitioned_coordinators() { crate::cluster::COORDINATOR_PARTITIONS } else { 1 };
        // Kept until the coordinator compacts it (a snapshot, then DeleteRecords: coord_log.rs).
        let cfg = [("retention.ms".to_string(), "-1".to_string())].into();
        if let Err((code, msg)) = c.create_topic(topic, n, c.default_rf, cfg).await {
            tracing::warn!(
                "creating {topic} ({n} partitions, replication factor {}) failed: {code} {msg}",
                c.default_rf
            );
        }
        STARTED.lock().unwrap().retain(|t| *t != topic);
    });
}

/// `client`: the request header's client id and "/" + the peer address (DescribeGroups shows them).
pub async fn join_group(b: &Broker, r: JoinGroupRequest, v: i16, client: (String, String)) -> JoinGroupResponse {
    if let Some(code) = not_serving(b, &r.group_id) {
        let mut resp = join_err(code, &r.member_id);
        if v < 7 {
            resp.protocol_name = Some(s(""));
        }
        return resp;
    }
    let group = r.group_id.to_string();
    if crate::share::is_share_group(b, &group) {
        let mut resp = join_err(INCONSISTENT_GROUP_PROTOCOL, &r.member_id);
        if v < 7 {
            resp.protocol_name = Some(s(""));
        }
        return resp;
    }
    let member = r.member_id.to_string();
    let joined = b.groups.join(r, v, client, &|| Topics::new(b.topic_infos()));
    let stored = b.groups.persist(&group).await;
    let mut resp = match joined {
        Joined::Parked(rx) => match (rx.await, stored) {
            (Ok(resp), Err(code)) if resp.error_code == 0 => join_err(code, &member),
            (resp, _) => resp.unwrap_or_else(|_| join_err(UNKNOWN_MEMBER_ID, "")),
        },
        Joined::Answered(resp) => match stored {
            Ok(()) => resp,
            Err(code) => join_err(code, &member),
        },
    };
    if v < 7 && resp.protocol_name.is_none() {
        resp.protocol_name = Some(s("")); // non-nullable before v7 (JoinGroupResponse.java)
    }
    resp
}

pub async fn sync_group(b: &Broker, r: SyncGroupRequest, _v: i16) -> SyncGroupResponse {
    if let Some(code) = not_serving(b, &r.group_id) {
        return SyncGroupResponse::default().with_error_code(code);
    }
    if r.group_id.is_empty() {
        return SyncGroupResponse::default().with_error_code(INVALID_GROUP_ID); // GroupCoordinatorService.syncGroup
    }
    let (tx, rx) = oneshot::channel();
    let group = r.group_id.to_string();
    {
        let mut groups = b.groups.groups.lock().unwrap();
        if let Some(g) = groups.consumer.get_mut(r.group_id.as_str()) {
            let topics = Topics::new(b.topic_infos());
            let resp = g.sync_classic(&r, &topics, b.groups.cfg(), Instant::now());
            return resp.unwrap_or_else(|code| SyncGroupResponse::default().with_error_code(code));
        }
        match groups.classic.get_mut(r.group_id.as_str()) {
            Some(g) => g.sync(r, tx),
            None => send(tx, SyncGroupResponse::default().with_error_code(UNKNOWN_MEMBER_ID)),
        }
    }
    let _ = b.groups.persist(&group).await; // a failed write is answered through the parked sync
    rx.await.unwrap_or_else(|_| SyncGroupResponse::default().with_error_code(UNKNOWN_MEMBER_ID))
}

pub async fn heartbeat(b: &Broker, r: HeartbeatRequest, _v: i16) -> HeartbeatResponse {
    if let Some(code) = not_serving(b, &r.group_id) {
        return HeartbeatResponse::default().with_error_code(code);
    }
    if r.group_id.is_empty() {
        return HeartbeatResponse::default().with_error_code(INVALID_GROUP_ID);
    }
    let (code, consumer) = {
        let mut groups = b.groups.groups.lock().unwrap();
        let now = Instant::now();
        match groups.consumer.get_mut(r.group_id.as_str()) {
            Some(g) => (g.heartbeat_classic(&r, &Topics::new(b.topic_infos()), b.groups.cfg(), now), true),
            None => {
                let g = groups.classic.get_mut(r.group_id.as_str());
                (g.map_or(UNKNOWN_MEMBER_ID, |g| g.heartbeat(&r, now)), false)
            }
        }
    };
    // A consumer group may have recomputed its target assignment: answer once that is written.
    if consumer && let Err(e) = b.groups.persist(&r.group_id).await {
        return HeartbeatResponse::default().with_error_code(e);
    }
    HeartbeatResponse::default().with_error_code(code)
}

pub async fn leave_group(b: &Broker, r: LeaveGroupRequest, v: i16) -> LeaveGroupResponse {
    if let Some(code) = not_serving(b, &r.group_id) {
        return LeaveGroupResponse::default().with_error_code(code);
    }
    if r.group_id.is_empty() {
        return LeaveGroupResponse::default().with_error_code(INVALID_GROUP_ID);
    }
    let members = if v < 3 { vec![MemberIdentity::default().with_member_id(r.member_id)] } else { r.members };
    let out = {
        let mut groups = b.groups.groups.lock().unwrap();
        if let Some(g) = groups.consumer.get_mut(r.group_id.as_str()) {
            g.leave_classic(members)
        } else {
            let Some(g) = groups.classic.get_mut(r.group_id.as_str()) else {
                return LeaveGroupResponse::default().with_error_code(UNKNOWN_MEMBER_ID);
            };
            g.leave(members, Instant::now())
        }
    };
    if let Err(code) = b.groups.persist(&r.group_id).await {
        return LeaveGroupResponse::default().with_error_code(code);
    }
    if v < 3 {
        // Before v3 a single member's error is the top-level error (LeaveGroupResponse.java).
        return LeaveGroupResponse::default().with_error_code(out[0].error_code);
    }
    LeaveGroupResponse::default().with_members(out)
}

/// A commit by a member with an older epoch than its current one: each partition is checked.
enum Older {
    Consumer(Box<consumer::Member>),
    Streams(streams::CommitCheck),
}

impl Older {
    fn partition_ok(&self, epoch: i32, topic: &str, topic_id: Option<Uuid>, p: i32) -> Result<(), i16> {
        match self {
            Older::Consumer(m) => ConsumerGroup::partition_ok(m, epoch, topic_id, p),
            Older::Streams(c) => c.partition_ok(epoch, topic, p),
        }
    }
}

/// Validates and queues the commit at once (so a connection's pipelined commits keep their order
/// and go out in one append); the returned future answers once it is durable.
pub fn offset_commit(
    b: &Broker,
    r: OffsetCommitRequest,
    v: i16,
) -> std::pin::Pin<Box<dyn Future<Output = OffsetCommitResponse> + Send>> {
    let group = r.group_id.0.to_string();
    // Group checks (OffsetMetadataManager.validateOffsetCommit); one error fails every partition.
    // The empty group id is allowed for old clients, as in Kafka; offsets.rs can't store longer ids.
    let mut older: Option<Older> = None;
    let epoch = r.generation_id_or_member_epoch;
    let group_err = if let Some(code) = not_serving(b, &group) {
        Some(code)
    } else if group.len() > i16::MAX as usize {
        Some(INVALID_GROUP_ID)
    } else {
        let mut groups = b.groups.groups.lock().unwrap();
        let instance = r.group_instance_id.as_deref();
        if let Some(g) = groups.consumer.get(&group) {
            match g.validate_commit(&r.member_id, epoch, v) {
                Ok(m) => {
                    older = m.cloned().map(|m| Older::Consumer(Box::new(m)));
                    None
                }
                Err(code) => Some(code),
            }
        } else if let Some(g) = groups.streams.get(&group) {
            match g.validate_commit(&r.member_id, instance, epoch, false, v) {
                Ok(c) => {
                    older = c.map(Older::Streams);
                    None
                }
                Err(code) => Some(code),
            }
        } else {
            match groups.classic.get_mut(&group) {
                Some(g) => {
                    let res = g.validate_commit(&r.member_id, instance, epoch);
                    // A commit keeps the member's session alive in Stable/PreparingRebalance.
                    if res.is_ok()
                        && matches!(g.state, State::Stable | State::PreparingRebalance)
                        && let Some(m) = g.members.get_mut(r.member_id.as_str())
                    {
                        m.heartbeat = Some(Instant::now() + m.session);
                    }
                    res.err()
                }
                // A simple consumer's (generation -1) commit creates an Empty group.
                None if epoch < 0 => {
                    groups.classic.insert(group.clone(), Group::new());
                    None
                }
                None if v >= 9 => Some(GROUP_ID_NOT_FOUND),
                None => Some(ILLEGAL_GENERATION),
            }
        }
    };
    let mut entries = vec![];
    let mut topics = vec![];
    for t in r.topics {
        let info = b.store.topic(t.name.as_str());
        let topic_id = older.as_ref().and_then(|_| b.topic_info(t.name.as_str())).map(|i| i.id);
        let parts: Vec<_> = t
            .partitions
            .into_iter()
            .map(|p| {
                let code = if !info.as_ref().is_some_and(|i| (0..i.partitions).contains(&p.partition_index)) {
                    UNKNOWN_TOPIC_OR_PARTITION
                } else if let Some(e) = group_err {
                    e
                } else if let Some(Err(e)) =
                    older.as_ref().map(|o| o.partition_ok(epoch, t.name.as_str(), topic_id, p.partition_index))
                {
                    e
                } else if p.committed_metadata.as_ref().is_some_and(|m| m.len() > OFFSET_METADATA_MAX) {
                    OFFSET_METADATA_TOO_LARGE
                } else {
                    let metadata = p.committed_metadata.as_deref().unwrap_or("").to_string();
                    let c = Committed {
                        offset: p.committed_offset,
                        leader_epoch: p.committed_leader_epoch,
                        metadata,
                        topic_id: info.as_ref().map(|i| i.id),
                    };
                    entries.push((t.name.to_string(), p.partition_index, c));
                    0
                };
                OffsetCommitResponsePartition::default().with_partition_index(p.partition_index).with_error_code(code)
            })
            .collect();
        // A copy: the response must not hold the request's bytes, or the connection reads its
        // next request only once this one is answered (server.rs `Release`).
        let name = TopicName(s(t.name.as_str()));
        topics.push(OffsetCommitResponseTopic::default().with_name(name).with_partitions(parts));
    }
    if !entries.is_empty() {
        // Checked again as the write queues: a rebalance that completed (and queued its group
        // record) since the check above must refuse it (Kafka validates and writes in one event).
        let recheck = |entries: &[(String, i32, Committed)]| {
            let groups = b.groups.groups.lock().unwrap();
            if let Some(g) = groups.consumer.get(&group) {
                if let Some(m) = g.validate_commit(&r.member_id, epoch, v)? {
                    for (_, p, c) in entries {
                        ConsumerGroup::partition_ok(m, epoch, c.topic_id, *p)?;
                    }
                }
                Ok(())
            } else if let Some(g) = groups.streams.get(&group) {
                if let Some(c) = g.validate_commit(&r.member_id, r.group_instance_id.as_deref(), epoch, false, v)? {
                    for (t, p, _) in entries {
                        c.partition_ok(epoch, t, *p)?;
                    }
                }
                Ok(())
            } else if let Some(g) = groups.classic.get(&group) {
                g.validate_commit(&r.member_id, r.group_instance_id.as_deref(), epoch)
            } else {
                Ok(()) // deleted meanwhile: a commit recreates it, as before
            }
        };
        let queued = b.groups.offsets.queue_commit(&group, entries, recheck);
        return Box::pin(async move {
            let code = match queued {
                Ok((res, written)) => match written.wait().await {
                    Ok(()) => res.err().unwrap_or(0),
                    Err(e) => storage_error(&group, e),
                },
                Err(e) => storage_error(&group, e),
            };
            for p in topics.iter_mut().flat_map(|t| t.partitions.iter_mut()).filter(|p| p.error_code == 0) {
                p.error_code = code;
            }
            OffsetCommitResponse::default().with_topics(topics)
        });
    }
    Box::pin(std::future::ready(OffsetCommitResponse::default().with_topics(topics)))
}

fn storage_error(group: &str, e: std::io::Error) -> i16 {
    tracing::error!("persist offsets for group {group}: {e}");
    NOT_COORDINATOR // Kafka maps a storage error on commit to this
}

/// TxnOffsetCommit: offsets committed inside a transaction, pending until its marker reaches the
/// offsets partition (`Coordinator::complete_txn`). The producer must have the offsets partition in
/// its transaction: verified with the transaction coordinator, or added there for v5+ (KIP-890
/// transactions V2, where the client skips AddOffsetsToTxn).
pub async fn txn_offset_commit(b: &Arc<Broker>, r: TxnOffsetCommitRequest, v: i16) -> TxnOffsetCommitResponse {
    let group = r.group_id.0.to_string();
    let mut older: Option<Older> = None;
    let group_err = if let Some(code) = not_serving(b, &group) {
        Some(code)
    } else if group.is_empty() || group.len() > i16::MAX as usize {
        Some(INVALID_GROUP_ID)
    } else {
        // OffsetMetadataManager.validateTransactionalOffsetCommit
        let mut groups = b.groups.groups.lock().unwrap();
        let anonymous = r.generation_id < 0 && r.member_id.is_empty() && r.group_instance_id.is_none();
        if let Some(g) = groups.consumer.get(&group) {
            // ConsumerGroup.validateOffsetCommit with isTransactional: no member id/epoch is a
            // no-op and the OffsetCommit v9+ rule does not apply.
            match g.validate_commit(&r.member_id, r.generation_id, i16::MAX) {
                _ if anonymous => None,
                Ok(m) => {
                    older = m.cloned().map(|m| Older::Consumer(Box::new(m)));
                    None
                }
                Err(code) => Some(code),
            }
        } else if let Some(g) = groups.streams.get(&group) {
            let instance = r.group_instance_id.as_deref();
            match g.validate_commit(&r.member_id, instance, r.generation_id, true, v) {
                Ok(c) => {
                    older = c.map(Older::Streams);
                    None
                }
                Err(code) => Some(code),
            }
        } else {
            match groups.classic.get_mut(&group) {
                Some(_) if r.generation_id < 0 => None,
                Some(g) => g.validate_commit(&r.member_id, r.group_instance_id.as_deref(), r.generation_id).err(),
                None if r.generation_id < 0 => {
                    groups.classic.insert(group.clone(), Group::new());
                    None
                }
                None => Some(ILLEGAL_GENERATION),
            }
        }
    };
    let group_err = match group_err {
        Some(e) => Some(e),
        None => {
            let part = (crate::cluster::OFFSETS_TOPIC.to_string(), b.groups.offsets.partition(&group));
            let (pid, epoch) = (r.producer_id.0, r.producer_epoch);
            let id = r.transactional_id.as_str();
            // v4+ clients understand TRANSACTION_ABORTABLE (KIP-890); v5+ adds the partition itself.
            let errs = crate::txn::verify_for_client(b, id, pid, epoch, vec![part], v >= 5, v >= 4).await;
            errs.into_values().find(|c| *c != 0)
        }
    };
    let mut entries = vec![];
    let mut topics = vec![];
    for t in r.topics {
        let info = b.store.topic(t.name.as_str());
        let parts = t
            .partitions
            .into_iter()
            .map(|p| {
                let code = if !info.as_ref().is_some_and(|i| (0..i.partitions).contains(&p.partition_index)) {
                    UNKNOWN_TOPIC_OR_PARTITION
                } else if let Some(e) = group_err {
                    e
                } else if let Some(Err(e)) = older.as_ref().map(|o| {
                    o.partition_ok(r.generation_id, t.name.as_str(), info.as_ref().map(|i| i.id), p.partition_index)
                }) {
                    e
                } else if p.committed_metadata.as_ref().is_some_and(|m| m.len() > OFFSET_METADATA_MAX) {
                    OFFSET_METADATA_TOO_LARGE
                } else {
                    let metadata = p.committed_metadata.as_deref().unwrap_or("").to_string();
                    let c = Committed {
                        offset: p.committed_offset,
                        leader_epoch: p.committed_leader_epoch,
                        metadata,
                        topic_id: info.as_ref().map(|i| i.id),
                    };
                    entries.push((t.name.to_string(), p.partition_index, c));
                    0
                };
                TxnOffsetCommitResponsePartition::default()
                    .with_partition_index(p.partition_index)
                    .with_error_code(code)
            })
            .collect();
        topics.push(TxnOffsetCommitResponseTopic::default().with_name(t.name).with_partitions(parts));
    }
    if !entries.is_empty()
        && let Err(e) = b.groups.offsets.txn_commit(r.producer_id.0, r.producer_epoch, &group, entries).await
    {
        tracing::error!("persist transactional offsets for group {group}: {e}");
        for p in topics.iter_mut().flat_map(|t| t.partitions.iter_mut()).filter(|p| p.error_code == 0) {
            p.error_code = NOT_COORDINATOR;
        }
    }
    TxnOffsetCommitResponse::default().with_topics(topics)
}

/// Committed offsets for (topic, partitions) or, with None, every partition the group committed.
/// Unknown groups/partitions read as offset -1, as in OffsetMetadataManager.fetchOffsets.
type Fetched = Vec<(TopicName, Vec<(i32, Option<Committed>)>)>;

fn fetch_group(b: &Broker, group: &str, topics: Option<Vec<(TopicName, Vec<i32>)>>) -> Fetched {
    match topics {
        Some(ts) => ts
            .into_iter()
            .map(|(t, ps)| {
                let parts = ps.into_iter().map(|p| (p, b.groups.offsets.get(group, t.as_str(), p))).collect();
                (t, parts)
            })
            .collect(),
        None => {
            let mut out: Fetched = vec![];
            for (t, p, c) in b.groups.offsets.all(group) {
                match out.last_mut() {
                    Some((name, parts)) if name.as_str() == t => parts.push((p, Some(c))),
                    _ => out.push((TopicName(s(&t)), vec![(p, Some(c))])),
                }
            }
            out
        }
    }
}

fn committed(c: Option<Committed>) -> (i64, i32, StrBytes) {
    c.map_or((-1, -1, s("")), |c| (c.offset, c.leader_epoch, StrBytes::from_string(c.metadata)))
}

pub async fn offset_fetch(b: &Broker, r: OffsetFetchRequest, v: i16) -> OffsetFetchResponse {
    if v < 8
        && let Some(code) = not_serving(b, &r.group_id)
    {
        return OffsetFetchResponse::default().with_error_code(code);
    }
    // require_stable: a partition with a transactional commit pending answers UNSTABLE_OFFSET_COMMIT
    // (the consumer retries), as OffsetMetadataManager.fetchOffsets.
    let unstable = |g: &str, t: &str, p: i32| r.require_stable && b.groups.offsets.pending(g, t, p);
    if v < 8 {
        let ts = r.topics.map(|ts| ts.into_iter().map(|t| (t.name, t.partition_indexes)).collect());
        let topics = fetch_group(b, r.group_id.as_str(), ts)
            .into_iter()
            .map(|(name, parts)| {
                let parts = parts
                    .into_iter()
                    .map(|(p, c)| {
                        let (off, epoch, meta) = committed(c);
                        let code =
                            if unstable(r.group_id.as_str(), name.as_str(), p) { UNSTABLE_OFFSET_COMMIT } else { 0 };
                        OffsetFetchResponsePartition::default()
                            .with_error_code(code)
                            .with_partition_index(p)
                            .with_committed_offset(off)
                            .with_committed_leader_epoch(epoch)
                            .with_metadata(Some(meta))
                    })
                    .collect();
                OffsetFetchResponseTopic::default().with_name(name).with_partitions(parts)
            })
            .collect();
        return OffsetFetchResponse::default().with_topics(topics);
    }
    let groups = r
        .groups
        .into_iter()
        .map(|g| {
            // ConsumerGroup.validateOffsetFetch: a consumer-protocol member must send its epoch.
            let invalid = not_serving(b, &g.group_id).or_else(|| {
                let groups = b.groups.groups.lock().unwrap();
                if let Some(sg) = groups.streams.get(g.group_id.as_str()) {
                    return sg.validate_fetch(g.member_id.as_deref(), g.member_epoch).err();
                }
                let group = groups.consumer.get(g.group_id.as_str())?;
                group.validate_fetch(g.member_id.as_deref(), g.member_epoch).err()
            });
            if let Some(code) = invalid {
                return OffsetFetchResponseGroup::default().with_group_id(g.group_id).with_error_code(code);
            }
            let ts = g.topics.map(|ts| ts.into_iter().map(|t| (t.name, t.partition_indexes)).collect());
            let topics = fetch_group(b, g.group_id.as_str(), ts)
                .into_iter()
                .map(|(name, parts)| {
                    let parts = parts
                        .into_iter()
                        .map(|(p, c)| {
                            let (off, epoch, meta) = committed(c);
                            let stable = !unstable(g.group_id.as_str(), name.as_str(), p);
                            OffsetFetchResponsePartitions::default()
                                .with_error_code(if stable { 0 } else { UNSTABLE_OFFSET_COMMIT })
                                .with_partition_index(p)
                                .with_committed_offset(off)
                                .with_committed_leader_epoch(epoch)
                                .with_metadata(Some(meta))
                        })
                        .collect();
                    OffsetFetchResponseTopics::default().with_name(name).with_partitions(parts)
                })
                .collect();
            OffsetFetchResponseGroup::default().with_group_id(g.group_id).with_topics(topics)
        })
        .collect();
    OffsetFetchResponse::default().with_groups(groups)
}

pub async fn list_groups(b: &Broker, r: ListGroupsRequest, _v: i16) -> ListGroupsResponse {
    // A broker lists only the groups it coordinates: those of the partitions loaded here.
    let wanted = |filter: &[StrBytes], v: &str| filter.is_empty() || filter.iter().any(|f| f.eq_ignore_ascii_case(v));
    let groups = b.groups.groups.lock().unwrap();
    let mut listed: Vec<ListedGroup> = groups
        .listed()
        .filter(|l| wanted(&r.states_filter, l.state) && wanted(&r.types_filter, l.group_type))
        .map(|l| {
            ListedGroup::default()
                .with_group_id(GroupId(s(l.id)))
                .with_protocol_type(s(l.protocol_type))
                .with_group_state(s(l.state))
                .with_group_type(s(l.group_type))
        })
        .collect();
    drop(groups);
    listed.extend(crate::share::list_groups(b, &r.states_filter, &r.types_filter));
    listed.sort_by(|a, b| a.group_id.as_str().cmp(b.group_id.as_str()));
    ListGroupsResponse::default().with_groups(listed)
}

/// A group as ListGroups shows it (Group.asListedGroup).
struct Listed<'a> {
    id: &'a str,
    /// "classic", "consumer" or "streams" (Kafka's Group.GroupType).
    group_type: &'static str,
    protocol_type: &'a str,
    state: &'static str,
}

impl Registry {
    fn retain(&mut self, mut keep: impl FnMut(&str) -> bool) {
        self.classic.retain(|id, _| keep(id));
        self.consumer.retain(|id, _| keep(id));
        self.streams.retain(|id, _| keep(id));
    }

    /// Every group, of every type; another group type adds its own here.
    fn listed(&self) -> impl Iterator<Item = Listed<'_>> {
        let classic = self.classic.iter().map(|(id, g)| Listed {
            id,
            group_type: "classic",
            protocol_type: g.protocol_type.as_deref().unwrap_or(""),
            state: g.state.name(),
        });
        let consumer = self.consumer.iter().map(|(id, g)| Listed {
            id,
            group_type: "consumer",
            protocol_type: "consumer",
            state: g.state(),
        });
        let streams = self.streams.iter().map(|(id, g)| Listed {
            id,
            group_type: "streams",
            protocol_type: "streams",
            state: g.state(),
        });
        classic.chain(consumer).chain(streams)
    }
}

pub async fn describe_groups(b: &Broker, r: DescribeGroupsRequest, v: i16) -> DescribeGroupsResponse {
    let groups = b.groups.groups.lock().unwrap();
    let described = r
        .groups
        .into_iter()
        .map(|id| match groups.classic.get(id.as_str()) {
            _ if let Some(code) = not_serving(b, &id) => {
                DescribedGroup::default().with_group_id(id).with_error_code(code)
            }
            Some(g) => g.describe(id),
            // Other group types are described by their own API (ConsumerGroupDescribe), as in Kafka.
            // GroupMetadataManager.classicGroup's messages.
            None => {
                let other = groups.consumer.contains_key(id.as_str()) || groups.streams.contains_key(id.as_str());
                let msg = match other {
                    true => format!("Group {} is not a classic group.", id.as_str()),
                    false => format!("Group {} not found.", id.as_str()),
                };
                let d = DescribedGroup::default().with_group_id(id).with_group_state(s("Dead"));
                if v >= 6 { d.with_error_code(GROUP_ID_NOT_FOUND).with_error_message(Some(s(&msg))) } else { d }
            }
        })
        .collect();
    DescribeGroupsResponse::default().with_groups(described)
}

pub async fn delete_groups(b: &Broker, r: DeleteGroupsRequest, _v: i16) -> DeleteGroupsResponse {
    let mut results = vec![];
    for id in r.groups_names {
        if let Some(code) = not_serving(b, &id) {
            results.push(DeletableGroupResult::default().with_group_id(id).with_error_code(code));
            continue;
        }
        let code = {
            let mut groups = b.groups.groups.lock().unwrap();
            let empty = match (groups.classic.get(id.as_str()), groups.consumer.get(id.as_str())) {
                (Some(g), _) => Some(g.state == State::Empty),
                (_, Some(g)) => Some(g.members.is_empty()),
                // StreamsGroup.validateDeleteGroup.
                _ => groups.streams.get(id.as_str()).map(|g| g.members.is_empty()),
            };
            match empty {
                None => -2, // maybe a share group
                Some(true) => {
                    groups.classic.remove(id.as_str());
                    groups.consumer.remove(id.as_str());
                    groups.streams.remove(id.as_str());
                    0
                }
                Some(false) => NON_EMPTY_GROUP,
            }
        };
        let code = if code == -2 {
            crate::share::delete_group(b, id.as_str()).await.unwrap_or(GROUP_ID_NOT_FOUND)
        } else if code == 0
            && let Err(e) = b.groups.offsets.delete_group(id.as_str()).await
        {
            tracing::error!("delete offsets of group {}: {e}", id.as_str());
            NOT_COORDINATOR
        } else {
            code
        };
        results.push(DeletableGroupResult::default().with_group_id(id).with_error_code(code));
    }
    DeleteGroupsResponse::default().with_results(results)
}

/// OffsetDelete (OffsetMetadataManager.deleteOffsets): drops a group's committed offsets of
/// topics it is not subscribed to; a non-empty group that does not use the consumer protocol
/// refuses (ClassicGroup.validateOffsetDelete).
pub async fn offset_delete(b: &Broker, r: OffsetDeleteRequest, _v: i16) -> OffsetDeleteResponse {
    let fail = |code| OffsetDeleteResponse::default().with_error_code(code);
    if let Some(code) = not_serving(b, &r.group_id) {
        return fail(code);
    }
    let group = r.group_id.to_string();
    let subscribed: Vec<bool> = {
        let groups = b.groups.groups.lock().unwrap();
        let check: Box<dyn Fn(&str) -> bool + '_> = if let Some(g) = groups.classic.get(&group) {
            let consumer = g.protocol_type.as_deref() == Some("consumer");
            if g.state != State::Empty && !consumer {
                return fail(NON_EMPTY_GROUP);
            }
            let topics = g.subscribed_topics();
            Box::new(move |t| topics.as_ref().map_or(consumer, |s| s.contains(t)))
        } else if let Some(g) = groups.consumer.get(&group) {
            Box::new(|t| g.subscribed_to(t))
        } else if let Some(g) = groups.streams.get(&group) {
            Box::new(|t| g.subscribed_to(t))
        } else {
            return fail(GROUP_ID_NOT_FOUND);
        };
        r.topics.iter().map(|t| check(&t.name)).collect()
    };
    let mut doomed = vec![];
    let mut topics = vec![];
    for (t, sub) in r.topics.iter().zip(subscribed) {
        let known = b.topic_info(&t.name).map_or(0, |i| i.partitions);
        let parts = t.partitions.iter().map(|p| {
            let code = if p.partition_index < 0 || p.partition_index >= known {
                UNKNOWN_TOPIC_OR_PARTITION
            } else if sub {
                GROUP_SUBSCRIBED_TO_TOPIC
            } else {
                doomed.push((t.name.to_string(), p.partition_index));
                0
            };
            OffsetDeleteResponsePartition::default().with_partition_index(p.partition_index).with_error_code(code)
        });
        topics.push(OffsetDeleteResponseTopic::default().with_name(t.name.clone()).with_partitions(parts.collect()));
    }
    if let Err(e) = b.groups.offsets.delete_offsets(&group, doomed).await {
        tracing::error!("delete offsets of group {group}: {e}");
        return fail(NOT_COORDINATOR);
    }
    OffsetDeleteResponse::default().with_topics(topics)
}

/// ConsumerGroupHeartbeat (KIP-848). `client` is the request's (client id, client host);
/// `describable` filters the topics a regex subscription may match (DESCRIBE on the topic).
pub async fn consumer_group_heartbeat(
    b: &Broker,
    r: ConsumerGroupHeartbeatRequest,
    v: i16,
    client: (String, String),
    describable: &(dyn Fn(&str) -> bool + Sync),
) -> ConsumerGroupHeartbeatResponse {
    let fail = |code: i16, msg: &str| {
        ConsumerGroupHeartbeatResponse::default().with_error_code(code).with_error_message(Some(s(msg)))
    };
    if let Some(code) = not_serving(b, &r.group_id) {
        return ConsumerGroupHeartbeatResponse::default().with_error_code(code);
    }
    // GroupCoordinatorService.throwIfConsumerGroupHeartbeatRequestIsInvalid.
    let empty = |x: &Option<StrBytes>| x.as_ref().is_some_and(|x| x.is_empty());
    let invalid = if r.member_id.is_empty() && (v >= 1 || r.member_epoch > 0 || r.member_epoch == consumer::LEAVE_EPOCH)
    {
        Some("MemberId can't be empty.")
    } else if r.group_id.is_empty() {
        Some("GroupId can't be empty.")
    } else if empty(&r.instance_id) {
        Some("InstanceId can't be empty.")
    } else if empty(&r.rack_id) {
        Some("RackId can't be empty.")
    } else if r.member_epoch == 0 && r.rebalance_timeout_ms == -1 {
        Some("RebalanceTimeoutMs must be provided in first request.")
    } else if r.member_epoch == 0 && !r.topic_partitions.as_ref().is_some_and(Vec::is_empty) {
        Some("TopicPartitions must be empty when (re-)joining.")
    } else if r.member_epoch == 0 && r.subscribed_topic_names.is_none() && r.subscribed_topic_regex.is_none() {
        Some("Either SubscribedTopicNames or SubscribedTopicRegex must be non-null when (re-)joining.")
    } else if r.member_epoch == consumer::STATIC_LEAVE_EPOCH && r.instance_id.is_none() {
        Some("InstanceId can't be null.")
    } else if r.member_epoch < consumer::STATIC_LEAVE_EPOCH {
        Some("MemberEpoch is invalid.")
    } else {
        None
    };
    if let Some(msg) = invalid {
        return fail(INVALID_REQUEST, msg);
    }
    let cfg = b.groups.cfg();
    if let Some(a) = r.server_assignor.as_ref().filter(|a| !cfg.assignors.iter().any(|c| c.as_str() == a.as_str())) {
        let msg = format!("ServerAssignor {a} is not supported. Supported assignors: {}.", cfg.assignors.join(", "));
        return fail(consumer::UNSUPPORTED_ASSIGNOR, &msg);
    }
    let group = r.group_id.to_string();
    // GroupMetadataManager.getOrMaybeCreateConsumerGroup: a group of another type (share) is not found.
    if crate::share::is_share_group(b, &group) {
        return fail(GROUP_ID_NOT_FOUND, &format!("Group {group} is not a consumer group."));
    }
    // v0 clients may let the coordinator pick the member id.
    let member_id = if r.member_id.is_empty() { Uuid::new_v4().to_string() } else { r.member_id.to_string() };
    let hb = consumer::Heartbeat {
        member_id,
        epoch: r.member_epoch,
        instance_id: r.instance_id.map(|i| i.to_string()),
        rack_id: r.rack_id.map(|i| i.to_string()),
        rebalance_timeout_ms: r.rebalance_timeout_ms,
        topics: r.subscribed_topic_names.map(|ts| ts.into_iter().map(|t| t.to_string()).collect()),
        regex: r.subscribed_topic_regex.map(|re| re.to_string()),
        assignor: r.server_assignor.map(|a| a.to_string()),
        owned: r
            .topic_partitions
            .map(|ts| ts.into_iter().map(|t| (t.topic_id, t.partitions.into_iter().collect())).collect()),
        client_id: client.0,
        client_host: client.1,
    };
    // Limit: O(topics) per heartbeat; cache the view per metadata version if topic counts get large
    let topics = Topics::new(b.topic_infos());
    let res = {
        let mut groups = b.groups.groups.lock().unwrap();
        groups.consumer_heartbeat(&group, hb, &topics, describable, cfg, Instant::now())
    };
    let ok = match res {
        Ok(ok) => ok,
        Err((code, msg)) => return fail(code, &msg),
    };
    if let Err(code) = b.groups.persist(&group).await {
        return ConsumerGroupHeartbeatResponse::default().with_error_code(code);
    }
    let assignment = ok.assignment.map(|a| {
        let parts = a
            .into_iter()
            .map(|(t, ps)| TopicPartitions::default().with_topic_id(t).with_partitions(ps.into_iter().collect()))
            .collect();
        Assignment::default().with_topic_partitions(parts)
    });
    ConsumerGroupHeartbeatResponse::default()
        .with_member_id(Some(s(&ok.member_id)))
        .with_member_epoch(ok.epoch)
        .with_heartbeat_interval_ms(cfg.heartbeat_ms)
        .with_assignment(assignment)
}

/// ConsumerGroupDescribe: consumer-protocol groups; any other group is GROUP_ID_NOT_FOUND.
pub async fn consumer_group_describe(
    b: &Broker,
    r: ConsumerGroupDescribeRequest,
    v: i16,
) -> ConsumerGroupDescribeResponse {
    let topics = Topics::new(b.topic_infos());
    let groups = b.groups.groups.lock().unwrap();
    let described = r
        .group_ids
        .into_iter()
        .map(|id| match groups.consumer.get(id.as_str()) {
            _ if let Some(code) = not_serving(b, &id) => {
                ConsumerDescribedGroup::default().with_group_id(id).with_error_code(code)
            }
            Some(g) => g.describe(id, &topics, b.groups.cfg(), v),
            // GroupMetadataManager.consumerGroup's messages.
            None => {
                let other = groups.classic.contains_key(id.as_str()) || groups.streams.contains_key(id.as_str());
                let msg = match other {
                    true => format!("Group {} is not a consumer group.", id.as_str()),
                    false => format!("Group {} not found.", id.as_str()),
                };
                ConsumerDescribedGroup::default()
                    .with_group_id(id)
                    .with_error_code(GROUP_ID_NOT_FOUND)
                    .with_error_message(Some(s(&msg)))
            }
        })
        .collect();
    ConsumerGroupDescribeResponse::default().with_groups(described)
}

/// Streams internal topics being created, and recent creation failures (topic -> (error, until)),
/// which heartbeats report for two heartbeat intervals (Kafka's AutoTopicCreationManager).
static CREATING: Mutex<Option<HashMap<String, Option<(String, Instant)>>>> = Mutex::new(None);

/// AutoTopicCreationManager.createStreamsInternalTopics: creates missing internal topics in the
/// background, once at a time per topic; a heartbeat sees them on a later heartbeat.
fn create_internal_topics(b: &Arc<Broker>, topics: Vec<(String, streams::Internal)>, keep_error: Duration) {
    use kafka_protocol::messages::create_topics_request::{CreatableTopic, CreatableTopicConfig};
    let now = Instant::now();
    let todo: Vec<_> = {
        let mut guard = CREATING.lock().unwrap();
        let creating = guard.get_or_insert_with(HashMap::new);
        creating.retain(|_, e| e.as_ref().is_none_or(|(_, until)| *until > now));
        let todo: Vec<_> = topics.into_iter().filter(|(n, _)| !creating.contains_key(n)).collect();
        for (n, _) in &todo {
            creating.insert(n.clone(), None);
        }
        todo
    };
    if todo.is_empty() {
        return;
    }
    let names: Vec<String> = todo.iter().map(|(n, _)| n.clone()).collect();
    tracing::info!("creating streams internal topics {}", names.join(", "));
    let req = CreateTopicsRequest::default().with_topics(
        todo.into_iter()
            .map(|(n, i)| {
                let configs = i
                    .configs
                    .iter()
                    .map(|(k, v)| CreatableTopicConfig::default().with_name(s(k)).with_value(Some(s(v))))
                    .collect();
                let rf = if i.replication_factor == 0 { -1 } else { i.replication_factor };
                CreatableTopic::default()
                    .with_name(TopicName(s(&n)))
                    .with_num_partitions(i.partitions)
                    .with_replication_factor(rf)
                    .with_configs(configs)
            })
            .collect(),
    );
    let b = b.clone();
    tokio::spawn(async move {
        let mut q = crate::quota::Mutations::new(&[], "", "", false);
        let resp = crate::server::create_topics(&b, req, &mut q).await;
        let mut guard = CREATING.lock().unwrap();
        let creating = guard.get_or_insert_with(HashMap::new);
        for t in resp.topics {
            let name = t.name.to_string();
            const TOPIC_ALREADY_EXISTS: i16 = 36;
            if t.error_code == 0 || t.error_code == TOPIC_ALREADY_EXISTS {
                creating.remove(&name);
                continue;
            }
            let msg = t.error_message.map_or_else(|| format!("error {}", t.error_code), |m| m.to_string());
            tracing::warn!("creating streams internal topic {name} failed: {msg}");
            creating.insert(name, Some((msg, Instant::now() + keep_error)));
        }
    });
}

/// "; Creation failed: ..." for recent creation failures among `topics` (KafkaApis).
fn creation_errors(topics: &[(String, streams::Internal)]) -> Option<String> {
    let guard = CREATING.lock().unwrap();
    let creating = guard.as_ref()?;
    let now = Instant::now();
    let errs: Vec<String> = topics
        .iter()
        .filter_map(|(n, _)| match creating.get(n)? {
            Some((e, until)) if *until > now => Some(format!("{n} ({e})")),
            _ => None,
        })
        .collect();
    if errs.is_empty() {
        return None;
    }
    let more = errs.len().saturating_sub(3);
    let shown = errs.into_iter().take(3).collect::<Vec<_>>().join(", ");
    Some(if more > 0 { format!("{shown} and {more} more") } else { shown })
}

/// StreamsGroupHeartbeat (KIP-1071), after READ on the group and DESCRIBE on the topology's
/// topics (KafkaApis.handleStreamsGroupHeartbeat). `may_create`: CREATE on a topic (or the
/// cluster), for the internal topics the heartbeat finds missing.
pub async fn streams_group_heartbeat(
    b: &Arc<Broker>,
    r: StreamsGroupHeartbeatRequest,
    client: (String, String),
    may_create: &(dyn Fn(&str) -> bool + Sync),
) -> StreamsGroupHeartbeatResponse {
    let fail = |code: i16, msg: &str| {
        StreamsGroupHeartbeatResponse::default().with_error_code(code).with_error_message(Some(s(msg)))
    };
    if !crate::server::streams_groups(b) {
        return StreamsGroupHeartbeatResponse::default().with_error_code(UNSUPPORTED_VERSION);
    }
    if let Some(code) = not_serving(b, &r.group_id) {
        return StreamsGroupHeartbeatResponse::default().with_error_code(code);
    }
    // GroupCoordinatorService.throwIfStreamsGroupHeartbeatRequestIsUsingUnsupportedFeatures and
    // throwIfStreamsGroupHeartbeatRequestIsInvalid.
    let empty = |x: &Option<StrBytes>| x.as_ref().is_some_and(|x| x.is_empty());
    let epoch = r.member_epoch;
    let tasks = [&r.active_tasks, &r.standby_tasks, &r.warmup_tasks];
    let regex = r.topology.iter().flat_map(|t| &t.subtopologies).any(|st| !st.source_topic_regex.is_empty());
    let changelog = r
        .topology
        .iter()
        .flat_map(|t| &t.subtopologies)
        .flat_map(|st| &st.state_changelog_topics)
        .find(|t| t.partitions != 0);
    let invalid = if regex {
        Some("Regular expressions for source topics are not supported yet.".to_string())
    } else if r.member_id.is_empty() {
        Some("MemberId can't be empty.".into())
    } else if r.group_id.is_empty() {
        Some("GroupId can't be empty.".into())
    } else if empty(&r.instance_id) {
        Some("InstanceId can't be empty.".into())
    } else if empty(&r.rack_id) {
        Some("RackId can't be empty.".into())
    } else if epoch == 0 && r.rebalance_timeout_ms == -1 {
        Some("RebalanceTimeoutMs must be provided in first request.".into())
    } else if epoch == 0
        && let Some(i) = tasks.iter().position(|t| t.as_ref().is_some_and(|t| !t.is_empty()))
    {
        Some(format!("{}Tasks must be empty when (re-)joining.", ["Active", "Standby", "Warmup"][i]))
    } else if epoch == 0 && r.topology.is_none() {
        Some("Topology must be non-null when (re-)joining.".into())
    } else if epoch == streams::STATIC_LEAVE_EPOCH && r.instance_id.is_none() {
        Some("InstanceId can't be null.".into())
    } else if epoch < streams::STATIC_LEAVE_EPOCH {
        Some(format!("MemberEpoch is {epoch}, but must be greater than or equal to -2."))
    } else if tasks.iter().any(|t| t.is_some()) && tasks.iter().any(|t| t.is_none()) {
        Some("If one task-type is non-null, all must be non-null.".into())
    } else if epoch != 0 && r.topology.is_some() {
        Some("Topology can only be provided when (re-)joining.".into())
    } else {
        None
    };
    if let Some(msg) = invalid {
        return fail(INVALID_REQUEST, &msg);
    }
    if epoch == 0
        && let Some(t) = changelog
    {
        let msg = format!(
            "Changelog topic {} must have an undefined partition count, but it is set to {}.",
            t.name.as_str(),
            t.partitions
        );
        return fail(streams::STREAMS_INVALID_TOPOLOGY, &msg);
    }
    let group = r.group_id.to_string();
    if crate::share::is_share_group(b, &group) {
        return fail(GROUP_ID_NOT_FOUND, &format!("Group {group} is not a streams group."));
    }
    let topology = match r.topology.as_ref().map(streams::Topology::from_request).transpose() {
        Ok(t) => t,
        Err((code, msg)) => return fail(code, &msg),
    };
    let owned = match (&r.active_tasks, &r.standby_tasks, &r.warmup_tasks) {
        (Some(a), Some(sb), Some(w)) => Some(streams::TasksTuple {
            active: streams::tasks_of(a),
            standby: streams::tasks_of(sb),
            warmup: streams::tasks_of(w),
        }),
        _ => None,
    };
    let hb = streams::Heartbeat {
        member_id: r.member_id.to_string(),
        epoch,
        endpoint_epoch: r.endpoint_information_epoch,
        instance_id: r.instance_id.map(|i| i.to_string()),
        rack_id: r.rack_id.map(|i| i.to_string()),
        rebalance_timeout_ms: r.rebalance_timeout_ms,
        topology,
        owned,
        process_id: r.process_id.map(|p| p.to_string()),
        user_endpoint: r.user_endpoint.map(|e| (e.host.to_string(), e.port)),
        client_tags: r
            .client_tags
            .map(|ts| ts.into_iter().map(|kv| (kv.key.to_string(), kv.value.to_string())).collect()),
        task_offsets: r.task_offsets.as_deref().map(streams::offsets_of),
        task_end_offsets: r.task_end_offsets.as_deref().map(streams::offsets_of),
        shutdown_application: r.shutdown_application,
        client_id: client.0,
        client_host: client.1,
    };
    let cfg = b.groups.streams_cfg();
    let topics = Topics::new(b.topic_infos());
    let res = {
        let mut groups = b.groups.groups.lock().unwrap();
        groups.streams_heartbeat(&group, hb, &topics, cfg, Instant::now())
    };
    let ok = match res {
        Ok(ok) => ok,
        Err((code, msg)) => return fail(code, &msg),
    };
    if let Err(code) = b.groups.persist(&group).await {
        return StreamsGroupHeartbeatResponse::default().with_error_code(code);
    }
    use kafka_protocol::messages::streams_group_heartbeat_response as sgr;
    let task_ids = |t: streams::Tasks| {
        t.into_iter()
            .map(|(sid, ps)| {
                sgr::TaskIds::default().with_subtopology_id(s(&sid)).with_partitions(ps.into_iter().collect())
            })
            .collect::<Vec<_>>()
    };
    let mut status: Vec<(i8, String)> = ok.status;
    if !ok.to_create.is_empty() {
        let denied: Vec<&str> = ok.to_create.iter().map(|(n, _)| n.as_str()).filter(|n| !may_create(n)).collect();
        let extra = if !denied.is_empty() {
            Some(format!("Unauthorized to CREATE on topics {}.", denied.join(", ")))
        } else {
            create_internal_topics(b, ok.to_create.clone(), ms(cfg.heartbeat_ms * 2));
            creation_errors(&ok.to_create).map(|e| format!("Creation failed: {e}."))
        };
        if let Some(extra) = extra {
            match status.iter_mut().find(|(c, _)| *c == streams::MISSING_INTERNAL_TOPICS) {
                Some((_, detail)) => *detail = format!("{detail}; {extra}"),
                None => status.push((streams::MISSING_INTERNAL_TOPICS, extra)),
            }
        }
    }
    let mut resp = StreamsGroupHeartbeatResponse::default()
        .with_member_id(s(&ok.member_id))
        .with_member_epoch(ok.epoch)
        .with_heartbeat_interval_ms(cfg.heartbeat_ms)
        .with_acceptable_recovery_lag_legacy(streams::ACCEPTABLE_RECOVERY_LAG as i32)
        .with_acceptable_recovery_lag(streams::ACCEPTABLE_RECOVERY_LAG)
        .with_task_offset_interval_ms(streams::TASK_OFFSET_INTERVAL_MS)
        .with_endpoint_information_epoch(ok.endpoint_epoch);
    if epoch == streams::LEAVE_EPOCH || epoch == streams::STATIC_LEAVE_EPOCH {
        return resp;
    }
    resp.status = Some(
        status.into_iter().map(|(c, d)| sgr::Status::default().with_status_code(c).with_status_detail(s(&d))).collect(),
    );
    if let Some(a) = ok.assignment {
        resp.active_tasks = Some(task_ids(a.active));
        resp.standby_tasks = Some(task_ids(a.standby));
        resp.warmup_tasks = Some(task_ids(a.warmup));
    }
    resp.partitions_by_user_endpoint = ok.endpoints.map(|es| {
        let parts = |ps: Vec<(String, Vec<i32>)>| {
            ps.into_iter()
                .map(|(t, ps)| sgr::TopicPartition::default().with_topic(TopicName(s(&t))).with_partitions(ps))
                .collect::<Vec<_>>()
        };
        es.into_iter()
            .map(|e| {
                sgr::EndpointToPartitions::default()
                    .with_user_endpoint(sgr::Endpoint::default().with_host(s(&e.endpoint.0)).with_port(e.endpoint.1))
                    .with_active_partitions(parts(e.active))
                    .with_standby_partitions(parts(e.standby))
            })
            .collect()
    });
    resp
}

/// StreamsGroupDescribe: streams groups; any other group is GROUP_ID_NOT_FOUND.
pub async fn streams_group_describe(
    b: &Broker,
    r: StreamsGroupDescribeRequest,
    v: i16,
) -> StreamsGroupDescribeResponse {
    use kafka_protocol::messages::streams_group_describe_response::DescribedGroup as StreamsDescribed;
    if !crate::server::streams_groups(b) {
        let groups = r
            .group_ids
            .into_iter()
            .map(|id| StreamsDescribed::default().with_group_id(id).with_error_code(UNSUPPORTED_VERSION))
            .collect();
        return StreamsGroupDescribeResponse::default().with_groups(groups);
    }
    let groups = b.groups.groups.lock().unwrap();
    let described = r
        .group_ids
        .into_iter()
        .map(|id| match groups.streams.get(id.as_str()) {
            _ if let Some(code) = not_serving(b, &id) => {
                StreamsDescribed::default().with_group_id(id).with_error_code(code)
            }
            Some(g) => g.describe(id, v),
            // GroupMetadataManager.streamsGroup's messages.
            None => {
                let other = groups.classic.contains_key(id.as_str()) || groups.consumer.contains_key(id.as_str());
                let msg = match other {
                    true => format!("Group {} is not a streams group.", id.as_str()),
                    false => format!("Group {} not found.", id.as_str()),
                };
                StreamsDescribed::default()
                    .with_group_id(id)
                    .with_error_code(GROUP_ID_NOT_FOUND)
                    .with_error_message(Some(s(&msg)))
            }
        })
        .collect();
    StreamsGroupDescribeResponse::default().with_groups(described)
}

#[cfg(test)]
mod tests;
