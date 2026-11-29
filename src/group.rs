// SPDX-License-Identifier: AGPL-3.0-only
// Copyright (c) 2026 VayuMQ authors

//! Consumer group coordinator (Kafka's classic protocol): FindCoordinator,
//! Join/Sync/Heartbeat/Leave, OffsetCommit/OffsetFetch, List/Describe/DeleteGroups.
//! This single broker coordinates every group.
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
//! Layout: `state.rs` is the state machine (pure, no I/O); this file has the `Coordinator`
//! (groups map + timer task) and the request handlers, which validate a request, take the
//! groups lock, call into the state machine and await any parked reply.

mod offsets;
mod state;

use std::collections::{BTreeMap, HashMap, HashSet};
use std::path::Path;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use bytes::Bytes;
use kafka_protocol::messages::delete_groups_response::DeletableGroupResult;
use kafka_protocol::messages::describe_groups_response::{DescribedGroup, DescribedGroupMember};
use kafka_protocol::messages::find_coordinator_response::Coordinator as FoundCoordinator;
use kafka_protocol::messages::join_group_response::JoinGroupResponseMember;
use kafka_protocol::messages::leave_group_request::MemberIdentity;
use kafka_protocol::messages::leave_group_response::MemberResponse;
use kafka_protocol::messages::list_groups_response::ListedGroup;
use kafka_protocol::messages::offset_commit_response::{OffsetCommitResponsePartition, OffsetCommitResponseTopic};
use kafka_protocol::messages::offset_fetch_response::{
    OffsetFetchResponseGroup, OffsetFetchResponsePartition, OffsetFetchResponsePartitions, OffsetFetchResponseTopic,
    OffsetFetchResponseTopics,
};
use kafka_protocol::messages::*;
use kafka_protocol::protocol::StrBytes;
use tokio::sync::oneshot;
use tokio::time::Instant;
use uuid::Uuid;

use crate::server::Broker;
use offsets::{Committed, GroupMeta, MemberMeta, Offsets};
use state::*;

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
];

const UNKNOWN_TOPIC_OR_PARTITION: i16 = 3;
const OFFSET_METADATA_TOO_LARGE: i16 = 12;
const COORDINATOR_LOAD_IN_PROGRESS: i16 = 14;
const COORDINATOR_NOT_AVAILABLE: i16 = 15;
const NOT_COORDINATOR: i16 = 16;
const ILLEGAL_GENERATION: i16 = 22;
const INCONSISTENT_GROUP_PROTOCOL: i16 = 23;
const INVALID_GROUP_ID: i16 = 24;
const UNKNOWN_MEMBER_ID: i16 = 25;
const INVALID_SESSION_TIMEOUT: i16 = 26;
const REBALANCE_IN_PROGRESS: i16 = 27;
const INVALID_REQUEST: i16 = 42;
const NON_EMPTY_GROUP: i16 = 68;
const GROUP_ID_NOT_FOUND: i16 = 69;
const MEMBER_ID_REQUIRED: i16 = 79;
const FENCED_INSTANCE_ID: i16 = 82;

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

type Groups = Mutex<HashMap<String, Group>>;

pub struct Coordinator {
    groups: Arc<Groups>,
    offsets: Arc<Offsets>,
    /// Cluster mode: the leader epoch of `__consumer_offsets` partition 0 whose groups are loaded
    /// here; None when this node is not the coordinator.
    loaded: Mutex<Option<i32>>,
}

/// Writes a group's metadata record (asked for by `Group::take_store`), then lets the group go on.
async fn store(groups: &Groups, offsets: &Offsets, group: String, (generation, meta): (i32, GroupMeta)) {
    let res = offsets.store_group(&group, meta).await;
    if let Err(e) = &res {
        tracing::warn!("group {group}: storing its metadata failed: {e}");
    }
    if let Some(g) = groups.lock().unwrap().get_mut(&group) {
        g.stored(generation, res.is_ok(), Instant::now());
    }
}

impl Coordinator {
    /// Loads committed offsets and starts the timer task (needs a tokio runtime).
    pub fn open(dir: &Path) -> anyhow::Result<Coordinator> {
        let offsets = Arc::new(Offsets::open(dir)?);
        // Groups come back as last stored; those that only hold offsets come back Empty.
        let now = Instant::now();
        let groups: HashMap<String, Group> = offsets
            .groups()
            .into_iter()
            .map(|(g, meta)| (g, meta.map_or_else(Group::new, |m| Group::restore(m, now))))
            .collect();
        let groups = Arc::new(Mutex::new(groups));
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
                for (id, g) in groups.lock().unwrap().iter_mut() {
                    g.tick(now);
                    stores.extend(g.take_store().map(|r| (id.clone(), r)));
                }
                for (id, r) in stores {
                    let (groups, offsets) = (groups.clone(), offsets.clone());
                    tokio::spawn(async move { store(&groups, &offsets, id, r).await });
                }
            }
        });
        Ok(Coordinator { groups, offsets, loaded: Mutex::new(None) })
    }

    /// Cluster mode: route records to the replicated partition.
    pub fn set_sink(&self, sink: offsets::Sink) {
        self.offsets.set_sink(sink);
    }

    /// Cluster mode: this node became coordinator (leader of `__consumer_offsets` in `epoch`):
    /// load every group and offset from the partition's records.
    pub fn load(&self, frames: &[u8], epoch: i32) {
        self.offsets.reload(frames);
        let now = Instant::now();
        let mut groups = self.groups.lock().unwrap();
        *groups = self
            .offsets
            .groups()
            .into_iter()
            .map(|(g, meta)| (g, meta.map_or_else(Group::new, |m| Group::restore(m, now))))
            .collect();
        tracing::info!("group coordinator: loaded {} groups (leader epoch {epoch})", groups.len());
        *self.loaded.lock().unwrap() = Some(epoch);
    }

    /// Cluster mode: no longer coordinator; parked joins are dropped (clients find the new one).
    pub fn unload(&self) {
        if self.loaded.lock().unwrap().take().is_some() {
            self.groups.lock().unwrap().clear();
            tracing::info!("group coordinator: moved to another node");
        }
    }

    pub fn loaded_epoch(&self) -> Option<i32> {
        *self.loaded.lock().unwrap()
    }
}

/// Cluster mode: the error for a group request this node can't serve now (Kafka's
/// NOT_COORDINATOR / COORDINATOR_LOAD_IN_PROGRESS); None when it is the loaded coordinator.
fn not_serving(b: &Broker) -> Option<i16> {
    b.cluster.as_ref()?;
    match b.store.replica_role(crate::cluster::OFFSETS_TOPIC, 0) {
        Some((crate::data::Role::Leader, e)) if b.groups.loaded_epoch() == Some(e) => None,
        Some((crate::data::Role::Leader, _)) => Some(COORDINATOR_LOAD_IN_PROGRESS),
        _ => Some(NOT_COORDINATOR),
    }
}

impl Coordinator {
    /// Writes the group's metadata record if a state change asked for one.
    async fn persist(&self, group: &str) {
        let rec = self.groups.lock().unwrap().get_mut(group).and_then(Group::take_store);
        if let Some(rec) = rec {
            store(&self.groups, &self.offsets, group.to_string(), rec).await
        }
    }

    /// Drops every group's committed offsets of a deleted topic (admin::delete_topic).
    pub async fn delete_topic_offsets(&self, topic: &str) -> std::io::Result<()> {
        self.offsets.delete_topic(topic).await
    }

    fn join(&self, r: JoinGroupRequest, version: i16) -> oneshot::Receiver<JoinGroupResponse> {
        let (tx, rx) = oneshot::channel();
        let group_id = r.group_id.0.to_string();
        let member_id = r.member_id.to_string();
        if group_id.is_empty() {
            send(tx, join_err(INVALID_GROUP_ID, &member_id));
            return rx;
        }
        if !(MIN_SESSION_MS..=MAX_SESSION_MS).contains(&r.session_timeout_ms) {
            send(tx, join_err(INVALID_SESSION_TIMEOUT, &member_id));
            return rx;
        }
        let j = Join {
            member_id,
            instance_id: r.group_instance_id.map(|i| i.to_string()),
            protocol_type: r.protocol_type.to_string(),
            protocols: r.protocols.into_iter().map(|p| (p.name.to_string(), p.metadata)).collect(),
            session: ms(r.session_timeout_ms),
            // v0 has no rebalance timeout; Kafka uses the session timeout (JoinGroupRequest.java).
            rebalance: ms(if version == 0 { r.session_timeout_ms } else { r.rebalance_timeout_ms }),
        };
        let now = Instant::now();
        let mut groups = self.groups.lock().unwrap();
        // Only an unknown member id creates a group (getOrMaybeCreateClassicGroup).
        if !groups.contains_key(&group_id) && !j.member_id.is_empty() {
            send(tx, join_err(UNKNOWN_MEMBER_ID, &j.member_id));
            return rx;
        }
        let g = groups.entry(group_id).or_insert_with(Group::new);
        if j.member_id.is_empty() {
            g.join_new(j, version, tx, now)
        } else {
            g.join_existing(j, tx, now)
        }
        rx
    }
}

// ---------------------------------------------------------------------------
// API handlers

pub async fn find_coordinator(b: &Broker, r: FindCoordinatorRequest, v: i16) -> FindCoordinatorResponse {
    // Only group keys: transactions (1) and share groups (2) aren't supported, and Kafka answers an
    // unsupported key type with INVALID_REQUEST (KafkaApis.getCoordinator), which clients don't retry.
    // A cluster: the leader of __consumer_offsets partition 0 coordinates every group (created on
    // first use, as Kafka does); until it has a leader clients retry COORDINATOR_NOT_AVAILABLE.
    let found = match &b.cluster {
        Some(c) if r.key_type == 0 => match c.coordinator() {
            Some(found) => Some(found),
            None => {
                ensure_offsets_topic(c);
                None
            }
        },
        _ => Some((b.node_id, b.host.clone(), b.port)),
    };
    let (code, node, host, port) = match found {
        _ if r.key_type != 0 => (INVALID_REQUEST, -1, String::new(), -1),
        Some((node, host, port)) => (0, node, host, port),
        None => (COORDINATOR_NOT_AVAILABLE, -1, String::new(), -1),
    };
    let host = host.as_str();
    let msg = match code {
        0 => None,
        COORDINATOR_NOT_AVAILABLE => Some(s("the group coordinator is not available yet")),
        _ => Some(s("only consumer group coordinators are supported")),
    };
    if v < 4 {
        return FindCoordinatorResponse::default()
            .with_error_code(code)
            .with_error_message(msg)
            .with_node_id(BrokerId(node))
            .with_host(s(host))
            .with_port(port);
    }
    let coordinators = r
        .coordinator_keys
        .into_iter()
        .map(|key| {
            FoundCoordinator::default()
                .with_key(key)
                .with_node_id(BrokerId(node))
                .with_host(s(host))
                .with_port(port)
                .with_error_code(code)
                .with_error_message(msg.clone())
        })
        .collect();
    FindCoordinatorResponse::default().with_coordinators(coordinators)
}

/// Creates `__consumer_offsets` (1 partition, the cluster's default replication factor) once.
fn ensure_offsets_topic(c: &Arc<crate::cluster::Cluster>) {
    static STARTED: std::sync::atomic::AtomicBool = std::sync::atomic::AtomicBool::new(false);
    if c.meta().topics.contains_key(crate::cluster::OFFSETS_TOPIC)
        || STARTED.swap(true, std::sync::atomic::Ordering::SeqCst)
    {
        return;
    }
    let c = c.clone();
    tokio::spawn(async move {
        // Limit: kept forever, not compacted (records carry no keys); compact when it grows large
        let cfg = [("retention.ms".to_string(), "-1".to_string())].into();
        if let Err((code, msg)) = c.create_topic(crate::cluster::OFFSETS_TOPIC, 1, -1, cfg).await {
            tracing::warn!("creating {}: {code} {msg}", crate::cluster::OFFSETS_TOPIC);
        }
        STARTED.store(false, std::sync::atomic::Ordering::SeqCst);
    });
}

pub async fn join_group(b: &Broker, r: JoinGroupRequest, v: i16) -> JoinGroupResponse {
    if let Some(code) = not_serving(b) {
        let mut resp = join_err(code, &r.member_id);
        if v < 7 {
            resp.protocol_name = Some(s(""));
        }
        return resp;
    }
    let group = r.group_id.to_string();
    let rx = b.groups.join(r, v);
    b.groups.persist(&group).await;
    let mut resp = rx.await.unwrap_or_else(|_| join_err(UNKNOWN_MEMBER_ID, ""));
    if v < 7 && resp.protocol_name.is_none() {
        resp.protocol_name = Some(s("")); // non-nullable before v7 (JoinGroupResponse.java)
    }
    resp
}

pub async fn sync_group(b: &Broker, r: SyncGroupRequest, _v: i16) -> SyncGroupResponse {
    if let Some(code) = not_serving(b) {
        return SyncGroupResponse::default().with_error_code(code);
    }
    if r.group_id.is_empty() {
        return SyncGroupResponse::default().with_error_code(INVALID_GROUP_ID); // GroupCoordinatorService.syncGroup
    }
    let (tx, rx) = oneshot::channel();
    let group = r.group_id.to_string();
    {
        let mut groups = b.groups.groups.lock().unwrap();
        match groups.get_mut(r.group_id.as_str()) {
            Some(g) => g.sync(r, tx),
            None => send(tx, SyncGroupResponse::default().with_error_code(UNKNOWN_MEMBER_ID)),
        }
    }
    b.groups.persist(&group).await;
    rx.await.unwrap_or_else(|_| SyncGroupResponse::default().with_error_code(UNKNOWN_MEMBER_ID))
}

pub async fn heartbeat(b: &Broker, r: HeartbeatRequest, _v: i16) -> HeartbeatResponse {
    if let Some(code) = not_serving(b) {
        return HeartbeatResponse::default().with_error_code(code);
    }
    if r.group_id.is_empty() {
        return HeartbeatResponse::default().with_error_code(INVALID_GROUP_ID);
    }
    let mut groups = b.groups.groups.lock().unwrap();
    let code = groups.get_mut(r.group_id.as_str()).map_or(UNKNOWN_MEMBER_ID, |g| g.heartbeat(&r, Instant::now()));
    HeartbeatResponse::default().with_error_code(code)
}

pub async fn leave_group(b: &Broker, r: LeaveGroupRequest, v: i16) -> LeaveGroupResponse {
    if let Some(code) = not_serving(b) {
        return LeaveGroupResponse::default().with_error_code(code);
    }
    if r.group_id.is_empty() {
        return LeaveGroupResponse::default().with_error_code(INVALID_GROUP_ID);
    }
    let members = if v < 3 { vec![MemberIdentity::default().with_member_id(r.member_id)] } else { r.members };
    let out = {
        let mut groups = b.groups.groups.lock().unwrap();
        let Some(g) = groups.get_mut(r.group_id.as_str()) else {
            return LeaveGroupResponse::default().with_error_code(UNKNOWN_MEMBER_ID);
        };
        g.leave(members, Instant::now())
    };
    b.groups.persist(&r.group_id).await;
    if v < 3 {
        // Before v3 a single member's error is the top-level error (LeaveGroupResponse.java).
        return LeaveGroupResponse::default().with_error_code(out[0].error_code);
    }
    LeaveGroupResponse::default().with_members(out)
}

pub async fn offset_commit(b: &Broker, r: OffsetCommitRequest, v: i16) -> OffsetCommitResponse {
    let group = r.group_id.0.to_string();
    // Group checks (OffsetMetadataManager.validateOffsetCommit); one error fails every partition.
    // The empty group id is allowed for old clients, as in Kafka; offsets.rs can't store longer ids.
    let group_err = if let Some(code) = not_serving(b) {
        Some(code)
    } else if group.len() > i16::MAX as usize {
        Some(INVALID_GROUP_ID)
    } else {
        let mut groups = b.groups.groups.lock().unwrap();
        let instance = r.group_instance_id.as_deref();
        match groups.get_mut(&group) {
            Some(g) => {
                let res = g.validate_commit(&r.member_id, instance, r.generation_id_or_member_epoch);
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
            None if r.generation_id_or_member_epoch < 0 => {
                groups.insert(group.clone(), Group::new());
                None
            }
            None if v >= 9 => Some(GROUP_ID_NOT_FOUND),
            None => Some(ILLEGAL_GENERATION),
        }
    };
    let mut entries = vec![];
    let mut topics = vec![];
    for t in r.topics {
        let info = b.store.topic(t.name.as_str());
        let parts: Vec<_> = t
            .partitions
            .into_iter()
            .map(|p| {
                let code = if !info.as_ref().is_some_and(|i| (0..i.partitions).contains(&p.partition_index)) {
                    UNKNOWN_TOPIC_OR_PARTITION
                } else if let Some(e) = group_err {
                    e
                } else if p.committed_metadata.as_ref().is_some_and(|m| m.len() > OFFSET_METADATA_MAX) {
                    OFFSET_METADATA_TOO_LARGE
                } else {
                    let metadata = p.committed_metadata.as_deref().unwrap_or("").to_string();
                    let c = Committed { offset: p.committed_offset, leader_epoch: p.committed_leader_epoch, metadata };
                    entries.push((t.name.to_string(), p.partition_index, c));
                    0
                };
                OffsetCommitResponsePartition::default().with_partition_index(p.partition_index).with_error_code(code)
            })
            .collect();
        topics.push(OffsetCommitResponseTopic::default().with_name(t.name).with_partitions(parts));
    }
    if !entries.is_empty()
        && let Err(e) = b.groups.offsets.commit(&group, entries).await
    {
        tracing::error!("persist offsets for group {group}: {e}");
        for p in topics.iter_mut().flat_map(|t| t.partitions.iter_mut()).filter(|p| p.error_code == 0) {
            p.error_code = NOT_COORDINATOR; // Kafka maps a storage error on commit to this
        }
    }
    OffsetCommitResponse::default().with_topics(topics)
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
    if let Some(code) = not_serving(b) {
        if v < 8 {
            return OffsetFetchResponse::default().with_error_code(code);
        }
        let groups = r
            .groups
            .into_iter()
            .map(|g| OffsetFetchResponseGroup::default().with_group_id(g.group_id).with_error_code(code))
            .collect();
        return OffsetFetchResponse::default().with_groups(groups);
    }
    // require_stable needs no handling: there are no transactional offsets.
    if v < 8 {
        let ts = r.topics.map(|ts| ts.into_iter().map(|t| (t.name, t.partition_indexes)).collect());
        let topics = fetch_group(b, r.group_id.as_str(), ts)
            .into_iter()
            .map(|(name, parts)| {
                let parts = parts
                    .into_iter()
                    .map(|(p, c)| {
                        let (off, epoch, meta) = committed(c);
                        OffsetFetchResponsePartition::default()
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
            let ts = g.topics.map(|ts| ts.into_iter().map(|t| (t.name, t.partition_indexes)).collect());
            let topics = fetch_group(b, g.group_id.as_str(), ts)
                .into_iter()
                .map(|(name, parts)| {
                    let parts = parts
                        .into_iter()
                        .map(|(p, c)| {
                            let (off, epoch, meta) = committed(c);
                            OffsetFetchResponsePartitions::default()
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
    if not_serving(b).is_some() {
        return ListGroupsResponse::default(); // a broker lists only the groups it coordinates
    }
    let wanted = |filter: &[StrBytes], v: &str| filter.is_empty() || filter.iter().any(|f| f.eq_ignore_ascii_case(v));
    let groups = b.groups.groups.lock().unwrap();
    let mut listed: Vec<ListedGroup> = groups
        .iter()
        .filter(|(_, g)| wanted(&r.states_filter, g.state.name()) && wanted(&r.types_filter, "classic"))
        .map(|(id, g)| {
            ListedGroup::default()
                .with_group_id(GroupId(s(id)))
                .with_protocol_type(s(g.protocol_type.as_deref().unwrap_or("")))
                .with_group_state(s(g.state.name()))
                .with_group_type(s("classic"))
        })
        .collect();
    listed.sort_by(|a, b| a.group_id.as_str().cmp(b.group_id.as_str()));
    ListGroupsResponse::default().with_groups(listed)
}

pub async fn describe_groups(b: &Broker, r: DescribeGroupsRequest, v: i16) -> DescribeGroupsResponse {
    if let Some(code) = not_serving(b) {
        let groups =
            r.groups.into_iter().map(|id| DescribedGroup::default().with_group_id(id).with_error_code(code)).collect();
        return DescribeGroupsResponse::default().with_groups(groups);
    }
    let groups = b.groups.groups.lock().unwrap();
    let described = r
        .groups
        .into_iter()
        .map(|id| match groups.get(id.as_str()) {
            Some(g) => g.describe(id),
            None => {
                let d = DescribedGroup::default().with_group_id(id).with_group_state(s("Dead"));
                if v >= 6 { d.with_error_code(GROUP_ID_NOT_FOUND) } else { d }
            }
        })
        .collect();
    DescribeGroupsResponse::default().with_groups(described)
}

pub async fn delete_groups(b: &Broker, r: DeleteGroupsRequest, _v: i16) -> DeleteGroupsResponse {
    if let Some(code) = not_serving(b) {
        let results = r
            .groups_names
            .into_iter()
            .map(|id| DeletableGroupResult::default().with_group_id(id).with_error_code(code))
            .collect();
        return DeleteGroupsResponse::default().with_results(results);
    }
    let mut results = vec![];
    for id in r.groups_names {
        let code = {
            let mut groups = b.groups.groups.lock().unwrap();
            match groups.get(id.as_str()).map(|g| g.state) {
                None => GROUP_ID_NOT_FOUND,
                Some(State::Empty) => {
                    groups.remove(id.as_str());
                    0
                }
                Some(_) => NON_EMPTY_GROUP,
            }
        };
        let code = if code == 0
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

#[cfg(test)]
mod tests;
