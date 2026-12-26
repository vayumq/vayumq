// SPDX-License-Identifier: AGPL-3.0-only
// Copyright (c) 2026 Cubiconix Technologies Private Limited

//! Share groups (KIP-932, "queues for Kafka"): many consumers read the same partitions, each
//! record is handed to one of them at a time and acknowledged one by one.
//!
//! Three roles, as in Kafka:
//! - **Group coordinator** (the node that coordinates consumer groups): ShareGroupHeartbeat
//!   (membership, server-side assignment, `members.rs`), ShareGroupDescribe, ListGroups /
//!   DeleteGroups for share groups, group configs (kafka-configs.sh --entity-type groups) and the
//!   share-offset admin APIs. Kafka: GroupMetadataManager.shareGroup*, GroupConfigManager.
//! - **Share coordinator** (here the same node): the durable state of every share partition
//!   (`state.rs`), written to the consumer-offsets log, so it has the same durability and
//!   replication as committed offsets. Partition leaders read and write it with Kafka's
//!   Read/Write/InitializeShareGroupState semantics (leader-epoch and state-epoch fencing), over
//!   the internal port in a cluster. Kafka: share-coordinator/ShareCoordinatorShard.java.
//! - **Partition leader**: ShareFetch and ShareAcknowledge, share sessions (`session.rs`) and the
//!   in-memory share partitions (`partition.rs`): acquisition locks with
//!   `share.record.lock.duration.ms`, delivery counts with `share.delivery.count.limit`, SPSO/SPEO,
//!   `share.partition.max.record.locks`. Every acknowledgement is persisted before it is
//!   answered; acquisitions are not (Kafka neither), so after a leader change records that were
//!   acquired but not acknowledged are delivered again. Kafka: SharePartitionManager,
//!   SharePartition, ShareSessionCache, KafkaApis.handleShareFetchRequest/handleShareAcknowledgeRequest.
//!
//! Group-level configs and their Kafka names/ranges: `GROUP_CONFIGS`; the broker defaults are
//! Kafka's (group.share.record.lock.duration.ms = 30 s, group.share.delivery.count.limit = 5, ...).

pub mod members;
pub mod partition;
pub mod session;
pub mod state;

use std::collections::{BTreeMap, HashMap};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use bytes::Bytes;
use kafka_protocol::messages::describe_configs_request::DescribeConfigsResource;
use kafka_protocol::messages::describe_configs_response::{DescribeConfigsResourceResult, DescribeConfigsResult};
use kafka_protocol::messages::incremental_alter_configs_request::AlterConfigsResource;
use kafka_protocol::messages::incremental_alter_configs_response::AlterConfigsResourceResponse;
use kafka_protocol::messages::list_groups_response::ListedGroup;
use kafka_protocol::messages::*;
use kafka_protocol::protocol::StrBytes;
use serde::{Deserialize, Serialize};
use tokio::sync::Notify;
use uuid::Uuid;

use crate::auth::{self, Authz, acl};
use crate::server::Broker;
use partition::{Ack, Limits, SharePartition};
use state::{GroupRec, Rec, Snapshot};

/// APIs this module answers. ShareFetch/ShareAcknowledge v2 (RENEW, KIP-1222) and
/// DescribeShareGroupOffsets v1 (lag) need a newer codec; clients use v1/v0 with this broker.
pub const SUPPORTED: &[(ApiKey, i16, i16)] = &[
    (ApiKey::ShareGroupHeartbeat, 1, 1),
    (ApiKey::ShareGroupDescribe, 1, 1),
    (ApiKey::ShareFetch, 1, 1),
    (ApiKey::ShareAcknowledge, 1, 1),
    (ApiKey::DescribeShareGroupOffsets, 0, 0),
    (ApiKey::AlterShareGroupOffsets, 0, 0),
    (ApiKey::DeleteShareGroupOffsets, 0, 0),
];

/// `share.version` 1: share groups (Kafka 4.2+ finalizes it by default; 2 adds DLQs, not here).
pub const FEATURE: (&str, i16) = ("share.version", 1);

const UNKNOWN_SERVER_ERROR: i16 = -1;
const OFFSET_OUT_OF_RANGE: i16 = 1;
const UNKNOWN_TOPIC_OR_PARTITION: i16 = 3;
const NOT_LEADER_OR_FOLLOWER: i16 = 6;
const COORDINATOR_NOT_AVAILABLE: i16 = 15;
const UNKNOWN_MEMBER_ID: i16 = 25;
const INVALID_GROUP_ID: i16 = 24;
const INVALID_CONFIG: i16 = 40;
const INVALID_REQUEST: i16 = 42;
const NON_EMPTY_GROUP: i16 = 68;
const GROUP_ID_NOT_FOUND: i16 = 69;
const FENCED_LEADER_EPOCH: i16 = 74;
const UNKNOWN_TOPIC_ID: i16 = 100;
const FENCED_STATE_EPOCH: i16 = 124;

/// Group configs: (name, Kafka default, min, max) for the numeric ones (GroupConfig.java, with
/// the broker bounds of ShareGroupConfig / GroupCoordinatorConfig).
const GROUP_CONFIGS: &[(&str, &str, i64, i64)] = &[
    ("share.auto.offset.reset", "latest", 0, 0),
    ("share.delivery.count.limit", "5", 2, 10),
    ("share.heartbeat.interval.ms", "5000", 5_000, 15_000),
    ("share.isolation.level", "read_uncommitted", 0, 0),
    ("share.partition.max.record.locks", "2000", 100, 4_000),
    ("share.record.lock.duration.ms", "30000", 15_000, 60_000),
    ("share.session.timeout.ms", "45000", 45_000, 60_000),
    // VayuMQ: retry backoff for released and timed-out records (share/partition.rs), 0 = off.
    ("vayu.share.retry.backoff.ms", "0", 0, 3_600_000),
    ("vayu.share.retry.backoff.max.ms", "600000", 0, 86_400_000),
];

/// Names of the group configs (AlterConfigs resets every one it does not list).
pub fn group_config_names() -> impl Iterator<Item = &'static str> {
    GROUP_CONFIGS.iter().map(|c| c.0)
}

/// Ticker for lock expiry and member sessions.
const TICK: Duration = Duration::from_millis(100);
/// Bytes read from one partition per fetch (at least one batch).
const READ_CHUNK: usize = 1 << 20;
const RPC_TIMEOUT: Duration = Duration::from_secs(15);

fn s(v: impl Into<String>) -> StrBytes {
    StrBytes::from_string(v.into())
}

// ---------------------------------------------------------------------------
// Group configs

/// A group's effective settings: its configs over the defaults.
#[derive(Clone, Debug, Default)]
pub struct Cfg(BTreeMap<String, String>);

impl Cfg {
    fn get(&self, k: &str) -> &str {
        self.0.get(k).map(String::as_str).unwrap_or_else(|| GROUP_CONFIGS.iter().find(|c| c.0 == k).map_or("", |c| c.1))
    }
    fn int(&self, k: &str) -> i64 {
        self.get(k).parse().unwrap_or(0)
    }
    fn ms(&self, k: &str) -> Duration {
        Duration::from_millis(self.int(k).max(0) as u64)
    }
    pub fn limits(&self) -> Limits {
        Limits {
            lock: self.ms("share.record.lock.duration.ms"),
            delivery_limit: self.int("share.delivery.count.limit") as u16,
            max_locks: self.int("share.partition.max.record.locks") as usize,
            backoff: self.ms("vayu.share.retry.backoff.ms"),
            backoff_max: self.ms("vayu.share.retry.backoff.max.ms"),
        }
    }
}

/// share.auto.offset.reset: latest | earliest | by_duration:<ISO-8601 duration> (KIP-1106).
fn reset_timestamp(v: &str, now_ms: i64) -> Option<i64> {
    match v.to_ascii_lowercase().as_str() {
        "latest" => Some(-1),
        "earliest" => Some(-2),
        d => Some(now_ms - iso_duration_ms(d.strip_prefix("by_duration:")?)?),
    }
}

/// `PnDTnHnMn.nS` (java.time.Duration.parse, non-negative) in milliseconds.
fn iso_duration_ms(d: &str) -> Option<i64> {
    let rest = d.strip_prefix('p')?;
    let (days, time) = match rest.split_once('t') {
        Some((a, b)) => (a, Some(b)),
        None => (rest, None),
    };
    if days.is_empty() && time.is_none() {
        return None;
    }
    let mut ms = 0f64;
    if !days.is_empty() {
        ms += days.strip_suffix('d')?.parse::<f64>().ok()? * 86_400_000.0;
    }
    if let Some(mut t) = time {
        if t.is_empty() {
            return None;
        }
        for (unit, scale) in [('h', 3_600_000.0), ('m', 60_000.0), ('s', 1_000.0)] {
            if let Some(i) = t.find(unit) {
                ms += t[..i].parse::<f64>().ok()? * scale;
                t = &t[i + 1..];
            }
        }
        if !t.is_empty() {
            return None;
        }
    }
    (ms >= 0.0 && ms.is_finite()).then_some(ms as i64)
}

fn validate_config(k: &str, v: &str) -> Result<(), String> {
    let Some((_, _, min, max)) = GROUP_CONFIGS.iter().find(|c| c.0 == k) else {
        return Err(format!("Unknown group config name: {k}"));
    };
    let ok = match k {
        "share.auto.offset.reset" => reset_timestamp(v, 0).is_some(),
        "share.isolation.level" => matches!(v, "read_committed" | "read_uncommitted"),
        _ => v.parse::<i64>().is_ok_and(|n| (*min..=*max).contains(&n)),
    };
    if ok { Ok(()) } else { Err(format!("Invalid value {v} for configuration {k}")) }
}

// ---------------------------------------------------------------------------
// State kept on every broker

type Key = (String, String, i32); // group, topic, partition

/// A share partition on its leader, loaded on first use.
struct Slot {
    sp: Option<SharePartition>,
    cfg: Cfg,
    topic_id: Uuid,
    /// The last write of `sp` failed (share coordinator down or moving): the tick writes it again
    /// from this time, as Kafka's persister retries, or the stored state (what a new leader loads
    /// and DescribeShareGroupOffsets reports) stays behind until the next change.
    retry: Option<Instant>,
}

/// Coordinator: the live membership of share groups (not persisted, members rejoin after a move).
#[derive(Default)]
struct Live {
    /// The coordinator partitions loaded (with their leader epochs) these belong to.
    loaded: HashMap<i32, i32>,
    groups: HashMap<String, members::Group>,
}

#[derive(Default)]
pub struct Shares {
    /// By topic id too (SharePartitionManager's TopicIdPartition): a topic deleted and created
    /// again under the same name starts a new share partition.
    slots: Mutex<HashMap<(Key, Uuid), Arc<tokio::sync::Mutex<Slot>>>>,
    sessions: Mutex<session::Sessions>,
    live: Mutex<Live>,
    /// Serializes the share coordinator's checks and writes (and heartbeats' group records).
    // Limit: one lock for every share group's state writes and heartbeats on the coordinator; per-group
    // locks if many busy share groups share one coordinator
    coord: tokio::sync::Mutex<()>,
    /// Records became available without new data (released, lock expired): waiting fetches rescan.
    changed: Notify,
    /// Idle internal connections to the coordinator, by node.
    conns: Mutex<HashMap<i32, Vec<crate::cluster::rpc::Conn>>>,
}

impl Shares {
    fn slot(&self, key: &Key, topic_id: Uuid) -> Arc<tokio::sync::Mutex<Slot>> {
        self.slots
            .lock()
            .unwrap()
            .entry((key.clone(), topic_id))
            .or_insert_with(|| {
                Arc::new(tokio::sync::Mutex::new(Slot { sp: None, cfg: Cfg::default(), topic_id, retry: None }))
            })
            .clone()
    }
}

fn shares(b: &Broker) -> &Shares {
    &b.groups.shares
}

/// Starts the ticker: acquisition-lock expiry, member session expiry, dropping share partitions
/// this node no longer leads.
pub fn spawn(b: Arc<Broker>) {
    let weak = Arc::downgrade(&b);
    drop(b);
    tokio::spawn(async move {
        let mut every = tokio::time::interval(TICK);
        every.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
        loop {
            every.tick().await;
            let Some(b) = weak.upgrade() else { return };
            tick(&b).await;
        }
    });
}

async fn tick(b: &Arc<Broker>) {
    let now = Instant::now();
    // Limit: scans every share partition each tick; a timer wheel if there are 100k of them
    let slots: Vec<((Key, Uuid), Arc<tokio::sync::Mutex<Slot>>)> =
        shares(b).slots.lock().unwrap().iter().map(|(k, v)| (k.clone(), v.clone())).collect();
    for ((key, id), slot) in slots {
        let Ok(mut s) = slot.clone().try_lock_owned() else { continue };
        if b.store.topic(&key.1).is_none_or(|t| t.id != id) {
            // The topic was deleted (SharePartitionListener.onDeleted).
            shares(b).slots.lock().unwrap().remove(&(key, id));
            continue;
        }
        let Some(sp) = &s.sp else { continue };
        if b.store.share_leader(&key.1, key.2) != Ok(sp.leader_epoch) {
            s.sp = None; // no longer leader here: the new leader loads the persisted state
            continue;
        }
        if s.retry.is_some_and(|t| t <= now) || sp.next_expiry().is_some_and(|t| t <= now) {
            let b = b.clone();
            tokio::spawn(async move {
                let lim = s.cfg.limits();
                let Some(sp) = s.sp.as_mut() else { return };
                let (expired, due) = (sp.expire(now, &lim), sp.wake_due(now));
                if expired || s.retry.is_some() {
                    // Kafka goes ahead with the transition even when the write fails.
                    if let Err(code) = persist(&b, &key, &mut s).await {
                        tracing::debug!("share {key:?}: persisting lock expiry: error {code}");
                    }
                }
                if expired || due {
                    shares(&b).changed.notify_waiters();
                }
            });
        }
    }
    // Coordinator: member sessions, of the groups this node coordinates.
    {
        let topics = topic_partitions(b);
        let part = |t: &str| topics.get(t).map(|x| x.1);
        let mut bumped = vec![];
        with_live(b, |groups| {
            for (id, g) in groups.iter_mut().filter(|(id, _)| crate::group::not_serving(b, id).is_none()) {
                let before = g.epoch;
                for m in g.expire(now, &part) {
                    tracing::info!("share group {id}: member {m} session expired");
                }
                if g.epoch != before {
                    bumped.push((id.clone(), g.epoch));
                }
            }
        });
        for (id, epoch) in bumped {
            let b = b.clone();
            tokio::spawn(async move {
                let _c = shares(&b).coord.lock().await;
                if let Err(e) = store_group_epoch(&b, &id, epoch).await {
                    tracing::warn!("share group {id}: storing epoch {epoch}: {e}");
                }
            });
        }
    }
}

/// Topic name -> (id, partitions) as clients see them.
fn topic_partitions(b: &Broker) -> HashMap<String, (Uuid, i32)> {
    b.topic_infos().into_iter().map(|t| (t.name, (t.id, t.partitions))).collect()
}

// ---------------------------------------------------------------------------
// Share coordinator (local or over the internal port)

#[derive(Serialize, Deserialize, Debug)]
pub enum Rpc {
    /// ReadShareGroupState from a partition leader that is loading the partition in `leader_epoch`.
    Read { group: String, topic: Uuid, partition: i32, leader_epoch: i32 },
    /// WriteShareGroupState: the partition's new snapshot.
    Write { group: String, topic: Uuid, partition: i32, snapshot: Snapshot },
    /// The group's configs.
    Configs { group: String },
    /// IncrementalAlterConfigs for a group: (name, Some(value) = set / None = delete).
    AlterConfigs { group: String, changes: Vec<(String, Option<String>)>, validate_only: bool },
}

impl Rpc {
    fn group(&self) -> &str {
        match self {
            Rpc::Read { group, .. }
            | Rpc::Write { group, .. }
            | Rpc::Configs { group }
            | Rpc::AlterConfigs { group, .. } => group,
        }
    }
}

#[derive(Serialize, Deserialize, Debug, Default)]
pub struct Reply {
    snapshot: Option<Snapshot>,
    configs: BTreeMap<String, String>,
}

type RpcResult = Result<Reply, (i16, String)>;

async fn coord(b: &Broker, req: Rpc) -> RpcResult {
    let Some(c) = &b.cluster else { return serve_local(b, req).await };
    let Some((id, ..)) = c.coordinator(crate::cluster::OFFSETS_TOPIC, req.group()) else {
        crate::group::ensure_topic(c, crate::cluster::OFFSETS_TOPIC);
        return Err((COORDINATOR_NOT_AVAILABLE, "no group coordinator yet".into()));
    };
    if id == b.node_id {
        return serve_local(b, req).await;
    }
    let Some(addr) = c.peers.get(&id) else { return Err((COORDINATOR_NOT_AVAILABLE, format!("unknown node {id}"))) };
    let body = serde_json::to_vec(&req).expect("invariant: Rpc serializes");
    let mut conn = shares(b)
        .conns
        .lock()
        .unwrap()
        .get_mut(&id)
        .and_then(Vec::pop)
        .unwrap_or_else(|| crate::cluster::rpc::Conn::new(addr.clone()));
    let out = conn.call(crate::cluster::rpc::SHARE, &body, RPC_TIMEOUT).await;
    let res = match out {
        Ok(out) => serde_json::from_slice::<RpcResult>(&out)
            .unwrap_or_else(|e| Err((UNKNOWN_SERVER_ERROR, format!("bad share coordinator reply: {e}")))),
        Err(e) => return Err((COORDINATOR_NOT_AVAILABLE, format!("share coordinator {id}: {e}"))),
    };
    shares(b).conns.lock().unwrap().entry(id).or_default().push(conn);
    res
}

/// The internal-port handler (cluster.rs).
pub async fn serve_rpc(b: &Broker, body: &[u8]) -> std::io::Result<Vec<u8>> {
    let req: Rpc = serde_json::from_slice(body).map_err(std::io::Error::other)?;
    Ok(serde_json::to_vec(&serve_local(b, req).await).expect("invariant: replies serialize"))
}

/// Writes share records, all of one group, to the group's coordinator partition.
async fn append(b: &Broker, recs: Vec<Rec>) -> Result<(), (i16, String)> {
    let Some(group) = recs.first().map(|r| r.group().to_string()) else { return Ok(()) };
    debug_assert!(recs.iter().all(|r| r.group() == group));
    b.groups.offsets().append_share(&group, recs).await.map_err(|e| {
        tracing::warn!("share coordinator: storing state failed: {e}");
        (crate::group::NOT_COORDINATOR, format!("storing share state failed: {e}"))
    })
}

fn group_rec(b: &Broker, group: &str) -> Option<GroupRec> {
    b.groups.offsets().share(group, |s| s.groups.get(group).cloned())
}

async fn serve_local(b: &Broker, req: Rpc) -> RpcResult {
    if let Some(code) = crate::group::not_serving(b, req.group()) {
        return Err((code, "not the share coordinator".into()));
    }
    let _c = shares(b).coord.lock().await;
    let o = b.groups.offsets();
    match req {
        Rpc::Read { group, topic, partition, leader_epoch } => {
            let key = (group.clone(), topic, partition);
            let (cur, grp) = o.share(&group, |s| (s.parts.get(&key).cloned(), s.groups.get(&group).cloned()));
            let configs = grp.as_ref().map(|g| g.configs.clone()).unwrap_or_default();
            // Reading in a newer leader epoch fences the older leader's writes from now on.
            let snap = match cur {
                Some(s) if s.leader_epoch > leader_epoch => {
                    return Err((FENCED_LEADER_EPOCH, format!("leader epoch {leader_epoch} < {}", s.leader_epoch)));
                }
                Some(s) if s.leader_epoch == leader_epoch => s,
                cur => {
                    let epoch = grp.map_or(0, |g| g.epoch.max(0));
                    let mut s =
                        cur.unwrap_or(Snapshot { state_epoch: epoch, leader_epoch, start: -1, batches: vec![] });
                    s.leader_epoch = leader_epoch;
                    append(b, vec![Rec::State(group, topic, partition, s.clone())]).await?;
                    s
                }
            };
            Ok(Reply { snapshot: Some(snap), configs })
        }
        Rpc::Write { group, topic, partition, snapshot } => {
            let key = (group.clone(), topic, partition);
            let (cur, configs) =
                o.share(&group, |s| (s.parts.get(&key).cloned(), s.groups.get(&group).map(|g| g.configs.clone())));
            let Some(cur) = cur else {
                return Err((INVALID_REQUEST, "the share partition is not initialized".into()));
            };
            if cur.leader_epoch > snapshot.leader_epoch {
                return Err((FENCED_LEADER_EPOCH, "a newer partition leader owns this share partition".into()));
            }
            if cur.state_epoch > snapshot.state_epoch {
                return Err((FENCED_STATE_EPOCH, "the share partition's offsets were altered".into()));
            }
            append(b, vec![Rec::State(group, topic, partition, snapshot)]).await?;
            Ok(Reply { snapshot: None, configs: configs.unwrap_or_default() })
        }
        Rpc::Configs { group } => {
            Ok(Reply { snapshot: None, configs: group_rec(b, &group).unwrap_or_default().configs })
        }
        Rpc::AlterConfigs { group, changes, validate_only } => {
            // Configs alone do not make a share group: epoch -1 until a member joins.
            let mut g = group_rec(b, &group).unwrap_or(GroupRec { epoch: -1, configs: BTreeMap::new() });
            for (k, v) in changes {
                match v {
                    Some(v) => {
                        validate_config(&k, &v).map_err(|e| (INVALID_CONFIG, e))?;
                        g.configs.insert(k, v);
                    }
                    None => {
                        validate_config(&k, GROUP_CONFIGS.iter().find(|c| c.0 == k).map_or("", |c| c.1))
                            .map_err(|e| (INVALID_CONFIG, e))?;
                        g.configs.remove(&k);
                    }
                }
            }
            if !validate_only {
                append(b, vec![Rec::Group(group, g.clone())]).await?;
            }
            Ok(Reply { snapshot: None, configs: g.configs })
        }
    }
}

/// Persists the group's epoch (keeping its configs). Caller holds `coord`.
async fn store_group_epoch(b: &Broker, group: &str, epoch: i32) -> Result<(), String> {
    let mut g = group_rec(b, group).unwrap_or_default();
    if g.epoch == epoch {
        return Ok(());
    }
    g.epoch = epoch;
    append(b, vec![Rec::Group(group.to_string(), g)]).await.map_err(|e| e.1)
}

// ---------------------------------------------------------------------------
// Partition leader: loading, persisting, acquiring

/// Makes sure the slot holds the share partition, loaded in this node's current leader epoch.
async fn ensure_loaded(b: &Broker, key: &Key, s: &mut Slot) -> Result<(), i16> {
    let (group, topic, p) = (&key.0, &key.1, key.2);
    let epoch = b.store.share_leader(topic, p)?;
    if s.sp.as_ref().is_some_and(|sp| sp.leader_epoch == epoch) {
        return Ok(());
    }
    s.sp = None;
    let read = Rpc::Read { group: group.clone(), topic: s.topic_id, partition: p, leader_epoch: epoch };
    let reply = coord(b, read).await.map_err(|(code, msg)| {
        tracing::debug!("share {key:?}: reading state: {code} {msg}");
        code
    })?;
    s.cfg = Cfg(reply.configs);
    let mut snap = reply.snapshot.unwrap_or_default();
    let resolve = snap.start < 0;
    if resolve {
        // A new share partition: share.auto.offset.reset (SharePartition.startOffsetDuringInitialization).
        let ts = reset_timestamp(s.cfg.get("share.auto.offset.reset"), crate::client::now_ms()).unwrap_or(-1);
        snap.start =
            b.store.share_offset_for(topic, p, ts).or_else(|| b.store.share_offset_for(topic, p, -1)).unwrap_or(0);
        snap.batches.clear();
    }
    let mut sp = SharePartition::load(&snap, epoch);
    let skipped = sp.skip_to(b.store.share_log_start(topic, p).unwrap_or(0));
    s.sp = Some(sp);
    s.retry = None; // as stored
    if resolve || skipped {
        // Make the start offset durable now, so a new leader starts at the same place.
        persist(b, key, s).await?;
    }
    tracing::info!(
        "share group {group}: loaded {topic}-{p} in leader epoch {epoch}: start {}, end {}",
        s.sp.as_ref().map_or(-1, SharePartition::start),
        s.sp.as_ref().map_or(-1, SharePartition::end)
    );
    Ok(())
}

/// Writes the slot's snapshot to the share coordinator. A fenced leader forgets the partition
/// (the next request loads it again).
async fn persist(b: &Broker, key: &Key, s: &mut Slot) -> Result<(), i16> {
    let Some(sp) = &s.sp else { return Err(UNKNOWN_SERVER_ERROR) };
    let w = Rpc::Write { group: key.0.clone(), topic: s.topic_id, partition: key.2, snapshot: sp.snapshot() };
    match coord(b, w).await {
        Ok(reply) => {
            s.cfg = Cfg(reply.configs); // group config changes reach leaders with their next write
            s.retry = None;
            Ok(())
        }
        Err((code, msg)) => {
            tracing::info!("share {key:?}: writing state: {code} {msg}");
            s.retry = Some(Instant::now() + Duration::from_secs(1));
            if matches!(code, FENCED_LEADER_EPOCH | FENCED_STATE_EPOCH | INVALID_REQUEST) {
                s.sp = None;
            }
            Err(code)
        }
    }
}

/// One partition's fetch result.
#[derive(Default)]
struct Got {
    error: i16,
    records: Bytes,
    acquired: Vec<(i64, i64, i16)>,
}

/// Record batches in `data`: (base offset, last offset, byte start, byte end).
fn batches(data: &[u8]) -> Vec<(i64, i64, usize, usize)> {
    let mut out = vec![];
    let mut at = 0;
    while at + 27 <= data.len() {
        let base = i64::from_be_bytes(data[at..at + 8].try_into().expect("invariant: 8 bytes"));
        let len = i32::from_be_bytes(data[at + 8..at + 12].try_into().expect("invariant: 4 bytes"));
        let delta = i32::from_be_bytes(data[at + 23..at + 27].try_into().expect("invariant: 4 bytes"));
        let end = at + 12 + len.max(0) as usize;
        if len < 15 || end > data.len() {
            break;
        }
        out.push((base, base + delta as i64, at, end));
        at = end;
    }
    out
}

/// Unsigned LEB128 varint with zigzag (the record format's varint/varlong). Returns (value, next).
fn varint(d: &[u8], mut at: usize) -> Option<(i64, usize)> {
    let mut v: u64 = 0;
    for shift in (0..64).step_by(7) {
        let b = *d.get(at)?;
        at += 1;
        v |= ((b & 0x7f) as u64) << shift;
        if b & 0x80 == 0 {
            return Some((((v >> 1) as i64) ^ -((v & 1) as i64), at));
        }
    }
    None
}

/// The batches of `data` that belong to aborted transactions, as (base, last) offsets: Kafka's
/// SharePartition.fetchAbortedTransactionRecordBatches. `aborted` is the fetch's list of
/// (producer id, first offset) of aborted transactions overlapping the data.
fn aborted_batches(data: &[u8], found: &[(i64, i64, usize, usize)], aborted: &[(i64, i64)]) -> Vec<(i64, i64)> {
    const TRANSACTIONAL: u16 = 0x10;
    const CONTROL: u16 = 0x20;
    let mut pending: Vec<(i64, i64)> = aborted.to_vec();
    pending.sort_by_key(|a| std::cmp::Reverse(a.1)); // pop() takes the lowest first offset
    let mut producers = std::collections::HashSet::new();
    let mut out = vec![];
    for &(base, last, at, end) in found {
        let b = &data[at..end];
        if b.len() < 61 {
            continue;
        }
        let attrs = u16::from_be_bytes([b[21], b[22]]);
        let pid = i64::from_be_bytes(b[43..51].try_into().expect("invariant: 8 bytes"));
        if pid < 0 {
            continue; // no producer id
        }
        while pending.last().is_some_and(|a| a.1 <= last) {
            producers.insert(pending.pop().expect("invariant: checked").0);
        }
        if attrs & CONTROL != 0 {
            // A control batch is never compressed; its first record's key is (version i16, type i16),
            // type 0 = ABORT (ControlRecordType).
            let key_type = (|| {
                let (_, at) = varint(b, 61)?; // record length
                let (_, at) = varint(b, at + 1)?; // after attributes: timestamp delta
                let (_, at) = varint(b, at)?; // offset delta
                let (klen, at) = varint(b, at)?;
                (klen >= 4).then(|| b.get(at + 2..at + 4).map(|t| i16::from_be_bytes([t[0], t[1]])))?
            })();
            if key_type == Some(0) {
                producers.remove(&pid);
            }
        } else if attrs & TRANSACTIONAL != 0 && producers.contains(&pid) {
            out.push((base, last));
        }
    }
    out
}

async fn acquire(
    b: &Broker,
    key: &Key,
    topic_id: Uuid,
    member: &Arc<str>,
    max_records: usize,
    max_bytes: usize,
) -> Got {
    let slot = shares(b).slot(key, topic_id);
    let mut s = slot.lock().await;
    if let Err(error) = ensure_loaded(b, key, &mut s).await {
        return Got { error, ..Default::default() };
    }
    let lim = s.cfg.limits();
    // share.isolation.level: read_committed reads below the last stable offset and skips aborted
    // transactions (Kafka builds the share fetch's FetchIsolation from this group config).
    let committed = s.cfg.get("share.isolation.level") == "read_committed";
    let sp = s.sp.as_mut().expect("invariant: loaded above");
    let limit = max_bytes.min(READ_CHUNK);
    let mut read = b.store.share_read(&key.1, key.2, sp.fetch_offset(), limit, committed);
    if let Err(OFFSET_OUT_OF_RANGE) = read {
        // Retention deleted records below the window: they are archived (Kafka: on LSO movement).
        sp.skip_to(b.store.share_log_start(&key.1, key.2).unwrap_or(0));
        read = b.store.share_read(&key.1, key.2, sp.fetch_offset(), limit, committed);
    }
    let (data, aborted) = match read {
        Ok(x) => x,
        Err(error) => return Got { error, ..Default::default() },
    };
    let found = batches(&data);
    let spans: Vec<(i64, i64)> = found.iter().map(|x| (x.0, x.1)).collect();
    let acquired = sp.acquire(member, &spans, max_records, &lim, Instant::now());
    let acquired = sp.archive_aborted(member, acquired, &aborted_batches(&data, &found, &aborted));
    let (Some(first), Some(last)) = (acquired.first().map(|a| a.0), acquired.last().map(|a| a.1)) else {
        return Got::default();
    };
    // Only the batches holding acquired records go back.
    let from = found.iter().find(|x| x.1 >= first).map_or(0, |x| x.2);
    let to = found.iter().rev().find(|x| x.0 <= last).map_or(0, |x| x.3);
    Got { error: 0, records: data.slice(from..to.max(from)), acquired }
}

/// Acknowledges one partition's batches; answered only once the new state is durable.
async fn acknowledge(b: &Broker, key: &Key, topic_id: Uuid, member: &str, acks: Vec<Ack>) -> i16 {
    let slot = shares(b).slot(key, topic_id);
    let mut s = slot.lock().await;
    if let Err(code) = ensure_loaded(b, key, &mut s).await {
        return code;
    }
    let lim = s.cfg.limits();
    let sp = s.sp.as_mut().expect("invariant: loaded above");
    let before = sp.clone();
    let had_available = sp.has_available();
    if let Err(code) = sp.acknowledge(member, &acks, &lim, Instant::now()) {
        return code;
    }
    let released = !had_available && sp.has_available();
    if let Err(code) = persist(b, key, &mut s).await {
        if s.sp.is_some() {
            s.sp = Some(before); // not durable: as if never acknowledged
        }
        return code;
    }
    if released {
        shares(b).changed.notify_waiters();
    }
    0
}

/// Releases what `member` holds in these partitions (its session ended), then forgets the
/// group's share partitions here if no member of it has a session left (Kafka's onGroupEmpty).
async fn release(b: &Broker, group: &str, member: &str, parts: Vec<session::Part>) {
    let ids: HashMap<Uuid, String> = b.topic_infos().into_iter().map(|t| (t.id, t.name)).collect();
    for (tid, p) in parts {
        let Some(topic) = ids.get(&tid) else { continue };
        let key = (group.to_string(), topic.clone(), p);
        let Some(slot) = shares(b).slots.lock().unwrap().get(&(key.clone(), tid)).cloned() else { continue };
        let mut s = slot.lock().await;
        let lim = s.cfg.limits();
        if s.sp.as_mut().is_some_and(|sp| sp.release(member, &lim, Instant::now())) {
            if let Err(code) = persist(b, &key, &mut s).await {
                tracing::debug!("share {key:?}: persisting release: error {code}");
            }
            shares(b).changed.notify_waiters();
        }
    }
    if !shares(b).sessions.lock().unwrap().group_active(group) {
        // Not one in use right now (two copies of one share partition must never both write).
        shares(b).slots.lock().unwrap().retain(|k, v| k.0.0 != group || Arc::strong_count(v) > 1);
    }
}

/// A client connection closed: its share sessions end and their records are released now
/// instead of when their locks run out (Kafka's ShareSessionCache disconnect listener).
pub fn disconnected(b: &Arc<Broker>, conn: u64) {
    let gone = shares(b).sessions.lock().unwrap().disconnected(conn);
    if gone.is_empty() {
        return;
    }
    let b = b.clone();
    tokio::spawn(async move {
        for (group, member, parts) in gone {
            tracing::debug!("share group {group}: member {member} disconnected; releasing its records");
            release(&b, &group, &member, parts).await;
        }
    });
}

/// Every connection gets an id, for its share sessions.
pub fn next_conn_id() -> u64 {
    static NEXT: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(1);
    NEXT.fetch_add(1, std::sync::atomic::Ordering::Relaxed)
}

// ---------------------------------------------------------------------------
// Request handlers

/// Dispatches the share APIs (server.rs). `client` is the request header's client id.
/// `listener`: the connection's (NOT_LEADER_OR_FOLLOWER answers carry endpoints on it).
pub async fn handle(
    b: &Broker,
    req: RequestKind,
    az: &Authz,
    conn: u64,
    client: String,
    listener: usize,
) -> Option<ResponseKind> {
    Some(match req {
        RequestKind::ShareGroupHeartbeat(r) => ResponseKind::ShareGroupHeartbeat(heartbeat(b, r, az, &client).await),
        RequestKind::ShareGroupDescribe(r) => ResponseKind::ShareGroupDescribe(describe(b, r, az)),
        RequestKind::ShareFetch(r) => ResponseKind::ShareFetch(fetch(b, r, az, conn, listener).await),
        RequestKind::ShareAcknowledge(r) => ResponseKind::ShareAcknowledge(share_acknowledge(b, r, az, listener).await),
        RequestKind::DescribeShareGroupOffsets(r) => {
            ResponseKind::DescribeShareGroupOffsets(describe_offsets(b, r, az))
        }
        RequestKind::AlterShareGroupOffsets(r) => ResponseKind::AlterShareGroupOffsets(alter_offsets(b, r, az).await),
        RequestKind::DeleteShareGroupOffsets(r) => {
            ResponseKind::DeleteShareGroupOffsets(delete_offsets(b, r, az).await)
        }
        _ => return None,
    })
}

/// The live groups for the coordinator, (re)created from what is stored after a coordinator
/// move: those of a partition no longer loaded, or loaded again in a new epoch, are dropped.
fn with_live<T>(b: &Broker, f: impl FnOnce(&mut HashMap<String, members::Group>) -> T) -> T {
    let mut live = shares(b).live.lock().unwrap();
    let loaded = b.groups.loaded();
    if live.loaded != loaded {
        let before = std::mem::take(&mut live.loaded);
        let o = b.groups.offsets();
        live.groups.retain(|id, _| {
            let p = o.partition(id);
            loaded.get(&p).is_some_and(|e| before.get(&p) == Some(e))
        });
        live.loaded = loaded;
    }
    f(&mut live.groups)
}

async fn heartbeat(b: &Broker, r: ShareGroupHeartbeatRequest, az: &Authz, client: &str) -> ShareGroupHeartbeatResponse {
    let err = |code: i16, msg: &str| {
        ShareGroupHeartbeatResponse::default()
            .with_error_code(code)
            .with_error_message(Some(s(msg)))
            .with_member_id(None)
    };
    let group = r.group_id.to_string();
    if !az.group(acl::READ, &group) {
        return err(auth::GROUP_AUTHORIZATION_FAILED, "Group authorization failed.");
    }
    if r.member_id.is_empty() || group.is_empty() || r.rack_id.as_ref().is_some_and(|x| x.is_empty()) {
        return err(INVALID_REQUEST, "MemberId, GroupId and RackId can't be empty.");
    }
    if r.member_epoch == 0 && r.subscribed_topic_names.as_ref().is_none_or(|t| t.is_empty()) {
        return err(INVALID_REQUEST, "SubscribedTopicNames must be set in first request.");
    }
    if r.member_epoch < -1 {
        return err(INVALID_REQUEST, "MemberEpoch is invalid.");
    }
    if r.subscribed_topic_names.iter().flatten().any(|t| !az.topic(acl::DESCRIBE, t)) {
        return err(auth::TOPIC_AUTHORIZATION_FAILED, "Topic authorization failed.");
    }
    let _c = shares(b).coord.lock().await;
    if let Some(code) = crate::group::not_serving(b, &group) {
        return err(code, "not the coordinator");
    }
    if b.groups.has_group(&group) {
        return err(GROUP_ID_NOT_FOUND, &format!("Group {group} is not a share group."));
    }
    let stored = group_rec(b, &group);
    let cfg = Cfg(stored.as_ref().map(|g| g.configs.clone()).unwrap_or_default());
    let topics = topic_partitions(b);
    let part = |t: &str| topics.get(t).map(|x| x.1);
    let beat = members::Beat {
        member: &r.member_id,
        epoch: r.member_epoch,
        rack: r.rack_id.map(|x| x.to_string()),
        topics: r.subscribed_topic_names.map(|ts| ts.into_iter().map(|t| t.to_string()).collect()),
        client_id: client,
        client_host: &format!("/{}", az.host),
        session: cfg.ms("share.session.timeout.ms"),
    };
    let res = with_live(b, |groups| {
        if !groups.contains_key(&group) {
            if r.member_epoch != 0 {
                return Err(UNKNOWN_MEMBER_ID); // e.g. after a coordinator move: the member rejoins
            }
            let epoch = stored.as_ref().map_or(0, |g| g.epoch.max(0));
            groups.insert(group.clone(), members::Group { epoch, ..Default::default() });
        }
        let g = groups.get_mut(&group).expect("invariant: inserted above");
        let reply = g.heartbeat(beat, &part, Instant::now())?;
        let subscribed: Vec<String> = g.members.values().flat_map(|m| m.topics.iter().cloned()).collect();
        Ok((reply, g.epoch, subscribed))
    });
    let (reply, epoch, subscribed) = match res {
        Ok(x) => x,
        Err(code) => return err(code, "share group heartbeat failed"),
    };
    // Persist the group (its epoch) and initialize new share partitions before handing them out
    // (GroupMetadataManager.maybeCreateInitializeShareGroupStateRequest): partitions of a topic
    // new to the group start at share.auto.offset.reset (-1), new partitions of a known topic at 0.
    let mut recs = vec![];
    if stored.as_ref().is_none_or(|g| g.epoch != epoch) {
        let configs = stored.map(|g| g.configs).unwrap_or_default();
        recs.push(Rec::Group(group.clone(), GroupRec { epoch, configs }));
    }
    let known = b.groups.offsets().share(&group, |st| st.partitions(&group));
    for t in subscribed.iter().collect::<std::collections::BTreeSet<_>>() {
        let Some(&(id, n)) = topics.get(t) else { continue };
        let start = if known.iter().any(|k| k.0 == id) { 0 } else { -1 };
        for p in (0..n).filter(|p| !known.iter().any(|k| k.0 == id && k.1 == *p)) {
            let snap = Snapshot { state_epoch: epoch, leader_epoch: -1, start, batches: vec![] };
            recs.push(Rec::State(group.clone(), id, p, snap));
        }
    }
    if !recs.is_empty()
        && let Err((code, msg)) = append(b, recs).await
    {
        return err(code, &msg);
    }
    let assignment = reply.assignment.map(|a| {
        let tps = a
            .into_iter()
            .filter_map(|(t, ps)| {
                let id = topics.get(&t)?.0;
                Some(share_group_heartbeat_response::TopicPartitions::default().with_topic_id(id).with_partitions(ps))
            })
            .collect();
        share_group_heartbeat_response::Assignment::default().with_topic_partitions(tps)
    });
    ShareGroupHeartbeatResponse::default()
        .with_member_id(Some(r.member_id))
        .with_member_epoch(reply.epoch)
        .with_heartbeat_interval_ms(cfg.int("share.heartbeat.interval.ms") as i32)
        .with_assignment(assignment)
}

fn describe(b: &Broker, r: ShareGroupDescribeRequest, az: &Authz) -> ShareGroupDescribeResponse {
    use share_group_describe_response::{Assignment, DescribedGroup, Member, TopicPartitions};
    let topics = topic_partitions(b);
    let groups = r
        .group_ids
        .into_iter()
        .map(|id| {
            let group = id.to_string();
            let d = DescribedGroup::default().with_group_id(id).with_authorized_operations(i32::MIN);
            if !az.group(acl::DESCRIBE, &group) {
                return d.with_error_code(auth::GROUP_AUTHORIZATION_FAILED);
            }
            if let Some(code) = crate::group::not_serving(b, &group) {
                return d.with_error_code(code);
            }
            let stored = group_rec(b, &group).filter(|g| g.epoch >= 0);
            let live = with_live(b, |groups| groups.get(&group).map(|g| (g.epoch, g.members.clone())));
            let (epoch, members) = match (live, stored) {
                (Some(l), _) => l,
                (None, Some(g)) => (g.epoch, Default::default()),
                (None, None) => {
                    return d
                        .with_error_code(GROUP_ID_NOT_FOUND)
                        .with_error_message(Some(s(format!("Group {group} not found."))))
                        .with_group_state(s("Dead"));
                }
            };
            if members.values().flat_map(|m| m.assignment.keys()).any(|t| !az.topic(acl::DESCRIBE, t)) {
                return d.with_error_code(auth::TOPIC_AUTHORIZATION_FAILED).with_error_message(Some(s(
                    "The group has described topic(s) that the client is not authorized to describe.",
                )));
            }
            let members = members
                .into_iter()
                .map(|(mid, m)| {
                    let tps = m
                        .assignment
                        .iter()
                        .map(|(t, ps)| {
                            TopicPartitions::default()
                                .with_topic_id(topics.get(t).map_or(Uuid::nil(), |x| x.0))
                                .with_topic_name(TopicName(s(t.clone())))
                                .with_partitions(ps.clone())
                        })
                        .collect();
                    Member::default()
                        .with_member_id(s(mid))
                        .with_rack_id(m.rack.map(s))
                        .with_member_epoch(m.epoch)
                        .with_client_id(s(m.client_id))
                        .with_client_host(s(m.client_host))
                        .with_subscribed_topic_names(m.topics.into_iter().map(|t| TopicName(s(t))).collect())
                        .with_assignment(Assignment::default().with_topic_partitions(tps))
                })
                .collect::<Vec<_>>();
            d.with_group_state(s(if members.is_empty() { "Empty" } else { "Stable" }))
                .with_group_epoch(epoch)
                .with_assignment_epoch(epoch)
                .with_assignor_name(s("simple"))
                .with_members(members)
        })
        .collect();
    ShareGroupDescribeResponse::default().with_groups(groups)
}

/// Request partitions with names resolved: ((topic id, partition), topic name if known).
fn named(ids: &HashMap<Uuid, String>, t: Uuid, p: i32) -> ((Uuid, i32), Option<String>) {
    ((t, p), ids.get(&t).cloned())
}

/// Partition-level checks shared by fetch and acknowledge: topic known, READ allowed.
fn partition_error(az: &Authz, name: &Option<String>) -> Option<i16> {
    match name {
        None => Some(UNKNOWN_TOPIC_ID),
        Some(t) if !az.topic(acl::READ, t) => Some(auth::TOPIC_AUTHORIZATION_FAILED),
        _ => None,
    }
}

/// For NOT_LEADER_OR_FOLLOWER: the current leader (id, epoch) and its endpoint on `listener`.
fn leader_of(b: &Broker, topic: &str, p: i32, listener: usize) -> (i32, i32, Option<(String, i32)>) {
    let Some(c) = &b.cluster else { return (b.node_id, 0, None) };
    let m = c.meta();
    let Some(part) = m.topics.get(topic).and_then(|t| t.parts.get(p as usize)) else { return (-1, -1, None) };
    let ep = b.endpoint(part.leader, listener);
    (part.leader, part.leader_epoch, ep)
}

async fn ack_all(
    b: &Broker,
    group: &str,
    member: &str,
    az: &Authz,
    ids: &HashMap<Uuid, String>,
    acks: Vec<((Uuid, i32), Vec<Ack>)>,
) -> Vec<((Uuid, i32), i16)> {
    let mut out = vec![];
    for ((t, p), batches) in acks {
        let (k, name) = named(ids, t, p);
        let code = match partition_error(az, &name) {
            Some(code) => code,
            None if batches.is_empty() => 0,
            None => acknowledge(b, &(group.to_string(), name.expect("invariant: known"), p), t, member, batches).await,
        };
        out.push((k, code));
    }
    out
}

fn acks_of(batches: Vec<share_fetch_request::AcknowledgementBatch>) -> Vec<Ack> {
    batches
        .into_iter()
        .map(|a| Ack { first: a.first_offset, last: a.last_offset, types: a.acknowledge_types })
        .collect()
}

async fn fetch(b: &Broker, r: ShareFetchRequest, az: &Authz, conn: u64, listener: usize) -> ShareFetchResponse {
    use share_fetch_response::{
        AcquiredRecords, LeaderIdAndEpoch, NodeEndpoint, PartitionData, ShareFetchableTopicResponse,
    };
    let top =
        |code: i16, msg: &str| ShareFetchResponse::default().with_error_code(code).with_error_message(Some(s(msg)));
    let Some(group) = r.group_id.as_ref().map(|g| g.to_string()) else {
        return top(INVALID_REQUEST, "Invalid group id in the request.");
    };
    if !az.group(acl::READ, &group) {
        return top(auth::GROUP_AUTHORIZATION_FAILED, "Group authorization failed.");
    }
    let member = r.member_id.as_ref().map(|m| m.to_string()).unwrap_or_default();
    if member.is_empty() || r.max_records < 0 {
        return top(INVALID_REQUEST, "Invalid member id or max records in the request.");
    }
    let ids: HashMap<Uuid, String> = b.topic_infos().into_iter().map(|t| (t.id, t.name)).collect();
    let want: Vec<(Uuid, i32)> =
        r.topics.iter().flat_map(|t| t.partitions.iter().map(|p| (t.topic_id, p.partition_index))).collect();
    let forget: Vec<(Uuid, i32)> =
        r.forgotten_topics_data.iter().flat_map(|t| t.partitions.iter().map(|p| (t.topic_id, *p))).collect();
    let acks: Vec<((Uuid, i32), Vec<Ack>)> = r
        .topics
        .into_iter()
        .flat_map(|t| {
            t.partitions.into_iter().map(move |p| ((t.topic_id, p.partition_index), acks_of(p.acknowledgement_batches)))
        })
        .filter(|(_, a)| !a.is_empty())
        .collect();
    let ctx = shares(b).sessions.lock().unwrap().fetch(
        &group,
        &member,
        r.share_session_epoch,
        &want,
        &forget,
        !acks.is_empty(),
        conn,
    );
    let ctx = match ctx {
        Ok(c) => c,
        Err(code) => return top(code, "share session error"),
    };
    let ack_results = ack_all(b, &group, &member, az, &ids, acks).await;

    let (parts, full) = match ctx {
        session::Ctx::Full(p) => (p, true),
        session::Ctx::Incremental(p) => (p, false),
        session::Ctx::Final => {
            let sess = shares(b).sessions.lock().unwrap().remove(&group, &member);
            if let Some(sess) = sess {
                release(b, &group, &member, sess.parts).await;
            }
            (vec![], false)
        }
    };
    // Long-poll until something is acquired or max_wait_ms passes (Kafka's DelayedShareFetch).
    let deadline = tokio::time::Instant::now() + Duration::from_millis(r.max_wait_ms.max(0) as u64);
    let who: Arc<str> = member.as_str().into();
    let mut lock_ms = None;
    let mut got: Vec<((Uuid, i32), Got)>;
    loop {
        let appended = b.store.appended().notified();
        let changed = shares(b).changed.notified();
        tokio::pin!(appended, changed);
        appended.as_mut().enable();
        changed.as_mut().enable();
        got = vec![];
        let (mut bytes, mut records) = (0usize, 0usize);
        for &(t, p) in &parts {
            let (k, name) = named(&ids, t, p);
            if let Some(error) = partition_error(az, &name) {
                got.push((k, Got { error, ..Default::default() }));
                continue;
            }
            let key = (group.clone(), name.expect("invariant: checked"), p);
            let max_records = (r.max_records.max(0) as usize).saturating_sub(records);
            let max_bytes = (r.max_bytes.max(0) as usize).saturating_sub(bytes);
            let g = if max_records == 0 || max_bytes == 0 {
                Got::default()
            } else {
                acquire(b, &key, t, &who, max_records, max_bytes).await
            };
            if lock_ms.is_none() && g.error == 0 {
                lock_ms = shares(b)
                    .slots
                    .lock()
                    .unwrap()
                    .get(&(key.clone(), t))
                    .and_then(|sl| sl.try_lock().ok().map(|x| x.cfg.ms("share.record.lock.duration.ms")));
            }
            bytes += g.records.len();
            records += g.acquired.iter().map(|a| (a.1 - a.0 + 1) as usize).sum::<usize>();
            got.push((k, g));
        }
        let errors = got.iter().any(|g| g.1.error != 0);
        if records > 0 || errors || parts.is_empty() || tokio::time::Instant::now() >= deadline {
            break;
        }
        tokio::select! {
            _ = appended => {}
            _ = changed => {}
            _ = tokio::time::sleep_until(deadline) => {}
        }
    }

    let mut acked: HashMap<(Uuid, i32), i16> = ack_results.into_iter().collect();
    let mut by_topic: Vec<ShareFetchableTopicResponse> = vec![];
    let mut endpoints: Vec<NodeEndpoint> = vec![];
    let mut push = |t: Uuid, pd: PartitionData| match by_topic.iter_mut().find(|x| x.topic_id == t) {
        Some(x) => x.partitions.push(pd),
        None => by_topic.push(ShareFetchableTopicResponse::default().with_topic_id(t).with_partitions(vec![pd])),
    };
    for ((t, p), g) in got {
        let ack = acked.remove(&(t, p));
        if !full && g.error == 0 && g.acquired.is_empty() && ack.is_none() {
            continue; // incremental session: nothing to say about this partition
        }
        let mut pd = PartitionData::default()
            .with_partition_index(p)
            .with_error_code(g.error)
            .with_acknowledge_error_code(ack.unwrap_or(0))
            .with_records(Some(g.records))
            .with_acquired_records(
                g.acquired
                    .into_iter()
                    .map(|(f, l, c)| {
                        AcquiredRecords::default().with_first_offset(f).with_last_offset(l).with_delivery_count(c)
                    })
                    .collect(),
            );
        if g.error == NOT_LEADER_OR_FOLLOWER
            && let Some(name) = ids.get(&t)
        {
            let (leader, epoch, ep) = leader_of(b, name, p, listener);
            pd = pd.with_current_leader(LeaderIdAndEpoch::default().with_leader_id(leader).with_leader_epoch(epoch));
            if let Some((host, port)) = ep
                && !endpoints.iter().any(|e| e.node_id.0 == leader)
            {
                endpoints
                    .push(NodeEndpoint::default().with_node_id(BrokerId(leader)).with_host(s(host)).with_port(port));
            }
        }
        push(t, pd);
    }
    for ((t, p), code) in acked {
        push(
            t,
            PartitionData::default()
                .with_partition_index(p)
                .with_acknowledge_error_code(code)
                .with_records(Some(Bytes::new())),
        );
    }
    let lock_ms = lock_ms.unwrap_or_else(|| Cfg::default().ms("share.record.lock.duration.ms"));
    ShareFetchResponse::default()
        .with_acquisition_lock_timeout_ms(lock_ms.as_millis() as i32)
        .with_responses(by_topic)
        .with_node_endpoints(endpoints)
}

async fn share_acknowledge(
    b: &Broker,
    r: ShareAcknowledgeRequest,
    az: &Authz,
    listener: usize,
) -> ShareAcknowledgeResponse {
    use share_acknowledge_response::{LeaderIdAndEpoch, NodeEndpoint, PartitionData, ShareAcknowledgeTopicResponse};
    let top = |code: i16, msg: &str| {
        ShareAcknowledgeResponse::default().with_error_code(code).with_error_message(Some(s(msg)))
    };
    let Some(group) = r.group_id.as_ref().map(|g| g.to_string()) else {
        return top(INVALID_REQUEST, "Invalid group id in the request.");
    };
    if !az.group(acl::READ, &group) {
        return top(auth::GROUP_AUTHORIZATION_FAILED, "Group authorization failed.");
    }
    let member = r.member_id.as_ref().map(|m| m.to_string()).unwrap_or_default();
    if member.is_empty() {
        return top(INVALID_REQUEST, "Invalid member id in the request.");
    }
    if let Err(code) = shares(b).sessions.lock().unwrap().acknowledge(&group, &member, r.share_session_epoch) {
        return top(code, "share session error");
    }
    let ids: HashMap<Uuid, String> = b.topic_infos().into_iter().map(|t| (t.id, t.name)).collect();
    let acks: Vec<((Uuid, i32), Vec<Ack>)> = r
        .topics
        .into_iter()
        .flat_map(|t| {
            t.partitions.into_iter().map(move |p| {
                let acks = p.acknowledgement_batches.into_iter().map(|a| Ack {
                    first: a.first_offset,
                    last: a.last_offset,
                    types: a.acknowledge_types,
                });
                ((t.topic_id, p.partition_index), acks.collect())
            })
        })
        .collect();
    let results = ack_all(b, &group, &member, az, &ids, acks).await;
    let closed = (r.share_session_epoch == -1).then(|| shares(b).sessions.lock().unwrap().remove(&group, &member));
    if let Some(Some(sess)) = closed {
        release(b, &group, &member, sess.parts).await;
    }
    let mut by_topic: Vec<ShareAcknowledgeTopicResponse> = vec![];
    let mut endpoints: Vec<NodeEndpoint> = vec![];
    for ((t, p), code) in results {
        let mut pd = PartitionData::default().with_partition_index(p).with_error_code(code);
        if code == NOT_LEADER_OR_FOLLOWER
            && let Some(name) = ids.get(&t)
        {
            let (leader, epoch, ep) = leader_of(b, name, p, listener);
            pd = pd.with_current_leader(LeaderIdAndEpoch::default().with_leader_id(leader).with_leader_epoch(epoch));
            if let Some((host, port)) = ep
                && !endpoints.iter().any(|e| e.node_id.0 == leader)
            {
                endpoints
                    .push(NodeEndpoint::default().with_node_id(BrokerId(leader)).with_host(s(host)).with_port(port));
            }
        }
        match by_topic.iter_mut().find(|x| x.topic_id == t) {
            Some(x) => x.partitions.push(pd),
            None => by_topic.push(ShareAcknowledgeTopicResponse::default().with_topic_id(t).with_partitions(vec![pd])),
        }
    }
    ShareAcknowledgeResponse::default().with_responses(by_topic).with_node_endpoints(endpoints)
}

// ---------------------------------------------------------------------------
// Admin: share-group offsets, ListGroups, DeleteGroups, group configs

fn describe_offsets(b: &Broker, r: DescribeShareGroupOffsetsRequest, az: &Authz) -> DescribeShareGroupOffsetsResponse {
    use describe_share_group_offsets_response::*;
    let topics = topic_partitions(b);
    let groups = r
        .groups
        .into_iter()
        .map(|g| {
            let group = g.group_id.to_string();
            let out = DescribeShareGroupOffsetsResponseGroup::default().with_group_id(g.group_id);
            if !az.group(acl::DESCRIBE, &group) {
                return out.with_error_code(auth::GROUP_AUTHORIZATION_FAILED);
            }
            if let Some(code) = crate::group::not_serving(b, &group) {
                return out.with_error_code(code);
            }
            let stored = b.groups.offsets().share(&group, |st| st.partitions(&group));
            let names: HashMap<Uuid, &String> = topics.iter().map(|(n, x)| (x.0, n)).collect();
            // Every share partition of the group, or the ones asked for.
            let wanted: Vec<(String, Vec<i32>)> = match g.topics {
                Some(ts) => ts.into_iter().map(|t| (t.topic_name.to_string(), t.partitions)).collect(),
                None => {
                    let mut m: BTreeMap<String, Vec<i32>> = BTreeMap::new();
                    for (id, p, _) in &stored {
                        if let Some(n) = names.get(id) {
                            m.entry(n.to_string()).or_default().push(*p);
                        }
                    }
                    m.into_iter().collect()
                }
            };
            let ts = wanted
                .into_iter()
                .filter(|(t, _)| az.topic(acl::DESCRIBE, t))
                .map(|(t, ps)| {
                    let id = topics.get(&t).map(|x| x.0);
                    let parts = ps
                        .into_iter()
                        .map(|p| {
                            let snap = id.and_then(|id| stored.iter().find(|x| x.0 == id && x.1 == p));
                            let pr = DescribeShareGroupOffsetsResponsePartition::default().with_partition_index(p);
                            match (id, snap) {
                                (None, _) => pr
                                    .with_error_code(UNKNOWN_TOPIC_OR_PARTITION)
                                    .with_start_offset(-1)
                                    .with_leader_epoch(-1),
                                (_, None) => pr.with_start_offset(-1).with_leader_epoch(-1),
                                (_, Some(x)) => pr.with_start_offset(x.2.start).with_leader_epoch(x.2.leader_epoch),
                            }
                        })
                        .collect();
                    DescribeShareGroupOffsetsResponseTopic::default()
                        .with_topic_name(TopicName(s(t)))
                        .with_topic_id(id.unwrap_or_default())
                        .with_partitions(parts)
                })
                .collect();
            out.with_topics(ts)
        })
        .collect();
    DescribeShareGroupOffsetsResponse::default().with_groups(groups)
}

/// Group-level checks for altering a share group's offsets: coordinator, a share group (or
/// none), and no members (GroupMetadataManager.throwIfShareGroupIsNotEmpty).
fn check_empty_share_group(b: &Broker, group: &str) -> Result<Option<GroupRec>, (i16, String)> {
    if let Some(code) = crate::group::not_serving(b, group) {
        return Err((code, "not the coordinator".into()));
    }
    if group.is_empty() {
        return Err((INVALID_GROUP_ID, "empty group id".into()));
    }
    if b.groups.has_group(group) {
        return Err((GROUP_ID_NOT_FOUND, format!("Group {group} is not a share group.")));
    }
    if with_live(b, |g| g.get(group).is_some_and(|g| !g.members.is_empty())) {
        return Err((NON_EMPTY_GROUP, format!("Share group {group} is not empty.")));
    }
    Ok(group_rec(b, group))
}

async fn alter_offsets(b: &Broker, r: AlterShareGroupOffsetsRequest, az: &Authz) -> AlterShareGroupOffsetsResponse {
    use alter_share_group_offsets_response::*;
    let group = r.group_id.to_string();
    let top = |code: i16, msg: String| {
        AlterShareGroupOffsetsResponse::default().with_error_code(code).with_error_message(Some(s(msg)))
    };
    if !az.group(acl::READ, &group) {
        return top(auth::GROUP_AUTHORIZATION_FAILED, "Group authorization failed.".into());
    }
    let _c = shares(b).coord.lock().await;
    let stored = match check_empty_share_group(b, &group) {
        Ok(g) => g,
        Err((code, msg)) => return top(code, msg),
    };
    // Altering bumps the group epoch; the new state epoch fences leaders holding the old state.
    let mut g = stored.unwrap_or_default();
    g.epoch = g.epoch.max(0) + 1;
    let topics = topic_partitions(b);
    let existing = b.groups.offsets().share(&group, |st| st.partitions(&group));
    let mut recs = vec![Rec::Group(group.clone(), g.clone())];
    let mut out = vec![];
    for t in r.topics {
        let name = t.topic_name.to_string();
        let known = topics.get(&name).copied();
        let readable = az.topic(acl::READ, &name);
        let parts = t
            .partitions
            .into_iter()
            .map(|p| {
                let pr = AlterShareGroupOffsetsResponsePartition::default().with_partition_index(p.partition_index);
                let code = match known {
                    _ if !readable => auth::TOPIC_AUTHORIZATION_FAILED,
                    Some((id, n)) if (0..n).contains(&p.partition_index) => {
                        let leader_epoch = existing
                            .iter()
                            .find(|x| x.0 == id && x.1 == p.partition_index)
                            .map_or(-1, |x| x.2.leader_epoch);
                        let snap =
                            Snapshot { state_epoch: g.epoch, leader_epoch, start: p.start_offset, batches: vec![] };
                        recs.push(Rec::State(group.clone(), id, p.partition_index, snap));
                        0
                    }
                    _ => UNKNOWN_TOPIC_OR_PARTITION,
                };
                pr.with_error_code(code)
            })
            .collect();
        out.push(
            AlterShareGroupOffsetsResponseTopic::default()
                .with_topic_name(TopicName(s(name)))
                .with_topic_id(known.map_or(Uuid::nil(), |x| x.0))
                .with_partitions(parts),
        );
    }
    if let Err((code, msg)) = append(b, recs).await {
        return top(code, msg);
    }
    with_live(b, |l| l.entry(group.clone()).or_default().epoch = g.epoch);
    // Limit: other partition leaders notice the new state epoch on their next write (FENCED_STATE_EPOCH);
    // until then a leader that still holds the partition in memory may hand out records from the old offsets
    shares(b).slots.lock().unwrap().retain(|k, _| k.0.0 != group);
    AlterShareGroupOffsetsResponse::default().with_responses(out)
}

async fn delete_offsets(b: &Broker, r: DeleteShareGroupOffsetsRequest, az: &Authz) -> DeleteShareGroupOffsetsResponse {
    use delete_share_group_offsets_response::*;
    let group = r.group_id.to_string();
    let top = |code: i16, msg: String| {
        DeleteShareGroupOffsetsResponse::default().with_error_code(code).with_error_message(Some(s(msg)))
    };
    if !az.group(acl::DELETE, &group) {
        return top(auth::GROUP_AUTHORIZATION_FAILED, "Group authorization failed.".into());
    }
    let _c = shares(b).coord.lock().await;
    match check_empty_share_group(b, &group) {
        Ok(Some(g)) if g.epoch >= 0 => {}
        Ok(_) => return top(GROUP_ID_NOT_FOUND, format!("Group {group} not found.")),
        Err((code, msg)) => return top(code, msg),
    }
    let topics = topic_partitions(b);
    let mut recs = vec![];
    let out = r
        .topics
        .into_iter()
        .map(|t| {
            let name = t.topic_name.to_string();
            let known = topics.get(&name).map(|x| x.0);
            let code = match known {
                _ if !az.topic(acl::READ, &name) => auth::TOPIC_AUTHORIZATION_FAILED,
                Some(id) => {
                    recs.push(Rec::DeleteTopic(group.clone(), id));
                    0
                }
                None => UNKNOWN_TOPIC_OR_PARTITION,
            };
            DeleteShareGroupOffsetsResponseTopic::default()
                .with_topic_name(TopicName(s(name)))
                .with_topic_id(known.unwrap_or_default())
                .with_error_code(code)
        })
        .collect();
    if let Err((code, msg)) = append(b, recs).await {
        return top(code, msg);
    }
    shares(b).slots.lock().unwrap().retain(|k, _| k.0.0 != group);
    DeleteShareGroupOffsetsResponse::default().with_responses(out)
}

/// ListGroups: the share groups this coordinator knows (group.rs adds them to the classic ones).
/// A share group of this id exists (JoinGroup on it is INCONSISTENT_GROUP_PROTOCOL).
pub fn is_share_group(b: &Broker, group: &str) -> bool {
    group_rec(b, group).is_some_and(|g| g.epoch >= 0) || with_live(b, |l| l.contains_key(group))
}

pub fn list_groups(b: &Broker, states: &[StrBytes], types: &[StrBytes]) -> Vec<ListedGroup> {
    let wanted = |filter: &[StrBytes], v: &str| filter.is_empty() || filter.iter().any(|f| f.eq_ignore_ascii_case(v));
    if !wanted(types, "share") {
        return vec![];
    }
    let mut ids = BTreeMap::new();
    b.groups
        .offsets()
        .share_all(|st| ids.extend(st.groups.iter().filter(|g| g.1.epoch >= 0).map(|g| (g.0.clone(), false))));
    with_live(b, |l| {
        for (id, g) in l.iter() {
            ids.insert(id.clone(), !g.members.is_empty());
        }
    });
    ids.into_iter()
        .map(|(id, stable)| (id, if stable { "Stable" } else { "Empty" }))
        .filter(|(_, st)| wanted(states, st))
        .map(|(id, st)| {
            ListedGroup::default()
                .with_group_id(GroupId(s(id)))
                .with_protocol_type(s("share"))
                .with_group_state(s(st))
                .with_group_type(s("share"))
        })
        .collect()
}

/// DeleteGroups for a group that is not classic: Some(error code) if it is a share group.
pub async fn delete_group(b: &Broker, group: &str) -> Option<i16> {
    let _c = shares(b).coord.lock().await;
    if !is_share_group(b, group) {
        return None;
    }
    if with_live(b, |l| l.get(group).is_some_and(|g| !g.members.is_empty())) {
        return Some(NON_EMPTY_GROUP);
    }
    // The offsets log's group delete also drops the group's share state (state.rs Store::delete_group).
    if let Err(e) = b.groups.offsets().delete_group(group).await {
        tracing::error!("delete share group {group}: {e}");
        return Some(crate::group::NOT_COORDINATOR);
    }
    with_live(b, |l| l.remove(group));
    shares(b).slots.lock().unwrap().retain(|k, _| k.0.0 != group);
    Some(0)
}

/// ConfigResource.Type GROUP.
const CONFIG_GROUP: i8 = 32;

/// Takes the GROUP resources out of a DescribeConfigs request (answered by `describe_configs`).
pub fn take_group_configs(r: &mut DescribeConfigsRequest) -> Vec<DescribeConfigsResource> {
    let (groups, rest) = std::mem::take(&mut r.resources).into_iter().partition(|x| x.resource_type == CONFIG_GROUP);
    r.resources = rest;
    groups
}

pub async fn describe_configs(
    b: &Broker,
    resources: Vec<DescribeConfigsResource>,
    docs: bool,
) -> Vec<DescribeConfigsResult> {
    const GROUP_CONFIG: i8 = 8; // ConfigSource
    const DEFAULT_CONFIG: i8 = 5;
    let mut out = vec![];
    for res in resources {
        let name = res.resource_name.to_string();
        let r = DescribeConfigsResult::default().with_resource_type(CONFIG_GROUP).with_resource_name(res.resource_name);
        let configs = match coord(b, Rpc::Configs { group: name }).await {
            Ok(reply) => reply.configs,
            Err((code, msg)) => {
                out.push(r.with_error_code(code).with_error_message(Some(s(msg))));
                continue;
            }
        };
        let wanted =
            |k: &str| res.configuration_keys.as_ref().is_none_or(|ks| ks.is_empty() || ks.iter().any(|w| &**w == k));
        let entries = GROUP_CONFIGS
            .iter()
            .filter(|c| wanted(c.0))
            .map(|(k, default, ..)| {
                let (v, src) = configs.get(*k).map_or((*default, DEFAULT_CONFIG), |v| (v.as_str(), GROUP_CONFIG));
                let int = !matches!(*k, "share.auto.offset.reset" | "share.isolation.level");
                DescribeConfigsResourceResult::default()
                    .with_name(s(*k))
                    .with_value(Some(s(v)))
                    .with_config_source(src)
                    .with_config_type(if int { 3 } else { 2 })
                    .with_documentation(docs.then(|| s(format!("Share group setting {k}; Kafka default {default}."))))
            })
            .collect();
        out.push(r.with_configs(entries));
    }
    out
}

pub fn take_group_alters(r: &mut IncrementalAlterConfigsRequest) -> Vec<AlterConfigsResource> {
    let (groups, rest) = std::mem::take(&mut r.resources).into_iter().partition(|x| x.resource_type == CONFIG_GROUP);
    r.resources = rest;
    groups
}

pub async fn alter_configs(
    b: &Broker,
    resources: Vec<AlterConfigsResource>,
    validate_only: bool,
) -> Vec<AlterConfigsResourceResponse> {
    let mut out = vec![];
    for res in resources {
        let r = AlterConfigsResourceResponse::default()
            .with_resource_type(CONFIG_GROUP)
            .with_resource_name(res.resource_name.clone());
        let mut changes = vec![];
        let mut bad = None;
        for c in &res.configs {
            match (c.config_operation, &c.value) {
                (0, Some(v)) => changes.push((c.name.to_string(), Some(v.to_string()))), // SET
                (1, _) => changes.push((c.name.to_string(), None)),                      // DELETE
                (op, _) => bad = Some(format!("operation {op} is not valid for {}", c.name.as_str())),
            }
        }
        let res = match bad {
            Some(msg) => Err((INVALID_CONFIG, msg)),
            None => coord(b, Rpc::AlterConfigs { group: res.resource_name.to_string(), changes, validate_only }).await,
        };
        out.push(match res {
            Ok(_) => r.with_error_code(0),
            Err((code, msg)) => r.with_error_code(code).with_error_message(Some(s(msg))),
        });
    }
    out
}

#[cfg(test)]
mod tests {
    use super::*;

    /// SharePartitionManager keys share partitions by TopicIdPartition (and drops them when the
    /// topic is deleted): a topic deleted and created again starts a new share partition. Before,
    /// the old topic's slot, keyed by name, served the new topic from the old fetch offset.
    #[tokio::test]
    async fn recreated_topic_starts_a_new_share_partition() {
        let dir = std::env::temp_dir().join(format!("vayumq-share-recreate-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        let b = Arc::new(Broker {
            store: crate::data::Store::open(&dir).unwrap(),
            groups: crate::group::Coordinator::open(&dir).unwrap(),
            txn: crate::txn::Coordinator::open(&dir).unwrap(),
            node_id: 0,
            host: "localhost".into(),
            port: 0,
            listeners: vec![],
            default_partitions: 1,
            cluster: None,
        });
        let put = |n: usize| {
            let b = b.clone();
            async move {
                for _ in 0..n {
                    let batch = crate::client::encode_batch([(None, Some(Bytes::from_static(b"x")))], 1).unwrap();
                    let r =
                        crate::data::produce(&b, crate::client::produce_request("t", vec![(0, batch)], -1), 9).await;
                    assert_eq!(r.responses[0].partition_responses[0].error_code, 0);
                }
            }
        };
        let key = ("g".to_string(), "t".to_string(), 0);
        let member: Arc<str> = "m".into();
        let got = |id| {
            let (b, key, member) = (b.clone(), key.clone(), member.clone());
            async move {
                let g = acquire(&b, &key, id, &member, 100, 1 << 20).await;
                (g.error, g.acquired.first().map(|a| a.0), g.acquired.last().map(|a| a.1))
            }
        };
        let old = b.store.create_topic("t", 1).unwrap().id;
        assert_eq!(got(old).await, (0, None, None));
        put(5).await;
        assert_eq!(got(old).await, (0, Some(0), Some(4)));
        b.store.delete_topic("t").unwrap();
        let new = b.store.create_topic("t", 1).unwrap().id;
        assert_eq!(got(new).await, (0, None, None), "a new share partition at the new log end");
        put(3).await;
        assert_eq!(got(new).await, (0, Some(0), Some(2)));
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn auto_offset_reset() {
        assert_eq!(reset_timestamp("latest", 1000), Some(-1));
        assert_eq!(reset_timestamp("EARLIEST", 1000), Some(-2));
        assert_eq!(reset_timestamp("by_duration:PT1S", 5000), Some(4000));
        assert_eq!(reset_timestamp("by_duration:P1DT1H30M0.5S", 0), Some(-(86_400_000 + 5_400_000 + 500)));
        for bad in ["by_duration:", "by_duration:P", "by_duration:PT", "by_duration:1D", "by_duration:PT1X", "none"] {
            assert_eq!(reset_timestamp(bad, 0), None, "{bad}");
        }
    }

    #[test]
    fn group_config_validation() {
        assert!(validate_config("share.delivery.count.limit", "10").is_ok());
        assert!(validate_config("share.delivery.count.limit", "11").is_err());
        assert!(validate_config("share.record.lock.duration.ms", "14999").is_err());
        assert!(validate_config("share.isolation.level", "read_committed").is_ok());
        assert!(validate_config("share.auto.offset.reset", "earliest").is_ok());
        assert!(validate_config("share.unknown", "1").is_err());
        let cfg = Cfg([("share.delivery.count.limit".to_string(), "3".to_string())].into());
        let want = Limits {
            lock: Duration::from_secs(30),
            delivery_limit: 3,
            max_locks: 2000,
            backoff: Duration::ZERO,
            backoff_max: Duration::from_secs(600),
        };
        assert_eq!(cfg.limits(), want);
    }

    /// read_committed: which batches belong to aborted transactions (Kafka's
    /// SharePartitionTest.testFetchAbortedTransactionRecordBatches*): a transactional batch of a
    /// producer with an aborted transaction that started at or before it, until that producer's
    /// ABORT marker; committed transactions, other producers and non-transactional batches stay.
    #[test]
    fn aborted_transaction_batches() {
        // (base, last, producer id, attributes, control type for control batches)
        let batch = |base: i64, last: i64, pid: i64, attrs: u16, control: Option<i16>| {
            let mut b = base.to_be_bytes().to_vec();
            b.extend([0u8; 4]); // length, set below
            b.extend([0u8; 9]); // partition leader epoch, magic, crc
            b.extend(attrs.to_be_bytes());
            b.extend(((last - base) as i32).to_be_bytes());
            b.extend([0u8; 16]); // timestamps
            b.extend(pid.to_be_bytes());
            b.extend([0u8; 10]); // producer epoch, base sequence, record count
            if let Some(t) = control {
                // length 8 (zigzag 16), attributes, timestamp delta 0, offset delta 0, key length 4 (zigzag 8)
                b.extend([16, 0, 0, 0, 8, 0, 0]);
                b.extend(t.to_be_bytes());
                b.extend([0, 0]); // value length, headers
            }
            let len = (b.len() - 12) as i32;
            b[8..12].copy_from_slice(&len.to_be_bytes());
            b
        };
        const TXN: u16 = 0x10;
        const MARKER: u16 = 0x30;
        let mut data = vec![];
        for b in [
            batch(0, 1, 7, TXN, None),       // aborted (txn of 7 starting at 0)
            batch(2, 2, 8, TXN, None),       // committed producer 8
            batch(3, 3, 7, MARKER, Some(0)), // ABORT marker of 7
            batch(4, 5, -1, 0, None),        // plain records
            batch(6, 6, 8, MARKER, Some(1)), // COMMIT marker of 8
            batch(7, 8, 7, TXN, None),       // 7's next transaction: aborted, started at 7
            batch(9, 9, 9, TXN, None),       // producer 9, aborted transaction starts later
            batch(10, 10, 9, TXN, None),     // aborted (started at 10)
        ] {
            data.extend(b);
        }
        let found = batches(&data);
        assert_eq!(found.len(), 8);
        let aborted = [(7, 0), (7, 7), (9, 10)];
        assert_eq!(aborted_batches(&data, &found, &aborted), vec![(0, 1), (7, 8), (10, 10)]);
        assert!(aborted_batches(&data, &found, &[]).is_empty());
    }

    /// Batch boundaries from a fetched byte range (v2 record batch headers); a torn tail is ignored.
    #[test]
    fn batch_spans() {
        let batch = |base: i64, delta: i32, body: usize| {
            let mut b = base.to_be_bytes().to_vec();
            b.extend(((49 + body - 12) as i32).to_be_bytes()); // batch length after the first 12 bytes
            b.extend([0u8; 11]); // leader epoch, magic, crc, attributes
            b.extend(delta.to_be_bytes());
            b.resize(49 + body, 0);
            b
        };
        let mut data = batch(10, 4, 5);
        data.extend(batch(15, 0, 3));
        let n = data.len();
        data.extend(&batch(16, 0, 3)[..20]);
        assert_eq!(batches(&data), vec![(10, 14, 0, 54), (15, 15, 54, n)]);
    }
}
