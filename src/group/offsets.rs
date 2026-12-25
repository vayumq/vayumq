// SPDX-License-Identifier: AGPL-3.0-only
// Copyright (c) 2026 Cubiconix Technologies Private Limited

//! Durable committed offsets and classic group metadata: an append-only, fsynced log
//! `consumer_offsets.log` in the data dir, replayed into memory on open (the role of Kafka's
//! `__consumer_offsets` topic, see kafka/group-coordinator/.../OffsetMetadataManager.java and
//! GroupMetadataManager.java `replay`).
//!
//! Frame: `len u32 | crc32c u32 | payload`, payload:
//!   `0 | group | topic | partition i32 | offset i64 | leader_epoch i32 | metadata | topic_id?`  (commit)
//!   `1 | group`                                                     (delete group: offsets and metadata)
//!   `2 | topic`              (topic deleted: drop its offsets in every group, OffsetMetadataManager.onPartitionsDeleted)
//!   `3 | group | generation i32 | protocol_type | protocol? | leader? | n u32 | n x member`
//!      member = `id | instance_id? | session_ms i32 | rebalance_ms i32 | subscription | assignment`
//!      (Kafka's GroupMetadataValue; the latest generation wins on replay)
//!   `4 | producer_id i64 | group | topic | partition i32 | offset i64 | leader_epoch i32 | metadata | topic_id?`
//!      (a transactional commit, pending until its transaction ends: TxnOffsetCommit)
//!   `5 | producer_id i64 | committed u8`  (the transaction ended: its pending commits apply or go,
//!      OffsetMetadataManager.replayEndTransactionMarker)
//!   `10 | share record`      share groups and share-partition state (`share/state.rs`)
//!   `6 | group | snapshot`  a consumer-protocol (KIP-848) group, whole: epochs, members, target and
//!      current assignments (`consumer.rs`, JSON; Kafka's ConsumerGroup*Value records in one), or a
//!      streams group (KIP-1071) as `{"streams": ...}` (`streams.rs`; Kafka's StreamsGroup*Value
//!      records). Not a new type: a 0.7 node reading one logs "unreadable consumer group record"
//!      and skips it, where an unknown type would end the replay of a single node's log.
//! The optional trailing topic UUID (16 bytes) ties lag to the committed topic incarnation.
//! Older readers stop after metadata. Older commits still serve OffsetFetch unchanged.
//! A group is classic or consumer: a record of one type replaces a stored group of the other type
//! (online upgrade). Metadata records are written in the order their snapshots were taken
//! (`store_with` snapshots under the log lock), so the last one of a group wins.
//! Strings are `u16 len | utf8` (so at most 65535 bytes; longer ones are refused, never truncated),
//! `x?` is `u8 present | x`, subscription and assignment are `u32 len | bytes`.
//! A torn or corrupt tail is truncated on open, like data.rs.
//!
//! Compaction: records carry no keys, so the log is rewritten as a snapshot of the live state
//! (`snapshot`) once enough has been written since the last one (`Compaction`), on open and while
//! running (`coord_log.rs`).
//!
//! In a cluster `__consumer_offsets` has several partitions (fixed when it is created); a group's
//! records go to `partition_for(group)` and that partition's leader coordinates the group. Each
//! partition loaded here has its own log and state (`Part`).

use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::fs;
use std::io;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicI32, AtomicU64, Ordering};
use std::sync::{Arc, Mutex};

use crate::cluster::Sink;
use crate::coord_log::{self, Log};

use uuid::Uuid;

const FILE: &str = "consumer_offsets.log";

#[derive(Clone, Debug, PartialEq)]
pub struct Committed {
    pub offset: i64,
    pub leader_epoch: i32,
    pub metadata: String,
    pub topic_id: Option<Uuid>,
}

type GroupOffsets = BTreeMap<(String, i32), Committed>;

/// A group's stored metadata, as `groups()` returns it.
#[derive(Clone, Debug, PartialEq)]
pub enum Stored {
    /// Only committed offsets.
    None,
    Classic(GroupMeta),
    /// A consumer-protocol or streams group snapshot (`consumer.rs` / `streams.rs`, JSON).
    Consumer(bytes::Bytes),
}

/// A group metadata record to write.
pub enum Meta {
    Classic(GroupMeta),
    Consumer(bytes::Bytes),
}

/// A classic group as of its last completed rebalance (or emptying), as Kafka's GroupMetadataValue.
#[derive(Clone, Debug, PartialEq, Default)]
pub struct GroupMeta {
    pub generation: i32,
    pub protocol_type: String,
    pub protocol: Option<String>,
    pub leader: Option<String>,
    pub members: Vec<MemberMeta>,
}

#[derive(Clone, Debug, PartialEq, Default)]
pub struct MemberMeta {
    pub id: String,
    pub instance_id: Option<String>,
    pub session_ms: i32,
    pub rebalance_ms: i32,
    /// The member's metadata for the selected protocol.
    pub subscription: bytes::Bytes,
    pub assignment: bytes::Bytes,
}

/// One coordinator partition: its log and the state replayed from it.
struct Part {
    /// Writers hold this across write + apply, so memory changes in log order and readers never
    /// see an offset that isn't durable yet.
    // Limit: commits to one partition are serialized, one write each; batch concurrent commits if commit rate matters
    log: tokio::sync::Mutex<Log>,
    mem: Mutex<Mem>,
}

pub struct Offsets {
    /// The partitions this node coordinates: partition 0 alone on a single node; in a cluster
    /// those of `__consumer_offsets` it leads and has loaded.
    parts: Mutex<BTreeMap<i32, Arc<Part>>>,
    /// Partitions of `__consumer_offsets` (1 on a single node): a group's records go to
    /// `partition_for(group, count)`, as Kafka's GroupCoordinator.partitionFor.
    count: AtomicI32,
    sink: std::sync::OnceLock<Sink>,
    dir: PathBuf,
    compact_min: AtomicU64,
}

pub(crate) const INVALID_PRODUCER_EPOCH: i16 = 47;

#[derive(Default)]
struct Mem {
    // Ordered so a capped metrics scrape picks the same groups between scrapes and on failover.
    offsets: BTreeMap<String, GroupOffsets>,
    groups: HashMap<String, GroupMeta>,
    /// Transactional commits by producer id, until their transaction ends.
    pending: HashMap<i64, Vec<(String, String, i32, Committed)>>,
    /// The newest producer epoch of each pending transaction's commits: markers of older
    /// transactions are fenced by it (ProducerStateManager on __consumer_offsets).
    // Limit: in memory only (the commit record has no room for it that 0.4 can read), so after
    // a reload the late-marker check is off for the transactions open then.
    pending_epoch: HashMap<i64, i16>,
    share: crate::share::state::Store,
    consumer: HashMap<String, bytes::Bytes>,
}

enum Rec {
    Commit(String, String, i32, Committed),
    Delete(String),
    DeleteTopic(String),
    Group(String, GroupMeta),
    /// Producer id, producer epoch (not written: -1 when replayed), group, topic, partition, commit.
    TxnCommit(i64, i16, String, String, i32, Committed),
    TxnEnd(i64, bool),
    Share(crate::share::state::Rec),
    Consumer(String, bytes::Bytes),
}

fn put_str(b: &mut Vec<u8>, s: &str) {
    b.extend_from_slice(&(s.len() as u16).to_be_bytes());
    b.extend_from_slice(s.as_bytes());
}

fn put_opt(b: &mut Vec<u8>, s: &Option<String>) {
    b.push(s.is_some() as u8);
    if let Some(s) = s {
        put_str(b, s);
    }
}

fn put_bytes(b: &mut Vec<u8>, v: &[u8]) {
    b.extend_from_slice(&(v.len() as u32).to_be_bytes());
    b.extend_from_slice(v);
}

fn frame(out: &mut Vec<u8>, rec: &Rec) {
    let mut p = vec![];
    match rec {
        Rec::Commit(g, t, part, c) => {
            p.push(0);
            put_str(&mut p, g);
            put_str(&mut p, t);
            p.extend_from_slice(&part.to_be_bytes());
            p.extend_from_slice(&c.offset.to_be_bytes());
            p.extend_from_slice(&c.leader_epoch.to_be_bytes());
            put_str(&mut p, &c.metadata);
            if let Some(id) = c.topic_id {
                p.extend_from_slice(id.as_bytes());
            }
        }
        Rec::Delete(g) => {
            p.push(1);
            put_str(&mut p, g);
        }
        Rec::DeleteTopic(t) => {
            p.push(2);
            put_str(&mut p, t);
        }
        Rec::Group(g, m) => {
            p.push(3);
            put_str(&mut p, g);
            p.extend_from_slice(&m.generation.to_be_bytes());
            put_str(&mut p, &m.protocol_type);
            put_opt(&mut p, &m.protocol);
            put_opt(&mut p, &m.leader);
            p.extend_from_slice(&(m.members.len() as u32).to_be_bytes());
            for mm in &m.members {
                put_str(&mut p, &mm.id);
                put_opt(&mut p, &mm.instance_id);
                p.extend_from_slice(&mm.session_ms.to_be_bytes());
                p.extend_from_slice(&mm.rebalance_ms.to_be_bytes());
                put_bytes(&mut p, &mm.subscription);
                put_bytes(&mut p, &mm.assignment);
            }
        }
        Rec::TxnCommit(pid, _, g, t, part, c) => {
            p.push(4);
            p.extend_from_slice(&pid.to_be_bytes());
            put_str(&mut p, g);
            put_str(&mut p, t);
            p.extend_from_slice(&part.to_be_bytes());
            p.extend_from_slice(&c.offset.to_be_bytes());
            p.extend_from_slice(&c.leader_epoch.to_be_bytes());
            put_str(&mut p, &c.metadata);
            if let Some(id) = c.topic_id {
                p.extend_from_slice(id.as_bytes());
            }
        }
        Rec::TxnEnd(pid, commit) => {
            p.push(5);
            p.extend_from_slice(&pid.to_be_bytes());
            p.push(*commit as u8);
        }
        Rec::Share(r) => {
            p.push(10);
            r.encode(&mut p);
        }
        Rec::Consumer(g, snapshot) => {
            p.push(6);
            put_str(&mut p, g);
            put_bytes(&mut p, snapshot);
        }
    }
    out.extend_from_slice(&(p.len() as u32).to_be_bytes());
    out.extend_from_slice(&crc32c::crc32c(&p).to_be_bytes());
    out.extend_from_slice(&p);
}

struct Reader<'a>(&'a [u8]);
impl Reader<'_> {
    fn take(&mut self, n: usize) -> Option<&[u8]> {
        let (a, b) = (self.0.get(..n)?, self.0.get(n..)?);
        self.0 = b;
        Some(a)
    }
    fn str(&mut self) -> Option<String> {
        let n = u16::from_be_bytes(self.take(2)?.try_into().ok()?) as usize;
        String::from_utf8(self.take(n)?.to_vec()).ok()
    }
    fn i32(&mut self) -> Option<i32> {
        Some(i32::from_be_bytes(self.take(4)?.try_into().ok()?))
    }
    fn i64(&mut self) -> Option<i64> {
        Some(i64::from_be_bytes(self.take(8)?.try_into().ok()?))
    }
    fn opt(&mut self) -> Option<Option<String>> {
        match self.take(1)?[0] {
            0 => Some(None),
            1 => Some(Some(self.str()?)),
            _ => None,
        }
    }
    fn bytes(&mut self) -> Option<bytes::Bytes> {
        let n = u32::from_be_bytes(self.take(4)?.try_into().ok()?) as usize;
        Some(bytes::Bytes::copy_from_slice(self.take(n)?))
    }
}

fn read_commit(r: &mut Reader<'_>) -> Option<Committed> {
    let (offset, leader_epoch, metadata) = (r.i64()?, r.i32()?, r.str()?);
    let topic_id = if r.0.is_empty() { None } else { Some(Uuid::from_slice(r.0).ok()?) };
    Some(Committed { offset, leader_epoch, metadata, topic_id })
}

fn parse(p: &[u8]) -> Option<Rec> {
    let mut r = Reader(p);
    match r.take(1)?[0] {
        0 => {
            let (g, t, part) = (r.str()?, r.str()?, r.i32()?);
            let c = read_commit(&mut r)?;
            Some(Rec::Commit(g, t, part, c))
        }
        1 => Some(Rec::Delete(r.str()?)),
        2 => Some(Rec::DeleteTopic(r.str()?)),
        3 => {
            let g = r.str()?;
            let (generation, protocol_type, protocol, leader) = (r.i32()?, r.str()?, r.opt()?, r.opt()?);
            let n = r.i32()? as u32;
            let mut members = vec![];
            for _ in 0..n {
                members.push(MemberMeta {
                    id: r.str()?,
                    instance_id: r.opt()?,
                    session_ms: r.i32()?,
                    rebalance_ms: r.i32()?,
                    subscription: r.bytes()?,
                    assignment: r.bytes()?,
                });
            }
            Some(Rec::Group(g, GroupMeta { generation, protocol_type, protocol, leader, members }))
        }
        4 => {
            let (pid, g, t, part) = (r.i64()?, r.str()?, r.str()?, r.i32()?);
            let c = read_commit(&mut r)?;
            Some(Rec::TxnCommit(pid, -1, g, t, part, c))
        }
        5 => Some(Rec::TxnEnd(r.i64()?, r.take(1)?[0] != 0)),
        10 => crate::share::state::Rec::decode(r.0).map(Rec::Share),
        6 => Some(Rec::Consumer(r.str()?, r.bytes()?)),
        _ => None,
    }
}

fn apply(map: &mut Mem, rec: Rec) {
    match rec {
        // Offset -1 is OffsetDelete's tombstone (Kafka writes a null value); 0.1 read it as "no
        // committed offset", the same answer, so it stays readable after a downgrade.
        Rec::Commit(g, t, p, c) if c.offset < 0 => {
            if let Some(offsets) = map.offsets.get_mut(&g) {
                offsets.remove(&(t.clone(), p));
                if offsets.is_empty() {
                    map.offsets.remove(&g);
                }
            }
            for pending in map.pending.values_mut() {
                pending.retain(|(pg, pt, pp, _)| !(*pg == g && *pt == t && *pp == p));
            }
        }
        Rec::Commit(g, t, p, c) => {
            map.offsets.entry(g).or_default().insert((t, p), c);
        }
        Rec::Delete(g) => {
            map.offsets.remove(&g);
            map.groups.remove(&g);
            map.share.delete_group(&g);
            map.consumer.remove(&g);
        }
        Rec::DeleteTopic(t) => {
            map.offsets.retain(|_, offsets| {
                offsets.retain(|(topic, _), _| *topic != t);
                !offsets.is_empty()
            });
        }
        // Generations only grow (a deleted group starts again from 0 after its Delete record).
        Rec::Group(g, m) => {
            map.consumer.remove(&g);
            if map.groups.get(&g).is_none_or(|old| old.generation <= m.generation) {
                map.groups.insert(g, m);
            }
        }
        Rec::TxnCommit(pid, epoch, g, t, p, c) => {
            map.pending.entry(pid).or_default().push((g, t, p, c));
            let e = map.pending_epoch.entry(pid).or_insert(epoch);
            *e = (*e).max(epoch);
        }
        Rec::TxnEnd(pid, commit) => {
            map.pending_epoch.remove(&pid);
            for (g, t, p, c) in map.pending.remove(&pid).unwrap_or_default() {
                if commit {
                    map.offsets.entry(g).or_default().insert((t, p), c);
                }
            }
        }
        Rec::Share(r) => map.share.apply(r),
        Rec::Consumer(g, snapshot) => {
            map.groups.remove(&g);
            map.consumer.insert(g, snapshot);
        }
    }
}

/// The longest string a frame can hold.
const MAX_STR: usize = u16::MAX as usize;

fn too_long(rec: &Rec) -> bool {
    match rec {
        Rec::Commit(g, t, _, c) | Rec::TxnCommit(_, _, g, t, _, c) => {
            [g, t, &c.metadata].iter().any(|s| s.len() > MAX_STR)
        }
        Rec::TxnEnd(..) => false,
        Rec::Delete(s) | Rec::DeleteTopic(s) => s.len() > MAX_STR,
        Rec::Share(r) => r.too_long(),
        Rec::Group(g, m) => {
            let strs = [g, &m.protocol_type].into_iter().chain(m.protocol.iter()).chain(m.leader.iter());
            let member_strs = m.members.iter().flat_map(|mm| std::iter::once(&mm.id).chain(mm.instance_id.iter()));
            strs.chain(member_strs).any(|s| s.len() > MAX_STR)
                || m.members
                    .iter()
                    .any(|mm| mm.subscription.len() > u32::MAX as usize || mm.assignment.len() > u32::MAX as usize)
        }
        Rec::Consumer(g, snapshot) => g.len() > MAX_STR || snapshot.len() > u32::MAX as usize,
    }
}

/// Every live record of `map`: replayed alone, they rebuild it.
fn snapshot(map: &Mem) -> Vec<u8> {
    let mut buf = vec![];
    for (g, offs) in &map.offsets {
        for ((t, p), c) in offs {
            frame(&mut buf, &Rec::Commit(g.clone(), t.clone(), *p, c.clone()));
        }
    }
    for (g, m) in &map.groups {
        frame(&mut buf, &Rec::Group(g.clone(), m.clone()));
    }
    for (pid, commits) in &map.pending {
        for (g, t, p, c) in commits {
            frame(&mut buf, &Rec::TxnCommit(*pid, -1, g.clone(), t.clone(), *p, c.clone()));
        }
    }
    for r in map.share.records() {
        frame(&mut buf, &Rec::Share(r));
    }
    for (g, snapshot) in &map.consumer {
        frame(&mut buf, &Rec::Consumer(g.clone(), snapshot.clone()));
    }
    buf
}

impl Offsets {
    pub fn open(dir: &Path) -> io::Result<Offsets> {
        fs::create_dir_all(dir)?;
        let path = dir.join(FILE);
        let data = match fs::read(&path) {
            Ok(d) => d,
            Err(e) if e.kind() == io::ErrorKind::NotFound => vec![],
            Err(e) => return Err(e),
        };
        let mut map = Mem::default();
        let (mut at, mut records) = (0usize, 0usize);
        while let Some(hdr) = data.get(at..at + 8) {
            let len = u32::from_be_bytes([hdr[0], hdr[1], hdr[2], hdr[3]]) as usize;
            let crc = u32::from_be_bytes([hdr[4], hdr[5], hdr[6], hdr[7]]);
            let Some(p) = data.get(at + 8..at + 8 + len) else { break };
            let Some(rec) = (crc32c::crc32c(p) == crc).then(|| parse(p)).flatten() else { break };
            apply(&mut map, rec);
            at += 8 + len;
            records += 1;
        }
        if at < data.len() {
            tracing::warn!("{}: dropping {} bytes of torn/corrupt tail", path.display(), data.len() - at);
        }
        // Compact on open: rewrite only live state when the log holds anything else.
        let live: usize = map.offsets.values().map(|g: &GroupOffsets| g.len()).sum();
        let pending: usize = map.pending.values().map(Vec::len).sum();
        let stale = records != live + map.groups.len() + map.consumer.len() + pending + map.share.len();
        let log = coord_log::open_file(dir, FILE, at, (stale || at < data.len()).then(|| snapshot(&map)))?;
        tracing::info!(
            "loaded {live} committed offsets for {} groups, {} group memberships",
            map.offsets.len(),
            map.groups.len() + map.consumer.len()
        );
        let part = Arc::new(Part { log: tokio::sync::Mutex::new(log), mem: Mutex::new(map) });
        Ok(Offsets {
            parts: Mutex::new(BTreeMap::from([(0, part)])),
            count: AtomicI32::new(1),
            sink: std::sync::OnceLock::new(),
            dir: dir.to_path_buf(),
            compact_min: AtomicU64::new(coord_log::compact_min()),
        })
    }

    #[cfg(test)]
    pub(crate) fn compaction_min(&self, bytes: u64) {
        self.compact_min.store(bytes, Ordering::Relaxed);
    }

    /// Cluster mode: records go to `sink`; nothing is served until a partition is loaded.
    pub fn set_sink(&self, sink: Sink) {
        let _ = self.sink.set(sink);
        self.parts.lock().unwrap().clear();
    }

    /// Cluster mode: the partition count of `__consumer_offsets` (fixed once it exists).
    pub fn set_partitions(&self, n: i32) {
        self.count.store(n.max(1), Ordering::Relaxed);
    }

    /// The coordinator partition of a group.
    pub fn partition(&self, group: &str) -> i32 {
        crate::cluster::partition_for(group, self.count.load(Ordering::Relaxed))
    }

    /// Cluster mode: partition `p` as read back from the replicated log (a new coordinator
    /// loading, Kafka's GroupMetadataManager.loadGroupsAndOffsets); replaces what was loaded.
    pub fn reload(&self, p: i32, frames: &[u8], epoch: i32) {
        let mut map = Mem::default();
        let mut at = 0;
        while let Some(hdr) = frames.get(at..at + 8) {
            let len = u32::from_be_bytes([hdr[0], hdr[1], hdr[2], hdr[3]]) as usize;
            let crc = u32::from_be_bytes([hdr[4], hdr[5], hdr[6], hdr[7]]);
            let Some(rec) = frames.get(at + 8..at + 8 + len) else { break };
            match (crc32c::crc32c(rec) == crc).then(|| parse(rec)).flatten() {
                Some(rec) => apply(&mut map, rec),
                None => tracing::warn!("{}-{p}: skipping a corrupt offsets record", crate::cluster::OFFSETS_TOPIC),
            }
            at += 8 + len;
        }
        let part = Part { log: tokio::sync::Mutex::new(Log::replicated(frames.len(), epoch)), mem: Mutex::new(map) };
        self.parts.lock().unwrap().insert(p, Arc::new(part));
    }

    /// Cluster mode: no longer the coordinator of partition `p`.
    pub fn unload(&self, p: i32) {
        self.parts.lock().unwrap().remove(&p);
    }

    /// Runs `f` while the log of `group`'s partition is held (tests: a write queued behind it).
    #[cfg(test)]
    pub(super) async fn with_log_held<T>(&self, group: &str, f: impl Future<Output = T>) -> T {
        let part = self.part(self.partition(group)).expect("loaded");
        let _held = part.log.lock().await;
        f.await
    }

    fn part(&self, p: i32) -> Option<Arc<Part>> {
        self.parts.lock().unwrap().get(&p).cloned()
    }

    /// Reads the state of the group's partition (None: not loaded here).
    fn mem<T>(&self, group: &str, f: impl FnOnce(&Mem) -> T) -> Option<T> {
        let part = self.part(self.partition(group))?;
        Some(f(&part.mem.lock().unwrap()))
    }

    /// Every group of partition `p` with committed offsets or stored metadata, with its metadata.
    pub fn groups(&self, p: i32) -> Vec<(String, Stored)> {
        let Some(part) = self.part(p) else { return vec![] };
        let map = part.mem.lock().unwrap();
        let ids: std::collections::BTreeSet<&String> =
            map.offsets.keys().chain(map.groups.keys()).chain(map.consumer.keys()).collect();
        let stored = |g: &String| match (map.groups.get(g), map.consumer.get(g)) {
            (Some(m), _) => Stored::Classic(m.clone()),
            (_, Some(c)) => Stored::Consumer(c.clone()),
            _ => Stored::None,
        };
        ids.into_iter().map(|g| (g.clone(), stored(g))).collect()
    }

    pub fn get(&self, group: &str, topic: &str, partition: i32) -> Option<Committed> {
        self.mem(group, |m| m.offsets.get(group)?.get(&(topic.to_string(), partition)).cloned()).flatten()
    }

    /// Every committed offset of the group, ordered by topic then partition.
    pub fn all(&self, group: &str) -> Vec<(String, i32, Committed)> {
        self.mem(group, |m| {
            m.offsets.get(group).map_or(vec![], |g| g.iter().map(|((t, p), c)| (t.clone(), *p, c.clone())).collect())
        })
        .unwrap_or_default()
    }

    /// Copies only the fields used by Kafka's ConsumerGroupCommand lag calculation.
    pub fn lag_offsets(&self) -> (Vec<crate::metrics::LagOffset>, bool) {
        use crate::metrics::{LAG_LIMIT, LagOffset};
        use std::ops::Bound::{Excluded, Included, Unbounded};
        // Copy short pages, releasing the coordinator mutex between them. Resume strictly
        // after the last key, even if a concurrent delete removed that group or partition.
        // Coordinator partitions in order, each in group order.
        const PAGE: usize = 64;
        let mut rows = Vec::new();
        let mut truncated = false;
        let mut examined = 0usize;
        let parts: Vec<Arc<Part>> = self.parts.lock().unwrap().values().cloned().collect();
        for part in parts {
            let mut cursor: Option<(String, (String, i32))> = None;
            loop {
                let map = part.mem.lock().unwrap();
                let start = cursor.as_ref().map_or(Unbounded, |(g, _)| Included(g));
                let mut next = None;
                'page: for (group, offsets) in map.offsets.range::<String, _>((start, Unbounded)) {
                    let after = cursor.as_ref().filter(|(g, _)| g == group).map_or(Unbounded, |(_, k)| Excluded(k));
                    for (key, committed) in offsets.range::<(String, i32), _>((after, Unbounded)) {
                        if examined == LAG_LIMIT {
                            return (rows, true);
                        }
                        examined += 1;
                        let (topic, partition) = key;
                        // Limit: longer IDs remain usable via Kafka. Legacy records have no
                        // topic identity and cannot safely be attributed after name reuse.
                        match committed.topic_id {
                            Some(id) if group.len() <= 255 && topic.len() <= 249 => {
                                if *partition >= 0 && committed.offset >= 0 {
                                    rows.push(LagOffset {
                                        group: group.clone(),
                                        topic: topic.clone(),
                                        partition: *partition,
                                        id,
                                        committed: committed.offset,
                                    });
                                }
                            }
                            _ => truncated = true,
                        }
                        if examined.is_multiple_of(PAGE) {
                            next = Some((group.clone(), key.clone()));
                            break 'page;
                        }
                    }
                }
                drop(map);
                if next.is_none() {
                    break;
                }
                cursor = next;
            }
        }
        (rows, truncated)
    }

    /// Durably records the commits; they become visible once written.
    #[cfg(test)]
    pub async fn commit(&self, group: &str, entries: Vec<(String, i32, Committed)>) -> io::Result<()> {
        self.commit_if(group, entries, |_| Ok(())).await.map(drop)
    }

    /// `commit`, after `check` passes with the log held, so no other write of the partition
    /// (a rebalance's group record, another commit) comes between the check and this write.
    /// Ok(Err(code)): refused, nothing written.
    pub async fn commit_if(
        &self,
        group: &str,
        entries: Vec<(String, i32, Committed)>,
        check: impl FnOnce(&[(String, i32, Committed)]) -> Result<(), i16>,
    ) -> io::Result<Result<(), i16>> {
        let mut res = Ok(());
        self.append_with(self.partition(group), |_| {
            res = check(&entries);
            if res.is_err() {
                return vec![];
            }
            entries.into_iter().map(|(t, p, c)| Rec::Commit(group.to_string(), t, p, c)).collect()
        })
        .await?;
        Ok(res)
    }

    /// Durably records a group's metadata snapshot, taken by `snapshot` once this writer holds the
    /// log: snapshots are written in the order they are taken, so a later one never loses to an
    /// earlier one. Returns whether there was anything to write. `failed` runs if the write
    /// fails, before the log is released, so the next writer sees what it undoes.
    pub async fn store_with(
        &self,
        group: &str,
        snapshot: impl FnOnce() -> Option<Meta>,
        failed: impl FnOnce(),
    ) -> io::Result<bool> {
        let mut wrote = false;
        let recs = |_: &Mem| {
            let rec = snapshot().map(|m| match m {
                Meta::Classic(m) => Rec::Group(group.to_string(), m),
                Meta::Consumer(c) => Rec::Consumer(group.to_string(), c),
            });
            wrote = rec.is_some();
            rec.into_iter().collect()
        };
        self.append_or(self.partition(group), recs, failed).await?;
        Ok(wrote)
    }

    /// Durably records transactional commits of producer `pid`; they apply when its
    /// transaction commits (`end_txn`).
    pub async fn txn_commit(
        &self,
        pid: i64,
        epoch: i16,
        group: &str,
        entries: Vec<(String, i32, Committed)>,
    ) -> io::Result<()> {
        let recs =
            entries.into_iter().map(|(t, p, c)| Rec::TxnCommit(pid, epoch, group.to_string(), t, p, c)).collect();
        self.append(group, recs).await
    }

    /// The transaction of `pid` ended (its marker for offsets partition `p`, at producer epoch
    /// `epoch`): its pending commits there apply (`commit`) or are dropped. Ok(INVALID_PRODUCER_EPOCH):
    /// the marker is older than the pending commits (ProducerStateManager's marker check:
    /// transactions V2 markers must be newer than the data, V1 ones not older), so it belongs
    /// to an earlier transaction and is ignored. Err: `p` is not loaded here, or the write failed.
    pub async fn end_txn(&self, pid: i64, epoch: i16, tv2: bool, commit: bool, p: i32) -> io::Result<i16> {
        let mut code = 0;
        self.append_with(p, |m| {
            if !m.pending.contains_key(&pid) {
                return vec![];
            }
            let pending = m.pending_epoch.get(&pid).copied().unwrap_or(-1);
            let retry = epoch == pending && epoch == i16::MAX; // V2 cannot bump past the last epoch
            if epoch < pending || (tv2 && epoch == pending && !retry) {
                code = INVALID_PRODUCER_EPOCH;
                return vec![];
            }
            vec![Rec::TxnEnd(pid, commit)]
        })
        .await?;
        Ok(code)
    }

    /// A transaction has an offset of this group and partition pending (OffsetFetch with
    /// require_stable answers UNSTABLE_OFFSET_COMMIT then).
    pub fn pending(&self, group: &str, topic: &str, partition: i32) -> bool {
        self.mem(group, |m| {
            m.pending.values().flatten().any(|(g, t, p, _)| g == group && t == topic && *p == partition)
        })
        .unwrap_or(false)
    }

    pub async fn delete_group(&self, group: &str) -> io::Result<()> {
        self.append(group, vec![Rec::Delete(group.to_string())]).await
    }

    /// OffsetDelete: forgets the committed and pending offsets of these partitions; writes only
    /// for those that have one.
    pub async fn delete_offsets(&self, group: &str, parts: Vec<(String, i32)>) -> io::Result<()> {
        self.append_with(self.partition(group), |map| {
            let has = |t: &String, p: i32| {
                map.offsets.get(group).is_some_and(|o| o.contains_key(&(t.clone(), p)))
                    || map.pending.values().flatten().any(|(g, pt, pp, _)| g == group && pt == t && *pp == p)
            };
            parts
                .into_iter()
                .filter(|(t, p)| has(t, *p))
                .map(|(t, p)| {
                    let tombstone = Committed { offset: -1, leader_epoch: -1, metadata: String::new(), topic_id: None };
                    Rec::Commit(group.to_string(), t, p, tombstone)
                })
                .collect()
        })
        .await
    }

    /// Forgets every group's offsets for a deleted topic, in every partition loaded here, so a
    /// topic later created with the same name starts with no committed offsets (Kafka:
    /// GroupCoordinator.onPartitionsDeleted).
    pub async fn delete_topic(&self, topic: &str) -> io::Result<()> {
        let loaded: Vec<i32> = self.parts.lock().unwrap().keys().copied().collect();
        for p in loaded {
            self.append_with(p, |m| {
                let used = m.offsets.values().any(|g| g.keys().any(|(t, _)| t == topic));
                if used { vec![Rec::DeleteTopic(topic.to_string())] } else { vec![] }
            })
            .await?;
        }
        Ok(())
    }

    /// Cluster mode, partition `p`: forgets the committed offsets of topics deleted from the
    /// metadata (`live`: name -> topic id), including a topic deleted and created again under the
    /// same name (the commit's topic id differs). Legacy commits without a topic id are kept
    /// while the name exists. Kafka: GroupCoordinator.onPartitionsDeleted on every metadata
    /// delta; running it after a load also covers a delete that happened during a failover.
    pub async fn drop_deleted(&self, p: i32, live: &HashMap<String, Uuid>) -> io::Result<()> {
        // ponytail: one batch per sweep; a recreated topic committed by very many groups makes a
        // large batch. Chunk it if that shows up.
        self.append_with(p, |m| {
            let mut gone = BTreeSet::new();
            let mut recs = vec![];
            for (g, offsets) in &m.offsets {
                for ((t, part), c) in offsets {
                    match live.get(t) {
                        None => drop(gone.insert(t.clone())),
                        Some(id) if c.topic_id.is_some_and(|old| old != *id) => {
                            let tombstone =
                                Committed { offset: -1, leader_epoch: -1, metadata: String::new(), topic_id: None };
                            recs.push(Rec::Commit(g.clone(), t.clone(), *part, tombstone));
                        }
                        Some(_) => {}
                    }
                }
            }
            recs.extend(gone.into_iter().map(Rec::DeleteTopic));
            recs
        })
        .await
    }

    /// Reads the share-group state of the group's partition (empty when not loaded here).
    pub fn share<T>(&self, group: &str, f: impl FnOnce(&crate::share::state::Store) -> T) -> T {
        match self.part(self.partition(group)) {
            Some(part) => f(&part.mem.lock().unwrap().share),
            None => f(&Default::default()),
        }
    }

    /// Reads the share-group state of every partition loaded here.
    pub fn share_all(&self, mut f: impl FnMut(&crate::share::state::Store)) {
        let parts: Vec<Arc<Part>> = self.parts.lock().unwrap().values().cloned().collect();
        for part in parts {
            f(&part.mem.lock().unwrap().share);
        }
    }

    /// Durably records share-group records of `group` (share.rs).
    pub async fn append_share(&self, group: &str, recs: Vec<crate::share::state::Rec>) -> io::Result<()> {
        self.append(group, recs.into_iter().map(Rec::Share).collect()).await
    }

    async fn append(&self, group: &str, recs: Vec<Rec>) -> io::Result<()> {
        self.append_with(self.partition(group), |_| recs).await
    }

    /// Appends to partition `p` the records `recs` returns once its log is held (none: nothing
    /// to do), applies them, and compacts the log when due.
    async fn append_with(&self, p: i32, recs: impl FnOnce(&Mem) -> Vec<Rec>) -> io::Result<()> {
        self.append_or(p, recs, || ()).await
    }

    /// `append_with`, running `failed` with the log still held when the write fails.
    async fn append_or(&self, p: i32, recs: impl FnOnce(&Mem) -> Vec<Rec>, failed: impl FnOnce()) -> io::Result<()> {
        let part = self.part(p).ok_or_else(|| io::Error::other(format!("offsets partition {p} is not loaded here")))?;
        let mut log = part.log.lock().await;
        let recs = { recs(&part.mem.lock().unwrap()) };
        if recs.is_empty() {
            return Ok(());
        }
        if recs.iter().any(too_long) {
            failed();
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "group id, topic or metadata longer than 65535 bytes",
            ));
        }
        let mut buf = vec![];
        for r in &recs {
            frame(&mut buf, r);
        }
        if let Err(e) = log.append(self.sink.get(), p, buf, "the offsets log").await {
            failed();
            return Err(e);
        }
        {
            let mut map = part.mem.lock().unwrap();
            for r in recs {
                apply(&mut map, r);
            }
        }
        let min = self.compact_min.load(Ordering::Relaxed);
        log.compact_if_due(self.sink.get(), p, min, (&self.dir, FILE), || snapshot(&part.mem.lock().unwrap())).await;
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn tmpdir(name: &str) -> std::path::PathBuf {
        let d = std::env::temp_dir().join(format!("vayumq-offsets-{name}-{}", std::process::id()));
        let _ = fs::remove_dir_all(&d);
        d
    }

    fn c(offset: i64) -> Committed {
        Committed { offset, leader_epoch: -1, metadata: String::new(), topic_id: Some(Uuid::nil()) }
    }

    async fn store(o: &Offsets, g: &str, m: GroupMeta) {
        assert!(o.store_with(g, || Some(Meta::Classic(m)), || ()).await.unwrap());
    }

    async fn store_consumer(o: &Offsets, g: &str, snapshot: &'static [u8]) {
        let snapshot = bytes::Bytes::from_static(snapshot);
        assert!(o.store_with(g, || Some(Meta::Consumer(snapshot)), || ()).await.unwrap());
    }

    /// OffsetMetadataManagerTest.testReplay: old records have no UUID. Both types survive
    /// replay and compaction, but only a known topic identity can be used for lag.
    #[tokio::test]
    async fn lag_requires_a_complete_commit_identity() {
        let dir = tmpdir("lag-compat");
        let legacy = Committed { topic_id: None, ..c(3) };
        let mut bytes = Vec::new();
        frame(&mut bytes, &Rec::Commit("a".into(), "t".into(), 0, legacy.clone()));
        fs::create_dir_all(&dir).unwrap();
        fs::write(dir.join(FILE), &bytes).unwrap();
        let o = Offsets::open(&dir).unwrap();
        assert_eq!(o.get("a", "t", 0), Some(legacy.clone()));
        assert!(matches!(o.lag_offsets(), (rows, true) if rows.is_empty()));
        bytes.push(1);
        assert!(parse(&bytes[8..]).is_none());
        o.commit("a", vec![("t".into(), 0, legacy.clone())]).await.unwrap();
        o.txn_commit(3, 0, "b", vec![("t".into(), 2, c(7))]).await.unwrap();
        o.end_txn(3, 0, false, true, 0).await.unwrap();
        drop(o);
        for _ in 0..2 {
            let o = Offsets::open(&dir).unwrap();
            assert_eq!(o.get("a", "t", 0), Some(legacy.clone()));
            let (rows, truncated) = o.lag_offsets();
            assert!(truncated);
            assert_eq!(rows.len(), 1);
            assert_eq!((rows[0].id, rows[0].committed), (Uuid::nil(), 7));
        }
        fs::remove_dir_all(&dir).unwrap();
    }

    /// ConsumerGroupCommandTest uses committed offsets, including those from inactive groups.
    #[tokio::test]
    async fn lag_snapshot_is_bounded_ordered_and_replayed() {
        use crate::metrics::LAG_LIMIT;
        let dir = tmpdir("lag-limit");
        let o = Offsets::open(&dir).unwrap();
        assert!(matches!(o.lag_offsets(), (rows, false) if rows.is_empty()));
        o.commit("z", (0..LAG_LIMIT as i32).rev().map(|p| ("t".into(), p, c(i64::from(p)))).collect()).await.unwrap();
        let (at_cap, truncated) = o.lag_offsets();
        assert_eq!(at_cap.len(), LAG_LIMIT);
        assert!(!truncated);
        o.commit("a", vec![("t".into(), 0, c(23))]).await.unwrap();
        drop(o);
        let o = Offsets::open(&dir).unwrap();
        let (over_cap, truncated) = o.lag_offsets();
        assert!(truncated);
        assert_eq!(over_cap.len(), LAG_LIMIT);
        assert_eq!((&*over_cap[0].group, over_cap[0].committed), ("a", 23));
        assert_eq!((&*over_cap[1].group, over_cap[1].partition), ("z", 0));
        assert_eq!(over_cap.last().unwrap().partition, LAG_LIMIT as i32 - 2);
        o.delete_group("z").await.unwrap();
        o.delete_offsets("a", vec![("t".into(), 0)]).await.unwrap();
        o.commit(&"x".repeat(256), vec![("t".into(), 0, c(0))]).await.unwrap();
        o.commit("bad-partition", vec![("t".into(), -1, c(0))]).await.unwrap();
        o.txn_commit(13, 0, "bad-offset", vec![("t".into(), 0, c(-92))]).await.unwrap();
        assert!(matches!(o.lag_offsets(), (rows, true) if rows.is_empty()));
        o.end_txn(13, 0, false, true, 0).await.unwrap();
        assert!(matches!(o.lag_offsets(), (rows, true) if rows.is_empty()));
        o.delete_group(&"x".repeat(256)).await.unwrap();
        o.commit(&"y".repeat(255), vec![("t".into(), 0, c(0))]).await.unwrap();
        assert!(matches!(o.lag_offsets(), (rows, false) if rows.len() == 1));
        fs::remove_dir_all(dir).unwrap();
    }

    /// G4: a failed snapshot write marks its group dirty again before the log is released, so
    /// a heartbeat queued behind it (whose change was in the failed snapshot) writes it again
    /// instead of answering from state that is not durable.
    #[tokio::test]
    async fn failed_store_restores_dirty_before_the_next_writer() {
        use std::sync::atomic::AtomicBool;
        let o = Arc::new(Offsets::open(&tmpdir("store-fail")).unwrap());
        let gate = Arc::new(tokio::sync::Notify::new());
        let g2 = gate.clone();
        o.set_sink(Arc::new(move |_, _, _| {
            let g = g2.clone();
            Box::pin(async move {
                g.notified().await;
                Err(io::Error::other("partition moved"))
            })
        }));
        o.set_partitions(1);
        o.reload(0, &[], 0);
        let dirty = Arc::new(AtomicBool::new(true));
        let snap = |d: &Arc<AtomicBool>| {
            let d = d.clone();
            move || d.swap(false, Ordering::SeqCst).then(|| Meta::Consumer(bytes::Bytes::from_static(b"{}")))
        };
        let (o1, d1) = (o.clone(), dirty.clone());
        let first =
            tokio::spawn(async move { o1.store_with("g", snap(&d1), || d1.store(true, Ordering::SeqCst)).await });
        tokio::task::yield_now().await; // first holds the log, waiting on the sink
        let seen = Arc::new(AtomicBool::new(false));
        let (o2, d2, s2) = (o.clone(), dirty.clone(), seen.clone());
        let second = tokio::spawn(async move {
            let take = snap(&d2);
            o2.store_with(
                "g",
                move || {
                    let m = take();
                    s2.store(m.is_some(), Ordering::SeqCst);
                    None
                },
                || (),
            )
            .await
        });
        tokio::task::yield_now().await;
        gate.notify_one();
        assert!(first.await.unwrap().is_err());
        second.await.unwrap().unwrap();
        assert!(seen.load(Ordering::SeqCst), "the queued writer saw the group dirty");
    }

    /// Online upgrade/downgrade: a group's record of one type replaces its stored group of the
    /// other type; the latest record wins, across compaction; nothing to store writes nothing.
    #[tokio::test]
    async fn group_type_changes_replay() {
        let dir = tmpdir("types");
        let classic = GroupMeta { generation: 4, protocol_type: "consumer".into(), ..Default::default() };
        let o = Offsets::open(&dir).unwrap();
        store(&o, "up", classic.clone()).await;
        store_consumer(&o, "up", b"{\"v\":1}").await;
        store_consumer(&o, "down", b"{}").await;
        store(&o, "down", GroupMeta { generation: 1, ..classic.clone() }).await;
        assert!(!o.store_with("down", || None, || ()).await.unwrap());
        drop(o);
        for _ in 0..2 {
            let o = Offsets::open(&dir).unwrap();
            let want = vec![
                ("down".to_string(), Stored::Classic(GroupMeta { generation: 1, ..classic.clone() })),
                ("up".to_string(), Stored::Consumer(bytes::Bytes::from_static(b"{\"v\":1}"))),
            ];
            assert_eq!(o.groups(0), want);
        }
        fs::remove_dir_all(&dir).unwrap();
    }

    /// A long-running coordinator compacts its log while running, not only on open: offsets,
    /// group metadata and pending transactional commits survive; deleted groups stay deleted.
    #[tokio::test]
    async fn log_compacts_while_running() {
        let dir = tmpdir("running");
        let o = Offsets::open(&dir).unwrap();
        o.compaction_min(4000);
        let meta = GroupMeta { generation: 7, protocol_type: "consumer".into(), ..Default::default() };
        store(&o, "g", meta.clone()).await;
        o.commit("gone", vec![("t".into(), 0, c(5))]).await.unwrap();
        o.delete_group("gone").await.unwrap();
        o.txn_commit(9, 0, "g", vec![("t".into(), 1, c(40))]).await.unwrap();
        for i in 0..1000 {
            o.commit("g", vec![("t".into(), 0, c(i))]).await.unwrap();
        }
        assert!(fs::metadata(dir.join(FILE)).unwrap().len() < 8000, "log compacted while running");
        drop(o);
        let o = Offsets::open(&dir).unwrap();
        assert_eq!(o.get("g", "t", 0), Some(c(999)));
        assert_eq!(o.groups(0), vec![("g".to_string(), Stored::Classic(meta))]);
        assert!(o.pending("g", "t", 1));
        o.end_txn(9, 0, false, true, 0).await.unwrap();
        assert_eq!(o.get("g", "t", 1), Some(c(40)));
        fs::remove_dir_all(&dir).unwrap();
    }

    /// Cluster mode with several coordinator partitions: each group's records go to its own
    /// partition; a transaction marker for one partition settles only the commits pending there;
    /// unloading a partition leaves the others.
    #[tokio::test]
    async fn partitions_are_independent() {
        use std::sync::Mutex as M;
        let dir = tmpdir("partitions");
        let o = Offsets::open(&dir).unwrap();
        let written: Arc<M<Vec<(i32, bool)>>> = Default::default();
        let w = written.clone();
        o.set_sink(Arc::new(move |p, _, r| {
            w.lock().unwrap().push((p, matches!(r, crate::cluster::Records::Snapshot(_))));
            Box::pin(async { Ok(()) })
        }));
        o.set_partitions(16);
        let (g1, g2) = (
            "group-1",
            (2..).map(|i| format!("group-{i}")).find(|g| o.partition(g) != o.partition("group-1")).unwrap(),
        );
        let (p1, p2) = (o.partition(g1), o.partition(&g2));
        assert!(o.commit(g1, vec![("t".into(), 0, c(1))]).await.is_err(), "partition not loaded");
        o.reload(p1, &[], 0);
        o.reload(p2, &[], 0);
        o.commit(g1, vec![("t".into(), 0, c(1))]).await.unwrap();
        o.commit(&g2, vec![("t".into(), 0, c(2))]).await.unwrap();
        o.txn_commit(5, 0, g1, vec![("t".into(), 1, c(10))]).await.unwrap();
        o.txn_commit(5, 0, &g2, vec![("t".into(), 1, c(20))]).await.unwrap();
        assert_eq!(*written.lock().unwrap(), [(p1, false), (p2, false), (p1, false), (p2, false)]);
        o.end_txn(5, 0, false, true, p1).await.unwrap();
        assert_eq!(o.get(g1, "t", 1), Some(c(10)));
        assert_eq!(o.get(&g2, "t", 1), None);
        assert!(o.pending(&g2, "t", 1), "the other partition's commit waits for its own marker");
        o.end_txn(5, 0, false, false, p2).await.unwrap();
        assert!(!o.pending(&g2, "t", 1));
        assert_eq!(o.groups(p1).len(), 1);
        o.unload(p1);
        assert_eq!(o.get(g1, "t", 0), None);
        assert_eq!(o.get(&g2, "t", 0), Some(c(2)));
        assert_eq!(o.lag_offsets().0.len(), 1);
        assert!(o.end_txn(5, 0, false, true, p1).await.is_err());
        fs::remove_dir_all(&dir).ok();
    }

    /// A deleted topic's offsets go, and so do those of a topic deleted and created again under
    /// the same name (another id); the records replay the same on the next leader.
    #[tokio::test]
    async fn deleted_topics_lose_their_offsets() {
        use std::sync::Mutex as M;
        let dir = tmpdir("drop-deleted");
        let o = Offsets::open(&dir).unwrap();
        let log: Arc<M<Vec<u8>>> = Default::default();
        let l = log.clone();
        o.set_sink(Arc::new(move |_, _, r| {
            if let crate::cluster::Records::Append(b) = r {
                l.lock().unwrap().extend(b);
            }
            Box::pin(async { Ok(()) })
        }));
        o.set_partitions(1);
        o.reload(0, &[], 0);
        let (old, new) = (Uuid::from_u128(1), Uuid::from_u128(2));
        let with = |n, id| Committed { topic_id: id, ..c(n) };
        o.commit("g", vec![("gone".into(), 0, with(1, Some(old)))]).await.unwrap();
        o.commit("g", vec![("reused".into(), 0, with(2, Some(old)))]).await.unwrap();
        o.commit("g", vec![("reused".into(), 1, with(3, Some(new)))]).await.unwrap();
        o.commit("g", vec![("kept".into(), 0, with(4, Some(old)))]).await.unwrap();
        o.commit("g", vec![("legacy".into(), 0, with(5, None))]).await.unwrap();
        let live: HashMap<String, Uuid> =
            [("reused".to_string(), new), ("kept".to_string(), old), ("legacy".to_string(), new)].into();
        let check = |o: &Offsets| {
            assert_eq!(o.get("g", "gone", 0), None);
            assert_eq!(o.get("g", "reused", 0), None, "committed against the old topic id");
            assert_eq!(o.get("g", "reused", 1), Some(with(3, Some(new))));
            assert_eq!(o.get("g", "kept", 0), Some(with(4, Some(old))));
            assert_eq!(o.get("g", "legacy", 0), Some(with(5, None)), "no id: kept while the name exists");
        };
        o.drop_deleted(0, &live).await.unwrap();
        check(&o);
        let before = log.lock().unwrap().len();
        o.drop_deleted(0, &live).await.unwrap();
        assert_eq!(log.lock().unwrap().len(), before, "nothing left to drop: nothing written");
        o.reload(0, &log.lock().unwrap(), 0);
        check(&o);
        fs::remove_dir_all(&dir).ok();
    }

    /// OffsetMetadataManagerTest.testReplay / testReplayWithTombstone: commits, group deletes and
    /// topic deletes replay in file order; the log is compacted on open.
    #[tokio::test]
    async fn replay_deletes_and_compaction() {
        let dir = tmpdir("replay");
        let o = Offsets::open(&dir).unwrap();
        o.commit("g1", vec![("a".into(), 0, c(1)), ("b".into(), 0, c(2))]).await.unwrap();
        o.commit("g1", vec![("a".into(), 0, c(3))]).await.unwrap();
        o.commit("g2", vec![("a".into(), 1, c(4))]).await.unwrap();
        o.commit("g3", vec![("b".into(), 0, c(5))]).await.unwrap();
        o.delete_topic("a").await.unwrap();
        o.delete_topic("never-committed").await.unwrap(); // no record needed
        o.delete_group("g3").await.unwrap();
        let before = fs::metadata(dir.join(FILE)).unwrap().len();
        drop(o);
        let o = Offsets::open(&dir).unwrap();
        assert_eq!(o.all("g1"), vec![("b".into(), 0, c(2))]);
        assert!(o.all("g2").is_empty() && o.all("g3").is_empty());
        assert!(fs::metadata(dir.join(FILE)).unwrap().len() < before, "rewritten with live offsets only");
        fs::remove_dir_all(&dir).unwrap();
    }

    /// GroupMetadataManagerTest.testReplayGroupMetadataRecords: group metadata replays with its
    /// members; a record of an older generation written late doesn't win; Delete drops it; open's
    /// compaction keeps it.
    #[tokio::test]
    async fn group_metadata_replay() {
        let dir = tmpdir("meta");
        let member = |id: &str| MemberMeta {
            id: id.into(),
            instance_id: Some("i".into()),
            session_ms: 10_000,
            rebalance_ms: 300_000,
            subscription: bytes::Bytes::from_static(b"sub"),
            assignment: bytes::Bytes::from_static(b"asg"),
        };
        let meta = |generation, members| GroupMeta {
            generation,
            protocol_type: "connect".into(),
            protocol: Some("sessioned".into()),
            leader: Some("m1".into()),
            members,
        };
        let o = Offsets::open(&dir).unwrap();
        store(&o, "g", meta(3, vec![member("m1"), member("m2")])).await;
        store(&o, "g", meta(2, vec![])).await;
        store(&o, "gone", meta(1, vec![member("x")])).await;
        o.delete_group("gone").await.unwrap();
        o.commit("g", vec![("t".into(), 0, c(9))]).await.unwrap();
        drop(o);
        for _ in 0..2 {
            // the second open reads the log the first one compacted
            let o = Offsets::open(&dir).unwrap();
            assert_eq!(o.groups(0), vec![("g".into(), Stored::Classic(meta(3, vec![member("m1"), member("m2")])))]);
            assert_eq!(o.get("g", "t", 0), Some(c(9)));
        }
        fs::remove_dir_all(&dir).unwrap();
    }

    /// OffsetMetadataManagerTest.testReplayTransactionEndMarkerWithCommit / WithAbort:
    /// transactional commits stay pending until their transaction ends, then apply or vanish;
    /// pending ones survive a reopen (and its compaction).
    #[tokio::test]
    async fn transactional_commits() {
        let dir = tmpdir("txn");
        let o = Offsets::open(&dir).unwrap();
        o.txn_commit(7, 0, "g", vec![("t".into(), 0, c(5))]).await.unwrap();
        o.txn_commit(8, 0, "g", vec![("t".into(), 1, c(6))]).await.unwrap();
        o.txn_commit(9, 0, "g", vec![("t".into(), 2, c(7))]).await.unwrap();
        assert_eq!(o.get("g", "t", 0), None);
        assert!(o.pending("g", "t", 0));
        o.end_txn(7, 0, false, true, 0).await.unwrap();
        o.end_txn(8, 0, false, false, 0).await.unwrap();
        assert_eq!(o.get("g", "t", 0), Some(c(5)));
        assert_eq!(o.get("g", "t", 1), None);
        assert!(!o.pending("g", "t", 0) && !o.pending("g", "t", 1));
        drop(o);
        let o = Offsets::open(&dir).unwrap();
        assert_eq!(o.get("g", "t", 0), Some(c(5)));
        assert!(o.pending("g", "t", 2));
        o.end_txn(9, 0, false, true, 0).await.unwrap();
        assert_eq!(o.get("g", "t", 2), Some(c(7)));
        fs::remove_dir_all(&dir).unwrap();
    }

    /// T1 (Kafka appends markers to __consumer_offsets through ProducerStateManager, which refuses
    /// an older producer epoch): a late abort marker of transaction 1 must not drop transaction
    /// 2's pending commits. With transactions V2 every transaction has a new epoch and its markers
    /// a newer one still; with V1 a fenced producer's markers carry the old epoch.
    #[tokio::test]
    async fn late_marker_of_an_older_transaction_is_fenced() {
        let dir = tmpdir("txn-fenced");
        let o = Offsets::open(&dir).unwrap();
        // V2: transaction 1 ran at epoch 4 (markers at 5); transaction 2 runs at epoch 5.
        o.txn_commit(3, 5, "g", vec![("t".into(), 0, c(10))]).await.unwrap();
        assert_eq!(o.end_txn(3, 5, true, false, 0).await.unwrap(), INVALID_PRODUCER_EPOCH);
        assert!(o.pending("g", "t", 0), "transaction 2's commit survives the late marker");
        assert_eq!(o.end_txn(3, 6, true, true, 0).await.unwrap(), 0);
        assert_eq!(o.get("g", "t", 0), Some(c(10)));
        // V1: a producer fenced at epoch 7 by a new one at 8.
        o.txn_commit(4, 8, "g", vec![("t".into(), 1, c(20))]).await.unwrap();
        assert_eq!(o.end_txn(4, 7, false, false, 0).await.unwrap(), INVALID_PRODUCER_EPOCH);
        assert_eq!(o.end_txn(4, 8, false, true, 0).await.unwrap(), 0);
        assert_eq!(o.get("g", "t", 1), Some(c(20)));
        fs::remove_dir_all(&dir).unwrap();
    }

    /// Strings longer than the u16 length prefix are refused, not written truncated (which would
    /// make replay misparse the record and drop everything after it).
    #[tokio::test]
    async fn oversized_strings_are_refused() {
        let dir = tmpdir("long");
        let o = Offsets::open(&dir).unwrap();
        let long = "g".repeat(MAX_STR + 1);
        assert_eq!(o.commit(&long, vec![("t".into(), 0, c(1))]).await.unwrap_err().kind(), io::ErrorKind::InvalidInput);
        let meta = Committed { metadata: long.clone(), ..c(1) };
        assert!(o.commit("g", vec![("t".into(), 0, meta)]).await.is_err());
        o.commit(&"g".repeat(MAX_STR), vec![("t".into(), 0, c(7))]).await.unwrap();
        o.commit("after", vec![("t".into(), 0, c(8))]).await.unwrap();
        drop(o);
        let o = Offsets::open(&dir).unwrap();
        assert_eq!(o.get(&"g".repeat(MAX_STR), "t", 0), Some(c(7)));
        assert_eq!(o.get("after", "t", 0), Some(c(8)));
        assert_eq!(o.get(&long, "t", 0), None);
        fs::remove_dir_all(&dir).unwrap();
    }

    /// A corrupt record (CRC mismatch) or an unknown record type ends replay there, like a torn
    /// tail; what came before is kept.
    #[tokio::test]
    async fn corrupt_record_ends_replay() {
        let dir = tmpdir("corrupt");
        let o = Offsets::open(&dir).unwrap();
        o.commit("g", vec![("t".into(), 0, c(1))]).await.unwrap();
        let good = fs::metadata(dir.join(FILE)).unwrap().len() as usize;
        o.commit("g", vec![("t".into(), 1, c(2))]).await.unwrap();
        drop(o);
        let mut bytes = fs::read(dir.join(FILE)).unwrap();
        bytes[good + 9] ^= 1;
        fs::create_dir_all(&dir).unwrap();
        fs::write(dir.join(FILE), &bytes).unwrap();
        let o = Offsets::open(&dir).unwrap();
        assert_eq!(o.all("g"), vec![("t".into(), 0, c(1))]);
        drop(o);
        let mut bytes = fs::read(dir.join(FILE)).unwrap();
        let p = [9u8, 1, 2];
        bytes.extend((p.len() as u32).to_be_bytes());
        bytes.extend(crc32c::crc32c(&p).to_be_bytes());
        bytes.extend(p);
        fs::create_dir_all(&dir).unwrap();
        fs::write(dir.join(FILE), &bytes).unwrap();
        let o = Offsets::open(&dir).unwrap();
        assert_eq!(o.all("g").len(), 1);
        fs::remove_dir_all(&dir).unwrap();
    }

    /// Share-group state survives a restart (and the compaction on open): the last snapshot of a
    /// share partition wins, a group delete drops the group's share state with its offsets, and
    /// a share partition loaded from it redelivers what was in flight, never what was acknowledged.
    #[tokio::test]
    async fn share_state_recovery() {
        use crate::share::partition::{Limits, SharePartition};
        use crate::share::state::{GroupRec, Rec as S};
        let dir = tmpdir("share");
        let t = uuid::Uuid::new_v4();
        let lim = Limits {
            lock: std::time::Duration::from_secs(30),
            delivery_limit: 5,
            max_locks: 2000,
            backoff: std::time::Duration::ZERO,
            backoff_max: std::time::Duration::ZERO,
        };
        let o = Offsets::open(&dir).unwrap();
        let mut sp = SharePartition::new(0, 1, 0);
        let member: std::sync::Arc<str> = "m".into();
        sp.acquire(&member, &[(0, 9)], 500, &lim, std::time::Instant::now());
        let acks = [crate::share::partition::Ack { first: 0, last: 4, types: vec![1] }];
        sp.acknowledge("m", &acks, &lim, std::time::Instant::now()).unwrap();
        o.append_share("sg", vec![S::Group("sg".into(), GroupRec { epoch: 1, configs: Default::default() })])
            .await
            .unwrap();
        o.append_share("sg", vec![S::State("sg".into(), t, 0, SharePartition::new(0, 1, 0).snapshot())]).await.unwrap();
        o.append_share("sg", vec![S::State("sg".into(), t, 0, sp.snapshot())]).await.unwrap();
        o.append_share("gone", vec![S::Group("gone".into(), GroupRec::default())]).await.unwrap();
        o.append_share("gone", vec![S::State("gone".into(), t, 0, sp.snapshot())]).await.unwrap();
        o.delete_group("gone").await.unwrap();
        drop(o);
        for _ in 0..2 {
            let o = Offsets::open(&dir).unwrap(); // the second open reads the compacted file
            let (parts, groups) = o.share("sg", |s| (s.partitions("sg"), s.groups.len()));
            assert_eq!((parts.len(), groups), (1, 1));
            assert!(o.share("gone", |s| s.partitions("gone").is_empty()));
            let mut back = SharePartition::load(&parts[0].2, 1);
            assert_eq!((back.start(), back.end()), (5, 10));
            assert_eq!(back.acquire(&member, &[(0, 9)], 500, &lim, std::time::Instant::now()), vec![(5, 9, 2)]);
        }
        fs::remove_dir_all(&dir).unwrap();
    }
}
