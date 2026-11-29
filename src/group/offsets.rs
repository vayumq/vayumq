// SPDX-License-Identifier: AGPL-3.0-only
// Copyright (c) 2026 VayuMQ authors

//! Durable committed offsets and classic group metadata: an append-only, fsynced log
//! `consumer_offsets.log` in the data dir, replayed into memory on open (the role of Kafka's
//! `__consumer_offsets` topic, see kafka/group-coordinator/.../OffsetMetadataManager.java and
//! GroupMetadataManager.java `replay`).
//!
//! Frame: `len u32 | crc32c u32 | payload`, payload:
//!   `0 | group | topic | partition i32 | offset i64 | leader_epoch i32 | metadata`  (commit)
//!   `1 | group`                                                     (delete group: offsets and metadata)
//!   `2 | topic`              (topic deleted: drop its offsets in every group, OffsetMetadataManager.onPartitionsDeleted)
//!   `3 | group | generation i32 | protocol_type | protocol? | leader? | n u32 | n x member`
//!      member = `id | instance_id? | session_ms i32 | rebalance_ms i32 | subscription | assignment`
//!      (Kafka's GroupMetadataValue; the latest generation wins on replay)
//! Strings are `u16 len | utf8` (so at most 65535 bytes; longer ones are refused, never truncated),
//! `x?` is `u8 present | x`, subscription and assignment are `u32 len | bytes`.
//! A torn or corrupt tail is truncated on open, like data.rs.

use std::collections::{BTreeMap, HashMap};
use std::fs::{self, File, OpenOptions};
use std::io::{self, Write};
use std::os::unix::fs::FileExt;
use std::path::Path;
use std::sync::{Arc, Mutex};

const FILE: &str = "consumer_offsets.log";

#[derive(Clone, Debug, PartialEq)]
pub struct Committed {
    pub offset: i64,
    pub leader_epoch: i32,
    pub metadata: String,
}

type GroupOffsets = BTreeMap<(String, i32), Committed>;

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

struct Log {
    file: Arc<File>,
    size: u64,
}

/// Cluster mode: where records go instead of the local file (the replicated `__consumer_offsets`
/// partition). Resolves once they are durable on the in-sync replicas.
pub type Sink = Arc<dyn Fn(Vec<u8>) -> std::pin::Pin<Box<dyn Future<Output = io::Result<()>> + Send>> + Send + Sync>;

pub struct Offsets {
    /// Writers hold this across write + fsync + apply, so memory changes in file order and
    /// readers never see an offset that isn't durable yet.
    // Limit: commits are serialized, one fsync each; batch concurrent commits into one fsync if commit rate matters
    log: tokio::sync::Mutex<Log>,
    map: Mutex<Mem>,
    sink: std::sync::OnceLock<Sink>,
}

#[derive(Default)]
struct Mem {
    offsets: HashMap<String, GroupOffsets>,
    groups: HashMap<String, GroupMeta>,
}

enum Rec {
    Commit(String, String, i32, Committed),
    Delete(String),
    DeleteTopic(String),
    Group(String, GroupMeta),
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

fn parse(p: &[u8]) -> Option<Rec> {
    let mut r = Reader(p);
    match r.take(1)?[0] {
        0 => {
            let (g, t, part) = (r.str()?, r.str()?, r.i32()?);
            let c = Committed { offset: r.i64()?, leader_epoch: r.i32()?, metadata: r.str()? };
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
        _ => None,
    }
}

fn apply(map: &mut Mem, rec: Rec) {
    match rec {
        Rec::Commit(g, t, p, c) => {
            map.offsets.entry(g).or_default().insert((t, p), c);
        }
        Rec::Delete(g) => {
            map.offsets.remove(&g);
            map.groups.remove(&g);
        }
        Rec::DeleteTopic(t) => {
            for offsets in map.offsets.values_mut() {
                offsets.retain(|(topic, _), _| *topic != t);
            }
        }
        // Records of one group may be written by concurrent tasks; generations only grow
        // (a deleted group starts again from 0 after its Delete record).
        Rec::Group(g, m) => {
            if map.groups.get(&g).is_none_or(|old| old.generation <= m.generation) {
                map.groups.insert(g, m);
            }
        }
    }
}

/// The longest string a frame can hold.
const MAX_STR: usize = u16::MAX as usize;

fn too_long(rec: &Rec) -> bool {
    match rec {
        Rec::Commit(g, t, _, c) => [g, t, &c.metadata].iter().any(|s| s.len() > MAX_STR),
        Rec::Delete(s) | Rec::DeleteTopic(s) => s.len() > MAX_STR,
        Rec::Group(g, m) => {
            let strs = [g, &m.protocol_type].into_iter().chain(m.protocol.iter()).chain(m.leader.iter());
            let member_strs = m.members.iter().flat_map(|mm| std::iter::once(&mm.id).chain(mm.instance_id.iter()));
            strs.chain(member_strs).any(|s| s.len() > MAX_STR)
                || m.members
                    .iter()
                    .any(|mm| mm.subscription.len() > u32::MAX as usize || mm.assignment.len() > u32::MAX as usize)
        }
    }
}

/// Same as data.rs `write_atomic`: temp file + rename + fsync of file and directory.
fn write_atomic(dir: &Path, name: &str, data: &[u8]) -> io::Result<()> {
    let tmp = dir.join(format!("{name}.tmp"));
    let mut f = File::create(&tmp)?;
    f.write_all(data)?;
    f.sync_all()?;
    fs::rename(&tmp, dir.join(name))?;
    File::open(dir)?.sync_all()
}

fn fatal(what: &str, e: io::Error) -> ! {
    tracing::error!("{what} failed: {e}; exiting to avoid data loss");
    std::process::exit(1);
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
        // Compact on open: rewrite only live offsets when the log holds anything else.
        // Limit: compaction only at startup; compact in the background when the log grows large
        let live: usize = map.offsets.values().map(|g: &GroupOffsets| g.len()).sum();
        let mut size = at as u64;
        if records != live + map.groups.len() || at < data.len() {
            let mut buf = vec![];
            for (g, offs) in &map.offsets {
                for ((t, p), c) in offs {
                    frame(&mut buf, &Rec::Commit(g.clone(), t.clone(), *p, c.clone()));
                }
            }
            for (g, m) in &map.groups {
                frame(&mut buf, &Rec::Group(g.clone(), m.clone()));
            }
            write_atomic(dir, FILE, &buf)?;
            size = buf.len() as u64;
        }
        let file = OpenOptions::new().read(true).write(true).create(true).truncate(false).open(&path)?;
        if size == 0 {
            File::open(dir)?.sync_all()?; // make a freshly created file's directory entry durable
        }
        tracing::info!(
            "loaded {live} committed offsets for {} groups, {} group memberships",
            map.offsets.len(),
            map.groups.len()
        );
        Ok(Offsets {
            log: tokio::sync::Mutex::new(Log { file: Arc::new(file), size }),
            map: Mutex::new(map),
            sink: std::sync::OnceLock::new(),
        })
    }

    /// Cluster mode: write records to `sink` instead of the local file.
    pub fn set_sink(&self, sink: Sink) {
        let _ = self.sink.set(sink);
    }

    /// Cluster mode: replaces everything in memory with the frames read back from the replicated
    /// partition (a new coordinator loading, Kafka's GroupMetadataManager.loadGroupsAndOffsets).
    pub fn reload(&self, frames: &[u8]) {
        let mut map = Mem::default();
        let mut at = 0;
        while let Some(hdr) = frames.get(at..at + 8) {
            let len = u32::from_be_bytes([hdr[0], hdr[1], hdr[2], hdr[3]]) as usize;
            let crc = u32::from_be_bytes([hdr[4], hdr[5], hdr[6], hdr[7]]);
            let Some(p) = frames.get(at + 8..at + 8 + len) else { break };
            match (crc32c::crc32c(p) == crc).then(|| parse(p)).flatten() {
                Some(rec) => apply(&mut map, rec),
                None => tracing::warn!("{}: skipping a corrupt offsets record", crate::cluster::OFFSETS_TOPIC),
            }
            at += 8 + len;
        }
        *self.map.lock().unwrap() = map;
    }

    /// Every group with committed offsets or stored metadata, with its metadata if any.
    pub fn groups(&self) -> Vec<(String, Option<GroupMeta>)> {
        let map = self.map.lock().unwrap();
        let ids: std::collections::BTreeSet<&String> = map.offsets.keys().chain(map.groups.keys()).collect();
        ids.into_iter().map(|g| (g.clone(), map.groups.get(g).cloned())).collect()
    }

    pub fn get(&self, group: &str, topic: &str, partition: i32) -> Option<Committed> {
        self.map.lock().unwrap().offsets.get(group)?.get(&(topic.to_string(), partition)).cloned()
    }

    /// Every committed offset of the group, ordered by topic then partition.
    pub fn all(&self, group: &str) -> Vec<(String, i32, Committed)> {
        let map = self.map.lock().unwrap();
        map.offsets.get(group).map_or(vec![], |g| g.iter().map(|((t, p), c)| (t.clone(), *p, c.clone())).collect())
    }

    /// Durably records the commits; they become visible once fsynced.
    pub async fn commit(&self, group: &str, entries: Vec<(String, i32, Committed)>) -> io::Result<()> {
        let recs = entries.into_iter().map(|(t, p, c)| Rec::Commit(group.to_string(), t, p, c)).collect();
        self.append(recs).await
    }

    /// Durably records the group's membership (Kafka: the GroupMetadata record).
    pub async fn store_group(&self, group: &str, meta: GroupMeta) -> io::Result<()> {
        self.append(vec![Rec::Group(group.to_string(), meta)]).await
    }

    pub async fn delete_group(&self, group: &str) -> io::Result<()> {
        self.append(vec![Rec::Delete(group.to_string())]).await
    }

    /// Forgets every group's offsets for a deleted topic, so a topic later created with the same
    /// name starts with no committed offsets (Kafka: GroupCoordinator.onPartitionsDeleted).
    pub async fn delete_topic(&self, topic: &str) -> io::Result<()> {
        let used = self.map.lock().unwrap().offsets.values().any(|g| g.keys().any(|(t, _)| t == topic));
        if !used {
            return Ok(());
        }
        self.append(vec![Rec::DeleteTopic(topic.to_string())]).await
    }

    async fn append(&self, recs: Vec<Rec>) -> io::Result<()> {
        if recs.iter().any(too_long) {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "group id, topic or metadata longer than 65535 bytes",
            ));
        }
        let mut buf = vec![];
        for r in &recs {
            frame(&mut buf, r);
        }
        let mut log = self.log.lock().await;
        if let Some(sink) = self.sink.get() {
            sink(buf).await?;
            let mut map = self.map.lock().unwrap();
            for r in recs {
                apply(&mut map, r);
            }
            return Ok(());
        }
        if let Err(e) = log.file.write_all_at(&buf, log.size) {
            if let Err(e) = log.file.set_len(log.size) {
                fatal("truncate offsets log after failed append", e);
            }
            return Err(e);
        }
        log.size += buf.len() as u64;
        let f = log.file.clone();
        // A panic in the blocking task is no more trustworthy than an fsync error.
        if let Err(e) =
            tokio::task::spawn_blocking(move || f.sync_data()).await.unwrap_or_else(|e| Err(io::Error::other(e)))
        {
            fatal("fsync offsets log", e);
        }
        let mut map = self.map.lock().unwrap();
        for r in recs {
            apply(&mut map, r);
        }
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
        Committed { offset, leader_epoch: -1, metadata: String::new() }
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
        o.store_group("g", meta(3, vec![member("m1"), member("m2")])).await.unwrap();
        o.store_group("g", meta(2, vec![])).await.unwrap();
        o.store_group("gone", meta(1, vec![member("x")])).await.unwrap();
        o.delete_group("gone").await.unwrap();
        o.commit("g", vec![("t".into(), 0, c(9))]).await.unwrap();
        drop(o);
        for _ in 0..2 {
            // the second open reads the log the first one compacted
            let o = Offsets::open(&dir).unwrap();
            assert_eq!(o.groups(), vec![("g".into(), Some(meta(3, vec![member("m1"), member("m2")])))]);
            assert_eq!(o.get("g", "t", 0), Some(c(9)));
        }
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
        fs::write(dir.join(FILE), &bytes).unwrap();
        let o = Offsets::open(&dir).unwrap();
        assert_eq!(o.all("g"), vec![("t".into(), 0, c(1))]);
        drop(o);
        let mut bytes = fs::read(dir.join(FILE)).unwrap();
        let p = [9u8, 1, 2];
        bytes.extend((p.len() as u32).to_be_bytes());
        bytes.extend(crc32c::crc32c(&p).to_be_bytes());
        bytes.extend(p);
        fs::write(dir.join(FILE), &bytes).unwrap();
        let o = Offsets::open(&dir).unwrap();
        assert_eq!(o.all("g").len(), 1);
        fs::remove_dir_all(&dir).unwrap();
    }
}
