// SPDX-License-Identifier: AGPL-3.0-only
// Copyright (c) 2026 Cubiconix Technologies Private Limited

//! S3 topics (`vayu.storage=s3`, docs/s3-topics.md): records go to the object store, not to
//! broker disks, and are not replicated between brokers (Apache Kafka KIP-1150 diskless topics).
//!
//! - Write: any broker takes produce for any partition. Batches from every partition wait up to
//!   `LINGER` (or `OBJECT_BYTES`) and go up as one object (KIP-1163's WAL segment, AutoMQ's
//!   stream set object); then one `S3Op::Commit` through the Raft metadata assigns their offsets
//!   (KIP-1164's DisklessCommitFile, AutoMQ's CommitStreamSetObjectRequest). Only then is the
//!   produce answered: nothing is acked before it is in the bucket and in the metadata.
//! - Index: per partition, `S3Log` maps offset ranges to (object, byte range), in the Raft
//!   metadata next to the topic (`Meta::s3`), so every broker can serve every partition.
//! - Read: an index lookup, then the whole object (small, cached: one GET serves every
//!   partition in it) or a ranged GET of a merged object, with base offsets written in.
//! - Upkeep: small entries of a partition are merged into one object per partition (KIP-1165
//!   file merging, AutoMQ's CompactionManager), retention drops entries from the front, and an
//!   object whose live bytes reach 0 is deleted after `DEAD_GRACE` (KIP-1164's file cleaner).
//!   Objects that were uploaded but never committed are swept (`S3Op::Sweep`).
//!
//! This part of the file is the pure index: `S3State::apply` runs on every node in log order, so
//! it must stay deterministic (time comes from the proposer, in the command).
//!
//! Invariants:
//! - offsets of a partition are assigned once, in Raft order: `next` only grows, and the
//!   entries cover `entries[0].base..next` without gaps or overlap.
//! - an object's live bytes count the bytes of its entries; it is deleted only once that is 0
//!   (`dead`), never while an entry names it.
//! - a commit or merge of an object named before `swept` is refused: the sweep may have
//!   deleted it as an orphan.

use std::collections::VecDeque;
use std::fmt;
use std::ops::Range;
use std::str::FromStr;
use std::sync::atomic::{AtomicU64, Ordering::Relaxed};

use object_store::ObjectStoreExt;
use serde::{Deserialize, Serialize};

use super::*;

/// An object: when its writer made it (ms, its own clock) and a fresh id. Its key is
/// `<prefix>/_s3/<ms>-<id>`; the time lets the orphan sweep tell old objects from in-flight ones.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct ObjId(pub i64, pub Uuid);

impl fmt::Display for ObjId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{:013}-{}", self.0, self.1)
    }
}

impl FromStr for ObjId {
    type Err = String;
    fn from_str(s: &str) -> Result<ObjId, String> {
        let (ms, id) = s.split_once('-').ok_or_else(|| format!("bad object name {s}"))?;
        Ok(ObjId(ms.parse().map_err(|_| format!("bad object name {s}"))?, id.parse().map_err(|e| format!("{s}: {e}"))?))
    }
}

// As a string, so it can key a JSON map.
impl Serialize for ObjId {
    fn serialize<S: serde::Serializer>(&self, s: S) -> Result<S::Ok, S::Error> {
        s.collect_str(self)
    }
}

impl<'de> Deserialize<'de> for ObjId {
    fn deserialize<D: serde::Deserializer<'de>>(d: D) -> Result<ObjId, D::Error> {
        String::deserialize(d)?.parse().map_err(serde::de::Error::custom)
    }
}

/// Offsets `base..=last` of one partition are the batches at `pos..pos + len` of `obj`.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct Entry {
    pub obj: ObjId,
    pub pos: u64,
    pub len: u64,
    pub base: i64,
    pub last: i64,
    pub max_ts: i64,
    /// A merged object: this many (offset, position) pairs follow the batches, a sparse index
    /// for ranged reads. 0: an object written by produce, read whole.
    #[serde(default, skip_serializing_if = "is_zero_u32")]
    pub foot: u32,
}

fn is_zero_u32(v: &u32) -> bool {
    *v == 0
}

/// An idempotent producer of a partition (ProducerStateEntry): its epoch, its last batches as
/// (first sequence, last sequence, base offset), and when it last wrote (command time).
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
pub struct S3Producer {
    pub epoch: i16,
    pub recent: VecDeque<(i32, i32, i64)>,
    pub ts: i64,
}

/// Kafka's ProducerStateEntry.NUM_BATCHES_TO_RETAIN.
const RECENT: usize = 5;
/// Producers idle this long (command time) are forgotten (producer.id.expiration.ms default).
// Limit: fixed, not the broker's --producer-id-expiration-ms, as every node must apply the same
const PRODUCER_EXPIRY_MS: i64 = 86_400_000;

/// One partition of an S3 topic: its index and idempotent producers.
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
pub struct S3Log {
    /// The log start offset: retention and DeleteRecords move it up.
    pub start: i64,
    /// The next offset to assign: the log end and high watermark.
    pub next: i64,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub entries: Vec<Entry>,
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub producers: BTreeMap<i64, S3Producer>,
}

/// One partition's batches in a new object: `batches` lie back to back from `pos`, each as
/// (length, first sequence, record count). Every batch has the same producer id and epoch.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct Append {
    pub topic: Uuid,
    pub partition: i32,
    pub pos: u64,
    pub pid: i64,
    pub epoch: i16,
    pub max_ts: i64,
    pub batches: Vec<(u64, i32, i32)>,
}

/// A change to the S3 topics' index (`Cmd::S3`).
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub enum S3Op {
    /// `node` uploaded `obj`: assign offsets to its batches. Each batch's outcome goes to
    /// `S3State::acks[node]`, in order.
    Commit { node: i32, obj: ObjId, ts: i64, appends: Vec<Append> },
    /// `replaced`, consecutive entries of a partition, are now in `obj`, back to back from 0.
    /// Refused unless they are still exactly the partition's entries (compare and set).
    Merge { topic: Uuid, partition: i32, obj: ObjId, foot: u32, replaced: Vec<Entry>, ts: i64 },
    /// The log start moves up to `start` (retention, DeleteRecords).
    Trim { topic: Uuid, partition: i32, start: i64, ts: i64 },
    /// Objects named before `before` that are not committed by now never will be.
    Sweep { before: i64 },
    /// Dead objects were deleted from the store.
    Forget { objs: Vec<ObjId> },
}

/// Every S3 topic's index, in the cluster metadata.
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
pub struct S3State {
    /// Partition logs by topic id. Each behind an Arc: a metadata copy shares them, and a
    /// commit copies only the partitions it changes.
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub logs: BTreeMap<Uuid, Vec<Arc<S3Log>>>,
    /// Committed objects and their live bytes.
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub objects: BTreeMap<ObjId, u64>,
    /// Objects no entry names any more, with when that happened (command time).
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub dead: BTreeMap<ObjId, i64>,
    #[serde(default, skip_serializing_if = "is_zero_i64")]
    pub swept: i64,
    /// Each node's last commit: the object and every batch's (error code, base offset).
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub acks: BTreeMap<i32, (ObjId, Vec<(i16, i64)>)>,
}

fn is_zero_i64(v: &i64) -> bool {
    *v == 0
}

pub type S3Reply = Result<(), (i16, String)>;

impl S3State {
    pub fn is_empty(&self) -> bool {
        *self == S3State::default()
    }

    /// A new S3 topic (or more partitions of one): empty logs up to `total`.
    pub fn grow(&mut self, topic: Uuid, total: usize) {
        self.logs.entry(topic).or_default().resize_with(total, Default::default);
    }

    /// A deleted topic: its entries no longer keep any object alive.
    pub fn drop_topic(&mut self, topic: Uuid) {
        for log in self.logs.remove(&topic).unwrap_or_default() {
            for e in &log.entries {
                self.release(e.obj, e.len, 0);
            }
        }
    }

    fn release(&mut self, obj: ObjId, bytes: u64, ts: i64) {
        if let Some(live) = self.objects.get_mut(&obj) {
            *live = live.saturating_sub(bytes);
            if *live == 0 {
                self.objects.remove(&obj);
                self.dead.insert(obj, ts);
            }
        }
    }

    fn log_mut(&mut self, topic: Uuid, partition: i32) -> Result<&mut S3Log, (i16, String)> {
        self.logs
            .get_mut(&topic)
            .and_then(|v| v.get_mut(usize::try_from(partition).ok()?))
            .map(Arc::make_mut)
            .ok_or_else(|| (UNKNOWN_TOPIC_OR_PARTITION, format!("no S3 partition {topic}-{partition}")))
    }

    pub fn log(&self, topic: Uuid, partition: i32) -> Option<Arc<S3Log>> {
        self.logs.get(&topic)?.get(usize::try_from(partition).ok()?).cloned()
    }

    fn too_old(&self, obj: ObjId) -> S3Reply {
        match obj.0 < self.swept {
            true => Err((KAFKA_STORAGE_ERROR, format!("object {obj} is older than the orphan sweep ({})", self.swept))),
            false => Ok(()),
        }
    }

    pub fn apply(&mut self, op: &S3Op) -> S3Reply {
        match op {
            S3Op::Commit { node, obj, ts, appends } => {
                // A retried proposal of a commit already applied (`Cluster::propose` retries).
                if self.objects.contains_key(obj)
                    || self.dead.contains_key(obj)
                    || self.acks.get(node).is_some_and(|a| a.0 == *obj)
                {
                    return Ok(());
                }
                self.too_old(*obj)?;
                let mut results = vec![];
                let mut live = 0;
                for a in appends {
                    let log = match self.log_mut(a.topic, a.partition) {
                        Ok(log) => log,
                        Err((code, _)) => {
                            results.extend(a.batches.iter().map(|_| (code, -1)));
                            continue;
                        }
                    };
                    log.producers.retain(|_, p| p.ts > ts - PRODUCER_EXPIRY_MS);
                    let mut pos = a.pos;
                    for &(len, seq, count) in &a.batches {
                        let (code, base, new) =
                            log.append(*obj, (pos, len, count), (a.pid, a.epoch, seq), a.max_ts, *ts);
                        if new {
                            live += len;
                        }
                        results.push((code, base));
                        pos += len;
                    }
                }
                // Duplicates are acked but add no bytes; an object with none is dead now.
                match live {
                    0 => drop(self.dead.insert(*obj, *ts)),
                    n => drop(self.objects.insert(*obj, n)),
                }
                self.acks.insert(*node, (*obj, results));
                Ok(())
            }
            S3Op::Merge { topic, partition, obj, foot, replaced, ts } => {
                self.too_old(*obj)?;
                if replaced.len() < 2 || self.objects.contains_key(obj) || self.dead.contains_key(obj) {
                    return Err((INVALID_REQUEST, format!("bad merge into {obj}")));
                }
                let log = self.log_mut(*topic, *partition)?;
                let at = log.entries.iter().position(|e| *e == replaced[0]);
                let Some(at) = at.filter(|&i| log.entries.get(i..i + replaced.len()) == Some(&replaced[..])) else {
                    return Err((INVALID_REQUEST, format!("{topic}-{partition}: the merged entries changed")));
                };
                let len: u64 = replaced.iter().map(|e| e.len).sum();
                let merged = Entry {
                    obj: *obj,
                    pos: 0,
                    len,
                    base: replaced[0].base,
                    last: replaced[replaced.len() - 1].last,
                    max_ts: replaced.iter().map(|e| e.max_ts).max().unwrap_or(-1),
                    foot: *foot,
                };
                log.entries.splice(at..at + replaced.len(), [merged]);
                self.objects.insert(*obj, len);
                for e in replaced {
                    self.release(e.obj, e.len, *ts);
                }
                Ok(())
            }
            S3Op::Trim { topic, partition, start, ts } => {
                let log = self.log_mut(*topic, *partition)?;
                if *start > log.next {
                    return Err((OFFSET_OUT_OF_RANGE, format!("{start} is past the log end {}", log.next)));
                }
                log.start = log.start.max(*start);
                let n = log.entries.iter().take_while(|e| e.last < log.start).count();
                let gone: Vec<Entry> = log.entries.drain(..n).collect();
                for e in gone {
                    self.release(e.obj, e.len, *ts);
                }
                Ok(())
            }
            S3Op::Sweep { before } => {
                self.swept = self.swept.max(*before);
                Ok(())
            }
            S3Op::Forget { objs } => {
                for o in objs {
                    self.dead.remove(o);
                }
                Ok(())
            }
        }
    }
}

/// Wraps like Kafka's DefaultRecordBatch.incrementSequence.
fn seq_add(seq: i32, delta: i32) -> i32 {
    ((seq as i64 + delta as i64) % (i32::MAX as i64 + 1)) as i32
}

impl S3Log {
    /// Assigns offsets to one batch of `count` records at `pos..pos + len` of `obj`, after the
    /// idempotence checks (ProducerAppendInfo.checkSequence, as `Log::check_seq`): (0, base
    /// offset, true), a duplicate's original base offset (0, base offset, false), or (error, -1,
    /// false).
    fn append(
        &mut self,
        obj: ObjId,
        (pos, len, count): (u64, u64, i32),
        (pid, epoch, seq): (i64, i16, i32),
        max_ts: i64,
        ts: i64,
    ) -> (i16, i64, bool) {
        let last_seq = seq_add(seq, count - 1);
        if pid >= 0 {
            match self.producers.get(&pid) {
                // A producer with no state may start anywhere, except on an empty log (KAFKA-15591).
                None if seq != 0 && self.next == 0 => return (OUT_OF_ORDER_SEQUENCE_NUMBER, -1, false),
                None => {}
                Some(p) if epoch < p.epoch => return (INVALID_PRODUCER_EPOCH, -1, false),
                Some(p) if epoch > p.epoch => {
                    if seq != 0 {
                        return (OUT_OF_ORDER_SEQUENCE_NUMBER, -1, false);
                    }
                }
                Some(p) => {
                    if let Some(&(_, _, off)) = p.recent.iter().find(|r| r.0 == seq && r.1 == last_seq) {
                        return (0, off, false);
                    }
                    let next = seq_add(p.recent.back().map_or(-1, |r| r.1), 1);
                    // Ahead: the batches before it are most likely still on their way through
                    // another broker (the producer moved after a membership change). A retriable
                    // error makes the producer refresh its metadata and resend in order, where
                    // Kafka's single leader would call this a gap (OUT_OF_ORDER_SEQUENCE_NUMBER).
                    if seq > next {
                        return (NOT_LEADER_OR_FOLLOWER, -1, false);
                    }
                    if seq != next {
                        return (OUT_OF_ORDER_SEQUENCE_NUMBER, -1, false);
                    }
                }
            }
        }
        let (base, last) = (self.next, self.next + count as i64 - 1);
        self.next = last + 1;
        match self.entries.last_mut() {
            Some(e) if e.obj == obj && e.foot == 0 && e.pos + e.len == pos && e.last + 1 == base => {
                e.len += len;
                e.last = last;
                e.max_ts = e.max_ts.max(max_ts);
            }
            _ => self.entries.push(Entry { obj, pos, len, base, last, max_ts, foot: 0 }),
        }
        if pid >= 0 {
            let p = self.producers.entry(pid).or_default();
            if p.epoch != epoch {
                p.recent.clear();
            }
            p.epoch = epoch;
            p.ts = ts;
            p.recent.push_back((seq, last_seq, base));
            if p.recent.len() > RECENT {
                p.recent.pop_front();
            }
        }
        (0, base, true)
    }

    /// The entry holding `offset`, if any.
    pub fn find(&self, offset: i64) -> Option<&Entry> {
        let i = self.entries.partition_point(|e| e.last < offset);
        self.entries.get(i).filter(|e| e.base <= offset)
    }

    /// Bytes in the partition's entries.
    pub fn size(&self) -> u64 {
        self.entries.iter().map(|e| e.len).sum()
    }
}

// ---------------------------------------------------------------------------
// The broker side: the writer (produce), reads (Fetch, ListOffsets).

/// Produce waits at most this long to share an object (KIP-1163 buffers up to 250 ms).
const LINGER: Duration = Duration::from_millis(250);
/// An object goes up as soon as this much waits (KIP-1163: 4 MiB).
const OBJECT_BYTES: usize = 8 << 20;
/// Bytes waiting beyond which produce is refused (retriable) until uploads catch up.
const QUEUE_BYTES: usize = 64 << 20;
/// Object bytes kept in memory for reads.
// ponytail: FIFO by bytes, one budget for objects and ranges, no single-flight; an LRU and
// request coalescing if hit rates or GET counts matter
const CACHE_BYTES: usize = 256 << 20;
/// How much of a merged object one ranged GET reads.
const READ_CHUNK: usize = 1 << 20;
/// How long a commit's outcome may take to be applied here after its proposal succeeded.
const ACK_WAIT: Duration = Duration::from_secs(15);
const REQUEST_TIMED_OUT: i16 = 7;

/// The object's key under the store's prefix.
fn key(obj: ObjId) -> String {
    format!("_s3/{obj}")
}

/// What a produced batch's answer arrives on: (base offset, log start) or an error code.
pub type Pending = tokio::sync::oneshot::Receiver<Result<(i64, i64), i16>>;

/// A produced batch waiting for the next object; answered with (base offset, log start).
struct Waiting {
    topic: Uuid,
    partition: i32,
    batch: Vec<u8>,
    tx: tokio::sync::oneshot::Sender<Result<(i64, i64), i16>>,
}

#[derive(Default)]
struct Queue {
    batches: Vec<Waiting>,
    bytes: usize,
    since: Option<tokio::time::Instant>,
}

/// Object store requests made for S3 topics, for /metrics and tests.
#[derive(Default)]
pub struct Counters {
    pub puts: AtomicU64,
    pub put_bytes: AtomicU64,
    pub gets: AtomicU64,
    pub get_bytes: AtomicU64,
    pub deletes: AtomicU64,
}

/// This broker's S3 topic machinery: the batches waiting for an object, the read cache.
pub struct S3 {
    remote: Arc<Remote>,
    queue: Mutex<Queue>,
    wake: Notify,
    cache: Mutex<(VecDeque<((ObjId, u64, u64), Bytes)>, usize)>,
    pub counters: Counters,
}

/// Starts the S3 topic tasks on a cluster broker with an object store.
pub fn spawn(b: Arc<Broker>) {
    let (Some(c), Some(remote)) = (b.cluster.clone(), b.store.remote.clone()) else { return };
    let s3 = Arc::new(S3 {
        remote,
        queue: Mutex::default(),
        wake: Notify::new(),
        cache: Mutex::default(),
        counters: Counters::default(),
    });
    if b.store.s3.set(s3.clone()).is_err() {
        return;
    }
    tokio::spawn(write_loop(b.clone(), s3.clone()));
    tokio::spawn(upkeep_loop(b.clone(), s3.clone()));
    // A commit makes offsets readable: wake the fetches waiting on S3 partitions.
    let b2 = b.clone();
    tokio::spawn(async move {
        let mut rx = c.s3_changed();
        while rx.changed().await.is_ok() {
            for part in b2.store.s3_parts() {
                b2.store.wake(&part);
            }
        }
    });
}

impl Store {
    pub fn is_s3_topic(&self, name: &str) -> bool {
        self.get(name).is_some_and(|t| s3_topic(&t.configs))
    }

    fn s3_parts(&self) -> Vec<Arc<Partition>> {
        let topics = self.topics.read().unwrap();
        topics.values().filter(|t| s3_topic(&t.configs)).flat_map(|t| t.parts.iter().cloned()).collect()
    }
}

/// Groups batches into objects: one when the first has waited `LINGER`, or sooner once
/// `OBJECT_BYTES` wait. One upload and commit at a time, so a producer's batches are committed
/// in the order they arrived here.
// ponytail: one object in flight per broker; pipeline uploads (commits stay in order) if
// throughput per broker matters
async fn write_loop(b: Arc<Broker>, s3: Arc<S3>) {
    loop {
        let since = s3.queue.lock().unwrap().since;
        let Some(since) = since else {
            s3.wake.notified().await;
            continue;
        };
        if s3.queue.lock().unwrap().bytes < OBJECT_BYTES {
            let _ = tokio::time::timeout_at(since + LINGER, s3.wake.notified()).await;
            if tokio::time::Instant::now() < since + LINGER && s3.queue.lock().unwrap().bytes < OBJECT_BYTES {
                continue;
            }
        }
        let batches = std::mem::take(&mut *s3.queue.lock().unwrap()).batches;
        s3.flush(&b, batches).await;
    }
}

impl S3 {
    /// Queues one validated batch for the next object.
    pub(super) fn submit(&self, topic: Uuid, partition: i32, batch: Vec<u8>) -> Result<Pending, i16> {
        let mut q = self.queue.lock().unwrap();
        if q.bytes + batch.len() > QUEUE_BYTES {
            return Err(KAFKA_STORAGE_ERROR);
        }
        let (tx, rx) = tokio::sync::oneshot::channel();
        q.bytes += batch.len();
        q.since.get_or_insert_with(tokio::time::Instant::now);
        q.batches.push(Waiting { topic, partition, batch, tx });
        if q.batches.len() == 1 || q.bytes >= OBJECT_BYTES {
            self.wake.notify_one();
        }
        Ok(rx)
    }

    /// Uploads `batches` as one object, commits it, and answers each batch: only after the PUT
    /// and the commit, with the offsets the commit assigned.
    async fn flush(&self, b: &Broker, mut batches: Vec<Waiting>) {
        // By partition, each in arrival order (a stable sort).
        batches.sort_by_key(|w| (w.topic, w.partition));
        let mut data = Vec::with_capacity(batches.iter().map(|w| w.batch.len()).sum());
        let mut appends: Vec<Append> = vec![];
        // Per batch: the index of its outcome in the commit, and its offset in that run.
        let mut slots = Vec::with_capacity(batches.len());
        let mut outcomes = 0;
        for w in &batches {
            let h = Header::read(&w.batch);
            let (pos, len, count) = (data.len() as u64, w.batch.len() as u64, h.last_delta + 1);
            data.extend_from_slice(&w.batch);
            match appends.last_mut() {
                Some(a) if (a.topic, a.partition, a.pid, a.epoch) == (w.topic, w.partition, h.pid, h.epoch) => {
                    a.max_ts = a.max_ts.max(h.max_ts);
                    let last = a.batches.last_mut().expect("invariant: an append has a batch");
                    if h.pid < 0 {
                        // No sequence to check: plain batches back to back are one run.
                        slots.push((outcomes - 1, last.2 as i64));
                        (last.0, last.2) = (last.0 + len, last.2 + count);
                        continue;
                    }
                    a.batches.push((len, h.seq, count));
                }
                _ => appends.push(Append {
                    topic: w.topic,
                    partition: w.partition,
                    pos,
                    pid: h.pid,
                    epoch: h.epoch,
                    max_ts: h.max_ts,
                    batches: vec![(len, h.seq, count)],
                }),
            }
            slots.push((outcomes, 0));
            outcomes += 1;
        }
        let obj = ObjId(now_ms(), Uuid::new_v4());
        let parts: Vec<(Uuid, i32)> = batches.iter().map(|w| (w.topic, w.partition)).collect();
        let results = match self.upload_and_commit(b, obj, Bytes::from(data), appends).await {
            Ok(outcome) => {
                let c = b.cluster.as_ref().expect("invariant: S3 topics run in a cluster");
                c.with_meta(|m| {
                    slots
                        .iter()
                        .zip(&parts)
                        .map(|(&(i, delta), &(topic, p))| match outcome[i] {
                            (0, base) => Ok((base + delta, m.s3.log(topic, p).map_or(-1, |l| l.start))),
                            (code, _) => Err(code),
                        })
                        .collect()
                })
            }
            Err(code) => vec![Err(code); batches.len()],
        };
        for (w, r) in batches.into_iter().zip(results) {
            let _ = w.tx.send(r);
        }
    }

    /// PUT, then the commit through the metadata, then its outcome per batch once applied here.
    async fn upload_and_commit(
        &self,
        b: &Broker,
        obj: ObjId,
        data: Bytes,
        appends: Vec<Append>,
    ) -> Result<Vec<(i16, i64)>, i16> {
        let c = b.cluster.as_ref().ok_or(KAFKA_STORAGE_ERROR)?;
        if let Err(e) = self.put(obj, data.clone()).await {
            tracing::warn!("S3 topics: upload of {obj} ({} bytes) failed: {e}", data.len());
            return Err(KAFKA_STORAGE_ERROR);
        }
        self.cache_put((obj, 0, u64::MAX), data);
        let op = S3Op::Commit { node: c.me, obj, ts: now_ms(), appends };
        if let Err((code, msg)) = c.propose(crate::cluster::Cmd::S3 { op }).await {
            tracing::warn!("S3 topics: commit of {obj} failed: {msg} ({code})");
            return Err(code);
        }
        let mut rx = c.s3_changed();
        let outcome = async {
            loop {
                let found = c.with_meta(|m| m.s3.acks.get(&c.me).filter(|a| a.0 == obj).map(|a| a.1.clone()));
                if let Some(found) = found {
                    return found;
                }
                if rx.changed().await.is_err() {
                    std::future::pending::<()>().await;
                }
            }
        };
        tokio::time::timeout(ACK_WAIT, outcome).await.map_err(|_| {
            tracing::warn!("S3 topics: the outcome of commit {obj} did not show up here in time");
            REQUEST_TIMED_OUT
        })
    }

    fn cache_get(&self, k: (ObjId, u64, u64)) -> Option<Bytes> {
        self.cache.lock().unwrap().0.iter().find(|(key, _)| *key == k).map(|(_, b)| b.clone())
    }

    fn cache_put(&self, k: (ObjId, u64, u64), data: Bytes) {
        let mut c = self.cache.lock().unwrap();
        c.1 += data.len();
        c.0.push_back((k, data));
        while c.1 > CACHE_BYTES
            && let Some((_, old)) = c.0.pop_front()
        {
            c.1 -= old.len();
        }
    }

    /// `range` of `obj` (all of it: `0..u64::MAX`), from the cache when `cache` or already there.
    async fn get(&self, obj: ObjId, range: Range<u64>, cache: bool) -> Result<Bytes, i16> {
        let k = (obj, range.start, range.end);
        if let Some(b) = self.cache_get(k) {
            return Ok(b);
        }
        if range.end != u64::MAX
            && let Some(all) = self.cache_get((obj, 0, u64::MAX))
            && range.end <= all.len() as u64
        {
            return Ok(all.slice(range.start as usize..range.end as usize));
        }
        let r = (range.end != u64::MAX).then_some(range);
        let got = self.remote.get(&key(obj), r).await;
        self.counters.gets.fetch_add(1, Relaxed);
        let got = got.map_err(|e| {
            tracing::error!("S3 topics: reading {obj}: {e}");
            KAFKA_STORAGE_ERROR
        })?;
        self.counters.get_bytes.fetch_add(got.len() as u64, Relaxed);
        if cache {
            self.cache_put(k, got.clone());
        }
        Ok(got)
    }

    /// Whole batches of `e` from the one holding `from`, appended to `out` with their base
    /// offsets written in, up to `limit` bytes in `out` (at least one batch if `at_least_one`).
    /// True once `limit` is reached.
    async fn read_entry(
        &self,
        e: &Entry,
        from: i64,
        (limit, at_least_one): (usize, bool),
        out: &mut Vec<u8>,
    ) -> Result<bool, i16> {
        if e.foot == 0 {
            let all = self.get(e.obj, 0..u64::MAX, true).await?;
            let buf = all.get(e.pos as usize..(e.pos + e.len) as usize).ok_or(KAFKA_STORAGE_ERROR)?;
            return Ok(walk(buf, e.base, from, (limit, at_least_one), out)?.0);
        }
        // A merged object: start at the sparse index entry at or before `from`, then ranged GETs.
        let foot = self.get(e.obj, e.len..e.len + e.foot as u64 * 16, true).await?;
        let (mut base, mut pos) = (e.base, 0u64);
        for pair in foot.as_chunks::<16>().0 {
            if i64_at(pair, 0) > from {
                break;
            }
            (base, pos) = (i64_at(pair, 0), i64_at(pair, 8) as u64);
        }
        while pos < e.len {
            let want = (limit.saturating_sub(out.len()).max(READ_CHUNK) as u64).min(e.len - pos);
            let mut buf = self.get(e.obj, pos..pos + want, false).await?;
            if buf.len() >= 12 && 12 + i32_at(&buf, 8).max(0) as usize > buf.len() {
                // One batch longer than the chunk.
                let len = 12 + i32_at(&buf, 8).max(0) as u64;
                buf = self.get(e.obj, pos..pos + len.min(e.len - pos), false).await?;
            }
            let (full, next, used) = walk(&buf, base, from, (limit, at_least_one), out)?;
            if full || used == 0 {
                return Ok(full);
            }
            (base, pos) = (next, pos + used as u64);
        }
        Ok(false)
    }

    /// Fetch from an S3 topic's partition (any broker serves it): (high watermark, last stable
    /// offset, records, no aborted transactions), log start.
    pub(super) async fn fetch(
        &self,
        log: &S3Log,
        offset: i64,
        (limit, at_least_one): (usize, bool),
    ) -> Result<(i64, i64, Bytes, Vec<(i64, i64)>), i16> {
        if offset < log.start || offset > log.next {
            return Err(OFFSET_OUT_OF_RANGE);
        }
        let mut out = vec![];
        let mut at = offset;
        while let Some(e) = log.find(at) {
            if self.read_entry(e, at, (limit, at_least_one && out.is_empty()), &mut out).await? || out.len() >= limit {
                break;
            }
            at = e.last + 1;
        }
        Ok((log.next, log.next, Bytes::from(out), vec![]))
    }

    /// ListOffsets: (timestamp, offset) for -1 latest, -2 earliest, -3 max timestamp, -4
    /// earliest local (the same as -2: nothing is local), -5 latest tiered (the last offset), or
    /// the first record at or after a timestamp; (-1, -1) when there is none.
    pub(super) async fn list_offset(&self, log: &S3Log, ts: i64) -> Result<(i64, i64), i16> {
        match ts {
            -1 => return Ok((-1, log.next)),
            -2 | -4 => return Ok((-1, log.start)),
            -5 => return Ok((-1, log.next - 1)),
            _ => {}
        }
        let target = match ts {
            -3 => match log.entries.iter().map(|e| e.max_ts).max() {
                Some(max) => max,
                None => return Ok((-1, -1)),
            },
            ts if ts >= 0 => ts,
            _ => return Ok((-1, -1)),
        };
        for e in log.entries.iter().filter(|e| e.max_ts >= target && e.last >= log.start) {
            // Limit: reads the whole entry (up to a merged object's size) to search it
            let mut out = vec![];
            self.read_entry(e, log.start.max(e.base), (usize::MAX, true), &mut out).await?;
            let mut at = 0;
            while at + HEADER <= out.len() {
                let len = 12 + i32_at(&out, at + 8).max(0) as usize;
                let batch = out.get(at..at + len).ok_or(KAFKA_STORAGE_ERROR)?;
                if i64_at(batch, 35) >= target {
                    let found = record_in(batch, |t, o| t >= target && o >= log.start).map_err(|err| {
                        tracing::error!("S3 topics: searching {} by time: {err}", e.obj);
                        KAFKA_STORAGE_ERROR
                    })?;
                    if let Some(found) = found {
                        return Ok(found);
                    }
                }
                at += len;
            }
        }
        Ok((-1, -1))
    }
}

// ---------------------------------------------------------------------------
// Upkeep: retention, merging small entries, deleting dead and orphaned objects.

/// How often upkeep runs on each broker.
// Limit: fixed; broker settings if someone needs them
const UPKEEP_EVERY: Duration = Duration::from_secs(10);
/// Entries are merged once their object is this old (tailing reads are served from the cache).
const MERGE_AFTER_MS: i64 = 30_000;
/// Entries smaller than this are merged with their neighbours...
const MERGE_SMALL: u64 = 16 << 20;
/// ...into objects of at most this size.
const MERGE_BYTES: u64 = 64 << 20;
/// A run of small entries is merged once it has this many, reaches `MERGE_SMALL`, or its first
/// object is this old: a quiet partition is not rewritten every pass.
const MERGE_RUN: usize = 8;
const MERGE_IDLE_MS: i64 = 600_000;
/// A dead object is deleted this long after it died, so reads that looked it up just before finish.
const DEAD_GRACE_MS: i64 = 120_000;
/// Objects not committed this long after they were named are orphans (a broker crashed between
/// its upload and its commit, or the commit failed).
const ORPHAN_AFTER_MS: i64 = 600_000;
const SWEEP_EVERY: Duration = Duration::from_secs(300);

/// Each broker looks after the partitions `Meta::s3_broker` gives it: retention and merging. The
/// controller deletes dead objects and sweeps orphans. Every change is a compare-and-set command,
/// so two brokers doing the same work (during a membership change) can't break the index.
async fn upkeep_loop(b: Arc<Broker>, s3: Arc<S3>) {
    let Some(c) = b.cluster.clone() else { return };
    let mut swept = tokio::time::Instant::now();
    loop {
        tokio::time::sleep(UPKEEP_EVERY).await;
        if !c.caught_up() {
            continue;
        }
        let mine: Vec<(Uuid, i32, LogConfig, Arc<S3Log>)> = c.with_meta(|m| {
            let mut v = vec![];
            for (name, t) in m.topics.iter().filter(|(_, t)| s3_topic(&t.configs)) {
                let cfg = LogConfig::new(&t.configs);
                for p in 0..t.parts.len() as i32 {
                    if m.s3_broker(name, p, None) == c.me
                        && let Some(log) = m.s3.log(t.id, p)
                    {
                        v.push((t.id, p, cfg.clone(), log));
                    }
                }
            }
            v
        });
        for (topic, p, cfg, log) in mine {
            let now = now_ms();
            if let Some(start) = trim_to(&log, &cfg, now) {
                let op = S3Op::Trim { topic, partition: p, start, ts: now };
                if let Err((code, msg)) = c.propose(crate::cluster::Cmd::S3 { op }).await {
                    tracing::warn!("S3 topics: retention of {topic}-{p}: {msg} ({code})");
                }
            }
            if let Some(run) = merge_run(&log, now)
                && let Err(e) = s3.merge(&c, (topic, p), run.to_vec()).await
            {
                tracing::warn!("S3 topics: merging {topic}-{p}: {e}");
            }
        }
        if c.controller() == Some(c.me) {
            if let Err(e) = s3.delete_dead(&c).await {
                tracing::warn!("S3 topics: deleting dead objects: {e}");
            }
            if swept.elapsed() >= SWEEP_EVERY {
                swept = tokio::time::Instant::now();
                if let Err(e) = s3.sweep(&c).await {
                    tracing::warn!("S3 topics: orphan sweep: {e}");
                }
            }
        }
    }
}

/// The log start retention moves `log` to, whole entries at a time (as Kafka deletes whole
/// segments): past retention.ms by their max timestamp, or while the rest stays at or above
/// retention.bytes. None: nothing to drop.
fn trim_to(log: &S3Log, cfg: &LogConfig, now: i64) -> Option<i64> {
    if !cfg.delete {
        return None;
    }
    let (mut start, mut size) = (log.start, log.size());
    for e in &log.entries {
        let old = cfg.retention_ms >= 0 && e.max_ts < now - cfg.retention_ms;
        let big = cfg.retention_bytes >= 0 && size - e.len >= cfg.retention_bytes as u64;
        if !(old || big) {
            break;
        }
        size -= e.len;
        start = start.max(e.last + 1);
    }
    (start > log.start).then_some(start)
}

/// The first run of consecutive small entries old enough to merge, if it is worth merging.
fn merge_run(log: &S3Log, now: i64) -> Option<&[Entry]> {
    let small = |e: &Entry| e.obj.0 < now - MERGE_AFTER_MS && e.len < MERGE_SMALL && e.last >= log.start;
    let i = log.entries.iter().position(small)?;
    let (mut j, mut total) = (i, 0);
    while j < log.entries.len() && small(&log.entries[j]) && total + log.entries[j].len <= MERGE_BYTES {
        total += log.entries[j].len;
        j += 1;
    }
    let run = &log.entries[i..j];
    let due = run.len() >= MERGE_RUN || total >= MERGE_SMALL || run[0].obj.0 < now - MERGE_IDLE_MS;
    (run.len() >= 2 && due).then_some(run)
}

impl S3 {
    /// Copies `run` into one new object, back to back, followed by a sparse index of (offset,
    /// position) pairs (one per old entry, and the old ones' own), then swaps it in.
    // ponytail: builds the object in memory (up to MERGE_BYTES); stream it if memory is tight
    async fn merge(&self, c: &crate::cluster::Cluster, (topic, p): (Uuid, i32), run: Vec<Entry>) -> io::Result<()> {
        let (data, foot) = self.merged(&run).await?;
        let obj = ObjId(now_ms(), Uuid::new_v4());
        self.put(obj, data.into()).await?;
        // On failure the new object is an orphan: the sweep deletes it (the commit may yet apply).
        let op = S3Op::Merge { topic, partition: p, obj, foot, replaced: run, ts: now_ms() };
        c.propose(crate::cluster::Cmd::S3 { op })
            .await
            .map_err(|(code, msg)| io::Error::other(format!("{msg} ({code})")))
    }

    async fn put(&self, obj: ObjId, data: Bytes) -> io::Result<()> {
        let size = data.len() as u64;
        self.counters.puts.fetch_add(1, Relaxed);
        self.remote.store.put(&self.remote.path(&key(obj)), data.into()).await.map_err(remote::store_err)?;
        self.counters.put_bytes.fetch_add(size, Relaxed);
        Ok(())
    }

    /// The bytes of a merged object for `run`, and its count of (offset, position) pairs.
    async fn merged(&self, run: &[Entry]) -> io::Result<(Vec<u8>, u32)> {
        let fail = |code: i16| io::Error::other(format!("read failed ({code})"));
        let mut data = Vec::with_capacity(run.iter().map(|e| e.len as usize).sum());
        let mut foot = vec![];
        for e in run {
            let at = data.len() as u64;
            data.extend_from_slice(&self.get(e.obj, e.pos..e.pos + e.len, false).await.map_err(fail)?);
            if e.foot == 0 {
                foot.push((e.base, at));
            } else {
                let old = self.get(e.obj, e.len..e.len + e.foot as u64 * 16, false).await.map_err(fail)?;
                foot.extend(old.as_chunks::<16>().0.iter().map(|f| (i64_at(f, 0), at + i64_at(f, 8) as u64)));
            }
        }
        for (off, pos) in &foot {
            data.extend(off.to_be_bytes());
            data.extend(pos.to_be_bytes());
        }
        Ok((data, foot.len() as u32))
    }

    async fn delete(&self, obj: ObjId) -> io::Result<()> {
        self.counters.deletes.fetch_add(1, Relaxed);
        match self.remote.store.delete(&self.remote.path(&key(obj))).await {
            Ok(()) | Err(object_store::Error::NotFound { .. }) => Ok(()),
            Err(e) => Err(remote::store_err(e)),
        }
    }

    /// Deletes objects dead for `DEAD_GRACE_MS`, then forgets them.
    async fn delete_dead(&self, c: &crate::cluster::Cluster) -> io::Result<()> {
        let until = now_ms() - DEAD_GRACE_MS;
        let dead: Vec<ObjId> =
            c.with_meta(|m| m.s3.dead.iter().filter(|d| *d.1 < until).map(|d| *d.0).take(1000).collect());
        if dead.is_empty() {
            return Ok(());
        }
        let mut gone = vec![];
        for obj in dead {
            match self.delete(obj).await {
                Ok(()) => gone.push(obj),
                Err(e) => tracing::warn!("S3 topics: deleting {obj}: {e}"),
            }
        }
        let n = gone.len();
        let op = S3Op::Forget { objs: gone };
        c.propose(crate::cluster::Cmd::S3 { op })
            .await
            .map_err(|(code, msg)| io::Error::other(format!("{msg} ({code})")))?;
        tracing::info!("S3 topics: deleted {n} objects no longer used");
        Ok(())
    }

    /// Orphans: objects named before `ORPHAN_AFTER_MS` ago that no commit named. The sweep
    /// is recorded first, so no commit of such an object can apply after this looks (KIP-1164's
    /// orphan file scan, made safe by the metadata instead of a grace period alone).
    async fn sweep(&self, c: &crate::cluster::Cluster) -> io::Result<()> {
        use futures_util::StreamExt;
        let before = now_ms() - ORPHAN_AFTER_MS;
        let op = S3Op::Sweep { before };
        c.propose(crate::cluster::Cmd::S3 { op })
            .await
            .map_err(|(code, msg)| io::Error::other(format!("{msg} ({code})")))?;
        let mut list = self.remote.store.list(Some(&self.remote.path("_s3")));
        let mut orphans = vec![];
        while let Some(meta) = list.next().await {
            let meta = meta.map_err(remote::store_err)?;
            let Some(obj) = meta.location.filename().and_then(|f| f.parse::<ObjId>().ok()) else { continue };
            if obj.0 < before && !c.with_meta(|m| m.s3.objects.contains_key(&obj) || m.s3.dead.contains_key(&obj)) {
                orphans.push(obj);
            }
        }
        for obj in &orphans {
            self.delete(*obj).await?;
        }
        if !orphans.is_empty() {
            tracing::info!("S3 topics: deleted {} orphaned objects", orphans.len());
        }
        Ok(())
    }
}

impl Store {
    /// DeleteRecords on an S3 topic: the log start moves up to `offset` (-1: the end). None when
    /// the topic is not an S3 topic.
    pub async fn delete_s3_records(&self, b: &Broker, topic: &str, p: i32, offset: i64) -> Option<(i64, i16)> {
        let id = self.get(topic).filter(|t| s3_topic(&t.configs))?.info.id;
        let Some(c) = &b.cluster else { return Some((-1, UNKNOWN_TOPIC_OR_PARTITION)) };
        let Some(log) = c.with_meta(|m| m.s3.log(id, p)) else { return Some((-1, UNKNOWN_TOPIC_OR_PARTITION)) };
        let start = if offset == -1 { log.next } else { offset };
        if start < 0 || start > log.next {
            return Some((-1, OFFSET_OUT_OF_RANGE));
        }
        let op = S3Op::Trim { topic: id, partition: p, start, ts: now_ms() };
        Some(match c.propose(crate::cluster::Cmd::S3 { op }).await {
            Ok(()) => (start.max(log.start), 0),
            Err((code, _)) => (-1, code),
        })
    }
}

/// Walks the whole batches of `buf`, the first at offset `base`: copies those ending at or after
/// `from` to `out` with their base offsets written in (the bytes in the object carry what the
/// producer sent), while `out` stays within `limit` (or holds no batch yet and `at_least_one`).
/// Returns whether `limit` stopped it, the offset after the last batch walked and the bytes
/// walked (whole batches; a partial one at the end is left).
fn walk(
    buf: &[u8],
    mut base: i64,
    from: i64,
    (limit, at_least_one): (usize, bool),
    out: &mut Vec<u8>,
) -> Result<(bool, i64, usize), i16> {
    let mut at = 0;
    while at + 12 <= buf.len() {
        let len = 12 + i32_at(buf, at + 8).max(0) as usize;
        if len < HEADER {
            return Err(CORRUPT_MESSAGE);
        }
        if at + len > buf.len() {
            break;
        }
        let count = i32_at(buf, at + 23) as i64 + 1;
        if base + count > from {
            if out.len() + len > limit && !(at_least_one && out.is_empty()) {
                return Ok((true, base, at));
            }
            let s = out.len();
            out.extend_from_slice(&buf[at..at + len]);
            out[s..s + 8].copy_from_slice(&base.to_be_bytes());
        }
        base += count;
        at += len;
    }
    Ok((false, base, at))
}

#[cfg(test)]
mod tests;
