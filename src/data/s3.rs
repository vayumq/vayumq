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
use std::str::FromStr;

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
                    let last = p.recent.back().map_or(-1, |r| r.1);
                    if seq != seq_add(last, 1) {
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

#[cfg(test)]
mod tests;
