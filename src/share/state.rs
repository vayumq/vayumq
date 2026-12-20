// SPDX-License-Identifier: AGPL-3.0-only
// Copyright (c) 2026 Cubiconix Technologies Private Limited

//! Durable share-group state: the share coordinator's records and their in-memory view
//! (Kafka's share-coordinator/ShareCoordinatorShard.java over `__share_group_state`, and the
//! share-group records of GroupMetadataManager over `__consumer_offsets`).
//!
//! VayuMQ keeps these records in the same log as committed offsets (`group/offsets.rs`:
//! `consumer_offsets.log` on a single node, the group's partition of `__consumer_offsets`
//! replicated with acks=all in a cluster), as record type 10, so the group coordinator is also
//! the share coordinator and one load after a failover brings back groups, offsets and share
//! state together.
//!
//! Records (payload after the type byte 10):
//!   `0 | group | epoch i32 | n u32 | n x (key | value)`       a share group: epoch and group configs
//!   `1 | group | topic_id [16] | partition i32 | snapshot`   a share partition's state (last wins)
//!   `2 | group | topic_id [16]`                              drop a topic's state (DeleteShareGroupOffsets)
//!   snapshot = `state_epoch i32 | leader_epoch i32 | start i64 | n u32 | n x (first i64 | last i64 | state u8 | count u16)`
//! Strings are `u16 len | utf8`. A snapshot is Kafka's ShareSnapshotValue: the share-partition
//! start offset (SPSO, -1 = not resolved yet, `share.auto.offset.reset` applies) and the state of
//! every offset from there to the end of the in-flight window, as runs of equal (state, count).
//! Kafka also writes ShareUpdate deltas between snapshots; a full snapshot per write is simpler
//! and bounded by `share.partition.max.record.locks`.

use std::collections::{BTreeMap, HashMap};

use serde::{Deserialize, Serialize};
use uuid::Uuid;

/// Record states as persisted (Kafka's RecordState ids; ACQUIRED is never persisted as such).
pub const AVAILABLE: u8 = 0;
pub const ACKNOWLEDGED: u8 = 2;
pub const ARCHIVED: u8 = 4;

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Batch {
    pub first: i64,
    pub last: i64,
    pub state: u8,
    pub count: u16,
}

// Limit: one full snapshot per write, up to share.partition.max.record.locks offsets as runs; Kafka-style
// deltas (ShareUpdate records) if write volume matters
#[derive(Clone, Debug, PartialEq, Eq, Default, Serialize, Deserialize)]
pub struct Snapshot {
    /// The group epoch when the state was initialized or its offsets altered; a partition leader
    /// holding an older one is fenced (FENCED_STATE_EPOCH) and reloads.
    pub state_epoch: i32,
    /// The partition leader epoch of the last reader/writer; older leaders are fenced.
    pub leader_epoch: i32,
    /// SPSO; -1 = initialized but not resolved yet.
    pub start: i64,
    pub batches: Vec<Batch>,
}

/// A share group as persisted: its epoch and its group-level configs (kafka-configs.sh
/// --entity-type groups). Members are not persisted (they rejoin after a coordinator move).
#[derive(Clone, Debug, PartialEq, Eq, Default)]
pub struct GroupRec {
    pub epoch: i32,
    pub configs: BTreeMap<String, String>,
}

#[derive(Clone, Debug, PartialEq)]
pub enum Rec {
    Group(String, GroupRec),
    State(String, Uuid, i32, Snapshot),
    DeleteTopic(String, Uuid),
}

/// The coordinator's view of every share group and share partition (replayed from the log).
#[derive(Default)]
pub struct Store {
    pub groups: HashMap<String, GroupRec>,
    pub parts: HashMap<(String, Uuid, i32), Snapshot>,
}

impl Rec {
    /// The share group a record belongs to (its coordinator partition follows from it).
    pub fn group(&self) -> &str {
        match self {
            Rec::Group(g, _) | Rec::State(g, ..) | Rec::DeleteTopic(g, _) => g,
        }
    }
}

impl Store {
    pub fn apply(&mut self, rec: Rec) {
        match rec {
            Rec::Group(g, r) => {
                self.groups.insert(g, r);
            }
            Rec::State(g, t, p, s) => {
                self.parts.insert((g, t, p), s);
            }
            Rec::DeleteTopic(g, t) => self.parts.retain(|(group, topic, _), _| !(*group == g && *topic == t)),
        }
    }

    /// The group was deleted (offsets record type 1).
    pub fn delete_group(&mut self, group: &str) {
        self.groups.remove(group);
        self.parts.retain(|(g, _, _), _| g != group);
    }

    pub fn len(&self) -> usize {
        self.groups.len() + self.parts.len()
    }

    /// The live records, for compaction.
    pub fn records(&self) -> Vec<Rec> {
        let groups = self.groups.iter().map(|(g, r)| Rec::Group(g.clone(), r.clone()));
        groups.chain(self.parts.iter().map(|((g, t, p), s)| Rec::State(g.clone(), *t, *p, s.clone()))).collect()
    }

    /// Every share partition of the group: (topic id, partition, snapshot).
    pub fn partitions(&self, group: &str) -> Vec<(Uuid, i32, Snapshot)> {
        let mut out: Vec<_> =
            self.parts.iter().filter(|((g, _, _), _)| g == group).map(|((_, t, p), s)| (*t, *p, s.clone())).collect();
        out.sort_by_key(|(t, p, _)| (*t, *p));
        out
    }
}

fn put_str(b: &mut Vec<u8>, s: &str) {
    b.extend_from_slice(&(s.len() as u16).to_be_bytes());
    b.extend_from_slice(s.as_bytes());
}

impl Rec {
    /// The longest string a record can hold, as in offsets.rs.
    pub fn too_long(&self) -> bool {
        let long = |s: &str| s.len() > u16::MAX as usize;
        match self {
            Rec::Group(g, r) => long(g) || r.configs.iter().any(|(k, v)| long(k) || long(v)),
            Rec::State(g, ..) | Rec::DeleteTopic(g, _) => long(g),
        }
    }

    pub fn encode(&self, b: &mut Vec<u8>) {
        match self {
            Rec::Group(g, r) => {
                b.push(0);
                put_str(b, g);
                b.extend_from_slice(&r.epoch.to_be_bytes());
                b.extend_from_slice(&(r.configs.len() as u32).to_be_bytes());
                for (k, v) in &r.configs {
                    put_str(b, k);
                    put_str(b, v);
                }
            }
            Rec::State(g, t, p, s) => {
                b.push(1);
                put_str(b, g);
                b.extend_from_slice(t.as_bytes());
                b.extend_from_slice(&p.to_be_bytes());
                b.extend_from_slice(&s.state_epoch.to_be_bytes());
                b.extend_from_slice(&s.leader_epoch.to_be_bytes());
                b.extend_from_slice(&s.start.to_be_bytes());
                b.extend_from_slice(&(s.batches.len() as u32).to_be_bytes());
                for x in &s.batches {
                    b.extend_from_slice(&x.first.to_be_bytes());
                    b.extend_from_slice(&x.last.to_be_bytes());
                    b.push(x.state);
                    b.extend_from_slice(&x.count.to_be_bytes());
                }
            }
            Rec::DeleteTopic(g, t) => {
                b.push(2);
                put_str(b, g);
                b.extend_from_slice(t.as_bytes());
            }
        }
    }

    /// None if malformed (replay stops there, like any corrupt record).
    pub fn decode(p: &[u8]) -> Option<Rec> {
        let mut r = Reader(p);
        let rec = match r.take(1)?[0] {
            0 => {
                let (g, epoch, n) = (r.str()?, r.i32()?, r.i32()? as u32);
                let mut configs = BTreeMap::new();
                for _ in 0..n {
                    configs.insert(r.str()?, r.str()?);
                }
                Rec::Group(g, GroupRec { epoch, configs })
            }
            1 => {
                let (g, t, p) = (r.str()?, r.uuid()?, r.i32()?);
                let (state_epoch, leader_epoch, start, n) = (r.i32()?, r.i32()?, r.i64()?, r.i32()? as u32);
                let mut batches = Vec::with_capacity(n.min(4096) as usize);
                for _ in 0..n {
                    let (first, last, state) = (r.i64()?, r.i64()?, r.take(1)?[0]);
                    let count = u16::from_be_bytes(r.take(2)?.try_into().ok()?);
                    batches.push(Batch { first, last, state, count });
                }
                Rec::State(g, t, p, Snapshot { state_epoch, leader_epoch, start, batches })
            }
            2 => Rec::DeleteTopic(r.str()?, r.uuid()?),
            _ => return None,
        };
        r.0.is_empty().then_some(rec)
    }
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
    fn uuid(&mut self) -> Option<Uuid> {
        Some(Uuid::from_bytes(self.take(16)?.try_into().ok()?))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn records_round_trip() {
        let t = Uuid::new_v4();
        let snap = Snapshot {
            state_epoch: 3,
            leader_epoch: 7,
            start: 42,
            batches: vec![
                Batch { first: 42, last: 49, state: ACKNOWLEDGED, count: 1 },
                Batch { first: 50, last: 50, state: AVAILABLE, count: 4 },
            ],
        };
        let configs = [("share.auto.offset.reset".to_string(), "earliest".to_string())].into();
        for rec in [
            Rec::Group("g".into(), GroupRec { epoch: 5, configs }),
            Rec::State("g".into(), t, 2, snap),
            Rec::DeleteTopic("g".into(), t),
        ] {
            let mut b = vec![];
            rec.encode(&mut b);
            assert_eq!(Rec::decode(&b), Some(rec.clone()));
            assert_eq!(Rec::decode(&b[..b.len() - 1]), None, "truncated");
            b.push(0);
            assert_eq!(Rec::decode(&b), None, "trailing bytes");
        }
    }

    #[test]
    fn store_replay() {
        let (t1, t2) = (Uuid::new_v4(), Uuid::new_v4());
        let s = |start| Snapshot { start, ..Default::default() };
        let mut st = Store::default();
        st.apply(Rec::Group("g".into(), GroupRec { epoch: 1, ..Default::default() }));
        st.apply(Rec::State("g".into(), t1, 0, s(1)));
        st.apply(Rec::State("g".into(), t1, 0, s(9))); // last wins
        st.apply(Rec::State("g".into(), t2, 0, s(2)));
        st.apply(Rec::State("h".into(), t1, 0, s(3)));
        st.apply(Rec::DeleteTopic("g".into(), t2));
        assert_eq!(st.partitions("g"), vec![(t1, 0, s(9))]);
        assert_eq!(st.len(), 3);
        st.delete_group("g");
        assert!(st.partitions("g").is_empty() && !st.groups.contains_key("g"));
        assert_eq!(st.records(), vec![Rec::State("h".into(), t1, 0, s(3))]);
    }
}
