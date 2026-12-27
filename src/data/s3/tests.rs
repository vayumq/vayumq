// SPDX-License-Identifier: AGPL-3.0-only
// Copyright (c) 2026 Cubiconix Technologies Private Limited

use super::*;

fn obj(ms: i64) -> ObjId {
    ObjId(ms, Uuid::from_u128(ms as u128))
}

fn state(parts: usize) -> (S3State, Uuid) {
    let mut s = S3State::default();
    let t = Uuid::from_u128(7);
    s.grow(t, parts);
    (s, t)
}

fn commit(s: &mut S3State, node: i32, o: ObjId, appends: Vec<Append>) -> Vec<(i16, i64)> {
    s.apply(&S3Op::Commit { node, obj: o, ts: o.0, appends }).unwrap();
    s.acks[&node].1.clone()
}

fn plain(t: Uuid, p: i32, pos: u64, batches: &[(u64, i32)]) -> Append {
    let batches = batches.iter().map(|&(len, count)| (len, -1, count)).collect();
    Append { topic: t, partition: p, pos, pid: -1, epoch: -1, max_ts: 5, batches }
}

fn idem(t: Uuid, pos: u64, pid: i64, epoch: i16, batches: &[(u64, i32, i32)]) -> Append {
    Append { topic: t, partition: 0, pos, pid, epoch, max_ts: 5, batches: batches.to_vec() }
}

#[test]
fn obj_id_round_trips_as_a_map_key() {
    let mut s = S3State::default();
    s.objects.insert(obj(42), 10);
    let json = serde_json::to_string(&s).unwrap();
    assert!(json.contains("0000000000042-"), "{json}");
    assert_eq!(serde_json::from_str::<S3State>(&json).unwrap(), s);
    assert!(S3State::default().is_empty());
}

#[test]
fn commit_assigns_offsets_in_order_and_merges_adjacent_batches() {
    let (mut s, t) = state(2);
    let r = commit(&mut s, 1, obj(10), vec![plain(t, 0, 0, &[(100, 3), (50, 2)]), plain(t, 1, 150, &[(70, 4)])]);
    assert_eq!(r, vec![(0, 0), (0, 3), (0, 0)]);
    let r = commit(&mut s, 2, obj(11), vec![plain(t, 0, 0, &[(10, 1)])]);
    assert_eq!(r, vec![(0, 5)]);
    let p0 = s.log(t, 0).unwrap();
    assert_eq!(p0.next, 6);
    // Two batches back to back in one object are one entry.
    assert_eq!(p0.entries.len(), 2);
    assert_eq!((p0.entries[0].pos, p0.entries[0].len, p0.entries[0].base, p0.entries[0].last), (0, 150, 0, 4));
    assert_eq!(p0.find(4).unwrap().obj, obj(10));
    assert_eq!(p0.find(5).unwrap().obj, obj(11));
    assert!(p0.find(6).is_none());
    assert_eq!(s.objects[&obj(10)], 220);
    assert_eq!(s.objects[&obj(11)], 10);
}

#[test]
fn a_retried_commit_is_applied_once() {
    let (mut s, t) = state(1);
    let op = S3Op::Commit { node: 1, obj: obj(10), ts: 10, appends: vec![plain(t, 0, 0, &[(100, 3)])] };
    s.apply(&op).unwrap();
    let once = s.clone();
    s.apply(&op).unwrap();
    assert_eq!(s, once);
    // Still a no-op after the node committed something else.
    commit(&mut s, 1, obj(11), vec![plain(t, 0, 0, &[(1, 1)])]);
    let twice = s.clone();
    s.apply(&op).unwrap();
    assert_eq!(s, twice);
}

#[test]
fn unknown_partitions_fail_only_their_batches() {
    let (mut s, t) = state(1);
    let r = commit(&mut s, 1, obj(10), vec![plain(t, 5, 0, &[(10, 1)]), plain(t, 0, 10, &[(10, 1)])]);
    assert_eq!(r, vec![(UNKNOWN_TOPIC_OR_PARTITION, -1), (0, 0)]);
    assert_eq!(s.objects[&obj(10)], 10);
}

#[test]
fn idempotent_producers_dedup_and_check_sequences() {
    let (mut s, t) = state(1);
    // A new producer on an empty log must start at 0 (KAFKA-15591).
    assert_eq!(
        commit(&mut s, 1, obj(1), vec![idem(t, 0, 9, 0, &[(10, 5, 2)])]),
        vec![(OUT_OF_ORDER_SEQUENCE_NUMBER, -1)]
    );
    assert!(s.dead.contains_key(&obj(1)), "an object with nothing committed is dead at once");
    assert_eq!(commit(&mut s, 1, obj(2), vec![idem(t, 0, 9, 0, &[(10, 0, 2), (10, 2, 3)])]), vec![(0, 0), (0, 2)]);
    // A retry of the second batch, then of both, then the next one in the same object.
    let r = commit(&mut s, 2, obj(3), vec![idem(t, 0, 9, 0, &[(10, 2, 3), (10, 0, 2), (10, 5, 1)])]);
    assert_eq!(r, vec![(0, 2), (0, 0), (0, 5)]);
    let log = s.log(t, 0).unwrap();
    assert_eq!(log.next, 6);
    // Only the new batch's bytes keep obj(3) alive, at its position.
    assert_eq!(s.objects[&obj(3)], 10);
    assert_eq!(log.find(5).unwrap().pos, 20);
    // A gap, an old epoch, a new epoch not at 0, a new epoch at 0.
    assert_eq!(
        commit(&mut s, 1, obj(4), vec![idem(t, 0, 9, 0, &[(10, 9, 1)])]),
        vec![(OUT_OF_ORDER_SEQUENCE_NUMBER, -1)]
    );
    assert_eq!(
        commit(&mut s, 1, obj(5), vec![idem(t, 0, 9, 1, &[(10, 3, 1)])]),
        vec![(OUT_OF_ORDER_SEQUENCE_NUMBER, -1)]
    );
    assert_eq!(commit(&mut s, 1, obj(6), vec![idem(t, 0, 9, 1, &[(10, 0, 1)])]), vec![(0, 6)]);
    assert_eq!(commit(&mut s, 1, obj(7), vec![idem(t, 0, 9, 0, &[(10, 6, 1)])]), vec![(INVALID_PRODUCER_EPOCH, -1)]);
    // Only the last 5 batches are remembered.
    for (i, o) in (1..=5).zip(10..) {
        commit(&mut s, 1, obj(o), vec![idem(t, 0, 9, 1, &[(10, i, 1)])]);
    }
    assert_eq!(
        commit(&mut s, 1, obj(20), vec![idem(t, 0, 9, 1, &[(10, 0, 1)])]),
        vec![(OUT_OF_ORDER_SEQUENCE_NUMBER, -1)]
    );
    assert_eq!(commit(&mut s, 1, obj(21), vec![idem(t, 0, 9, 1, &[(10, 1, 1)])]), vec![(0, 7)]);
}

#[test]
fn idle_producers_expire_by_command_time() {
    let (mut s, t) = state(1);
    commit(&mut s, 1, obj(1), vec![idem(t, 0, 9, 0, &[(10, 0, 1)])]);
    let later = obj(1 + PRODUCER_EXPIRY_MS);
    // Unknown again: any sequence goes on a log that is not empty.
    assert_eq!(commit(&mut s, 1, later, vec![idem(t, 0, 9, 0, &[(10, 7, 1)])]), vec![(0, 1)]);
}

#[test]
fn merge_is_compare_and_set_and_moves_live_bytes() {
    let (mut s, t) = state(2);
    commit(&mut s, 1, obj(1), vec![plain(t, 0, 0, &[(100, 3)]), plain(t, 1, 100, &[(40, 1)])]);
    commit(&mut s, 1, obj(2), vec![plain(t, 0, 0, &[(50, 2)])]);
    let replaced = s.log(t, 0).unwrap().entries.clone();
    let merge =
        |o: ObjId, replaced: Vec<Entry>| S3Op::Merge { topic: t, partition: 0, obj: o, foot: 2, replaced, ts: 9 };
    s.apply(&merge(obj(3), replaced.clone())).unwrap();
    let log = s.log(t, 0).unwrap();
    assert_eq!(log.entries.len(), 1);
    assert_eq!((log.entries[0].obj, log.entries[0].len, log.entries[0].base, log.entries[0].last), (obj(3), 150, 0, 4));
    assert_eq!(s.objects[&obj(1)], 40, "partition 1 still uses obj(1)");
    assert_eq!(s.dead.get(&obj(2)), Some(&9));
    // The same merge again: the entries changed.
    assert!(s.apply(&merge(obj(4), replaced)).is_err());
    assert!(!s.objects.contains_key(&obj(4)));
}

#[test]
fn trim_drops_whole_entries_below_the_start() {
    let (mut s, t) = state(1);
    commit(&mut s, 1, obj(1), vec![plain(t, 0, 0, &[(100, 3)])]);
    commit(&mut s, 1, obj(2), vec![plain(t, 0, 0, &[(50, 2)])]);
    let trim = |start| S3Op::Trim { topic: t, partition: 0, start, ts: 7 };
    s.apply(&trim(2)).unwrap();
    assert_eq!((s.log(t, 0).unwrap().start, s.log(t, 0).unwrap().entries.len()), (2, 2));
    s.apply(&trim(3)).unwrap();
    assert_eq!(s.log(t, 0).unwrap().entries.len(), 1);
    assert_eq!(s.dead.get(&obj(1)), Some(&7));
    assert!(s.apply(&trim(1)).is_ok(), "the start never moves down");
    assert_eq!(s.log(t, 0).unwrap().start, 3);
    assert_eq!(s.apply(&trim(6)).unwrap_err().0, OFFSET_OUT_OF_RANGE);
    s.apply(&trim(5)).unwrap();
    assert!(s.log(t, 0).unwrap().entries.is_empty());
    s.apply(&S3Op::Forget { objs: vec![obj(1), obj(2)] }).unwrap();
    assert!(s.dead.is_empty() && s.objects.is_empty());
}

#[test]
fn the_sweep_refuses_older_commits_and_merges() {
    let (mut s, t) = state(1);
    s.apply(&S3Op::Sweep { before: 100 }).unwrap();
    let late = S3Op::Commit { node: 1, obj: obj(99), ts: 200, appends: vec![plain(t, 0, 0, &[(10, 1)])] };
    assert_eq!(s.apply(&late).unwrap_err().0, KAFKA_STORAGE_ERROR);
    assert_eq!(s.log(t, 0).unwrap().next, 0);
    s.apply(&S3Op::Sweep { before: 50 }).unwrap();
    assert_eq!(s.swept, 100);
    assert_eq!(commit(&mut s, 1, obj(100), vec![plain(t, 0, 0, &[(10, 1)])]), vec![(0, 0)]);
}

#[test]
fn deleting_a_topic_frees_only_its_bytes() {
    let mut s = S3State::default();
    let (a, b) = (Uuid::from_u128(1), Uuid::from_u128(2));
    s.grow(a, 1);
    s.grow(b, 1);
    commit(&mut s, 1, obj(1), vec![plain(a, 0, 0, &[(10, 1)]), plain(b, 0, 10, &[(20, 1)])]);
    s.drop_topic(a);
    assert_eq!(s.objects[&obj(1)], 20);
    s.drop_topic(b);
    assert!(s.objects.is_empty() && s.dead.contains_key(&obj(1)));
    assert!(s.logs.is_empty());
}
