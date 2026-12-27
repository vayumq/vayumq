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
    // A gap (retriable: the batches before it may be on their way through another broker), an
    // old epoch, a new epoch not at 0, a new epoch at 0.
    assert_eq!(commit(&mut s, 1, obj(4), vec![idem(t, 0, 9, 0, &[(10, 9, 1)])]), vec![(NOT_LEADER_OR_FOLLOWER, -1)]);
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

// ---------------------------------------------------------------------------
// Reads, merging, retention: over an in-memory object store.

use super::super::validate::tests::{encode, record};

fn batch(n: i32, ts: i64) -> Vec<u8> {
    let recs: Vec<Vec<u8>> = (0..n).map(|i| record(i, i as i64, None, format!("v{ts}-{i}").as_bytes())).collect();
    let mut b = encode(0, -1, -1, -1, ts, &recs);
    b[35..43].copy_from_slice(&(ts + n as i64 - 1).to_be_bytes()); // the max timestamp
    b
}

fn s3() -> S3 {
    let store = Arc::new(object_store::memory::InMemory::new());
    S3 {
        remote: Arc::new(Remote::new(store, "p")),
        queue: Mutex::default(),
        wake: Notify::new(),
        cache: Mutex::default(),
        counters: Counters::default(),
    }
}

/// Base offsets of the batches in `records`.
fn bases(records: &[u8]) -> Vec<i64> {
    let mut out = vec![];
    let mut at = 0;
    while at < records.len() {
        out.push(i64_at(records, at));
        at += 12 + i32_at(records, at + 8) as usize;
    }
    out
}

/// Partition 0 holds batches of 2, 3 and 1 records (offsets 0, 2, 5) in two objects; partition 1
/// one batch in the first object.
async fn written(s: &S3) -> (S3State, Uuid, Vec<Vec<u8>>) {
    let (mut st, t) = state(2);
    let b = [batch(2, 1000), batch(3, 2000), batch(1, 3000), batch(4, 500)];
    let one = [b[0].clone(), b[1].clone(), b[3].clone()].concat();
    s.put(obj(1), one.into()).await.unwrap();
    s.put(obj(2), b[2].clone().into()).await.unwrap();
    let len = |i: usize| b[i].len() as u64;
    let r = commit(
        &mut st,
        1,
        obj(1),
        vec![
            Append {
                topic: t,
                partition: 0,
                pos: 0,
                pid: -1,
                epoch: -1,
                max_ts: 2002,
                batches: vec![(len(0) + len(1), -1, 5)],
            },
            Append {
                topic: t,
                partition: 1,
                pos: len(0) + len(1),
                pid: -1,
                epoch: -1,
                max_ts: 503,
                batches: vec![(len(3), -1, 4)],
            },
        ],
    );
    assert_eq!(r, vec![(0, 0), (0, 0)]);
    commit(
        &mut st,
        2,
        obj(2),
        vec![Append {
            topic: t,
            partition: 0,
            pos: 0,
            pid: -1,
            epoch: -1,
            max_ts: 3000,
            batches: vec![(len(2), -1, 1)],
        }],
    );
    (st, t, b.to_vec())
}

#[tokio::test]
async fn fetch_writes_base_offsets_and_honours_limits() {
    let s = s3();
    let (st, t, b) = written(&s).await;
    let log = st.log(t, 0).unwrap();
    let all = |r: (i64, i64, Bytes, Vec<(i64, i64)>)| (r.0, bases(&r.2));
    assert_eq!(all(s.fetch(&log, 0, (1 << 20, true)).await.unwrap()), (6, vec![0, 2, 5]));
    assert_eq!(all(s.fetch(&log, 3, (1 << 20, true)).await.unwrap()), (6, vec![2, 5]));
    assert_eq!(all(s.fetch(&log, 5, (1 << 20, true)).await.unwrap()), (6, vec![5]));
    assert_eq!(all(s.fetch(&log, 6, (1 << 20, true)).await.unwrap()), (6, vec![]));
    assert_eq!(s.fetch(&log, 7, (1 << 20, true)).await.unwrap_err(), OFFSET_OUT_OF_RANGE);
    // One batch over the limit: only with at_least_one.
    assert_eq!(all(s.fetch(&log, 0, (1, true)).await.unwrap()), (6, vec![0]));
    assert_eq!(all(s.fetch(&log, 0, (1, false)).await.unwrap()), (6, vec![]));
    assert_eq!(all(s.fetch(&log, 0, (b[0].len() + b[1].len(), true)).await.unwrap()), (6, vec![0, 2]));
    // The bytes are the producer's, but for the base offset.
    let got = s.fetch(&log, 2, (1 << 20, true)).await.unwrap().2;
    assert_eq!(&got[8..b[1].len()], &b[1][8..]);
    // Partition 1 reads its own batch from the shared object, from the cache: no new GET.
    let gets = s.counters.gets.load(Relaxed);
    let p1 = st.log(t, 1).unwrap();
    assert_eq!(all(s.fetch(&p1, 0, (1 << 20, true)).await.unwrap()), (4, vec![0]));
    assert_eq!(s.counters.gets.load(Relaxed), gets);
}

#[tokio::test]
async fn merged_objects_read_the_same_and_list_offsets_by_time() {
    let s = s3();
    let (mut st, t, _) = written(&s).await;
    let before = s.fetch(&st.log(t, 0).unwrap(), 0, (1 << 20, true)).await.unwrap().2;
    let run = st.log(t, 0).unwrap().entries.clone();
    let (data, foot) = s.merged(&run).await.unwrap();
    assert_eq!(foot, 2);
    s.put(obj(3), data.into()).await.unwrap();
    st.apply(&S3Op::Merge { topic: t, partition: 0, obj: obj(3), foot, replaced: run, ts: 3 }).unwrap();
    assert!(st.dead.contains_key(&obj(2)) && st.objects.contains_key(&obj(1)));
    let log = st.log(t, 0).unwrap();
    assert_eq!(log.entries.len(), 1);
    assert_eq!(s.fetch(&log, 0, (1 << 20, true)).await.unwrap().2, before);
    assert_eq!(bases(&s.fetch(&log, 5, (1 << 20, true)).await.unwrap().2), vec![5]);
    // A merge of a merged entry keeps its sparse index.
    let (data2, foot2) = s.merged(&log.entries).await.unwrap();
    assert_eq!((foot2, data2.len()), (2, before.len() + 32));
    // Timestamps: records of batch 2 are at 2000.., batch 3 at 3000.
    assert_eq!(s.list_offset(&log, 2001).await.unwrap(), (2001, 3));
    assert_eq!(s.list_offset(&log, 2500).await.unwrap(), (3000, 5));
    assert_eq!(s.list_offset(&log, 9999).await.unwrap(), (-1, -1));
    assert_eq!(s.list_offset(&log, -3).await.unwrap(), (3000, 5));
    assert_eq!(s.list_offset(&log, -1).await.unwrap(), (-1, 6));
    assert_eq!(s.list_offset(&log, -2).await.unwrap(), (-1, 0));
}

#[test]
fn retention_and_merge_choices() {
    let cfg = |kv: &[(&str, &str)]| LogConfig::new(&kv.iter().map(|(k, v)| (k.to_string(), v.to_string())).collect());
    let e = |o: i64, base: i64, last: i64, len: u64, max_ts: i64| Entry {
        obj: obj(o),
        pos: 0,
        len,
        base,
        last,
        max_ts,
        foot: 0,
    };
    let log = S3Log {
        start: 0,
        next: 30,
        entries: vec![e(1, 0, 9, 100, 10), e(2, 10, 19, 100, 20), e(3, 20, 29, 100, 30)],
        ..Default::default()
    };
    assert_eq!(trim_to(&log, &cfg(&[("retention.ms", "100")]), 125), Some(20));
    assert_eq!(trim_to(&log, &cfg(&[("retention.ms", "100")]), 50), None);
    assert_eq!(trim_to(&log, &cfg(&[("retention.bytes", "150")]), 0), Some(10));
    assert_eq!(trim_to(&log, &cfg(&[("retention.bytes", "100")]), 0), Some(20));
    assert_eq!(trim_to(&log, &cfg(&[("retention.ms", "1")]), 1000), Some(30));
    assert_eq!(trim_to(&log, &cfg(&[("retention.ms", "1"), ("cleanup.policy", "compact")]), 1000), None);
    // Old enough, but 3 small entries are not worth it until the first is MERGE_IDLE_MS old.
    let now = 3 + MERGE_AFTER_MS + 1;
    assert!(merge_run(&log, now).is_none());
    assert_eq!(merge_run(&log, 1 + MERGE_IDLE_MS + 1).map(<[Entry]>::len), Some(3));
    let many = S3Log { entries: (0..10).map(|i| e(i, i * 10, i * 10 + 9, 10, 0)).collect(), ..Default::default() };
    assert_eq!(merge_run(&many, 10 + MERGE_AFTER_MS).map(<[Entry]>::len), Some(10));
    // Too new: none.
    assert!(merge_run(&many, 5).is_none());
}
