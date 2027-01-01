// SPDX-License-Identifier: AGPL-3.0-only
// Copyright (c) 2026 The VayuMQ Authors

//! Storage tests: round trips, recovery, retention, producer state, faults (disk full, fsync
//! failure, permissions) and property tests. Each edge case names the Kafka test it was ported
//! from (reference/kafka/storage/src/test/java/org/apache/kafka/storage/internals/log/).

use super::*;

fn tmpdir(name: &str) -> PathBuf {
    let d = std::env::temp_dir().join(format!("vayumq-test-{name}-{}", std::process::id()));
    let _ = fs::remove_dir_all(&d);
    d
}

/// A valid uncompressed v2 batch of `n` records (null key, 7-byte value) all at timestamp `ts`;
/// 75 bytes for one record.
fn batch(pid: i64, epoch: i16, seq: i32, n: i32, ts: i64) -> Vec<u8> {
    let recs: Vec<_> = (0..n).map(|i| validate::tests::record(i, 0, None, b"opaque!")).collect();
    validate::tests::encode(0, pid, epoch, seq, ts, &recs)
}

async fn append(p: &Arc<Partition>, rec: &[u8]) -> Result<i64, i16> {
    let (base, target) = p.append(rec)?;
    p.clone().make_durable(target).await;
    Ok(base)
}

/// The fsync is queued as the batch is appended: a produce whose reply is dropped (the client
/// went away) still makes it durable and visible, and concurrent waiters share fsync rounds.
#[tokio::test]
async fn fsync_runs_without_a_waiter_and_is_shared() {
    let p = Arc::new(Partition::open(&tmpdir("sync-dropped"), cfg(1 << 30)).unwrap());
    let (_, target) = p.append(&batch(-1, -1, -1, 1, 1)).unwrap();
    drop(p.clone().make_durable(target));
    for _ in 0..200 {
        if p.log.lock().unwrap().hw == target {
            break;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    assert_eq!(p.log.lock().unwrap().hw, target, "durable and visible with nobody waiting");
    let waits: Vec<_> =
        (0..50).map(|_| p.append(&batch(-1, -1, -1, 1, 1)).unwrap().1).map(|t| p.clone().make_durable(t)).collect();
    for w in waits {
        assert!(w.await);
    }
    let log = p.log.lock().unwrap();
    assert_eq!((log.synced, log.hw), (51, 51));
}

#[tokio::test]
async fn roundtrip_and_recovery() {
    let dir = tmpdir("rt");
    let store = Store::open(&dir).unwrap();
    store.create_topic("t", 2).unwrap();
    assert!(store.create_topic("t", 1).is_err());
    assert!(store.create_topic("../evil", 1).is_err());
    let p = store.partition("t", 1).unwrap();
    let (b1, b2) = (batch(-1, -1, -1, 3, 100), batch(-1, -1, -1, 2, 200));
    assert_eq!(append(&p, &b1).await, Ok(0));
    assert_eq!(append(&p, &b2).await, Ok(3));

    let mut bad = b1.clone();
    *bad.last_mut().unwrap() ^= 1;
    assert_eq!(p.append(&bad), Err(CORRUPT_MESSAGE));

    // Read from the middle of the first batch: whole batches come back, offsets rewritten.
    let (hw, data) = p.read(1, 1 << 20, true).unwrap();
    assert_eq!(hw, 5);
    assert_eq!(data.len(), b1.len() + b2.len());
    assert_eq!(i64_at(&data, 0), 0);
    assert_eq!(&data[8..b1.len()], &b1[8..]);
    assert_eq!(i64_at(&data, b1.len()), 3);
    assert_eq!(p.read(3, 1, true).unwrap().1.len(), b2.len()); // at least one batch
    assert_eq!(p.read(5, 1 << 20, true).unwrap().1.len(), 0);
    assert_eq!(p.read(6, 1 << 20, true), Err(OFFSET_OUT_OF_RANGE));
    assert_eq!(p.offset_for(150), (200, 3));
    assert_eq!(p.offset_for(-1), (-1, 5));
    drop((p, store));

    // Torn tail: half a batch appended after the last good one.
    let seg = dir.join("t-1").join(SEGMENT);
    let good_len = fs::metadata(&seg).unwrap().len();
    let mut f = OpenOptions::new().append(true).open(&seg).unwrap();
    f.write_all(&b1[..30]).unwrap();
    drop(f);

    let store = Store::open(&dir).unwrap();
    assert_eq!(store.topic("t").unwrap().partitions, 2);
    let p = store.partition("t", 1).unwrap();
    assert_eq!(fs::metadata(&seg).unwrap().len(), good_len);
    assert_eq!(p.read(0, 1 << 20, true).unwrap().0, 5);
    assert_eq!(append(&p, &b1).await, Ok(5));
    fs::remove_dir_all(&dir).unwrap();
}

#[tokio::test]
async fn append_replicated_at_fences_unexpected_log_ends() {
    let dir = tmpdir("compare-append");
    let store = Store::open(&dir).unwrap();
    store.enter_cluster_mode(1).unwrap();
    store.create_topic("t", 1).unwrap();
    let state = ReplicaState {
        adding: 0,
        role: Role::Leader,
        leader_epoch: 0,
        partition_epoch: 0,
        replicas: vec![1],
        isr: vec![1],
    };
    store.set_replica_state("t", 0, 1, &state).unwrap();

    let record = batch(-1, -1, -1, 1, now_ms());
    let timeout = Duration::from_secs(1);
    assert_eq!(store.append_replicated_at("t", 0, &record, Some(1), timeout).await, replica::FENCED_LEADER_EPOCH);
    assert_eq!(store.append_replicated_at("t", 0, &record, Some(0), timeout).await, 0);
    assert_eq!(store.append_replicated_at("t", 0, &record, Some(0), timeout).await, replica::FENCED_LEADER_EPOCH);
    assert_eq!(store.append_replicated_at("t", 0, &record, Some(1), timeout).await, 0);
    assert_eq!(store.partition("t", 0).unwrap().read(0, 1 << 20, true).unwrap().0, 2);
    fs::remove_dir_all(&dir).unwrap();
}

/// ProducerAppendInfo retains five batches. A later sequence of a non-wrapping intent
/// proves earlier batches landed, while a sequence gap must still fail.
#[tokio::test]
async fn scheduled_append_fences_incarnations_and_proves_replay() {
    let dir = tmpdir("schedule-append");
    let store = Store::open(&dir).unwrap();
    store.enter_cluster_mode(1).unwrap();
    store.create_topic("t", 1).unwrap();
    let state = ReplicaState {
        adding: 0,
        role: Role::Leader,
        leader_epoch: 3,
        partition_epoch: 3,
        replicas: vec![1],
        isr: vec![1],
    };
    store.set_replica_state("t", 0, 1, &state).unwrap();
    let id = store.topic("t").unwrap().id;
    let timeout = Duration::from_secs(1);
    let epoch = |e| if e == Some(3) { Ok(()) } else { Err(replica::FENCED_LEADER_EPOCH) };
    for seq in 0..7 {
        assert_eq!(
            store.append_scheduled(("t", id, 0), &batch(3, 0, seq, 1, now_ms()), None, false, epoch, timeout).await,
            0
        );
    }
    let first = batch(3, 0, 0, 1, now_ms());
    assert_eq!(
        store.append_scheduled(("t", id, 0), &first, None, false, epoch, timeout).await,
        OUT_OF_ORDER_SEQUENCE_NUMBER
    );
    assert_eq!(store.append_scheduled(("t", id, 0), &first, None, true, epoch, timeout).await, 0);
    assert_eq!(
        store.append_scheduled(("t", id, 0), &first, Some(0), true, epoch, timeout).await,
        OUT_OF_ORDER_SEQUENCE_NUMBER
    );
    let gap = batch(3, 0, 8, 1, now_ms());
    assert_eq!(
        store.append_scheduled(("t", id, 0), &gap, None, true, epoch, timeout).await,
        OUT_OF_ORDER_SEQUENCE_NUMBER
    );
    let next = batch(3, 0, 7, 1, now_ms());
    assert_eq!(
        store.append_scheduled(("t", id, 0), &next, None, false, |_| Err(replica::FENCED_LEADER_EPOCH), timeout).await,
        replica::FENCED_LEADER_EPOCH
    );
    assert_eq!(store.partition("t", 0).unwrap().read(0, 1 << 20, true).unwrap().0, 7);
    assert_eq!(store.delete_scheduled_records("t", id, 0, 2, 2, timeout).await, (-1, replica::FENCED_LEADER_EPOCH));
    assert_eq!(store.delete_scheduled_records("t", id, 0, 3, 2, timeout).await, (2, 0));

    store.delete_topic("t").unwrap();
    store.create_topic("t", 1).unwrap();
    store.set_replica_state("t", 0, 1, &state).unwrap();
    assert_eq!(
        store.append_scheduled(("t", id, 0), &first, None, true, epoch, timeout).await,
        UNKNOWN_TOPIC_OR_PARTITION
    );
    assert_eq!(store.delete_scheduled_records("t", id, 0, 3, 2, timeout).await, (-1, UNKNOWN_TOPIC_OR_PARTITION));
    assert_eq!(store.partition("t", 0).unwrap().read(0, 1 << 20, true).unwrap().0, 0);
    drop(store);
    fs::remove_dir_all(&dir).unwrap();
}

/// UnifiedLog returns a duplicate's original offsets. An internal writer's retry can finish an uncommitted
/// append at that offset even when newer data has moved the log end.
#[tokio::test]
async fn fenced_replay_waits_for_the_original_append() {
    let dir = tmpdir("fenced-replay");
    let store = Store::open(&dir).unwrap();
    store.enter_cluster_mode(1).unwrap();
    let id = store.create_topic("t", 1).unwrap().id;
    let part = store.partition("t", 0).unwrap();
    let st = ReplicaState {
        adding: 0,
        role: Role::Leader,
        leader_epoch: 2,
        partition_epoch: 2,
        replicas: vec![1],
        isr: vec![1],
    };
    store.set_replica_state("t", 0, 1, &st).unwrap();
    let record = batch(42, 0, 0, 2, now_ms());
    let fence = |expected| {
        move |epoch| {
            if epoch == Some(expected) { Ok(()) } else { Err(replica::FENCED_LEADER_EPOCH) }
        }
    };
    assert_eq!(part.append_checked(&record, true, None, Some(0), true, fence(2)), Ok((0, 2, Some(2))));
    let other = batch(43, 0, 0, 1, now_ms());
    assert_eq!(part.append_as_leader(&other, true, None), Ok((2, 3, Some(2))));
    assert_eq!(part.read(0, 1024, true).unwrap().0, 0);
    assert_eq!(part.append_checked(&record, true, None, Some(0), true, fence(2)), Ok((0, 2, Some(2))));

    let timeout = Duration::from_secs(1);
    assert_eq!(store.append_scheduled(("t", id, 0), &record, Some(0), true, fence(2), timeout).await, 0);
    assert_eq!(part.read(0, 1024, true).unwrap().0, 3);
    assert_eq!(
        store.append_scheduled(("t", id, 0), &record, Some(3), true, fence(2), timeout).await,
        replica::FENCED_LEADER_EPOCH
    );

    let st = ReplicaState { leader_epoch: 3, partition_epoch: 3, ..st };
    store.set_replica_state("t", 0, 1, &st).unwrap();
    let next = batch(44, 0, 0, 1, now_ms());
    assert_eq!(
        store.append_scheduled(("t", id, 0), &next, Some(3), true, fence(2), timeout).await,
        replica::FENCED_LEADER_EPOCH
    );
    assert_eq!(
        store.append_scheduled(("t", id, 0), &next, Some(0), true, fence(3), timeout).await,
        replica::FENCED_LEADER_EPOCH
    );
    assert_eq!(
        store.append_scheduled(("t", Uuid::new_v4(), 0), &next, Some(3), true, fence(3), timeout).await,
        UNKNOWN_TOPIC_OR_PARTITION
    );
    assert_eq!(store.append_scheduled(("t", id, 0), &next, Some(3), true, fence(3), timeout).await, 0);
    assert_eq!(part.read(0, 1024, true).unwrap().0, 4);
    drop((part, store));
    fs::remove_dir_all(&dir).unwrap();
}

/// UnifiedLog retention must keep the latest committed state through a roll and crash.
#[tokio::test]
async fn scheduler_state_retention_keeps_last_committed_segment() {
    let dir = tmpdir("schedule-state-retention");
    let store = Store::open(&dir).unwrap();
    store.create_topic_with_configs("state", 1, &[("retention.ms".into(), "0".into())]).unwrap();
    let p = store.partition("state", 0).unwrap();
    let record = batch(-1, -1, -1, 1, 1);
    for _ in 0..2 {
        append(&p, &record).await.unwrap();
        p.roll(&mut p.log.lock().unwrap()).unwrap();
    }
    let (_, target) = p.append(&record).unwrap();
    assert_eq!(p.retain(now_ms(), true).unwrap(), 1);
    assert_eq!(p.log_start(), 1);
    assert_eq!(p.read(1, 1, true).unwrap().0, 2);
    p.clone().make_durable(target).await;
    assert_eq!(p.retain(now_ms(), true).unwrap(), 1);
    assert_eq!(p.log_start(), 2);
    assert_eq!(p.retain(now_ms(), true).unwrap(), 0);
    drop((p, store));
    fs::remove_dir_all(&dir).unwrap();
}

#[tokio::test]
async fn idempotent_producer() {
    let dir = tmpdir("idem");
    let store = Store::open(&dir).unwrap();
    store.create_topic("t", 1).unwrap();
    let p = store.partition("t", 0).unwrap();
    let ts = now_ms();
    assert_eq!(store.alloc_producer_id().unwrap(), 0);
    assert_eq!(append(&p, &batch(7, 0, 0, 2, ts)).await, Ok(0));
    assert_eq!(append(&p, &batch(7, 0, 2, 3, ts)).await, Ok(2));
    assert_eq!(append(&p, &batch(7, 0, 2, 3, ts)).await, Ok(2)); // dup of last
    assert_eq!(append(&p, &batch(7, 0, 0, 2, ts)).await, Ok(0)); // dup within window
    assert_eq!(p.append(&batch(7, 0, 9, 1, ts)), Err(OUT_OF_ORDER_SEQUENCE_NUMBER));
    assert_eq!(append(&p, &batch(7, 1, 0, 1, ts)).await, Ok(5)); // epoch bump
    assert_eq!(p.append(&batch(7, 0, 5, 1, ts)), Err(INVALID_PRODUCER_EPOCH));
    // A transactional batch needs a verified transaction (KIP-890).
    assert_eq!(p.append(&txn_batch(9, 0, 0, 1, ts)), Err(INVALID_TXN_STATE));
    drop((p, store));

    // Producer state and id counter survive restart.
    let store = Store::open(&dir).unwrap();
    let p = store.partition("t", 0).unwrap();
    assert_eq!(append(&p, &batch(7, 1, 0, 1, ts)).await, Ok(5));
    assert_eq!(append(&p, &batch(7, 1, 1, 1, ts)).await, Ok(6));
    assert_eq!(store.alloc_producer_id().unwrap(), 1000); // past the reserved block (and max pid 7 in the log)
    fs::remove_dir_all(&dir).unwrap();
}

/// D11: producer ids come from blocks reserved on disk (Kafka's ProducerIdManager), not one
/// write_atomic (two fsyncs) per InitProducerId; a restart never reuses one.
#[test]
fn producer_ids_are_reserved_in_blocks() {
    let dir = tmpdir("pid-blocks");
    let store = Store::open(&dir).unwrap();
    let file = || fs::read_to_string(dir.join("producer_id")).unwrap();
    let a = store.alloc_producer_id().unwrap();
    let reserved = file();
    let b = store.alloc_producer_id().unwrap();
    assert_eq!((a, b), (0, 1));
    assert_eq!(file(), reserved, "no write for an id inside the reserved block");
    drop(store);
    let store = Store::open(&dir).unwrap();
    assert!(store.alloc_producer_id().unwrap() > b, "a restart never hands out an id again");
    fs::remove_dir_all(&dir).unwrap();
}

const INVALID_TXN_STATE: i16 = 48;

/// `batch` with the transactional attribute.
fn txn_batch(pid: i64, epoch: i16, seq: i32, n: i32, ts: i64) -> Vec<u8> {
    let mut b = batch(pid, epoch, seq, n, ts);
    b[22] |= 0x10;
    let crc = crc32c::crc32c(&b[21..]);
    b[17..21].copy_from_slice(&crc.to_be_bytes());
    b
}

/// A transactional append as the produce path does it: verify, then append with the guard.
async fn txn_append(p: &Arc<Partition>, b: &[u8]) -> Result<i64, i16> {
    let h = Header::read(b);
    let guard = p.log.lock().unwrap().start_verification(h.pid, h.epoch, now_ms())?;
    let (base, target, _) = p.append_as_leader(b, false, guard)?;
    p.clone().make_durable(target).await;
    Ok(base)
}

async fn marker(p: &Arc<Partition>, pid: i64, epoch: i16, commit: bool, tv2: bool) -> Result<i64, i16> {
    let (target, _) = p.append_marker(pid, epoch, 0, commit, tv2)?;
    p.clone().make_durable(target).await;
    Ok(target - 1)
}

/// ProducerStateManagerTest.testProducerExpiration / testSkipSnapshotIfOffsetUnchanged-style:
/// an idle producer expires, one with an open transaction never does, and expiry applies to
/// what a checkpoint restores after a restart.
#[tokio::test]
async fn producer_id_expiry() {
    let dir = tmpdir("expiry");
    let p = Arc::new(Partition::open(&dir, cfg(1 << 20)).unwrap());
    let now = now_ms();
    append(&p, &batch(1, 0, 0, 1, now - 10_000)).await.unwrap(); // idle 10 s
    append(&p, &batch(2, 0, 0, 1, now)).await.unwrap();
    txn_append(&p, &txn_batch(3, 0, 0, 1, now - 10_000)).await.unwrap(); // open transaction
    {
        let mut log = p.log.lock().unwrap();
        assert_eq!(log.remove_expired(now, 5_000), 1);
        let mut left: Vec<i64> = log.producers.keys().copied().collect();
        left.sort();
        assert_eq!(left, vec![2, 3], "the open transaction keeps producer 3");
    }
    // Producer 1 is gone: it may start over at any sequence (no state), not a duplicate.
    assert_eq!(append(&p, &batch(1, 0, 0, 1, now)).await, Ok(3));
    p.checkpoint().unwrap();
    drop(p);
    // A restart restores producers from the checkpoint, then drops those expired meanwhile.
    std::thread::sleep(Duration::from_millis(5_100));
    let p = Arc::new(Partition::open(&dir, LogConfig { producer_expiration_ms: 5_000, ..cfg(1 << 20) }).unwrap());
    let log = p.log.lock().unwrap();
    assert_eq!(log.producers.keys().copied().collect::<Vec<_>>(), vec![3]);
    assert_eq!(log.producers[&3].txn_first, Some(2));
    drop(log);
    fs::remove_dir_all(&dir).unwrap();
}

/// LSO and the aborted transaction index (ProducerStateManagerTest.testLastStableOffset*,
/// UnifiedLogTest.testFirstUnstableOffset*, testAbortedTransactionSpanningMultipleSegments-style):
/// read_committed stops at the first open transaction, aborted ones are listed, and everything
/// survives a restart (from the checkpoint, and from a full rescan).
#[tokio::test]
async fn last_stable_offset_and_aborted_index() {
    let dir = tmpdir("lso");
    let p = Arc::new(Partition::open(&dir, cfg(1 << 20)).unwrap());
    let ts = now_ms();
    append(&p, &batch(-1, -1, -1, 2, ts)).await.unwrap(); // 0-1
    txn_append(&p, &txn_batch(5, 0, 0, 2, ts)).await.unwrap(); // 2-3: producer 5
    txn_append(&p, &txn_batch(6, 0, 0, 1, ts)).await.unwrap(); // 4: producer 6
    append(&p, &batch(-1, -1, -1, 1, ts)).await.unwrap(); // 5
    let lso = |p: &Partition| p.log.lock().unwrap().lso();
    assert_eq!(lso(&p), 2);
    let (hw, l, data, aborted) = p.fetch(0, 1 << 20, true, true).unwrap();
    assert_eq!((hw, l, aborted), (6, 2, vec![]));
    assert_eq!(i64_at(&data, 0), 0);
    assert_eq!(data.len(), batch(-1, -1, -1, 2, ts).len(), "read_committed stops at the LSO");
    assert!(p.fetch(0, 1 << 20, true, false).unwrap().2.len() > data.len());
    assert_eq!(p.log.lock().unwrap().offset_for_isolation(-1, true), (-1, 2));
    assert_eq!(p.log.lock().unwrap().offset_for_isolation(-1, false), (-1, 6));
    // A plain batch from a producer with an open transaction is refused.
    assert_eq!(p.append(&batch(5, 0, 2, 1, ts)), Err(INVALID_TXN_STATE));
    assert_eq!(marker(&p, 5, 0, false, false).await, Ok(6)); // abort 5
    assert_eq!(lso(&p), 4);
    assert_eq!(marker(&p, 6, 0, true, false).await, Ok(7)); // commit 6
    assert_eq!(lso(&p), 8);
    let (_, l, _, aborted) = p.fetch(0, 1 << 20, true, true).unwrap();
    assert_eq!((l, aborted), (8, vec![(5, 2)]));
    assert_eq!(p.fetch(7, 1 << 20, true, true).unwrap().3, vec![], "aborted txn ends before 7");
    // A zero-copy fetch: the same batches, bounds and aborted list, read_committed or not.
    for (offset, limit, committed) in [(0, 1 << 20, true), (0, 1 << 20, false), (2, 100, true), (7, 1 << 20, true)] {
        let (hw, l, bytes, aborted) = p.fetch(offset, limit, true, committed).unwrap();
        let (hw2, l2, range, aborted2) = p.fetch_range(offset, limit, true, committed).unwrap();
        let bytes2 = range.map_or(vec![], |r| r.read().unwrap());
        assert_eq!((hw, l, bytes.to_vec(), aborted), (hw2, l2, bytes2, aborted2), "{offset} {committed}");
    }
    let snapshot = |p: &Partition| {
        let log = p.log.lock().unwrap();
        (log.lso(), log.aborted.clone(), log.producers[&5].clone())
    };
    let before = snapshot(&p);
    p.checkpoint().unwrap();
    drop(p);
    let p = Arc::new(Partition::open(&dir, cfg(1 << 20)).unwrap());
    assert_eq!(snapshot(&p), before, "from the checkpoint");
    drop(p);
    fs::remove_file(dir.join(CHECKPOINT)).unwrap();
    let p = Arc::new(Partition::open(&dir, cfg(1 << 20)).unwrap());
    assert_eq!(snapshot(&p), before, "from a full rescan");
    fs::remove_dir_all(&dir).unwrap();
}

/// ProducerStateManagerTest.testTransactionVersion2* / testCoordinatorFencing and the KIP-890
/// verification guard: a TV2 marker needs a newer epoch (a retry of the same marker is fine), a
/// marker from an older coordinator is refused, and a marker clears a pending verification so a
/// late produce of the ended transaction can't reopen it.
#[tokio::test]
async fn markers_and_verification() {
    let dir = tmpdir("markers");
    let p = Arc::new(Partition::open(&dir, cfg(1 << 20)).unwrap());
    let ts = now_ms();
    txn_append(&p, &txn_batch(5, 0, 0, 1, ts)).await.unwrap();
    assert_eq!(marker(&p, 5, 0, true, true).await, Err(INVALID_PRODUCER_EPOCH), "TV2 needs a bump");
    assert_eq!(marker(&p, 5, 1, true, true).await, Ok(1));
    assert_eq!(marker(&p, 5, 1, true, true).await, Ok(2), "an idempotent retry");
    assert_eq!(p.append_marker(5, 2, -1, false, true).map(|_| ()), Err(52), "older coordinator epoch");
    // Verify for the next transaction, then its marker arrives (the transaction was aborted): the
    // guard is gone and the stale produce can't open a transaction.
    let guard = p.log.lock().unwrap().start_verification(5, 1, ts).unwrap();
    assert!(guard.is_some());
    marker(&p, 5, 1, false, false).await.unwrap(); // TV1-style marker clears it
    assert_eq!(p.append_as_leader(&txn_batch(5, 1, 0, 1, ts), false, guard).map(|_| ()), Err(INVALID_TXN_STATE));
    // Under TV2 a marker of the same epoch keeps the next transaction's guard.
    let guard = p.log.lock().unwrap().start_verification(5, 3, ts).unwrap();
    marker(&p, 5, 3, true, true).await.unwrap();
    assert!(p.append_as_leader(&txn_batch(5, 3, 0, 1, ts), false, guard).is_ok());
    assert_eq!(p.log.lock().unwrap().start_verification(5, 3, ts), Ok(None), "open: nothing to verify");
    assert_eq!(p.log.lock().unwrap().start_verification(5, 2, ts), Err(INVALID_PRODUCER_EPOCH));
    fs::remove_dir_all(&dir).unwrap();
}

fn cfg(segment_bytes: u64) -> LogConfig {
    LogConfig {
        segment_bytes,
        segment_ms: i64::MAX,
        retention_ms: -1,
        retention_bytes: -1,
        producer_expiration_ms: i64::MAX, // test batches carry made-up timestamps
        ..LogConfig::new(&BTreeMap::new())
    }
}

fn files(dir: &Path, ext: &str) -> Vec<i64> {
    let mut v: Vec<i64> = fs::read_dir(dir)
        .unwrap()
        .filter_map(|e| {
            let p = e.unwrap().path();
            (p.extension()? == ext).then(|| p.file_stem()?.to_str()?.parse().ok())?
        })
        .collect();
    v.sort();
    v
}

/// Appends `n` one-record batches with timestamps 1000, 1001, ... and makes them durable.
async fn fill(p: &Arc<Partition>, n: i64) {
    for i in 0..n {
        append(p, &batch(-1, -1, -1, 1, 1000 + i)).await.unwrap();
    }
}

#[tokio::test]
async fn segments_roll_and_sparse_index() {
    let dir = tmpdir("seg");
    let p = Arc::new(Partition::open(&dir, cfg(10_000)).unwrap());
    fill(&p, 1000).await; // 75-byte batches: ~133 per segment, an index entry every ~55
    let bases = files(&dir, "log");
    assert!(bases.len() >= 7, "{bases:?}");
    assert_eq!(bases[0], 0);
    for b in &bases {
        let len = fs::metadata(seg_path(&dir, *b, "log")).unwrap().len();
        assert!(len <= 10_000);
        // Sparse: ~2 entries per segment, not one per batch.
        let idx = fs::metadata(seg_path(&dir, *b, "index")).unwrap().len();
        assert!(idx > 0 && idx <= 8 * 3, "index {idx} bytes for {len} bytes of log");
    }
    // Every offset reads back from the right segment, including across boundaries.
    for off in 0..1000 {
        let (hw, data) = p.read(off, 200, true).unwrap();
        assert_eq!(hw, 1000);
        assert_eq!(i64_at(&data, 0), off, "offset {off}");
        assert!(data.len() == 75 || data.len() == 150 && off < 999); // whole batches, one segment per read
    }
    // Index lookups land at or before the batch, and never before the previous index entry.
    let segs = p.log.lock().unwrap().segs.clone();
    for (i, s) in segs.iter().enumerate() {
        for off in s.base..segs.get(i + 1).map_or(1000, |n| n.base) {
            let pos = s.pos_for(off).unwrap();
            let (found, b) = s.find(off).unwrap().unwrap();
            assert!(pos <= found && found - pos <= INDEX_INTERVAL + 75);
            assert!(b.base == off);
        }
    }
    // By-timestamp lookups go through the time index.
    assert_eq!(p.offset_for(1000 + 777), (1777, 777));
    assert_eq!(p.offset_for(0), (1000, 0));
    assert_eq!(p.offset_for(5000), (-1, -1));
    assert_eq!(p.offset_for(-3), (1999, 999));
    drop(p);

    // Clean reopen: sealed segments are trusted, the same reads work.
    let p = Arc::new(Partition::open(&dir, cfg(10_000)).unwrap());
    assert_eq!(p.log.lock().unwrap().segs.len(), bases.len());
    assert_eq!(p.offset_for(1000 + 345), (1345, 345));
    assert_eq!(i64_at(&p.read(512, 1, true).unwrap().1, 0), 512);
    assert_eq!(append(&p, &batch(-1, -1, -1, 1, 5)).await, Ok(1000));
    fs::remove_dir_all(&dir).unwrap();
}

#[tokio::test]
async fn retention_deletes_segments_and_moves_log_start() {
    let dir = tmpdir("ret");
    let p = Arc::new(Partition::open(&dir, cfg(10_000)).unwrap());
    fill(&p, 1000).await;
    let total: u64 = p.log.lock().unwrap().segs.iter().map(|s| s.size).sum();
    assert_eq!(p.retain(now_ms(), false).unwrap(), 0); // defaults: keep everything

    // retention.bytes: delete oldest whole segments while the rest still exceeds the limit.
    p.log.lock().unwrap().cfg.retention_bytes = (total / 2) as i64;
    let deleted = p.retain(now_ms(), false).unwrap();
    assert!(deleted >= 3, "{deleted}");
    let start = p.log_start();
    assert!(start > 0);
    assert_eq!(files(&dir, "log")[0], start);
    assert_eq!(files(&dir, "index")[0], start);
    let left: u64 = p.log.lock().unwrap().segs.iter().map(|s| s.size).sum();
    assert!(left >= total / 2 && left < total / 2 + 10_000);
    assert_eq!(p.read(start - 1, 1 << 20, true), Err(OFFSET_OUT_OF_RANGE));
    assert_eq!(i64_at(&p.read(start, 1 << 20, true).unwrap().1, 0), start);
    assert_eq!(p.offset_for(-2), (-1, start));
    assert_eq!(p.offset_for(0), (1000 + start, start)); // by time: first retained batch

    // Data not yet durable (above the high watermark) is never deleted.
    p.log.lock().unwrap().cfg.retention_ms = 1000;
    let (_, target) = p.append(&batch(-1, -1, -1, 1, 1)).unwrap();
    p.retain(now_ms(), false).unwrap();
    assert!(p.log_start() < 1000);
    p.clone().make_durable(target).await;

    // retention.ms with old timestamps: everything expires; a new empty segment starts at the end.
    assert!(p.retain(now_ms(), false).unwrap() > 0);
    assert_eq!(p.log_start(), 1001);
    assert_eq!(files(&dir, "log"), vec![1001]);
    assert_eq!(p.read(1001, 100, true).unwrap(), (1001, Bytes::new()));
    assert_eq!(p.read(5, 100, true), Err(OFFSET_OUT_OF_RANGE));
    assert_eq!(append(&p, &batch(-1, -1, -1, 1, now_ms())).await, Ok(1001));
    assert_eq!(p.retain(now_ms(), false).unwrap(), 0); // fresh timestamps are kept
    drop(p);

    // The log start survives a restart.
    let p = Arc::new(Partition::open(&dir, cfg(10_000)).unwrap());
    assert_eq!(p.log_start(), 1001);
    assert_eq!(p.offset_for(-1), (-1, 1002));
    fs::remove_dir_all(&dir).unwrap();
}

/// A zero-copy fetch hands out a range of the segment file and sends it later (sendfile). A
/// truncation in between must not change what that range holds: below the bytes already handed
/// out it writes a new file (the range's fd keeps the old one); above them it cuts in place.
#[tokio::test]
async fn truncation_never_changes_the_bytes_of_a_zero_copy_range() {
    use std::os::unix::fs::MetadataExt;
    let dir = tmpdir("zero-copy-truncate");
    let p = Arc::new(Partition::open(&dir, cfg(1 << 20)).unwrap());
    for _ in 0..4 {
        append(&p, &batch(-1, -1, -1, 2, 100)).await.unwrap(); // offsets 0..8
    }
    let path = seg_path(&dir, 0, "log");
    let ino = |f: &File| f.metadata().unwrap().ino();

    // The same batches as the copy path, read_uncommitted, whole batches within the limit.
    let (_, all) = p.read(0, 1 << 20, true).unwrap();
    let (hw, _, range, _) = p.fetch_range(0, 1 << 20, true, false).unwrap();
    let range = range.unwrap();
    assert_eq!((hw, range.read().unwrap(), range.records), (8, all.to_vec(), 8));
    let one = all.len() / 4;
    let (_, _, first, _) = p.fetch_range(0, 2 * one + 10, false, false).unwrap();
    assert_eq!(first.as_ref().unwrap().read().unwrap(), &all[..2 * one]);
    assert!(p.fetch_range(8, 1 << 20, true, false).unwrap().2.is_none(), "nothing at the high watermark");

    // Cut below what was handed out (committed records: only a forced unclean leader does
    // that), then write other batches at the same positions.
    p.truncate_to(4, None).unwrap();
    for _ in 0..2 {
        append(&p, &batch(-1, -1, -1, 3, 200)).await.unwrap();
    }
    assert_ne!(ino(&range.file), fs::metadata(&path).unwrap().ino(), "a new file, not a cut one");
    assert_eq!(range.read().unwrap(), all.to_vec(), "the range still holds what it was given");
    let (_, now) = p.read(0, 1 << 20, true).unwrap();
    assert_eq!(&now[..2 * one], &all[..2 * one]);
    assert_ne!(&now[..], &all[..]);

    // Cut above everything handed out since: in place, as before.
    let (_, _, low, _) = p.fetch_range(0, one, false, false).unwrap();
    let low = low.unwrap();
    let before = fs::metadata(&path).unwrap().ino();
    p.truncate_to(6, None).unwrap();
    assert_eq!(fs::metadata(&path).unwrap().ino(), before, "cut in place");
    assert_eq!(low.read().unwrap(), &all[..one]);
    assert!(!fs::read_dir(&dir).unwrap().any(|e| e.unwrap().path().to_string_lossy().ends_with(".cut")));
    drop((p, range, first, low));
    fs::remove_dir_all(&dir).unwrap();
}

/// LogValidator keeps a compressed v2 batch as sent (no recompression) when its offsets and
/// timestamps are already right: only the base offset and leader epoch, outside the CRC, change.
#[tokio::test]
async fn compressed_batches_are_stored_as_sent() {
    let dir = tmpdir("compressed-as-sent");
    let p = Arc::new(Partition::open(&dir, cfg(1 << 20)).unwrap());
    let ts = now_ms();
    let recs: Vec<_> = (0..50).map(|i| validate::tests::record(i, 0, None, &[b'a' + (i % 26) as u8; 200])).collect();
    let mut sent = vec![];
    for codec in 1..5 {
        let b = validate::tests::encode(codec, -1, -1, -1, ts, &recs);
        append(&p, &b).await.unwrap();
        sent.push(b);
    }
    let (_, stored) = p.read(0, 1 << 20, true).unwrap();
    let mut at = 0;
    for (i, b) in sent.iter().enumerate() {
        let s = &stored[at..at + b.len()];
        assert_eq!(i64_at(s, 0), 50 * i as i64);
        assert_eq!((&s[8..12], &s[16..]), (&b[8..12], &b[16..]), "codec {}", i + 1);
        at += b.len();
    }
    assert_eq!(at, stored.len());
    fs::remove_dir_all(&dir).unwrap();
}

/// compression.type other than producer (LogValidator.validateMessagesAndAssignOffsetsCompressed,
/// buildRecordsAndAssignOffsets): a batch in another codec is stored in the topic's codec with the
/// same records and producer fields and a valid CRC; one already in it stays byte for byte; a
/// control batch is never recompressed. Read back through the copy and the zero-copy fetch.
#[tokio::test]
async fn compression_type_recompresses_to_the_topic_codec() {
    let ts = now_ms();
    let recs: Vec<_> = (0..20).map(|i| validate::tests::record(i, i as i64, Some(b"k"), &[b'x'; 100])).collect();
    for (target, codec) in [("zstd", 4), ("uncompressed", 0), ("gzip", 1), ("snappy", 2), ("lz4", 3)] {
        let dir = tmpdir(&format!("compression-type-{target}"));
        let overrides = BTreeMap::from([("compression.type".to_string(), target.to_string())]);
        let p = Arc::new(
            Partition::open(&dir, LogConfig { segment_bytes: 1 << 20, ..LogConfig::new(&overrides) }).unwrap(),
        );
        let gzip = validate::tests::encode(1, -1, -1, -1, ts, &recs);
        let mut txn = validate::tests::encode(1, 7, 3, 0, ts, &recs);
        txn[22] |= 0x10; // transactional
        let crc = crc32c::crc32c(&txn[21..]);
        txn[17..21].copy_from_slice(&crc.to_be_bytes());
        let same = validate::tests::encode(codec, -1, -1, -1, ts, &recs);
        append(&p, &gzip).await.unwrap();
        txn_append(&p, &txn).await.unwrap();
        marker(&p, 7, 3, true, false).await.unwrap();
        append(&p, &same).await.unwrap();

        let (_, _, copied, _) = p.fetch(0, 1 << 20, true, false).unwrap();
        let (_, _, range, _) = p.fetch_range(0, 1 << 20, true, false).unwrap();
        assert_eq!(copied.to_vec(), range.unwrap().read().unwrap(), "{target}: zero-copy sends the same bytes");
        let mut batches = vec![];
        let mut at = 0;
        while at < copied.len() {
            let n = 12 + i32_at(&copied, at + 8) as usize;
            batches.push(&copied[at..at + n]);
            at += n;
        }
        let [g, t, m, s] = batches[..] else { panic!("{target}: {} batches", batches.len()) };
        let records = |b: &[u8]| compact::decode(b).unwrap().0;
        for (stored, sent) in [(g, &gzip), (t, &txn)] {
            assert_eq!(i16_at(stored, 21) & 7, codec, "{target}: stored in the topic codec");
            assert_eq!(crc32c::crc32c(&stored[21..]), i32_at(stored, 17) as u32, "{target}: CRC");
            assert_eq!(records(stored), records(sent), "{target}: same records");
            // Flags, last offset delta, base timestamp, pid, epoch, seq and count as sent; the max
            // timestamp is the real one (the test batches carry the base timestamp there).
            assert_eq!(i16_at(stored, 21) & !7, i16_at(sent, 21) & !7, "{target}: flags");
            assert_eq!((&stored[23..35], &stored[43..61]), (&sent[23..35], &sent[43..61]), "{target}: header");
            assert_eq!(i64_at(stored, 35), ts + 19, "{target}: max timestamp");
        }
        assert_eq!((i64_at(t, 43), i16_at(t, 51), i32_at(t, 53)), (7, 3, 0));
        assert_eq!(i16_at(m, 21) & (CONTROL | 7), CONTROL, "{target}: the marker is not recompressed");
        // Already in the topic codec: stored as sent (only the max timestamp is set, as above).
        assert_eq!((&s[8..12], &s[21..35], &s[43..]), (&same[8..12], &same[21..35], &same[43..]), "{target}");
        fs::remove_dir_all(&dir).unwrap();
    }
}

/// UnifiedLog.truncateTo resets the recovery point under the log lock. `checkpoint` captures
/// under the log lock, then fsyncs and writes without it; a follower truncation in between used
/// to let the stale checkpoint land (its guard compared offsets, and truncation lowers them). After
/// a crash the log resumed inside a different batch: offsets 1..4 lost, the log end past garbage.
#[tokio::test]
async fn checkpoint_captured_before_a_truncation_is_not_written() {
    let dir = tmpdir("ckpt-truncated");
    let p = Arc::new(Partition::open(&dir, cfg(1 << 20)).unwrap());
    for _ in 0..3 {
        append(&p, &batch(-1, -1, -1, 1, 100)).await.unwrap();
    }
    let (key, stale, _) = p.capture_checkpoint().unwrap();
    p.truncate_to(1, None).unwrap(); // a diverged tail; the new leader's batches are bigger
    for _ in 0..4 {
        append(&p, &batch(-1, -1, -1, 3, 100)).await.unwrap();
    }
    p.write_checkpoint(key, &stale).unwrap(); // checkpoint() resumes after its fsync
    let end = p.log.lock().unwrap().next;
    drop(p);
    let p = Partition::open(&dir, cfg(1 << 20)).unwrap(); // crash + restart
    let (_, data) = p.read_upto(0, 1 << 20, true, Upto::End).unwrap();
    let mut offsets = vec![];
    let mut at = 0;
    while at + HEADER <= data.len() {
        offsets.push(i64_at(&data, at));
        at += 12 + i32_at(&data, at + 8) as usize;
    }
    assert_eq!((p.log.lock().unwrap().next, offsets), (end, vec![0, 1, 4, 7, 10]));
    fs::remove_dir_all(&dir).unwrap();
}

#[tokio::test]
async fn recovery_scans_only_after_checkpoint() {
    let dir = tmpdir("ckpt");
    let p = Arc::new(Partition::open(&dir, cfg(10_000)).unwrap());
    // An idempotent producer, so its state must come back from the checkpoint plus the rescan.
    for seq in 0..300 {
        assert_eq!(append(&p, &batch(3, 0, seq, 1, 1000 + seq as i64)).await, Ok(seq as i64));
    }
    p.checkpoint().unwrap();
    let ckpt_pos = p.log.lock().unwrap().segs.last().unwrap().size;
    for seq in 300..310 {
        append(&p, &batch(3, 0, seq, 1, 1000)).await.unwrap();
    }
    let active = p.log.lock().unwrap().segs.last().unwrap().base;
    drop(p);

    // Corrupt a byte in a sealed segment (before the checkpoint): a reopen must not even look at it.
    let first = seg_path(&dir, 0, "log");
    let mut bytes = fs::read(&first).unwrap();
    *bytes.last_mut().unwrap() ^= 1;
    fs::write(&first, &bytes).unwrap();
    // Torn tail after the checkpoint: truncated, the rest of the active segment re-indexed.
    let tail = seg_path(&dir, active, "log");
    let good = fs::metadata(&tail).unwrap().len();
    assert!(good > ckpt_pos);
    let mut f = OpenOptions::new().append(true).open(&tail).unwrap();
    f.write_all(&batch(3, 0, 310, 1, 1)[..40]).unwrap();
    drop(f);

    let p = Arc::new(Partition::open(&dir, cfg(10_000)).unwrap());
    assert_eq!(fs::metadata(&first).unwrap().len(), bytes.len() as u64); // untouched
    assert_eq!(fs::metadata(&tail).unwrap().len(), good);
    assert_eq!(p.offset_for(-1), (-1, 310));
    // Dedup works for batches before and after the checkpoint, and the sequence continues.
    assert_eq!(append(&p, &batch(3, 0, 309, 1, 1000)).await, Ok(309));
    assert_eq!(append(&p, &batch(3, 0, 305, 1, 1000)).await, Ok(305));
    assert_eq!(p.append(&batch(3, 0, 299, 1, 1000)), Err(OUT_OF_ORDER_SEQUENCE_NUMBER)); // outside the window
    assert_eq!(append(&p, &batch(3, 0, 310, 1, 1000)).await, Ok(310));
    drop(p);

    // Without a checkpoint everything is scanned, so the corruption is now found and the log
    // truncated there (Kafka does the same when it has no recovery point).
    fs::remove_file(dir.join(CHECKPOINT)).unwrap();
    let p = Arc::new(Partition::open(&dir, cfg(10_000)).unwrap());
    assert_eq!(files(&dir, "log"), vec![0]);
    assert!(p.offset_for(-1).1 < 300);
    fs::remove_dir_all(&dir).unwrap();
}

#[tokio::test]
async fn topic_configs_persist() {
    let dir = tmpdir("cfg");
    let store = Store::open(&dir).unwrap();
    let ms = |v: &str| vec![("retention.ms".to_string(), v.to_string())];
    assert!(store.create_topic_with_configs("bad", 1, &ms("-2")).is_err());
    assert!(store.create_topic_with_configs("bad", 1, &[("segment.bytes".into(), "100".into())]).is_err());
    assert!(store.create_topic_with_configs("bad", 1, &[("no.such".into(), "1".into())]).is_err());
    assert!(store.create_topic_with_configs("bad", 1, &[("min.cleanable.dirty.ratio".into(), "1.5".into())]).is_err());
    assert!(store.create_topic_with_configs("bad", 1, &[("max.compaction.lag.ms".into(), "0".into())]).is_err());
    let lags = [
        ("min.compaction.lag.ms".to_string(), "10".to_string()),
        ("max.compaction.lag.ms".to_string(), "5".to_string()),
    ];
    assert!(store.create_topic_with_configs("bad", 1, &lags).is_err()); // LogConfig.validateValues
    assert!(store.topic("bad").is_none());
    store.create_topic_with_configs("t", 2, &ms("60000")).unwrap();
    let get = |s: &Store, k: &str| s.topic_configs("t").unwrap().into_iter().find(|c| c.0 == k).unwrap();
    assert_eq!(get(&store, "retention.ms"), ("retention.ms".into(), "60000".into(), false));
    assert_eq!(get(&store, "segment.bytes"), ("segment.bytes".into(), "1073741824".into(), true));
    store
        .set_topic_configs(
            "t",
            &[
                ("retention.ms".into(), None),
                ("cleanup.policy".into(), Some("compact".into())),
                ("segment.bytes".into(), Some("1048576".into())),
            ],
        )
        .unwrap();
    assert!(store.set_topic_configs("t", &[("retention.bytes".into(), Some("x".into()))]).is_err());
    assert!(!store.partition("t", 1).unwrap().log.lock().unwrap().cfg.delete);
    store.add_partitions("t", 4).unwrap();
    assert!(store.add_partitions("t", 3).is_err());
    store.create_topic("gone", 1).unwrap();
    append(&store.partition("gone", 0).unwrap(), &batch(-1, -1, -1, 1, 1)).await.unwrap();
    store.delete_topic("gone").unwrap();
    assert!(store.delete_topic("gone").is_err());
    assert!(!dir.join("gone-0").exists());
    drop(store);

    let store = Store::open(&dir).unwrap();
    assert_eq!(store.topic("t").unwrap().partitions, 4);
    assert!(get(&store, "retention.ms").2);
    assert_eq!(get(&store, "cleanup.policy").1, "compact");
    assert_eq!(store.partition("t", 3).unwrap().log.lock().unwrap().cfg.segment_bytes, 1 << 20);
    assert!(store.topic("gone").is_none());
    // Same name again starts empty.
    store.create_topic("gone", 1).unwrap();
    assert_eq!(store.partition("gone", 0).unwrap().offset_for(-1), (-1, 0));
    fs::remove_dir_all(&dir).unwrap();
}

// ---------------------------------------------------------------------------
// Edge cases ported from Kafka's storage tests
// (reference/kafka/storage/src/test/java/org/apache/kafka/storage/internals/log/).

/// Test-only seam: make the next fsyncs fail (see `Partition::make_durable`).
pub(super) static FAIL_FSYNC: std::sync::atomic::AtomicBool = std::sync::atomic::AtomicBool::new(false);

/// Every (base offset, batch bytes) readable from `from`, following segment boundaries.
fn read_batches(p: &Partition, from: i64) -> Vec<(i64, Vec<u8>)> {
    let mut out = vec![];
    let mut off = from;
    loop {
        let (_, data) = p.read(off, 1 << 20, true).unwrap();
        if data.is_empty() {
            return out;
        }
        let mut at = 0;
        while at < data.len() {
            let len = 12 + i32_at(&data, at + 8) as usize;
            let b = data[at..at + len].to_vec();
            off = i64_at(&b, 0) + i32_at(&b, 23) as i64 + 1;
            out.push((i64_at(&b, 0), b));
            at += len;
        }
    }
}

/// LogSegmentTest.testReadOnEmptySegment, UnifiedLogTest.testLoadEmptyLog / testReadOutOfRange,
/// and ListOffsets on an empty log (UnifiedLog.fetchOffsetByTimestamp).
#[tokio::test]
async fn empty_log_reads_and_list_offsets() {
    let dir = tmpdir("empty");
    let p = Arc::new(Partition::open(&dir, cfg(10_000)).unwrap());
    assert_eq!(p.read(0, 1 << 20, true), Ok((0, Bytes::new())));
    assert_eq!(p.read(1, 1 << 20, true), Err(OFFSET_OUT_OF_RANGE));
    assert_eq!(p.read(-1, 1 << 20, true), Err(OFFSET_OUT_OF_RANGE));
    assert_eq!(p.read(i64::MAX, 1 << 20, true), Err(OFFSET_OUT_OF_RANGE));
    assert_eq!(p.read(i64::MIN, 1 << 20, true), Err(OFFSET_OUT_OF_RANGE));
    for (ts, want) in
        [(-1, (-1, 0)), (-2, (-1, 0)), (-4, (-1, 0)), (-3, (-1, -1)), (-5, (-1, -1)), (-6, (-1, -1)), (0, (-1, -1))]
    {
        assert_eq!(p.offset_for(ts), want, "timestamp {ts}");
    }
    drop(p);
    let p = Arc::new(Partition::open(&dir, cfg(10_000)).unwrap());
    assert_eq!(append(&p, &batch(-1, -1, -1, 1, 1)).await, Ok(0));
    fs::remove_dir_all(&dir).unwrap();
}

/// LogSegmentTest.testFindOffsetByTimestamp / testNonMonotonicTimestampForMultipleBatchesInMemoryRecords,
/// UnifiedLog.fetchOffsetByTimestamp special values on a non-empty log.
#[tokio::test]
async fn list_offsets_by_timestamp_edges() {
    let dir = tmpdir("ts");
    let p = Arc::new(Partition::open(&dir, cfg(10_000)).unwrap());
    for ts in [100, 50, 300, 200] {
        append(&p, &batch(-1, -1, -1, 1, ts)).await.unwrap();
    }
    // The first batch whose max timestamp is >= the target, in offset order (not timestamp order).
    assert_eq!(p.offset_for(60), (100, 0));
    assert_eq!(p.offset_for(100), (100, 0));
    assert_eq!(p.offset_for(150), (300, 2));
    assert_eq!(p.offset_for(300), (300, 2));
    assert_eq!(p.offset_for(301), (-1, -1));
    assert_eq!(p.offset_for(-3), (300, 2)); // MAX_TIMESTAMP
    assert_eq!(p.offset_for(-4), (-1, 0)); // EARLIEST_LOCAL
    assert_eq!(p.offset_for(-5), (-1, -1)); // LATEST_TIERED, no remote storage
    assert_eq!(p.offset_for(-6), (-1, -1)); // EARLIEST_PENDING_UPLOAD, no remote storage
    // Not yet durable: invisible to by-time lookups as well.
    // (ReplicaManager.fetchOffsetForTimestamp filters on the high watermark, so a newest max
    // timestamp that isn't durable yet hides MAX_TIMESTAMP too, as in Kafka.)
    let (_, target) = p.append(&batch(-1, -1, -1, 1, 999)).unwrap();
    assert_eq!(p.offset_for(-3), (-1, -1));
    assert_eq!(p.offset_for(400), (-1, -1));
    p.clone().make_durable(target).await;
    assert_eq!(p.offset_for(400), (999, 4));
    fs::remove_dir_all(&dir).unwrap();
}

/// LogSegmentTest.testFindOffsetByTimestamp at record level (FileRecords.searchForTimestamp) and
/// UnifiedLogTest.testFetchOffsetByTimestampWithMaxTimestampIncludesTimestamp: inside one batch with
/// records at 100, 300, 200, a lookup returns the first record at or after the time, not the batch
/// base; MAX_TIMESTAMP returns the record holding it. Compressed and LogAppendTime batches too, and
/// a log start moved inside the batch (DeleteRecords) hides the records below it.
#[tokio::test]
async fn list_offsets_by_timestamp_finds_the_record() {
    let recs = |deltas: &[i64]| {
        deltas.iter().enumerate().map(|(i, d)| validate::tests::record(i as i32, *d, None, b"v")).collect::<Vec<_>>()
    };
    for codec in [0, 1, 4] {
        let dir = tmpdir(&format!("ts-rec-{codec}"));
        let p = Arc::new(Partition::open(&dir, cfg(10_000)).unwrap());
        let mut b = validate::tests::encode(codec, -1, -1, -1, 100, &recs(&[0, 200, 100]));
        b[35..43].copy_from_slice(&300i64.to_be_bytes()); // max timestamp
        recrc(&mut b);
        append(&p, &b).await.unwrap();
        assert_eq!(p.offset_for(50), (100, 0), "codec {codec}");
        assert_eq!(p.offset_for(150), (300, 1), "codec {codec}");
        assert_eq!(p.offset_for(250), (300, 1), "codec {codec}");
        assert_eq!(p.offset_for(301), (-1, -1), "codec {codec}");
        assert_eq!(p.offset_for(-3), (300, 1), "codec {codec}");
        assert_eq!(p.advance_start(2, None), Ok(2));
        assert_eq!(p.offset_for(50), (200, 2), "codec {codec}: below the log start");
        assert_eq!(p.offset_for(250), (-1, -1), "codec {codec}: only below the log start");
        fs::remove_dir_all(&dir).unwrap();
    }
    // LogAppendTime: every record carries the time the broker stamped on the batch.
    let dir = tmpdir("ts-rec-append");
    let p = Arc::new(Partition::open(&dir, LogConfig { log_append_time: true, ..cfg(10_000) }).unwrap());
    let before = now_ms();
    append(&p, &validate::tests::encode(0, -1, -1, -1, 100, &recs(&[0, 200]))).await.unwrap();
    let (ts, off) = p.offset_for(150);
    assert!(ts >= before && off == 0, "({ts}, {off})");
    assert_eq!(p.offset_for(-3), (ts, 0));
    fs::remove_dir_all(&dir).unwrap();
}

fn recrc(b: &mut [u8]) {
    let crc = crc32c::crc32c(&b[21..]);
    b[17..21].copy_from_slice(&crc.to_be_bytes());
}

/// LogLoaderTest.testCorruptIndexRebuild, LogSegmentTest.testRecoveryFixesCorruptIndex /
/// testRecoveryFixesCorruptTimeIndex: sealed segments are trusted, but not index files that
/// fail the sanity check.
#[tokio::test]
async fn corrupt_index_files_are_rebuilt() {
    let dir = tmpdir("badidx");
    let p = Arc::new(Partition::open(&dir, cfg(10_000)).unwrap());
    fill(&p, 1000).await;
    drop(p);
    let bases = files(&dir, "log");
    // Offset index: an entry pointing past the end of the log file.
    let mut f = OpenOptions::new().append(true).open(seg_path(&dir, bases[0], "index")).unwrap();
    f.write_all(&[0, 0, 0, 1, 0xff, 0xff, 0xff, 0xf0]).unwrap();
    drop(f);
    // Time index: the last entry is older than the first.
    let ti = seg_path(&dir, bases[1], "timeindex");
    let mut t = fs::read(&ti).unwrap();
    let n = t.len();
    t[n - 12..n - 4].copy_from_slice(&0i64.to_be_bytes());
    fs::write(&ti, &t).unwrap();

    let p = Arc::new(Partition::open(&dir, cfg(10_000)).unwrap());
    for off in 0..1000 {
        let (_, data) = p.read(off, 1, true).unwrap();
        assert_eq!(i64_at(&data, 0), off, "offset {off}");
    }
    for off in [0, 133, 200, 999] {
        assert_eq!(p.offset_for(1000 + off), (1000 + off, off));
    }
    assert_eq!(fs::metadata(seg_path(&dir, bases[0], "index")).unwrap().len() % 8, 0);
    fs::remove_dir_all(&dir).unwrap();
}

/// LogLoaderTest.testIndexRebuild: deleted index files come back on load.
#[tokio::test]
async fn missing_index_files_are_rebuilt() {
    let dir = tmpdir("noidx");
    let p = Arc::new(Partition::open(&dir, cfg(10_000)).unwrap());
    fill(&p, 1000).await;
    drop(p);
    let bases = files(&dir, "log");
    let sizes: Vec<u64> = bases.iter().map(|b| fs::metadata(seg_path(&dir, *b, "index")).unwrap().len()).collect();
    for b in &bases[..bases.len() - 1] {
        fs::remove_file(seg_path(&dir, *b, "index")).unwrap();
        fs::remove_file(seg_path(&dir, *b, "timeindex")).unwrap();
    }
    let p = Arc::new(Partition::open(&dir, cfg(10_000)).unwrap());
    for (b, size) in bases.iter().zip(&sizes) {
        assert_eq!(fs::metadata(seg_path(&dir, *b, "index")).unwrap().len(), *size, "segment {b}");
        assert!(fs::metadata(seg_path(&dir, *b, "timeindex")).unwrap().len() > 0);
    }
    assert_eq!(p.offset_for(1000 + 345), (1345, 345));
    assert_eq!(p.offset_for(-3), (1999, 999));
    assert_eq!(i64_at(&p.read(512, 1, true).unwrap().1, 0), 512);
    fs::remove_dir_all(&dir).unwrap();
}

/// LogLoaderTest.testBogusIndexSegmentsAreRemoved / testOpenDeletesObsoleteFiles.
#[tokio::test]
async fn stray_index_files_are_removed() {
    let dir = tmpdir("stray");
    let p = Arc::new(Partition::open(&dir, cfg(10_000)).unwrap());
    fill(&p, 10).await;
    drop(p);
    for ext in ["index", "timeindex"] {
        fs::write(seg_path(&dir, 5, ext), [1u8; 24]).unwrap();
    }
    let p = Arc::new(Partition::open(&dir, cfg(10_000)).unwrap());
    assert_eq!(files(&dir, "index"), vec![0]);
    assert_eq!(files(&dir, "timeindex"), vec![0]);
    assert_eq!(p.offset_for(-1), (-1, 10));
    fs::remove_dir_all(&dir).unwrap();
}

/// ProducerStateManagerTest.testLoadFromEmptySnapshotFile / testLoadFromTruncatedSnapshotFile /
/// testLoadFromCorruptSnapshotFile: a bad checkpoint means a full scan, never lost producer state.
#[tokio::test]
async fn unusable_checkpoint_falls_back_to_full_scan() {
    let dir = tmpdir("badckpt");
    let p = Arc::new(Partition::open(&dir, cfg(10_000)).unwrap());
    for seq in 0..10 {
        append(&p, &batch(4, 0, seq, 1, 1000)).await.unwrap();
    }
    p.checkpoint().unwrap();
    drop(p);
    let good = fs::read(dir.join(CHECKPOINT)).unwrap();
    let mut flipped = good.clone();
    flipped[3] ^= 0x10;
    for (what, bytes) in [("empty", vec![]), ("truncated", good[..good.len() / 2].to_vec()), ("flipped", flipped)] {
        fs::write(dir.join(CHECKPOINT), &bytes).unwrap();
        let p = Arc::new(Partition::open(&dir, cfg(10_000)).unwrap());
        assert_eq!(p.offset_for(-1), (-1, 10), "{what}");
        assert_eq!(append(&p, &batch(4, 0, 9, 1, 1000)).await, Ok(9), "{what}: dedup from the rescanned log");
        assert_eq!(p.append(&batch(4, 0, 11, 1, 1000)), Err(OUT_OF_ORDER_SEQUENCE_NUMBER), "{what}");
        drop(p);
        assert_ne!(fs::read(dir.join(CHECKPOINT)).unwrap(), bytes, "{what}: rewritten");
    }
    fs::remove_dir_all(&dir).unwrap();
}

/// LogLoaderTest.testLogRecoversToCorrectOffset: a checkpoint naming a position past the end of
/// the log (file truncated behind our back), or a segment that is gone, is ignored.
#[tokio::test]
async fn checkpoint_past_log_end_is_ignored() {
    let dir = tmpdir("ckptend");
    let p = Arc::new(Partition::open(&dir, cfg(1 << 20)).unwrap());
    fill(&p, 20).await;
    p.checkpoint().unwrap();
    drop(p);
    let log = seg_path(&dir, 0, "log");
    let f = OpenOptions::new().write(true).open(&log).unwrap();
    f.set_len(10 * 75).unwrap();
    drop(f);
    let p = Arc::new(Partition::open(&dir, cfg(1 << 20)).unwrap());
    assert_eq!(p.offset_for(-1), (-1, 10));
    assert_eq!(append(&p, &batch(-1, -1, -1, 1, 5)).await, Ok(10));
    drop(p);

    // A checkpoint for a segment that no longer exists.
    let p = Arc::new(Partition::open(&dir, cfg(1 << 20)).unwrap());
    let other = encode_checkpoint(&p.log.lock().unwrap());
    drop(p);
    let mut c = decode_checkpoint(&other, 0).unwrap();
    c.base = 5;
    let mut ghost = vec![1u8];
    for v in [c.next, c.base, c.pos as i64, c.max_ts, c.max_ts_off] {
        ghost.extend(v.to_be_bytes());
    }
    ghost.extend(0u32.to_be_bytes());
    let crc = crc32c::crc32c(&ghost);
    ghost.extend(crc.to_be_bytes());
    fs::write(dir.join(CHECKPOINT), &ghost).unwrap();
    let p = Arc::new(Partition::open(&dir, cfg(1 << 20)).unwrap());
    assert_eq!(p.offset_for(-1), (-1, 11));
    fs::remove_dir_all(&dir).unwrap();
}

/// LogLoaderTest.testCorruptLog / LogLoader.recoverLog: corruption in a segment truncates it there
/// and deletes every later segment; appends continue at the first lost offset.
#[tokio::test]
async fn corruption_mid_log_truncates_and_drops_later_segments() {
    let dir = tmpdir("midcorrupt");
    let p = Arc::new(Partition::open(&dir, cfg(10_000)).unwrap());
    fill(&p, 500).await;
    drop(p);
    let bases = files(&dir, "log");
    assert!(bases.len() >= 3, "{bases:?}");
    fs::remove_file(dir.join(CHECKPOINT)).unwrap();
    // Flip a byte inside the 10th batch of the second segment.
    let seg = seg_path(&dir, bases[1], "log");
    let mut bytes = fs::read(&seg).unwrap();
    bytes[9 * 75 + 70] ^= 1;
    fs::write(&seg, &bytes).unwrap();

    let p = Arc::new(Partition::open(&dir, cfg(10_000)).unwrap());
    let lost = bases[1] + 9;
    assert_eq!(files(&dir, "log"), bases[..2].to_vec());
    assert_eq!(fs::metadata(&seg).unwrap().len(), 9 * 75);
    assert_eq!(p.offset_for(-1), (-1, lost));
    let got: Vec<i64> = read_batches(&p, 0).iter().map(|b| b.0).collect();
    assert_eq!(got, (0..lost).collect::<Vec<_>>());
    assert_eq!(append(&p, &batch(-1, -1, -1, 1, 5)).await, Ok(lost));
    fs::remove_dir_all(&dir).unwrap();
}

/// LogLoaderTest.testRecoverWithEmptyActiveSegment.
#[tokio::test]
async fn empty_active_segment_recovers() {
    let dir = tmpdir("emptyactive");
    let p = Arc::new(Partition::open(&dir, cfg(10_000)).unwrap());
    fill(&p, 10).await;
    p.roll(&mut p.log.lock().unwrap()).unwrap();
    drop(p);
    fs::remove_file(dir.join(CHECKPOINT)).unwrap();
    let p = Arc::new(Partition::open(&dir, cfg(10_000)).unwrap());
    assert_eq!(files(&dir, "log"), vec![0, 10]);
    assert_eq!((p.offset_for(-2), p.offset_for(-1)), ((-1, 0), (-1, 10)));
    assert_eq!(append(&p, &batch(-1, -1, -1, 1, 5)).await, Ok(10));
    assert_eq!(read_batches(&p, 0).len(), 11);
    fs::remove_dir_all(&dir).unwrap();
}

/// ProducerStateManagerTest.testProducerSequenceWrapAround / testProducerSequenceWithWrapAroundBatchRecord /
/// testProducerSequenceInvalidWrapAround.
#[tokio::test]
async fn producer_sequence_wraps_around() {
    let dir = tmpdir("wrap");
    let p = Arc::new(Partition::open(&dir, cfg(1 << 20)).unwrap());
    append(&p, &batch(-1, -1, -1, 1, 1)).await.unwrap(); // log no longer empty
    assert_eq!(append(&p, &batch(5, 0, i32::MAX - 1, 1, 1)).await, Ok(1));
    assert_eq!(append(&p, &batch(5, 0, i32::MAX, 2, 1)).await, Ok(2)); // last sequence wraps to 0
    assert_eq!(append(&p, &batch(5, 0, i32::MAX, 2, 1)).await, Ok(2)); // duplicate across the wrap
    assert_eq!(p.append(&batch(5, 0, 0, 1, 1)), Err(OUT_OF_ORDER_SEQUENCE_NUMBER));
    assert_eq!(append(&p, &batch(5, 0, 1, 1, 1)).await, Ok(4));
    assert_eq!(p.append(&batch(5, 0, i32::MAX, 1, 1)), Err(OUT_OF_ORDER_SEQUENCE_NUMBER));
    fs::remove_dir_all(&dir).unwrap();
}

/// ProducerStateManagerTest.testRejectNonZeroFirstSequenceWithEmptyStateOnEmptyLog /
/// testAllowNonZeroFirstSequenceWithEmptyStateOnNonEmptyLog, UnifiedLogTest.testRejectOutOfOrderFirstRequestOnNewlyCreatedLog
/// / testNonZeroFirstSequenceAcceptedAfterProducerStateExpiration, and a duplicate that only
/// matches the first sequence (ProducerStateEntry.findDuplicateBatch needs both ends).
#[tokio::test]
async fn unknown_producer_and_duplicate_rules() {
    let dir = tmpdir("unknownpid");
    let p = Arc::new(Partition::open(&dir, cfg(1 << 20)).unwrap());
    assert_eq!(p.append(&batch(3, 0, 5, 1, 1)), Err(OUT_OF_ORDER_SEQUENCE_NUMBER)); // empty log
    assert_eq!(append(&p, &batch(3, 0, 0, 2, 1)).await, Ok(0));
    assert_eq!(p.append(&batch(3, 0, 0, 3, 1)), Err(OUT_OF_ORDER_SEQUENCE_NUMBER)); // same first seq, other count
    assert_eq!(append(&p, &batch(4, 0, 7, 1, 1)).await, Ok(2)); // unknown producer, non-empty log
    assert_eq!(p.append(&batch(4, 0, 9, 1, 1)), Err(OUT_OF_ORDER_SEQUENCE_NUMBER));
    assert_eq!(append(&p, &batch(4, 0, 8, 1, 1)).await, Ok(3));
    // An older epoch is fenced even with an in-order sequence; a newer one must restart at 0.
    assert_eq!(append(&p, &batch(4, 3, 0, 1, 1)).await, Ok(4));
    assert_eq!(p.append(&batch(4, 2, 1, 1, 1)), Err(INVALID_PRODUCER_EPOCH));
    assert_eq!(p.append(&batch(4, 4, 1, 1, 1)), Err(OUT_OF_ORDER_SEQUENCE_NUMBER));
    // Batches older than the dedup window (5 per producer) are out of order, not duplicates.
    for seq in 1..=5 {
        append(&p, &batch(4, 3, seq, 1, 1)).await.unwrap();
    }
    assert_eq!(p.append(&batch(4, 3, 0, 1, 1)), Err(OUT_OF_ORDER_SEQUENCE_NUMBER));
    assert_eq!(append(&p, &batch(4, 3, 1, 1, 1)).await, Ok(5));
    fs::remove_dir_all(&dir).unwrap();
}

/// UnifiedLogTest.shouldDeleteTimeBasedSegmentsReadyToBeDeleted / shouldNotDeleteTimeBasedSegmentsWhenNoneReadyToBeDeleted /
/// shouldNotDeleteSegmentsWhenPolicyDoesNotIncludeDelete / shouldDeleteSegmentsReadyToBeDeletedWhenCleanupPolicyIsCompactAndDelete /
/// shouldDeleteSizeBasedSegments / shouldNotDeleteSizeBasedSegmentsWhenUnderRetentionSize /
/// shouldNotDeleteLocalLogSegmentsWithFutureTimestampWhenLastModifiedWithinRetention.
#[tokio::test]
async fn retention_boundaries() {
    let dir = tmpdir("retedge");
    let p = Arc::new(Partition::open(&dir, cfg(10_000)).unwrap());
    fill(&p, 300).await; // timestamps 1000..1299, 133 batches per segment
    let first_max = p.log.lock().unwrap().segs[0].max_ts;
    assert_eq!(first_max, 1132);
    // retention.ms: a segment exactly retention.ms old stays; one ms older goes.
    p.log.lock().unwrap().cfg.retention_ms = 1000;
    assert_eq!(p.retain(first_max + 1000, false).unwrap(), 0);
    assert_eq!(p.retain(500, false).unwrap(), 0); // timestamps in the future of `now`: never deleted
    // compact-only keeps everything; compact,delete deletes.
    p.log.lock().unwrap().cfg.delete = false;
    assert_eq!(p.retain(first_max + 1001, false).unwrap(), 0);
    p.log.lock().unwrap().cfg.compact = true;
    p.log.lock().unwrap().cfg.delete = true;
    assert_eq!(p.retain(first_max + 1001, false).unwrap(), 1);
    assert_eq!(p.log_start(), 133);

    // retention.bytes: under the limit nothing goes; 0 deletes everything, leaving an empty
    // active segment at the end of the log.
    let mut log = p.log.lock().unwrap();
    log.cfg.retention_ms = -1;
    log.cfg.retention_bytes = log.segs.iter().map(|s| s.size as i64).sum();
    drop(log);
    assert_eq!(p.retain(now_ms(), false).unwrap(), 0);
    p.log.lock().unwrap().cfg.retention_bytes = 0;
    assert!(p.retain(now_ms(), false).unwrap() >= 2);
    assert_eq!((p.log_start(), p.offset_for(-1)), (300, (-1, 300)));
    assert_eq!(files(&dir, "log"), vec![300]);
    assert_eq!(p.retain(now_ms(), false).unwrap(), 0); // never the empty active segment
    fs::remove_dir_all(&dir).unwrap();
}

/// UnifiedLogTest.shouldDeleteLocalLogSegmentsWithFutureTimestampBasedOnLastModifiedTime: a
/// segment without timestamps ages by the file's mtime.
#[tokio::test]
async fn retention_without_timestamps_uses_mtime() {
    let dir = tmpdir("mtime");
    let p = Arc::new(Partition::open(&dir, cfg(10_000)).unwrap());
    for _ in 0..200 {
        append(&p, &batch(-1, -1, -1, 1, -1)).await.unwrap();
    }
    p.log.lock().unwrap().cfg.retention_ms = 60_000;
    assert_eq!(p.retain(now_ms(), false).unwrap(), 0); // just written
    let old = SystemTime::now() - Duration::from_secs(3600);
    File::open(seg_path(&dir, 0, "log")).unwrap().set_modified(old).unwrap();
    assert_eq!(p.retain(now_ms(), false).unwrap(), 1);
    assert_eq!(p.log_start(), 133);
    fs::remove_dir_all(&dir).unwrap();
}

/// UnifiedLogTest.testTimeBasedLogRollDuringAppend / testSizeBasedLogRoll, LogSegment.shouldRoll.
#[tokio::test]
async fn segments_roll_by_time_and_size() {
    let dir = tmpdir("rollms");
    let p = Arc::new(Partition::open(&dir, LogConfig { segment_ms: 100, ..cfg(1 << 20) }).unwrap());
    for ts in [1000, 1050, 1100, 1101, 1300] {
        append(&p, &batch(-1, -1, -1, 1, ts)).await.unwrap();
    }
    // 1101 - 1000 > 100 rolls; 1100 - 1000 does not.
    assert_eq!(files(&dir, "log"), vec![0, 3, 4]);
    drop(p);
    // A batch that exactly fills segment.bytes stays; the next one rolls.
    let dir2 = tmpdir("rollsize");
    let p = Arc::new(Partition::open(&dir2, cfg(150)).unwrap());
    fill(&p, 3).await;
    assert_eq!(files(&dir2, "log"), vec![0, 2]);
    fs::remove_dir_all(&dir).unwrap();
    fs::remove_dir_all(&dir2).unwrap();
}

/// UnifiedLog.deleteLogStartOffsetBreachedSegments (testLogDeletionAfterDeleteRecords,
/// shouldDeleteStartOffsetBreachedSegmentsWhenPolicyDoesNotIncludeDelete): whole segments only,
/// never the active one, never past the high watermark.
#[tokio::test]
async fn delete_before_keeps_active_segment_and_unacked_data() {
    let dir = tmpdir("delbefore");
    let store = Store::open(&dir).unwrap();
    store.create_topic_with_configs("t", 1, &[("cleanup.policy".into(), "".into())]).unwrap(); // no retention
    let p = store.partition("t", 0).unwrap();
    p.log.lock().unwrap().cfg.segment_bytes = 10_000;
    for i in 0..300 {
        append(&p, &batch(-1, -1, -1, 1, 1000 + i)).await.unwrap();
    }
    assert_eq!(store.delete_before("t", 0, 132).unwrap(), 0); // offset inside the first segment
    assert_eq!(store.delete_before("t", 0, 133).unwrap(), 1);
    assert_eq!(p.log_start(), 133);
    let (_, target) = p.append(&batch(-1, -1, -1, 1, 1)).unwrap();
    assert_eq!(store.delete_before("t", 0, i64::MAX).unwrap(), 1); // stops at the active segment
    assert_eq!(p.log_start(), 266);
    p.clone().make_durable(target).await;
    assert_eq!(store.delete_before("t", 0, i64::MAX).unwrap(), 0);
    assert_eq!(store.delete_before("nope", 0, 5).unwrap(), 0);
    assert_eq!(store.delete_before("t", 7, 5).unwrap(), 0);
    fs::remove_dir_all(&dir).unwrap();
}

/// UnifiedLogTest.testMessageSizeCheck / LogValidatorTest zero-size records: empty and null keys
/// and values round-trip; a ~1 MiB record fits the default max.message.bytes.
#[tokio::test]
async fn zero_size_and_large_records_roundtrip() {
    let dir = tmpdir("sizes");
    let p = Arc::new(Partition::open(&dir, LogConfig::new(&BTreeMap::new())).unwrap());
    let empty = validate::tests::encode(0, -1, -1, -1, 1, &[validate::tests::record(0, 0, Some(b""), b"")]);
    let null = validate::tests::encode(0, -1, -1, -1, 1, &[validate::tests::record(0, 0, None, b"")]);
    let big_value = vec![0xabu8; 1_048_500];
    let big = validate::tests::encode(1, -1, -1, -1, 1, &[validate::tests::record(0, 0, Some(b"k"), &big_value)]);
    for (i, b) in [&empty, &null, &big].into_iter().enumerate() {
        assert_eq!(append(&p, b).await, Ok(i as i64));
    }
    let got = read_batches(&p, 0);
    assert_eq!(got.len(), 3);
    for (i, b) in [&empty, &null, &big].into_iter().enumerate() {
        assert_eq!(&got[i].1[8..], &b[8..], "batch {i} stored as received");
    }
    fs::remove_dir_all(&dir).unwrap();
}

/// Produce request with no records, null records, or a record batch for an unknown partition
/// (ProduceRequest.validateRecords, ReplicaManager.appendToLocalLog).
#[tokio::test]
async fn produce_request_edges() {
    use kafka_protocol::messages::produce_request::{PartitionProduceData, TopicProduceData};
    let dir = tmpdir("produce");
    let b = broker(&dir);
    b.store.create_topic("t", 1).unwrap();
    let req = |records: Option<Bytes>, index: i32, acks: i16| {
        ProduceRequest::default().with_acks(acks).with_topic_data(vec![
            TopicProduceData::default()
                .with_name(TopicName("t".into()))
                .with_partition_data(vec![PartitionProduceData::default().with_index(index).with_records(records)]),
        ])
    };
    let code = |r: ProduceResponse| r.responses[0].partition_responses[0].error_code;
    let one = Bytes::from(batch(-1, -1, -1, 1, 1));
    assert_eq!(code(produce(&b, req(None, 0, -1), 9).await), INVALID_RECORD);
    assert_eq!(code(produce(&b, req(Some(Bytes::new()), 0, -1), 9).await), INVALID_RECORD);
    assert_eq!(code(produce(&b, req(Some(one.clone()), 1, -1), 9).await), UNKNOWN_TOPIC_OR_PARTITION);
    assert_eq!(code(produce(&b, req(Some(one.clone()), -1, -1), 9).await), UNKNOWN_TOPIC_OR_PARTITION);
    assert_eq!(code(produce(&b, req(Some(one.clone()), 0, 2), 9).await), INVALID_REQUIRED_ACKS);
    assert_eq!(code(produce(&b, req(Some(one.clone()), 0, 0), 9).await), 0);
    assert_eq!(code(produce(&b, req(Some(one), 0, 1), 9).await), 0);
    let _ = fs::remove_dir_all(&dir);
}

/// A waiting fetch wakes only for the partitions it reads (Kafka's DelayedFetch is keyed by
/// partition): an append to topic a leaves a fetch on b asleep, an append to b answers it.
#[tokio::test]
async fn fetch_waits_on_its_own_partitions() {
    use futures_util::FutureExt;
    use kafka_protocol::messages::fetch_request::{FetchPartition, FetchTopic};
    use kafka_protocol::messages::produce_request::{PartitionProduceData, TopicProduceData};
    let dir = tmpdir("fetch-wake");
    let b = broker(&dir);
    b.store.create_topic("a", 1).unwrap();
    b.store.create_topic("b", 1).unwrap();
    let to = |topic: &'static str| {
        ProduceRequest::default().with_acks(1).with_topic_data(vec![
            TopicProduceData::default().with_name(TopicName(topic.into())).with_partition_data(vec![
                PartitionProduceData::default().with_index(0).with_records(Some(Bytes::from(batch(-1, -1, -1, 1, 1)))),
            ]),
        ])
    };
    let code = |r: ProduceResponse| r.responses[0].partition_responses[0].error_code;

    let on_b = b.store.partition("b", 0).unwrap();
    let woken = on_b.readable.notified();
    tokio::pin!(woken);
    woken.as_mut().enable();
    assert_eq!(code(produce(&b, to("a"), 9).await), 0);
    assert!(woken.as_mut().now_or_never().is_none(), "an append to a woke the fetches waiting on b");

    let req =
        FetchRequest::default().with_max_wait_ms(30_000).with_min_bytes(1).with_max_bytes(1 << 20).with_topics(vec![
            FetchTopic::default().with_topic(TopicName("b".into())).with_partitions(vec![
                FetchPartition::default().with_partition(0).with_fetch_offset(0).with_partition_max_bytes(1 << 20),
            ]),
        ]);
    let started = std::time::Instant::now();
    let waiting = tokio::spawn({
        let b = b.clone();
        async move { fetch(&b, req, 12).await }
    });
    tokio::time::sleep(Duration::from_millis(100)).await;
    assert!(!waiting.is_finished(), "nothing to read on b yet");
    assert_eq!(code(produce(&b, to("b"), 9).await), 0);
    let resp = waiting.await.unwrap();
    assert!(!resp.responses[0].partitions[0].records.as_ref().unwrap().is_empty());
    assert!(started.elapsed() < Duration::from_secs(10), "answered by the append, not max_wait");
    drop(b);
    let _ = fs::remove_dir_all(&dir);
}

fn broker(dir: &Path) -> Arc<Broker> {
    Arc::new(Broker {
        store: Store::open(dir).unwrap(),
        groups: crate::group::Coordinator::open(dir).unwrap(),
        txn: crate::txn::Coordinator::open(dir).unwrap(),
        node_id: 0,
        host: "localhost".into(),
        port: 9092,
        listeners: vec![],
        default_partitions: 1,
        cluster: None,
    })
}

/// Kafka's ConsumerGroupCommandTest reports lag for committed groups using ListOffsets.
#[tokio::test]
async fn standalone_metrics_report_lag_and_health() {
    use crate::group::offsets::Committed;
    use crate::metrics::prometheus;

    let dir = tmpdir("standalone-metrics");
    let b = broker(&dir);
    let sample = |s: &str, line: &str| assert!(s.lines().any(|actual| actual == line), "missing {line}");
    let empty = prometheus(&b, Duration::ZERO, 0).await.unwrap();
    sample(&empty, "vayu_leader_partitions{node_id=\"0\"} 0");
    sample(&empty, "vayu_offline_partitions 0");
    sample(&empty, "vayu_under_replicated_partitions 0");
    sample(&empty, "vayu_consumer_group_lag_truncated 0");
    assert!(!empty.contains("vayu_consumer_group_lag{"));
    assert!(empty.lines().any(|line| line.starts_with("vayu_disk_free_bytes ")));

    let id = b.store.create_topic("metrics-test", 3).unwrap().id;
    let p = b.store.partition("metrics-test", 0).unwrap();
    append(&p, &batch(-1, -1, -1, 5, 1)).await.unwrap();
    let offline = b.store.partition("metrics-test", 2).unwrap();
    offline.log.lock().unwrap().offline = true;
    let commit = |topic: &str, p, offset| {
        (topic.to_string(), p, Committed { offset, leader_epoch: -1, metadata: String::new(), topic_id: Some(id) })
    };
    b.groups
        .offsets()
        .commit(
            "odd\"\\\ngroup",
            vec![
                commit("metrics-test", 0, 1),
                commit("metrics-test", 1, 4),
                commit("metrics-test", 2, 0),
                commit("metrics-test", 3, 0),
                commit("missing", 0, 0),
            ],
        )
        .await
        .unwrap();
    b.groups.offsets().txn_commit(12, 0, "pending", vec![commit("metrics-test", 0, 1)]).await.unwrap();
    drop(crate::metrics::RequestTimer::start(ApiKey::Produce as i16));
    let running = prometheus(&b, Duration::from_secs(5), 123).await.unwrap();
    check_dashboard(&running);
    sample(&running, "vayu_leader_partitions{node_id=\"0\"} 2");
    sample(&running, "vayu_partition_offline{topic=\"metrics-test\",partition=\"2\"} 1");
    sample(&running, "vayu_partition_under_replicated{topic=\"metrics-test\",partition=\"0\"} 0");
    sample(&running, "vayu_offline_partitions 1");
    sample(&running, "vayu_uptime_seconds 5");
    sample(&running, "vayu_data_dir_bytes 123");
    sample(&running, r#"vayu_consumer_group_lag{group="odd\"\\\ngroup",topic="metrics-test",partition="0"} 4"#);
    sample(&running, r#"vayu_consumer_group_lag{group="odd\"\\\ngroup",topic="metrics-test",partition="1"} 0"#);
    assert_eq!(running.lines().filter(|line| line.starts_with("vayu_consumer_group_lag{")).count(), 2);
    drop((p, offline, b));

    let restarted = broker(&dir);
    let after = prometheus(&restarted, Duration::ZERO, 123).await.unwrap();
    sample(&after, "vayu_offline_partitions 0");
    sample(&after, "vayu_leader_partitions{node_id=\"0\"} 3");
    sample(&after, r#"vayu_consumer_group_lag{group="odd\"\\\ngroup",topic="metrics-test",partition="0"} 4"#);
    assert!(!after.contains("metrics-live"));
    fs::remove_dir_all(&dir).unwrap();
    assert!(
        !prometheus(&restarted, Duration::ZERO, 0)
            .await
            .unwrap()
            .lines()
            .any(|line| line.starts_with("vayu_disk_free_bytes "))
    );
}

/// Verify the dashboard against the same exposition consumed by Prometheus. Only up,
/// instance and job come from Prometheus itself.
fn check_dashboard(scrape: &str) {
    use std::collections::BTreeSet;
    let mut help = BTreeSet::new();
    let mut types = BTreeMap::new();
    let mut samples = BTreeSet::new();
    let mut labels = BTreeMap::new();
    for line in scrape.lines() {
        if let Some(doc) = line.strip_prefix("# HELP ") {
            let (name, text) = doc.split_once(' ').unwrap();
            assert!(!text.is_empty() && help.insert(name));
        } else if let Some(ty) = line.strip_prefix("# TYPE ") {
            let (name, kind) = ty.split_once(' ').unwrap();
            assert!(name.starts_with("vayu_") && help.contains(name));
            assert_eq!(name.ends_with("_total"), kind == "counter", "{name}");
            assert!(types.insert(name, kind).is_none());
        } else {
            let (series, value) = line.rsplit_once(' ').unwrap();
            assert!(samples.insert(series), "duplicate {series}");
            assert!(value.parse::<f64>().unwrap().is_finite());
            let (name, keys) = series.split_once('{').unwrap_or((series, ""));
            if !types.contains_key(name) {
                let (base, suffix) = name.rsplit_once('_').unwrap();
                assert!(matches!(suffix, "bucket" | "sum" | "count"));
                assert_eq!(types[base], "histogram");
                assert!(base.ends_with("_seconds"));
            }
            let keys: BTreeSet<_> = keys.split(',').filter_map(|kv| kv.split_once('=').map(|(k, _)| k)).collect();
            assert!(keys.is_disjoint(&BTreeSet::from(["client_id", "offset", "principal"])));
            assert_eq!(labels.entry(name).or_insert(keys.clone()), &keys);
        }
    }
    assert_eq!(help.len(), types.len());
    let dashboard: serde_json::Value =
        serde_json::from_str(include_str!("../../deploy/grafana/vayumq-overview.json")).unwrap();
    let variables = &dashboard["templating"]["list"];
    assert_eq!(variables[0]["type"], "datasource");
    assert_eq!(variables[0]["query"], "prometheus");
    assert_eq!(variables[0]["name"], "prometheus");
    let ds = serde_json::json!({"type": "prometheus", "uid": "${prometheus}"});
    assert_eq!(variables[1]["datasource"], ds);
    assert_eq!(variables[1]["query"]["query"], "label_values(vayu_up, job)");
    assert!(labels.contains_key("vayu_up"));
    let panels = dashboard["panels"].as_array().unwrap();
    assert!(!panels.is_empty());
    let mut ids = BTreeSet::new();
    for panel in panels {
        assert!(ids.insert(panel["id"].as_u64().unwrap()));
        assert_eq!(panel["datasource"], ds);
        let targets = panel["targets"].as_array().unwrap();
        assert!(!targets.is_empty());
        for target in targets {
            assert_eq!(target["datasource"], ds);
            let expr = target["expr"].as_str().unwrap();
            let (prefix, selector) = expr.split_once('{').unwrap();
            assert!(selector.starts_with(r#"job="$job"}"#), "{expr}");
            let name = prefix.rsplit('(').next().unwrap();
            if name == "up" {
                continue;
            }
            let keys = labels.get(name).unwrap_or_else(|| panic!("missing metric in {expr}"));
            let counter = name.ends_with("_bucket") || types[name] == "counter";
            assert_eq!(expr.contains(&format!("rate({name}{{")), counter, "{expr}");
            assert_eq!(expr.contains("[$__rate_interval]"), counter, "{expr}");
            for group in expr.split("by (").skip(1) {
                for key in group.split_once(')').unwrap().0.split(',') {
                    assert!(keys.contains(key.trim()), "missing {key} in {expr}");
                }
            }
            for part in target["legendFormat"].as_str().unwrap().split("{{").skip(1) {
                let key = part.split_once("}}").unwrap().0;
                assert!(key == "instance" || keys.contains(key), "{key} in {expr}");
            }
        }
    }
}

/// Kafka ReplicaManagerTest: topic removal drops all partition metrics. Interrupt deletion
/// before the offsets tombstone, as can happen after SIGKILL or with replicated offsets.
#[tokio::test]
async fn recreated_topic_never_reuses_lag_or_counters() {
    use crate::group::offsets::Committed;
    use crate::metrics::prometheus;
    let dir = tmpdir("recreate-metrics");
    let b = broker(&dir);
    let old = b.store.create_topic("gone", 2).unwrap().id;
    let entry =
        |id| ("gone".into(), 0, Committed { offset: 0, leader_epoch: -1, metadata: String::new(), topic_id: Some(id) });
    b.groups.offsets().commit("g", vec![entry(old)]).await.unwrap();
    let req = crate::client::produce_request("gone", vec![(0, Bytes::from(batch(-1, -1, -1, 3, 1)))], -1);
    assert_eq!(produce(&b, req, 9).await.responses[0].partition_responses[0].error_code, 0);
    let before = prometheus(&b, Duration::ZERO, 0).await.unwrap();
    let count = |id, n| format!(r#"vayu_topic_messages_in_total{{topic="gone",topic_id="{id}"}} {n}"#);
    assert!(before.contains(&count(old, 3)));
    assert!(before.contains(r#"vayu_consumer_group_lag{group="g",topic="gone",partition="0"} 3"#));
    b.store.add_partitions("gone", 3).unwrap();
    assert!(prometheus(&b, Duration::ZERO, 0).await.unwrap().contains(&count(old, 3)));
    b.store.delete_topic("gone").unwrap();
    let deleted = prometheus(&b, Duration::ZERO, 0).await.unwrap();
    assert!(!deleted.contains("gone"));
    assert!(deleted.contains("vayu_leader_partitions{node_id=\"0\"} 0"));
    drop(b);
    let b = broker(&dir);
    let new = b.store.create_topic("gone", 1).unwrap().id;
    let recreated = prometheus(&b, Duration::ZERO, 0).await.unwrap();
    assert!(!recreated.contains(&old.to_string()));
    assert!(!recreated.contains("vayu_consumer_group_lag{"));
    assert!(recreated.contains(&count(new, 0)));
    b.groups.offsets().commit("g", vec![entry(new)]).await.unwrap();
    assert!(prometheus(&b, Duration::ZERO, 0).await.unwrap().contains("vayu_consumer_group_lag{"));
    b.groups.offsets().delete_group("g").await.unwrap();
    assert!(!prometheus(&b, Duration::ZERO, 0).await.unwrap().contains("vayu_consumer_group_lag{"));
    fs::remove_dir_all(dir).unwrap();
}

/// A client that disconnects right after sending a produce drops its reply future; the append
/// must still become durable and visible (Kafka's appends don't depend on the connection).
#[tokio::test]
async fn produce_survives_client_going_away() {
    let dir = tmpdir("gone");
    let b = broker(&dir);
    b.store.create_topic("t", 1).unwrap();
    let req = crate::client::produce_request("t", vec![(0, Bytes::from(batch(-1, -1, -1, 1, 1)))], -1);
    drop(produce(&b, req, 9)); // appended, reply never awaited
    let p = b.store.partition("t", 0).unwrap();
    for _ in 0..100 {
        if p.read(0, 1 << 20, true).unwrap().0 == 1 {
            break;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    assert_eq!(p.read(0, 1 << 20, true).unwrap().0, 1, "high watermark advanced without the client");
    let _ = fs::remove_dir_all(&dir);
}

/// A child test process: runs only when the parent test set `VAYU_CHILD` to its name.
fn child_mode(name: &str) -> Option<PathBuf> {
    (std::env::var("VAYU_CHILD").ok()? == name).then(|| PathBuf::from(std::env::var("VAYU_CHILD_DIR").unwrap()))
}

/// Runs test `name` of this binary in a child process under `sh` with the given prelude (ulimits).
fn run_child(name: &str, dir: &Path, prelude: &str) -> std::process::Output {
    let exe = std::env::current_exe().unwrap();
    std::process::Command::new("sh")
        .arg("-c")
        .arg(format!("{prelude}; exec \"$0\" --exact {name} --ignored --nocapture --test-threads=1"))
        .arg(exe)
        .env("VAYU_CHILD", name)
        .env("VAYU_CHILD_DIR", dir)
        .output()
        .unwrap()
}

/// LogLoaderTest / OffsetMetadataManagerTest.testReplay: a fresh process must recover
/// committed lag and omit the topic deleted immediately before a hard stop.
#[tokio::test]
async fn metrics_after_sigkill() {
    use std::os::unix::process::ExitStatusExt;
    let dir = tmpdir("metrics-kill");
    let out = run_child("data::tests::child_metrics_kill", &dir, ":");
    assert_eq!(out.status.signal(), Some(9), "{}", String::from_utf8_lossy(&out.stderr));
    let b = broker(&dir);
    let text = crate::metrics::prometheus(&b, Duration::ZERO, 0).await.unwrap();
    assert!(text.contains(r#"vayu_consumer_group_lag{group="g",topic="kept",partition="0"} 2"#));
    assert!(text.contains(r#"vayu_leader_partitions{node_id="0"} 1"#));
    assert!(!text.contains(r#"topic="gone""#));
    fs::remove_dir_all(dir).unwrap();
}

#[tokio::test]
#[ignore = "child process of metrics_after_sigkill"]
async fn child_metrics_kill() {
    let Some(dir) = child_mode("data::tests::child_metrics_kill") else { return };
    let b = broker(&dir);
    for topic in ["kept", "gone"] {
        let id = b.store.create_topic(topic, 1).unwrap().id;
        append(&b.store.partition(topic, 0).unwrap(), &batch(-1, -1, -1, 3, 1)).await.unwrap();
        let commit = crate::group::offsets::Committed {
            offset: 1,
            leader_epoch: -1,
            metadata: String::new(),
            topic_id: Some(id),
        };
        b.groups.offsets().commit("g", vec![(topic.into(), 0, commit)]).await.unwrap();
    }
    b.store.delete_topic("gone").unwrap();
    std::process::Command::new("kill").arg("-KILL").arg(std::process::id().to_string()).status().unwrap();
    panic!("child survived SIGKILL");
}

/// Disk full (RLIMIT_FSIZE, so writes fail with EFBIG like ENOSPC): the produce fails with
/// KAFKA_STORAGE_ERROR, nothing partial stays in the log, and the partition refuses further
/// writes until restart (Kafka: LogDirFailureChannel takes the dir offline). Acked data survives.
#[test]
fn disk_full_fails_produce_and_takes_partition_offline() {
    let dir = tmpdir("diskfull");
    // 64 KiB file size limit (128 blocks of 512 bytes; 128 KiB where the shell counts KiB).
    let out = run_child("data::tests::child_disk_full", &dir, "trap '' XFSZ; ulimit -f 128");
    let stdout = String::from_utf8_lossy(&out.stdout);
    assert!(out.status.success(), "child failed: {stdout}\n{}", String::from_utf8_lossy(&out.stderr));
    let acked: i64 = stdout
        .lines()
        .find_map(|l| l.split("ACKED ").nth(1))
        .unwrap_or_else(|| panic!("child reported nothing: {stdout}\n{}", String::from_utf8_lossy(&out.stderr)))
        .trim()
        .parse()
        .unwrap();
    assert!(acked > 50, "{stdout}");
    let p = Arc::new(Partition::open(&dir, cfg(1 << 30)).unwrap());
    assert_eq!(p.offset_for(-1), (-1, acked));
    assert_eq!(read_batches(&p, 0).len() as i64, acked);
    fs::remove_dir_all(&dir).unwrap();
}

#[tokio::test]
#[ignore = "child process of disk_full_fails_produce_and_takes_partition_offline"]
async fn child_disk_full() {
    let Some(dir) = child_mode("data::tests::child_disk_full") else { return };
    let p = Arc::new(Partition::open(&dir, cfg(1 << 30)).unwrap());
    // 1100-byte batches: the limit (64 or 128 KiB, by the shell's block size) is not a multiple,
    // so after the failure a small batch would still fit.
    let big = validate::tests::encode(0, -1, -1, -1, 1, &[validate::tests::record(0, 0, None, &[7u8; 1030])]);
    assert_eq!(big.len(), 1100);
    let mut acked: i64 = 0;
    let err = loop {
        match append(&p, &big).await {
            Ok(_) => acked += 1,
            Err(e) => break e,
        }
        assert!(acked < 10_000, "the file size limit never hit");
    };
    assert_eq!(err, KAFKA_STORAGE_ERROR);
    let size = fs::metadata(seg_path(&dir, 0, "log")).unwrap().len();
    assert_eq!(size, acked as u64 * 1100, "no partial batch left behind");
    // Offline: even a tiny batch that would fit is refused now.
    assert_eq!(p.append(&batch(-1, -1, -1, 1, 1)), Err(KAFKA_STORAGE_ERROR));
    assert_eq!(p.read(0, 1 << 20, true).unwrap().0, acked, "acked data stays readable");
    println!("ACKED {acked}");
}

/// fsync failure: the broker exits before answering (fsyncgate: a retried fsync can report
/// success for lost pages), so the produce is never acked; the data that was written is found
/// again by recovery, but only data the client never saw acked can be missing.
#[test]
fn fsync_failure_exits_without_ack() {
    let dir = tmpdir("fsyncfail");
    let out = run_child("data::tests::child_fsync_failure", &dir, "true");
    let stdout = String::from_utf8_lossy(&out.stdout);
    assert_eq!(out.status.code(), Some(1), "child must exit(1): {stdout}");
    assert!(stdout.contains("FIRST ACKED"), "{stdout}");
    assert!(!stdout.contains("SECOND ACKED"), "{stdout}");
    let p = Arc::new(Partition::open(&dir, cfg(1 << 30)).unwrap());
    assert!(p.offset_for(-1).1 >= 1, "the acked batch survived");
    drop(p);
    fs::remove_dir_all(&dir).unwrap();
}

#[tokio::test]
#[ignore = "child process of fsync_failure_exits_without_ack"]
async fn child_fsync_failure() {
    let Some(dir) = child_mode("data::tests::child_fsync_failure") else { return };
    let p = Arc::new(Partition::open(&dir, cfg(1 << 30)).unwrap());
    append(&p, &batch(-1, -1, -1, 1, 1)).await.unwrap();
    println!("FIRST ACKED");
    FAIL_FSYNC.store(true, std::sync::atomic::Ordering::Relaxed);
    let _ = append(&p, &batch(-1, -1, -1, 1, 1)).await;
    println!("SECOND ACKED");
}

/// Startup with unreadable files is an error, never a panic or an empty log
/// (LogManagerTest / LogDirFailureChannel at startup). Skipped as root.
#[test]
fn unreadable_data_fails_startup() {
    if std::env::var("USER").as_deref() == Ok("root")
        || fs::metadata("/root").is_ok_and(|_| File::open("/root/.").is_ok())
    {
        return;
    }
    use std::os::unix::fs::PermissionsExt;
    let dir = tmpdir("perm");
    {
        let store = Store::open(&dir).unwrap();
        store.create_topic("t", 2).unwrap();
    }
    let pdir = dir.join("t-1");
    fs::set_permissions(&pdir, fs::Permissions::from_mode(0o000)).unwrap();
    assert!(std::panic::catch_unwind(|| Store::open(&dir).is_err()).unwrap());
    fs::set_permissions(&pdir, fs::Permissions::from_mode(0o755)).unwrap();
    let meta = dir.join("t.topic");
    fs::set_permissions(&meta, fs::Permissions::from_mode(0o000)).unwrap();
    assert!(Store::open(&dir).is_err());
    fs::set_permissions(&meta, fs::Permissions::from_mode(0o644)).unwrap();
    assert_eq!(Store::open(&dir).unwrap().topic("t").unwrap().partitions, 2);
    fs::remove_dir_all(&dir).unwrap();
}

/// Kafka Topic.validate (TopicTest.shouldRecognizeInvalidCharactersInTopicNames /
/// testTopicHasCollision): names, the 249-char limit and '.'/'_' collisions.
#[test]
fn topic_names_and_collisions() {
    let dir = tmpdir("names");
    let store = Store::open(&dir).unwrap();
    for bad in ["", ".", "..", "a/b", "a b", "tópico", "a\0", "a:b", &"x".repeat(250)] {
        assert!(validate_topic_name(bad).is_err(), "{bad:?}");
        assert!(store.create_topic(bad, 1).is_err(), "{bad:?}");
    }
    for good in ["...", "a.b", "A-Z_09", &"x".repeat(249)] {
        assert!(validate_topic_name(good).is_ok(), "{good:?}");
    }
    store.create_topic(&"x".repeat(249), 1).unwrap();
    store.create_topic("a.b", 1).unwrap();
    let e = store.create_topic("a_b", 1).err().unwrap().to_string();
    assert!(e.contains("collides with existing topic: a.b"), "{e}");
    assert_eq!(store.colliding_topic("a_b").as_deref(), Some("a.b"));
    assert_eq!(store.colliding_topic("a.b"), None); // the same topic is not a collision
    assert!(store.create_topic("a-b", 1).is_ok());
    store.delete_topic("a.b").unwrap();
    store.create_topic("a_b", 1).unwrap(); // free again once the other is gone
    // Partition counts: 0 and negative fail, the per-request cap is inclusive.
    assert!(store.create_topic("p0", 0).is_err());
    assert!(store.create_topic("pneg", -1).is_err());
    assert!(store.create_topic("pmax", MAX_PARTITIONS_PER_REQUEST + 1).is_err());
    fs::remove_dir_all(&dir).unwrap();
}

/// LogConfigTest.testInvalidCompactionLagConfig / ensureNoStaticAndDynamicConfigs-style range
/// checks: every boundary of the topic configs VayuMQ accepts (LogConfig.CONFIG definitions).
#[test]
fn topic_config_boundaries() {
    let ok = |k: &str, v: &str| validate_config(k, v).is_ok();
    assert!(ok("segment.bytes", "1048576") && !ok("segment.bytes", "1048575"));
    assert!(ok("segment.bytes", "2147483647") && !ok("segment.bytes", "2147483648"));
    assert!(ok("retention.ms", "-1") && !ok("retention.ms", "-2") && ok("retention.ms", "0"));
    assert!(ok("retention.bytes", "-5") && !ok("retention.bytes", "1e9"));
    assert!(ok("segment.ms", "1") && !ok("segment.ms", "0"));
    assert!(ok("max.message.bytes", "0") && !ok("max.message.bytes", "-1") && !ok("max.message.bytes", "2147483648"));
    assert!(
        ok("min.cleanable.dirty.ratio", "0")
            && ok("min.cleanable.dirty.ratio", "1")
            && !ok("min.cleanable.dirty.ratio", "1.01")
    );
    assert!(!ok("min.cleanable.dirty.ratio", "NaN") && !ok("min.cleanable.dirty.ratio", "-0.1"));
    assert!(
        ok("cleanup.policy", "")
            && ok("cleanup.policy", "compact,delete")
            && ok("cleanup.policy", " delete , compact ")
    );
    assert!(!ok("cleanup.policy", "Compact") && !ok("cleanup.policy", "delete,forever"));
    assert!(ok("message.timestamp.type", "LogAppendTime") && !ok("message.timestamp.type", "logappendtime"));
    assert!(ok("max.compaction.lag.ms", "1") && !ok("max.compaction.lag.ms", "0"));
    assert!(ok("retention.ms", "9223372036854775807") && !ok("retention.ms", "9223372036854775808"));
    assert!(!ok("retention.ms", "") && !ok("retention.ms", "ten") && ok("retention.ms", " 5 "));
    assert!(!ok("unclean.leader.election.enable", "true"));
    assert!(ok("min.cleanable.dirty.ratio", "1") && !ok("min.cleanable.dirty.ratio", "2"));
    // ConfigDef / LogConfig.validateNames messages, as kafka-topics.sh and kafka-configs.sh print them.
    let msg = |k: &str, v: &str| validate_config(k, v).unwrap_err();
    assert_eq!(
        msg("retention.ms", "abc"),
        "Invalid value abc for configuration retention.ms: Not a number of type LONG"
    );
    assert_eq!(msg("segment.bytes", "x"), "Invalid value x for configuration segment.bytes: Not a number of type INT");
    assert_eq!(
        msg("min.insync.replicas", "0"),
        "Invalid value 0 for configuration min.insync.replicas: Value must be at least 1"
    );
    assert_eq!(
        msg("max.message.bytes", "2147483648"),
        "Invalid value 2147483648 for configuration max.message.bytes: Value must be no more than 2147483647"
    );
    assert_eq!(msg("no.such.config", "1"), "Unknown topic config name: no.such.config");
    assert_eq!(msg("preallocate", "true"), "Topic config preallocate is not supported by VayuMQ");
    assert!(ok("compression.type", "zstd") && ok("compression.type", "producer") && !ok("compression.type", "ZSTD"));
    assert!(
        ok("compression.gzip.level", "-1") && ok("compression.gzip.level", "9") && !ok("compression.gzip.level", "0")
    );
    assert!(ok("compression.zstd.level", "-131072") && !ok("compression.zstd.level", "23"));
    assert!(!ok("compression.lz4.level", "9"), "lz4_flex has no levels");
    let level = |kv: &[(&str, &str)]| {
        let c = LogConfig::new(&kv.iter().map(|(k, v)| (k.to_string(), v.to_string())).collect());
        (c.compression, c.compression_level)
    };
    assert_eq!(level(&[]), (None, None));
    assert_eq!(level(&[("compression.type", "gzip")]), (Some(1), None));
    assert_eq!(level(&[("compression.type", "gzip"), ("compression.gzip.level", "9")]), (Some(1), Some(9)));
    assert_eq!(level(&[("compression.type", "zstd")]), (Some(4), Some(3)));
    assert_eq!(level(&[("compression.type", "lz4"), ("compression.zstd.level", "9")]), (Some(3), None));
}

/// LogManagerTest-style scale check: one topic with the per-request maximum of 10k partitions is
/// created, written, reopened and deleted; one more partition than the cap is refused.
#[tokio::test]
async fn ten_thousand_partitions() {
    let dir = tmpdir("10k");
    let store = Store::open(&dir).unwrap();
    assert!(store.create_topic("over", MAX_PARTITIONS_PER_REQUEST + 1).is_err());
    store.create_topic("big", MAX_PARTITIONS_PER_REQUEST).unwrap();
    for p in [0, 1, 4999, 9999] {
        assert_eq!(append(&store.partition("big", p).unwrap(), &batch(-1, -1, -1, 1, 1)).await, Ok(0));
    }
    assert!(store.partition("big", 10_000).is_none());
    drop(store);
    let store = Store::open(&dir).unwrap();
    assert_eq!(store.topic("big").unwrap().partitions, 10_000);
    assert_eq!(store.partition("big", 9999).unwrap().offset_for(-1), (-1, 1));
    assert_eq!(store.partition("big", 9998).unwrap().offset_for(-1), (-1, 0));
    store.delete_topic("big").unwrap();
    assert!(fs::read_dir(&dir).unwrap().all(|e| !e.unwrap().file_name().to_string_lossy().starts_with("big")));
    fs::remove_dir_all(&dir).unwrap();
}

mod prop {
    use proptest::prelude::*;

    use super::*;

    /// One produce: (records, value size, idempotent?).
    fn workload() -> impl Strategy<Value = (Vec<(i32, usize, bool)>, usize, u64, u8)> {
        (
            proptest::collection::vec((1..5i32, 0..300usize, any::<bool>()), 1..60),
            0..8usize, // batches appended after the last ack (not fsynced, may be torn)
            any::<u64>(),
            0..3u8, // crash kind: 0 cut anywhere in the unacked tail, 1 flip a byte there, 2 append garbage
        )
    }

    proptest! {
        #![proptest_config(ProptestConfig { cases: 48, ..ProptestConfig::default() })]

        /// Crash model of LogLoaderTest.testLogRecoveryIsCalledUponBrokerCrash: random batches are
        /// acked, more are appended but not acked, then the unacked tail is torn, corrupted or
        /// followed by garbage. Recovery must keep every acked batch byte for byte and return a
        /// batch-aligned prefix of everything written.
        #[test]
        fn recovery_returns_a_prefix_of_acked_data((acked, unacked, seed, kind) in workload()) {
            let rt = tokio::runtime::Builder::new_current_thread().enable_all().build().unwrap();
            let dir = tmpdir(&format!("prop-{seed:x}"));
            rt.block_on(async {
                let p = Arc::new(Partition::open(&dir, cfg(4000)).unwrap());
                let mut written = vec![];
                let mut seq = 0;
                for (n, size, idem) in &acked {
                    let recs: Vec<_> = (0..*n).map(|i| validate::tests::record(i, 0, None, &vec![b'v'; *size])).collect();
                    let b = if *idem {
                        let b = validate::tests::encode(0, 9, 0, seq, 1, &recs);
                        seq += n;
                        b
                    } else {
                        validate::tests::encode(0, -1, -1, -1, 1, &recs)
                    };
                    let base = append(&p, &b).await.unwrap();
                    written.push((base, b));
                }
                let durable = written.len();
                for i in 0..unacked {
                    let b = batch(-1, -1, -1, 1 + i as i32 % 3, 1);
                    let (base, _) = p.append(&b).unwrap();
                    written.push((base, b));
                }
                let active = p.log.lock().unwrap().segs.last().unwrap().clone();
                drop(p);
                // Only bytes after the last ack can be damaged by a crash.
                let path = seg_path(&dir, active.base, "log");
                let mut bytes = fs::read(&path).unwrap();
                let acked_end = written[..durable].iter().filter(|w| w.0 >= active.base).map(|w| w.1.len()).sum::<usize>();
                let tail = bytes.len() - acked_end;
                let at = acked_end + (seed as usize % (tail + 1));
                match kind {
                    0 => bytes.truncate(at),
                    1 if at < bytes.len() => bytes[at] ^= 0x5a,
                    _ => bytes.extend((0..seed % 200).map(|i| (seed >> (i % 64)) as u8)),
                }
                fs::write(&path, &bytes).unwrap();

                let p = Arc::new(Partition::open(&dir, cfg(4000)).unwrap());
                let got = read_batches(&p, 0);
                prop_assert!(got.len() >= durable, "lost acked data: {} < {durable}", got.len());
                prop_assert!(got.len() <= written.len());
                for (g, w) in got.iter().zip(&written) {
                    // Base offset and everything the CRC covers. The partition leader epoch
                    // (bytes 12..16) is outside the CRC in Kafka's format too, so a flip there
                    // in the unacked tail can't be detected.
                    prop_assert_eq!(g.0, w.0);
                    prop_assert_eq!(&g.1[8..12], &w.1[8..12]);
                    prop_assert_eq!(&g.1[16..], &w.1[16..]);
                }
                // The log stays appendable, right after what was recovered.
                let next = got.last().map_or(0, |(base, b)| base + i32_at(b, 23) as i64 + 1);
                prop_assert_eq!(append(&p, &batch(-1, -1, -1, 1, 1)).await, Ok(next));
                // The idempotent producer's state is rebuilt too: its next sequence continues.
                if acked.iter().any(|a| a.2) {
                    prop_assert_eq!(p.append(&validate::tests::encode(0, 9, 0, seq + 1, 1, &[validate::tests::record(0, 0, None, b"")])), Err(OUT_OF_ORDER_SEQUENCE_NUMBER));
                }
                Ok(())
            })?;
            fs::remove_dir_all(&dir).unwrap();
        }
    }
}

// ---------------------------------------------------------------------------
// Replication (replica.rs). Ported from Kafka's PartitionTest (high watermark, ISR expand/shrink,
// min.insync.replicas), LeaderEpochFileCacheTest (endOffsetFor) and AbstractFetcherThreadTest
// (truncation on a diverging epoch).

mod replication {
    use super::*;
    use std::time::Instant;

    fn part(name: &str, min_isr: &str) -> Arc<Partition> {
        let mut cfg = LogConfig::new(&[("min.insync.replicas".to_string(), min_isr.to_string())].into());
        cfg.producer_expiration_ms = i64::MAX;
        Arc::new(Partition::open(&tmpdir(name), cfg).unwrap())
    }

    fn st(role: Role, leader_epoch: i32, partition_epoch: i32, isr: &[i32]) -> ReplicaState {
        ReplicaState { adding: 0, role, leader_epoch, partition_epoch, replicas: vec![1, 2, 3], isr: isr.to_vec() }
    }

    fn fetch(replica: i32, leader_epoch: i32, offset: i64, last_epoch: i32) -> ReplicaFetch {
        ReplicaFetch {
            topic: "t".into(),
            partition: 0,
            replica,
            leader_epoch,
            offset,
            last_epoch,
            max_bytes: 1 << 20,
            log_start: 0,
        }
    }

    /// Leader appends `n` one-record batches; returns the last target offset.
    async fn lead(p: &Arc<Partition>, n: usize) -> i64 {
        let mut target = 0;
        for _ in 0..n {
            let (_, t, _) = p.append_as_leader(&batch(-1, -1, -1, 1, 100), false, None).unwrap();
            p.clone().make_durable(t).await;
            target = t;
        }
        target
    }

    /// Copies the leader's log from `from` into the follower, as a fetch would.
    async fn replicate(leader: &Arc<Partition>, follower: &Arc<Partition>, from: i64) {
        let (_, bytes) = leader.read_upto(from, 1 << 20, true, Upto::End).unwrap();
        let next = follower.append_replica(&bytes).unwrap();
        follower.clone().make_durable(next).await;
    }

    fn hw(p: &Partition) -> i64 {
        p.log.lock().unwrap().hw
    }

    /// A follower's fetch long-polls on the leader; meanwhile a reassignment removes the leader,
    /// which drops its data. The waiting fetch must answer NOT_LEADER, not "out of range, log
    /// end 0" from the emptied log: that made the follower wipe its own copy (DelayedFetch
    /// re-checks leadership when it completes).
    #[tokio::test]
    async fn removed_leader_does_not_answer_a_waiting_fetch_from_its_dropped_log() {
        let store = Arc::new(Store::open(&tmpdir("repl-removed-leader")).unwrap());
        store.create_topic("t", 1).unwrap();
        let state = |role, leader_epoch, replicas: Vec<i32>| ReplicaState {
            adding: 0,
            role,
            leader_epoch,
            partition_epoch: leader_epoch,
            replicas,
            isr: vec![1, 2],
        };
        store.set_replica_state("t", 0, 1, &state(Role::Leader, 0, vec![1, 2])).unwrap();
        lead(&store.partition("t", 0).unwrap(), 3).await;
        let s = store.clone();
        let waiting =
            tokio::spawn(async move { s.serve_replica_fetch(&fetch(2, 0, 3, 0), Duration::from_secs(2)).await });
        tokio::time::sleep(Duration::from_millis(100)).await;
        store.set_replica_state("t", 0, 1, &state(Role::Offline, 1, vec![2, 3])).unwrap();
        assert!(store.drop_replica_data("t", 0).unwrap());
        let r = waiting.await.unwrap();
        assert_eq!(r.error, NOT_LEADER_OR_FOLLOWER, "{r:?}");
    }

    /// One fetch for many partitions (rpc::FETCH_MANY): answers in order, the byte budget goes to
    /// the first partitions with data (at least one batch), errors per partition, and a fetch with
    /// nothing new long-polls until any of its partitions gets an append.
    #[tokio::test]
    async fn one_fetch_serves_many_partitions() {
        let store = Arc::new(Store::open(&tmpdir("repl-fetch-many")).unwrap());
        store.create_topic("t", 3).unwrap();
        let leader = ReplicaState {
            role: Role::Leader,
            leader_epoch: 0,
            partition_epoch: 0,
            replicas: vec![1, 2],
            isr: vec![1, 2],
            adding: 0,
        };
        for p in 0..3 {
            store.set_replica_state("t", p, 1, &leader).unwrap();
        }
        lead(&store.partition("t", 0).unwrap(), 3).await;
        lead(&store.partition("t", 2).unwrap(), 2).await;
        let at =
            |p: i32, offset: i64| ReplicaFetch { partition: p, ..fetch(2, 0, offset, if offset > 0 { 0 } else { -1 }) };
        let unknown = ReplicaFetch { topic: "nope".into(), ..at(0, 0) };
        let fs = [at(1, 0), at(0, 0), at(2, 0), unknown];
        let caps = [1 << 20; 4];
        let rs = store.serve_replica_fetches(&fs, &caps, Duration::from_secs(5), 1).await;
        assert_eq!(rs.len(), 4);
        assert_eq!((rs[0].error, rs[0].records.len(), rs[0].leo), (0, 0, 0), "nothing in partition 1");
        assert_eq!(rs[1].error, 0);
        assert!(!rs[1].records.is_empty(), "the first with data gets a batch past the budget");
        assert_eq!(i64_at(&rs[1].records, 0), 0);
        assert_eq!((rs[2].error, rs[2].records.len(), rs[2].leo), (0, 0, 2), "budget spent");
        assert_eq!(rs[3].error, UNKNOWN_TOPIC_OR_PARTITION);
        // A throttled partition (cap 0) gets nothing; the others still do.
        let rs = store.serve_replica_fetches(&fs[..3], &[1 << 20, 0, 1 << 20], Duration::from_secs(5), 1 << 20).await;
        assert_eq!((rs[1].records.len(), rs[1].leo), (0, 3));
        assert!(!rs[2].records.is_empty());
        // A fetch for an epoch this node no longer leads in: that partition alone says so.
        let stale = ReplicaFetch { leader_epoch: 7, ..at(0, 3) };
        let rs = store.serve_replica_fetches(&[stale, at(2, 0)], &[1 << 20; 2], Duration::from_secs(5), 1 << 20).await;
        assert_ne!(rs[0].error, 0, "{:?}", rs[0]);
        assert_eq!(rs[1].error, 0);
        // Caught up everywhere: waits, and answers as soon as one partition gets an append.
        let s = store.clone();
        let waiting = tokio::spawn(async move {
            s.serve_replica_fetches(&[at(0, 3), at(1, 0), at(2, 2)], &[1 << 20; 3], Duration::from_secs(10), 1 << 20)
                .await
        });
        tokio::time::sleep(Duration::from_millis(100)).await;
        assert!(!waiting.is_finished(), "long-polls");
        let p1 = store.partition("t", 1).unwrap();
        lead(&p1, 1).await;
        p1.readable.notify_waiters(); // as produce does after an append
        let rs = tokio::time::timeout(Duration::from_secs(5), waiting).await.unwrap().unwrap();
        assert_eq!(
            rs.iter().map(|r| (r.error, !r.records.is_empty())).collect::<Vec<_>>(),
            [(0, false), (0, true), (0, false)]
        );
    }

    /// PartitionTest.testUpdateFollowerFetchState / testHighWatermarkAdvance-style: the high
    /// watermark is the lowest log end among ISR members; the leader stamps its epoch on batches.
    #[tokio::test]
    async fn leader_high_watermark_follows_the_slowest_isr_member() {
        let l = part("repl-hw", "2");
        l.set_state(1, &st(Role::Leader, 4, 0, &[1, 2, 3]), None).unwrap();
        let target = lead(&l, 3).await;
        assert_eq!(target, 3);
        assert_eq!(hw(&l), 0, "nothing replicated yet");
        assert_eq!(l.read(0, 1 << 20, true).unwrap().1.len(), 0, "consumers see nothing past hw");
        assert_eq!(l.note_fetch(&fetch(2, 4, 3, 4)), Ok(false)); // 3 hasn't fetched: unknown
        assert_eq!(l.note_fetch(&fetch(3, 4, 1, 4)), Ok(true));
        assert_eq!(hw(&l), 1);
        assert_eq!(l.note_fetch(&fetch(3, 4, 3, 4)), Ok(true));
        assert_eq!(hw(&l), 3);
        let (_, bytes) = l.read(0, 1 << 20, true).unwrap();
        assert_eq!(i32_at(&bytes, 12), 4, "partitionLeaderEpoch stamped");
        assert_eq!(l.log.lock().unwrap().epochs, [(4, 0)]);
        assert_eq!(l.wait_replicated(3, 4, tokio::time::Instant::now() + Duration::from_millis(10)).await, 0);
        // Not replicated in time: no ack.
        let t = lead(&l, 1).await;
        assert_eq!(
            l.wait_replicated(t, 4, tokio::time::Instant::now() + Duration::from_millis(50)).await,
            REQUEST_TIMED_OUT
        );
        // Fetches with the wrong leader epoch are fenced (Partition.getLeaderEpoch checks).
        assert_eq!(l.note_fetch(&fetch(2, 3, 3, 4)).unwrap_err().error, FENCED_LEADER_EPOCH);
        assert_eq!(l.note_fetch(&fetch(2, 5, 3, 4)).unwrap_err().error, UNKNOWN_LEADER_EPOCH);
        assert_eq!(l.note_fetch(&fetch(2, 4, 99, -1)).unwrap_err().error, OFFSET_OUT_OF_RANGE);
        // Past the end with a known epoch: the epoch check answers first (Partition.readRecords).
        assert_eq!(l.note_fetch(&fetch(2, 4, 99, 4)).unwrap_err().diverging, Some((4, 4)));
    }

    /// PartitionTest.testMonotonicOffsetsAfterLeaderChange (KIP-207): a new leader
    /// whose high watermark is below the start of its epoch must not hand out a stale end offset.
    /// Found by Jepsen's list-append workload: an acked append was missing from later reads
    /// while the new leader's high watermark could not advance.
    #[tokio::test]
    async fn new_leader_reports_offsets_unavailable_until_its_high_watermark_catches_up() {
        let l = part("repl-kip207-old", "2");
        l.set_state(1, &st(Role::Leader, 0, 0, &[1, 2, 3]), None).unwrap();
        lead(&l, 3).await;
        let dir = tmpdir("repl-kip207-new");
        let store = Store::open(&dir).unwrap();
        store.enter_cluster_mode(2).unwrap();
        let topic = store.create_topic("t", 1).unwrap();
        let f = store.partition("t", 0).unwrap();
        f.set_state(2, &st(Role::Follower(1), 0, 0, &[1, 2, 3]), None).unwrap();
        replicate(&l, &f, 0).await;
        assert!(!f.log.lock().unwrap().hw_behind_epoch_start(), "followers never answer ListOffsets");
        assert_eq!(store.lag_end("t", 0, topic.id, Some(0)), None);
        f.set_state(2, &st(Role::Leader, 1, 1, &[2, 3]), None).unwrap();
        assert!(hw(&f) < 3);
        assert!(f.log.lock().unwrap().hw_behind_epoch_start(), "epoch 1 starts at 3, committed is unknown");
        assert_eq!(store.lag_end("t", 0, topic.id, Some(1)), None);
        assert_eq!(f.note_fetch(&fetch(3, 1, 3, 0)), Ok(true));
        assert_eq!(hw(&f), 3);
        assert!(!f.log.lock().unwrap().hw_behind_epoch_start());
        assert_eq!(store.lag_end("t", 0, topic.id, Some(1)), Some(3));
        assert_eq!(store.lag_end("t", 0, topic.id, Some(0)), None);
        assert_eq!(store.lag_end("t", 0, Uuid::new_v4(), Some(1)), None);
        fs::remove_dir_all(dir).unwrap();
    }

    /// PartitionTest.testMonotonicOffsetsAfterLeaderChange, with a restart in the same epoch.
    /// Jepsen list-append: the leader restarts after an ack and one ISR member stays down.
    #[tokio::test]
    async fn restarted_leader_cannot_return_a_checkpoint_older_than_an_ack() {
        use kafka_protocol::messages::list_offsets_request::{ListOffsetsPartition, ListOffsetsTopic};

        async fn lookup(b: &Broker, ts: i64, epoch: i32, isolation: i8, version: i16) -> (i16, i64) {
            let part = ListOffsetsPartition::default().with_current_leader_epoch(epoch).with_timestamp(ts);
            let topic = ListOffsetsTopic::default().with_name(TopicName("t".into())).with_partitions(vec![part]);
            let req = ListOffsetsRequest::default()
                .with_replica_id(BrokerId(-1))
                .with_isolation_level(isolation)
                .with_topics(vec![topic]);
            let resp = list_offsets(b, req, version).await;
            let r = &resp.topics[0].partitions[0];
            (r.error_code, r.offset)
        }

        let dir = tmpdir("repl-restart-same-epoch");
        let state = st(Role::Leader, 6, 20, &[1, 2, 3]);
        {
            let b = broker(&dir);
            b.store.enter_cluster_mode(1).unwrap();
            b.store.create_topic("t", 1).unwrap();
            b.store.set_replica_state("t", 0, 1, &state).unwrap();
            let l = b.store.partition("t", 0).unwrap();
            for end in [1, 2] {
                assert_eq!(lead(&l, 1).await, end);
                for id in [2, 3] {
                    l.note_fetch(&fetch(id, 6, end, 6)).unwrap();
                }
                assert_eq!(l.wait_replicated(end, 6, tokio::time::Instant::now() + Duration::ZERO).await, 0);
                if end == 1 {
                    b.store.save_hws().unwrap();
                }
            }
            assert_eq!(lookup(&b, -1, 6, 1, 8).await, (0, 2));
        }

        let b = broker(&dir);
        b.store.enter_cluster_mode(1).unwrap();
        b.store.set_replica_state("t", 0, 1, &state).unwrap();
        let l = b.store.partition("t", 0).unwrap();
        assert_eq!(l.log.lock().unwrap().epochs, [(6, 0)]);
        assert_eq!(l.note_fetch(&fetch(2, 6, 2, 6)), Ok(false));
        assert_eq!(hw(&l), 1);
        assert_eq!(lookup(&b, -1, 6, 1, 8).await, (OFFSET_NOT_AVAILABLE, -1));
        assert_eq!(lookup(&b, -1, -1, 0, 8).await, (OFFSET_NOT_AVAILABLE, -1));
        assert_eq!(lookup(&b, -1, 6, 1, 4).await, (LEADER_NOT_AVAILABLE, -1));
        assert_eq!(lookup(&b, 101, 6, 1, 8).await, (OFFSET_NOT_AVAILABLE, -1));
        assert_eq!(lookup(&b, 100, 6, 1, 8).await, (0, 0));
        assert_eq!(lookup(&b, -2, 6, 1, 8).await, (0, 0));
        assert_eq!(lookup(&b, -1, 5, 1, 8).await, (FENCED_LEADER_EPOCH, -1));
        assert_eq!(lookup(&b, -1, 7, 1, 8).await, (UNKNOWN_LEADER_EPOCH, -1));

        // Fencing replica 3 restores the acknowledged end. An unreplicated append since
        // restart must not move the recovery boundary on this same-epoch ISR update.
        lead(&l, 1).await;
        b.store.set_replica_state("t", 0, 1, &st(Role::Leader, 6, 21, &[1, 2])).unwrap();
        assert_eq!(lookup(&b, -1, 6, 1, 8).await, (0, 2));
        fs::remove_dir_all(dir).unwrap();
    }

    /// PartitionTest.testFollowerDoesNotJoinISRUntilCaughtUpToOffsetWithinCurrentLeaderEpoch.
    /// A replica at the checkpoint can still be missing acknowledged records after a restart.
    #[tokio::test]
    async fn restarted_leader_requires_joining_replica_to_reach_recovered_end() {
        let dir = tmpdir("repl-restart-isr");
        let state = st(Role::Leader, 8, 22, &[1, 2]);
        {
            let l = Arc::new(Partition::open(&dir, cfg(1 << 20)).unwrap());
            l.set_state(1, &state, None).unwrap();
            lead(&l, 3).await;
            assert_eq!(l.note_fetch(&fetch(2, 8, 3, 8)), Ok(true));
        }
        let l = Partition::open(&dir, cfg(1 << 20)).unwrap();
        l.set_state(1, &state, Some(1)).unwrap();
        l.note_fetch(&fetch(3, 8, 1, 8)).unwrap();
        assert_eq!(l.isr_proposal(Instant::now()), None);
        l.note_fetch(&fetch(3, 8, 3, 8)).unwrap();
        assert_eq!(l.isr_proposal(Instant::now()), Some((8, 22, vec![1, 2, 3])));
        assert_eq!(l.note_fetch(&fetch(2, 8, 3, 8)), Ok(true));
        assert!(!l.log.lock().unwrap().hw_behind_epoch_start());
        fs::remove_dir_all(dir).unwrap();
    }

    /// PartitionTest.testAppendRecordsAsLeaderWithMinIsr / testHighWatermarkNotAdvancedUnderMinIsr
    /// (KIP-966): below min.insync.replicas acks=all is refused and the high watermark stops;
    /// a waiting acks=all produce fails when leadership moves (Partition.makeFollower).
    #[tokio::test]
    async fn min_isr_and_leadership_change_fail_acks_all() {
        let l = part("repl-minisr", "2");
        l.set_state(1, &st(Role::Leader, 0, 1, &[1]), None).unwrap();
        assert_eq!(l.append_as_leader(&batch(-1, -1, -1, 1, 100), true, None).unwrap_err(), NOT_ENOUGH_REPLICAS);
        lead(&l, 1).await; // acks=1 is still accepted...
        assert_eq!(hw(&l), 0, "...but not visible under min ISR");
        l.set_state(1, &st(Role::Leader, 0, 2, &[1, 2]), None).unwrap();
        let (_, t, e) = l.append_as_leader(&batch(-1, -1, -1, 1, 100), true, None).unwrap();
        l.clone().make_durable(t).await;
        let waiting = tokio::spawn({
            let l = l.clone();
            async move { l.wait_replicated(t, e.unwrap(), tokio::time::Instant::now() + Duration::from_secs(10)).await }
        });
        tokio::time::sleep(Duration::from_millis(20)).await;
        l.set_state(1, &st(Role::Follower(2), 1, 3, &[2, 3]), None).unwrap();
        assert_eq!(waiting.await.unwrap(), NOT_LEADER_OR_FOLLOWER);
        assert_eq!(l.append_as_leader(&batch(-1, -1, -1, 1, 100), false, None).unwrap_err(), NOT_LEADER_OR_FOLLOWER);
        assert_eq!(l.check_leader(-1), Err(NOT_LEADER_OR_FOLLOWER));
    }

    /// A topic that does not set min.insync.replicas runs with 2 once it has 2 or more replicas
    /// (default_min_isr), without an override that AlterConfigs replacing the topic's overrides
    /// (Terraform) would drop, or that a declarative tool would see as drift.
    #[tokio::test]
    async fn unset_min_isr_is_two_once_replicated() {
        let mut cfg = LogConfig::new(&BTreeMap::new());
        assert_eq!(cfg.min_isr, None);
        cfg.producer_expiration_ms = i64::MAX;
        let l = Arc::new(Partition::open(&tmpdir("repl-minisr-default"), cfg).unwrap());
        l.set_state(1, &st(Role::Leader, 0, 1, &[1]), None).unwrap();
        assert_eq!(l.append_as_leader(&batch(-1, -1, -1, 1, 100), true, None).unwrap_err(), NOT_ENOUGH_REPLICAS);
        l.set_state(1, &st(Role::Leader, 0, 2, &[1, 2]), None).unwrap();
        assert!(l.append_as_leader(&batch(-1, -1, -1, 1, 100), true, None).is_ok());
        let one = ReplicaState { replicas: vec![1], ..st(Role::Leader, 0, 3, &[1]) };
        l.set_state(1, &one, None).unwrap();
        assert!(l.append_as_leader(&batch(-1, -1, -1, 1, 100), true, None).is_ok(), "RF=1: 1");
        // An RF=1 partition moving from 1 to 2 (replicas: target [2] being added, then [1] being
        // removed) stays at 1: the move must not block acks=all until 2 catches up.
        let moving = ReplicaState { replicas: vec![2, 1], adding: 1, ..st(Role::Leader, 0, 4, &[1]) };
        l.set_state(1, &moving, None).unwrap();
        assert!(l.append_as_leader(&batch(-1, -1, -1, 1, 100), true, None).is_ok(), "RF=1 mid-move: 1");
        // RF 1 -> 2 (2 being added): still 1 until 2 is in place.
        let growing = ReplicaState { replicas: vec![1, 2], adding: 1, ..st(Role::Leader, 0, 5, &[1]) };
        l.set_state(1, &growing, None).unwrap();
        assert!(l.append_as_leader(&batch(-1, -1, -1, 1, 100), true, None).is_ok(), "RF 1->2 mid-move: 1");
        // RF=3 moving to 3 new brokers: the 3 in place keep it at 2.
        let away = ReplicaState { replicas: vec![4, 5, 6, 1, 2, 3], adding: 3, ..st(Role::Leader, 0, 6, &[1]) };
        l.set_state(1, &away, None).unwrap();
        assert_eq!(l.append_as_leader(&batch(-1, -1, -1, 1, 100), true, None).unwrap_err(), NOT_ENOUGH_REPLICAS);
        // A plain RF=2 partition with an ISR of 1 still refuses it.
        let two = ReplicaState { replicas: vec![1, 2], ..st(Role::Leader, 0, 7, &[1]) };
        l.set_state(1, &two, None).unwrap();
        assert_eq!(l.append_as_leader(&batch(-1, -1, -1, 1, 100), true, None).unwrap_err(), NOT_ENOUGH_REPLICAS);
    }

    /// PartitionTest.testShrinkIsr* / testIsrExpansion: a follower that has not caught up for
    /// replica.lag.time.max.ms leaves the ISR; one that reaches the high watermark (and this
    /// epoch's start) joins again; one change in flight at a time.
    #[tokio::test]
    async fn isr_shrinks_on_lag_and_expands_on_catch_up() {
        let l = part("repl-isr", "1");
        l.set_state(1, &st(Role::Leader, 0, 0, &[1, 2, 3]), None).unwrap();
        lead(&l, 5).await;
        l.note_fetch(&fetch(2, 0, 5, 0)).unwrap();
        l.note_fetch(&fetch(3, 0, 2, 0)).unwrap();
        assert_eq!(l.isr_proposal(Instant::now()), None, "3 lags, but not for long yet");
        l.log.lock().unwrap().repl.as_mut().unwrap().followers.get_mut(&3).unwrap().caught_up =
            Instant::now() - REPLICA_LAG_MAX - Duration::from_secs(1);
        assert_eq!(l.isr_proposal(Instant::now()), Some((0, 0, vec![1, 2])));
        assert_eq!(l.isr_proposal(Instant::now()), None, "already proposed");
        l.set_state(1, &st(Role::Leader, 0, 1, &[1, 2]), None).unwrap();
        assert_eq!(hw(&l), 5, "hw moves without the removed replica");
        l.note_fetch(&fetch(3, 0, 4, 0)).unwrap();
        assert_eq!(l.isr_proposal(Instant::now()), None, "3 is below the high watermark");
        l.note_fetch(&fetch(3, 0, 5, 0)).unwrap();
        assert_eq!(l.isr_proposal(Instant::now()), Some((0, 1, vec![1, 2, 3])));
    }

    /// Partition.makeLeader gives every ISR member lastCaughtUpTime = now: on a new partition
    /// (or a new leader) members that have not sent their first fetch yet stay in the ISR for
    /// replica.lag.time.max.ms. Before, they were shrunk out at the first tick.
    #[tokio::test]
    async fn new_leader_keeps_isr_members_that_have_not_fetched_yet() {
        let l = part("repl-isr-new", "1");
        l.set_state(1, &st(Role::Leader, 0, 0, &[1, 2, 3]), None).unwrap();
        assert_eq!(l.isr_proposal(Instant::now()), None);
        lead(&l, 3).await;
        l.note_fetch(&fetch(2, 0, 3, 0)).unwrap();
        assert_eq!(l.isr_proposal(Instant::now() + Duration::from_secs(1)), None, "3 is slow to start, not lagging");
        // Still nothing from 3 after the lag time: now it goes.
        let later = Instant::now() + REPLICA_LAG_MAX + Duration::from_secs(1);
        assert_eq!(l.isr_proposal(later), Some((0, 0, vec![1, 2])));
    }

    /// Partition.maybeExpandIsr runs as the fetch arrives: a follower outside the ISR that
    /// fetches at the high watermark is caught up, even if the leader appends again before the
    /// ISR check runs. Before, the check compared with the high watermark at check time, so on a
    /// partition taking writes the follower could stay out indefinitely.
    #[tokio::test]
    async fn follower_rejoins_while_the_partition_takes_writes() {
        let l = part("repl-isr-busy", "1");
        l.set_state(1, &st(Role::Leader, 0, 1, &[1, 2]), None).unwrap();
        lead(&l, 5).await;
        l.note_fetch(&fetch(2, 0, 5, 0)).unwrap();
        assert_eq!(hw(&l), 5);
        l.note_fetch(&fetch(3, 0, 5, 0)).unwrap(); // caught up as it fetched...
        lead(&l, 2).await; // ...and the producer moved on
        l.note_fetch(&fetch(2, 0, 7, 0)).unwrap();
        assert_eq!(hw(&l), 5, "3 is about to join: the high watermark waits for it");
        assert_eq!(l.isr_proposal(Instant::now()), Some((0, 1, vec![1, 2, 3])));
        // A follower whose last fetch was long ago (a node that died) does not join.
        let l = part("repl-isr-stale", "1");
        l.set_state(1, &st(Role::Leader, 0, 1, &[1]), None).unwrap();
        lead(&l, 2).await;
        l.note_fetch(&fetch(3, 0, 2, 0)).unwrap();
        assert_eq!(l.isr_proposal(Instant::now() + Duration::from_secs(5)), None);
    }

    /// LeaderEpochFileCacheTest.shouldReturnLogEndOffsetIfLatestEpochRequested,
    /// shouldReturnNextAvailableEpochIfThereIsNoExactEpochForTheOneRequested,
    /// shouldReturnUnsupportedIfNoEpochRecorded..., and the follower's truncationOffset.
    #[test]
    fn epoch_end_offsets_and_truncation_offset() {
        let p = part("repl-epochs", "1");
        let mut log = p.log.lock().unwrap();
        assert_eq!(log.end_offset_for(0), (-1, -1));
        log.epochs = vec![(2, 6), (3, 8), (5, 12)];
        log.next = 20;
        assert_eq!(log.end_offset_for(5), (5, 20));
        assert_eq!(log.end_offset_for(3), (3, 12));
        assert_eq!(log.end_offset_for(4), (3, 12));
        assert_eq!(log.end_offset_for(1), (1, 6));
        assert_eq!(log.end_offset_for(6), (-1, -1));
        assert_eq!(log.end_offset_for(-1), (-1, -1));
        // Follower with log end 20 and epochs above; leader says diverged at...
        assert_eq!(truncation_offset(&log, (3, 10)), 10); // same epoch known: min(12, 10)
        assert_eq!(truncation_offset(&log, (4, 15)), 12); // epoch 4 unknown here: end of epoch 3
        assert_eq!(truncation_offset(&log, (5, 25)), 20); // never past our own end
        log.epochs = vec![(7, 0)];
        assert_eq!(truncation_offset(&log, (1, 3)), 0, "leader epoch below all of ours: start of our next epoch");
        // assign keeps the cache monotonic and persists it.
        log.epochs.clear();
        log.next = 0;
        log.assign_epoch(&p.dir, 1, 0).unwrap();
        log.assign_epoch(&p.dir, 1, 5).unwrap();
        log.assign_epoch(&p.dir, 3, 5).unwrap();
        assert_eq!(log.epochs, [(1, 0), (3, 5)]);
        assert_eq!(load_epochs(&p.dir, 10).unwrap(), [(1, 0), (3, 5)]);
        assert_eq!(load_epochs(&p.dir, 4).unwrap(), [(1, 0)], "entries past the log end dropped on load");
    }

    /// AbstractFetcherThreadTest.testTruncateToEpochEndOffsetsDuringRemovePartitions-style end to
    /// end: an old leader with an unreplicated tail rejoins as follower, is told where its log
    /// diverges, truncates, and ends byte-identical to the new leader; producer state follows.
    #[tokio::test]
    async fn rejoining_old_leader_truncates_to_the_divergence_point() {
        let a = part("repl-div-a", "1"); // old leader
        let b = part("repl-div-b", "1"); // follower, then new leader
        a.set_state(1, &st(Role::Leader, 0, 0, &[1, 2]), None).unwrap();
        b.set_state(2, &st(Role::Follower(1), 0, 0, &[1, 2]), None).unwrap();
        // Idempotent producer 7: seq 0..1 replicated, seq 2..3 only on A.
        for seq in 0..4 {
            let (_, t, _) = a.append_as_leader(&batch(7, 0, seq, 1, 100), false, None).unwrap();
            a.clone().make_durable(t).await;
        }
        let (_, two) = a.read_upto(0, 1 << 20, true, Upto::End).unwrap();
        let first_two: usize = (0..2).fold(0, |at, _| at + 12 + i32_at(&two, at + 8) as usize);
        let next = b.append_replica(&two[..first_two]).unwrap();
        b.clone().make_durable(next).await;
        assert_eq!(b.log.lock().unwrap().next, 2);
        // A dies; B leads epoch 1 from offset 2 and takes new writes (producer 7 retries seq 2).
        b.set_state(2, &st(Role::Leader, 1, 1, &[2]), None).unwrap();
        let (_, t, _) = b.append_as_leader(&batch(7, 0, 2, 1, 100), false, None).unwrap();
        b.clone().make_durable(t).await;
        lead(&b, 2).await;
        // A comes back as follower of B and fetches from its log end (4) with last epoch 0.
        a.set_state(1, &st(Role::Follower(2), 1, 2, &[2, 1]), None).unwrap();
        let (offset, last_epoch) = {
            let log = a.log.lock().unwrap();
            (log.next, log.latest_epoch())
        };
        assert_eq!((offset, last_epoch), (4, 0));
        let reply = b.note_fetch(&fetch(1, 1, offset, last_epoch)).unwrap_err();
        assert_eq!(reply.diverging, Some((0, 2)), "epoch 0 ended at 2 on the leader");
        let to = truncation_offset(&a.log.lock().unwrap(), reply.diverging.unwrap());
        assert_eq!(to, 2);
        a.truncate_to(to, None).unwrap();
        assert_eq!(a.log.lock().unwrap().next, 2);
        assert_eq!(a.log.lock().unwrap().epochs, [(0, 0)]);
        // The retried seq 2 lives on at B's offset 2; A must not think it already has seq 2..3.
        assert_eq!(a.log.lock().unwrap().producers[&7].recent.back().map(|r| r.1), Some(1));
        b.note_fetch(&fetch(1, 1, 2, 0)).unwrap();
        replicate(&b, &a, 2).await;
        let all = |p: &Partition| p.read_upto(0, 1 << 20, true, Upto::End).unwrap().1;
        assert_eq!(all(&a), all(&b), "byte-identical after truncation");
        assert_eq!(a.log.lock().unwrap().epochs, [(0, 0), (1, 2)]);
        // A reopened (crash) keeps the truncated log and its epochs.
        let reopened = Partition::open(&a.dir, a.log.lock().unwrap().cfg.clone()).unwrap();
        assert_eq!(reopened.log.lock().unwrap().next, 5);
        assert_eq!(reopened.log.lock().unwrap().epochs, [(0, 0), (1, 2)]);
    }

    /// A node leads for an instant (epoch 1, nothing written), then follows a leader in epoch 2
    /// that never saw epoch 1. Truncating at its own log end must drop the empty epoch, or every
    /// fetch diverges again and it never rejoins the ISR (found by tests/failover.sh, 2 of 3 down).
    #[tokio::test]
    async fn empty_epoch_of_a_brief_leader_is_dropped() {
        let l = part("repl-empty-l", "1");
        let f = part("repl-empty-f", "1");
        l.set_state(3, &st(Role::Leader, 0, 0, &[3, 2]), None).unwrap();
        f.set_state(2, &st(Role::Follower(3), 0, 0, &[3, 2]), None).unwrap();
        lead(&l, 3).await;
        replicate(&l, &f, 0).await;
        f.set_state(2, &st(Role::Leader, 1, 1, &[2]), None).unwrap(); // leads epoch 1, writes nothing
        f.set_state(2, &st(Role::Follower(3), 2, 2, &[3]), None).unwrap();
        l.set_state(3, &st(Role::Leader, 2, 2, &[3]), None).unwrap();
        assert_eq!(f.log.lock().unwrap().epochs, [(0, 0), (1, 3)]);
        let reply = l.note_fetch(&fetch(2, 2, 3, 1)).unwrap_err();
        assert_eq!(reply.diverging, Some((0, 3)));
        let to = truncation_offset(&f.log.lock().unwrap(), reply.diverging.unwrap());
        f.truncate_to(to, None).unwrap();
        assert_eq!(f.log.lock().unwrap().epochs, [(0, 0)]);
        assert_eq!(load_epochs(&f.dir, 3).unwrap(), [(0, 0)]);
        assert_eq!(l.note_fetch(&fetch(2, 2, 3, 0)), Ok(false), "no divergence any more");
    }

    /// AbstractFetcherThread.fetchOffsetAndTruncate: a follower behind the leader's log start
    /// starts over there (truncateFullyAndStartAt); one ahead of the leader's end cuts back.
    #[tokio::test]
    async fn follower_out_of_range_wipes_or_cuts() {
        let f = part("repl-wipe", "1");
        f.set_state(2, &st(Role::Follower(1), 0, 0, &[1, 2]), None).unwrap();
        let src = part("repl-wipe-src", "1");
        src.set_state(1, &st(Role::Leader, 0, 0, &[1]), None).unwrap();
        lead(&src, 4).await;
        replicate(&src, &f, 0).await;
        f.truncate_to(100, None).unwrap(); // leader's log now starts at 100
        let log = f.log.lock().unwrap();
        assert_eq!((log.segs.len(), log.segs[0].base, log.next, log.epochs.len()), (1, 100, 100, 0));
        assert!(log.producers.is_empty());
        drop(log);
        assert_eq!(f.read_upto(100, 1 << 20, true, Upto::End).unwrap().1.len(), 0);
        assert_eq!(f.read_upto(99, 1, true, Upto::End), Err(OFFSET_OUT_OF_RANGE));
    }

    /// D9: a fetch reply whose second batch is bad still wrote the first one. The next fetch
    /// reports the log end to the leader, which counts it into the high watermark, so it must
    /// be fsynced before follower_append returns the error.
    #[tokio::test]
    async fn follower_fsyncs_batches_written_before_a_failed_append() {
        let store = Store::open(&tmpdir("repl-partial-append")).unwrap();
        store.create_topic("t", 1).unwrap();
        let st = ReplicaState {
            adding: 0,
            role: Role::Follower(1),
            leader_epoch: 0,
            partition_epoch: 0,
            replicas: vec![1, 2],
            isr: vec![1, 2],
        };
        store.set_replica_state("t", 0, 2, &st).unwrap();
        let good = batch(-1, -1, -1, 1, 100);
        let mut bad = good.clone();
        bad[0..8].copy_from_slice(&1i64.to_be_bytes());
        *bad.last_mut().unwrap() ^= 1; // CRC mismatch
        let records = Bytes::from([good, bad].concat());
        let f = ReplicaFetched { hw: 0, leo: 2, records, ..Default::default() };
        assert!(store.follower_append("t", 0, &f).await.is_err());
        let (offset, _, _) = store.follower_position("t", 0).unwrap();
        let synced = store.partition("t", 0).unwrap().log.lock().unwrap().synced;
        assert_eq!((offset, synced), (1, 1), "reported log end must be fsynced");
        // A write failure takes the partition offline without fsync: it stops fetching.
        store.partition("t", 0).unwrap().log.lock().unwrap().offline = true;
        assert_eq!(store.follower_position("t", 0), None);
    }

    /// C3: reconcile can make this node leader (new epoch at its log end) between the fetch
    /// reply and the truncation. Truncating then would cut the leader's log and its new epoch.
    #[tokio::test]
    async fn truncation_is_refused_once_no_longer_follower_in_the_fetch_epoch() {
        let store = Store::open(&tmpdir("repl-trunc-leader")).unwrap();
        store.create_topic("t", 1).unwrap();
        let state = |role, e| ReplicaState {
            adding: 0,
            role,
            leader_epoch: e,
            partition_epoch: e,
            replicas: vec![1, 2],
            isr: vec![1, 2],
        };
        store.set_replica_state("t", 0, 2, &state(Role::Follower(1), 0)).unwrap();
        let p = store.partition("t", 0).unwrap();
        let (_, bytes) = {
            let src = part("repl-trunc-leader-src", "1");
            src.set_state(1, &st(Role::Leader, 0, 0, &[1, 2]), None).unwrap();
            lead(&src, 3).await;
            src.read_upto(0, 1 << 20, true, Upto::End).unwrap()
        };
        let next = p.append_replica(&bytes).unwrap();
        p.clone().make_durable(next).await;
        store.set_replica_state("t", 0, 2, &state(Role::Leader, 1)).unwrap(); // now leads epoch 1 at 3
        let reply = ReplicaFetched { diverging: Some((0, 1)), leo: 1, ..Default::default() };
        assert_eq!(store.follower_truncate("t", 0, 0, &reply).unwrap(), None);
        let log = p.log.lock().unwrap();
        assert_eq!((log.next, log.epochs.clone()), (3, vec![(0, 0), (1, 3)]), "leader log untouched");
    }

    /// A cluster partition serves nothing until metadata gives it a role.
    #[tokio::test]
    async fn cluster_partitions_start_offline() {
        let dir = tmpdir("repl-offline");
        let store = Store::open(&dir).unwrap();
        store.create_topic("t", 1).unwrap();
        store.enter_cluster_mode(1).unwrap();
        store.create_topic("u", 1).unwrap();
        for t in ["t", "u"] {
            let p = store.partition(t, 0).unwrap();
            assert_eq!(
                p.append_as_leader(&batch(-1, -1, -1, 1, 100), false, None).unwrap_err(),
                NOT_LEADER_OR_FOLLOWER
            );
            assert_eq!(p.check_leader(-1), Err(NOT_LEADER_OR_FOLLOWER));
        }
        assert_eq!(store.alloc_producer_id().unwrap(), 1 << 40, "node 1's producer ids");
    }

    /// Partition.maybeIncrementLeaderHW with maximalIsr: while an ISR expansion is in flight the
    /// high watermark waits for the joining replica. Before, it moved on the committed ISR alone
    /// and the controller then committed an ISR member that lacked acknowledged records.
    #[tokio::test]
    async fn hw_waits_for_pending_isr_expansion() {
        let l = part("repl-maximal-expand", "1");
        l.set_state(1, &st(Role::Leader, 0, 1, &[1]), None).unwrap();
        lead(&l, 1).await;
        l.note_fetch(&fetch(2, 0, 1, 0)).unwrap();
        assert_eq!(l.isr_proposal(Instant::now()), Some((0, 1, vec![1, 2])));
        lead(&l, 5).await; // 2 stalls; writes go on
        assert_eq!(hw(&l), 1, "the joining replica holds the high watermark");
        l.set_state(1, &st(Role::Leader, 0, 2, &[1, 2]), None).unwrap();
        assert_eq!(hw(&l), 1, "committed ISR member 2 is at 1");
        l.note_fetch(&fetch(2, 0, 6, 0)).unwrap();
        assert_eq!(hw(&l), 6);
    }

    /// Kafka's shouldWaitForReplicaToJoinIsr: a caught-up replica about to join holds the high
    /// watermark before its expansion is sent (the ISR check runs on a timer here, and writes in
    /// between must not pass the joiner).
    #[tokio::test]
    async fn hw_waits_for_replica_about_to_join() {
        let l = part("repl-maximal-tick", "1");
        l.set_state(1, &st(Role::Leader, 0, 1, &[1]), None).unwrap();
        lead(&l, 1).await;
        l.note_fetch(&fetch(2, 0, 1, 0)).unwrap();
        lead(&l, 3).await;
        assert_eq!(hw(&l), 1);
        assert_eq!(l.isr_proposal(Instant::now()), Some((0, 1, vec![1, 2])));
    }

    /// D8 follow-up, Partition.isReplicaIsrEligible: a fenced broker (also one in controlled
    /// shutdown) that keeps fetching neither joins the ISR nor holds the high watermark.
    #[tokio::test]
    async fn fenced_replica_does_not_hold_the_high_watermark() {
        let l = part("repl-fenced-joiner", "1");
        l.set_state(1, &st(Role::Leader, 0, 1, &[1]), None).unwrap();
        lead(&l, 1).await;
        l.note_fetch(&fetch(2, 0, 1, 0)).unwrap();
        l.set_ineligible(&[2]);
        lead(&l, 3).await;
        assert_eq!(hw(&l), 4, "fenced joiner ignored");
        assert_eq!(l.isr_proposal(Instant::now()), None);
        l.set_ineligible(&[]); // unfenced
        l.note_fetch(&fetch(2, 0, 4, 0)).unwrap();
        assert_eq!(l.isr_proposal(Instant::now()), Some((0, 1, vec![1, 2])));
    }

    /// PendingShrinkIsr.maximalIsr is the old ISR: with one proposal that drops a lagging member
    /// and adds a caught-up one, the high watermark waits for both until it commits.
    #[tokio::test]
    async fn hw_waits_for_shrink_and_expand_in_one_proposal() {
        let l = part("repl-maximal-both", "1");
        l.set_state(1, &st(Role::Leader, 0, 1, &[1, 2]), None).unwrap();
        lead(&l, 2).await;
        l.note_fetch(&fetch(2, 0, 1, 0)).unwrap();
        l.note_fetch(&fetch(3, 0, 1, 0)).unwrap();
        l.log.lock().unwrap().repl.as_mut().unwrap().followers.get_mut(&2).unwrap().caught_up =
            Instant::now() - REPLICA_LAG_MAX - Duration::from_secs(1);
        l.note_fetch(&fetch(3, 0, 2, 0)).unwrap();
        assert_eq!(l.isr_proposal(Instant::now()), Some((0, 1, vec![1, 3])));
        lead(&l, 2).await;
        l.note_fetch(&fetch(3, 0, 4, 0)).unwrap();
        assert_eq!(hw(&l), 1, "2 is still in the committed ISR");
        l.set_state(1, &st(Role::Leader, 0, 2, &[1, 3]), None).unwrap();
        assert_eq!(hw(&l), 4);
    }

    /// Partition.handleAlterPartitionError: INELIGIBLE_REPLICA means the change was not applied,
    /// so the leader goes back to the committed ISR; any other answer (or none) waits for
    /// metadata, and the same change is sent again after the retry time.
    #[tokio::test]
    async fn refused_isr_expansion_releases_the_high_watermark() {
        let l = part("repl-maximal-refused", "1");
        l.set_state(1, &st(Role::Leader, 0, 1, &[1]), None).unwrap();
        lead(&l, 1).await;
        l.note_fetch(&fetch(2, 0, 1, 0)).unwrap();
        assert_eq!(l.isr_proposal(Instant::now()), Some((0, 1, vec![1, 2])));
        // 2 stops fetching: no longer about to join, but the change is in flight.
        l.log.lock().unwrap().repl.as_mut().unwrap().followers.get_mut(&2).unwrap().last_fetch =
            Instant::now() - JOIN_FETCH_AGE - Duration::from_secs(1);
        lead(&l, 2).await;
        assert_eq!(hw(&l), 1);
        let retry = Instant::now() + ALTER_RETRY + Duration::from_secs(1);
        assert_eq!(l.isr_proposal(retry), Some((0, 1, vec![1, 2])), "unanswered: the same change again");
        l.isr_refused(0, 1, &[1, 2], 108); // INVALID_UPDATE_VERSION
        assert_eq!(hw(&l), 1, "may have been applied: wait for metadata");
        l.isr_refused(0, 0, &[1, 2], 107); // INELIGIBLE_REPLICA, for an older partition epoch
        assert_eq!(hw(&l), 1, "an older partition epoch says nothing about this one");
        l.isr_refused(0, 1, &[1, 2], 107);
        assert_eq!(hw(&l), 3);
        assert_eq!(l.isr_proposal(retry + ALTER_RETRY), None);
    }
}

/// Partition.deleteRecordsOnLeader (UnifiedLogTest.testLogStartOffsetMovementDeletesSnapshots,
/// DeleteRecordsRequestTest): the log start moves inside a segment, reads below it are out of
/// range, ListOffsets earliest follows it, it survives a restart, -1 means the high watermark,
/// past the high watermark is refused, compact-only topics refuse, and whole segments below the
/// start go at the next retention pass.
#[tokio::test]
async fn delete_records_moves_log_start() {
    let dir = tmpdir("delrecords");
    {
        let store = Store::open(&dir).unwrap();
        store.create_topic("t", 1).unwrap();
        store.create_topic_with_configs("c", 1, &[("cleanup.policy".into(), "compact".into())]).unwrap();
        let p = store.partition("t", 0).unwrap();
        p.log.lock().unwrap().cfg.segment_bytes = 10_000;
        for i in 0..300 {
            append(&p, &batch(-1, -1, -1, 1, now_ms() + i)).await.unwrap(); // not expired
        }
        let t = Duration::from_secs(1);
        assert_eq!(store.delete_records("t", 0, 50, t).await, (50, 0));
        assert_eq!(p.log_start(), 50);
        assert_eq!(p.read(49, 1 << 20, true).unwrap_err(), OFFSET_OUT_OF_RANGE);
        assert!(p.read(50, 1 << 20, true).is_ok());
        assert_eq!(p.offset_for(-2), (-1, 50));
        assert_eq!(store.delete_records("t", 0, 10, t).await, (50, 0)); // never backwards
        assert_eq!(store.delete_records("t", 0, 301, t).await, (-1, OFFSET_OUT_OF_RANGE));
        assert_eq!(store.delete_records("t", 0, -7, t).await, (-1, OFFSET_OUT_OF_RANGE));
        assert_eq!(store.delete_records("c", 0, 0, t).await, (-1, POLICY_VIOLATION));
        assert_eq!(store.delete_records("nope", 0, 0, t).await, (-1, UNKNOWN_TOPIC_OR_PARTITION));
        assert_eq!(store.delete_records("t", 0, 140, t).await, (140, 0));
        assert_eq!(p.retain(now_ms(), false).unwrap(), 1); // the first segment (0..133) is wholly below
        assert_eq!(p.log_start(), 140);
    }
    let store = Store::open(&dir).unwrap();
    let p = store.partition("t", 0).unwrap();
    assert_eq!(p.log_start(), 140);
    assert_eq!(store.delete_records("t", 0, -1, Duration::from_secs(1)).await, (300, 0));
    assert_eq!(p.log_start(), 300);
    fs::remove_dir_all(&dir).unwrap();
}

fn flush_cfg(store: &Store, topic: &str, messages: &str, ms: &str) {
    let set = |k: &str, v: &str| (k.to_string(), Some(v.to_string()));
    store.set_topic_configs(topic, &[set("flush.messages", messages), set("flush.ms", ms)]).unwrap();
}

fn synced(p: &Partition) -> (i64, i64, i64) {
    let log = p.log.lock().unwrap();
    (log.durable, log.hw, log.synced)
}

/// flush.messages above 1: the ack and the high watermark don't wait for fsync; flush.ms does it.
#[tokio::test]
async fn ack_before_fsync_flushes_after_flush_ms() {
    let dir = tmpdir("ackfirst");
    let store = Store::open(&dir).unwrap();
    store.create_topic("t", 1).unwrap();
    flush_cfg(&store, "t", "1000", "30");
    let p = store.partition("t", 0).unwrap();
    assert_eq!(append(&p, &batch(-1, -1, -1, 3, 100)).await, Ok(0));
    assert_eq!(synced(&p), (3, 3, 0), "acked and visible before any fsync");
    tokio::time::sleep(Duration::from_millis(300)).await;
    assert_eq!(synced(&p), (3, 3, 3), "flush.ms fsynced it");
    drop(store);
    // Everything acked is there after a restart.
    let store = Store::open(&dir).unwrap();
    assert_eq!(store.partition("t", 0).unwrap().log.lock().unwrap().next, 3);
}

/// flush.messages records waiting trigger the fsync without waiting for flush.ms.
#[tokio::test]
async fn ack_before_fsync_flushes_after_flush_messages() {
    let dir = tmpdir("ackcount");
    let store = Store::open(&dir).unwrap();
    store.create_topic("t", 1).unwrap();
    flush_cfg(&store, "t", "5", "3600000");
    let p = store.partition("t", 0).unwrap();
    append(&p, &batch(-1, -1, -1, 3, 100)).await.unwrap();
    tokio::time::sleep(Duration::from_millis(50)).await;
    assert_eq!(synced(&p).2, 0, "3 < flush.messages: no fsync yet");
    append(&p, &batch(-1, -1, -1, 3, 100)).await.unwrap();
    tokio::time::sleep(Duration::from_millis(200)).await;
    assert_eq!(synced(&p), (6, 6, 6));
}

/// Back to the default: the next ack fsyncs even though earlier acks moved `durable` past it.
#[tokio::test]
async fn back_to_fsync_before_ack_fsyncs_again() {
    let dir = tmpdir("ackback");
    let store = Store::open(&dir).unwrap();
    store.create_topic("t", 1).unwrap();
    flush_cfg(&store, "t", "1000", "3600000");
    let p = store.partition("t", 0).unwrap();
    append(&p, &batch(-1, -1, -1, 3, 100)).await.unwrap();
    assert_eq!(synced(&p), (3, 3, 0));
    flush_cfg(&store, "t", "1", "100");
    let (_, target) = p.append(&batch(-1, -1, -1, 2, 100)).unwrap();
    p.clone().make_durable(target).await;
    assert_eq!(synced(&p), (5, 5, 5), "fsync before the ack covers the earlier records too");
    // An already-covered target returns without another fsync.
    p.clone().make_durable(4).await;
    assert_eq!(synced(&p), (5, 5, 5));
}

#[test]
fn flush_configs_validate_like_kafka() {
    assert!(validate_config("flush.messages", "1").is_ok());
    assert!(validate_config("flush.messages", "9223372036854775807").is_ok());
    assert!(validate_config("flush.messages", "0").is_err());
    assert!(validate_config("flush.ms", "0").is_ok());
    assert!(validate_config("flush.ms", "-1").is_err());
    assert!(validate_config("flush.ms", "1s").is_err());
    assert!(!LogConfig::new(&BTreeMap::new()).ack_before_fsync(), "fsync before ack is the default");
}

/// ReplicaManager.handleProduceAppend: transactional batches of more than one (producer id,
/// epoch) in one Produce are refused whole (InvalidPidMappingException). Before, every partition
/// was verified as the last batch's producer, so a batch of another producer id was appended
/// with an open transaction no coordinator knew, and that partition's LSO never moved again.
#[tokio::test]
async fn transactional_produce_with_two_producers_is_refused() {
    use kafka_protocol::protocol::StrBytes;
    const INVALID_PRODUCER_ID_MAPPING: i16 = 49;
    let dir = tmpdir("txn-two-pids");
    let b = broker(&dir);
    b.store.create_topic("t", 2).unwrap();
    let az = crate::auth::Authz {
        sec: Arc::new(crate::auth::Security::disabled()),
        principal: "User:ANONYMOUS".into(),
        host: "h".into(),
    };
    let init = InitProducerIdRequest::default()
        .with_transactional_id(Some(StrBytes::from_static_str("tx").into()))
        .with_transaction_timeout_ms(60_000);
    let r = crate::txn::init_producer_id(&b, init, 5, &az).await;
    assert_eq!(r.error_code, 0);
    let (pid, epoch) = (r.producer_id.0, r.producer_epoch);
    let req = |batches: Vec<(i32, Vec<u8>)>| {
        let batches = batches.into_iter().map(|(p, x)| (p, Bytes::from(x))).collect();
        crate::client::produce_request("t", batches, -1)
            .with_transactional_id(Some(StrBytes::from_static_str("tx").into()))
    };
    let checks = |r| {
        let b = b.clone();
        async move {
            let out = crate::txn::verify_produce(&b, &r, 12).await;
            [0, 1].map(|p| out.get(&("t".to_string(), p)).map(|r| r.map(|g| g.is_some())))
        }
    };
    // Another producer id, and the same id at another epoch: the whole request is refused.
    for other in [txn_batch(999_999, 0, 0, 1, now_ms()), txn_batch(pid, epoch + 5, 0, 1, now_ms())] {
        let r = req(vec![(0, other), (1, txn_batch(pid, epoch, 0, 1, now_ms()))]);
        assert_eq!(checks(r).await, [Some(Err(INVALID_PRODUCER_ID_MAPPING)); 2]);
    }
    let r = req(vec![(0, txn_batch(pid, epoch, 0, 1, now_ms())), (1, txn_batch(pid, epoch, 0, 1, now_ms()))]);
    assert_eq!(checks(r).await, [Some(Ok(true)); 2]);
    let _ = fs::remove_dir_all(&dir);
}

/// The node journal (journal.rs, docs/design/journal.md). "Power loss" is simulated by cutting
/// segment files back to what was fsynced; the journal must put back every acked batch, once.
mod journal_tests {
    use super::*;

    fn seg(dir: &Path, part: &str) -> PathBuf {
        dir.join(part).join(SEGMENT)
    }

    fn len(path: &Path) -> u64 {
        fs::metadata(path).unwrap().len()
    }

    /// Drops the segment bytes past `to`, as a power loss drops what was never fsynced.
    fn lose(path: &Path, to: u64) {
        OpenOptions::new().write(true).open(path).unwrap().set_len(to).unwrap();
    }

    fn journal_files(dir: &Path) -> Vec<String> {
        let Ok(rd) = fs::read_dir(dir.join(journal::DIR)) else { return vec![] };
        let mut v: Vec<_> = rd.map(|e| e.unwrap().file_name().into_string().unwrap()).collect();
        v.sort();
        v
    }

    fn log_end(p: &Partition) -> (i64, i64, i64) {
        let log = p.log.lock().unwrap();
        (log.start, log.hw, log.next)
    }

    #[test]
    fn records_decode_and_stop_at_a_torn_tail() {
        let id = Uuid::new_v4();
        let (mut buf, mut ends) = (vec![], vec![0]);
        for i in 0..3 {
            let b = batch(-1, -1, -1, i + 1, 100);
            buf.extend(journal::head(journal::WITH_EPOCH, id, i, 7, &b));
            buf.extend(&b);
            ends.push(buf.len());
        }
        let (recs, n) = journal::decode(&buf);
        assert_eq!(n, buf.len());
        assert_eq!(recs.len(), 3);
        for (i, r) in recs.iter().enumerate() {
            assert_eq!((r.kind, r.topic, r.partition, r.generation), (journal::WITH_EPOCH, id, i as i32, 7));
            assert_eq!(r.batch, &batch(-1, -1, -1, i as i32 + 1, 100)[..]);
        }
        // Cut anywhere: only whole records before the cut.
        for cut in 0..buf.len() {
            let (recs, n) = journal::decode(&buf[..cut]);
            let whole = ends.iter().rposition(|e| *e <= cut).unwrap();
            assert_eq!((recs.len(), n), (whole, ends[whole]), "cut at {cut}");
        }
        // Any changed byte of the second record ends decoding before it.
        for at in ends[1]..ends[2] {
            let mut bad = buf.clone();
            bad[at] ^= 0x10;
            assert_eq!(journal::decode(&bad).1, ends[1], "byte {at}");
        }
        // A zero-filled tail (the file system extended the file, the data never landed).
        let mut zeros = buf.clone();
        zeros.extend([0u8; 200]);
        assert_eq!(journal::decode(&zeros).1, buf.len());
        // Many partitions in one round.
        let mut many = vec![];
        let b = batch(-1, -1, -1, 1, 1);
        for p in 0..10_000 {
            many.extend(journal::head(journal::PLAIN, id, p, 0, &b));
            many.extend(&b);
        }
        let (recs, n) = journal::decode(&many);
        assert_eq!((recs.len(), n), (10_000, many.len()));
        assert!(recs.iter().enumerate().all(|(i, r)| r.partition == i as i32));
    }

    #[tokio::test]
    async fn replays_what_the_segments_lost_once() {
        let dir = tmpdir("journal-replay");
        let store = Store::open_with(std::slice::from_ref(&dir), true).unwrap();
        store.create_topic("t", 2).unwrap();
        for i in 0..20 {
            append(&store.partition("t", i % 2).unwrap(), &batch(-1, -1, -1, 1 + i, 100)).await.unwrap();
        }
        let parts = [0, 1].map(|i| store.partition("t", i).unwrap());
        let before = parts.each_ref().map(|p| read_batches(p, 0));
        let ends = parts.each_ref().map(|p| log_end(p));
        assert_eq!(ends[0].1, ends[0].2, "acked means visible");
        let seg1 = len(&seg(&dir, "t-1"));
        drop((parts, store));
        let saved: Vec<_> =
            journal_files(&dir).iter().map(|f| fs::read(dir.join(journal::DIR).join(f)).unwrap()).collect();
        assert_eq!(saved.len(), 1);

        // Nothing past the topic's creation was fsynced in partition 0; partition 1 kept a torn
        // prefix (recovery cuts it at a batch boundary).
        lose(&seg(&dir, "t-0"), 0);
        lose(&seg(&dir, "t-1"), seg1 / 2 + 7);
        let check = |store: &Store| {
            for i in 0..2 {
                let p = store.partition("t", i).unwrap();
                assert_eq!(read_batches(&p, 0), before[i as usize], "partition {i}");
                assert_eq!(log_end(&p), ends[i as usize]);
            }
        };
        // Replayed also without the flag.
        let store = Store::open(&dir).unwrap();
        check(&store);
        assert!(journal_files(&dir).is_empty(), "replayed journal deleted");
        drop(store);

        // A crash during replay: some batches back, the journal still there. Again, and once more
        // with nothing to do.
        fs::create_dir_all(dir.join(journal::DIR)).unwrap();
        fs::write(dir.join(journal::DIR).join("00000000000000000000.journal"), &saved[0]).unwrap();
        lose(&seg(&dir, "t-0"), len(&seg(&dir, "t-0")) / 3);
        check(&Store::open_with(std::slice::from_ref(&dir), true).unwrap());
        fs::write(dir.join(journal::DIR).join("00000000000000000005.journal"), &saved[0]).unwrap();
        let store = Store::open_with(std::slice::from_ref(&dir), true).unwrap();
        check(&store);
        assert_eq!(journal_files(&dir), ["00000000000000000006.journal"], "the next file follows the replayed ones");
        drop(store);
        let _ = fs::remove_dir_all(&dir);
    }

    /// A truncated batch never comes back from the journal (follower truncation, reassignment).
    #[tokio::test]
    async fn truncation_is_not_undone_by_replay() {
        let dir = tmpdir("journal-trunc");
        let store = Store::open_with(std::slice::from_ref(&dir), true).unwrap();
        store.create_topic("t", 1).unwrap();
        let p = store.partition("t", 0).unwrap();
        for _ in 0..5 {
            append(&p, &batch(-1, -1, -1, 1, 100)).await.unwrap();
        }
        assert!(p.truncate_to(2, None).unwrap());
        let durable = len(&seg(&dir, "t-0"));
        // New batches at the cut offsets, with other contents (two records each).
        for _ in 0..3 {
            append(&p, &batch(-1, -1, -1, 2, 200)).await.unwrap();
        }
        let before = read_batches(&p, 0);
        assert_eq!(before.iter().map(|b| b.0).collect::<Vec<_>>(), [0, 1, 2, 4, 6]);
        drop((p, store));
        assert_eq!(fs::read_to_string(dir.join("t-0").join(journal::GENERATION)).unwrap(), "1");
        lose(&seg(&dir, "t-0"), durable);
        let store = Store::open(&dir).unwrap();
        assert_eq!(read_batches(&store.partition("t", 0).unwrap(), 0), before);
        drop(store);

        // Truncated and nothing new: the log stays cut.
        let store = Store::open_with(std::slice::from_ref(&dir), true).unwrap();
        let p = store.partition("t", 0).unwrap();
        assert!(p.truncate_to(4, None).unwrap());
        let durable = len(&seg(&dir, "t-0"));
        drop((p, store));
        lose(&seg(&dir, "t-0"), durable);
        let p = Store::open(&dir).unwrap().partition("t", 0).unwrap();
        assert_eq!(log_end(&p).2, 4);
        let _ = fs::remove_dir_all(&dir);
    }

    /// Records of a deleted topic match nothing, also when a new topic takes its name.
    #[tokio::test]
    async fn deleted_and_recreated_topic() {
        let dir = tmpdir("journal-delete");
        let store = Store::open_with(std::slice::from_ref(&dir), true).unwrap();
        store.create_topic("t", 1).unwrap();
        store.create_topic("gone", 1).unwrap();
        for name in ["t", "gone"] {
            for _ in 0..3 {
                append(&store.partition(name, 0).unwrap(), &batch(-1, -1, -1, 1, 100)).await.unwrap();
            }
        }
        store.delete_topic("t").unwrap();
        store.delete_topic("gone").unwrap();
        store.create_topic("t", 1).unwrap();
        append(&store.partition("t", 0).unwrap(), &batch(-1, -1, -1, 4, 200)).await.unwrap();
        let before = read_batches(&store.partition("t", 0).unwrap(), 0);
        drop(store);
        lose(&seg(&dir, "t-0"), 0);
        let store = Store::open(&dir).unwrap();
        assert_eq!(read_batches(&store.partition("t", 0).unwrap(), 0), before);
        assert!(store.topic("gone").is_none() && !dir.join("gone-0").exists());
        let _ = fs::remove_dir_all(&dir);
    }

    /// DeleteRecords moved the log start: replay keeps it there.
    #[tokio::test]
    async fn log_start_survives_replay() {
        let dir = tmpdir("journal-start");
        let store = Store::open_with(std::slice::from_ref(&dir), true).unwrap();
        store.create_topic("t", 1).unwrap();
        let p = store.partition("t", 0).unwrap();
        for _ in 0..5 {
            append(&p, &batch(-1, -1, -1, 1, 100)).await.unwrap();
        }
        assert_eq!(p.advance_start(3, None), Ok(3));
        drop((p, store));
        lose(&seg(&dir, "t-0"), 0);
        let p = Store::open(&dir).unwrap().partition("t", 0).unwrap();
        assert_eq!(log_end(&p), (3, 5, 5));
        let _ = fs::remove_dir_all(&dir);
    }

    /// Producer state, transactions and markers come back with the batches.
    #[tokio::test]
    async fn transactions_survive_replay() {
        let dir = tmpdir("journal-txn");
        let store = Store::open_with(std::slice::from_ref(&dir), true).unwrap();
        store.create_topic("t", 1).unwrap();
        let p = store.partition("t", 0).unwrap();
        // Timestamps of now: an old one would roll the segment (segment.ms) and fsync it.
        let ts = now_ms();
        txn_append(&p, &txn_batch(7, 0, 0, 2, ts)).await.unwrap();
        marker(&p, 7, 0, false, false).await.unwrap();
        txn_append(&p, &txn_batch(7, 0, 2, 1, ts)).await.unwrap();
        assert_eq!(files(&dir.join("t-0"), "log"), [0]);
        let state = |p: &Partition| {
            let log = p.log.lock().unwrap();
            (log.lso(), log.aborted.len(), log.producers[&7].recent.back().map(|r| r.1))
        };
        let want = state(&p);
        assert_eq!(want, (3, 1, Some(2)));
        drop((p, store));
        lose(&seg(&dir, "t-0"), 0);
        let store = Store::open(&dir).unwrap();
        assert_eq!(state(&store.partition("t", 0).unwrap()), want);
        // The idempotent retry of the last batch is still a duplicate.
        assert_eq!(store.partition("t", 0).unwrap().append(&txn_batch(7, 0, 2, 1, ts)).map(|r| r.0), Ok(3));
        let _ = fs::remove_dir_all(&dir);
    }

    /// A follower's appends keep their leader epochs through replay (epoch cache entries past
    /// the recovered log end are dropped on load and come back with the batches).
    #[tokio::test]
    async fn follower_appends_replay_with_their_epochs() {
        let dir = tmpdir("journal-follower");
        let store = Store::open_with(std::slice::from_ref(&dir), true).unwrap();
        store.create_topic("t", 1).unwrap();
        let p = store.partition("t", 0).unwrap();
        let st = ReplicaState {
            adding: 0,
            role: Role::Follower(1),
            leader_epoch: 3,
            partition_epoch: 0,
            replicas: vec![1, 2],
            isr: vec![1, 2],
        };
        p.set_state(2, &st, None).unwrap();
        // The leader's batches: offsets 0..3 in epoch 1, 4..5 in epoch 3.
        let mut records = vec![];
        for (base, epoch) in [(0i64, 1i32), (2, 1), (4, 3)] {
            let mut b = batch(-1, -1, -1, 2, 100);
            b[..8].copy_from_slice(&base.to_be_bytes());
            b[12..16].copy_from_slice(&epoch.to_be_bytes());
            records.extend(b);
        }
        let next = p.append_replica(&records).unwrap();
        p.clone().make_durable(next).await;
        let want = (read_batches_end(&p), p.log.lock().unwrap().epochs.clone());
        assert_eq!(want.1, [(1, 0), (3, 4)]);
        drop((p, store));
        lose(&seg(&dir, "t-0"), 0);
        let p = Store::open(&dir).unwrap().partition("t", 0).unwrap();
        assert_eq!((read_batches_end(&p), p.log.lock().unwrap().epochs.clone()), want);
        let _ = fs::remove_dir_all(&dir);
    }

    fn read_batches_end(p: &Partition) -> Vec<u8> {
        p.read_upto(0, 1 << 20, true, Upto::End).unwrap().1.to_vec()
    }

    /// A hold (a produce still queuing) delays an idle writer only briefly, even if never released.
    #[tokio::test]
    async fn a_held_writer_still_writes() {
        let dir = tmpdir("journal-hold");
        let store = Store::open_with(std::slice::from_ref(&dir), true).unwrap();
        store.create_topic("t", 1).unwrap();
        let p = store.partition("t", 0).unwrap();
        let hold = store.journal_hold();
        let t0 = std::time::Instant::now();
        append(&p, &batch(-1, -1, -1, 1, 100)).await.unwrap();
        assert!(t0.elapsed() < Duration::from_secs(1), "{:?}", t0.elapsed());
        drop(hold);
        append(&p, &batch(-1, -1, -1, 1, 100)).await.unwrap();
        assert_eq!(log_end(&p).1, 2);
        let _ = fs::remove_dir_all(&dir);
    }

    /// Closed journal files go once a maintenance pass fsynced every segment.
    #[tokio::test]
    async fn maintenance_trims_closed_files() {
        let dir = tmpdir("journal-trim");
        let store = Store::open_with(std::slice::from_ref(&dir), true).unwrap();
        store.journal.as_ref().unwrap().rotate_at.store(1, std::sync::atomic::Ordering::Relaxed);
        store.create_topic("t", 2).unwrap();
        for i in 0..6 {
            append(&store.partition("t", i % 2).unwrap(), &batch(-1, -1, -1, 1, now_ms())).await.unwrap();
        }
        let closed = store.journal.as_ref().unwrap().closed();
        assert!(closed.len() >= 5, "{closed:?}");
        let parts = (0..2).map(|i| (store.partition("t", i).unwrap(), false)).collect();
        maintain(parts, &closed);
        assert_eq!(journal_files(&dir).len(), 1, "only the open file stays");
        let before = [0, 1].map(|i| read_batches(&store.partition("t", i).unwrap(), 0));
        drop(store);
        let store = Store::open(&dir).unwrap();
        assert_eq!([0, 1].map(|i| read_batches(&store.partition("t", i).unwrap(), 0)), before);
        let _ = fs::remove_dir_all(&dir);
    }

    /// Batches written while the journal is busy skip it and are acked by a segment fsync; the
    /// batches after them skip it too until that fsync, so replay never leaves a gap.
    #[tokio::test]
    async fn a_busy_journal_is_skipped() {
        let dir = tmpdir("journal-busy");
        let store = Store::open_with(std::slice::from_ref(&dir), true).unwrap();
        store.create_topic("t", 1).unwrap();
        let p = store.partition("t", 0).unwrap();
        let journaled = || p.log.lock().unwrap().journaled;
        append(&p, &batch(-1, -1, -1, 1, 100)).await.unwrap();
        let first = journaled();
        assert!(first > 0);

        store.journal.as_ref().unwrap().busy_above.store(0, std::sync::atomic::Ordering::Relaxed);
        let busy = store.journal_hold().unwrap().queued(); // one produce waits for its ack: busy
        let (_, target) = p.append(&batch(-1, -1, -1, 1, 100)).unwrap();
        assert_eq!(journaled(), first, "skipped");
        drop(busy);
        // Not busy any more, but the skipped batch is not fsynced yet: this one skips too.
        let (_, target2) = p.append(&batch(-1, -1, -1, 1, 100)).unwrap();
        assert_eq!(journaled(), first, "follows the skipped batch");
        assert_eq!(log_end(&p).1, 1, "not acked before the segment fsync");
        p.clone().make_durable(target).await;
        p.clone().make_durable(target2).await;
        assert_eq!(log_end(&p).1, 3);
        let synced = len(&seg(&dir, "t-0"));
        // The segment fsync covered them: back to the journal.
        append(&p, &batch(-1, -1, -1, 1, 100)).await.unwrap();
        assert!(journaled() > first);
        let before = read_batches(&p, 0);
        drop((p, store));

        // Power loss: only what the segment fsync covered stays; the journal puts back the rest.
        lose(&seg(&dir, "t-0"), synced);
        let p = Store::open(&dir).unwrap().partition("t", 0).unwrap();
        assert_eq!(read_batches(&p, 0), before);
        assert_eq!(log_end(&p), (0, 4, 4));
        let _ = fs::remove_dir_all(&dir);
    }

    /// Topics that ack before fsync skip the journal; switching back fsyncs the segment first.
    #[tokio::test]
    async fn ack_before_fsync_topics_skip_the_journal() {
        let dir = tmpdir("journal-fast");
        let store = Store::open_with(std::slice::from_ref(&dir), true).unwrap();
        store.create_topic_with_configs("t", 1, &[("flush.messages".into(), "1000".into())]).unwrap();
        let p = store.partition("t", 0).unwrap();
        append(&p, &batch(-1, -1, -1, 1, 100)).await.unwrap();
        assert_eq!(p.log.lock().unwrap().journaled, 0);
        store.set_topic_configs("t", &[("flush.messages".into(), None)]).unwrap();
        let durable = len(&seg(&dir, "t-0"));
        append(&p, &batch(-1, -1, -1, 1, 100)).await.unwrap();
        assert!(p.log.lock().unwrap().journaled > 0);
        let before = read_batches(&p, 0);
        drop((p, store));
        lose(&seg(&dir, "t-0"), durable);
        assert_eq!(read_batches(&Store::open(&dir).unwrap().partition("t", 0).unwrap(), 0), before);
        let _ = fs::remove_dir_all(&dir);
    }

    /// Disk full on the journal: the broker exits before acking (as on a failed fsync); every
    /// acked batch is there after restart, also when only the journal held it.
    #[test]
    fn write_failure_exits_without_ack() {
        let dir = tmpdir("journal-full");
        let out = run_child("data::tests::journal_tests::child_journal_full", &dir, "trap '' XFSZ; ulimit -f 128");
        let stdout = String::from_utf8_lossy(&out.stdout);
        assert_eq!(
            out.status.code(),
            Some(1),
            "child must exit(1): {stdout}\n{}",
            String::from_utf8_lossy(&out.stderr)
        );
        let acked = stdout.lines().filter(|l| l.starts_with("ACKED")).count();
        assert!(acked > 20, "{stdout}");
        lose(&seg(&dir, "t-0"), 0);
        let p = Store::open(&dir).unwrap().partition("t", 0).unwrap();
        let got = read_batches(&p, 0).len();
        assert!(got == acked || got == acked + 1, "acked {acked}, found {got}");
        let _ = fs::remove_dir_all(&dir);
    }

    #[tokio::test]
    #[ignore = "child process of write_failure_exits_without_ack"]
    async fn child_journal_full() {
        let Some(dir) = child_mode("data::tests::journal_tests::child_journal_full") else { return };
        let store = Store::open_with(std::slice::from_ref(&dir), true).unwrap();
        store.create_topic("t", 1).unwrap();
        let p = store.partition("t", 0).unwrap();
        let big = validate::tests::encode(0, -1, -1, -1, 1, &[validate::tests::record(0, 0, None, &[7u8; 1030])]);
        for _ in 0..10_000 {
            append(&p, &big).await.unwrap();
            println!("ACKED");
        }
        panic!("the file size limit never hit");
    }
}

// ---------------------------------------------------------------------------
// Several data dirs (dirs.rs; Kafka: LogManagerTest, ReplicaManagerTest log dir cases).

fn one(n: u8) -> Vec<u8> {
    validate::tests::encode(0, -1, -1, -1, 1, &[validate::tests::record(0, 0, None, &[n; 10])])
}

async fn put(s: &Store, t: &str, p: i32, n: u8) -> Result<i64, i16> {
    let part = s.partition(t, p).unwrap();
    let (base, target) = part.append(&one(n))?;
    if !part.clone().make_durable(target).await {
        return Err(KAFKA_STORAGE_ERROR);
    }
    Ok(base)
}

fn dir_of(s: &Store, t: &str, p: i32) -> usize {
    s.partition(t, p).unwrap().log_dir.index
}

fn ends(s: &Store, t: &str, p: i32) -> i64 {
    s.partition(t, p).unwrap().log.lock().unwrap().next
}

/// LogManagerTest.testCreateLogWithLogDirFallback / testNextLogDirs: new partitions go to the dir
/// with the fewest; one dir writes nothing new; a dir missing at startup (an empty mount point)
/// stays offline and its partitions are refused, not recreated (LogManager.createLog with offline
/// dirs); once it is back everything is there; the metadata dir must stay first.
#[tokio::test]
async fn data_dirs_placement_and_missing_dir() {
    let root = tmpdir("dirs-place");
    let (a, b) = (root.join("a"), root.join("b"));
    let s = Store::open_with(std::slice::from_ref(&a), false).unwrap();
    s.create_topic("t", 1).unwrap();
    put(&s, "t", 0, 1).await.unwrap();
    drop(s);
    assert!(!a.join("log-dirs").exists() && !a.join("vayu-log-dir").exists(), "one dir: same layout");
    let both = [a.clone(), b.clone()];
    let s = Store::open_with(&both, false).unwrap();
    assert!(b.join("vayu-log-dir").exists() && a.join("log-dirs").exists());
    s.create_topic("u", 3).unwrap();
    assert_eq!((0..3).map(|p| dir_of(&s, "u", p)).collect::<Vec<_>>(), [1, 0, 1]);
    for p in 0..3 {
        put(&s, "u", p, p as u8).await.unwrap();
    }
    drop(s);
    fs::rename(&b, root.join("b-away")).unwrap();
    fs::create_dir(&b).unwrap();
    let s = Store::open_with(&both, false).unwrap();
    assert!(s.dir_offline());
    s.recreate_lost().unwrap();
    let u0 = s.partition("u", 0).unwrap();
    assert!(u0.log.lock().unwrap().missing);
    assert_eq!(u0.append(&one(9)), Err(KAFKA_STORAGE_ERROR));
    assert_eq!(u0.read(0, 1 << 20, true).map(|r| r.0), Err(KAFKA_STORAGE_ERROR));
    assert_eq!(put(&s, "u", 1, 7).await, Ok(1), "the other dir serves");
    let offline: Vec<_> = s.offline_partitions().into_iter().map(|(t, p, _)| (t, p)).collect();
    assert_eq!(offline, [("u".to_string(), 0), ("u".to_string(), 2)]);
    assert!(fs::read_dir(&b).unwrap().next().is_none(), "nothing written to the empty mount point");
    drop((u0, s));
    fs::remove_dir(&b).unwrap();
    fs::rename(root.join("b-away"), &b).unwrap();
    let s = Store::open_with(&both, false).unwrap();
    assert!(!s.dir_offline());
    assert_eq!((ends(&s, "u", 0), ends(&s, "u", 1), ends(&s, "u", 2)), (1, 2, 1));
    drop(s);
    assert!(Store::open_with(&[b.clone(), a.clone()], false).is_err(), "the metadata dir must stay first");
    fs::create_dir(root.join("c")).unwrap();
    fs::write(root.join("c/stray"), "x").unwrap();
    assert!(Store::open_with(&[a.clone(), root.join("c")], false).is_err(), "a non-empty foreign dir");
    // A partition in two dirs: LogManager refuses to start ("Duplicate log directories").
    fs::create_dir(b.join("t-0")).unwrap();
    assert!(Store::open_with(&both, false).is_err());
    fs::remove_dir_all(&root).unwrap();
}

/// AlterReplicaLogDirs (ReplicaManagerTest.testFutureReplicaHasNoCleanupOnAlterLogDirs and the
/// ReplicaAlterLogDirsThread tests): the log moves while it takes appends, ends identical in the
/// other dir, survives a restart; a crash between the two renames keeps the old copy.
#[tokio::test]
async fn data_dirs_move_while_appending() {
    let root = tmpdir("dirs-move");
    let (a, b) = (root.join("a"), root.join("b"));
    let both = [a.clone(), b.clone()];
    let s = Store::open_with(&both, false).unwrap();
    s.create_topic_with_configs("m", 1, &[("segment.bytes".into(), "1048576".into())]).unwrap();
    assert_eq!(dir_of(&s, "m", 0), 0);
    let big = validate::tests::encode(0, -1, -1, -1, 1, &[validate::tests::record(0, 0, None, &[5; 100_000])]);
    let p = s.partition("m", 0).unwrap();
    for _ in 0..60 {
        let (_, t) = p.append(&big).unwrap();
        assert!(p.clone().make_durable(t).await);
    }
    drop(p);
    assert!(s.partition("m", 0).unwrap().log.lock().unwrap().segs.len() > 3);
    assert_eq!(s.alter_replica_dir("m", 0, "/no/such/dir"), Err(57)); // LOG_DIR_NOT_FOUND
    assert_eq!(s.alter_replica_dir("nope", 0, b.to_str().unwrap()), Err(9)); // REPLICA_NOT_AVAILABLE
    s.alter_replica_dir("m", 0, b.to_str().unwrap()).unwrap();
    let mut n = 60;
    let t0 = std::time::Instant::now();
    while dir_of(&s, "m", 0) != 1 {
        match put(&s, "m", 0, 1).await {
            Err(UNKNOWN_TOPIC_OR_PARTITION) => {} // the old log, swapped out meanwhile: retriable
            r => {
                assert_eq!(r, Ok(n), "appends go on during the move");
                n += 1;
            }
        }
        assert!(t0.elapsed() < Duration::from_secs(30), "the move never finished");
    }
    for _ in 0..5 {
        assert_eq!(put(&s, "m", 0, 2).await, Ok(n));
        n += 1;
    }
    let info = s.describe_dirs();
    assert!(info[0].parts.is_empty() && info[1].parts.iter().any(|x| x.0 == "m" && !x.3));
    assert!(b.join("m-0").is_dir() && !a.join("m-0").exists() && !a.join("m-0.delete").exists());
    let read = |s: &Store| {
        let p = s.partition("m", 0).unwrap();
        let (mut at, mut got) = (0, 0);
        loop {
            let (_, data) = p.read(at, 1 << 20, true).unwrap();
            if data.is_empty() {
                return got;
            }
            let mut i = 0;
            while i < data.len() {
                at = i64_at(&data, i) + i32_at(&data, i + 23) as i64 + 1;
                got += 1;
                i += 12 + i32_at(&data, i + 8) as usize;
            }
        }
    };
    assert_eq!(read(&s), n);
    drop(s);
    let s = Store::open_with(&both, false).unwrap();
    assert_eq!((dir_of(&s, "m", 0), read(&s)), (1, n));
    drop(s);
    // Crashed after renaming the old copy away but before the new one was in place.
    fs::rename(b.join("m-0"), a.join("m-0.delete")).unwrap();
    fs::create_dir(b.join("m-0.move")).unwrap();
    let s = Store::open_with(&both, false).unwrap();
    assert_eq!((dir_of(&s, "m", 0), read(&s)), (0, n));
    assert!(!b.join("m-0.move").exists());
    drop(s);
    fs::remove_dir_all(&root).unwrap();
}

/// An fsync failure in a data dir other than the first takes that dir offline instead of
/// exiting (LogDirFailureChannel, ReplicaManager.handleLogDirFailure): the produce is not acked,
/// every partition in the dir refuses work, the other dir keeps serving.
#[test]
fn fsync_failure_in_extra_dir_takes_only_that_dir_offline() {
    let dir = tmpdir("dirs-fsync");
    let out = run_child("data::tests::child_extra_dir_fsync_failure", &dir, "true");
    let stdout = String::from_utf8_lossy(&out.stdout);
    assert!(out.status.success(), "child failed: {stdout}\n{}", String::from_utf8_lossy(&out.stderr));
    assert!(stdout.contains("DIR OFFLINE OK"), "{stdout}");
    let _ = fs::remove_dir_all(&dir);
}

#[tokio::test]
#[ignore = "child process of fsync_failure_in_extra_dir_takes_only_that_dir_offline"]
async fn child_extra_dir_fsync_failure() {
    let Some(dir) = child_mode("data::tests::child_extra_dir_fsync_failure") else { return };
    let s = Store::open_with(&[dir.join("a"), dir.join("b")], false).unwrap();
    s.create_topic("f", 4).unwrap();
    assert_eq!((0..4).map(|p| dir_of(&s, "f", p)).collect::<Vec<_>>(), [0, 1, 0, 1]);
    for p in 0..4 {
        put(&s, "f", p, 1).await.unwrap();
    }
    FAIL_FSYNC.store(true, std::sync::atomic::Ordering::Relaxed);
    assert_eq!(put(&s, "f", 1, 2).await, Err(KAFKA_STORAGE_ERROR), "never acked");
    FAIL_FSYNC.store(false, std::sync::atomic::Ordering::Relaxed);
    assert!(s.dirs()[1].failed());
    for _ in 0..50 {
        if s.partition("f", 3).unwrap().log.lock().unwrap().offline {
            break;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    assert_eq!(put(&s, "f", 3, 2).await, Err(KAFKA_STORAGE_ERROR), "the whole dir is offline");
    assert_eq!(put(&s, "f", 0, 2).await, Ok(1), "the first dir serves");
    assert_eq!(s.alter_replica_dir("f", 0, dir.join("b").to_str().unwrap()), Err(KAFKA_STORAGE_ERROR));
    let described = s.describe_dirs();
    assert!(described[0].online && !described[1].online);
    println!("DIR OFFLINE OK");
}
