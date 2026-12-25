// SPDX-License-Identifier: AGPL-3.0-only
// Copyright (c) 2026 Cubiconix Technologies Private Limited

//! Tiered storage on a single node, with the object store on the local file system: copy, local
//! deletion, remote reads and ListOffsets, crash leftovers, remote retention, DeleteRecords.

use object_store::local::LocalFileSystem;

use super::*;

fn tmpdir(name: &str) -> PathBuf {
    let d = std::env::temp_dir().join(format!("vayumq-test-remote-{name}-{}", std::process::id()));
    let _ = fs::remove_dir_all(&d);
    fs::create_dir_all(&d).unwrap();
    d
}

/// A single-node broker whose remote store is `<dir>/bucket`, with topic `t` (one partition)
/// tiered and segments of about `segment_bytes`.
fn broker(dir: &Path, segment_bytes: u64) -> (Arc<Broker>, Arc<Partition>) {
    let bucket = dir.join("bucket");
    fs::create_dir_all(&bucket).unwrap();
    let mut store = Store::open(&dir.join("data")).unwrap();
    store.remote = Some(Arc::new(Remote::new(Arc::new(LocalFileSystem::new_with_prefix(&bucket).unwrap()), "pfx")));
    let b = Broker {
        store,
        groups: crate::group::Coordinator::open(dir).unwrap(),
        txn: crate::txn::Coordinator::open(dir).unwrap(),
        node_id: 0,
        host: "localhost".into(),
        port: 0,
        listeners: vec![],
        default_partitions: 1,
        cluster: None,
    };
    if b.store.topic("t").is_none() {
        let configs =
            [("remote.storage.enable".to_string(), "true".to_string()), ("local.retention.ms".into(), "0".into())];
        b.store.create_topic_with_configs("t", 1, &configs).unwrap();
    }
    let part = b.store.partition("t", 0).unwrap();
    {
        let mut log = part.log.lock().unwrap();
        log.cfg.segment_bytes = segment_bytes;
        log.cfg.producer_expiration_ms = i64::MAX;
    }
    (Arc::new(b), part)
}

fn batch(n: i32, ts: i64) -> Vec<u8> {
    let recs: Vec<_> = (0..n).map(|i| validate::tests::record(i, 0, None, b"tiered storage!")).collect();
    validate::tests::encode(0, -1, -1, -1, ts, &recs)
}

/// Appends `n` batches of 3 records, timestamps `ts0`, `ts0 + 1`, ...; returns them as stored.
async fn fill(p: &Arc<Partition>, n: i64, ts0: i64) -> Vec<Vec<u8>> {
    let mut out = vec![];
    for i in 0..n {
        let mut b = batch(3, ts0 + i);
        let (base, target) = p.append(&b).unwrap();
        p.clone().make_durable(target).await;
        b[..8].copy_from_slice(&base.to_be_bytes());
        out.push(b);
    }
    out
}

async fn tier_once(b: &Broker, p: &Arc<Partition>) {
    let id = b.store.topic("t").unwrap().id;
    tier(b, b.store.remote.as_deref().unwrap(), ("t", id, 0), p).await.unwrap();
}

/// Every batch from `from` on, read the way a consumer fetch does.
async fn consume(b: &Broker, p: &Arc<Partition>, from: i64) -> Vec<u8> {
    let (mut at, mut out) = (from, vec![]);
    loop {
        let r = fetch_part(b, ("t", 0), p, at, (700, true, false), false, &mut vec![]).await.unwrap();
        if r.2.is_empty() {
            return out;
        }
        let mut pos = 0;
        while pos + HEADER <= r.2.len() {
            at = i64_at(&r.2, pos) + i32_at(&r.2, pos + 23) as i64 + 1;
            pos += 12 + i32_at(&r.2, pos + 8) as usize;
        }
        out.extend_from_slice(&r.2);
    }
}

fn objects(dir: &Path) -> Vec<String> {
    let mut v = vec![];
    let mut stack = vec![dir.join("bucket")];
    while let Some(d) = stack.pop() {
        for e in fs::read_dir(d).unwrap() {
            let p = e.unwrap().path();
            if p.is_dir() {
                stack.push(p)
            } else {
                v.push(p.file_name().unwrap().to_string_lossy().into_owned());
            }
        }
    }
    v.sort();
    v
}

#[test]
fn remote_log_states() {
    let seg = |base, state| RemoteSeg { id: Uuid::new_v4(), base, end: base + 9, size: 1, max_ts: 0, epoch: -1, state };
    let mut l = RemoteLog::default();
    let a = seg(10, SegState::Copying);
    l.apply(&RemoteOp::Copy(a.clone())).unwrap();
    assert!(l.apply(&RemoteOp::Copy(a.clone())).is_err(), "same id twice");
    assert!(l.apply(&RemoteOp::Copy(seg(0, SegState::Ready))).is_err(), "a copy starts as Copying");
    assert!(l.apply(&RemoteOp::Expire(a.id)).is_err(), "not ready yet");
    assert!(l.apply(&RemoteOp::Forget(a.id)).is_err(), "not deleting");
    l.apply(&RemoteOp::Ready(a.id)).unwrap();
    // A stale view's abort of a copy that finished is refused: its objects stay.
    assert!(l.apply(&RemoteOp::Abort(a.id)).is_err());
    let b = seg(0, SegState::Copying);
    l.apply(&RemoteOp::Copy(b.clone())).unwrap();
    assert_eq!(l.segs.iter().map(|s| s.base).collect::<Vec<_>>(), [0, 10], "sorted by base");
    l.apply(&RemoteOp::Abort(b.id)).unwrap();
    l.apply(&RemoteOp::Forget(b.id)).unwrap();
    l.apply(&RemoteOp::Expire(a.id)).unwrap();
    l.apply(&RemoteOp::Forget(a.id)).unwrap();
    l.apply(&RemoteOp::Start(5)).unwrap();
    l.apply(&RemoteOp::Start(3)).unwrap();
    assert_eq!((l.segs.len(), l.start), (0, 5), "the start never goes back");
    let json = serde_json::to_string(&RemoteLog::default()).unwrap();
    assert_eq!(json, "{}", "empty fields stay out of the metadata");
}

#[test]
fn log_start_follows_remote_segments_without_gaps() {
    let dir = tmpdir("start");
    let p = Partition::open(&dir, LogConfig::new(&BTreeMap::new())).unwrap();
    let mut log = p.log.lock().unwrap();
    let seg = |base, end, state| RemoteSeg { id: Uuid::new_v4(), base, end, size: 1, max_ts: 0, epoch: -1, state };
    log.start = 100;
    log.remote.segs = vec![
        seg(0, 39, SegState::Ready),
        // a gap at 40..=49: nothing below 50 is readable
        seg(50, 79, SegState::Ready),
        seg(60, 99, SegState::Ready), // overlaps (a copy by another leader)
        seg(70, 74, SegState::Copying),
    ];
    assert_eq!(log.log_start(), 50);
    assert_eq!(log.remote_end(), 99);
    assert!(log.remote_covers(50, 99) && !log.remote_covers(30, 60));
    assert_eq!(log.remote_for(55).map(|s| s.base), Some(50));
    assert_eq!(log.remote_for(85).map(|s| s.base), Some(60));
    assert_eq!(log.remote_for(45), None);
    assert_eq!(log.remote_for(100), None, "local");
    log.remote.start = 65; // DeleteRecords
    assert_eq!(log.log_start(), 65);
    assert_eq!(log.remote_for(60), None);
    drop(log);
    fs::remove_dir_all(&dir).unwrap();
}

/// Segments are copied with their indexes, local copies go after local.retention.ms, and a
/// consumer reading from offset 0 gets every batch back, byte for byte.
#[tokio::test]
async fn copy_delete_locally_and_read_back() {
    let dir = tmpdir("copy");
    let (b, p) = broker(&dir, 1000);
    let now = now_ms();
    let sent = fill(&p, 60, now - 60).await;
    let all: Vec<u8> = sent.concat();
    let sealed = p.log.lock().unwrap().segs.len() - 1;
    assert!(sealed > 5, "{sealed}");
    // Nothing is deleted locally before it is copied.
    assert_eq!(p.retain(now_ms(), false).unwrap(), 0);
    tier_once(&b, &p).await;
    let log_file = |s: &RemoteSeg| format!("{:020}-{}.log", s.base, s.id);
    {
        let log = p.log.lock().unwrap();
        assert_eq!(log.remote.segs.len(), sealed);
        assert!(log.remote.segs.iter().all(|s| s.state == SegState::Ready));
        let names = objects(&dir);
        for s in &log.remote.segs {
            assert!(names.contains(&log_file(s)), "{names:?}");
            for ext in ["index", "timeindex", "txnindex", "snapshot"] {
                assert!(names.contains(&format!("{:020}-{}.{ext}", s.base, s.id)), "{ext}");
            }
        }
        assert_eq!(log.remote_end(), log.active().base - 1);
    }
    // Copied again: nothing new.
    tier_once(&b, &p).await;
    assert_eq!(p.log.lock().unwrap().remote.segs.len(), sealed);

    let n = p.retain(now_ms(), false).unwrap();
    assert_eq!(n, sealed, "every copied segment goes locally");
    let local = p.local_start();
    assert!(local > 0);
    assert_eq!(p.log_start(), 0);
    assert_eq!(consume(&b, &p, 0).await, all, "remote then local reads return every batch once, in order");
    // A read from the middle of a remote batch starts at that batch.
    let mid = consume(&b, &p, 4).await;
    assert_eq!(mid, all[sent[0].len()..].to_vec());
    // read_committed through the remote part too.
    let r = fetch_part(&b, ("t", 0), &p, 0, (1 << 20, true, true), false, &mut vec![]).await.unwrap();
    assert!(r.3.is_empty() && !r.2.is_empty());

    {
        let log = p.log.lock().unwrap();
        assert_eq!(log.offset_for_isolation(-2, false), (-1, 0));
        assert_eq!(log.offset_for_isolation(-4, false), (-1, local));
        assert_eq!(log.offset_for_isolation(-5, false), (-1, local - 1));
        assert_eq!(log.offset_for_isolation(-6, false), (-1, local));
    }
    // ListOffsets by time, in the remote part: batch 5 holds offsets 15..=17 at now - 55.
    let found =
        p.remote_offset_for_time(b.store.remote.as_deref(), &b.store.remote_dir("t", 0).unwrap(), now - 55).await;
    assert_eq!(found, Ok(Some((now - 55, 15))));

    // After a restart the remote segments are still known (single node: REMOTE_FILE).
    drop(p);
    drop(b);
    let (b, p) = broker(&dir, 1000);
    assert_eq!(p.log_start(), 0);
    assert_eq!(consume(&b, &p, 0).await, all);
    fs::remove_dir_all(&dir).unwrap();
}

/// A crash between upload and `Ready` leaves a `Copying` entry with objects: the next pass
/// deletes them and copies the segment again, so nothing is lost or listed twice.
#[tokio::test]
async fn interrupted_copy_is_cleaned_up_and_redone() {
    let dir = tmpdir("crash");
    let (b, p) = broker(&dir, 1000);
    let sent = fill(&p, 20, now_ms()).await;
    let remote = b.store.remote.clone().unwrap();
    let id = b.store.topic("t").unwrap().id;
    let rdir = Remote::dir_of("t", id, 0);
    let (seg, s, _, aborted) = candidate(&p.log.lock().unwrap(), &p.dir).unwrap();
    commit(&b, ("t", id, 0), &p, 0, RemoteOp::Copy(s.clone())).await.unwrap();
    remote.upload(&rdir, &s, &seg, None, &aborted).await.unwrap();
    // "crash": the process restarts with the entry still Copying
    drop(p);
    drop(b);
    let (b, p) = broker(&dir, 1000);
    assert_eq!(p.log.lock().unwrap().remote.segs.len(), 1);
    assert_eq!(p.log.lock().unwrap().remote_end(), -1, "a copying segment counts for nothing");
    assert!(objects(&dir).iter().any(|o| o.contains(&s.id.to_string())));
    tier_once(&b, &p).await;
    let (remote, local) = {
        let log = p.log.lock().unwrap();
        (log.remote.segs.clone(), log.segs.len())
    };
    assert!(remote.iter().all(|r| r.id != s.id && r.state == SegState::Ready));
    assert_eq!(remote.len(), local - 1);
    assert!(!objects(&dir).iter().any(|o| o.contains(&s.id.to_string())), "its objects are gone");
    // No offset twice: the ready segments tile the copied range exactly.
    let mut next = 0;
    for r in &remote {
        assert_eq!(r.base, next);
        next = r.end + 1;
    }
    p.retain(now_ms(), false).unwrap();
    assert_eq!(consume(&b, &p, 0).await, sent.concat());
    fs::remove_dir_all(&dir).unwrap();
}

/// retention.bytes and retention.ms delete the oldest remote segments; DeleteRecords below the
/// local log moves the start no remote read goes under.
#[tokio::test]
async fn remote_retention_and_delete_records() {
    let dir = tmpdir("retention");
    let (b, p) = broker(&dir, 1000);
    let sent = fill(&p, 60, now_ms() - 60).await;
    tier_once(&b, &p).await;
    p.retain(now_ms(), false).unwrap();
    assert_eq!(p.log_start(), 0);

    // DeleteRecords to offset 10 (inside the remote part).
    b.store.delete_remote_records(&b, "t", 0, 10).await.unwrap();
    let (low, code) = b.store.delete_records("t", 0, 10, Duration::from_secs(1)).await;
    assert_eq!((low, code), (10, 0));
    assert_eq!(p.log_start(), 10);
    assert!(matches!(
        fetch_part(&b, ("t", 0), &p, 9, (100, true, false), false, &mut vec![]).await,
        Err(OFFSET_OUT_OF_RANGE)
    ));
    let first = consume(&b, &p, 10).await;
    assert_eq!(i64_at(&first, 0), 9, "the batch holding offset 10");
    tier_once(&b, &p).await; // the segment wholly below 10 goes
    assert!(p.log.lock().unwrap().remote.segs.iter().all(|s| s.end >= 10));

    // retention.bytes: keep about half.
    let total: u64 = sent.iter().map(|s| s.len() as u64).sum();
    p.log.lock().unwrap().cfg.retention_bytes = (total / 2) as i64;
    tier_once(&b, &p).await;
    let start = p.log_start();
    assert!(start > 10, "{start}");
    let left: u64 = {
        let log = p.log.lock().unwrap();
        log.remote.segs.iter().map(|s| s.size).sum::<u64>() + log.segs.iter().map(|s| s.size).sum::<u64>()
    };
    assert!(left <= total / 2 + 1000, "{left} of {total}");
    assert!(i64_at(&consume(&b, &p, start).await, 0) <= start);
    assert!(fetch_part(&b, ("t", 0), &p, start - 1, (100, true, false), false, &mut vec![]).await.is_err());

    // retention.ms: every remote segment is older.
    p.log.lock().unwrap().cfg.retention_ms = 1;
    tier_once(&b, &p).await;
    assert!(p.log.lock().unwrap().remote.segs.is_empty());
    assert!(!objects(&dir).iter().any(|o| o.ends_with(".log")), "{:?}", objects(&dir));
    assert_eq!(p.log_start(), p.local_start());
    fs::remove_dir_all(&dir).unwrap();
}

#[test]
fn tiered_topic_configs() {
    let c = |kv: &[(&str, &str)]| kv.iter().map(|(k, v)| (k.to_string(), v.to_string())).collect::<Vec<_>>();
    assert!(check_new_topic_configs(&c(&[("remote.storage.enable", "true")])).is_ok());
    assert!(check_new_topic_configs(&c(&[("remote.storage.enable", "TRUE"), ("cleanup.policy", "")])).is_ok());
    let compact = check_new_topic_configs(&c(&[("remote.storage.enable", "true"), ("cleanup.policy", "compact")]));
    assert!(compact.unwrap_err().contains("only supports topics with cleanup.policy=delete"));
    let both = c(&[("remote.storage.enable", "true"), ("cleanup.policy", "compact,delete")]);
    assert!(check_new_topic_configs(&both).is_err());
    let more = c(&[("remote.storage.enable", "true"), ("retention.ms", "1000"), ("local.retention.ms", "2000")]);
    assert!(check_new_topic_configs(&more).unwrap_err().contains("must not be more than retention.ms"));
    let forever = c(&[("remote.storage.enable", "true"), ("retention.bytes", "1000"), ("local.retention.bytes", "-1")]);
    assert!(check_new_topic_configs(&forever).unwrap_err().contains("must not be -1"));
    assert!(validate_config("local.retention.ms", "-3").is_err());
    assert!(validate_config("remote.storage.enable", "yes").is_err());
    // Off is not refused while it was never on; once on, it stays on.
    let on: BTreeMap<String, String> = [("remote.storage.enable".to_string(), "true".to_string())].into();
    assert!(merge_configs(&BTreeMap::new(), &[("remote.storage.enable".into(), Some("false".into()))]).is_ok());
    assert!(merge_configs(&on, &[("remote.storage.enable".into(), None)]).is_err());
    assert!(merge_configs(&on, &[("remote.storage.enable".into(), Some("false".into()))]).is_err());
    let cfg = LogConfig::new(&on);
    assert_eq!(cfg.local_retention(), (cfg.retention_ms, cfg.retention_bytes), "-2: the same as retention.*");
}
