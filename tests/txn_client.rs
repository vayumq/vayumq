// SPDX-License-Identifier: AGPL-3.0-only
// Copyright (c) 2026 Cubiconix Technologies Private Limited

//! The transactional producer of crates/vayumq-client against a real `vayu start`: commit makes
//! records and offsets visible to read_committed readers, abort hides them, and a second producer
//! with the same transactional.id fences the first. Reads use the client's read_committed fetch
//! and ListOffsets.
//! Env: TXN_PORT (default 21160) for the broker's listener.

use std::fs;
use std::process::{Child, Command, Stdio};
use std::time::Duration;

use bytes::Bytes;
use tokio::time::{Instant, sleep};
use vayumq_client::kafka_protocol::messages::*;
use vayumq_client::kafka_protocol::protocol::StrBytes;
use vayumq_client::txn::TxnProducer;
use vayumq_client::{Conn, Headers, Security, error_code, topic_name};

const OUT: &str = "out";
const GROUP: &str = "copier";

struct Broker {
    addr: String,
    dir: std::path::PathBuf,
    child: Child,
}

impl Drop for Broker {
    fn drop(&mut self) {
        let _ = self.child.kill();
        let _ = self.child.wait();
        let _ = fs::remove_dir_all(&self.dir);
    }
}

async fn start() -> Broker {
    let port: u16 = std::env::var("TXN_PORT").ok().and_then(|v| v.parse().ok()).unwrap_or(21160);
    let addr = format!("127.0.0.1:{port}");
    let dir = std::env::temp_dir().join(format!("vayumq-txn-client-{}", std::process::id()));
    let _ = fs::remove_dir_all(&dir);
    fs::create_dir_all(&dir).unwrap();
    let child = Command::new(env!("CARGO_BIN_EXE_vayu"))
        .args(["start", "--listen", &addr, "--advertised-host", "127.0.0.1", "--data-dir"])
        .arg(dir.join("data"))
        .env("TOKIO_WORKER_THREADS", "2")
        .stdout(fs::File::create(dir.join("broker.log")).unwrap())
        .stderr(Stdio::null())
        .spawn()
        .unwrap();
    let b = Broker { addr, dir, child };
    let until = Instant::now() + Duration::from_secs(20);
    while tokio::net::TcpStream::connect(&b.addr).await.is_err() {
        assert!(Instant::now() < until, "broker did not start");
        sleep(Duration::from_millis(50)).await;
    }
    b
}

fn recs(values: &[&str]) -> Vec<(Option<Bytes>, Option<Bytes>, Headers)> {
    values.iter().map(|v| (None, Some(Bytes::from(v.to_string())), Headers::new())).collect()
}

/// Values of OUT-0 a consumer sees: read_committed (the client's `fetch_committed`) or
/// read_uncommitted.
async fn read(c: &mut Conn, committed: bool) -> Vec<String> {
    let r = match committed {
        true => c.fetch_committed(OUT, &[(0, 0)], 0).await,
        false => c.fetch(OUT, &[(0, 0)], 0).await,
    };
    let recs = r.unwrap().remove(0).records;
    recs.into_iter().map(|r| String::from_utf8(r.value.unwrap().to_vec()).unwrap()).collect()
}

/// The committed offset of GROUP on in-0 (-1 = none).
async fn committed_offset(c: &mut Conn) -> i64 {
    let req =
        OffsetFetchRequest::default().with_group_id(GroupId(StrBytes::from_static_str(GROUP))).with_topics(Some(vec![
            offset_fetch_request::OffsetFetchRequestTopic::default()
                .with_name(topic_name("in"))
                .with_partition_indexes(vec![0]),
        ]));
    let r = c.call(req).await.unwrap();
    assert_eq!(r.error_code, 0);
    r.topics[0].partitions[0].committed_offset
}

/// Markers and offsets are written after EndTxn returns: poll until `f` gives `want`.
async fn eventually<T: PartialEq<W> + std::fmt::Debug, W: std::fmt::Debug>(
    c: &mut Conn,
    want: W,
    f: impl AsyncFn(&mut Conn) -> T,
) {
    let until = Instant::now() + Duration::from_secs(10);
    loop {
        let got = f(c).await;
        if got == want {
            return;
        }
        assert!(Instant::now() < until, "got {got:?}, want {want:?}");
        sleep(Duration::from_millis(50)).await;
    }
}

#[tokio::test]
async fn commit_abort_offsets_and_fencing() {
    let b = start().await;
    let sec = Security::default();
    let mut c = Conn::connect_with(&b.addr, &sec).await.unwrap();
    for t in [OUT, "in"] {
        assert_eq!(c.create_topic(t, 1, 1, &[]).await.unwrap().0, 0);
    }

    // Commit: records and offsets appear only after EndTxn(commit).
    let mut p = TxnProducer::init(&b.addr, &sec, "copier-1", 60_000).await.unwrap();
    p.begin().unwrap();
    p.send(OUT, 0, recs(&["a1", "a2"])).await.unwrap();
    p.send(OUT, 0, recs(&["a3"])).await.unwrap();
    p.send_offsets(GROUP, &[("in", 0, 5)]).await.unwrap();
    assert_eq!(read(&mut c, true).await, Vec::<String>::new());
    assert_eq!(read(&mut c, false).await, ["a1", "a2", "a3"]);
    assert_eq!(c.list_offsets_isolated(OUT, &[0], -1, true).await.unwrap(), [0]); // last stable offset
    assert_eq!(c.list_offsets(OUT, &[0], -1).await.unwrap(), [3]);
    assert_eq!(committed_offset(&mut c).await, -1);
    p.commit().await.unwrap();
    eventually(&mut c, vec!["a1", "a2", "a3"], async |c| read(c, true).await).await;
    eventually(&mut c, 5, async |c| committed_offset(c).await).await;

    // Abort: hidden from read_committed (though written), offsets unchanged.
    p.begin().unwrap();
    p.send(OUT, 0, recs(&["b1"])).await.unwrap();
    p.send_offsets(GROUP, &[("in", 0, 9)]).await.unwrap();
    p.abort().await.unwrap();
    // Offsets: a1-a2 0-1, a3 2, commit marker 3, b1 4, abort marker 5. A read_committed fetch of
    // only the aborted batch and its marker, or of the marker alone, returns no records but a
    // `next` past the marker.
    eventually(&mut c, vec![6], async |c| c.list_offsets(OUT, &[0], -1).await.unwrap()).await;
    for at in [4, 5] {
        let f = c.fetch_committed(OUT, &[(0, at)], 0).await.unwrap().remove(0);
        assert!(f.records.is_empty(), "{f:?}");
        assert_eq!((f.next, f.end), (Some(6), 6));
    }
    // A later transaction of the same producer (sequences continue) commits again.
    p.begin().unwrap();
    p.send(OUT, 0, recs(&["c1"])).await.unwrap();
    p.commit().await.unwrap();
    eventually(&mut c, vec!["a1", "a2", "a3", "c1"], async |c| read(c, true).await).await;
    assert_eq!(read(&mut c, false).await, ["a1", "a2", "a3", "b1", "c1"]);
    assert_eq!(committed_offset(&mut c).await, 5);
    // Commit without begin, begin twice: refused locally.
    assert!(p.commit().await.is_err());
    p.begin().unwrap();
    assert!(p.begin().is_err());

    // Fencing: a second producer with the same id aborts the first one's open transaction and
    // fences it; the first gets PRODUCER_FENCED for every later call.
    p.send(OUT, 0, recs(&["d1"])).await.unwrap();
    let (pid, epoch) = p.producer();
    let mut q = TxnProducer::init(&b.addr, &sec, "copier-1", 60_000).await.unwrap();
    assert!(q.producer().0 == pid && q.producer().1 > epoch, "{:?} after {pid}/{epoch}", q.producer());
    let e = p.send(OUT, 0, recs(&["d2"])).await.unwrap_err();
    assert_eq!(error_code(&e), Some(90), "{e:#}");
    assert!(format!("{e:#}").contains("fenced"), "{e:#}");
    for e in [p.commit().await.unwrap_err(), p.abort().await.unwrap_err(), p.begin().unwrap_err()] {
        assert_eq!(error_code(&e), Some(90), "{e:#}");
    }
    q.begin().unwrap();
    q.send(OUT, 0, recs(&["e1"])).await.unwrap();
    q.send_offsets(GROUP, &[("in", 0, 7)]).await.unwrap();
    q.commit().await.unwrap();
    eventually(&mut c, vec!["a1", "a2", "a3", "c1", "e1"], async |c| read(c, true).await).await;
    eventually(&mut c, 7, async |c| committed_offset(c).await).await;
}
