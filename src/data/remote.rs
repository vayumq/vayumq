// SPDX-License-Identifier: AGPL-3.0-only
// Copyright (c) 2026 The VayuMQ Authors

//! Tiered storage (KIP-405): closed segments of topics with remote.storage.enable=true are copied
//! to an object store, local copies go after local.retention.*, and reads below the local log are
//! served from the remote copy. Kafka equivalents: `RemoteLogManager` (the copy task
//! `RLMCopyTask`, the expiration task `RLMExpirationTask`, `read`, `findOffsetByTimestamp`),
//! `RemoteLogSegmentMetadata` with its states, `RemoteIndexCache`, and a `RemoteStorageManager`
//! over the `object_store` crate (as SlateDB uses it). See docs/tiered-storage.md.
//!
//! Where the segment list lives: in a cluster, in the Raft metadata (`Part::remote`, written by
//! `Cmd::RemoteLog`), the role Kafka gives its replicated `__remote_log_metadata` topic; on a
//! single node, in `remote-log-segments` in the partition dir. Every change is fenced by the
//! leader epoch, so only the current leader changes it.
//!
//! Invariants:
//! - a segment is read, counted as copied, or lets a local segment go only once it is `Ready`:
//!   uploaded first, then marked ready (COPY_SEGMENT_STARTED, then COPY_SEGMENT_FINISHED).
//! - its objects are deleted only after it is marked `Deleting`, which no reader uses, and its
//!   entry goes only after they are deleted; a crash between steps leaves an entry the next
//!   leader finishes, never an object no entry names.
//! - only data below the last stable offset is copied: committed, with every transaction in it
//!   decided, so its aborted-transaction list is final.

use std::collections::VecDeque;
use std::ops::Range;

use object_store::path::Path as ObjPath;
use object_store::{ObjectStore, ObjectStoreExt, PutPayload};
use serde::{Deserialize, Serialize};

use super::*;

/// One remote segment (RemoteLogSegmentMetadata).
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct RemoteSeg {
    /// Fresh for every copy attempt (RemoteLogSegmentId), so a retry never overwrites objects
    /// another entry names.
    pub id: Uuid,
    pub base: i64,
    /// The last offset it holds.
    pub end: i64,
    pub size: u64,
    pub max_ts: i64,
    /// Leader epoch of its last batch, from the copier's epoch cache (-1: none).
    pub epoch: i32,
    pub state: SegState,
}

/// RemoteLogSegmentState: COPY_SEGMENT_STARTED, COPY_SEGMENT_FINISHED, DELETE_SEGMENT_STARTED
/// (DELETE_SEGMENT_FINISHED is the entry going away).
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum SegState {
    Copying,
    Ready,
    Deleting,
}

/// A partition's remote segments, sorted by base offset.
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
pub struct RemoteLog {
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub segs: Vec<RemoteSeg>,
    /// The log start offset as DeleteRecords moved it (0: never): nothing below it is read.
    #[serde(default, skip_serializing_if = "is_zero")]
    pub start: i64,
}

fn is_zero(v: &i64) -> bool {
    *v == 0
}

/// One change to a `RemoteLog`; each checks the state it expects, so a stale leader or a stale
/// local view can't undo what another step did.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub enum RemoteOp {
    /// A copy starts (its state must be `Copying`, its id new).
    Copy(RemoteSeg),
    /// Copying -> Ready: every object is uploaded.
    Ready(Uuid),
    /// Copying -> Deleting: a copy that failed or whose copier is gone.
    Abort(Uuid),
    /// Ready -> Deleting: past retention.
    Expire(Uuid),
    /// Deleting -> gone: its objects are deleted.
    Forget(Uuid),
    /// DeleteRecords: the log start moves up to this offset.
    Start(i64),
}

impl RemoteLog {
    pub fn is_empty(&self) -> bool {
        self.segs.is_empty() && self.start == 0
    }

    /// Applies `op`, or says why not (nothing changes then).
    pub fn apply(&mut self, op: &RemoteOp) -> Result<(), String> {
        let mut set = |id: &Uuid, from: SegState, to: Option<SegState>| {
            let at = self.segs.iter().position(|s| s.id == *id).ok_or_else(|| format!("no remote segment {id}"))?;
            if self.segs[at].state != from {
                return Err(format!("remote segment {id} is {:?}, not {from:?}", self.segs[at].state));
            }
            match to {
                Some(to) => self.segs[at].state = to,
                None => drop(self.segs.remove(at)),
            }
            Ok(())
        };
        match op {
            RemoteOp::Copy(s) => {
                if s.state != SegState::Copying || s.end < s.base || self.segs.iter().any(|o| o.id == s.id) {
                    return Err(format!("bad remote segment {}", s.id));
                }
                let at = self.segs.partition_point(|o| o.base <= s.base);
                self.segs.insert(at, s.clone());
                Ok(())
            }
            RemoteOp::Ready(id) => set(id, SegState::Copying, Some(SegState::Ready)),
            RemoteOp::Abort(id) => set(id, SegState::Copying, Some(SegState::Deleting)),
            RemoteOp::Expire(id) => set(id, SegState::Ready, Some(SegState::Deleting)),
            RemoteOp::Forget(id) => set(id, SegState::Deleting, None),
            RemoteOp::Start(o) => {
                self.start = self.start.max(*o);
                Ok(())
            }
        }
    }
}

/// The single-node segment list, in the partition dir.
pub(super) const REMOTE_FILE: &str = "remote-log-segments";

pub(super) fn load_remote(dir: &Path) -> io::Result<RemoteLog> {
    match fs::read(dir.join(REMOTE_FILE)) {
        Ok(b) => serde_json::from_slice(&b).map_err(|e| io::Error::other(format!("{REMOTE_FILE}: {e}"))),
        Err(e) if e.kind() == io::ErrorKind::NotFound => Ok(RemoteLog::default()),
        Err(e) => Err(e),
    }
}

impl Log {
    /// A segment reads may use: ready, and in this log's leader epoch lineage
    /// (RemoteLogManager.isRemoteSegmentWithinLeaderEpochs, reduced to its last epoch: two logs
    /// with the same epoch at an offset hold the same data up to it, KIP-101). After an unclean
    /// election, segments the new leader's log diverges from are never used.
    fn remote_valid(&self, s: &RemoteSeg) -> bool {
        if s.state != SegState::Ready {
            return false;
        }
        if self.repl.is_none() || s.epoch < 0 {
            return true;
        }
        let (epoch, end) = self.end_offset_for(s.epoch);
        epoch == s.epoch && end > s.end
    }

    fn remote_ready(&self) -> impl Iterator<Item = &RemoteSeg> {
        self.remote.segs.iter().filter(|s| self.remote_valid(s))
    }

    /// The highest offset in remote storage, -1 if none (UnifiedLog.highestOffsetInRemoteStorage).
    pub(super) fn remote_end(&self) -> i64 {
        self.remote_ready().map(|s| s.end).max().unwrap_or(-1)
    }

    /// Every offset in `from..=to` is in ready remote segments.
    pub(super) fn remote_covers(&self, from: i64, to: i64) -> bool {
        let mut at = from;
        for s in self.remote_ready() {
            if s.base <= at && s.end >= at {
                at = s.end + 1;
            }
        }
        at > to
    }

    /// The log start offset clients see (UnifiedLog.logStartOffset): the local log start, or below
    /// it as far as ready remote segments reach without a gap, never below DeleteRecords' start.
    pub(super) fn log_start(&self) -> i64 {
        let mut at = self.start;
        // Sorted by base: walking down, a segment that can't extend `at` now can't later either,
        // since any that extends it past this one's base covers this one too.
        for s in self.remote.segs.iter().rev().filter(|s| self.remote_valid(s)) {
            if s.base < at && s.end + 1 >= at {
                at = s.base;
            }
        }
        at.max(self.remote.start)
    }

    /// The remote segment a read of `offset` goes to: one below the local log.
    pub(super) fn remote_for(&self, offset: i64) -> Option<RemoteSeg> {
        if offset >= self.start || offset < self.log_start() {
            return None;
        }
        self.remote_ready().filter(|s| s.base <= offset && offset <= s.end).last().cloned()
    }

    /// Kafka's ListOffsets EARLIEST_PENDING_UPLOAD (-6): the first offset not yet copied.
    pub(super) fn earliest_pending_upload(&self) -> i64 {
        match self.remote_end() {
            -1 if self.start == self.log_start() => self.log_start(),
            -1 => -1,
            end => (end + 1).max(self.log_start()),
        }
    }
}

/// `--remote-storage-*`: where segments go.
pub struct RemoteConfig {
    pub bucket: String,
    pub prefix: String,
    pub region: Option<String>,
    pub endpoint: Option<String>,
}

/// Index files of a remote segment, kept in memory once fetched (RemoteIndexCache).
struct Indexes {
    index: Bytes,
    timeindex: Bytes,
    /// Aborted transactions overlapping the segment: (producer id, first offset, marker offset).
    aborted: Vec<(i64, i64, i64)>,
}

/// Remote segments whose indexes are cached.
// ponytail: FIFO of a fixed count; an LRU by bytes if index sizes vary a lot
const CACHED_INDEXES: usize = 512;
/// How much of a segment one ranged GET reads while looking for a batch.
const READ_CHUNK: u64 = 1 << 20;
const INVALID_REQUEST: i16 = 42;

/// The object store and the index cache (Kafka's RemoteStorageManager plus RemoteIndexCache).
pub struct Remote {
    pub(super) store: Arc<dyn ObjectStore>,
    prefix: String,
    cache: Mutex<VecDeque<(Uuid, Arc<Indexes>)>>,
}

pub(super) fn store_err(e: object_store::Error) -> io::Error {
    match e {
        object_store::Error::NotFound { .. } => io::Error::new(io::ErrorKind::NotFound, e.to_string()),
        e => io::Error::other(e.to_string()),
    }
}

impl Remote {
    /// An S3 (or S3-compatible) bucket; credentials from the AWS environment variables, web
    /// identity, ECS or the EC2 instance metadata service (object_store's default chain).
    pub fn s3(cfg: &RemoteConfig) -> anyhow::Result<Remote> {
        // reqwest builds its TLS client from rustls' process default provider: ring, as the
        // rest of VayuMQ uses (Err: already installed).
        let _ = Arc::unwrap_or_clone(vayumq_client::tls::provider()).install_default();
        let mut b = object_store::aws::AmazonS3Builder::from_env().with_bucket_name(&cfg.bucket).with_retry(
            object_store::RetryConfig { max_retries: 5, retry_timeout: Duration::from_secs(30), ..Default::default() },
        );
        if let Some(r) = &cfg.region {
            b = b.with_region(r);
        }
        if let Some(e) = &cfg.endpoint {
            b = b.with_endpoint(e).with_allow_http(e.starts_with("http://"));
        }
        Ok(Remote::new(Arc::new(b.build()?), &cfg.prefix))
    }

    pub(super) fn new(store: Arc<dyn ObjectStore>, prefix: &str) -> Remote {
        Remote { store, prefix: prefix.trim_matches('/').to_string(), cache: Mutex::default() }
    }

    /// The object named `<prefix>/<rel>`.
    pub(super) fn path(&self, rel: &str) -> ObjPath {
        ObjPath::from_iter(self.prefix.split('/').chain(rel.split('/')).filter(|p| !p.is_empty()))
    }

    /// `<topic>-<topic id>/<partition>`: every object of one partition is under it.
    pub(super) fn dir_of(topic: &str, id: Uuid, p: i32) -> String {
        format!("{topic}-{id}/{p}")
    }

    /// `<dir>/<base, 20 digits>-<segment id>`, plus an extension per file, as Kafka names
    /// segment files and RemoteStorageManager implementations name objects.
    fn stem(dir: &str, s: &RemoteSeg) -> String {
        format!("{dir}/{:020}-{}", s.base, s.id)
    }

    pub(super) async fn get(&self, rel: &str, range: Option<Range<u64>>) -> io::Result<Bytes> {
        let path = self.path(rel);
        match range {
            Some(r) => self.store.get_range(&path, r).await.map_err(store_err),
            None => self.store.get(&path).await.map_err(store_err)?.bytes().await.map_err(store_err),
        }
    }

    pub(super) async fn put(&self, rel: &str, data: Vec<u8>) -> io::Result<()> {
        self.store.put(&self.path(rel), PutPayload::from(data)).await.map(drop).map_err(store_err)
    }

    async fn indexes(&self, dir: &str, s: &RemoteSeg) -> io::Result<Arc<Indexes>> {
        if let Some((_, i)) = self.cache.lock().unwrap().iter().find(|(id, _)| *id == s.id) {
            return Ok(i.clone());
        }
        let stem = Remote::stem(dir, s);
        let names = ["index", "timeindex", "txnindex"].map(|ext| format!("{stem}.{ext}"));
        let (index, timeindex, txn) =
            tokio::try_join!(self.get(&names[0], None), self.get(&names[1], None), self.get(&names[2], None))?;
        let aborted = txn.as_chunks::<24>().0.iter().map(|e| (i64_at(e, 0), i64_at(e, 8), i64_at(e, 16))).collect();
        let i = Arc::new(Indexes { index, timeindex, aborted });
        let mut cache = self.cache.lock().unwrap();
        if cache.len() >= CACHED_INDEXES {
            cache.pop_front();
        }
        cache.push_back((s.id, i.clone()));
        Ok(i)
    }

    /// Position of a batch at or before the one holding `offset` (OffsetIndex.lookup).
    fn pos_for(i: &Indexes, s: &RemoteSeg, offset: i64) -> u64 {
        floor::<8>(&i.index, offset, |e| s.base + u32_at(e, 0) as i64).map_or(0, |e| u32_at(e, 4) as u64)
    }

    /// Walks the batches of `s` from `pos`: the first one `stop` accepts, as (its position, its
    /// bytes so far: at least its header, the start of `buf`). None at the segment's end.
    async fn find_batch(
        &self,
        stem: &str,
        s: &RemoteSeg,
        mut pos: u64,
        stop: impl Fn(&[u8]) -> bool,
    ) -> io::Result<Option<(u64, Bytes)>> {
        let log = format!("{stem}.log");
        let mut buf = Bytes::new();
        loop {
            if buf.len() < HEADER {
                if pos + HEADER as u64 > s.size {
                    return Ok(None);
                }
                buf = self.get(&log, Some(pos..s.size.min(pos + READ_CHUNK))).await?;
                if buf.len() < HEADER {
                    return Err(io::Error::other(format!("short read in remote segment {}", s.id)));
                }
            }
            let len = 12 + i32_at(&buf, 8).max(0) as u64;
            if len < HEADER as u64 {
                return Err(io::Error::other(format!("corrupt batch in remote segment {}", s.id)));
            }
            if stop(&buf) {
                return Ok(Some((pos, buf)));
            }
            pos += len;
            buf = if (buf.len() as u64) > len { buf.slice(len as usize..) } else { Bytes::new() };
        }
    }

    /// Whole batches of `s` from the one holding `offset`, up to `limit` bytes (at least one if
    /// `at_least_one`), each starting below `upto` (RemoteLogManager.read; it may also send a
    /// partial last batch, this doesn't). Returns them and the offset after the last.
    pub(super) async fn read(
        &self,
        dir: &str,
        s: &RemoteSeg,
        offset: i64,
        (limit, at_least_one, upto): (usize, bool, i64),
    ) -> io::Result<(Bytes, i64)> {
        let i = self.indexes(dir, s).await?;
        let stem = Remote::stem(dir, s);
        let holds = |b: &[u8]| i64_at(b, 0) + i32_at(b, 23) as i64 >= offset;
        let Some((pos, mut buf)) = self.find_batch(&stem, s, Remote::pos_for(&i, s, offset), holds).await? else {
            return Ok((Bytes::new(), offset));
        };
        let first = 12 + i32_at(&buf, 8).max(0) as usize;
        let want = if at_least_one { limit.max(first) } else { limit };
        let want = (want as u64).min(s.size - pos) as usize;
        if buf.len() < want {
            buf = self.get(&format!("{stem}.log"), Some(pos..pos + want as u64)).await?;
        }
        let (mut end, mut next) = (0, offset);
        while end + HEADER <= buf.len().min(want) {
            let len = 12 + i32_at(&buf, end + 8).max(0) as usize;
            if end + len > want.min(buf.len()) || i64_at(&buf, end) >= upto {
                break;
            }
            next = i64_at(&buf, end) + i32_at(&buf, end + 23) as i64 + 1;
            end += len;
        }
        Ok((buf.slice(..end), next))
    }

    /// Aborted transactions of `s` overlapping `from..upto`, as (producer id, first offset).
    pub(super) async fn aborted(&self, dir: &str, s: &RemoteSeg, from: i64, upto: i64) -> io::Result<Vec<(i64, i64)>> {
        let i = self.indexes(dir, s).await?;
        Ok(i.aborted.iter().filter(|a| a.2 >= from && a.1 < upto).map(|a| (a.0, a.1)).collect())
    }

    /// The first record of `s` at or after time `ts` and offset `start`: (timestamp, offset)
    /// (RemoteLogManager.lookupTimestamp, as `Segment::offset_for_time`).
    pub(super) async fn offset_for_time(
        &self,
        dir: &str,
        s: &RemoteSeg,
        ts: i64,
        start: i64,
    ) -> io::Result<Option<(i64, i64)>> {
        let i = self.indexes(dir, s).await?;
        let from = floor::<12>(&i.timeindex, ts.saturating_sub(1), |e| i64_at(e, 0))
            .map_or(s.base, |e| s.base + u32_at(e, 8) as i64);
        let stem = Remote::stem(dir, s);
        let mut pos = Remote::pos_for(&i, s, from.max(start));
        loop {
            let late = |b: &[u8]| i64_at(b, 35) >= ts && i64_at(b, 0) + i32_at(b, 23) as i64 >= start;
            let Some((at, buf)) = self.find_batch(&stem, s, pos, late).await? else { return Ok(None) };
            let len = 12 + i32_at(&buf, 8).max(0) as u64;
            let batch = if buf.len() as u64 >= len {
                buf.slice(..len as usize)
            } else {
                self.get(&format!("{stem}.log"), Some(at..at + len)).await?
            };
            if let Some(found) = record_in(&batch, |t, o| t >= ts && o >= start)? {
                return Ok(Some(found));
            }
            pos = at + len;
        }
    }

    /// Uploads one segment: indexes, aborted transactions, producer snapshot, then the log
    /// (RemoteStorageManager.copyLogSegmentData). The log is streamed, never held whole.
    async fn upload(
        &self,
        dir: &str,
        s: &RemoteSeg,
        seg: &Segment,
        snapshot: Option<Vec<u8>>,
        aborted: &[Aborted],
    ) -> io::Result<()> {
        use tokio::io::AsyncWriteExt;
        let stem = Remote::stem(dir, s);
        let read = |f: Arc<File>, len: u64, pos: u64| async move {
            tokio::task::spawn_blocking(move || super::partition::read_at(&f, len as usize, pos))
                .await
                .map_err(io::Error::other)?
        };
        self.put(&format!("{stem}.index"), read(seg.index.clone(), seg.index_len, 0).await?).await?;
        self.put(&format!("{stem}.timeindex"), read(seg.timeindex.clone(), seg.timeindex_len, 0).await?).await?;
        let mut txn = Vec::with_capacity(aborted.len() * 24);
        for a in aborted {
            txn.extend(a.pid.to_be_bytes());
            txn.extend(a.first.to_be_bytes());
            txn.extend(a.last.to_be_bytes());
        }
        self.put(&format!("{stem}.txnindex"), txn).await?;
        if let Some(snap) = snapshot {
            self.put(&format!("{stem}.snapshot"), snap).await?;
        }
        let mut w = object_store::buffered::BufWriter::with_capacity(
            self.store.clone(),
            self.path(&format!("{stem}.log")),
            8 << 20,
        );
        let mut pos = 0;
        while pos < s.size {
            let n = (s.size - pos).min(8 << 20);
            let chunk = read(seg.log.clone(), n, pos).await?;
            if let Err(e) = w.write_all(&chunk).await {
                let _ = w.abort().await;
                return Err(e);
            }
            pos += n;
        }
        w.shutdown().await
    }

    /// Deletes a segment's objects; ones already gone are fine (RemoteStorageManager.deleteLogSegmentData).
    async fn delete(&self, dir: &str, s: &RemoteSeg) -> io::Result<()> {
        let stem = Remote::stem(dir, s);
        for ext in ["log", "index", "timeindex", "txnindex", "snapshot"] {
            match self.store.delete(&self.path(&format!("{stem}.{ext}"))).await {
                Ok(()) | Err(object_store::Error::NotFound { .. }) => {}
                Err(e) => return Err(store_err(e)),
            }
        }
        self.cache.lock().unwrap().retain(|(id, _)| *id != s.id);
        Ok(())
    }

    /// Deletes every object under a deleted topic's partitions (RemoteLogManager.stopPartitions
    /// with delete).
    pub(super) async fn delete_topic(&self, topic: &str, id: Uuid) -> io::Result<usize> {
        use futures_util::StreamExt;
        let prefix = self.path(&format!("{topic}-{id}"));
        let mut list = self.store.list(Some(&prefix));
        let mut n = 0;
        while let Some(meta) = list.next().await {
            let meta = meta.map_err(store_err)?;
            match self.store.delete(&meta.location).await {
                Ok(()) | Err(object_store::Error::NotFound { .. }) => n += 1,
                Err(e) => return Err(store_err(e)),
            }
        }
        Ok(n)
    }
}

/// Last entry of a sorted in-memory index whose key is <= `target` (`floor_entry` over bytes).
fn floor<const N: usize>(b: &[u8], target: i64, key: impl Fn(&[u8]) -> i64) -> Option<&[u8]> {
    let entries = b.as_chunks::<N>().0;
    let n = entries.partition_point(|e| key(e) <= target);
    n.checked_sub(1).map(|i| &entries[i][..])
}

// ---------------------------------------------------------------------------
// The tiering task (RLMCopyTask and RLMExpirationTask, one pass over every leader partition).

/// How often the task runs (Kafka's remote.log.manager.task.interval.ms is 30 s).
// Limit: fixed; a broker setting if someone needs it faster or slower
const TIER_EVERY: Duration = Duration::from_secs(5);

/// Runs the tiering task while the broker runs, if a remote store is configured.
pub fn spawn(b: Arc<Broker>) {
    let Some(remote) = b.store.remote.clone() else { return };
    tokio::spawn(async move {
        loop {
            tokio::time::sleep(TIER_EVERY).await;
            for (topic, id, p, part) in b.store.tiered() {
                if let Err(e) = tier(&b, &remote, (&topic, id, p), &part).await {
                    tracing::warn!("{topic}-{p}: tiered storage: {e}");
                }
            }
        }
    });
}

/// What one copy uploads: the segment, its entry, producer snapshot and aborted transactions.
type CopyJob = (Segment, RemoteSeg, Option<PathBuf>, Vec<Aborted>);

/// The next local segment to copy (RLMCopyTask.candidateLogSegments): closed, ending below the
/// last stable offset, holding offsets past what is copied already.
fn candidate(log: &Log, dir: &Path) -> Option<CopyJob> {
    if log.offline || log.deleted || log.missing || !log.cfg.remote {
        return None;
    }
    let (lso, from) = (log.lso(), (log.remote_end() + 1).max(log.log_start()));
    let i = (0..log.segs.len() - 1).find(|&i| {
        let next = log.segs[i + 1].base;
        next <= lso && next > from && log.segs[i].size > 0
    })?;
    let (seg, end) = (log.segs[i].clone(), log.segs[i + 1].base - 1);
    let epoch = log.epochs.iter().rev().find(|e| e.1 <= end).map_or(-1, |e| e.0);
    let aborted = log
        .aborted
        .iter()
        .filter(|a| a.first <= end && a.last >= seg.base)
        .map(|a| Aborted { pid: a.pid, first: a.first, last: a.last })
        .collect();
    let s = RemoteSeg {
        id: Uuid::new_v4(),
        base: seg.base,
        end,
        size: seg.size,
        max_ts: seg.max_ts,
        epoch,
        state: SegState::Copying,
    };
    let snapshot = Some(seg_path(dir, seg.base, "snapshot")).filter(|p| p.exists());
    Some((seg, s, snapshot, aborted))
}

/// Remote segments past retention (RLMExpirationTask): below DeleteRecords' start, then the
/// oldest past retention.ms or while retention.bytes is exceeded (counting local segments not
/// yet copied, as UnifiedLog.onlyLocalLogSegmentsSize).
fn expired(log: &Log, now: i64) -> Vec<RemoteSeg> {
    let ready: Vec<&RemoteSeg> = log.remote_ready().collect();
    let mut out: Vec<RemoteSeg> = ready.iter().filter(|s| s.end < log.remote.start).map(|s| (*s).clone()).collect();
    if !log.cfg.delete {
        return out;
    }
    if log.cfg.retention_ms >= 0 {
        let until = now - log.cfg.retention_ms;
        out.extend(ready.iter().take_while(|s| s.max_ts <= until).map(|s| (*s).clone()));
    }
    if log.cfg.retention_bytes >= 0 {
        let end = log.remote_end();
        let local: u64 = log.segs.iter().filter(|s| s.base > end).map(|s| s.size).sum();
        let mut excess = ready.iter().map(|s| s.size).sum::<u64>() as i64 + local as i64 - log.cfg.retention_bytes;
        for s in &ready {
            if excess - (s.size as i64) < 0 {
                break;
            }
            excess -= s.size as i64;
            out.push((*s).clone());
        }
    }
    out.sort_by_key(|s| s.base);
    out.dedup_by_key(|s| s.id);
    out
}

/// The leader epoch to fence changes with: Some on the leader (0 on a single node).
fn leading(log: &Log) -> Option<i32> {
    match &log.repl {
        None => Some(0),
        Some(r) if r.role == Role::Leader => Some(r.leader_epoch),
        Some(_) => None,
    }
}

/// One pass over one partition: finish half-done copies and deletes, copy what is ready, delete
/// what expired. Only the leader does it.
async fn tier(b: &Broker, remote: &Remote, (topic, id, p): (&str, Uuid, i32), part: &Arc<Partition>) -> io::Result<()> {
    let Some(epoch) = leading(&part.log.lock().unwrap()) else { return Ok(()) };
    let dir = Remote::dir_of(topic, id, p);
    let apply = async |op: RemoteOp| {
        commit(b, (topic, id, p), part, epoch, op)
            .await
            .map_err(|(code, msg)| io::Error::other(format!("{msg} ({code})")))
    };
    // Copies started by an earlier pass or an earlier leader: none is in progress now (passes run
    // one at a time, and the epoch fence stops the old leader's `Ready`).
    let stale: Vec<RemoteSeg> =
        part.log.lock().unwrap().remote.segs.iter().filter(|s| s.state != SegState::Ready).cloned().collect();
    for s in stale {
        if s.state == SegState::Copying && apply(RemoteOp::Abort(s.id)).await.is_err() {
            continue; // the local view was stale: it is ready (or gone) by now
        }
        remote.delete(&dir, &s).await?;
        apply(RemoteOp::Forget(s.id)).await?;
    }
    loop {
        let Some((seg, s, snapshot, aborted)) = candidate(&part.log.lock().unwrap(), &part.dir) else { break };
        let snapshot = match snapshot {
            Some(path) => Some(fs::read(path)?),
            None => None,
        };
        apply(RemoteOp::Copy(s.clone())).await?;
        let copied = remote.upload(&dir, &s, &seg, snapshot, &aborted).await;
        let ready = match copied {
            Ok(()) => apply(RemoteOp::Ready(s.id)).await,
            Err(e) => Err(e),
        };
        if let Err(e) = ready {
            // Cleaned up now if possible, else by the next pass.
            if apply(RemoteOp::Abort(s.id)).await.is_ok() && remote.delete(&dir, &s).await.is_ok() {
                let _ = apply(RemoteOp::Forget(s.id)).await;
            }
            return Err(e);
        }
        tracing::info!(
            "{topic}-{p}: copied segment {} (offsets {}..={}, {} bytes) to remote storage",
            s.base,
            s.base,
            s.end,
            s.size
        );
    }
    let doomed = expired(&part.log.lock().unwrap(), now_ms());
    for s in doomed {
        apply(RemoteOp::Expire(s.id)).await?;
        remote.delete(&dir, &s).await?;
        apply(RemoteOp::Forget(s.id)).await?;
        tracing::info!("{topic}-{p}: retention deleted remote segment {} (offsets {}..={})", s.base, s.base, s.end);
    }
    Ok(())
}

/// Records a change to the partition's remote segments: in a cluster through the metadata (fenced
/// by `epoch`), then in the local view at once; on a single node in `REMOTE_FILE`.
pub(super) async fn commit(
    b: &Broker,
    (topic, id, p): (&str, Uuid, i32),
    part: &Partition,
    epoch: i32,
    op: RemoteOp,
) -> Result<(), (i16, String)> {
    if let Some(c) = &b.cluster {
        let cmd = crate::cluster::Cmd::RemoteLog {
            topic: topic.to_string(),
            id,
            partition: p,
            leader: c.me,
            leader_epoch: epoch,
            op: op.clone(),
        };
        c.propose(cmd).await?;
        // The metadata applies it on this node soon (`Store::set_remote_log`); until then a
        // stale view only holds back reads and local deletes.
        let _ = part.log.lock().unwrap().remote.apply(&op);
        return Ok(());
    }
    let mut log = part.log.lock().unwrap();
    if log.deleted {
        return Err((UNKNOWN_TOPIC_OR_PARTITION, "partition deleted".into()));
    }
    let mut next = log.remote.clone();
    next.apply(&op).map_err(|e| (INVALID_REQUEST, e))?;
    let json = serde_json::to_vec(&next).expect("invariant: serializes");
    write_atomic(&part.dir, REMOTE_FILE, &json).map_err(|e| (KAFKA_STORAGE_ERROR, format!("{REMOTE_FILE}: {e}")))?;
    log.remote = next;
    Ok(())
}

impl Store {
    /// Every partition of a topic with remote.storage.enable=true: (topic, id, index, partition).
    fn tiered(&self) -> Vec<(String, Uuid, i32, Arc<Partition>)> {
        let topics = self.topics.read().unwrap();
        topics
            .values()
            .filter(|t| LogConfig::new(&t.configs).remote)
            .flat_map(|t| {
                t.parts.iter().enumerate().map(move |(i, p)| (t.info.name.clone(), t.info.id, i as i32, p.clone()))
            })
            .collect()
    }

    /// Cluster: the metadata's remote segments for one partition (reconcile, before roles).
    pub fn set_remote_log(&self, topic: &str, p: i32, remote: &RemoteLog) {
        if let Some(part) = self.partition(topic, p) {
            let mut log = part.log.lock().unwrap();
            if log.remote != *remote {
                log.remote = remote.clone();
            }
        }
    }

    /// Whether `topic` is tiered here and remote storage is not configured on this broker: the
    /// reason to refuse remote.storage.enable=true on a topic (LogConfig.validateRemoteStorageOnlyIfSystemEnabled).
    /// Also refuses vayu.storage=s3 without a bucket or outside a cluster (s3.rs needs the Raft
    /// metadata for its index).
    pub fn remote_refused<'a>(&self, configs: impl Iterator<Item = (&'a str, &'a str)>) -> Option<String> {
        let (mut tiered, mut s3) = (false, false);
        for (k, v) in configs {
            tiered |= k == "remote.storage.enable" && v.trim().eq_ignore_ascii_case("true");
            s3 |= k == "vayu.storage" && v.trim() == "s3";
        }
        if s3 && (self.remote.is_none() || self.cluster_node.lock().unwrap().is_none()) {
            return Some(
                "S3 topics (vayu.storage=s3) need a cluster (--peers) with --remote-storage-bucket on every broker."
                    .into(),
            );
        }
        (tiered && self.remote.is_none()).then(|| {
            "Tiered Storage functionality is disabled in the broker. Topic cannot be configured with remote log storage."
                .to_string()
        })
    }

    /// DeleteRecords on a tiered topic: records the new log start with the remote segments first
    /// (so no remote read goes below it), then the local log follows as for any topic. Ok when
    /// the topic is not tiered here.
    pub async fn delete_remote_records(&self, b: &Broker, topic: &str, p: i32, offset: i64) -> Result<(), i16> {
        let Some((part, id)) =
            self.get(topic).and_then(|t| Some((t.parts.get(usize::try_from(p).ok()?)?.clone(), t.info.id)))
        else {
            return Ok(());
        };
        let (epoch, target) = {
            let log = part.log.lock().unwrap();
            if !log.cfg.remote || !log.cfg.delete {
                return Ok(()); // the local path refuses a compact-only topic
            }
            log.leader_check(false)?;
            let target = if offset == -1 { log.hw } else { offset };
            if target < 0 || target > log.hw {
                return Err(OFFSET_OUT_OF_RANGE);
            }
            (leading(&log).ok_or(NOT_LEADER_OR_FOLLOWER)?, target)
        };
        commit(b, (topic, id, p), &part, epoch, RemoteOp::Start(target)).await.map_err(|(code, msg)| {
            tracing::warn!("{topic}-{p}: DeleteRecords: {msg}");
            code
        })
    }

    /// The `<topic>-<id>/<partition>` objects of a partition live under.
    pub(super) fn remote_dir(&self, topic: &str, p: i32) -> Option<String> {
        self.get(topic).map(|t| Remote::dir_of(topic, t.info.id, p))
    }
}

impl Partition {
    /// A fetch below the local log, from the remote segment holding `offset` (the remote branch of
    /// ReplicaManager.readFromLog). None when `offset` is not there.
    pub(super) async fn fetch_remote(
        &self,
        remote: Option<&Remote>,
        dir: &str,
        offset: i64,
        (limit, at_least_one, committed): (usize, bool, bool),
    ) -> Option<Result<(i64, i64, Bytes, Vec<(i64, i64)>), i16>> {
        let (seg, hw, lso) = {
            let log = self.log.lock().unwrap();
            (log.remote_for(offset)?, log.hw, log.lso())
        };
        let Some(remote) = remote else {
            tracing::error!(
                "{}: offset {offset} is in remote storage, which this broker has no settings for",
                self.dir.display()
            );
            return Some(Err(KAFKA_STORAGE_ERROR));
        };
        let upto = if committed { lso } else { hw };
        if offset >= upto {
            return Some(Ok((hw, lso, Bytes::new(), vec![])));
        }
        let read = async {
            let (mut bytes, next) = remote.read(dir, &seg, offset, (limit, at_least_one, upto)).await?;
            if crate::ext::get().is_some() {
                bytes = crate::ext::open_all(bytes.into())?.into();
            }
            let aborted = if committed { remote.aborted(dir, &seg, offset, next).await? } else { vec![] };
            Ok::<_, io::Error>((hw, lso, bytes, aborted))
        };
        Some(read.await.map_err(|e| {
            tracing::error!("{}: remote read of offset {offset} failed: {e}", self.dir.display());
            KAFKA_STORAGE_ERROR
        }))
    }

    /// ListOffsets by timestamp in the remote segments below the local log (RemoteLogManager
    /// .findOffsetByTimestamp): the first segment that can hold the time, searched; None when
    /// none can (the local log is searched then).
    pub(super) async fn remote_offset_for_time(
        &self,
        remote: Option<&Remote>,
        dir: &str,
        ts: i64,
    ) -> Result<Option<(i64, i64)>, i16> {
        let (segs, start) = {
            let log = self.log.lock().unwrap();
            let start = log.log_start();
            let segs: Vec<RemoteSeg> = log
                .remote_ready()
                .filter(|s| s.base < log.start && s.end >= start && s.max_ts >= ts)
                .cloned()
                .collect();
            (segs, start)
        };
        let Some(remote) = remote.filter(|_| !segs.is_empty()) else { return Ok(None) };
        for s in &segs {
            match remote.offset_for_time(dir, s, ts, start).await {
                Ok(Some(found)) => return Ok(Some(found)),
                Ok(None) => {}
                Err(e) => {
                    tracing::error!("{}: remote offset lookup failed: {e}", self.dir.display());
                    return Err(KAFKA_STORAGE_ERROR);
                }
            }
        }
        Ok(None)
    }
}

#[cfg(test)]
mod tests;
