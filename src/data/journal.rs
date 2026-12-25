// SPDX-License-Identifier: AGPL-3.0-only
// Copyright (c) 2026 Cubiconix Technologies Private Limited

//! The node journal (`--durability-log journal`, docs/design/journal.md): every batch appended
//! with fsync before ack is also queued here, and one writer thread writes the queue and
//! fdatasyncs once per round for all partitions. Segments are fsynced in the background, and
//! `replay` puts back what only the journal held after a crash. Under load (`Journal::busy`)
//! batches skip it and are acked by their segment's fsync. Kafka has no journal.
//!
//! Record: len u32 (the bytes after the CRC), crc32c u32 (of those bytes), kind u8, topic id
//! 16 bytes, partition i32, generation u32, then the batch. Big-endian.

use std::collections::HashSet;
use std::sync::Condvar;
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering::Relaxed};

use super::*;

pub(super) const DIR: &str = "journal";
/// A new file once the current one is this big.
const ROTATE_AT: u64 = 64 << 20;
/// A writer woken from idle waits at most this long for requests still queuing (`Journal::hold`).
const SETTLE_MAX: Duration = Duration::from_millis(1);
/// Produce requests waiting for their ack above which new batches skip the journal (`busy`).
const BUSY_ABOVE: usize = 8;
/// len, crc, kind, topic id, partition, generation.
pub(super) const HEAD: usize = 4 + 4 + 1 + 16 + 4 + 4;
/// A batch whose leader epoch field is not assigned (single node).
pub(super) const PLAIN: u8 = 1;
/// A batch whose leader epoch goes into the epoch cache on replay (replicated partitions).
pub(super) const WITH_EPOCH: u8 = 2;

/// The journal's identity for one partition.
pub(super) struct JournalRef {
    pub(super) journal: Arc<Journal>,
    pub(super) topic: Uuid,
    pub(super) index: i32,
}

pub(super) struct Journal {
    dir: PathBuf,
    queue: Mutex<Queue>,
    queued: Condvar,
    /// Queue position (bytes ever queued) up to which everything is fdatasynced.
    durable: tokio::sync::watch::Sender<u64>,
    /// Sequence number of the file being written.
    current: AtomicU64,
    /// `ROTATE_AT`; tests rotate sooner.
    pub(super) rotate_at: AtomicU64,
    /// Produce requests queued and waiting for their ack (`Hold::queued`).
    requests: AtomicUsize,
    /// `BUSY_ABOVE`; tests change it.
    pub(super) busy_above: AtomicUsize,
}

#[derive(Default)]
struct Queue {
    buf: Vec<u8>,
    /// Bytes ever queued: the position after the last record.
    end: u64,
    /// Requests queuing records right now (`Journal::hold`).
    holds: usize,
}

impl Journal {
    pub(super) fn new(dir: PathBuf) -> Journal {
        Journal {
            dir,
            queue: Mutex::default(),
            queued: Condvar::new(),
            durable: tokio::sync::watch::Sender::new(0),
            current: AtomicU64::new(0),
            rotate_at: AtomicU64::new(ROTATE_AT),
            requests: AtomicUsize::new(0),
            busy_above: AtomicUsize::new(BUSY_ABOVE),
        }
    }

    /// Starts the writer thread on a new file `seq`.
    pub(super) fn start(self: &Arc<Self>, seq: u64) -> io::Result<()> {
        fs::create_dir_all(&self.dir)?;
        let file = self.create(seq)?;
        let j = self.clone();
        std::thread::Builder::new().name("journal".into()).spawn(move || j.run(file, seq))?;
        Ok(())
    }

    fn create(&self, seq: u64) -> io::Result<File> {
        let f = OpenOptions::new().write(true).create_new(true).open(file_path(&self.dir, seq))?;
        File::open(&self.dir)?.sync_all()?; // the new name is durable before anything in it is acked
        self.current.store(seq, Relaxed);
        Ok(f)
    }

    /// Queues a record; returns the position the journal must be durable to for it.
    pub(super) fn append(&self, kind: u8, topic: Uuid, partition: i32, generation: u32, batch: &[u8]) -> u64 {
        let head = head(kind, topic, partition, generation, batch);
        let mut q = self.queue.lock().unwrap();
        q.buf.extend_from_slice(&head);
        q.buf.extend_from_slice(batch);
        q.end += (HEAD + batch.len()) as u64;
        let end = q.end;
        drop(q);
        self.queued.notify_one();
        end
    }

    /// Waits until everything queued up to `pos` is fdatasynced.
    pub(super) async fn wait(&self, pos: u64) {
        let mut rx = self.durable.subscribe();
        // The sender lives as long as `self`.
        let _ = rx.wait_for(|d| *d >= pos).await;
    }

    /// The writer: take everything queued, one write, one fdatasync, publish; again. Producers
    /// that arrive during a round go into the next one. A write or fsync failure exits like a
    /// segment fsync failure does (`fatal`): the disk is in an unknown state, nothing more is acked.
    fn run(self: Arc<Self>, mut file: File, mut seq: u64) {
        let (mut len, mut spare) = (0u64, Vec::new());
        loop {
            let (buf, end) = {
                let mut q = self.queue.lock().unwrap();
                if q.buf.is_empty() {
                    while q.buf.is_empty() {
                        if Arc::strong_count(&self) == 1 {
                            return; // the store is gone (tests)
                        }
                        q = self.queued.wait_timeout(q, Duration::from_secs(1)).unwrap().0;
                    }
                    q = self.settle(q);
                }
                (std::mem::replace(&mut q.buf, std::mem::take(&mut spare)), q.end)
            };
            if len >= self.rotate_at.load(Relaxed) {
                seq += 1;
                file = self.create(seq).unwrap_or_else(|e| fatal("journal file", e));
                len = 0;
            }
            if let Err(e) = file.write_all_at(&buf, len) {
                fatal("journal write", e);
            }
            if let Err(e) = file.sync_data() {
                fatal("journal fsync", e);
            }
            len += buf.len() as u64;
            self.durable.send_replace(end);
            spare = buf;
            spare.clear();
        }
    }

    /// Marks a request that queues records for several partitions, one after the other, until
    /// the returned guard drops. A writer woken from idle waits for it (at most `SETTLE_MAX`), so
    /// the request's records share one fdatasync instead of two. Busy rounds don't wait: what
    /// queues up during an fdatasync goes into the next round anyway.
    pub(super) fn hold(self: &Arc<Self>) -> Hold {
        self.queue.lock().unwrap().holds += 1;
        Hold(self.clone())
    }

    /// Many produce requests wait for their ack. Then the disk is busy with bytes rather than
    /// fsync round trips, and each partition's own fsync covers many requests at once (group
    /// commit). Writing every batch twice (journal and segment) only halves the bandwidth then,
    /// so new batches skip the journal until the load drops.
    pub(super) fn busy(&self) -> bool {
        self.requests.load(Relaxed) > self.busy_above.load(Relaxed)
    }

    fn settle<'a>(&'a self, mut q: std::sync::MutexGuard<'a, Queue>) -> std::sync::MutexGuard<'a, Queue> {
        let start = std::time::Instant::now();
        while q.holds > 0 {
            let Some(left) = SETTLE_MAX.checked_sub(start.elapsed()) else { break };
            q = self.queued.wait_timeout(q, left).unwrap().0;
        }
        q
    }

    /// Files no longer written to.
    pub(super) fn closed(&self) -> Vec<PathBuf> {
        let current = self.current.load(Relaxed);
        files(&self.dir).unwrap_or_default().into_iter().filter(|(s, _)| *s < current).map(|(_, p)| p).collect()
    }
}

/// See `Journal::hold`.
pub(super) struct Hold(Arc<Journal>);

impl Hold {
    /// The request queued all its records; it counts for `Journal::busy` until the returned
    /// guard drops, after its ack.
    pub(super) fn queued(self) -> Busy {
        self.0.requests.fetch_add(1, Relaxed);
        Busy(self.0.clone())
    }
}

impl Drop for Hold {
    fn drop(&mut self) {
        self.0.queue.lock().unwrap().holds -= 1;
        self.0.queued.notify_one();
    }
}

/// See `Hold::queued`.
pub(super) struct Busy(Arc<Journal>);

impl Drop for Busy {
    fn drop(&mut self) {
        self.0.requests.fetch_sub(1, Relaxed);
    }
}

fn file_path(dir: &Path, seq: u64) -> PathBuf {
    dir.join(format!("{seq:020}.journal"))
}

/// Journal files in `dir`, oldest first.
fn files(dir: &Path) -> io::Result<Vec<(u64, PathBuf)>> {
    let mut v = vec![];
    let rd = match fs::read_dir(dir) {
        Ok(rd) => rd,
        Err(e) if e.kind() == io::ErrorKind::NotFound => return Ok(v),
        Err(e) => return Err(e),
    };
    for e in rd {
        let path = e?.path();
        if path.extension().is_some_and(|x| x == "journal")
            && let Some(seq) = path.file_stem().and_then(|s| s.to_str()).and_then(|s| s.parse().ok())
        {
            v.push((seq, path));
        }
    }
    v.sort();
    Ok(v)
}

/// The record header for `batch`, its CRC covering the rest of the header and the batch.
pub(super) fn head(kind: u8, topic: Uuid, partition: i32, generation: u32, batch: &[u8]) -> [u8; HEAD] {
    let mut h = [0u8; HEAD];
    h[..4].copy_from_slice(&((HEAD - 8 + batch.len()) as u32).to_be_bytes());
    h[8] = kind;
    h[9..25].copy_from_slice(topic.as_bytes());
    h[25..29].copy_from_slice(&partition.to_be_bytes());
    h[29..33].copy_from_slice(&generation.to_be_bytes());
    let crc = crc32c::crc32c_append(crc32c::crc32c(&h[8..]), batch);
    h[4..8].copy_from_slice(&crc.to_be_bytes());
    h
}

pub(super) struct Record<'a> {
    pub(super) kind: u8,
    pub(super) topic: Uuid,
    pub(super) partition: i32,
    pub(super) generation: u32,
    pub(super) batch: &'a [u8],
}

/// The records at the start of `buf`, up to the first one that is incomplete or fails its CRC
/// (a torn tail), and the bytes they take.
pub(super) fn decode(buf: &[u8]) -> (Vec<Record<'_>>, usize) {
    let (mut out, mut at) = (vec![], 0);
    while at + HEAD <= buf.len() {
        let len = u32::from_be_bytes(buf[at..at + 4].try_into().unwrap()) as usize;
        let end = at + 8 + len;
        if len < HEAD - 8 + HEADER || end > buf.len() {
            break;
        }
        let crc = u32::from_be_bytes(buf[at + 4..at + 8].try_into().unwrap());
        let kind = buf[at + 8];
        if crc32c::crc32c(&buf[at + 8..end]) != crc || !matches!(kind, PLAIN | WITH_EPOCH) {
            break;
        }
        out.push(Record {
            kind,
            topic: Uuid::from_slice(&buf[at + 9..at + 25]).unwrap(),
            partition: i32_at(buf, at + 25),
            generation: u32::from_be_bytes(buf[at + 29..at + 33].try_into().unwrap()),
            batch: &buf[at + HEAD..end],
        });
        at = end;
    }
    (out, at)
}

/// Before serving: puts every batch the journal in `dir` holds and a partition lacks back into
/// it, makes the result durable, then deletes the files. Idempotent: a crash midway replays
/// again and skips what is there. Returns the next file sequence number.
pub(super) fn replay(dir: &Path, topics: &HashMap<String, Arc<Topic>>) -> io::Result<u64> {
    let files = files(dir)?;
    let Some(&(last, _)) = files.last() else { return Ok(0) };
    let parts: HashMap<(Uuid, i32), &Arc<Partition>> = topics
        .values()
        .flat_map(|t| t.parts.iter().enumerate().map(move |(i, p)| ((t.info.id, i as i32), p)))
        .collect();
    let (mut touched, mut broken, mut keep) = (HashSet::new(), HashSet::new(), false);
    let (mut records, mut replayed) = (0u64, 0u64);
    for (_, path) in &files {
        let buf = fs::read(path)?;
        let (recs, valid) = decode(&buf);
        if valid < buf.len() {
            tracing::warn!("{}: ignoring {} bytes of torn tail", path.display(), buf.len() - valid);
        }
        for r in recs {
            records += 1;
            let key = (r.topic, r.partition);
            let Some(p) = parts.get(&key) else { continue }; // deleted topic, or an older one of the same name
            if p.log.lock().unwrap().missing {
                keep = true; // its data dir is offline: replay again once it is back
                continue;
            }
            if broken.contains(&key) {
                continue;
            }
            match p.replay(&r) {
                Ok(false) => {}
                Ok(true) => {
                    touched.insert(key);
                    replayed += 1;
                }
                Err(e) => {
                    tracing::error!("{}: journal replay stopped: {e}", p.dir.display());
                    broken.insert(key);
                }
            }
        }
    }
    for key in &touched {
        parts[key].finish_replay()?;
    }
    tracing::info!("journal: {records} records, {replayed} replayed into {} partitions", touched.len());
    if keep {
        tracing::warn!("journal: kept for partitions in an offline data dir");
        return Ok(last + 1);
    }
    // Every partition is durable now: recovery fsynced what it scanned, finish_replay the rest.
    for (_, path) in &files {
        fs::remove_file(path)?;
    }
    File::open(dir)?.sync_all()?;
    Ok(last + 1)
}

/// Per-partition truncation count, in each journal record: replay skips records of an older
/// generation, so a truncated batch never comes back.
pub(super) const GENERATION: &str = "journal-generation";

pub(super) fn load_generation(dir: &Path) -> u32 {
    fs::read_to_string(dir.join(GENERATION)).ok().and_then(|s| s.trim().parse().ok()).unwrap_or(0)
}

pub(super) fn save_generation(dir: &Path, generation: u32) -> io::Result<()> {
    write_atomic(dir, GENERATION, generation.to_string().as_bytes())
}
