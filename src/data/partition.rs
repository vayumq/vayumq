// SPDX-License-Identifier: AGPL-3.0-only
// Copyright (c) 2026 The VayuMQ Authors

//! One partition's log: its segments, the append path (validate, dedup, roll, write), durability
//! (group-committed fsync, then the high watermark moves), reads, retention and crash recovery.
//! Kafka equivalents: `UnifiedLog` (append, read, retention), `LocalLog` (segment list, roll),
//! `LogLoader` (recovery after a crash).
//!
//! Invariants:
//! - consumers only see offsets below `hw`, and `hw` only moves after an fsync covering them
//!   (on a replicated partition: on every in-sync replica, see `replica.rs`); so nothing a client
//!   ever saw can be lost in a crash.
//! - an fsync failure exits the process before any reply (`fatal`), or, in a data dir other than
//!   the first, takes that dir offline (`Partition::io_failed`); a failed write takes the
//!   partition offline until restart (`Log::offline`). Nothing that failed is acknowledged.
//! - `segs` is never empty; the last segment is the active one.

use std::sync::Condvar;
use std::sync::atomic::{AtomicU8, Ordering::SeqCst};

use super::*;

pub(super) struct Log {
    pub(super) cfg: LogConfig,
    /// Oldest first; the last one is active (appended to). Never empty.
    pub(super) segs: Vec<Segment>,
    pub(super) next: i64,
    /// The local log start offset: offsets below it are gone from this log (UnifiedLog
    /// .localLogStartOffset; the log start clients see is `log_start`, lower when remote segments
    /// hold what is below). Retention moves it to the first segment; DeleteRecords may move it
    /// inside one. Always within segs[0].base..=next; persisted in `LOG_START` when it is inside
    /// a segment.
    pub(super) start: i64,
    /// Offsets below this may be acknowledged: fsynced on this node by default, only written with
    /// flush.messages above 1 (`LogConfig::ack_before_fsync`).
    pub(super) durable: i64,
    /// Offsets below this are fsynced on this node. Never above `next`.
    pub(super) synced: i64,
    /// A timed flush (flush.ms) is scheduled.
    pub(super) flush_pending: bool,
    /// Offsets below this are visible to consumers: fsynced here (single node) or on every
    /// in-sync replica (replicated, Kafka's high watermark).
    pub(super) hw: i64,
    /// Replication role and state; None on a single node (then `hw` follows `durable`).
    pub(super) repl: Option<Repl>,
    /// Leader epoch cache: (epoch, first offset), oldest first (Kafka's LeaderEpochFileCache).
    pub(super) epochs: Vec<(i32, i64)>,
    /// Idempotent and transactional producers, expired after producer.id.expiration.ms idle.
    pub(super) producers: HashMap<i64, Producer>,
    /// Open transactions, and decided ones whose marker is not below the high watermark yet, by
    /// first offset: (producer id, marker offset). The first of them bounds the last stable
    /// offset (ProducerStateManager ongoingTxns + unreplicatedTxns).
    pub(super) txns: BTreeMap<i64, (i64, Option<i64>)>,
    /// Aborted transactions, oldest first (Kafka's transaction index), for read_committed fetches.
    // Limit: kept in memory and in the checkpoint, pruned only by retention; a per-segment index file if a partition sees millions of aborts
    pub(super) aborted: Vec<Aborted>,
    /// Leader: producers whose transaction the coordinator is verifying (KIP-890 VerificationStateEntry):
    /// pid -> (guard, epoch, last use in ms).
    pub(super) verifying: HashMap<i64, (u64, i16, i64)>,
    /// The topic was deleted: refuse appends so nothing is written into a recreated dir.
    pub(super) deleted: bool,
    /// A log write failed (disk full, I/O error): refuse appends until restart, as Kafka takes
    /// the log dir offline (LogDirFailureChannel) instead of retrying on a disk in an unknown state.
    pub(super) offline: bool,
    /// No log here: its data dir was offline or lacked it at startup (`Partition::missing`).
    /// Nothing is read or written, so no offset is ever served from an empty stand-in.
    pub(super) missing: bool,
    /// Zero-copy fetches may still be sending bytes below this offset from segment files they
    /// hold open. A truncation below it gives the cut segment a new file (`truncate_to`).
    pub(super) zero_copy_to: i64,
    /// Bumped by every truncation: a zero-copy read checks that none happened while it walked.
    pub(super) truncations: u64,
    /// Journal records carry it; replay skips older ones (`journal::GENERATION`).
    pub(super) generation: u32,
    /// Journal position of this partition's last record (`Journal::append`).
    pub(super) journaled: u64,
    /// End of the last batch that skipped the journal (`Journal::busy`): until the segment is
    /// fsynced past it, acks need a segment fsync and later batches skip the journal too.
    pub(super) skipped: i64,
    /// Remote segments (tiered storage, remote.rs): from the cluster metadata, or `REMOTE_FILE`
    /// on a single node.
    pub(super) remote: RemoteLog,
}

/// How far a read may go.
#[derive(Clone, Copy, PartialEq)]
pub(super) enum Upto {
    /// The high watermark (read_uncommitted consumers).
    Hw,
    /// The last stable offset (read_committed consumers).
    Lso,
    /// The log end (followers, the coordinators loading their state).
    End,
}

impl Log {
    /// Appends may go here: the log is writable and, when replicated, this node leads (with
    /// `acks_all`: an ISR of at least min.insync.replicas). Returns the leader epoch if replicated.
    pub(super) fn leader_check(&self, acks_all: bool) -> Result<Option<i32>, i16> {
        if self.deleted {
            return Err(UNKNOWN_TOPIC_OR_PARTITION);
        }
        if self.offline {
            return Err(KAFKA_STORAGE_ERROR);
        }
        match &self.repl {
            None => Ok(None),
            Some(r) if r.role != Role::Leader => Err(NOT_LEADER_OR_FOLLOWER),
            Some(r) if acks_all && r.isr.len() < r.min_isr(&self.cfg) => Err(NOT_ENOUGH_REPLICAS),
            Some(r) => Ok(Some(r.leader_epoch)),
        }
    }

    /// The segment appends go to.
    pub(super) fn active(&self) -> &Segment {
        self.segs.last().expect("invariant: a log always has an active segment")
    }

    pub(super) fn active_mut(&mut self) -> &mut Segment {
        self.segs.last_mut().expect("invariant: a log always has an active segment")
    }

    /// Record a batch appended to the active segment at `pos`: index and producer state.
    pub(super) fn track(&mut self, h: &Header, base: i64, pos: u64) -> io::Result<()> {
        self.active_mut().track(h, base, pos)?;
        self.next = base + h.last_delta as i64 + 1;
        self.track_producer(h, base);
        Ok(())
    }

    /// Kafka's LogSegment.shouldRoll: segment full, too old (by first batch timestamp), or offsets
    /// too far from the base for the 32-bit relative index.
    pub(super) fn should_roll(&self, len: usize, max_ts: i64, last_offset: i64) -> bool {
        let s = self.active();
        let waited = || if s.first_ts >= 0 { max_ts - s.first_ts } else { now_ms() - s.created };
        s.size > 0
            && (s.size + len as u64 > self.cfg.segment_bytes
                || last_offset - s.base > i32::MAX as i64
                || waited() > self.cfg.max_segment_ms())
    }

    /// How many of the oldest segments retention may delete now (Kafka's deletableSegments with the
    /// retention.ms and retention.bytes predicates). Never past the high watermark, never an empty active segment.
    pub(super) fn deletable(&self, now: i64) -> usize {
        let n = self.segs.len();
        // Tiered: local retention, and only for segments already in remote storage
        // (UnifiedLog.isSegmentEligibleForDeletion with highestOffsetInRemoteStorage).
        let (retention_ms, retention_bytes) = self.cfg.local_retention();
        let eligible = |i: usize| {
            let upper = self.segs.get(i + 1).map_or(self.next, |s| s.base);
            upper <= self.hw
                && !(i == n - 1 && self.segs[i].size == 0)
                && (!self.cfg.remote || self.remote_covers(self.segs[i].base, upper - 1))
        };
        let mut by_time = 0;
        if retention_ms >= 0 {
            while by_time < n && eligible(by_time) {
                let s = &self.segs[by_time];
                // No timestamps: fall back to the file's mtime, as Kafka does.
                let anchor = if s.max_ts >= 0 {
                    s.max_ts
                } else {
                    s.log
                        .metadata()
                        .and_then(|m| m.modified())
                        .ok()
                        .and_then(|t| t.duration_since(UNIX_EPOCH).ok())
                        .map_or(now, |d| d.as_millis() as i64)
                };
                // A segment with future timestamps is not eligible.
                if anchor > now || now - anchor <= retention_ms {
                    break;
                }
                by_time += 1;
            }
        }
        let mut by_size = 0;
        if retention_bytes >= 0 {
            let mut excess = self.segs.iter().map(|s| s.size as i64).sum::<i64>() - retention_bytes;
            while by_size < n && eligible(by_size) && excess - self.segs[by_size].size as i64 >= 0 {
                excess -= self.segs[by_size].size as i64;
                by_size += 1;
            }
        }
        // UnifiedLog.deleteLogStartOffsetBreachedSegments.
        let by_start = (0..n.saturating_sub(1)).take_while(|&i| self.segs[i + 1].base <= self.start).count();
        by_time.max(by_size).max(by_start)
    }
}

/// Where a read starts (`Partition::locate`).
struct ReadStart {
    hw: i64,
    /// The offset the read must stay below.
    upto: i64,
    seg: Segment,
    /// Position and header of the batch holding the offset read.
    pos: u64,
    first: BatchInfo,
    /// `Log::truncations` when the segment was picked.
    truncations: u64,
}

pub(super) struct Partition {
    pub(super) dir: PathBuf,
    pub(super) log: Mutex<Log>,
    /// Its place in the data dir's fsync queue (`Syncer`): IDLE, QUEUED, SYNCING or AGAIN.
    pub(super) sync_state: AtomicU8,
    /// Woken after each fsync round of this partition (`Syncer`), and when it fails.
    pub(super) synced_moved: Notify,
    /// (truncations, next offset, segment base) of the newest checkpoint written (i64::MAX once
    /// deleted); serializes checkpoint writes. Next and base only grow between truncations, so
    /// the cleaner may rewrite any segment below the base: no checkpoint will ever name a
    /// position in it again. A truncation bumps the count, so a checkpoint captured before it
    /// is never written after it.
    pub(super) ckpt: Mutex<(i64, i64, i64)>,
    /// Traffic counters for the console / `/metrics`.
    pub(super) rates: crate::metrics::Rates,
    /// Woken when `hw` moves or the replication role changes (acks=all waits on it).
    pub(super) hw_moved: Notify,
    /// Woken when a fetch waiting on this partition may have something new: an append (followers
    /// read past the high watermark), `hw` or the last stable offset moving, a role change. Fetches
    /// long-poll only on the partitions they read, as Kafka's DelayedFetch is keyed by partition.
    pub(super) readable: Notify,
    /// Compaction failed on bad data or panicked here: the cleaner skips this partition from
    /// now on (LogCleanerManager.markPartitionUncleanable).
    pub(super) uncleanable: std::sync::atomic::AtomicBool,
    /// Set with `--durability-log journal`: batches appended with fsync before ack also go to the
    /// node journal, and its fsync is what makes them durable.
    pub(super) journal: Option<JournalRef>,
    /// The data dir holding this partition (`Store::open_with`).
    pub(super) log_dir: Arc<LogDir>,
    /// Being copied to another data dir (dirs.rs): compaction leaves it alone meanwhile, as
    /// Kafka pauses cleaning for a log with a future log (LogManager.abortAndPauseCleaning).
    pub(super) moving: std::sync::atomic::AtomicBool,
}

impl Partition {
    /// A stand-in for a partition whose log is not here: its data dir is offline, or it is in
    /// none of the dirs (Kafka's HostedPartition.Offline). Refuses everything with
    /// KAFKA_STORAGE_ERROR and touches no file; `dir` is where it would be.
    pub(super) fn missing(dir: &Path, cfg: LogConfig, log_dir: Arc<LogDir>) -> io::Result<Partition> {
        let null = || File::open("/dev/null").map(Arc::new);
        let seg = Segment {
            base: 0,
            log: null()?,
            index: null()?,
            timeindex: null()?,
            size: 0,
            index_len: 0,
            timeindex_len: 0,
            max_ts: -1,
            max_ts_off: -1,
            last_index: (0, 0),
            last_ts: -1,
            since: 0,
            first_ts: -1,
            created: now_ms(),
        };
        let log = Log {
            cfg,
            segs: vec![seg],
            next: 0,
            start: 0,
            durable: 0,
            synced: 0,
            flush_pending: false,
            hw: 0,
            repl: None,
            epochs: vec![],
            producers: HashMap::new(),
            txns: BTreeMap::new(),
            aborted: vec![],
            verifying: HashMap::new(),
            deleted: false,
            offline: true,
            missing: true,
            zero_copy_to: 0,
            truncations: 0,
            generation: 0,
            journaled: 0,
            skipped: 0,
            remote: RemoteLog::default(),
        };
        Ok(Partition {
            dir: dir.to_path_buf(),
            log: Mutex::new(log),
            sync_state: AtomicU8::new(IDLE),
            synced_moved: Notify::new(),
            ckpt: Mutex::new((i64::MAX, i64::MAX, i64::MAX)),
            rates: Default::default(),
            hw_moved: Notify::new(),
            readable: Notify::new(),
            uncleanable: Default::default(),
            journal: None,
            log_dir,
            moving: Default::default(),
        })
    }

    /// An I/O error on this partition's files. In the first data dir (which also holds the
    /// metadata) the process exits, as before; in another, that dir goes offline with every
    /// partition in it (LogDirFailureChannel, ReplicaManager.handleLogDirFailure) and this one
    /// refuses work at once. The caller then answers with an error, never an ack.
    pub(super) fn io_failed(&self, log: &mut Log, what: &str, e: &io::Error) {
        if !self.log_dir.fail(what, e) {
            fatal(what, io::Error::new(e.kind(), e.to_string()));
        }
        log.offline = true;
        self.hw_changed();
    }

    /// The write at the active segment's end failed: cut it back so no partial batch stays, and
    /// take the partition (in the first dir) or the whole dir (in another) offline.
    pub(super) fn write_failed(&self, log: &mut Log, pos: u64, e: &io::Error) {
        tracing::error!("{}: append failed: {e}; partition is offline until restart", self.dir.display());
        if let Err(e) = log.active().log.set_len(pos) {
            self.io_failed(log, "truncate after failed append", &e);
        }
        log.offline = true;
        self.log_dir.fail("append", e);
        self.hw_changed();
    }
    /// Loads the segments: those before the checkpoint as-is, the rest re-scanned with CRC checks
    /// from the checkpoint position (Kafka's LogLoader.recoverLog). A torn or corrupt tail is
    /// truncated and any later segments deleted.
    pub(super) fn open(dir: &Path, cfg: LogConfig) -> io::Result<Partition> {
        if !dir.exists() {
            fs::create_dir_all(dir)?;
            File::open(dir.parent().expect("invariant: a partition dir is inside the data dir"))?.sync_all()?;
        }
        compact::recover(dir)?; // finish or roll back a swap interrupted by a crash
        let mut bases = vec![];
        let mut others = vec![];
        for e in fs::read_dir(dir)? {
            let path = e?.path();
            let (Some(stem), Some(ext)) = (path.file_stem().and_then(|s| s.to_str()), path.extension()) else {
                continue;
            };
            match (stem.parse::<i64>(), ext.to_str()) {
                (Ok(b), Some("log")) => bases.push(b),
                (Ok(b), Some("index" | "timeindex" | "snapshot")) => others.push((b, path)),
                // A truncation that crashed before its rename: the original log is intact.
                (_, Some("cut")) => fs::remove_file(path)?,
                _ => {}
            }
        }
        bases.sort();
        for (b, path) in others {
            if !bases.contains(&b) {
                fs::remove_file(path)?; // orphan left by a crash mid-delete
            }
        }
        let ckpt_bytes = fs::read(dir.join(CHECKPOINT)).ok();
        let ckpt = ckpt_bytes.as_deref().and_then(|b| decode_checkpoint(b, now_ms())).filter(|c| {
            bases.contains(&c.base) && fs::metadata(seg_path(dir, c.base, "log")).is_ok_and(|m| m.len() >= c.pos)
        });
        if ckpt.is_none() && ckpt_bytes.is_some() {
            tracing::warn!("{}: unusable checkpoint, recovering the whole log", dir.display());
        }
        if bases.is_empty() {
            bases.push(0);
        }

        let mut log = Log {
            cfg,
            segs: vec![],
            next: bases[0],
            start: 0,
            durable: 0,
            synced: 0,
            flush_pending: false,
            hw: 0,
            repl: None,
            epochs: vec![],
            producers: HashMap::new(),
            txns: BTreeMap::new(),
            aborted: vec![],
            verifying: HashMap::new(),
            deleted: false,
            offline: false,
            missing: false,
            zero_copy_to: 0,
            truncations: 0,
            generation: journal::load_generation(dir),
            journaled: 0,
            skipped: 0,
            remote: load_remote(dir)?,
        };
        let from = ckpt.as_ref().map_or(0, |c| {
            bases.iter().position(|b| *b == c.base).expect("invariant: the checkpoint filter kept only known segments")
        });
        for &b in &bases[..from] {
            log.segs.push(Segment::open(dir, b)?.load_sealed()?);
        }
        let ckpt_key = ckpt.as_ref().map(|c| (c.next, c.base));
        let resumed = ckpt.is_some();
        if let Some(c) = ckpt {
            (log.next, log.producers, log.txns, log.aborted) = (c.next, c.producers, c.txns, c.aborted);
            let mut s = Segment::open(dir, c.base)?;
            s.resume_at(c.pos, c.next)?;
            (s.max_ts, s.max_ts_off) = (c.max_ts, c.max_ts_off);
            log.segs.push(s);
        }

        // Re-scan everything after the checkpoint.
        let (mut scanned, mut torn) = (0u64, false);
        for (i, &b) in bases[from..].iter().enumerate() {
            let next_base = bases.get(from + i + 1).copied();
            let fresh = i > 0 || !resumed; // scan this segment from its start
            // Compaction leaves offset gaps, also between segments, but never goes backwards.
            if torn || fresh && b < log.next {
                if !torn {
                    tracing::warn!(
                        "{}: segment {b} does not follow offset {}; dropping it and later ones",
                        dir.display(),
                        log.next
                    );
                }
                torn = true;
                remove_segment(dir, b)?;
                continue;
            }
            if fresh {
                if let Some(prev) = log.segs.last_mut() {
                    prev.seal()?;
                }
                let s = Segment::open(dir, b)?;
                s.index.set_len(0)?;
                s.timeindex.set_len(0)?;
                log.segs.push(Segment { size: 0, index_len: 0, timeindex_len: 0, ..s });
                log.next = b;
            }
            let seg = log.active().clone();
            let (from_pos, file_len) = (seg.size, seg.log.metadata()?.len());
            let mut rd = BufReader::with_capacity(1 << 20, &*seg.log);
            rd.seek(SeekFrom::Start(from_pos))?;
            let mut pos = from_pos;
            let mut buf = vec![0u8; 12];
            loop {
                if pos + 12 > file_len || rd.read_exact(&mut buf[..12]).is_err() {
                    break;
                }
                let len = 12 + i32_at(&buf, 8).max(0) as u64;
                if pos + len > file_len || len < HEADER as u64 {
                    break;
                }
                buf.resize(len as usize, 0);
                if rd.read_exact(&mut buf[12..]).is_err() {
                    break;
                }
                let Ok(h) = Header::parse(&buf) else { break };
                // The base offset is outside the CRC, so check it against what it must be: past a
                // checkpoint offsets are contiguous (the cleaner never goes there); a full scan
                // allows compaction's gaps but stays below the next segment and within the 32-bit
                // relative range (LogSegment.recover: ensureOffsetInRange).
                let base = i64_at(&buf, 0);
                let last = base.saturating_add(h.last_delta as i64);
                let bad =
                    if resumed { base != log.next } else { base < log.next || next_base.is_some_and(|n| last >= n) };
                if bad || last - b > i32::MAX as i64 {
                    break;
                }
                log.track(&h, base, pos)?;
                pos += len;
            }
            scanned += pos - from_pos;
            if pos < file_len {
                tracing::warn!(
                    "{}: truncating {} bytes of torn/corrupt tail in segment {b}",
                    dir.display(),
                    file_len - pos
                );
                seg.log.set_len(pos)?;
                torn = true;
            }
        }
        // What we scanned may only be in the page cache (process crash): make it durable before
        // exposing it or naming it in a checkpoint.
        if scanned > 0 || torn {
            for s in &log.segs[from..] {
                s.sync()?;
            }
            File::open(dir)?.sync_all()?;
            tracing::info!("{}: recovered {scanned} bytes after the checkpoint", dir.display());
        }
        (log.hw, log.durable, log.synced) = (log.next, log.next, log.next);
        log.start = load_start(dir).clamp(log.segs[0].base, log.next);
        log.epochs = load_epochs(dir, log.next)?;
        // A producer snapshot is of a sealed segment's end; the active one (cut back by a
        // truncation, say) may be appended to again.
        match fs::remove_file(seg_path(dir, log.active().base, "snapshot")) {
            Err(e) if e.kind() != io::ErrorKind::NotFound => return Err(e),
            _ => {}
        }
        // ProducerStateManager.loadFromSnapshot skips producers that expired meanwhile.
        log.remove_expired(now_ms(), log.cfg.producer_expiration_ms);
        let p = Partition {
            dir: dir.to_path_buf(),
            log: Mutex::new(log),
            sync_state: AtomicU8::new(IDLE),
            synced_moved: Notify::new(),
            ckpt: Mutex::new((0, -1, -1)),
            rates: Default::default(),
            hw_moved: Notify::new(),
            readable: Notify::new(),
            uncleanable: Default::default(),
            journal: None,
            log_dir: Arc::new(LogDir::new(dir.parent().unwrap_or(dir).to_path_buf(), 0)),
            moving: Default::default(),
        };
        let log = p.log.lock().unwrap();
        match ckpt_key {
            Some(key) if key.0 == log.next && scanned == 0 => *p.ckpt.lock().unwrap() = (0, key.0, key.1),
            _ => p.write_checkpoint((0, log.next, log.active().base), &encode_checkpoint(&log))?,
        }
        drop(log);
        Ok(p)
    }

    /// `hw` moved or the replication role changed: wake acks=all waiters and waiting fetches.
    pub(super) fn hw_changed(&self) {
        self.hw_moved.notify_waiters();
        self.readable.notify_waiters();
    }

    /// The log start offset clients see (below the local log when remote segments hold it).
    pub(super) fn log_start(&self) -> i64 {
        self.log.lock().unwrap().log_start()
    }

    /// The first offset of the local log.
    pub(super) fn local_start(&self) -> i64 {
        self.log.lock().unwrap().start
    }

    /// Moves the log start up to `offset` (UnifiedLog.maybeIncrementLogStartOffset), which must
    /// not pass the high watermark; whole segments below it go at the next retention pass.
    /// Returns the log start after the move.
    pub(super) fn advance_start(&self, offset: i64, epoch: Option<i32>) -> Result<i64, i16> {
        let mut log = self.log.lock().unwrap();
        if log.deleted {
            return Err(UNKNOWN_TOPIC_OR_PARTITION);
        }
        if let Some(epoch) = epoch
            && log.leader_check(false)? != Some(epoch)
        {
            return Err(super::replica::FENCED_LEADER_EPOCH);
        }
        if offset > log.hw {
            return Err(OFFSET_OUT_OF_RANGE);
        }
        if offset > log.start {
            if let Err(e) = write_atomic(&self.dir, LOG_START, offset.to_string().as_bytes()) {
                tracing::error!("{}: log start: {e}", self.dir.display());
                return Err(KAFKA_STORAGE_ERROR);
            }
            log.start = offset;
            let start = offset;
            log.aborted.retain(|a| a.last >= start);
        }
        Ok(log.start)
    }

    pub(super) fn write_checkpoint(&self, key: (i64, i64, i64), bytes: &[u8]) -> io::Result<()> {
        let mut last = self.ckpt.lock().unwrap();
        if key < *last {
            return Ok(()); // a newer one (or a truncation, or deletion) won the race
        }
        write_atomic(&self.dir, CHECKPOINT, bytes)?;
        *last = key;
        Ok(())
    }

    /// Periodic checkpoint: fsync the active segment, then record everything up to now as recovered.
    pub(super) fn checkpoint(&self) -> io::Result<()> {
        let Some((key, bytes, seg)) = self.capture_checkpoint() else { return Ok(()) };
        if let Err(e) = seg.sync() {
            self.io_failed(&mut self.log.lock().unwrap(), "fsync", &e);
            return Err(io::Error::other("fsync failed"));
        }
        let res = self.write_checkpoint(key, &bytes);
        // Outside the first dir a failed checkpoint takes the dir offline, as Kafka's
        // checkpointLogRecoveryOffsetsInDir sends it to the LogDirFailureChannel.
        if let Err(e) = &res
            && self.log_dir.fail("checkpoint", e)
        {
            self.log.lock().unwrap().offline = true;
            self.hw_changed();
        }
        res
    }

    /// What `checkpoint` writes, taken under the log lock; None if nothing is new.
    pub(super) fn capture_checkpoint(&self) -> Option<((i64, i64, i64), Vec<u8>, Segment)> {
        let log = self.log.lock().unwrap();
        let (truncations, last, _) = *self.ckpt.lock().unwrap();
        if log.deleted || log.missing || log.next <= last {
            return None;
        }
        Some(((truncations, log.next, log.active().base), encode_checkpoint(&log), log.active().clone()))
    }

    /// Seal the active segment and start a new one at `log.next`, with a checkpoint there
    /// (Kafka also snapshots producer state on every roll).
    pub(super) fn roll(&self, log: &mut Log) -> io::Result<()> {
        log.active_mut().seal()?;
        if log.cfg.remote {
            // The producer state at the sealed segment's end, copied with it (Kafka's
            // `<offset>.snapshot`, ProducerStateManager.takeSnapshot on roll).
            write_atomic(&self.dir, &format!("{:020}.snapshot", log.active().base), &encode_checkpoint(log))?;
        }
        let s = Segment::open(&self.dir, log.next)?;
        if s.size > 0 {
            return Err(io::Error::other(format!("segment {} already exists", log.next)));
        }
        s.index.set_len(0)?;
        s.timeindex.set_len(0)?;
        File::open(&self.dir)?.sync_all()?;
        crate::ext::segment_rolled(&self.dir, log.active().base, log.next);
        log.segs.push(Segment { index_len: 0, timeindex_len: 0, ..s });
        let truncations = self.ckpt.lock().unwrap().0;
        self.write_checkpoint((truncations, log.next, log.next), &encode_checkpoint(log))
    }

    /// Delete whole segments past retention.ms / retention.bytes. Returns how many.
    pub(super) fn retain(&self, now: i64, keep_latest: bool) -> io::Result<usize> {
        let doomed: Vec<Segment> = {
            let mut log = self.log.lock().unwrap();
            // Tiered: local segments go once copied, whatever cleanup.policy keeps remotely.
            if log.deleted || !log.cfg.delete && !log.cfg.remote {
                return Ok(0);
            }
            let mut n = log.deletable(now);
            if keep_latest {
                // A rolled segment can contain the last committed scheduler state while the
                // active segment contains only an uncommitted replacement.
                let committed = log.segs.partition_point(|s| s.base < log.hw);
                n = n.min(committed.saturating_sub(1));
            }
            if n == 0 {
                return Ok(0);
            }
            if n == log.segs.len() {
                // Everything expired: roll so a (new, empty) active segment remains, as Kafka does.
                if let Err(e) = self.roll(&mut log) {
                    self.io_failed(&mut log, "roll", &e);
                    return Ok(0);
                }
            }
            let doomed: Vec<Segment> = log.segs.drain(..n).collect();
            let start = log.start.max(log.segs[0].base);
            log.start = start;
            log.aborted.retain(|a| a.last >= start);
            doomed
        };
        for s in &doomed {
            tracing::info!("{}: retention deleted segment {} ({} bytes)", self.dir.display(), s.base, s.size);
            remove_segment(&self.dir, s.base)?;
        }
        Ok(doomed.len())
    }

    /// `append_as_leader` for a single node (tests, tools): (base offset, offset to make durable).
    #[cfg(test)]
    pub(super) fn append(&self, records: &[u8]) -> Result<(i64, i64), i16> {
        self.append_as_leader(records, false, None).map(|(base, target, _)| (base, target))
    }

    /// Validate and append the one batch in `records` (Kafka's leader append: `validate`). Returns
    /// (base offset, offset that must become durable before acking, leader epoch if replicated).
    /// Nothing is visible to fetches until `make_durable`. `acks_all`: refuse when the ISR is
    /// below min.insync.replicas (Partition.appendRecordsToLeader). `guard`: the verification
    /// guard a transactional batch carries (`start_verification`).
    pub(super) fn append_as_leader(
        &self,
        records: &[u8],
        acks_all: bool,
        guard: Option<u64>,
    ) -> Result<(i64, i64, Option<i32>), i16> {
        self.append_as_leader_at(records, acks_all, guard, None)
    }

    /// `append_as_leader`, refused with FENCED_LEADER_EPOCH unless the log ends at `expect_next`
    /// (compare-and-append, checked under the log lock): an internal writer that lost its turn,
    /// e.g. a deposed scheduler, cannot write after its successor.
    pub(super) fn append_as_leader_at(
        &self,
        records: &[u8],
        acks_all: bool,
        guard: Option<u64>,
        expect_next: Option<i64>,
    ) -> Result<(i64, i64, Option<i32>), i16> {
        self.append_checked(records, acks_all, guard, expect_next, false, |_| Ok(()))
    }

    pub(super) fn append_checked(
        &self,
        records: &[u8],
        acks_all: bool,
        guard: Option<u64>,
        expect_next: Option<i64>,
        replay: bool,
        fence: impl FnOnce(Option<i32>) -> Result<(), i16>,
    ) -> Result<(i64, i64, Option<i32>), i16> {
        let b = validate::request(i16::MAX, records)?;
        // Validate outside the log lock: decompressing a batch takes a while.
        let cfg = self.log.lock().unwrap().cfg.clone();
        let buf = prepare(b, &cfg)?;
        let h = Header::read(&buf);
        let mut log = self.log.lock().unwrap();
        let epoch = log.leader_check(acks_all)?;
        fence(epoch)?;
        let at_expected = expect_next.is_none_or(|x| x == log.next);
        let replay_at = expect_next.filter(|_| replay);
        if !at_expected && replay_at.is_none() {
            return Err(super::replica::FENCED_LEADER_EPOCH);
        }
        if h.pid >= 0 {
            match log.check_seq(&h) {
                // UnifiedLog returns a cached duplicate's original offsets. An internal writer may be
                // retrying an uncommitted batch and must wait only for that batch.
                Ok(Seq::Dup(off)) if let Some(expected) = replay_at => {
                    if off != expected {
                        return Err(super::replica::FENCED_LEADER_EPOCH);
                    }
                    return Ok((off, off + i64::from(h.last_delta) + 1, epoch));
                }
                Ok(Seq::Dup(off)) => return Ok((off, log.next, epoch)),
                // Cluster intents start a fresh producer at sequence 0 and never wrap.
                // Kafka's five-batch window can evict an early batch of a large intent.
                // A later sequence proves the earlier batch landed, since gaps are rejected.
                Err(OUT_OF_ORDER_SEQUENCE_NUMBER) if replay && replay_at.is_none() => {
                    let Some(&(_, last, off)) =
                        log.producers.get(&h.pid).filter(|p| p.epoch == h.epoch).and_then(|p| p.recent.back())
                    else {
                        return Err(OUT_OF_ORDER_SEQUENCE_NUMBER);
                    };
                    if h.last_seq() >= last {
                        return Err(OUT_OF_ORDER_SEQUENCE_NUMBER);
                    }
                    return Ok((off, log.next, epoch));
                }
                Err(code) => return Err(code),
                Ok(Seq::Append) => {}
            }
            log.check_txn(&h, guard)?;
        }
        if !at_expected {
            return Err(super::replica::FENCED_LEADER_EPOCH);
        }
        self.write(&mut log, buf, &h, epoch).map(|base| (base, log.next, epoch))
    }

    /// Leader: writes a transaction marker (WriteTxnMarkers, UnifiedLog.appendAsLeader with
    /// origin COORDINATOR). Returns (offset that must become durable, leader epoch if replicated).
    pub(super) fn append_marker(
        &self,
        pid: i64,
        epoch: i16,
        coord_epoch: i32,
        commit: bool,
        tv2: bool,
    ) -> Result<(i64, Option<i32>), i16> {
        let mut log = self.log.lock().unwrap();
        let leader_epoch = log.leader_check(true)?;
        log.check_marker(pid, epoch, coord_epoch, tv2)?;
        // The guard of a verification for the next transaction survives a TV2 marker of the same
        // epoch (UnifiedLog: the marker of the previous transaction may land after it started).
        if log.verifying.get(&pid).is_none_or(|v| !(tv2 && v.1 == epoch)) {
            log.verifying.remove(&pid);
        }
        let buf = marker_batch(pid, epoch, coord_epoch, commit, now_ms());
        let h = Header::read(&buf);
        self.write(&mut log, buf, &h, leader_epoch)?;
        Ok((log.next, leader_epoch))
    }

    /// Appends the batch at the log end: stamps offset and leader epoch, rolls if needed, writes,
    /// tracks. Returns its base offset.
    fn write(&self, log: &mut Log, mut buf: Vec<u8>, h: &Header, epoch: Option<i32>) -> Result<i64, i16> {
        let base = log.next;
        buf[..8].copy_from_slice(&base.to_be_bytes());
        if let Some(e) = epoch {
            buf[12..16].copy_from_slice(&e.to_be_bytes()); // partitionLeaderEpoch, outside the CRC
        }
        let sealed_header;
        let h = match self.seal(log, &buf)? {
            Some(sealed) => {
                buf = sealed;
                sealed_header = Header::read(&buf);
                &sealed_header
            }
            None => h,
        };
        // A failed roll exits, out of file descriptors (EMFILE) too, as Kafka: LocalLog sends the
        // IOException to LogDirFailureChannel, the log dir goes offline, and a broker whose only
        // log dir also holds its metadata halts (ReplicaManager.handleLogDirFailure).
        if log.should_roll(buf.len(), h.max_ts, base + h.last_delta as i64)
            && let Err(e) = self.roll(log)
        {
            self.io_failed(log, "segment roll", &e);
            return Err(KAFKA_STORAGE_ERROR);
        }
        let seg = log.active();
        let start = seg.size;
        if let Err(e) = seg.log.write_all_at(&buf, start) {
            self.write_failed(log, start, &e);
            return Err(KAFKA_STORAGE_ERROR);
        }
        if let Err(e) = log.track(h, base, start) {
            self.io_failed(log, "index write", &e);
            return Err(KAFKA_STORAGE_ERROR);
        }
        self.journal(log, &buf, if epoch.is_some() { journal::WITH_EPOCH } else { journal::PLAIN });
        Ok(base)
    }

    /// `Extension::seal` (ext.rs) of a batch about to be written; None without an extension. A
    /// batch that already claims to be sealed is refused: only the extension may write one.
    pub(super) fn seal(&self, log: &Log, batch: &[u8]) -> Result<Option<Vec<u8>>, i16> {
        let Some(e) = crate::ext::get() else { return Ok(None) };
        if i16_at(batch, 21) & crate::ext::SEALED != 0 {
            return Err(CORRUPT_MESSAGE);
        }
        e.seal(log.cfg.ext.as_deref(), batch).map_err(|e| {
            tracing::error!("{}: {e}", self.dir.display());
            KAFKA_STORAGE_ERROR
        })
    }

    /// Queues the batch just written in the node journal, unless this partition acks before fsync.
    /// While the journal is busy the batch skips it and is acked by a segment fsync, as without
    /// the journal; so do the batches after it until that fsync is done, so a journal record
    /// always follows a durable log and replay never leaves a gap.
    pub(super) fn journal(&self, log: &mut Log, batch: &[u8], kind: u8) {
        if let Some(j) = &self.journal
            && !log.cfg.ack_before_fsync()
        {
            if log.skipped > log.synced || j.journal.busy() {
                log.skipped = log.next;
            } else {
                log.journaled = j.journal.append(kind, j.topic, j.index, log.generation, batch);
            }
        }
    }

    /// Recovery: appends a journal record's batch if the log lacks it. Returns whether it did.
    pub(super) fn replay(&self, r: &journal::Record) -> io::Result<bool> {
        let mut log = self.log.lock().unwrap();
        if r.generation != log.generation {
            return Ok(false); // the log was truncated after this record
        }
        let h = Header::parse(r.batch).map_err(|code| io::Error::other(format!("bad batch (error {code})")))?;
        let base = i64_at(r.batch, 0);
        if base + (h.last_delta as i64) < log.next {
            return Ok(false);
        }
        if base < log.next {
            return Err(io::Error::other(format!("batch at {base} overlaps the log end {}", log.next)));
        }
        self.append_raw(&mut log, r.batch, &h, base, r.kind == journal::WITH_EPOCH)?;
        Ok(true)
    }

    /// After replay: make it durable and checkpoint it, as recovery does for what it scanned.
    pub(super) fn finish_replay(&self) -> io::Result<()> {
        {
            let mut log = self.log.lock().unwrap();
            (log.hw, log.durable, log.synced) = (log.next, log.next, log.next);
            log.start = load_start(&self.dir).clamp(log.segs[0].base, log.next);
        }
        self.checkpoint()
    }

    /// Make every offset below `target` acknowledgeable, then expose it to consumers. By default
    /// that means fsynced here (in the node journal with `--durability-log journal`). With
    /// flush.messages above 1 it only means written: the fsync follows after flush.messages
    /// records or flush.ms, whichever comes first.
    /// The fsync is queued before this returns, so it happens and moves the high watermark even
    /// if the future is dropped (a client that went away). The future resolves to false if the
    /// partition went offline (a write or fsync failed): no ack then.
    pub(super) fn make_durable(self: Arc<Self>, target: i64) -> impl Future<Output = bool> + Send + 'static {
        // No batch that skipped the journal waits for a segment fsync (`Partition::journal`).
        let mut by_journal = false;
        let ack_before_fsync = {
            let mut log = self.log.lock().unwrap();
            if log.cfg.ack_before_fsync() {
                log.durable = log.durable.max(target);
                if log.update_hw() {
                    self.hw_changed();
                }
                if !log.flush_pending {
                    log.flush_pending = true;
                    let (p, after) = (self.clone(), Duration::from_millis(log.cfg.flush_ms.max(1) as u64));
                    tokio::spawn(async move {
                        tokio::time::sleep(after).await;
                        p.log.lock().unwrap().flush_pending = false;
                        p.request_sync();
                    });
                }
                if log.next - log.synced >= log.cfg.flush_messages {
                    // A round in progress picks up the backlog on its next round.
                    drop(log);
                    self.request_sync();
                }
                true
            } else {
                by_journal = log.skipped <= log.synced;
                false
            }
        };
        let journal = match &self.journal {
            // The journal waiter moves the log's durable offset itself: run it even if this is dropped.
            Some(_) if by_journal && !ack_before_fsync => {
                let p = self.clone();
                Some(tokio::spawn(async move { p.journal_durable(target).await }))
            }
            _ => None,
        };
        if !ack_before_fsync && journal.is_none() {
            self.request_sync();
        }
        async move {
            if let Some(task) = journal {
                let _ = task.await;
            } else if !ack_before_fsync {
                self.clone().flush(target).await;
            }
            !self.log.lock().unwrap().offline
        }
    }

    /// Waits for the journal fsync covering everything below `target`: it was all journaled up
    /// to `Log::journaled`, or made durable before (recovery, or a switch from ack before fsync).
    async fn journal_durable(&self, target: i64) {
        let Some(j) = &self.journal else { return };
        let pos = self.log.lock().unwrap().journaled;
        j.journal.wait(pos).await;
        let mut log = self.log.lock().unwrap();
        let upto = target.min(log.next);
        log.synced = log.synced.max(upto);
        log.durable = log.durable.max(upto);
        if log.update_hw() {
            self.hw_changed();
        }
    }

    /// Waits until everything below `target` (i64::MAX: whatever was written by now) is fsynced,
    /// or the partition went offline or was deleted. The fsync runs on the data dir's fsync
    /// threads (`Syncer`), shared by every waiter of the partition (group commit).
    pub(super) async fn flush(self: Arc<Self>, target: i64) {
        let goal = target.min(self.log.lock().unwrap().next);
        loop {
            let synced = self.synced_moved.notified();
            tokio::pin!(synced);
            synced.as_mut().enable();
            {
                let log = self.log.lock().unwrap();
                if log.synced >= goal.min(log.next) || log.deleted || log.offline {
                    return;
                }
            }
            self.request_sync();
            synced.await;
        }
    }

    /// Queues this partition for an fsync of everything written so far, unless one that will
    /// cover it is already queued. Never blocks.
    pub(super) fn request_sync(self: &Arc<Self>) {
        let mut state = self.sync_state.load(SeqCst);
        loop {
            let next = match state {
                IDLE => QUEUED,
                SYNCING => AGAIN,
                _ => return, // QUEUED or AGAIN: a round that reads the log end after now follows
            };
            match self.sync_state.compare_exchange(state, next, SeqCst, SeqCst) {
                Ok(_) if next == QUEUED => {
                    // Tests on tokio's paused clock: the clock jumps ahead whenever the runtime
                    // looks idle, and an fsync on our own thread looks idle, so a lease could
                    // expire during it. A blocking task waiting for the round keeps the clock put.
                    #[cfg(test)]
                    if let Ok(rt) = tokio::runtime::Handle::try_current() {
                        let p = self.clone();
                        rt.spawn_blocking(move || {
                            while p.sync_state.load(SeqCst) != IDLE {
                                std::thread::sleep(std::time::Duration::from_millis(1));
                            }
                        });
                    }
                    return self.log_dir.syncer.push(self.clone());
                }
                Ok(_) => return,
                Err(now) => state = now,
            }
        }
    }

    /// One or more fsync rounds, on an fsync thread (`Syncer`): fsync the active segment up to the
    /// log end, then record it durable, move the high watermark and wake the waiters.
    fn sync_rounds(&self) {
        loop {
            self.sync_state.store(SYNCING, SeqCst); // requests from now on get another round
            let todo = {
                let log = self.log.lock().unwrap();
                // Earlier segments were fsynced when they were rolled.
                (log.synced < log.next && !log.deleted && !log.offline)
                    .then(|| (log.next, log.active().log.clone(), log.truncations))
            };
            if let Some((next, file, truncations)) = todo {
                let res = {
                    #[cfg(test)]
                    if super::tests::FAIL_FSYNC.load(std::sync::atomic::Ordering::Relaxed) {
                        Err(io::Error::other("injected fsync failure"))
                    } else {
                        file.sync_data()
                    }
                    #[cfg(not(test))]
                    file.sync_data()
                };
                let mut log = self.log.lock().unwrap();
                match res {
                    Err(e) => self.io_failed(&mut log, "fsync", &e),
                    // A truncation meanwhile: `next` may be past the log end; the next round covers it.
                    Ok(()) if log.truncations != truncations => {}
                    Ok(()) => {
                        log.synced = log.synced.max(next);
                        log.durable = log.durable.max(next);
                        if log.update_hw() {
                            self.hw_changed();
                        }
                    }
                }
            }
            self.synced_moved.notify_waiters();
            if self.sync_state.compare_exchange(SYNCING, IDLE, SeqCst, SeqCst).is_ok() {
                return;
            }
        }
    }

    /// `read_upto` for read_uncommitted consumers: below the high watermark.
    #[cfg(test)]
    pub(super) fn read(&self, offset: i64, limit: usize, at_least_one: bool) -> Result<(i64, Bytes), i16> {
        self.read_upto(offset, limit, at_least_one, Upto::Hw)
    }

    /// A consumer fetch: below the last stable offset when `committed` (read_committed), with the
    /// aborted transactions overlapping the data (UnifiedLog.read with FetchTxnCommitted).
    /// Returns (high watermark, last stable offset, bytes, aborted (pid, first offset)).
    pub(super) fn fetch(
        &self,
        offset: i64,
        limit: usize,
        at_least_one: bool,
        committed: bool,
    ) -> Result<(i64, i64, Bytes, Vec<(i64, i64)>), i16> {
        let (hw, bytes) = self.read_upto(offset, limit, at_least_one, if committed { Upto::Lso } else { Upto::Hw })?;
        let log = self.log.lock().unwrap();
        let aborted = if committed {
            // The offset after the last batch returned (fetchUpperBoundOffset).
            let (mut end, mut at) = (offset, 0);
            while at + HEADER <= bytes.len() {
                end = i64_at(&bytes, at) + i32_at(&bytes, at + 23) as i64 + 1;
                at += 12 + i32_at(&bytes, at + 8).max(0) as usize;
            }
            log.aborted_between(offset, end)
        } else {
            vec![]
        };
        Ok((hw, log.lso(), bytes, aborted))
    }

    /// `fetch` for a connection that sends from the segment file (sendfile) instead of copying:
    /// the same batches and aborted transactions, the batches as a file range (None when there is
    /// nothing to send). read_committed filters nothing out of the bytes, so it can too.
    ///
    /// The range ends at or below the high watermark and is checked under the log lock against
    /// truncations that happened while it was found. Retention, compaction and topic deletion
    /// unlink files and the range's open fd keeps the old bytes; a truncation below what was sent
    /// this way writes a new file instead of cutting in place (`truncate_to`).
    pub(super) fn fetch_range(
        &self,
        offset: i64,
        limit: usize,
        at_least_one: bool,
        committed: bool,
    ) -> Result<(i64, i64, Option<FileRange>, Vec<(i64, i64)>), i16> {
        let upto = if committed { Upto::Lso } else { Upto::Hw };
        let io_err = |e: io::Error| {
            tracing::error!("read failed: {e}");
            KAFKA_STORAGE_ERROR
        };
        loop {
            let Some(at) = self.locate(offset, upto)? else {
                let log = self.log.lock().unwrap();
                return Ok((log.hw, log.lso(), None, vec![]));
            };
            // The batches read_upto keeps, found from their headers alone.
            let want = if at_least_one { limit.max(at.first.len as usize) } else { limit };
            let stop = at.pos + (want as u64).min(at.seg.size - at.pos);
            let (mut end, mut next, mut records) = (at.pos, offset, 0u64);
            let mut batch = Some(at.first.clone());
            // ponytail: one header pread per batch; small batches make long walks, jump close to
            // `stop` with the index (it holds positions too) if that shows in a profile.
            while let Some(b) = batch {
                if b.base >= at.upto || end + b.len > stop {
                    break;
                }
                if b.attrs & crate::ext::SEALED != 0 {
                    return Err(SEALED_RANGE);
                }
                (end, next, records) = (end + b.len, b.last + 1, records + b.records.max(0) as u64);
                batch = at.seg.batch_at(end).map_err(io_err)?;
            }
            let mut log = self.log.lock().unwrap();
            if log.truncations != at.truncations {
                continue; // the walk may have read a cut file: start over on the new log
            }
            if end == at.pos {
                return Ok((at.hw, log.lso(), None, vec![]));
            }
            log.zero_copy_to = log.zero_copy_to.max(next);
            let aborted = if committed { log.aborted_between(offset, next) } else { vec![] };
            let range = FileRange { file: at.seg.log.clone(), pos: at.pos, len: (end - at.pos) as usize, records };
            return Ok((at.hw, log.lso(), Some(range), aborted));
        }
    }

    /// Where a read of `offset` starts: the segment, the position and header of the batch
    /// holding it, and the bound `upto` resolves to. None when there is nothing to read yet.
    fn locate(&self, mut offset: i64, upto: Upto) -> Result<Option<ReadStart>, i16> {
        let io_err = |e: io::Error| {
            tracing::error!("read failed: {e}");
            KAFKA_STORAGE_ERROR
        };
        loop {
            let (hw, upto, seg, next_base, truncations) = {
                let log = self.log.lock().unwrap();
                if log.missing {
                    return Err(KAFKA_STORAGE_ERROR);
                }
                // Past the high watermark but within the log is not an error, just nothing yet
                // (UnifiedLog.read): a new leader's high watermark can trail what consumers saw.
                // DeleteRecords on a tiered topic records its start before the local log moves.
                if offset < log.start.max(log.remote.start) || offset > log.next {
                    return Err(OFFSET_OUT_OF_RANGE);
                }
                let upto = match upto {
                    Upto::Hw => log.hw,
                    Upto::Lso => log.lso(),
                    Upto::End => log.next,
                };
                if offset >= upto {
                    return Ok(None);
                }
                let i = log.segs.partition_point(|s| s.base <= offset) - 1;
                (log.hw, upto, log.segs[i].clone(), log.segs.get(i + 1).map(|s| s.base), log.truncations)
            };
            match seg.find(offset).map_err(io_err)? {
                Some((pos, first)) => return Ok(Some(ReadStart { hw, upto, seg, pos, first, truncations })),
                // Compaction emptied the rest of this segment: go on in the next (LocalLog.read).
                None => match next_base {
                    Some(b) if b < upto => offset = b,
                    _ => return Ok(None),
                },
            }
        }
    }

    /// Whole batches starting at the one containing `offset`, up to `limit` bytes (at least one
    /// batch if `at_least_one`), from one segment, below `upto`: the high watermark or the last
    /// stable offset (consumers) or the log end (a follower replicating). Returns (high watermark, bytes).
    pub(super) fn read_upto(
        &self,
        offset: i64,
        limit: usize,
        at_least_one: bool,
        upto: Upto,
    ) -> Result<(i64, Bytes), i16> {
        let io_err = |e: io::Error| {
            tracing::error!("read failed: {e}");
            KAFKA_STORAGE_ERROR
        };
        let Some(ReadStart { hw, upto, seg, pos, first, .. }) = self.locate(offset, upto)? else {
            return Ok((self.log.lock().unwrap().hw, Bytes::new()));
        };
        let want = if at_least_one { limit.max(first.len as usize) } else { limit };
        // Limit: copies through userspace; sendfile/splice straight from the segment if fetch CPU dominates
        let mut buf = read_at(&seg.log, want.min((seg.size - pos) as usize), pos).map_err(io_err)?;
        let mut end = 0;
        while end + 12 <= buf.len() {
            let len = 12 + i32_at(&buf, end + 8) as usize;
            if end + len > buf.len() || i64_at(&buf, end) >= upto {
                break;
            }
            end += len;
        }
        buf.truncate(end);
        Ok((hw, crate::ext::open_all(buf).map_err(io_err)?.into()))
    }

    /// ListOffsets lookup (read_uncommitted): (timestamp, offset).
    #[cfg(test)]
    pub(super) fn offset_for(&self, ts: i64) -> (i64, i64) {
        self.log.lock().unwrap().offset_for_isolation(ts, false)
    }
}

impl Log {
    /// ListOffsets lookup: (timestamp, offset), below the last stable offset when `committed`
    /// (Partition.fetchOffsetForTimestamp, lastFetchableOffset).
    pub(super) fn offset_for_isolation(&self, ts: i64, committed: bool) -> (i64, i64) {
        let bound = if committed { self.lso() } else { self.hw };
        let found = match ts {
            -2 => return (-1, self.log_start()),
            -4 => return (-1, self.start), // earliest local
            -1 => return (-1, bound),
            // LATEST_TIERED / EARLIEST_PENDING_UPLOAD (UnifiedLog.fetchOffsetByTimestamp).
            -5 if self.cfg.remote => return (-1, self.remote_end()),
            -6 if self.cfg.remote => return (-1, self.earliest_pending_upload()),
            -5 | -6 => return (-1, -1),
            -3 => self
                .segs
                .iter()
                .rev()
                .filter(|s| s.max_ts >= 0 && s.max_ts_off < bound)
                .max_by_key(|s| s.max_ts)
                .map_or(Ok(None), |s| s.max_time_record()),
            // UnifiedLog.searchOffsetInLocalLog: only the first segment that can hold the time.
            ts => {
                self.segs.iter().find(|s| s.max_ts >= ts).map_or(Ok(None), |s| s.offset_for_time(ts, self.start, bound))
            }
        };
        found
            .unwrap_or_else(|e| {
                tracing::error!("offset lookup failed: {e}");
                None
            })
            .unwrap_or((-1, -1))
    }
}

/// `Partition::sync_state`: not queued; queued; being fsynced; being fsynced and asked for
/// another round (more was written after this round read the log end).
pub(super) const IDLE: u8 = 0;
const QUEUED: u8 = 1;
const SYNCING: u8 = 2;
const AGAIN: u8 = 3;

/// Most fsyncs one data dir runs at once. Kafka fsyncs on its request threads (num.io.threads,
/// 8) and replica fetcher threads; an NVMe drive and the file system's log gain from a few at once.
const SYNC_THREADS: usize = 8;

/// The fsync threads of one data dir. A partition is queued at most once (`request_sync`); a
/// thread fsyncs everything written to it so far, records it durable, moves the high watermark
/// and wakes the waiters itself, so an fsync costs no async task, and waiters that pile up while
/// one runs share the next. Threads start as needed, up to `SYNC_THREADS`, and stop with the dir.
/// This replaces a blocking-pool task per fsync (tokio `spawn_blocking`), whose hand-offs cost
/// more CPU than the fsyncs under load.
#[derive(Default)]
pub(crate) struct Syncer(Arc<SyncQueue>);

#[derive(Default)]
struct SyncQueue {
    queue: Mutex<Queued>,
    ready: Condvar,
}

#[derive(Default)]
struct Queued {
    parts: VecDeque<Arc<Partition>>,
    threads: usize,
    idle: usize,
    closed: bool,
}

impl Syncer {
    fn push(&self, p: Arc<Partition>) {
        let mut q = self.0.queue.lock().unwrap();
        q.parts.push_back(p);
        if q.idle > 0 {
            drop(q);
            self.0.ready.notify_one();
        } else if q.threads < SYNC_THREADS {
            let sq = self.0.clone();
            match std::thread::Builder::new().name("fsync".into()).spawn(move || sq.run()) {
                Ok(_) => q.threads += 1,
                // Nothing would ever be fsynced, so nothing acked: stop, as on an fsync failure.
                Err(e) if q.threads == 0 => fatal("start an fsync thread", e),
                Err(_) => {} // the running threads take it
            }
        }
    }
}

impl Drop for Syncer {
    fn drop(&mut self) {
        self.0.queue.lock().unwrap().closed = true;
        self.0.ready.notify_all();
    }
}

impl SyncQueue {
    fn run(&self) {
        loop {
            let p = {
                let mut q = self.queue.lock().unwrap();
                loop {
                    if let Some(p) = q.parts.pop_front() {
                        break p;
                    }
                    if q.closed {
                        return;
                    }
                    q.idle += 1;
                    q = self.ready.wait(q).unwrap();
                    q.idle -= 1;
                }
            };
            // A panic here would leave this partition's waiters hanging with acks silently stopped:
            // stop instead, as on an fsync failure.
            if std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| p.sync_rounds())).is_err() {
                fatal("fsync thread", io::Error::other("panicked"));
            }
        }
    }
}

/// `len` bytes of `file` at `pos`, read into fresh memory that is not zeroed first: zeroing the
/// buffer took about 15% of the broker's busy time in a fetch-heavy profile.
pub(super) fn read_at(file: &File, len: usize, pos: u64) -> io::Result<Vec<u8>> {
    use std::os::fd::AsRawFd;
    let mut buf = Vec::with_capacity(len);
    while buf.len() < len {
        let at = (pos + buf.len() as u64) as libc::off_t;
        let left = len - buf.len();
        let spare = &mut buf.spare_capacity_mut()[..left]; // capacity may exceed len: never read past it
        // SAFETY: pread writes at most spare.len() bytes into the spare capacity, and only the
        // bytes it reports written are added to the length below.
        let n = unsafe { libc::pread(file.as_raw_fd(), spare.as_mut_ptr().cast(), spare.len(), at) };
        match n {
            0 => return Err(io::ErrorKind::UnexpectedEof.into()),
            n if n < 0 => {
                let e = io::Error::last_os_error();
                if e.kind() != io::ErrorKind::Interrupted {
                    return Err(e);
                }
            }
            // SAFETY: the first n bytes of the spare capacity were just written by pread.
            n => unsafe { buf.set_len(buf.len() + n as usize) },
        }
    }
    Ok(buf)
}

/// An fsync/truncate failure leaves the page cache in an unknown state; retrying can
/// silently lose data (fsyncgate), so stop like Kafka does and recover from disk on restart.
pub(super) fn fatal(what: &str, e: io::Error) -> ! {
    crate::syscheck::record(&format!("{what} failed: {e}"));
    tracing::error!("{what} failed: {e}; exiting to avoid data loss");
    std::process::exit(1);
}

/// `fetch_range` met a sealed batch (ext.rs), which must be opened, not sent from the file: the
/// caller reads with `fetch` instead.
pub(super) const SEALED_RANGE: i16 = i16::MIN;

/// Per-partition file holding the log start offset when DeleteRecords moved it inside a segment
/// (Kafka keeps one log-start-offset-checkpoint per log dir).
pub(super) const LOG_START: &str = "log-start-offset";

/// One validated batch as the log stores it (LogValidator): checked against the topic's configs,
/// recompressed into compression.type, and stamped with the timestamp type and real max timestamp.
pub(super) fn prepare(b: &[u8], cfg: &LogConfig) -> Result<Vec<u8>, i16> {
    let max_ts = validate::batch(b, cfg, now_ms())?;
    // compression.type: a batch in another codec is rebuilt in the topic's (LogValidator
    // inPlaceAssignment false), and its new size checked again (UnifiedLog.append).
    let mut buf = match cfg.compression {
        Some(codec) if codec != i16_at(b, 21) & 7 => {
            let buf = compact::recompress(b, codec, cfg.compression_level).map_err(|e| {
                tracing::error!("recompressing a validated batch failed: {e}");
                validate::UNKNOWN_SERVER_ERROR
            })?;
            if buf.len() as u64 > cfg.max_message_bytes {
                return Err(validate::MESSAGE_TOO_LARGE);
            }
            if buf.len() as u64 > cfg.segment_bytes {
                return Err(validate::RECORD_LIST_TOO_LARGE);
            }
            buf
        }
        _ => b.to_vec(),
    };
    // LogValidator stores the topic's timestamp type and the real max timestamp
    // (DefaultRecordBatch.setMaxTimestamp, which rewrites the CRC only when they change).
    let attrs = i16_at(&buf, 21);
    let want = if cfg.log_append_time { attrs | validate::LOG_APPEND_TIME } else { attrs & !validate::LOG_APPEND_TIME };
    if want != attrs || max_ts != i64_at(&buf, 35) {
        buf[21..23].copy_from_slice(&want.to_be_bytes());
        buf[35..43].copy_from_slice(&max_ts.to_be_bytes());
        let crc = crc32c::crc32c(&buf[21..]);
        buf[17..21].copy_from_slice(&crc.to_be_bytes());
    }
    Ok(buf)
}

fn load_start(dir: &Path) -> i64 {
    fs::read_to_string(dir.join(LOG_START)).ok().and_then(|s| s.trim().parse().ok()).unwrap_or(0)
}
