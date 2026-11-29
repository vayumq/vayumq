// SPDX-License-Identifier: AGPL-3.0-only
// Copyright (c) 2026 VayuMQ authors

//! One partition's log: its segments, the append path (validate, dedup, roll, write), durability
//! (group-committed fsync, then the high watermark moves), reads, retention and crash recovery.
//! Kafka equivalents: `UnifiedLog` (append, read, retention), `LocalLog` (segment list, roll),
//! `LogLoader` (recovery after a crash).
//!
//! Invariants:
//! - consumers only see offsets below `hw`, and `hw` only moves after an fsync covering them
//!   (on a replicated partition: on every in-sync replica, see `replica.rs`); so nothing a client
//!   ever saw can be lost in a crash.
//! - an fsync failure exits the process before any reply (`fatal`); a failed write takes the
//!   partition offline until restart (`Log::offline`).
//! - `segs` is never empty; the last segment is the active one.

use super::*;

pub(super) struct Log {
    pub(super) cfg: LogConfig,
    /// Oldest first; the last one is active (appended to). Never empty.
    pub(super) segs: Vec<Segment>,
    pub(super) next: i64,
    /// Offsets below this are fsynced on this node.
    pub(super) durable: i64,
    /// Offsets below this are visible to consumers: fsynced here (single node) or on every
    /// in-sync replica (replicated, Kafka's high watermark).
    pub(super) hw: i64,
    /// Replication role and state; None on a single node (then `hw` follows `durable`).
    pub(super) repl: Option<Repl>,
    /// Leader epoch cache: (epoch, first offset), oldest first (Kafka's LeaderEpochFileCache).
    pub(super) epochs: Vec<(i32, i64)>,
    // Limit: producer state never expires (Kafka: producer.id.expiration.ms); expire idle ids if millions of producers churn
    pub(super) producers: HashMap<i64, Producer>,
    /// The topic was deleted: refuse appends so nothing is written into a recreated dir.
    pub(super) deleted: bool,
    /// A log write failed (disk full, I/O error): refuse appends until restart, as Kafka takes
    /// the log dir offline (LogDirFailureChannel) instead of retrying on a disk in an unknown state.
    pub(super) offline: bool,
}

impl Log {
    /// The segment appends go to.
    pub(super) fn active(&self) -> &Segment {
        self.segs.last().expect("invariant: a log always has an active segment")
    }

    pub(super) fn active_mut(&mut self) -> &mut Segment {
        self.segs.last_mut().expect("invariant: a log always has an active segment")
    }

    /// Record a batch appended to the active segment at `pos`: index and producer state.
    pub(super) fn track(&mut self, h: &Header, base: i64, pos: u64) {
        if let Err(e) = self.active_mut().track(h, base, pos) {
            fatal("index write", e);
        }
        self.next = base + h.last_delta as i64 + 1;
        if h.pid >= 0 {
            let p = self.producers.entry(h.pid).or_insert(Producer { epoch: h.epoch, recent: VecDeque::new() });
            if h.epoch != p.epoch {
                p.epoch = h.epoch;
                p.recent.clear();
            }
            if p.recent.len() == DEDUP_WINDOW {
                p.recent.pop_front();
            }
            p.recent.push_back((h.seq, h.last_seq(), base));
        }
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
        let eligible = |i: usize| {
            let upper = self.segs.get(i + 1).map_or(self.next, |s| s.base);
            upper <= self.hw && !(i == n - 1 && self.segs[i].size == 0)
        };
        let mut by_time = 0;
        if self.cfg.retention_ms >= 0 {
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
                if anchor > now || now - anchor <= self.cfg.retention_ms {
                    break;
                }
                by_time += 1;
            }
        }
        let mut by_size = 0;
        if self.cfg.retention_bytes >= 0 {
            let mut excess = self.segs.iter().map(|s| s.size as i64).sum::<i64>() - self.cfg.retention_bytes;
            while by_size < n && eligible(by_size) && excess - self.segs[by_size].size as i64 >= 0 {
                excess -= self.segs[by_size].size as i64;
                by_size += 1;
            }
        }
        by_time.max(by_size)
    }
}

pub(super) struct Partition {
    pub(super) dir: PathBuf,
    pub(super) log: Mutex<Log>,
    /// Serializes fsyncs so concurrent producers share one (group commit).
    pub(super) sync: tokio::sync::Mutex<()>,
    /// (next offset, segment base) of the newest checkpoint written (i64::MAX once deleted);
    /// serializes checkpoint writes. Both only grow, so the cleaner may rewrite any segment
    /// below the base: no checkpoint will ever name a position in it again.
    pub(super) ckpt: Mutex<(i64, i64)>,
    /// Traffic counters for the console / `/metrics`.
    pub(super) rates: crate::metrics::Rates,
    /// Woken when `hw` moves or the replication role changes (acks=all waits on it).
    pub(super) hw_moved: Notify,
}

impl Partition {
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
                (Ok(b), Some("index" | "timeindex")) => others.push((b, path)),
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
        let ckpt = ckpt_bytes.as_deref().and_then(decode_checkpoint).filter(|c| {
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
            durable: 0,
            hw: 0,
            repl: None,
            epochs: vec![],
            producers: HashMap::new(),
            deleted: false,
            offline: false,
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
            (log.next, log.producers) = (c.next, c.producers);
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
                for ext in ["log", "index", "timeindex"] {
                    fs::remove_file(seg_path(dir, b, ext))?;
                }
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
                log.track(&h, base, pos);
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
        (log.hw, log.durable) = (log.next, log.next);
        log.epochs = load_epochs(dir, log.next)?;
        let p = Partition {
            dir: dir.to_path_buf(),
            log: Mutex::new(log),
            sync: tokio::sync::Mutex::new(()),
            ckpt: Mutex::new((-1, -1)),
            rates: Default::default(),
            hw_moved: Notify::new(),
        };
        let log = p.log.lock().unwrap();
        match ckpt_key {
            Some(key) if key.0 == log.next && scanned == 0 => *p.ckpt.lock().unwrap() = key,
            _ => p.write_checkpoint((log.next, log.active().base), &encode_checkpoint(&log))?,
        }
        drop(log);
        Ok(p)
    }

    pub(super) fn log_start(&self) -> i64 {
        self.log.lock().unwrap().segs[0].base
    }

    pub(super) fn write_checkpoint(&self, key: (i64, i64), bytes: &[u8]) -> io::Result<()> {
        let mut last = self.ckpt.lock().unwrap();
        if key < *last {
            return Ok(()); // a newer one (or deletion) won the race
        }
        write_atomic(&self.dir, CHECKPOINT, bytes)?;
        *last = key;
        Ok(())
    }

    /// Periodic checkpoint: fsync the active segment, then record everything up to now as recovered.
    pub(super) fn checkpoint(&self) -> io::Result<()> {
        let (next, bytes, seg) = {
            let log = self.log.lock().unwrap();
            if log.deleted || log.next <= self.ckpt.lock().unwrap().0 {
                return Ok(());
            }
            (log.next, encode_checkpoint(&log), log.active().clone())
        };
        if let Err(e) = seg.sync() {
            fatal("fsync", e);
        }
        self.write_checkpoint((next, seg.base), &bytes)
    }

    /// Seal the active segment and start a new one at `log.next`, with a checkpoint there
    /// (Kafka also snapshots producer state on every roll).
    pub(super) fn roll(&self, log: &mut Log) -> io::Result<()> {
        log.active_mut().seal()?;
        let s = Segment::open(&self.dir, log.next)?;
        if s.size > 0 {
            return Err(io::Error::other(format!("segment {} already exists", log.next)));
        }
        s.index.set_len(0)?;
        s.timeindex.set_len(0)?;
        File::open(&self.dir)?.sync_all()?;
        log.segs.push(Segment { index_len: 0, timeindex_len: 0, ..s });
        self.write_checkpoint((log.next, log.next), &encode_checkpoint(log))
    }

    /// Delete whole segments past retention.ms / retention.bytes. Returns how many.
    pub(super) fn retain(&self, now: i64) -> io::Result<usize> {
        let doomed: Vec<Segment> = {
            let mut log = self.log.lock().unwrap();
            if log.deleted || !log.cfg.delete {
                return Ok(0);
            }
            let n = log.deletable(now);
            if n == 0 {
                return Ok(0);
            }
            if n == log.segs.len() {
                // Everything expired: roll so a (new, empty) active segment remains, as Kafka does.
                if let Err(e) = self.roll(&mut log) {
                    fatal("roll", e);
                }
            }
            log.segs.drain(..n).collect()
        };
        for s in &doomed {
            tracing::info!("{}: retention deleted segment {} ({} bytes)", self.dir.display(), s.base, s.size);
            // Log first: a crash in between leaves only orphan indexes, removed on open.
            for ext in ["log", "index", "timeindex"] {
                fs::remove_file(seg_path(&self.dir, s.base, ext))?;
            }
        }
        Ok(doomed.len())
    }

    /// `append_as_leader` for a single node (tests, tools): (base offset, offset to make durable).
    #[cfg(test)]
    pub(super) fn append(&self, records: &[u8]) -> Result<(i64, i64), i16> {
        self.append_as_leader(records, false).map(|(base, target, _)| (base, target))
    }

    /// Validate and append the one batch in `records` (Kafka's leader append: `validate`). Returns
    /// (base offset, offset that must become durable before acking, leader epoch if replicated).
    /// Nothing is visible to fetches until `make_durable`. `acks_all`: refuse when the ISR is
    /// below min.insync.replicas (Partition.appendRecordsToLeader).
    pub(super) fn append_as_leader(&self, records: &[u8], acks_all: bool) -> Result<(i64, i64, Option<i32>), i16> {
        let b = validate::request(i16::MAX, records)?;
        // Validate outside the log lock: decompressing a batch takes a while.
        let cfg = self.log.lock().unwrap().cfg.clone();
        let max_ts = validate::batch(b, &cfg, now_ms())?;
        // Transactional (0x10) batches: transactions are out of scope.
        if i16_at(b, 21) & 0x10 != 0 {
            return Err(INVALID_REQUEST);
        }
        let mut buf = b.to_vec();
        // LogValidator stores the topic's timestamp type and the real max timestamp
        // (DefaultRecordBatch.setMaxTimestamp, which rewrites the CRC only when they change).
        let attrs = i16_at(&buf, 21);
        let want =
            if cfg.log_append_time { attrs | validate::LOG_APPEND_TIME } else { attrs & !validate::LOG_APPEND_TIME };
        if want != attrs || max_ts != i64_at(&buf, 35) {
            buf[21..23].copy_from_slice(&want.to_be_bytes());
            buf[35..43].copy_from_slice(&max_ts.to_be_bytes());
            let crc = crc32c::crc32c(&buf[21..]);
            buf[17..21].copy_from_slice(&crc.to_be_bytes());
        }
        let h = Header::read(&buf);

        let mut log = self.log.lock().unwrap();
        if log.deleted {
            return Err(UNKNOWN_TOPIC_OR_PARTITION);
        }
        if log.offline {
            return Err(KAFKA_STORAGE_ERROR);
        }
        let epoch = match &log.repl {
            None => None,
            Some(r) if r.role != Role::Leader => return Err(NOT_LEADER_OR_FOLLOWER),
            Some(r) if acks_all && r.isr.len() < log.cfg.min_isr => return Err(NOT_ENOUGH_REPLICAS),
            Some(r) => Some(r.leader_epoch),
        };
        if h.pid >= 0
            && let Seq::Dup(off) = log.check_seq(&h)?
        {
            return Ok((off, log.next, epoch));
        }
        let base = log.next;
        buf[..8].copy_from_slice(&base.to_be_bytes());
        if let Some(e) = epoch {
            buf[12..16].copy_from_slice(&e.to_be_bytes()); // partitionLeaderEpoch, outside the CRC
        }
        if log.should_roll(buf.len(), h.max_ts, base + h.last_delta as i64)
            && let Err(e) = self.roll(&mut log)
        {
            fatal("segment roll", e);
        }
        let seg = log.active();
        let start = seg.size;
        if let Err(e) = seg.log.write_all_at(&buf, start) {
            tracing::error!("{}: append failed: {e}; partition is offline until restart", self.dir.display());
            if let Err(e) = seg.log.set_len(start) {
                fatal("truncate after failed append", e);
            }
            log.offline = true;
            return Err(KAFKA_STORAGE_ERROR);
        }
        log.track(&h, base, start);
        Ok((base, log.next, epoch))
    }

    /// Wait until every offset below `target` is fsynced, then expose it to consumers.
    pub(super) async fn make_durable(self: Arc<Self>, target: i64) {
        let _g = self.sync.lock().await;
        let (next, file) = {
            let log = self.log.lock().unwrap();
            if log.durable >= target {
                return; // someone else's fsync already covered us
            }
            // Earlier segments were fsynced when they were rolled.
            (log.next, log.active().log.clone())
        };
        let synced = tokio::task::spawn_blocking(move || {
            #[cfg(test)]
            if super::tests::FAIL_FSYNC.load(std::sync::atomic::Ordering::Relaxed) {
                return Err(io::Error::other("injected fsync failure"));
            }
            file.sync_data()
        });
        // A panic in the blocking task is no more trustworthy than an fsync error.
        if let Err(e) = synced.await.unwrap_or_else(|e| Err(io::Error::other(e))) {
            fatal("fsync", e);
        }
        let mut log = self.log.lock().unwrap();
        log.durable = log.durable.max(next);
        if log.update_hw() {
            self.hw_moved.notify_waiters();
        }
    }

    /// `read_upto` for consumers: below the high watermark.
    pub(super) fn read(&self, offset: i64, limit: usize, at_least_one: bool) -> Result<(i64, Bytes), i16> {
        self.read_upto(offset, limit, at_least_one, false)
    }

    /// Whole batches starting at the one containing `offset`, up to `limit` bytes (at least one
    /// batch if `at_least_one`), from one segment, below the high watermark (consumers) or the
    /// log end (`to_end`: a follower replicating). Returns (high watermark, bytes).
    pub(super) fn read_upto(
        &self,
        mut offset: i64,
        limit: usize,
        at_least_one: bool,
        to_end: bool,
    ) -> Result<(i64, Bytes), i16> {
        let io_err = |e: io::Error| {
            tracing::error!("read failed: {e}");
            KAFKA_STORAGE_ERROR
        };
        let (hw, upto, seg, pos, first) = loop {
            let (hw, upto, seg, next_base) = {
                let log = self.log.lock().unwrap();
                // Past the high watermark but within the log is not an error, just nothing yet
                // (UnifiedLog.read): a new leader's high watermark can trail what consumers saw.
                if offset < log.segs[0].base || offset > log.next {
                    return Err(OFFSET_OUT_OF_RANGE);
                }
                let upto = if to_end { log.next } else { log.hw };
                if offset >= upto {
                    return Ok((log.hw, Bytes::new()));
                }
                let i = log.segs.partition_point(|s| s.base <= offset) - 1;
                (log.hw, upto, log.segs[i].clone(), log.segs.get(i + 1).map(|s| s.base))
            };
            match seg.find(offset).map_err(io_err)? {
                Some((pos, first)) => break (hw, upto, seg, pos, first),
                // Compaction emptied the rest of this segment: go on in the next (LocalLog.read).
                None => match next_base {
                    Some(b) if b < upto => offset = b,
                    _ => return Ok((hw, Bytes::new())),
                },
            }
        };
        let want = if at_least_one { limit.max(first.len as usize) } else { limit };
        // Limit: copies through userspace; sendfile/splice straight from the segment if fetch CPU dominates
        let mut buf = vec![0u8; want.min((seg.size - pos) as usize)];
        seg.log.read_exact_at(&mut buf, pos).map_err(io_err)?;
        let mut end = 0;
        while end + 12 <= buf.len() {
            let len = 12 + i32_at(&buf, end + 8) as usize;
            if end + len > buf.len() || i64_at(&buf, end) >= upto {
                break;
            }
            end += len;
        }
        buf.truncate(end);
        Ok((hw, buf.into()))
    }

    /// ListOffsets lookup: (timestamp, offset).
    pub(super) fn offset_for(&self, ts: i64) -> (i64, i64) {
        let log = self.log.lock().unwrap();
        // Limit: batch granularity for max-timestamp and by-time lookups (Kafka resolves the exact record);
        // parse records if consumers need precision
        let found = match ts {
            -2 | -4 => return (-1, log.segs[0].base), // earliest / earliest-local
            -1 => return (-1, log.hw),
            // LATEST_TIERED / EARLIEST_PENDING_UPLOAD without remote storage (UnifiedLog.fetchOffsetByTimestamp).
            -5 | -6 => return (-1, -1),
            -3 => Ok(log
                .segs
                .iter()
                .rev()
                .filter(|s| s.max_ts >= 0 && s.max_ts_off < log.hw)
                .max_by_key(|s| s.max_ts)
                .map(|s| (s.max_ts, s.max_ts_off))),
            ts => log.segs.iter().find(|s| s.max_ts >= ts).map_or(Ok(None), |s| s.offset_for_time(ts, log.hw)),
        };
        found
            .unwrap_or_else(|e| {
                tracing::error!("offset lookup failed: {e}");
                None
            })
            .unwrap_or((-1, -1))
    }
}

/// An fsync/truncate failure leaves the page cache in an unknown state; retrying can
/// silently lose data (fsyncgate), so stop like Kafka does and recover from disk on restart.
pub(super) fn fatal(what: &str, e: io::Error) -> ! {
    tracing::error!("{what} failed: {e}; exiting to avoid data loss");
    std::process::exit(1);
}
