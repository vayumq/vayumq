// SPDX-License-Identifier: AGPL-3.0-only
// Copyright (c) 2026 Cubiconix Technologies Private Limited

//! One log segment on disk: `<base>.log` (RecordBatches as received, base offset rewritten),
//! `<base>.index` (sparse offset index) and `<base>.timeindex` (sparse time index), plus the
//! RecordBatch v2 header parser. Kafka equivalents: `LogSegment`, `OffsetIndex`, `TimeIndex`,
//! `DefaultRecordBatch` header fields.
//!
//! Invariants:
//! - index entries are sorted, one per `INDEX_INTERVAL` bytes of log, and only point at batch
//!   starts below `size`; a missing or corrupt index is rebuilt from the log (`rebuild_indexes`).
//! - `size` is the end of the last whole batch; bytes past it (a torn write) are never read.
//! - a sealed segment (not the last one) is never appended to again.

use super::*;

/// RecordBatch v2 header size; batchLength counts everything after byte 12.
pub(super) const HEADER: usize = 61;

/// Bytes of log between sparse index entries (Kafka's index.interval.bytes default).
// Limit: fixed, not a topic config; expose index.interval.bytes if someone needs denser indexes
pub(super) const INDEX_INTERVAL: u64 = 4096;

// Big-endian field readers. Callers check the length first (a short slice is a bug, not bad input).
pub(super) fn i16_at(b: &[u8], at: usize) -> i16 {
    i16::from_be_bytes(b[at..at + 2].try_into().expect("invariant: slice of the right length"))
}
pub(super) fn i32_at(b: &[u8], at: usize) -> i32 {
    i32::from_be_bytes(b[at..at + 4].try_into().expect("invariant: slice of the right length"))
}
pub(super) fn u32_at(b: &[u8], at: usize) -> u32 {
    u32::from_be_bytes(b[at..at + 4].try_into().expect("invariant: slice of the right length"))
}
pub(super) fn i64_at(b: &[u8], at: usize) -> i64 {
    i64::from_be_bytes(b[at..at + 8].try_into().expect("invariant: slice of the right length"))
}

pub(super) struct Header {
    pub(super) len: usize,
    pub(super) last_delta: i32,
    pub(super) max_ts: i64,
    pub(super) pid: i64,
    pub(super) epoch: i16,
    pub(super) seq: i32,
    pub(super) attrs: i16,
    /// A control batch's transaction marker: (commit, coordinator epoch). Only parsed when the
    /// whole batch is at hand.
    pub(super) marker: Option<(bool, i32)>,
}

impl Header {
    /// Parse and validate the batch at the start of `b`. `Err` carries the Kafka error code.
    pub(super) fn parse(b: &[u8]) -> Result<Header, i16> {
        if b.len() < HEADER {
            return Err(CORRUPT_MESSAGE);
        }
        let len = 12 + i32_at(b, 8).max(0) as usize;
        if b[16] != 2 {
            return Err(UNSUPPORTED_FOR_MESSAGE_FORMAT);
        }
        if len < HEADER || len > b.len() || i32_at(b, 23) < 0 {
            return Err(CORRUPT_MESSAGE);
        }
        // CRC-32C covers attributes..end; baseOffset/length/leaderEpoch are outside it.
        if crc32c::crc32c(&b[21..len]) != i32_at(b, 17) as u32 {
            return Err(CORRUPT_MESSAGE);
        }
        Ok(Header::read(b))
    }
    /// The header fields of a batch already checked.
    pub(super) fn read(b: &[u8]) -> Header {
        Header {
            len: 12 + i32_at(b, 8).max(0) as usize,
            last_delta: i32_at(b, 23),
            max_ts: i64_at(b, 35),
            pid: i64_at(b, 43),
            epoch: i16_at(b, 51),
            seq: i32_at(b, 53),
            attrs: i16_at(b, 21),
            marker: marker(b),
        }
    }
    pub(super) fn transactional(&self) -> bool {
        self.attrs & TRANSACTIONAL != 0
    }
    pub(super) fn control(&self) -> bool {
        self.attrs & CONTROL != 0
    }
    pub(super) fn last_seq(&self) -> i32 {
        ((self.seq as i64 + self.last_delta as i64) % (i32::MAX as i64 + 1)) as i32
    }
}

pub(super) const TRANSACTIONAL: i16 = 0x10;
pub(super) const CONTROL: i16 = 0x20;

/// EndTransactionMarker of a control batch: the first record's key is `version i16, type i16`
/// (ABORT 0, COMMIT 1), its value `version i16, coordinator epoch i32` (ControlRecordType,
/// EndTransactionMarker). None for other batches, or when `b` holds only the header.
fn marker(b: &[u8]) -> Option<(bool, i32)> {
    let len = 12 + i32_at(b, 8).max(0) as usize;
    if i16_at(b, 21) & (CONTROL | 7) != CONTROL || b.len() < len || len < HEADER {
        return None;
    }
    let mut r = &b[HEADER..len];
    let _size = validate::varint(&mut r).ok()?;
    r = r.get(1..)?; // attributes
    validate::varlong(&mut r).ok()?;
    validate::varint(&mut r).ok()?;
    if validate::varint(&mut r).ok()? < 4 {
        return None;
    }
    let kind = i16_at(r.get(..4)?, 2);
    r = &r[4..];
    let vlen = validate::varint(&mut r).ok()?;
    let coord_epoch = if vlen >= 6 { i32_at(r.get(..6)?, 2) } else { -1 };
    match kind {
        0 => Some((false, coord_epoch)),
        1 => Some((true, coord_epoch)),
        _ => None,
    }
}

/// A control batch holding one transaction marker (MemoryRecords.withEndTransactionMarker):
/// transactional and control, base sequence -1, one record with no timestamp/offset delta.
pub(super) fn marker_batch(pid: i64, epoch: i16, coord_epoch: i32, commit: bool, ts: i64) -> Vec<u8> {
    let mut rec = vec![0u8, 0, 0]; // attributes, timestamp delta 0, offset delta 0
    rec.push(8); // key length 4 (zigzag)
    rec.extend(0i16.to_be_bytes());
    rec.extend((commit as i16).to_be_bytes());
    rec.push(12); // value length 6
    rec.extend(0i16.to_be_bytes());
    rec.extend(coord_epoch.to_be_bytes());
    rec.push(0); // no headers
    let mut b = vec![0u8; HEADER];
    b.push((rec.len() as u8) << 1);
    b.extend(rec);
    let len = (b.len() - 12) as i32;
    b[8..12].copy_from_slice(&len.to_be_bytes());
    b[16] = 2;
    b[21..23].copy_from_slice(&(TRANSACTIONAL | CONTROL).to_be_bytes());
    // last offset delta 0
    b[27..35].copy_from_slice(&ts.to_be_bytes());
    b[35..43].copy_from_slice(&ts.to_be_bytes());
    b[43..51].copy_from_slice(&pid.to_be_bytes());
    b[51..53].copy_from_slice(&epoch.to_be_bytes());
    b[53..57].copy_from_slice(&(-1i32).to_be_bytes());
    b[57..61].copy_from_slice(&1i32.to_be_bytes());
    let crc = crc32c::crc32c(&b[21..]);
    b[17..21].copy_from_slice(&crc.to_be_bytes());
    b
}

// ---------------------------------------------------------------------------
// Segments

pub(super) fn seg_path(dir: &Path, base: i64, ext: &str) -> PathBuf {
    dir.join(format!("{base:020}.{ext}"))
}

/// Last entry of a sorted index file (first `len` bytes) whose key is <= `target`, by binary search.
pub(super) fn floor_entry<const N: usize>(
    f: &File,
    len: u64,
    target: i64,
    key: impl Fn(&[u8]) -> i64,
) -> io::Result<Option<[u8; N]>> {
    let (mut lo, mut hi, mut best) = (0, len / N as u64, None);
    while lo < hi {
        let mid = (lo + hi) / 2;
        let mut e = [0u8; N];
        f.read_exact_at(&mut e, mid * N as u64)?;
        if key(&e) <= target {
            best = Some(e);
            lo = mid + 1;
        } else {
            hi = mid;
        }
    }
    Ok(best)
}

/// Batch header fields needed to walk a segment.
#[derive(Clone)]
pub(super) struct BatchInfo {
    pub(super) base: i64,
    pub(super) last: i64,
    pub(super) len: u64,
    pub(super) max_ts: i64,
    pub(super) records: i32,
    pub(super) attrs: i16,
}

/// One segment: its log and index files. Cheap to clone (files are shared), so readers
/// clone it under the log lock and do their I/O without it.
// Limit: 3 open fds per segment (Kafka keeps the log fd too, and mmaps indexes); open sealed indexes lazily if fd limits bite
#[derive(Clone)]
pub(super) struct Segment {
    pub(super) base: i64,
    pub(super) log: Arc<File>,
    pub(super) index: Arc<File>,
    pub(super) timeindex: Arc<File>,
    /// Bytes in the log / index files that belong to this segment.
    pub(super) size: u64,
    pub(super) index_len: u64,
    pub(super) timeindex_len: u64,
    /// Largest batch max timestamp and the base offset of that batch (-1 if none).
    pub(super) max_ts: i64,
    pub(super) max_ts_off: i64,
    /// Newest index entries: (offset, position) and timestamp.
    pub(super) last_index: (i64, u64),
    pub(super) last_ts: i64,
    /// Active segment only: bytes since the last index entry, first batch timestamp, open time.
    pub(super) since: u64,
    pub(super) first_ts: i64,
    pub(super) created: i64,
}

impl Segment {
    /// Opens (creating if missing) the segment's files without reading them.
    pub(super) fn open(dir: &Path, base: i64) -> io::Result<Segment> {
        Segment::open_with(dir, base, "")
    }

    /// `suffix` is "" or one of compaction's temporary suffixes (".cleaned").
    pub(super) fn open_with(dir: &Path, base: i64, suffix: &str) -> io::Result<Segment> {
        let f = |ext| {
            let path = seg_path(dir, base, &format!("{ext}{suffix}"));
            OpenOptions::new().read(true).write(true).create(true).truncate(false).open(path).map(Arc::new)
        };
        let (log, index, timeindex) = (f("log")?, f("index")?, f("timeindex")?);
        Ok(Segment {
            base,
            size: log.metadata()?.len(),
            index_len: index.metadata()?.len() / 8 * 8,
            timeindex_len: timeindex.metadata()?.len() / 12 * 12,
            log,
            index,
            timeindex,
            max_ts: -1,
            max_ts_off: -1,
            last_index: (base, 0),
            last_ts: -1,
            since: 0,
            first_ts: -1,
            created: now_ms(),
        })
    }

    /// A sealed segment: trust its (fsynced) index files unless they are missing or fail Kafka's
    /// sanity checks (OffsetIndex/TimeIndex.sanityCheck); then rebuild them from the log
    /// (LogLoader: CorruptIndexException -> recoverSegment; LogLoaderTest.testIndexRebuild).
    pub(super) fn load_sealed(mut self) -> io::Result<Segment> {
        if self.timeindex_len >= 12 {
            let mut e = [0u8; 12];
            self.timeindex.read_exact_at(&mut e, self.timeindex_len - 12)?;
            (self.max_ts, self.max_ts_off, self.last_ts) =
                (i64_at(&e, 0), self.base + u32_at(&e, 8) as i64, i64_at(&e, 0));
        }
        if self.index_len >= 8 {
            let mut e = [0u8; 8];
            self.index.read_exact_at(&mut e, self.index_len - 8)?;
            self.last_index = (self.base + u32_at(&e, 0) as i64, u32_at(&e, 4) as u64);
        }
        let mut first = [0u8; 12];
        let missing = self.size > 0 && self.timeindex_len == 0 || self.size > INDEX_INTERVAL && self.index_len == 0;
        let corrupt = self.index_len > 0 && self.last_index.1 >= self.size
            || self.timeindex_len > 0
                && self.timeindex.read_exact_at(&mut first, 0).is_ok()
                && i64_at(&first, 0) > self.last_ts;
        if missing || corrupt {
            tracing::warn!("segment {} has missing or corrupt index files; rebuilding them from the log", self.base);
            self.rebuild_indexes()?;
        }
        Ok(self)
    }

    /// Rewrites both index files from the batches in the log file (LogSegment.recover without
    /// truncation: stops at the first batch that does not fit; fetches never get past it anyway).
    pub(super) fn rebuild_indexes(&mut self) -> io::Result<()> {
        let len = self.log.metadata()?.len();
        (self.size, self.index_len, self.timeindex_len, self.since) = (0, 0, 0, 0);
        (self.max_ts, self.max_ts_off, self.last_ts, self.last_index) = (-1, -1, -1, (self.base, 0));
        self.index.set_len(0)?;
        self.timeindex.set_len(0)?;
        let mut h = [0u8; HEADER];
        let mut pos = 0;
        while pos + HEADER as u64 <= len {
            self.log.read_exact_at(&mut h, pos)?;
            let hd = Header::read(&h);
            if hd.len < HEADER || pos + hd.len as u64 > len {
                break;
            }
            self.track(&hd, i64_at(&h, 0), pos)?;
            pos += hd.len as u64;
        }
        self.size = pos;
        self.seal()
    }

    /// Prepares to re-scan from `pos`: keeps index entries for data before it (made durable by
    /// the checkpoint that names `pos`), drops the rest. `next` is the offset at `pos`.
    pub(super) fn resume_at(&mut self, pos: u64, next: i64) -> io::Result<()> {
        let mut idx = vec![0u8; self.index_len as usize];
        self.index.read_exact_at(&mut idx, 0)?;
        let keep = idx.chunks(8).take_while(|e| (u32_at(e, 4) as u64) < pos).count();
        self.index_len = keep as u64 * 8;
        self.last_index = idx
            .chunks(8)
            .nth(keep.wrapping_sub(1))
            .map_or((self.base, 0), |e| (self.base + u32_at(e, 0) as i64, u32_at(e, 4) as u64));
        let mut tidx = vec![0u8; self.timeindex_len as usize];
        self.timeindex.read_exact_at(&mut tidx, 0)?;
        let keep = tidx.chunks(12).take_while(|e| self.base + (u32_at(e, 8) as i64) < next).count();
        self.timeindex_len = keep as u64 * 12;
        self.last_ts = tidx.chunks(12).nth(keep.wrapping_sub(1)).map_or(-1, |e| i64_at(e, 0));
        self.index.set_len(self.index_len)?;
        self.timeindex.set_len(self.timeindex_len)?;
        self.since = pos - self.last_index.1;
        self.size = pos;
        self.first_ts = self.batch_at(0)?.map_or(-1, |b| b.max_ts);
        Ok(())
    }

    /// Record a batch appended at `pos`: segment stats and sparse index entries (Kafka's LogSegment.append).
    pub(super) fn track(&mut self, h: &Header, base: i64, pos: u64) -> io::Result<()> {
        if pos == 0 {
            self.first_ts = h.max_ts;
        }
        if h.max_ts > self.max_ts {
            (self.max_ts, self.max_ts_off) = (h.max_ts, base);
        }
        // Positions past 4 GiB only occur in a pre-segments log file; those batches just go unindexed.
        if self.since > INDEX_INTERVAL && pos <= u32::MAX as u64 {
            let mut e = [0u8; 8];
            e[..4].copy_from_slice(&((base - self.base) as u32).to_be_bytes());
            e[4..].copy_from_slice(&(pos as u32).to_be_bytes());
            self.index.write_all_at(&e, self.index_len)?;
            self.index_len += 8;
            self.last_index = (base, pos);
            if self.max_ts > self.last_ts {
                self.time_entry()?;
            }
            self.since = 0;
        }
        self.since += h.len as u64;
        self.size = pos + h.len as u64;
        Ok(())
    }

    pub(super) fn time_entry(&mut self) -> io::Result<()> {
        let mut e = [0u8; 12];
        e[..8].copy_from_slice(&self.max_ts.to_be_bytes());
        e[8..].copy_from_slice(&((self.max_ts_off - self.base) as u32).to_be_bytes());
        self.timeindex.write_all_at(&e, self.timeindex_len)?;
        self.timeindex_len += 12;
        self.last_ts = self.max_ts;
        Ok(())
    }

    /// No more appends: record the final max timestamp (so a reload finds it) and make it all durable.
    pub(super) fn seal(&mut self) -> io::Result<()> {
        if self.max_ts > self.last_ts {
            self.time_entry()?;
        }
        self.sync()
    }

    pub(super) fn sync(&self) -> io::Result<()> {
        self.log.sync_data()?;
        self.index.sync_data()?;
        self.timeindex.sync_data()
    }

    pub(super) fn batch_at(&self, pos: u64) -> io::Result<Option<BatchInfo>> {
        if pos + HEADER as u64 > self.size {
            return Ok(None);
        }
        let mut b = [0u8; HEADER];
        self.log.read_exact_at(&mut b, pos)?;
        let base = i64_at(&b, 0);
        Ok(Some(BatchInfo {
            base,
            last: base + i32_at(&b, 23) as i64,
            len: 12 + i32_at(&b, 8) as u64,
            max_ts: i64_at(&b, 35),
            records: i32_at(&b, 57),
            attrs: i16_at(&b, 21),
        }))
    }

    /// Position of a batch at or before the one containing `offset`.
    pub(super) fn pos_for(&self, offset: i64) -> io::Result<u64> {
        if offset >= self.last_index.0 {
            return Ok(self.last_index.1); // tail reads skip the search
        }
        let e = floor_entry::<8>(&self.index, self.index_len, offset, |e| self.base + u32_at(e, 0) as i64)?;
        Ok(e.map_or(0, |e| u32_at(&e, 4) as u64))
    }

    /// The batch containing `offset` and its position (Kafka's translateOffset).
    pub(super) fn find(&self, offset: i64) -> io::Result<Option<(u64, BatchInfo)>> {
        let mut pos = self.pos_for(offset)?;
        while let Some(b) = self.batch_at(pos)? {
            if b.last >= offset {
                return Ok(Some((pos, b)));
            }
            pos += b.len;
        }
        Ok(None)
    }

    /// The first record at or after time `ts` and offset `start`, in a batch below `hw`: (its
    /// timestamp, offset). LogSegment.findOffsetByTimestamp and FileRecords.searchForTimestamp: the
    /// first batch whose max timestamp is >= `ts`, then its records in order.
    pub(super) fn offset_for_time(&self, ts: i64, start: i64, hw: i64) -> io::Result<Option<(i64, i64)>> {
        // Entries with a smaller timestamp prove every batch before their offset is older than `ts`.
        let from = floor_entry::<12>(&self.timeindex, self.timeindex_len, ts.saturating_sub(1), |e| i64_at(e, 0))?;
        let from = from.map_or(self.base, |e| self.base + u32_at(&e, 8) as i64);
        let mut pos = self.pos_for(from.max(start))?;
        while let Some(b) = self.batch_at(pos)? {
            if b.base >= hw {
                break;
            }
            if b.max_ts >= ts
                && b.last >= start
                && let Some(found) = self.record_in(pos, &b, |t, o| t >= ts && o >= start)?
            {
                return Ok(Some(found));
            }
            pos += b.len;
        }
        Ok(None)
    }

    /// The first record holding the segment's max timestamp: (timestamp, offset), as
    /// RecordBatch.offsetOfMaxTimestamp. None for an empty segment.
    pub(super) fn max_time_record(&self) -> io::Result<Option<(i64, i64)>> {
        if self.max_ts < 0 {
            return Ok(None);
        }
        let Some((pos, b)) = self.find(self.max_ts_off)? else { return Ok(None) };
        let found = self.record_in(pos, &b, |t, _| t == self.max_ts)?;
        Ok(Some(found.unwrap_or((self.max_ts, b.base))))
    }

    /// The first record of the batch at `pos` that `want(timestamp, offset)` accepts.
    fn record_in(&self, pos: u64, b: &BatchInfo, want: impl Fn(i64, i64) -> bool) -> io::Result<Option<(i64, i64)>> {
        let mut buf = vec![0u8; b.len as usize];
        self.log.read_exact_at(&mut buf, pos)?;
        record_in(&buf, want)
    }
}

/// The first record of the whole batch `buf` that `want(timestamp, offset)` accepts. Records of a
/// LogAppendTime batch all carry its max timestamp (DefaultRecordBatch.iterator).
pub(super) fn record_in(buf: &[u8], want: impl Fn(i64, i64) -> bool) -> io::Result<Option<(i64, i64)>> {
    let opened;
    let buf = match i16_at(buf, 21) & crate::ext::SEALED {
        0 => buf,
        _ => {
            opened = crate::ext::open_all(buf.to_vec())?;
            &opened[..]
        }
    };
    let (_, recs) = compact::decode(buf)?;
    let append_time = i16_at(buf, 21) & validate::LOG_APPEND_TIME != 0;
    let (base, first_ts, max_ts) = (i64_at(buf, 0), i64_at(buf, 27), i64_at(buf, 35));
    Ok(recs
        .iter()
        .map(|r| (if append_time { max_ts } else { first_ts + r.ts_delta }, base + r.offset_delta as i64))
        .find(|&(t, o)| want(t, o)))
}

/// Deletes a segment's files: the log first (a crash after it leaves only orphans that `open`
/// removes), then its indexes and producer snapshot (tiered topics only, so it may be missing).
pub(super) fn remove_segment(dir: &Path, base: i64) -> io::Result<()> {
    for ext in ["log", "index", "timeindex"] {
        fs::remove_file(seg_path(dir, base, ext))?;
    }
    match fs::remove_file(seg_path(dir, base, "snapshot")) {
        Err(e) if e.kind() != io::ErrorKind::NotFound => Err(e),
        _ => Ok(()),
    }
}
