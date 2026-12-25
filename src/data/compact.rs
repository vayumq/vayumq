// SPDX-License-Identifier: AGPL-3.0-only
// Copyright (c) 2026 Cubiconix Technologies Private Limited

//! Log compaction: `cleanup.policy=compact` (and `compact,delete`) keeps the latest record of each
//! key. Offsets never change; cleaned batches keep their base and last offset, so fetches see gaps.
//!
//! Sources (reference/kafka/storage/src/main/java/org/apache/kafka/storage/internals/log):
//!   - `LogCleanerManager.java` `grabFilthiestCompactedLog`, `cleanableOffsets` (first dirty offset,
//!     first uncleanable offset: active segment, high watermark, min.compaction.lag.ms),
//!     `maxCompactionDelay` (max.compaction.lag.ms), `calculateCleanableBytes`; `LogToClean.java`
//!     (dirty ratio); the cleaner checkpoint (`cleaner-offset-checkpoint`, `doneCleaning`)
//!   - `Cleaner.java` `doClean`, `buildOffsetMap`/`buildOffsetMapForSegment`, `groupSegmentsBySize`,
//!     `cleanSegments`, `cleanInto` (batch retention for idempotent producers), `shouldRetainRecord`;
//!     `CleanedTransactionMetadata` (aborted transactional data is dropped and never maps a key;
//!     control batches never map a key)
//!   - `SkimpyOffsetMap.java` (fixed-memory key hash -> offset map), `CleanerConfig.java` (defaults)
//!   - `clients/.../record/internal/MemoryRecords.java` `filterTo`, `buildRetainedRecordsInto`
//!     (KIP-534 delete horizon in the batch, last offset preserved), `DefaultRecordBatch.writeEmptyHeader`
//!   - `LocalLog.replaceSegments` + `LogLoader.load`/`removeTempFilesAndCollectSwapFiles`
//!     (.cleaned -> .swap -> final rename protocol and its crash recovery)
//!
//! Tansu cleans by deleting SQL rows (`nisshi-storage-sql/src/lite.rs` `policy_compact_*`), which
//! has no segment files to swap; Iggy has no compaction. Neither was a model here.

use std::collections::HashSet;
use std::hash::{DefaultHasher, Hasher};
use std::io::Write;

use super::*;

/// LogCleaner's loop pause when nothing was cleaned (log.cleaner.backoff.ms).
const BACKOFF: Duration = Duration::from_secs(15);
/// Offset map memory per cleaning (log.cleaner.dedupe.buffer.size, 128 MiB, one cleaner thread) and
/// its load factor (log.cleaner.io.buffer.load.factor). 24 bytes per key (128-bit hash + offset),
/// as SkimpyOffsetMap. A dirty section with more distinct keys is cleaned over several passes.
// Limit: fixed 128 MiB cap, allocated per cleaning and sized to the dirty bytes; make it a broker setting if needed
const DEDUPE_BUFFER: usize = 128 << 20;
const LOAD_FACTOR: f64 = 0.9;
pub(super) const CLEANER_CHECKPOINT: &str = "cleaner-checkpoint";
/// DefaultRecordBatch.DELETE_HORIZON_FLAG_MASK: baseTimestamp holds the delete horizon (KIP-534).
const DELETE_HORIZON: i16 = 0x40;

/// Background cleaner (LogCleaner.CleanerThread), until the store is dropped.
// Limit: one pass over every compacted partition per backoff, not filthiest-first; rank by dirty ratio if many compacted topics compete
pub(super) async fn cleaner(topics: std::sync::Weak<Topics>) {
    loop {
        tokio::time::sleep(BACKOFF).await;
        let Some(topics) = topics.upgrade() else { return };
        let parts: Vec<_> = topics.read().unwrap().values().flat_map(|t| t.parts.clone()).collect();
        drop(topics);
        let _ = tokio::task::spawn_blocking(move || clean_all(&parts, now_ms())).await;
    }
}

/// One cleaner pass. A partition whose data cannot be read back, or whose cleaning panics, is
/// logged and skipped from then on, and the others are still cleaned (LogCleaner's
/// LogCleaningException: markPartitionUncleanable). Other errors (I/O) are retried next pass.
fn clean_all(parts: &[Arc<Partition>], now: i64) {
    use std::sync::atomic::Ordering::Relaxed;
    for p in parts.iter().filter(|p| !p.uncleanable.load(Relaxed) && !p.moving.load(Relaxed) && !p.log_dir.failed()) {
        let e = match std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| clean(p, now))) {
            Ok(Ok(_)) => continue,
            Ok(Err(e)) if e.kind() != io::ErrorKind::InvalidData => {
                tracing::error!("{}: compaction: {e}", p.dir.display());
                continue;
            }
            Ok(Err(e)) => e.to_string(),
            Err(_) => "panicked".to_string(),
        };
        p.uncleanable.store(true, Relaxed);
        tracing::error!("{}: compaction: {e}; this partition is not compacted again until restart", p.dir.display());
    }
}

/// SkimpyOffsetMap: key hash -> latest offset, linear probing. Starts sized to the dirty bytes
/// and doubles up to the dedupe buffer (compressed batches can hold far more keys than their
/// size suggests). A 128-bit hash (Kafka: MD5) makes two keys colliding practically impossible.
/// Invariant: `len < slots.len()` (`full`), so probing always finds a free slot.
struct OffsetMap {
    slots: Vec<(u64, u64, i64)>,
    len: usize,
}

/// Most slots an offset map grows to: the dedupe buffer at 24 bytes per entry.
const MAX_SLOTS: usize = DEDUPE_BUFFER / 24;

impl OffsetMap {
    fn new(slots: usize) -> OffsetMap {
        OffsetMap { slots: vec![(0, 0, -1); slots.clamp(16, MAX_SLOTS)], len: 0 }
    }
    /// True when no new key may be added (Cleaner: map.size() >= maxDesiredMapSize), after
    /// growing the map if it is still below the dedupe buffer.
    fn full(&mut self) -> bool {
        if self.len < self.full_at() {
            return false;
        }
        if self.slots.len() >= MAX_SLOTS {
            return true;
        }
        let bigger = (self.slots.len() * 2).min(MAX_SLOTS);
        let old = std::mem::replace(&mut self.slots, vec![(0, 0, -1); bigger]);
        for e in old.into_iter().filter(|e| e.0 != 0) {
            let i = self.slot((e.0, e.1));
            self.slots[i] = e;
        }
        false
    }
    fn hash(key: &[u8]) -> (u64, u64) {
        let h = |seed: u8| {
            let mut s = DefaultHasher::new();
            s.write_u8(seed);
            s.write(key);
            s.finish()
        };
        (h(0) | 1, h(1)) // 0 marks an empty slot
    }
    fn full_at(&self) -> usize {
        (self.slots.len() as f64 * LOAD_FACTOR) as usize
    }
    fn slot(&self, h: (u64, u64)) -> usize {
        let n = self.slots.len();
        let mut i = (h.0 % n as u64) as usize;
        while self.slots[i].0 != 0 && (self.slots[i].0, self.slots[i].1) != h {
            i = (i + 1) % n;
        }
        i
    }
    fn put(&mut self, key: &[u8], offset: i64) {
        let h = OffsetMap::hash(key);
        let i = self.slot(h);
        if self.slots[i].0 == 0 {
            self.len += 1;
        }
        self.slots[i] = (h.0, h.1, offset);
    }
    fn get(&self, key: &[u8]) -> i64 {
        let s = self.slots[self.slot(OffsetMap::hash(key))];
        if s.0 == 0 { -1 } else { s.2 }
    }
}

/// One record of a decoded batch; ranges index the decompressed payload.
pub(super) struct Rec {
    pub(super) ts_delta: i64,
    pub(super) offset_delta: i32,
    key: Option<(usize, usize)>,
    has_value: bool,
    /// From the key length to the end of the record (key, value, headers), copied as is.
    rest: (usize, usize),
}

/// The batch's records, decompressed (DefaultRecordBatch.streamingIterator, DefaultRecord.readFrom).
// Limit: decompresses a whole batch into memory (Kafka does too, into its record list); stream if huge batches matter
pub(super) fn decode(b: &[u8]) -> io::Result<(Vec<u8>, Vec<Rec>)> {
    let bad = |_| io::Error::new(io::ErrorKind::InvalidData, "bad record in stored batch");
    let data = decompress(b)?;
    let mut recs = vec![];
    let mut r: &[u8] = &data;
    let at = |r: &[u8]| data.len() - r.len();
    for _ in 0..i32_at(b, 57).max(0) {
        let len = validate::varint(&mut r).map_err(bad)?.max(0) as usize;
        let end = at(r) + len;
        if end > data.len() {
            return Err(bad(0));
        }
        let mut f = &data[at(r)..end];
        if !validate::record_fits(f) {
            return Err(bad(0));
        }
        f = &f[1..]; // attributes
        let ts_delta = validate::varlong(&mut f).map_err(bad)?;
        let offset_delta = validate::varint(&mut f).map_err(bad)?;
        let rest = end - f.len();
        let klen = validate::varint(&mut f).map_err(bad)?;
        let kstart = end - f.len();
        let key = (klen >= 0).then(|| (kstart, kstart + klen as usize));
        f = f.get(klen.max(0) as usize..).ok_or_else(|| bad(0))?;
        let has_value = validate::varint(&mut f).map_err(bad)? >= 0;
        recs.push(Rec { ts_delta, offset_delta, key, has_value, rest: (rest, end) });
        r = &data[end..];
    }
    Ok((data, recs))
}

/// The batch's records section, decompressed.
fn decompress(b: &[u8]) -> io::Result<Vec<u8>> {
    let src = b.get(HEADER..).ok_or_else(|| io::Error::new(io::ErrorKind::InvalidData, "short batch"))?;
    let mut data = vec![];
    match i16_at(b, 21) & 7 {
        0 => data.extend_from_slice(src),
        1 => _ = flate2::read::MultiGzDecoder::new(src).read_to_end(&mut data)?,
        2 => _ = validate::Snappy::new(src).read_to_end(&mut data)?,
        3 => _ = lz4_flex::frame::FrameDecoder::new(src).read_to_end(&mut data)?,
        _ => _ = zstd::stream::read::Decoder::new(src)?.read_to_end(&mut data)?,
    }
    Ok(data)
}

/// The batch with its records section in `codec` at `level` (None: the codec's default), as
/// LogValidator.buildRecordsAndAssignOffsets rebuilds it: records, timestamps, flags and producer
/// fields stay; length, codec bits and CRC are rewritten.
pub(crate) fn recompress(b: &[u8], codec: i16, level: Option<i32>) -> io::Result<Vec<u8>> {
    let mut out = b[..HEADER].to_vec();
    out.extend(compress_at(codec, &decompress(b)?, level)?);
    let len = (out.len() - 12) as i32;
    out[8..12].copy_from_slice(&len.to_be_bytes());
    out[21..23].copy_from_slice(&(i16_at(b, 21) & !7 | codec).to_be_bytes());
    recrc(&mut out);
    Ok(out)
}

/// Compress `data` as Kafka's producer does for codec 1-4 (snappy in snappy-java's framing).
pub(crate) fn compress(codec: i16, data: &[u8]) -> io::Result<Vec<u8>> {
    compress_at(codec, data, None)
}

/// `compress` at a gzip (1-9) or zstd level; None or another codec: the default level.
fn compress_at(codec: i16, data: &[u8], level: Option<i32>) -> io::Result<Vec<u8>> {
    Ok(match codec {
        0 => data.to_vec(),
        1 => {
            let level = level.map_or(flate2::Compression::default(), |l| flate2::Compression::new(l as u32));
            let mut e = flate2::write::GzEncoder::new(vec![], level);
            e.write_all(data)?;
            e.finish()?
        }
        2 => {
            let mut out = b"\x82SNAPPY\0\0\0\0\x01\0\0\0\x01".to_vec();
            for chunk in data.chunks(32 * 1024) {
                let c = snap::raw::Encoder::new().compress_vec(chunk).map_err(io::Error::other)?;
                out.extend((c.len() as u32).to_be_bytes());
                out.extend(c);
            }
            out
        }
        3 => {
            let mut e = lz4_flex::frame::FrameEncoder::new(vec![]);
            e.write_all(data)?;
            e.finish().map_err(io::Error::other)?
        }
        _ => zstd::encode_all(data, level.unwrap_or(3))?,
    })
}

fn zigzag(out: &mut Vec<u8>, v: i64) {
    let mut u = ((v << 1) ^ (v >> 63)) as u64;
    while u >= 0x80 {
        out.push(u as u8 | 0x80);
        u >>= 7;
    }
    out.push(u as u8);
}

fn recrc(b: &mut [u8]) {
    let crc = crc32c::crc32c(&b[21..]);
    b[17..21].copy_from_slice(&crc.to_be_bytes());
}

/// What one cleaning pass needs to decide each record's fate.
struct Pass<'a> {
    map: &'a OffsetMap,
    /// Records above this were not mapped and are kept (Cleaner.shouldRetainRecord pastLatestOffset).
    latest: i64,
    /// Base offsets of each producer's last batch: kept even if emptied, so producer state can be
    /// rebuilt from the log (cleanInto, lastRecordsOfActiveProducers).
    last_batches: &'a HashSet<i64>,
    /// Aborted transactions of the partition: their data goes.
    aborted: &'a [Aborted],
    hw: i64,
    now: i64,
    delete_retention_ms: i64,
}

/// A batch of a transaction that was aborted (CleanedTransactionMetadata.onBatchRead).
fn aborted(h: &Header, base: i64, aborted: &[Aborted]) -> bool {
    h.transactional() && !h.control() && aborted.iter().any(|a| a.pid == h.pid && a.first <= base && base <= a.last)
}

/// MemoryRecords.filterTo for one batch: the bytes to write instead (None: drop it).
// Limit: transaction markers are kept forever (Kafka drops them after delete.retention.ms once
// their transaction's data is gone); drop them when a compacted topic's marker count matters
fn filter(b: &[u8], pass: &Pass) -> io::Result<Option<Vec<u8>>> {
    let h = Header::read(b);
    let (base, attrs, base_ts) = (i64_at(b, 0), i16_at(b, 21), i64_at(b, 27));
    if h.control() {
        return Ok(Some(b.to_vec()));
    }
    let dropped = aborted(&h, base, pass.aborted);
    let horizon = attrs & DELETE_HORIZON != 0;
    // Tombstones stay until the batch's delete horizon has passed.
    let retain_deletes = !horizon || pass.now < base_ts;
    let (data, recs) = decode(b)?;
    let kept: Vec<&Rec> = recs
        .iter()
        .filter(|r| {
            let off = base + r.offset_delta as i64;
            !dropped
                && (off > pass.latest
                    || r.key.is_some_and(|(s, e)| off >= pass.map.get(&data[s..e]) && (r.has_value || retain_deletes)))
        })
        .collect();
    let tombstones = kept.iter().any(|r| !r.has_value);
    if kept.len() == recs.len() && (horizon || !tombstones) {
        return Ok(Some(b.to_vec())); // writeOriginalBatch
    }
    let mut out = b[..HEADER].to_vec();
    if kept.is_empty() {
        let keep = h.pid >= 0 && pass.last_batches.contains(&base) || base + h.last_delta as i64 + 1 == pass.hw;
        if !keep {
            return Ok(None);
        }
        // DefaultRecordBatch.writeEmptyHeader: no records, no codec, offsets and producer fields kept.
        out[8..12].copy_from_slice(&((HEADER - 12) as i32).to_be_bytes());
        out[21..23].copy_from_slice(&(attrs & validate::LOG_APPEND_TIME).to_be_bytes());
        out[27..35].copy_from_slice(&(-1i64).to_be_bytes());
        out[57..61].copy_from_slice(&0i32.to_be_bytes());
        recrc(&mut out);
        return Ok(Some(out));
    }
    // buildRetainedRecordsInto: same codec, base and last offset (overrideLastOffset keeps the
    // producer's last sequence), new delete horizon when tombstones are first seen.
    let new_base = if tombstones && !horizon { pass.now.saturating_add(pass.delete_retention_ms) } else { base_ts };
    let lat = attrs & validate::LOG_APPEND_TIME != 0;
    let mut recs_out = vec![];
    let mut max_ts = -1;
    for r in &kept {
        let ts = base_ts.wrapping_add(r.ts_delta);
        max_ts = max_ts.max(ts);
        let mut body = vec![0u8];
        zigzag(&mut body, ts.wrapping_sub(new_base));
        zigzag(&mut body, r.offset_delta as i64);
        body.extend_from_slice(&data[r.rest.0..r.rest.1]);
        zigzag(&mut recs_out, body.len() as i64);
        recs_out.extend(body);
    }
    let payload = compress(attrs & 7, &recs_out)?;
    out.extend(payload);
    let len = (out.len() - 12) as i32;
    out[8..12].copy_from_slice(&len.to_be_bytes());
    let attrs = if tombstones || horizon { attrs | DELETE_HORIZON } else { attrs };
    out[21..23].copy_from_slice(&attrs.to_be_bytes());
    out[27..35].copy_from_slice(&new_base.to_be_bytes());
    if !lat {
        out[35..43].copy_from_slice(&max_ts.to_be_bytes());
    }
    out[57..61].copy_from_slice(&(kept.len() as i32).to_be_bytes());
    recrc(&mut out);
    Ok(Some(out))
}

/// Calls `f(pos, batch)` for each whole batch of `s` from `pos` on.
fn each_batch(s: &Segment, mut pos: u64, mut f: impl FnMut(u64, &[u8]) -> io::Result<bool>) -> io::Result<()> {
    let mut rd = BufReader::with_capacity(1 << 20, &*s.log);
    rd.seek(SeekFrom::Start(pos))?;
    let mut buf = vec![0u8; 12];
    while pos + HEADER as u64 <= s.size {
        rd.read_exact(&mut buf[..12])?;
        let len = 12 + i32_at(&buf, 8).max(0) as usize;
        if len < HEADER || pos + len as u64 > s.size {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                format!("bad batch at {pos} in segment {}", s.base),
            ));
        }
        buf.resize(len, 0);
        rd.read_exact(&mut buf[12..])?;
        if !f(pos, &buf)? {
            break;
        }
        pos += len as u64;
    }
    Ok(())
}

pub(super) fn read_offset(dir: &Path) -> Option<i64> {
    fs::read_to_string(dir.join(CLEANER_CHECKPOINT)).ok()?.trim().parse().ok()
}

/// One cleaning pass over the partition if it is dirty enough (Cleaner.doClean). Returns whether it cleaned.
fn clean(p: &Partition, now: i64) -> io::Result<bool> {
    // Never past the segment the recovery checkpoint names: it may be resumed mid-file after a crash.
    let ckpt_base = p.ckpt.lock().unwrap().2;
    let (cfg, segs, hw, last_batches, aborted_txns) = {
        let log = p.log.lock().unwrap();
        if log.deleted || !log.cfg.compact {
            return Ok(false);
        }
        let last: HashSet<i64> = log.producers.values().filter_map(|p| p.recent.back().map(|r| r.2)).collect();
        // Wholly below the last stable offset (so below the high watermark), the checkpointed
        // segment and the active one (cleanableOffsets: firstUncleanableDirtyOffset).
        let limit = log.lso().min(ckpt_base);
        let n = (0..log.segs.len() - 1).take_while(|&i| log.segs[i + 1].base <= limit).count();
        // Segments and their end offsets.
        let segs: Vec<(Segment, i64)> = (0..n).map(|i| (log.segs[i].clone(), log.segs[i + 1].base)).collect();
        (log.cfg.clone(), segs, log.hw, last, log.aborted.clone())
    };
    let Some(start) = segs.first().map(|s| s.0.base) else { return Ok(false) };
    let first_dirty = read_offset(&p.dir).filter(|o| (start..=hw).contains(o)).unwrap_or(start);
    let d = segs.iter().position(|s| s.1 > first_dirty).unwrap_or(segs.len());
    let mut k = segs.len();
    if cfg.min_compaction_lag_ms > 0 {
        k = d + segs[d..].iter().take_while(|s| s.0.max_ts <= now - cfg.min_compaction_lag_ms).count();
    }
    let (clean_bytes, dirty_bytes) =
        (segs[..d].iter().map(|s| s.0.size).sum::<u64>(), segs[d..k].iter().map(|s| s.0.size).sum::<u64>());
    if dirty_bytes == 0 {
        return Ok(false);
    }
    let ratio = dirty_bytes as f64 / (clean_bytes + dirty_bytes) as f64;
    // maxCompactionDelay: a dirty segment whose first batch is older than max.compaction.lag.ms.
    let overdue = cfg.max_compaction_lag_ms < i64::MAX
        && segs[d..k].iter().any(|s| {
            s.0.batch_at(0).ok().flatten().is_some_and(|b| b.max_ts > 0 && b.max_ts < now - cfg.max_compaction_lag_ms)
        });
    if !overdue && ratio <= cfg.min_cleanable_ratio {
        return Ok(false);
    }

    // buildOffsetMap over the dirty segments, stopping before a batch that would overfill it.
    let mut map = OffsetMap::new(1024 + dirty_bytes as usize / 16);
    let mut end = first_dirty;
    'segs: for (s, seg_end) in &segs[d..k] {
        let mut full = false;
        each_batch(s, s.pos_for(first_dirty)?, |_, b| {
            let (base, last) = (i64_at(b, 0), i64_at(b, 0) + i32_at(b, 23) as i64);
            if last < first_dirty {
                return Ok(true);
            }
            // Control batches and aborted data never supersede anything (buildOffsetMapForSegment).
            let h = Header::read(b);
            if h.control() || aborted(&h, base, &aborted_txns) {
                end = last + 1;
                return Ok(true);
            }
            let (data, recs) = decode(b)?;
            let keyed =
                recs.iter().filter_map(|r| Some((r.key?, base + r.offset_delta as i64))).filter(|k| k.1 >= first_dirty);
            for ((s, e), off) in keyed {
                // Cleaner.buildOffsetMapForSegment: stop at the first record that doesn't fit;
                // records from it on stay dirty (Pass.latest) for the next cleaning.
                if map.full() {
                    full = true;
                    return Ok(false);
                }
                map.put(&data[s..e], off);
                end = off + 1;
            }
            end = last + 1;
            Ok(true)
        })?;
        if full {
            break 'segs;
        }
        end = *seg_end; // past any offset gap at the segment's end
    }
    if end <= first_dirty {
        return Ok(false);
    }
    tracing::info!(
        "{}: cleaning offsets {start}..{end} (dirty from {first_dirty}, ratio {ratio:.2}, {} keys)",
        p.dir.display(),
        map.len
    );

    // groupSegmentsBySize over every segment that has offsets below `end` (clean ones too: newer
    // keys can supersede their records).
    let mut groups: Vec<Vec<Segment>> = vec![];
    for (s, seg_end) in segs.iter().filter(|s| s.0.base < end) {
        match groups.last_mut() {
            Some(g)
                if g.iter().map(|x| x.size).sum::<u64>() + s.size <= cfg.segment_bytes
                    && (s.size == 0 || seg_end - 1 - g[0].base <= i32::MAX as i64) =>
            {
                g.push(s.clone())
            }
            _ => groups.push(vec![s.clone()]),
        }
    }
    let pass = Pass {
        map: &map,
        latest: end - 1,
        last_batches: &last_batches,
        aborted: &aborted_txns,
        hw,
        now,
        delete_retention_ms: cfg.delete_retention_ms,
    };
    let (before, mut after) = (groups.iter().flatten().map(|s| s.size).sum::<u64>(), 0);
    for g in &groups {
        let out = clean_into(p, g, &pass)?;
        after += out.size;
        // Stop at the first group that can't be swapped in: a later group could otherwise drop a
        // tombstone whose older values are still in it.
        if !swap(p, g, out)? {
            tracing::info!("{}: segments changed during cleaning; will retry", p.dir.display());
            return Ok(false);
        }
    }
    let mut log = p.log.lock().unwrap();
    if !log.deleted {
        write_atomic(&p.dir, CLEANER_CHECKPOINT, end.to_string().as_bytes())?;
        // Every segment below `end` was cleaned, so a transaction aborted before it has no data
        // left (Kafka's cleaner rewrites the transaction index the same way).
        log.aborted.retain(|a| a.last >= end);
    }
    tracing::info!(
        "{}: cleaned {} segments into {}: {before} -> {after} bytes",
        p.dir.display(),
        groups.iter().map(Vec::len).sum::<usize>(),
        groups.len()
    );
    Ok(true)
}

/// Cleaner.cleanSegments: writes the group's retained batches into `<base>.*.cleaned`, sealed and fsynced.
// Limit: one output segment per group (Kafka starts another on size overflow); cleaned output is never bigger than segment.bytes plus recompression slack
fn clean_into(p: &Partition, group: &[Segment], pass: &Pass) -> io::Result<Segment> {
    let base = group[0].base;
    let out = Segment::open_with(&p.dir, base, ".cleaned")?;
    for f in [&out.log, &out.index, &out.timeindex] {
        f.set_len(0)?;
    }
    let mut out = Segment { size: 0, index_len: 0, timeindex_len: 0, ..out };
    let result = (|| {
        for s in group {
            each_batch(s, 0, |_, b| {
                if let Some(nb) = filter(b, pass)? {
                    let pos = out.size;
                    out.log.write_all_at(&nb, pos)?;
                    out.track(&Header::read(&nb), i64_at(&nb, 0), pos)?;
                }
                Ok(true)
            })?;
        }
        out.seal()
    })();
    if let Err(e) = result {
        remove_temp(&p.dir, base, ".cleaned");
        return Err(e);
    }
    Ok(out)
}

fn remove_temp(dir: &Path, base: i64, suffix: &str) {
    for ext in ["log", "index", "timeindex"] {
        let _ = fs::remove_file(seg_path(dir, base, &format!("{ext}{suffix}")));
    }
}

fn rename(dir: &Path, base: i64, from: &str, to: &str, exts: &[&str]) -> io::Result<()> {
    for ext in exts {
        fs::rename(seg_path(dir, base, &format!("{ext}{from}")), seg_path(dir, base, &format!("{ext}{to}")))?;
    }
    Ok(())
}

/// LocalLog.replaceSegments: swaps the cleaned segment in for `group`, crash-safely. Returns false
/// (and discards the cleaned files) if the group changed meanwhile (retention, topic deletion).
///   1. `.cleaned` files are complete and fsynced (clean_into)
///   2. rename them to `.swap`, the log file last; fsync the dir. A durable `<base>.log.swap` is
///      the commit point: from here `recover` finishes the swap, before it rolls it back.
///   3. delete the group's other segments, 4. rename `.swap` to the final names over the first one.
fn swap(p: &Partition, group: &[Segment], out: Segment) -> io::Result<bool> {
    let dir = &p.dir;
    let base = group[0].base;
    let mut log = p.log.lock().unwrap();
    let i = log.segs.iter().position(|s| s.base == base);
    let unchanged = i.is_some_and(|i| {
        i + group.len() < log.segs.len() // never the active segment
            && group.iter().zip(&log.segs[i..]).all(|(a, b)| a.base == b.base && a.size == b.size)
    });
    if log.deleted || !unchanged || p.moving.load(std::sync::atomic::Ordering::Relaxed) {
        remove_temp(dir, base, ".cleaned");
        return Ok(false);
    }
    let i = i.expect("invariant: `unchanged` implies the group's first segment was found");
    if let Err(e) =
        rename(dir, base, ".cleaned", ".swap", &["index", "timeindex", "log"]).and_then(|_| File::open(dir)?.sync_all())
    {
        // Before the commit point is durable a crash rolls back, so give up the same way.
        remove_temp(dir, base, ".cleaned");
        remove_temp(dir, base, ".swap");
        return Err(e);
    }
    #[cfg(test)]
    if tests::crash_at(1) {
        return Ok(false);
    }
    // Past the commit point the first failure stops here and leaves the swap for recovery on
    // restart: the process exits (first data dir) or the dir goes offline (`io_failed`).
    let finish = || -> io::Result<bool> {
        for s in &group[1..] {
            for ext in ["log", "index", "timeindex"] {
                fs::remove_file(seg_path(dir, s.base, ext))?;
            }
            #[cfg(test)]
            if tests::crash_at(2) {
                return Ok(false);
            }
        }
        rename(dir, base, ".swap", "", &["index", "timeindex"])?;
        #[cfg(test)]
        if tests::crash_at(3) {
            return Ok(false);
        }
        rename(dir, base, ".swap", "", &["log"])?;
        File::open(dir)?.sync_all()?;
        Ok(true)
    };
    match finish() {
        Ok(true) => {}
        Ok(false) => return Ok(false),
        Err(e) => {
            p.io_failed(&mut log, "compaction swap", &e);
            return Err(e);
        }
    }
    log.segs.splice(i..i + group.len(), [out]);
    Ok(true)
}

/// LogLoader.load for compaction leftovers, run before a partition's segments are loaded: deletes
/// `.cleaned` files (an unfinished cleaning), completes each committed swap (`<base>.log.swap`):
/// deletes the segments it replaces, renames it in and rebuilds its indexes; then deletes other
/// `.swap` files (index files of a swap that never committed).
pub(super) fn recover(dir: &Path) -> io::Result<()> {
    let names = || -> io::Result<Vec<String>> {
        fs::read_dir(dir)?.map(|e| Ok(e?.file_name().to_string_lossy().into_owned())).collect()
    };
    let mut changed = false;
    let mut swaps = vec![];
    for n in names()? {
        if n.ends_with(".cleaned") {
            fs::remove_file(dir.join(&n))?;
            changed = true;
        } else if let Some(b) = n.strip_suffix(".log.swap").and_then(|b| b.parse::<i64>().ok()) {
            swaps.push(b);
        }
    }
    for base in swaps {
        let swap = seg_path(dir, base, "log.swap");
        let len = fs::metadata(&swap)?.len();
        let f = File::open(&swap)?;
        // readNextOffset of the swapped-in segment: segments it covers are the ones it replaces.
        let (mut pos, mut next) = (0u64, base);
        let mut h = [0u8; HEADER];
        while pos + HEADER as u64 <= len {
            f.read_exact_at(&mut h, pos)?;
            let l = 12 + i32_at(&h, 8).max(0) as u64;
            if l < HEADER as u64 || pos + l > len {
                break;
            }
            next = i64_at(&h, 0) + i32_at(&h, 23) as i64 + 1;
            pos += l;
        }
        tracing::warn!(
            "{}: completing an interrupted compaction swap of segment {base} (up to offset {next})",
            dir.display()
        );
        for n in names()? {
            let Some((stem, ext)) = n.split_once('.') else { continue };
            let Ok(b) = stem.parse::<i64>() else { continue };
            let seg_file = matches!(ext, "log" | "index" | "timeindex");
            if seg_file && b > base && b < next
                || b == base && matches!(ext, "index" | "timeindex" | "index.swap" | "timeindex.swap")
            {
                fs::remove_file(dir.join(&n))?;
            }
        }
        fs::rename(&swap, seg_path(dir, base, "log"))?;
        // Rebuild the indexes from the (fsynced) log, like LogSegment.recover.
        let mut s = Segment::open(dir, base)?;
        s.rebuild_indexes()?;
        s.log.set_len(s.size)?;
        changed = true;
    }
    for n in names()? {
        if n.ends_with(".swap") {
            fs::remove_file(dir.join(&n))?;
            changed = true;
        }
    }
    if changed {
        File::open(dir)?.sync_all()?;
    }
    Ok(())
}

#[cfg(test)]
pub(super) mod tests {
    use std::cell::Cell;

    use super::super::validate::tests::{encode, record};
    use super::*;

    thread_local! {
        /// Stop the swap after this step, as a kill -9 would (0: never).
        static CRASH_AT: Cell<u8> = const { Cell::new(0) };
    }
    pub(super) fn crash_at(step: u8) -> bool {
        CRASH_AT.get() == step
    }

    fn tmpdir(name: &str) -> PathBuf {
        let d = std::env::temp_dir().join(format!("vayumq-test-compact-{name}-{}", std::process::id()));
        let _ = fs::remove_dir_all(&d);
        d
    }

    fn cfg(kv: &[(&str, &str)]) -> LogConfig {
        let mut m: BTreeMap<String, String> =
            [("cleanup.policy", "compact"), ("segment.bytes", "1048576"), ("min.cleanable.dirty.ratio", "0.01")]
                .iter()
                .map(|(k, v)| (k.to_string(), v.to_string()))
                .collect();
        m.extend(kv.iter().map(|(k, v)| (k.to_string(), v.to_string())));
        let mut c = LogConfig::new(&m);
        c.segment_bytes = 4000; // below the 1 MiB config minimum, to roll often
        c
    }

    /// One batch of (key, value) records; None value = tombstone.
    fn batch(pid: i64, seq: i32, codec: i16, ts: i64, kvs: &[(&str, Option<&str>)]) -> Vec<u8> {
        let recs: Vec<_> = kvs
            .iter()
            .enumerate()
            .map(|(i, (k, v))| {
                let mut r = record(i as i32, 0, Some(k.as_bytes()), v.unwrap_or("").as_bytes());
                if v.is_none() {
                    // value length -1: the encoded empty value is the zigzag byte 0 before the header count
                    let n = r.len();
                    r[n - 2] = 1;
                }
                r
            })
            .collect();
        encode(codec, pid, if pid >= 0 { 0 } else { -1 }, seq, ts, &recs)
    }

    async fn put(p: &Arc<Partition>, b: &[u8]) -> i64 {
        let (base, target) = p.append(b).unwrap();
        p.clone().make_durable(target).await;
        base
    }

    /// Every record readable from the start: (offset, key, value).
    fn read_all(p: &Partition) -> Vec<(i64, String, Option<String>)> {
        let mut out = vec![];
        let mut off = p.log_start();
        loop {
            let (hw, data) = p.read(off, 1 << 20, true).unwrap();
            if data.is_empty() {
                assert!(off >= hw);
                return out;
            }
            let mut at = 0;
            while at < data.len() {
                let b = &data[at..at + 12 + i32_at(&data, at + 8) as usize];
                assert!(Header::parse(b).is_ok(), "stored batch must have a valid CRC");
                let (d, recs) = decode(b).unwrap();
                let base = i64_at(b, 0);
                for r in &recs {
                    let k = r.key.map(|(s, e)| String::from_utf8(d[s..e].to_vec()).unwrap()).unwrap();
                    let o = base + r.offset_delta as i64;
                    let v = r.has_value.then(|| {
                        let mut f = &d[r.key.unwrap().1..r.rest.1];
                        let n = validate::varint(&mut f).unwrap() as usize;
                        String::from_utf8(f[..n].to_vec()).unwrap()
                    });
                    if o >= off {
                        out.push((o, k, v));
                    }
                }
                off = base + i32_at(b, 23) as i64 + 1;
                at += b.len();
            }
        }
    }

    /// 600 updates over 20 keys in 3-record batches across codecs, key k3 deleted at the end.
    async fn fill(p: &Arc<Partition>, now: i64) -> std::collections::BTreeMap<String, (i64, Option<String>)> {
        let mut want = std::collections::BTreeMap::new();
        for i in 0..200 {
            let kvs: Vec<(String, Option<String>)> =
                (0..3).map(|j| (format!("k{}", (i * 3 + j) % 20), Some(format!("v{i}-{j}")))).collect();
            let refs: Vec<(&str, Option<&str>)> = kvs.iter().map(|(k, v)| (k.as_str(), v.as_deref())).collect();
            let base = put(p, &batch(-1, -1, (i % 5) as i16, now, &refs)).await;
            for (j, (k, v)) in kvs.into_iter().enumerate() {
                want.insert(k, (base + j as i64, v));
            }
        }
        let base = put(p, &batch(-1, -1, 0, now, &[("k3", None)])).await;
        want.insert("k3".into(), (base, None));
        want
    }

    fn latest(p: &Partition) -> std::collections::BTreeMap<String, (i64, Option<String>)> {
        read_all(p).into_iter().map(|(o, k, v)| (k, (o, v))).collect()
    }

    /// Rolls so everything written so far is in sealed segments, and checkpoints there.
    async fn seal_all(p: &Arc<Partition>, now: i64) {
        put(p, &batch(-1, -1, 0, now, &[("roll", Some("x"))])).await;
        let mut log = p.log.lock().unwrap();
        p.roll(&mut log).unwrap();
    }

    /// DefaultRecord.readFrom (what LogCleaner reads with): the fields must fill exactly the
    /// record's length. Produce reads compressed records as a stream and ignores the length
    /// (readPartiallyFrom), so a stored batch can hold a wrong one; decode panicked on length 0.
    #[test]
    fn decode_refuses_records_whose_length_does_not_match() {
        for (len, codec) in [(0, 1), (2, 1), (40, 1), (0, 0)] {
            let mut rec = record(0, 0, Some(b"k"), b"v");
            rec[0] = len; // record length varint (zigzag), fields unchanged
            let b = encode(codec, -1, -1, -1, now_ms(), &[rec, record(1, 0, Some(b"k"), b"w")]);
            let r = std::panic::catch_unwind(|| decode(&b).map(|_| ()));
            assert_eq!(
                r.ok().and_then(|r| r.err()).map(|e| e.kind()),
                Some(io::ErrorKind::InvalidData),
                "length {len}"
            );
        }
        assert!(decode(&[0; 20]).is_err(), "shorter than a batch header");
    }

    /// LogCleaner: a partition that fails to clean is marked uncleanable and the pass goes on to
    /// the next. Before, the decode panic ended the whole pass, every 15 s, at the same partition.
    #[tokio::test]
    async fn bad_partition_does_not_stop_the_others() {
        let now = now_ms();
        let (d1, d2) = (tmpdir("uncleanable-bad"), tmpdir("uncleanable-good"));
        let bad = Arc::new(Partition::open(&d1, cfg(&[])).unwrap());
        let good = Arc::new(Partition::open(&d2, cfg(&[])).unwrap());
        let mut rec = record(0, 0, Some(b"k"), b"v");
        rec[0] = 0; // record length 0: produce accepts it in a compressed batch
        put(&bad, &encode(1, -1, -1, -1, now, &[rec])).await;
        for p in [&bad, &good] {
            for v in ["1", "2", "3"] {
                put(p, &batch(-1, -1, 0, now, &[("a", Some(v))])).await;
            }
            seal_all(p, now).await;
        }
        let records = |p: &Partition| read_all(p).len();
        let before = records(&good);
        clean_all(&[bad.clone(), good.clone()], now);
        assert!(bad.uncleanable.load(std::sync::atomic::Ordering::Relaxed));
        assert!(records(&good) < before, "the good partition was cleaned");
        clean_all(std::slice::from_ref(&bad), now); // skipped, no error again
        fs::remove_dir_all(&d1).unwrap();
        fs::remove_dir_all(&d2).unwrap();
    }

    /// CleanerTest.testAbortMarkerRemoval / testCommittedTransactionSpanningSegments-style: an
    /// aborted transaction's records go (and never shadow a committed value of the same key),
    /// committed ones are compacted like any other, markers stay.
    #[tokio::test]
    async fn aborted_transactions_are_cleaned() {
        let dir = tmpdir("aborted");
        let now = now_ms();
        let p = Arc::new(Partition::open(&dir, cfg(&[])).unwrap());
        let txn = |pid: i64, kvs: &[(&str, Option<&str>)]| {
            let mut b = batch(pid, 0, 0, now, kvs);
            b[22] |= 0x10;
            let crc = crc32c::crc32c(&b[21..]);
            b[17..21].copy_from_slice(&crc.to_be_bytes());
            b
        };
        let put_txn = |pid: i64, b: Vec<u8>| {
            let p = p.clone();
            async move {
                let guard = p.log.lock().unwrap().start_verification(pid, 0, now).unwrap();
                let (_, target, _) = p.append_as_leader(&b, false, guard).unwrap();
                p.clone().make_durable(target).await;
            }
        };
        let end = |pid: i64, commit: bool| {
            let (target, _) = p.append_marker(pid, 0, 0, commit, false).unwrap();
            p.clone().make_durable(target)
        };
        put(&p, &batch(-1, -1, 0, now, &[("a", Some("1"))])).await;
        put_txn(10, txn(10, &[("a", Some("2")), ("b", Some("2"))])).await;
        end(10, true).await;
        put_txn(9, txn(9, &[("a", Some("aborted")), ("d", Some("aborted"))])).await;
        end(9, false).await;
        put(&p, &batch(-1, -1, 0, now, &[("c", Some("1"))])).await;
        seal_all(&p, now).await;
        let markers_before = read_all(&p).iter().filter(|r| r.1.starts_with('\0')).count();
        assert_eq!(p.log.lock().unwrap().aborted.len(), 1);
        assert!(clean(&p, now).unwrap());
        // D10: the aborted data is gone, so its entry goes too (else it grows for ever on a
        // compact-only topic and is rewritten into every checkpoint).
        assert_eq!(p.log.lock().unwrap().aborted.len(), 0, "aborted list pruned");
        let all = read_all(&p);
        let data: Vec<(String, Option<String>)> =
            all.iter().filter(|r| !r.1.starts_with('\0')).map(|r| (r.1.clone(), r.2.clone())).collect();
        let s = |k: &str, v: &str| (k.to_string(), Some(v.to_string()));
        assert_eq!(data, vec![s("a", "2"), s("b", "2"), s("c", "1"), s("roll", "x")]);
        assert_eq!(all.iter().filter(|r| r.1.starts_with('\0')).count(), markers_before);
        assert_eq!(markers_before, 2);
        fs::remove_dir_all(&dir).unwrap();
    }

    #[tokio::test]
    async fn keeps_latest_per_key_and_offsets() {
        let dir = tmpdir("latest");
        let now = now_ms();
        let p = Arc::new(Partition::open(&dir, cfg(&[])).unwrap());
        let want = fill(&p, now).await;
        seal_all(&p, now).await;
        let before = read_all(&p);
        let (start, end) = (p.offset_for(-2), p.offset_for(-1));
        let size = |p: &Partition| p.log.lock().unwrap().segs.iter().map(|s| s.size).sum::<u64>();
        let (s0, active) = (size(&p), p.log.lock().unwrap().segs.last().unwrap().clone());
        let nsegs = p.log.lock().unwrap().segs.len();
        p.log.lock().unwrap().cfg.segment_bytes = 12_000; // groups of ~3 segments
        assert!(clean(&p, now).unwrap());
        // Offsets and every key's latest value (and the fresh tombstone) are unchanged.
        let after = read_all(&p);
        assert!(after.len() < before.len() / 10, "{} -> {}", before.len(), after.len());
        let mut got = latest(&p);
        got.remove("roll");
        assert_eq!(got, want);
        assert_eq!(after.len(), 21); // 20 keys (k3 a tombstone) + roll
        assert!(after.windows(2).all(|w| w[0].0 < w[1].0));
        assert_eq!((p.offset_for(-2), p.offset_for(-1)), (start, end));
        assert!(size(&p) < s0 / 5);
        assert!(p.log.lock().unwrap().segs.len() < nsegs, "segments grouped");
        // The active segment is untouched.
        let a = p.log.lock().unwrap().segs.last().unwrap().clone();
        assert_eq!((a.base, a.size), (active.base, active.size));
        // Clean again: nothing dirty.
        assert!(!clean(&p, now).unwrap());
        // Reads at every offset, including ones compacted away, land on the next kept record.
        for off in start.1..end.1 {
            let (_, data) = p.read(off, 1, true).unwrap();
            assert!(i64_at(&data, 0) + i32_at(&data, 23) as i64 >= off);
        }
        drop(p);
        // Survives reopen, with and without the recovery checkpoint (full rescan across gaps).
        let (mut after, mut end) = (after, end.1);
        for wipe in [false, true] {
            if wipe {
                fs::remove_file(dir.join(CHECKPOINT)).unwrap();
            }
            let p = Arc::new(Partition::open(&dir, cfg(&[])).unwrap());
            assert_eq!(read_all(&p), after);
            assert_eq!(p.offset_for(-1).1, end);
            assert_eq!(put(&p, &batch(-1, -1, 0, now, &[("k1", Some("new"))])).await, end);
            after.push((end, "k1".into(), Some("new".into())));
            end += 1;
        }
        fs::remove_dir_all(&dir).unwrap();
    }

    #[tokio::test]
    async fn tombstones_go_after_delete_retention() {
        let dir = tmpdir("tomb");
        let now = now_ms();
        let p = Arc::new(Partition::open(&dir, cfg(&[("delete.retention.ms", "1000")])).unwrap());
        fill(&p, now).await;
        seal_all(&p, now).await;
        assert!(clean(&p, now).unwrap());
        assert_eq!(latest(&p)["k3"].1, None); // kept, horizon set to now + 1000
        // New writes make it dirty again; before the horizon the tombstone stays.
        put(&p, &batch(-1, -1, 0, now, &[("k1", Some("again"))])).await;
        seal_all(&p, now).await;
        assert!(clean(&p, now + 999).unwrap());
        assert!(latest(&p).contains_key("k3"));
        put(&p, &batch(-1, -1, 0, now, &[("k2", Some("again"))])).await;
        seal_all(&p, now).await;
        assert!(clean(&p, now + 1000).unwrap());
        let l = latest(&p);
        assert!(!l.contains_key("k3"));
        assert_eq!(l["k1"].1.as_deref(), Some("again"));
        assert_eq!(l.len(), 20); // 19 live keys + roll
        fs::remove_dir_all(&dir).unwrap();
    }

    #[tokio::test]
    async fn dirty_ratio_and_lags() {
        let dir = tmpdir("ratio");
        let now = now_ms();
        let p = Arc::new(Partition::open(&dir, cfg(&[("min.cleanable.dirty.ratio", "0.5")])).unwrap());
        fill(&p, now).await;
        seal_all(&p, now).await;
        // min.compaction.lag.ms: records younger than it are not cleaned.
        p.log.lock().unwrap().cfg.min_compaction_lag_ms = 60_000;
        assert!(!clean(&p, now).unwrap());
        p.log.lock().unwrap().cfg.min_compaction_lag_ms = 0;
        assert!(clean(&p, now).unwrap()); // all dirty: ratio 1
        // A little new data: dirty ratio well below 0.5, so no cleaning...
        put(&p, &batch(-1, -1, 0, now, &[("k1", Some("a"))])).await;
        seal_all(&p, now).await;
        assert!(!clean(&p, now).unwrap());
        // ... unless max.compaction.lag.ms says the dirty data has waited too long.
        p.log.lock().unwrap().cfg.max_compaction_lag_ms = 1000;
        assert!(clean(&p, now + 2000).unwrap());
        // A delete-only topic is never compacted.
        p.log.lock().unwrap().cfg.compact = false;
        assert!(!clean(&p, now).unwrap());
        fs::remove_dir_all(&dir).unwrap();
    }

    #[tokio::test]
    async fn producer_dedup_after_cleaning() {
        let dir = tmpdir("pid");
        let now = now_ms();
        let p = Arc::new(Partition::open(&dir, cfg(&[])).unwrap());
        // Producer 7 writes key a many times; its last batch is then superseded by producer 8.
        for seq in 0..100 {
            put(&p, &batch(7, seq, 0, now, &[("a", Some("x"))])).await;
        }
        put(&p, &batch(8, 0, 0, now, &[("a", Some("y"))])).await;
        for seq in 1..60 {
            put(&p, &batch(8, seq, 0, now, &[("b", Some("z"))])).await;
        }
        seal_all(&p, now).await;
        assert!(clean(&p, now).unwrap());
        // Producer 7's last batch is kept as an empty batch: offsets 99, no records.
        let l = latest(&p);
        assert_eq!(l["a"], (100, Some("y".into())));
        assert_eq!(l["b"], (159, Some("z".into())));
        let dups = |p: &Arc<Partition>| {
            (p.append(&batch(7, 99, 0, now, &[("a", Some("x"))])), p.append(&batch(8, 59, 0, now, &[("b", Some("z"))])))
        };
        assert_eq!(dups(&p), (Ok((99, p.offset_for(-1).1)), Ok((159, p.offset_for(-1).1))));
        drop(p);
        // Rebuilt from the log alone (no recovery checkpoint): the kept batches restore both producers.
        fs::remove_file(dir.join(CHECKPOINT)).unwrap();
        let p = Arc::new(Partition::open(&dir, cfg(&[])).unwrap());
        let end = p.offset_for(-1).1;
        assert_eq!(dups(&p), (Ok((99, end)), Ok((159, end))));
        assert_eq!(p.append(&batch(7, 50, 0, now, &[("a", Some("x"))])), Err(OUT_OF_ORDER_SEQUENCE_NUMBER));
        assert_eq!(put(&p, &batch(7, 100, 0, now, &[("a", Some("x2"))])).await, end);
        fs::remove_dir_all(&dir).unwrap();
    }

    #[tokio::test]
    async fn crash_during_swap_recovers() {
        let now = now_ms();
        // Crash after step 1 (committed .swap), mid step 2 (one old segment deleted), after the index
        // renames of step 3; and a crash before commit (.cleaned files only, swap rolled back).
        for step in [1u8, 2, 3, 9] {
            let dir = tmpdir(&format!("crash{step}"));
            let p = Arc::new(Partition::open(&dir, cfg(&[])).unwrap());
            let want = fill(&p, now).await;
            seal_all(&p, now).await;
            p.log.lock().unwrap().cfg.segment_bytes = 1 << 20; // groups of several segments
            let before = read_all(&p);
            let end = p.offset_for(-1);
            if step == 9 {
                // Leave cleaned files behind as an interrupted clean_into would.
                let segs = p.log.lock().unwrap().segs.clone();
                let map = OffsetMap::new(16);
                let pass = Pass {
                    map: &map,
                    latest: -1,
                    last_batches: &HashSet::new(),
                    aborted: &[],
                    hw: end.1,
                    now,
                    delete_retention_ms: 0,
                };
                clean_into(&p, &segs[..2], &pass).unwrap();
                rename(&dir, segs[0].base, ".cleaned", ".swap", &["index"]).unwrap();
            } else {
                CRASH_AT.set(step);
                assert!(!clean(&p, now).unwrap());
                CRASH_AT.set(0);
            }
            drop(p);
            let p = Arc::new(Partition::open(&dir, cfg(&[])).unwrap());
            let names: Vec<_> =
                fs::read_dir(&dir).unwrap().map(|e| e.unwrap().file_name().into_string().unwrap()).collect();
            assert!(names.iter().all(|n| !n.ends_with(".swap") && !n.ends_with(".cleaned")), "{names:?}");
            let mut got = latest(&p);
            got.remove("roll");
            assert_eq!(got, want, "step {step}");
            assert_eq!(p.offset_for(-1), end);
            if step == 9 {
                assert_eq!(read_all(&p), before);
            } else {
                assert!(read_all(&p).len() < before.len());
            }
            // Indexes were rebuilt: by-time and by-offset lookups work, and cleaning resumes.
            assert_eq!(p.offset_for(now).0, now);
            clean(&p, now).unwrap();
            let mut got = latest(&p);
            got.remove("roll");
            assert_eq!(got, want);
            assert_eq!(read_all(&p).len(), 21);
            fs::remove_dir_all(&dir).unwrap();
        }
    }

    /// OffsetMapTest.testBasicValidation / testClear, plus SkimpyOffsetMap's full check: the map
    /// grows instead of probing a full table forever, and stops growing at the dedupe buffer.
    #[test]
    fn offset_map_grows_and_reports_full() {
        let mut m = OffsetMap::new(16);
        for i in 0..10_000i64 {
            assert!(!m.full(), "{i}");
            m.put(format!("key{i}").as_bytes(), i);
        }
        for i in 0..10_000i64 {
            assert_eq!(m.get(format!("key{i}").as_bytes()), i);
        }
        m.put(b"key7", 99_999); // overwrite keeps the size
        assert_eq!((m.get(b"key7"), m.len), (99_999, 10_000));
        assert_eq!(m.get(b"missing"), -1);
        // At the cap: full, and probing still terminates.
        let mut m = OffsetMap::new(MAX_SLOTS);
        m.len = m.full_at();
        assert!(m.full());
        assert_eq!(m.slots.len(), MAX_SLOTS);
    }

    /// LogCleanerTest.testCleanSegmentsWithLargeKeyCount-style: one compressed batch holding far
    /// more keys than its size suggests. The offset map used to be sized from the (compressed)
    /// dirty bytes and the first batch went in unchecked, so probing a full table looped forever.
    #[tokio::test]
    async fn compressed_batch_with_many_keys() {
        let dir = tmpdir("manykeys");
        let now = now_ms();
        let mut c = cfg(&[]);
        c.segment_bytes = 1 << 20;
        let p = Arc::new(Partition::open(&dir, c).unwrap());
        let keys: Vec<String> = (0..30_000).map(|i| format!("k{i:05}")).collect();
        for v in ["a", "b"] {
            let kvs: Vec<(&str, Option<&str>)> = keys.iter().map(|k| (k.as_str(), Some(v))).collect();
            let b = batch(-1, -1, 4, now, &kvs);
            assert!(b.len() < 200_000, "{}", b.len());
            put(&p, &b).await;
        }
        seal_all(&p, now).await;
        let (tx, rx) = std::sync::mpsc::channel();
        let p2 = p.clone();
        std::thread::spawn(move || tx.send(clean(&p2, now).map_err(|e| e.to_string())));
        let cleaned = rx.recv_timeout(Duration::from_secs(60)).expect("cleaner hung");
        assert_eq!(cleaned, Ok(true));
        let l = latest(&p);
        assert_eq!(l.len(), 30_001);
        assert!(keys.iter().all(|k| l[k].1.as_deref() == Some("b")));
        assert_eq!(read_all(&p).len(), 30_001);
        fs::remove_dir_all(&dir).unwrap();
    }

    /// LogCleanerTest.testCleanSegmentsWithAllTombstones-style: once every key is deleted and the
    /// delete horizon passed, whole segments become empty and go; offsets and the log end stay.
    #[tokio::test]
    async fn all_tombstones_empty_the_log() {
        let dir = tmpdir("alltomb");
        let now = now_ms();
        let p = Arc::new(Partition::open(&dir, cfg(&[("delete.retention.ms", "0")])).unwrap());
        for i in 0..100 {
            put(&p, &batch(-1, -1, (i % 5) as i16, now, &[(&format!("k{}", i % 10), Some("v"))])).await;
        }
        for i in 0..10 {
            put(&p, &batch(-1, -1, 0, now, &[(&format!("k{i}"), None)])).await;
        }
        seal_all(&p, now).await;
        let end = p.offset_for(-1);
        assert!(clean(&p, now).unwrap()); // tombstones get their delete horizon
        let l = latest(&p);
        assert!((0..10).all(|i| l[&format!("k{i}")].1.is_none()));
        // Seal again so the cleaner may look at everything, then pass the horizon.
        seal_all(&p, now).await;
        clean(&p, now + 10).unwrap();
        let left = read_all(&p);
        assert!(left.iter().all(|(_, k, _)| k == "roll"), "{left:?}");
        assert_eq!(p.offset_for(-1), (end.0, end.1 + 1));
        // Reads walk over emptied segments and gaps (LocalLog.read, UnifiedLogTest.testReadAtLogGap).
        for off in [0, 50, 105] {
            assert!(p.read(off, 1 << 20, true).is_ok(), "{off}");
        }
        drop(p);
        let p = Arc::new(Partition::open(&dir, cfg(&[])).unwrap());
        assert_eq!(p.offset_for(-1), (end.0, end.1 + 1));
        fs::remove_dir_all(&dir).unwrap();
    }

    mod prop {
        use proptest::prelude::*;

        use super::*;

        proptest! {
            #![proptest_config(ProptestConfig { cases: 32, ..ProptestConfig::default() })]

            /// LogCleanerIntegrationTest's invariant on random workloads: after cleaning, reading the
            /// log gives exactly the latest value (or tombstone, inside delete.retention.ms) of every
            /// key, at its original offset, and nothing else.
            #[test]
            fn compaction_keeps_exactly_latest_per_key(
                ops in proptest::collection::vec((0..12u8, proptest::option::weighted(0.8, 0..1000u32), 1..4usize, 0..5i16), 1..120),
                passes in 1..3usize,
            ) {
                let rt = tokio::runtime::Builder::new_current_thread().enable_all().build().unwrap();
                let dir = tmpdir(&format!("prop-{}", ops.len() * 31 + passes));
                let now = now_ms();
                rt.block_on(async {
                    let p = Arc::new(Partition::open(&dir, cfg(&[])).unwrap());
                    let mut want = std::collections::BTreeMap::new();
                    for (key, val, n, codec) in &ops {
                        let kvs: Vec<(String, Option<String>)> = (0..*n).map(|j| (format!("k{}", (*key as usize + j) % 12), val.map(|v| format!("v{v}-{j}")))).collect();
                        let refs: Vec<(&str, Option<&str>)> = kvs.iter().map(|(k, v)| (k.as_str(), v.as_deref())).collect();
                        let base = put(&p, &batch(-1, -1, *codec, now, &refs)).await;
                        for (j, (k, v)) in kvs.into_iter().enumerate() {
                            want.insert(k, (base + j as i64, v));
                        }
                    }
                    seal_all(&p, now).await;
                    for _ in 0..passes {
                        clean(&p, now).unwrap();
                    }
                    let mut got = latest(&p);
                    got.remove("roll");
                    prop_assert_eq!(&got, &want);
                    let all = read_all(&p);
                    prop_assert_eq!(all.len(), want.len() + 1, "one record per key, plus roll");
                    Ok(())
                })?;
                fs::remove_dir_all(&dir).unwrap();
            }
        }
    }
}
