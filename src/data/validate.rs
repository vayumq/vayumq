// SPDX-License-Identifier: AGPL-3.0-only
// Copyright (c) 2026 Cubiconix Technologies Private Limited

//! Produce validation: the checks Kafka 4.x runs on a client's v2 batch, in Kafka's order and with
//! Kafka's error codes. Kafka stops at the first failing check, so the order is part of the contract.
//!
//! Sources (reference/kafka):
//!   - `clients/.../common/requests/ProduceRequest.java` `validateRecords` (run by `KafkaApis.handleProduceRequest`)
//!   - `clients/.../common/record/internal/ByteBufferLogInputStream.java` `nextBatchSize` (batch framing)
//!   - `storage/.../log/UnifiedLog.java` `analyzeAndValidateRecords`, `append`
//!   - `storage/.../log/LogValidator.java` `validateBatch`, `validateRecord`, `assignOffsetsNonCompressed`,
//!     `validateMessagesAndAssignOffsetsCompressed`
//!   - `clients/.../common/record/internal/DefaultRecordBatch.java` `RecordIterator`, `DefaultRecord.java` `readFrom`,
//!     `readPartiallyFrom`, `ByteUtils.java` varints
//!   - `core/.../server/ReplicaManager.scala` `appendToLocalLog` (exception -> error code)

use std::io::{self, BufRead, BufReader, Read};

use super::segment::{CONTROL, TRANSACTIONAL};
use super::{CORRUPT_MESSAGE, HEADER, INVALID_RECORD, LogConfig, i16_at, i32_at, i64_at};

/// Kafka's answer to a non-API exception (`ReplicaManager.appendToLocalLog` `case t: Throwable`):
/// an unknown codec (`CompressionType.forId`) or a codec stream that fails to decode (`KafkaException`).
pub(super) const UNKNOWN_SERVER_ERROR: i16 = -1;
pub(super) const MESSAGE_TOO_LARGE: i16 = 10;
pub(super) const RECORD_LIST_TOO_LARGE: i16 = 18;
const INVALID_TIMESTAMP: i16 = 32;
const UNSUPPORTED_COMPRESSION_TYPE: i16 = 76;

/// LogValidator.MAX_RECORD_ERRORS_PER_BATCH: stop collecting record errors after this many.
const MAX_RECORD_ERRORS: u32 = 3;
const ZSTD: i16 = 4;
pub(super) const LOG_APPEND_TIME: i16 = 0x08;

/// ByteBufferLogInputStream.nextBatchSize: size of the next batch, or None when the bytes left
/// hold no complete batch (Kafka's batch iterator just ends there).
fn next_batch(b: &[u8]) -> Result<Option<usize>, i16> {
    if b.len() < 12 {
        return Ok(None);
    }
    let size = i32_at(b, 8);
    if size < 14 {
        return Err(CORRUPT_MESSAGE); // LegacyRecord.RECORD_OVERHEAD_V0
    }
    if b.len() < 17 {
        return Ok(None);
    }
    if !(0..=2).contains(&(b[16] as i8)) {
        return Err(CORRUPT_MESSAGE);
    }
    let total = 12 + size as usize;
    Ok((b.len() >= total).then_some(total))
}

/// ProduceRequest.validateRecords: exactly one magic v2 batch, and no ZSTD before produce v7.
/// Returns that batch. Trailing bytes that are not a whole batch are ignored, as Kafka's iterator
/// does (UnifiedLog.trimInvalidBytes then cuts them off).
pub(super) fn request(version: i16, records: &[u8]) -> Result<&[u8], i16> {
    let Some(n) = next_batch(records)? else { return Err(INVALID_RECORD) };
    let b = &records[..n];
    if b[16] != 2 {
        return Err(INVALID_RECORD);
    }
    if version < 7 && i16_at(b, 21) & 7 == ZSTD {
        return Err(UNSUPPORTED_COMPRESSION_TYPE);
    }
    if next_batch(&records[n..])?.is_some() {
        return Err(INVALID_RECORD);
    }
    Ok(b)
}

/// The leader-side checks on the batch `request` returned (UnifiedLog.append: analyzeAndValidateRecords,
/// then LogValidator, then the segment size). Returns the batch's real max timestamp: the largest
/// record timestamp (-1 if none), or `now` on a LogAppendTime topic.
pub(super) fn batch(b: &[u8], cfg: &LogConfig, now: i64) -> Result<i64, i16> {
    // UnifiedLog.analyzeAndValidateRecords
    if i64_at(b, 0) != 0 {
        return Err(INVALID_RECORD);
    }
    if b.len() as u64 > cfg.max_message_bytes {
        return Err(MESSAGE_TOO_LARGE); // RecordTooLargeException
    }
    // DefaultRecordBatch.isValid: size >= RECORD_BATCH_OVERHEAD and CRC-32C of attributes..end.
    if b.len() < HEADER || crc32c::crc32c(&b[21..]) != i32_at(b, 17) as u32 {
        return Err(CORRUPT_MESSAGE);
    }
    let attrs = i16_at(b, 21);
    if attrs & 7 > ZSTD {
        return Err(UNKNOWN_SERVER_ERROR); // CompressionType.forId: IllegalArgumentException
    }

    // LogValidator.validateBatch (origin CLIENT, magic v2). The base offset is 0 here.
    let (last_delta, count) = (i32_at(b, 23), i32_at(b, 57));
    if last_delta < 0 || count <= 0 || last_delta as i64 + 1 != count as i64 {
        return Err(INVALID_RECORD);
    }
    if attrs & CONTROL != 0 {
        return Err(INVALID_RECORD);
    }
    if i64_at(b, 43) >= 0 && i32_at(b, 53) < 0 {
        return Err(INVALID_RECORD); // producer id without a base sequence
    }
    if attrs & TRANSACTIONAL != 0 && i64_at(b, 43) < 0 {
        return Err(INVALID_RECORD); // a transaction needs a producer id
    }

    // Every record, compressed or not, through the codec's streaming reader (Kafka's
    // skipKeyValueIterator / streamingIterator): memory stays bounded however far a batch expands.
    // Limit: a compression bomb costs CPU (decompressing it all), as in Kafka; Iggy's gateway caps
    // decompressed bytes per request (`DecompressionBudget`) if that ever matters.
    let src = &b[HEADER..];
    let max_ts = match attrs & 7 {
        0 => records(src, b, false, cfg, now)?,
        1 => records(BufReader::new(flate2::read::MultiGzDecoder::new(src)), b, true, cfg, now)?,
        2 => records(Snappy::new(src), b, true, cfg, now)?,
        3 => match Lz4::new(src) {
            Some(lz4) => records(lz4, b, true, cfg, now)?,
            None => records(BufReader::new(lz4_flex::frame::FrameDecoder::new(src)), b, true, cfg, now)?,
        },
        _ => records(
            BufReader::new(zstd::stream::read::Decoder::with_buffer(src).map_err(|_| UNKNOWN_SERVER_ERROR)?),
            b,
            true,
            cfg,
            now,
        )?,
    };

    // UnifiedLog.append, after validation: a batch must fit in one segment.
    if b.len() as u64 > cfg.segment_bytes {
        return Err(RECORD_LIST_TOO_LARGE); // RecordBatchTooLargeException
    }
    Ok(if cfg.log_append_time { now } else { max_ts })
}

/// LogValidator's record loop: parse each record (DefaultRecord), then validateRecord
/// (offset delta, key on compacted topics, timestamp). Parse errors fail at once; record errors
/// are collected (up to 3) and the batch fails with INVALID_TIMESTAMP if any was a timestamp error
/// (LogValidator.processRecordErrors), else INVALID_RECORD.
fn records(mut r: impl BufRead, b: &[u8], compressed: bool, cfg: &LogConfig, now: i64) -> Result<i64, i16> {
    let (lat_batch, base_ts, batch_max_ts, count) =
        (i16_at(b, 21) & LOG_APPEND_TIME != 0, i64_at(b, 27), i64_at(b, 35), i32_at(b, 57));
    let (mut errors, mut ts_error, mut max_ts) = (0, false, -1);
    for i in 0..count {
        let size = varint(&mut r)?;
        let rec = if compressed {
            // DefaultRecord.readPartiallyFrom: the size is range-checked, the fields are read from the stream.
            if !(0..=i32::MAX - 8).contains(&size) {
                return Err(INVALID_RECORD);
            }
            record(&mut r)?
        } else {
            // DefaultRecord.readFrom(ByteBuffer): the fields must fill exactly `size` bytes.
            let mut body = (&mut r).take(size.max(0) as u64);
            let rec = record(&mut body)?;
            if size < 0 || body.limit() != 0 {
                return Err(INVALID_RECORD);
            }
            rec
        };
        // DefaultRecordBatch.RecordIterator.next: nothing may follow the last record.
        if i == count - 1 && !r.fill_buf().map_err(|_| UNKNOWN_SERVER_ERROR)?.is_empty() {
            return Err(INVALID_RECORD);
        }
        let ts = if lat_batch { batch_max_ts } else { base_ts.wrapping_add(rec.ts_delta) };
        max_ts = max_ts.max(ts);
        // validateOffsetDelta, validateKey (Record.hasKey: key size >= 0), validateTimestamp.
        let error = if rec.offset_delta != i || cfg.compact && !rec.has_key {
            Some(false)
        } else if !cfg.log_append_time && ts != -1 {
            let diff = now.wrapping_sub(ts); // recordHasInvalidTimestamp
            (diff > cfg.ts_before_ms || diff.wrapping_neg() > cfg.ts_after_ms).then_some(true)
        } else {
            lat_batch.then_some(true) // a producer must not send LogAppendTime batches
        };
        if let Some(is_ts) = error {
            (errors, ts_error) = (errors + 1, ts_error || is_ts);
            if errors >= MAX_RECORD_ERRORS {
                break;
            }
        }
    }
    match errors {
        0 => Ok(max_ts),
        _ if ts_error => Err(INVALID_TIMESTAMP),
        _ => Err(INVALID_RECORD),
    }
}

struct Rec {
    ts_delta: i64,
    offset_delta: i32,
    has_key: bool,
}

/// One record body after its length: attributes, timestampDelta, offsetDelta, key, value, headers.
/// Running out of bytes or a bad length is INVALID_RECORD ("Found invalid record structure").
fn record(r: &mut impl BufRead) -> Result<Rec, i16> {
    byte(r)?; // attributes: unused in v2
    let ts_delta = varlong(r)?;
    let offset_delta = varint(r)?;
    let key = varint(r)?;
    skip(r, key)?;
    let value = varint(r)?;
    skip(r, value)?;
    let headers = varint(r)?;
    if headers < 0 {
        return Err(INVALID_RECORD);
    }
    for _ in 0..headers {
        let k = varint(r)?;
        if k < 0 {
            return Err(INVALID_RECORD); // "Invalid negative header key size"
        }
        skip(r, k)?;
        let v = varint(r)?;
        skip(r, v)?;
    }
    Ok(Rec { ts_delta, offset_delta, has_key: key >= 0 })
}

/// DefaultRecord.readFrom(ByteBuffer): a record body after its length parses and fills exactly `body`.
pub(super) fn record_fits(mut body: &[u8]) -> bool {
    record(&mut body).is_ok() && body.is_empty()
}

fn byte(r: &mut impl BufRead) -> Result<u8, i16> {
    let b = *r.fill_buf().map_err(|_| UNKNOWN_SERVER_ERROR)?.first().ok_or(INVALID_RECORD)?;
    r.consume(1);
    Ok(b)
}

/// ByteUtils.readUnsignedVarint/Varlong: 7 bits per byte; a continuation past `max_shift` is invalid.
fn unsigned(r: &mut impl BufRead, max_shift: u32) -> Result<u64, i16> {
    let (mut v, mut shift) = (0u64, 0);
    loop {
        let b = byte(r)? as u64;
        if b & 0x80 == 0 {
            return Ok(v | b << shift);
        }
        v |= (b & 0x7f) << shift;
        shift += 7;
        if shift > max_shift {
            return Err(INVALID_RECORD);
        }
    }
}

pub(super) fn varint(r: &mut impl BufRead) -> Result<i32, i16> {
    let v = unsigned(r, 28)? as u32;
    Ok((v >> 1) as i32 ^ -((v & 1) as i32))
}

pub(super) fn varlong(r: &mut impl BufRead) -> Result<i64, i16> {
    let v = unsigned(r, 63)?;
    Ok((v >> 1) as i64 ^ -((v & 1) as i64))
}

/// Skip a key/value/header of `n` bytes (null when negative).
fn skip(r: &mut impl BufRead, n: i32) -> Result<(), i16> {
    let mut n = n.max(0) as usize;
    while n > 0 {
        let k = r.fill_buf().map_err(|_| UNKNOWN_SERVER_ERROR)?.len().min(n);
        if k == 0 {
            return Err(INVALID_RECORD);
        }
        r.consume(k);
        n -= k;
    }
    Ok(())
}

/// snappy-java's SnappyInputStream, which Kafka's snappy codec uses: a 16-byte header ("\x82SNAPPY\0",
/// version, compatible version), then (length: u32, raw snappy block) pairs. Input without the
/// header is a single raw block. Decodes one block at a time.
pub(super) struct Snappy<'a> {
    src: &'a [u8],
    raw: bool,
    buf: Vec<u8>,
    pos: usize,
}

impl<'a> Snappy<'a> {
    pub(super) fn new(src: &'a [u8]) -> Snappy<'a> {
        let framed = src.len() >= 16 && src.starts_with(b"\x82SNAPPY\0");
        Snappy { src: if framed { &src[16..] } else { src }, raw: !framed, buf: vec![], pos: 0 }
    }
}

impl Read for Snappy<'_> {
    fn read(&mut self, out: &mut [u8]) -> io::Result<usize> {
        let n = Read::read(&mut self.fill_buf()?, out)?;
        self.consume(n);
        Ok(n)
    }
}

impl BufRead for Snappy<'_> {
    fn fill_buf(&mut self) -> io::Result<&[u8]> {
        let bad = || io::Error::new(io::ErrorKind::InvalidData, "bad snappy stream");
        while self.pos == self.buf.len() && !self.src.is_empty() {
            let block;
            if self.raw {
                (block, self.src) = (self.src, &[]);
            } else {
                let (len, rest) = self.src.split_first_chunk::<4>().ok_or_else(bad)?;
                (block, self.src) = rest.split_at_checked(u32::from_be_bytes(*len) as usize).ok_or_else(bad)?;
            }
            let n = snap::raw::decompress_len(block).map_err(|_| bad())?;
            // Snappy expands at most ~21x: refuse a larger declared length before allocating it.
            if n > block.len().saturating_mul(32) {
                return Err(bad());
            }
            self.buf.resize(n, 0);
            let n = snap::raw::Decoder::new().decompress(block, &mut self.buf).map_err(|_| bad())?;
            self.buf.truncate(n);
            self.pos = 0;
        }
        Ok(&self.buf[self.pos..])
    }

    fn consume(&mut self, n: usize) {
        self.pos += n;
    }
}

/// The lz4 frames Kafka's Java client writes (Lz4BlockOutputStream): independent blocks, no
/// block or content checksum, no content size or dictionary. Decodes one block at a time into a
/// per-thread buffer zeroed once; lz4_flex's FrameDecoder zeroes a whole block buffer (64 KB or
/// more) for every batch. Other frames go to the FrameDecoder. Only blocks up to `LZ4_KEPT` reuse
/// the per-thread buffer (Java writes 64 KB), so no thread keeps more than that.
struct Lz4<'a> {
    /// Block size and data, up to the end mark.
    blocks: &'a [u8],
    max: usize,
    /// At least `max` long; `buf[pos..len]` is what is left of the current block.
    buf: Vec<u8>,
    pos: usize,
    len: usize,
}

const LZ4_KEPT: usize = 256 << 10;

thread_local! {
    static LZ4_BUF: std::cell::Cell<Vec<u8>> = const { std::cell::Cell::new(Vec::new()) };
}

impl Drop for Lz4<'_> {
    fn drop(&mut self) {
        if self.buf.len() <= LZ4_KEPT {
            LZ4_BUF.set(std::mem::take(&mut self.buf));
        }
    }
}

impl<'a> Lz4<'a> {
    fn new(src: &'a [u8]) -> Option<Lz4<'a>> {
        let (head, mut blocks) = src.split_first_chunk::<7>()?;
        let (flg, bd) = (head[4], head[5]);
        let hc = (twox_hash::XxHash32::oneshot(0, &head[4..6]) >> 8) as u8;
        if head[..4] != [0x04, 0x22, 0x4d, 0x18] || flg != 0x60 || bd & 0x8f != 0 || bd >> 4 < 4 || hc != head[6] {
            return None;
        }
        let max = 1 << (8 + 2 * (bd >> 4));
        // Every block whole and within the block size, then the end mark and nothing after it.
        let mut rest = blocks;
        loop {
            let (size, after) = rest.split_first_chunk::<4>()?;
            let len = (u32::from_le_bytes(*size) & 0x7fff_ffff) as usize; // high bit: stored uncompressed
            if u32::from_le_bytes(*size) == 0 {
                after.is_empty().then_some(())?;
                break;
            }
            rest = after.get(len..).filter(|_| len <= max)?;
        }
        blocks = &blocks[..blocks.len() - 4];
        let mut buf = if max <= LZ4_KEPT { LZ4_BUF.take() } else { vec![] };
        if buf.len() < max {
            buf.resize(max, 0);
        }
        Some(Lz4 { blocks, max, buf, pos: 0, len: 0 })
    }
}

impl Read for Lz4<'_> {
    fn read(&mut self, out: &mut [u8]) -> io::Result<usize> {
        let n = Read::read(&mut self.fill_buf()?, out)?;
        self.consume(n);
        Ok(n)
    }
}

impl BufRead for Lz4<'_> {
    fn fill_buf(&mut self) -> io::Result<&[u8]> {
        while self.pos == self.len && !self.blocks.is_empty() {
            let size = u32::from_le_bytes(self.blocks[..4].try_into().expect("invariant: checked in new"));
            let len = size as usize & 0x7fff_ffff;
            let block = &self.blocks[4..4 + len];
            self.blocks = &self.blocks[4 + len..];
            let out = &mut self.buf[..self.max];
            self.len = match size >> 31 {
                1 => {
                    out[..len].copy_from_slice(block); // stored uncompressed
                    len
                }
                _ => lz4_flex::block::decompress_into(block, out)
                    .map_err(|e| io::Error::new(io::ErrorKind::InvalidData, e))?,
            };
            self.pos = 0;
        }
        Ok(&self.buf[self.pos..self.len])
    }

    fn consume(&mut self, n: usize) {
        self.pos += n;
    }
}

#[cfg(test)]
pub(super) mod tests {
    use std::collections::BTreeMap;

    use super::*;

    fn zigzag(out: &mut Vec<u8>, v: i64) {
        let mut u = ((v << 1) ^ (v >> 63)) as u64;
        while u >= 0x80 {
            out.push(u as u8 | 0x80);
            u >>= 7;
        }
        out.push(u as u8);
    }

    /// One encoded record (length prefix included).
    pub fn record(offset_delta: i32, ts_delta: i64, key: Option<&[u8]>, value: &[u8]) -> Vec<u8> {
        let mut body = vec![0u8];
        zigzag(&mut body, ts_delta);
        zigzag(&mut body, offset_delta as i64);
        match key {
            Some(k) => {
                zigzag(&mut body, k.len() as i64);
                body.extend(k);
            }
            None => zigzag(&mut body, -1),
        }
        zigzag(&mut body, value.len() as i64);
        body.extend(value);
        zigzag(&mut body, 0);
        let mut r = vec![];
        zigzag(&mut r, body.len() as i64);
        r.extend(body);
        r
    }

    fn compress(codec: i16, data: &[u8]) -> Vec<u8> {
        super::super::compact::compress(codec, data).unwrap()
    }

    /// A v2 batch with base offset 0, CRC set; lastOffsetDelta = count - 1, max timestamp = `ts`.
    pub fn encode(attrs: i16, pid: i64, epoch: i16, seq: i32, ts: i64, recs: &[Vec<u8>]) -> Vec<u8> {
        let payload = compress(attrs & 7, &recs.concat());
        let n = recs.len() as i32;
        let mut b = vec![0u8; HEADER];
        b[8..12].copy_from_slice(&((HEADER - 12 + payload.len()) as i32).to_be_bytes());
        b[12..16].copy_from_slice(&(-1i32).to_be_bytes());
        b[16] = 2;
        b[21..23].copy_from_slice(&attrs.to_be_bytes());
        b[23..27].copy_from_slice(&(n - 1).to_be_bytes());
        b[27..35].copy_from_slice(&ts.to_be_bytes());
        b[35..43].copy_from_slice(&ts.to_be_bytes());
        b[43..51].copy_from_slice(&pid.to_be_bytes());
        b[51..53].copy_from_slice(&epoch.to_be_bytes());
        b[53..57].copy_from_slice(&seq.to_be_bytes());
        b[57..61].copy_from_slice(&n.to_be_bytes());
        b.extend(payload);
        recrc(&mut b);
        b
    }

    fn recrc(b: &mut [u8]) {
        let crc = crc32c::crc32c(&b[21..]);
        b[17..21].copy_from_slice(&crc.to_be_bytes());
    }

    fn cfg(kv: &[(&str, &str)]) -> LogConfig {
        LogConfig::new(&kv.iter().map(|(k, v)| (k.to_string(), v.to_string())).collect::<BTreeMap<_, _>>())
    }

    const NOW: i64 = 1_800_000_000_000;

    fn recs(n: i32) -> Vec<Vec<u8>> {
        (0..n).map(|i| record(i, i as i64, Some(b"k"), b"value")).collect()
    }

    /// request + batch, as a produce at version 11 runs them.
    fn check(b: &[u8], cfg: &LogConfig) -> Result<i64, i16> {
        batch(request(11, b)?, cfg, NOW)
    }

    #[test]
    fn accepts_every_codec() {
        let d = cfg(&[]);
        for codec in 0..=4 {
            let b = encode(codec, -1, -1, -1, NOW, &recs(50));
            assert_eq!(check(&b, &d), Ok(NOW + 49), "codec {codec}");
            // A batch whose header max timestamp is wrong is accepted; the real max is returned for the header.
            let mut lie = b.clone();
            lie[35..43].copy_from_slice(&5i64.to_be_bytes());
            recrc(&mut lie);
            assert_eq!(check(&lie, &d), Ok(NOW + 49), "codec {codec}");
        }
        // Trailing bytes that are not a whole batch are ignored (ByteBufferLogInputStream.nextBatch).
        let mut b = encode(0, -1, -1, -1, NOW, &recs(1));
        b.extend([0u8; 11]);
        assert!(check(&b, &d).is_ok());
        // Kafka's raw-snappy fallback (no xerial header).
        let raw = snap::raw::Encoder::new().compress_vec(&recs(3).concat()).unwrap();
        let mut b = encode(0, -1, -1, -1, NOW, &recs(3));
        b.truncate(HEADER);
        b[21..23].copy_from_slice(&2i16.to_be_bytes());
        b.extend(raw);
        let len = (b.len() - 12) as i32;
        b[8..12].copy_from_slice(&len.to_be_bytes());
        recrc(&mut b);
        assert_eq!(check(&b, &d), Ok(NOW + 2));
    }

    #[tokio::test]
    async fn append_stamps_the_header() {
        use super::super::{Header, Partition, now_ms};
        let dir = std::env::temp_dir().join(format!("vayumq-test-stamp-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        let p =
            std::sync::Arc::new(Partition::open(&dir, cfg(&[("message.timestamp.type", "LogAppendTime")])).unwrap());
        let before = now_ms();
        let (_, target) = p.append(&encode(3, -1, -1, -1, 5, &recs(3))).unwrap();
        p.clone().make_durable(target).await;
        let (_, data) = p.read(0, 1 << 20, true).unwrap();
        assert!(Header::parse(&data).is_ok()); // CRC rewritten
        assert_ne!(i16_at(&data, 21) & LOG_APPEND_TIME, 0);
        assert!(i64_at(&data, 35) >= before);
        // CreateTime: a wrong header max timestamp is replaced by the records' real one.
        p.log.lock().unwrap().cfg = cfg(&[]);
        let mut lie = encode(0, -1, -1, -1, 1000, &recs(3));
        lie[35..43].copy_from_slice(&7i64.to_be_bytes());
        recrc(&mut lie);
        let (_, target) = p.append(&lie).unwrap();
        p.clone().make_durable(target).await;
        let (_, data) = p.read(3, 1 << 20, true).unwrap();
        assert!(Header::parse(&data).is_ok());
        assert_eq!((i16_at(&data, 21) & LOG_APPEND_TIME, i64_at(&data, 35)), (0, 1002));
        std::fs::remove_dir_all(&dir).unwrap();
    }

    /// The block reader decodes the frames Java writes exactly as lz4_flex's FrameDecoder does, and
    /// leaves every other frame (and every malformed one) to it.
    #[test]
    fn lz4_blocks_match_the_frame_decoder() {
        let all = |r: &mut dyn Read| {
            let mut v = vec![];
            r.read_to_end(&mut v).map(|_| v)
        };
        let text: Vec<u8> = (0..200_000u32).map(|i| b'A' + (i * 7919 % 26) as u8).collect();
        // 64 KB blocks, as Java writes them: several here.
        let info = lz4_flex::frame::FrameInfo::new().block_size(lz4_flex::frame::BlockSize::Max64KB);
        let mut e = lz4_flex::frame::FrameEncoder::with_frame_info(info, vec![]);
        std::io::Write::write_all(&mut e, &text).unwrap();
        let frame = e.finish().unwrap();
        let max = Lz4::new(&frame).expect("independent blocks, no checksums").max as u32;
        assert_eq!(max, 64 << 10);
        assert_eq!(all(&mut Lz4::new(&frame).unwrap()).unwrap(), text);
        // A block stored uncompressed (high bit of its size), as Java writes incompressible data.
        let mut stored = frame[..7].to_vec();
        stored.extend((5u32 | 1 << 31).to_le_bytes());
        stored.extend(b"hello");
        stored.extend(0u32.to_le_bytes());
        assert_eq!(all(&mut Lz4::new(&stored).unwrap()).unwrap(), b"hello");
        assert_eq!(all(&mut lz4_flex::frame::FrameDecoder::new(&stored[..])).unwrap(), b"hello");
        // Left to the FrameDecoder: content checksum flag, bad header checksum, bytes after the end
        // mark, a truncated block, a block over the block size.
        let mut checksum = frame.clone();
        checksum[4] |= 0x04;
        let mut bad_hc = frame.clone();
        bad_hc[6] ^= 1;
        let mut trailing = frame.clone();
        trailing.push(0);
        let truncated = &frame[..frame.len() - 10];
        let mut big = stored.clone();
        big[7..11].copy_from_slice(&(max + 1).to_le_bytes());
        big.splice(11..16, vec![b'x'; max as usize + 1]);
        for f in [&checksum[..], &bad_hc, &trailing, truncated, &big] {
            assert!(Lz4::new(f).is_none());
        }
        // 4 MB blocks decode with a buffer of their own, not kept by the thread.
        let info = lz4_flex::frame::FrameInfo::new().block_size(lz4_flex::frame::BlockSize::Max4MB);
        let mut e = lz4_flex::frame::FrameEncoder::with_frame_info(info, vec![]);
        std::io::Write::write_all(&mut e, &text).unwrap();
        let big4 = e.finish().unwrap();
        assert_eq!(
            (Lz4::new(&big4).unwrap().max, all(&mut Lz4::new(&big4).unwrap()).unwrap()),
            (4 << 20, text.clone())
        );
        assert!(LZ4_BUF.take().len() <= LZ4_KEPT);
        // Corrupt block data: an error, as from the FrameDecoder.
        let mut corrupt = frame.clone();
        corrupt[20] ^= 0xff;
        let fd = all(&mut lz4_flex::frame::FrameDecoder::new(&corrupt[..]));
        assert_eq!(all(&mut Lz4::new(&corrupt).unwrap()).is_err(), fd.is_err());
    }

    #[test]
    fn request_rules() {
        let b = encode(0, -1, -1, -1, NOW, &recs(1));
        // ProduceRequest.validateRecords
        assert_eq!(request(11, &[]), Err(INVALID_RECORD));
        assert_eq!(request(11, &b[..b.len() - 1]), Err(INVALID_RECORD)); // no complete batch
        let mut v1 = b.clone();
        v1[16] = 1;
        assert_eq!(request(11, &v1), Err(INVALID_RECORD));
        let mut bad_magic = b.clone();
        bad_magic[16] = 3;
        assert_eq!(request(11, &bad_magic), Err(CORRUPT_MESSAGE));
        let mut tiny = b.clone();
        tiny[8..12].copy_from_slice(&13i32.to_be_bytes());
        assert_eq!(request(11, &tiny), Err(CORRUPT_MESSAGE));
        assert_eq!(request(11, &[b.clone(), b.clone()].concat()), Err(INVALID_RECORD));
        let zstd = encode(4, -1, -1, -1, NOW, &recs(1));
        assert_eq!(request(6, &zstd), Err(UNSUPPORTED_COMPRESSION_TYPE));
        assert!(request(7, &zstd).is_ok());
        assert!(request(6, &encode(1, -1, -1, -1, NOW, &recs(1))).is_ok());
    }

    #[test]
    fn batch_rules() {
        let d = cfg(&[]);
        let base = encode(0, -1, -1, -1, NOW, &recs(2));
        let with = |at: usize, v: &[u8]| {
            let mut b = base.clone();
            b[at..at + v.len()].copy_from_slice(v);
            recrc(&mut b);
            b
        };
        // analyzeAndValidateRecords
        let mut off = base.clone();
        off[..8].copy_from_slice(&7i64.to_be_bytes()); // outside the CRC
        assert_eq!(check(&off, &d), Err(INVALID_RECORD));
        assert_eq!(check(&base, &cfg(&[("max.message.bytes", &(base.len() - 1).to_string())])), Err(MESSAGE_TOO_LARGE));
        assert!(check(&base, &cfg(&[("max.message.bytes", &base.len().to_string())])).is_ok());
        let mut crc = base.clone();
        *crc.last_mut().unwrap() ^= 1;
        assert_eq!(check(&crc, &d), Err(CORRUPT_MESSAGE));
        assert_eq!(check(&with(21, &5i16.to_be_bytes()), &d), Err(UNKNOWN_SERVER_ERROR)); // codec 5
        // validateBatch
        assert_eq!(check(&with(23, &(-1i32).to_be_bytes()), &d), Err(INVALID_RECORD)); // lastOffsetDelta
        assert_eq!(check(&with(23, &2i32.to_be_bytes()), &d), Err(INVALID_RECORD)); // != count - 1
        assert_eq!(check(&with(57, &0i32.to_be_bytes()), &d), Err(INVALID_RECORD)); // count
        assert_eq!(check(&with(21, &CONTROL.to_be_bytes()), &d), Err(INVALID_RECORD));
        assert_eq!(check(&encode(0, 5, 0, -1, NOW, &recs(1)), &d), Err(INVALID_RECORD)); // pid, no sequence
        // UnifiedLog.append: the batch must fit in a segment.
        let big = encode(0, -1, -1, -1, NOW, &[record(0, 0, None, &vec![7u8; 1_048_510])]);
        assert!((1_048_577..=1_048_588).contains(&big.len()), "{}", big.len());
        assert_eq!(check(&big, &cfg(&[("segment.bytes", "1048576")])), Err(RECORD_LIST_TOO_LARGE));
        assert!(check(&big, &d).is_ok()); // within max.message.bytes (1048588)
    }

    #[test]
    fn record_rules() {
        let d = cfg(&[]);
        for codec in [0, 1, 4] {
            let one = |r: Vec<u8>| check(&encode(codec, -1, -1, -1, NOW, &[r]), &d);
            // Offset deltas must run 0, 1, 2, ... (validateOffsetDelta).
            assert_eq!(
                check(&encode(codec, -1, -1, -1, NOW, &[record(0, 0, None, b""), record(2, 0, None, b"")]), &d),
                Err(INVALID_RECORD)
            );
            // Structure: truncated varint, negative header count, value past the end.
            assert_eq!(one(vec![6, 0, 0, 0x80]), Err(INVALID_RECORD)); // size 3
            assert_eq!(one(vec![12, 0, 0, 0, 1, 0, 1]), Err(INVALID_RECORD)); // size 6, null key, empty value, headers = -1
            let mut long_value = record(0, 0, None, b"abc");
            long_value[5] = 8; // value length 4, one byte short
            assert_eq!(one(long_value), Err(INVALID_RECORD));
            // Bytes after the last record.
            let mut extra = record(0, 0, None, b"");
            extra.push(0);
            assert_eq!(one(extra), Err(INVALID_RECORD));
            // Fewer records than the header counts.
            let mut short = encode(codec, -1, -1, -1, NOW, &recs(2));
            short[23..27].copy_from_slice(&2i32.to_be_bytes());
            short[57..61].copy_from_slice(&3i32.to_be_bytes());
            recrc(&mut short);
            assert_eq!(check(&short, &d), Err(INVALID_RECORD));
        }
        // Uncompressed: the fields must fill the declared size exactly (readFrom(ByteBuffer)).
        let mut padded = record(0, 0, None, b"");
        padded[0] += 4; // declared 2 bytes longer
        padded.extend([0, 0]);
        assert_eq!(check(&encode(0, -1, -1, -1, NOW, &[padded]), &d), Err(INVALID_RECORD));
        // A garbage codec stream is a decompression failure (KafkaException -> UNKNOWN_SERVER_ERROR).
        for codec in 1..=4i16 {
            let mut b = encode(0, -1, -1, -1, NOW, &recs(1));
            b[21..23].copy_from_slice(&codec.to_be_bytes());
            b.truncate(HEADER);
            b.extend(b"\x82SNAPPY\0\0\0\0\x01\0\0\0\x01\xff\xff\xff\xffnot compressed at all");
            let len = (b.len() - 12) as i32;
            b[8..12].copy_from_slice(&len.to_be_bytes());
            recrc(&mut b);
            assert_eq!(check(&b, &d), Err(UNKNOWN_SERVER_ERROR), "codec {codec}");
        }
    }

    #[test]
    fn keys_on_compacted_topics() {
        let compact = cfg(&[("cleanup.policy", "compact,delete")]);
        let null_key = encode(0, -1, -1, -1, NOW, &[record(0, 0, None, b"v")]);
        assert_eq!(check(&null_key, &compact), Err(INVALID_RECORD));
        assert!(check(&null_key, &cfg(&[])).is_ok());
        // An empty key is a key (DefaultRecord.hasKey: key != null).
        assert!(check(&encode(0, -1, -1, -1, NOW, &[record(0, 0, Some(b""), b"v")]), &compact).is_ok());
        assert_eq!(check(&encode(3, -1, -1, -1, NOW, &[record(0, 0, None, b"v")]), &compact), Err(INVALID_RECORD));
    }

    #[test]
    fn timestamps() {
        let d = cfg(&[]);
        let at = |ts: i64| encode(0, -1, -1, -1, ts, &[record(0, 0, None, b"v")]);
        // Kafka 4.x defaults: any past timestamp, at most 1 hour ahead.
        assert!(check(&at(0), &d).is_ok());
        assert!(check(&at(NOW + 3_600_000), &d).is_ok());
        assert_eq!(check(&at(NOW + 3_600_001), &d), Err(INVALID_TIMESTAMP));
        assert_eq!(check(&at(-1), &d), Ok(-1)); // NO_TIMESTAMP is not range-checked
        let strict = cfg(&[("message.timestamp.before.max.ms", "1000"), ("message.timestamp.after.max.ms", "0")]);
        assert!(check(&at(NOW - 1000), &strict).is_ok());
        assert_eq!(check(&at(NOW - 1001), &strict), Err(INVALID_TIMESTAMP));
        assert_eq!(check(&at(NOW + 1), &strict), Err(INVALID_TIMESTAMP));
        // A timestamp error wins over other record errors in the same batch (processRecordErrors).
        let mixed = encode(1, -1, -1, -1, NOW, &[record(5, 0, None, b""), record(1, 1 << 40, None, b"")]);
        assert_eq!(check(&mixed, &d), Err(INVALID_TIMESTAMP));
        // ... but only among the first 3 errors.
        let late = encode(
            0,
            -1,
            -1,
            -1,
            NOW,
            &[record(9, 0, None, b""), record(9, 0, None, b""), record(9, 0, None, b""), record(3, 1 << 40, None, b"")],
        );
        assert_eq!(check(&late, &d), Err(INVALID_RECORD));

        // LogAppendTime topic: timestamps are not checked and the max timestamp becomes now...
        let lat = cfg(&[("message.timestamp.type", "LogAppendTime")]);
        assert_eq!(check(&at(NOW + (1 << 40)), &lat), Ok(NOW));
        // ... but a producer may not send a LogAppendTime batch to it.
        let mut client_lat = at(NOW);
        client_lat[22] |= LOG_APPEND_TIME as u8;
        recrc(&mut client_lat);
        assert_eq!(check(&client_lat, &lat), Err(INVALID_TIMESTAMP));
        // On a CreateTime topic such a batch's records take its max timestamp, which is range-checked.
        assert_eq!(check(&client_lat, &d), Ok(NOW));
    }

    /// DefaultRecord.readFrom details LogValidatorTest leaves implicit: a null value (tombstone)
    /// and a null header value are valid, and so is any negative key length (null); a varint longer than 5 bytes
    /// (ByteUtils.readVarint "Varint is too long") and a negative header key length are not.
    #[test]
    fn record_field_edges() {
        let d = cfg(&[]);
        let one = |r: Vec<u8>| check(&encode(0, -1, -1, -1, NOW, &[r]), &d);
        // size, attrs, ts delta, offset delta, then key / value / headers.
        let rec = |tail: &[u8]| {
            let mut body = vec![0u8, 0, 0];
            body.extend(tail);
            let mut r = vec![(body.len() as u8) << 1];
            r.extend(body);
            r
        };
        assert!(one(rec(&[1, 1, 0])).is_ok()); // null key, null value, no headers
        assert!(one(rec(&[1, 0, 2, 2, b'h', 1])).is_ok()); // one header "h" with a null value
        assert!(one(rec(&[3, 0, 0])).is_ok()); // key length -2 reads as null (Utils.readBytes)
        assert_eq!(one(rec(&[1, 0, 2, 1, 0])), Err(INVALID_RECORD)); // header key length -1
        assert_eq!(one(rec(&[0x81, 0x80, 0x80, 0x80, 0x80, 0x00, 0, 0])), Err(INVALID_RECORD)); // 6-byte varint
    }
}
