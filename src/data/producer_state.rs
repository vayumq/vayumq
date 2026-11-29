// SPDX-License-Identifier: AGPL-3.0-only
// Copyright (c) 2026 VayuMQ authors

//! Idempotent-producer state and the recovery checkpoint. Kafka equivalents:
//! `ProducerStateManager` / `ProducerAppendInfo.checkSequence` (sequence and epoch rules, the
//! 5-batch duplicate window) and the producer snapshot + recovery point files, merged here into
//! one `checkpoint` file per partition.
//!
//! Invariant: a checkpoint only names data that was fsynced before it was written, so recovery
//! may trust everything before the position it names.

use super::*;

/// Recent batches remembered per producer for duplicate detection (= Kafka's max.in.flight cap).
pub(super) const DEDUP_WINDOW: usize = 5;

#[derive(Clone)]
pub(super) struct Producer {
    pub(super) epoch: i16,
    /// (first seq, last seq, base offset) of the most recent batches.
    pub(super) recent: VecDeque<(i32, i32, i64)>,
}

pub(super) enum Seq {
    Append,
    Dup(i64),
}

impl Log {
    pub(super) fn check_seq(&self, h: &Header) -> Result<Seq, i16> {
        let Some(p) = self.producers.get(&h.pid) else {
            // ProducerAppendInfo.checkSequence: a producer with no state may start at any sequence,
            // except on a log nothing was ever appended to (KAFKA-15591). State can be missing
            // after a full-scan recovery once retention deleted the producer's batches.
            return if h.seq == 0 || self.next > 0 { Ok(Seq::Append) } else { Err(OUT_OF_ORDER_SEQUENCE_NUMBER) };
        };
        if h.epoch < p.epoch {
            return Err(INVALID_PRODUCER_EPOCH);
        }
        if h.epoch > p.epoch {
            return if h.seq == 0 { Ok(Seq::Append) } else { Err(OUT_OF_ORDER_SEQUENCE_NUMBER) };
        }
        if let Some(&(_, _, off)) = p.recent.iter().find(|(f, l, _)| *f == h.seq && *l == h.last_seq()) {
            return Ok(Seq::Dup(off));
        }
        let last = p.recent.back().map_or(-1, |r| r.1);
        let expected = if last == i32::MAX { 0 } else { last + 1 };
        if h.seq == expected { Ok(Seq::Append) } else { Err(OUT_OF_ORDER_SEQUENCE_NUMBER) }
    }
}

/// Recovery point + producer state as of `log.next`, all in the active segment:
/// version u8, next, segment base, position, max_ts, max_ts_off (i64 each), producer count u32,
/// per producer: pid i64, epoch i16, n u8, n x (first seq i32, last seq i32, base offset i64); crc32c u32.
pub(super) fn encode_checkpoint(log: &Log) -> Vec<u8> {
    let s = log.active();
    let mut b = vec![1u8];
    for v in [log.next, s.base, s.size as i64, s.max_ts, s.max_ts_off] {
        b.extend(v.to_be_bytes());
    }
    b.extend((log.producers.len() as u32).to_be_bytes());
    for (pid, p) in &log.producers {
        b.extend(pid.to_be_bytes());
        b.extend(p.epoch.to_be_bytes());
        b.push(p.recent.len() as u8);
        for (first, last, off) in &p.recent {
            b.extend(first.to_be_bytes());
            b.extend(last.to_be_bytes());
            b.extend(off.to_be_bytes());
        }
    }
    let crc = crc32c::crc32c(&b);
    b.extend(crc.to_be_bytes());
    b
}

pub(super) struct Checkpoint {
    pub(super) next: i64,
    pub(super) base: i64,
    pub(super) pos: u64,
    pub(super) max_ts: i64,
    pub(super) max_ts_off: i64,
    pub(super) producers: HashMap<i64, Producer>,
}

pub(super) fn decode_checkpoint(b: &[u8]) -> Option<Checkpoint> {
    let (body, crc) = b.split_at_checked(b.len().checked_sub(4)?)?;
    if crc32c::crc32c(body) != u32_at(crc, 0) || body.first() != Some(&1) {
        return None;
    }
    let mut r = &body[1..];
    let mut take = |n: usize| {
        let (head, tail) = r.split_at_checked(n)?;
        r = tail;
        Some(head)
    };
    let mut i64s = [0i64; 5];
    for v in &mut i64s {
        *v = i64_at(take(8)?, 0);
    }
    let [next, base, pos, max_ts, max_ts_off] = i64s;
    let mut producers = HashMap::new();
    for _ in 0..u32_at(take(4)?, 0) {
        let (pid, epoch, n) = (i64_at(take(8)?, 0), i16_at(take(2)?, 0), take(1)?[0]);
        let recent = (0..n)
            .map(|_| Some((i32_at(take(4)?, 0), i32_at(take(4)?, 0), i64_at(take(8)?, 0))))
            .collect::<Option<_>>()?;
        producers.insert(pid, Producer { epoch, recent });
    }
    Some(Checkpoint { next, base, pos: pos as u64, max_ts, max_ts_off, producers })
}
