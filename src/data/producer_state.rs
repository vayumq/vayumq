// SPDX-License-Identifier: AGPL-3.0-only
// Copyright (c) 2026 Cubiconix Technologies Private Limited

//! Producer state and the recovery checkpoint. Kafka equivalents: `ProducerStateManager` /
//! `ProducerAppendInfo` (sequence and epoch rules, the 5-batch duplicate window, open
//! transactions, the last stable offset, expiry of idle producers), `ProducerStateEntry`,
//! `VerificationStateEntry` (KIP-890), the transaction index (`TransactionIndex`, aborted
//! transactions) and the producer snapshot + recovery point files, merged here into one
//! `checkpoint` file per partition.
//!
//! Invariant: a checkpoint only names data that was fsynced before it was written, so recovery
//! may trust everything before the position it names.

use std::sync::atomic::{AtomicI64, AtomicU64, Ordering};

use super::*;

/// Recent batches remembered per producer for duplicate detection (= Kafka's max.in.flight cap).
pub(super) const DEDUP_WINDOW: usize = 5;

/// producer.id.expiration.ms: a producer idle this long, with no open transaction, is forgotten
/// (Kafka default 1 day). Set once at startup.
// Limit: process-wide (one broker per process), like rpc::TLS
pub static PRODUCER_ID_EXPIRATION_MS: AtomicI64 = AtomicI64::new(86_400_000);
/// producer.id.expiration.check.interval.ms (Kafka default 10 min).
pub static PRODUCER_ID_EXPIRATION_CHECK_MS: AtomicI64 = AtomicI64::new(600_000);

#[derive(Clone, Debug, PartialEq)]
pub(super) struct Producer {
    pub(super) epoch: i16,
    /// (first seq, last seq, base offset) of the most recent batches.
    pub(super) recent: VecDeque<(i32, i32, i64)>,
    /// Max timestamp of its last batch or marker (ProducerStateEntry.lastTimestamp): expiry runs on it.
    pub(super) last_ts: i64,
    /// Coordinator epoch of its last transaction marker (-1: none).
    pub(super) coordinator_epoch: i32,
    /// First offset of its open transaction (currentTxnFirstOffset).
    pub(super) txn_first: Option<i64>,
}

impl Producer {
    fn new(epoch: i16) -> Producer {
        Producer { epoch, recent: VecDeque::new(), last_ts: -1, coordinator_epoch: -1, txn_first: None }
    }
}

/// An aborted transaction (Kafka's AbortedTxn): its producer, first offset and marker offset.
#[derive(Clone, Copy, Debug, PartialEq)]
pub(super) struct Aborted {
    pub(super) pid: i64,
    pub(super) first: i64,
    pub(super) last: i64,
}

pub(super) enum Seq {
    Append,
    Dup(i64),
}

const INVALID_TXN_STATE: i16 = 48;
const TRANSACTION_COORDINATOR_FENCED: i16 = 52;

/// Verification guards (VerificationGuard): unique per verification entry.
static GUARD: AtomicU64 = AtomicU64::new(1);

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

    /// The transaction rules for a client batch that is not a duplicate (UnifiedLog.append and
    /// ProducerAppendInfo.append): a transactional batch that would start a transaction needs the
    /// guard of a successful verification (KIP-890); a plain batch may not interleave with the
    /// producer's open transaction.
    pub(super) fn check_txn(&self, h: &Header, guard: Option<u64>) -> Result<(), i16> {
        let open = self.producers.get(&h.pid).is_some_and(|p| p.txn_first.is_some() && p.epoch == h.epoch);
        if h.transactional() {
            if !open && (guard.is_none() || self.verifying.get(&h.pid).map(|v| v.0) != guard) {
                return Err(INVALID_TXN_STATE);
            }
        } else if self.producers.get(&h.pid).is_some_and(|p| p.txn_first.is_some()) {
            return Err(INVALID_TXN_STATE);
        }
        Ok(())
    }

    /// UnifiedLog.maybeStartTransactionVerification: None when the producer already has an open
    /// transaction here in this epoch (no verification needed), else the guard an append must
    /// carry once the coordinator confirmed the partition is in the transaction.
    pub(super) fn start_verification(&mut self, pid: i64, epoch: i16, now: i64) -> Result<Option<u64>, i16> {
        if let Some(p) = self.producers.get(&pid) {
            if epoch < p.epoch {
                return Err(INVALID_PRODUCER_EPOCH);
            }
            if p.txn_first.is_some() && p.epoch == epoch {
                return Ok(None);
            }
        }
        let v = self.verifying.entry(pid).or_insert_with(|| (GUARD.fetch_add(1, Ordering::Relaxed), epoch, now));
        (v.1, v.2) = (v.1.max(epoch), now);
        Ok(Some(v.0))
    }

    /// ProducerAppendInfo.appendEndTxnMarker checks, before a marker is written as leader: the
    /// producer epoch (TV2: strictly newer, except a retry of a marker already written) and the
    /// coordinator epoch.
    pub(super) fn check_marker(&self, pid: i64, epoch: i16, coord_epoch: i32, tv2: bool) -> Result<(), i16> {
        let Some(p) = self.producers.get(&pid) else { return Ok(()) };
        let retry = epoch == p.epoch && (p.txn_first.is_none() || epoch == i16::MAX);
        if (tv2 && epoch <= p.epoch && !retry) || epoch < p.epoch {
            return Err(INVALID_PRODUCER_EPOCH);
        }
        if p.coordinator_epoch > coord_epoch {
            return Err(TRANSACTION_COORDINATOR_FENCED);
        }
        Ok(())
    }

    /// Producer and transaction state for a batch written at `base` (leader, follower and
    /// recovery alike: ProducerStateManager.update / completeTxn).
    pub(super) fn track_producer(&mut self, h: &Header, base: i64) {
        if h.pid < 0 {
            return;
        }
        let p = self.producers.entry(h.pid).or_insert_with(|| Producer::new(h.epoch));
        if h.epoch != p.epoch {
            p.epoch = h.epoch;
            p.recent.clear();
        }
        p.last_ts = h.max_ts;
        if let Some((commit, coord_epoch)) = h.marker {
            p.coordinator_epoch = coord_epoch;
            // Only a transaction that wrote data here leaves a trace (CompletedTxn).
            if let Some(first) = p.txn_first.take() {
                self.txns.insert(first, (h.pid, Some(base)));
                if !commit {
                    self.aborted.push(Aborted { pid: h.pid, first, last: base });
                }
            }
        } else if !h.control() {
            if p.recent.len() == DEDUP_WINDOW {
                p.recent.pop_front();
            }
            p.recent.push_back((h.seq, h.last_seq(), base));
            if h.transactional() {
                if p.txn_first.is_none() {
                    p.txn_first = Some(base);
                    self.txns.insert(base, (h.pid, None));
                }
                self.verifying.remove(&h.pid);
            }
        }
        let hw = self.hw;
        self.txns.retain(|_, (_, marker)| marker.is_none_or(|m| m >= hw));
    }

    /// Last stable offset: below it every transaction is decided and its marker replicated
    /// (ProducerStateManager.firstUnstableOffset, capped by the high watermark).
    pub(super) fn lso(&self) -> i64 {
        let unstable = self.txns.iter().find(|(_, (_, m))| m.is_none_or(|m| m >= self.hw));
        unstable.map_or(self.hw, |(first, _)| (*first).min(self.hw))
    }

    /// Aborted transactions overlapping [from, upto), as (producer id, first offset)
    /// (UnifiedLog.collectAbortedTransactions).
    pub(super) fn aborted_between(&self, from: i64, upto: i64) -> Vec<(i64, i64)> {
        self.aborted.iter().filter(|a| a.last >= from && a.first < upto).map(|a| (a.pid, a.first)).collect()
    }

    /// ProducerStateManager.removeExpiredProducers: forget producers idle for `expiration_ms` that
    /// have no open transaction, and verification entries as old. Returns how many producers went.
    pub(super) fn remove_expired(&mut self, now: i64, expiration_ms: i64) -> usize {
        let before = self.producers.len();
        self.producers.retain(|_, p| p.txn_first.is_some() || now.saturating_sub(p.last_ts) < expiration_ms);
        self.verifying.retain(|_, v| now.saturating_sub(v.2) < expiration_ms);
        before - self.producers.len()
    }
}

/// Recovery point + producer state as of `log.next`, all in the active segment. Version 2:
/// version u8, next, segment base, position, max_ts, max_ts_off (i64 each), producer count u32,
/// per producer: pid i64, epoch i16, n u8, n x (first seq i32, last seq i32, base offset i64),
/// last timestamp i64, coordinator epoch i32, open transaction's first offset i64 (-1 none);
/// then transaction count u32, each (first offset i64, pid i64, marker offset i64 or -1);
/// aborted count u32, each (pid, first, last: i64); crc32c u32. Version 1 had no fields after
/// the batches of each producer and no lists.
pub(super) fn encode_checkpoint(log: &Log) -> Vec<u8> {
    let s = log.active();
    let mut b = vec![2u8];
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
        b.extend(p.last_ts.to_be_bytes());
        b.extend(p.coordinator_epoch.to_be_bytes());
        b.extend(p.txn_first.unwrap_or(-1).to_be_bytes());
    }
    b.extend((log.txns.len() as u32).to_be_bytes());
    for (first, (pid, marker)) in &log.txns {
        for v in [*first, *pid, marker.unwrap_or(-1)] {
            b.extend(v.to_be_bytes());
        }
    }
    b.extend((log.aborted.len() as u32).to_be_bytes());
    for a in &log.aborted {
        for v in [a.pid, a.first, a.last] {
            b.extend(v.to_be_bytes());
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
    pub(super) txns: BTreeMap<i64, (i64, Option<i64>)>,
    pub(super) aborted: Vec<Aborted>,
}

/// Decodes a version 1 or 2 checkpoint; version 1 producers count as active at `now`.
pub(super) fn decode_checkpoint(b: &[u8], now: i64) -> Option<Checkpoint> {
    let (body, crc) = b.split_at_checked(b.len().checked_sub(4)?)?;
    let version = *body.first()?;
    if crc32c::crc32c(body) != u32_at(crc, 0) || !(1..=2).contains(&version) {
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
        let mut p = Producer { last_ts: now, ..Producer::new(epoch) };
        p.recent = recent;
        if version >= 2 {
            p.last_ts = i64_at(take(8)?, 0);
            p.coordinator_epoch = i32_at(take(4)?, 0);
            p.txn_first = Some(i64_at(take(8)?, 0)).filter(|f| *f >= 0);
        }
        producers.insert(pid, p);
    }
    let (mut txns, mut aborted) = (BTreeMap::new(), vec![]);
    if version >= 2 {
        for _ in 0..u32_at(take(4)?, 0) {
            let (first, pid, marker) = (i64_at(take(8)?, 0), i64_at(take(8)?, 0), i64_at(take(8)?, 0));
            txns.insert(first, (pid, Some(marker).filter(|m| *m >= 0)));
        }
        for _ in 0..u32_at(take(4)?, 0) {
            aborted.push(Aborted { pid: i64_at(take(8)?, 0), first: i64_at(take(8)?, 0), last: i64_at(take(8)?, 0) });
        }
    }
    Some(Checkpoint { next, base, pos: pos as u64, max_ts, max_ts_off, producers, txns, aborted })
}
