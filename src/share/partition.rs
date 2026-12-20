// SPDX-License-Identifier: AGPL-3.0-only
// Copyright (c) 2026 Cubiconix Technologies Private Limited

//! One share partition on its partition leader: which records of a topic partition are
//! available, acquired (and by which member, until when), acknowledged or archived for one share
//! group. Pure state, no I/O; `share.rs` reads the log, persists snapshots and keeps the locks.
//!
//! Follows Kafka's core/.../server/share/SharePartition.java (acquire, acknowledge,
//! releaseAcquiredRecords, the acquisition-lock timeout handler, maybeUpdateCachedStateAndOffsets)
//! and server/.../share/fetch/InFlightState.java, simplified to one entry per offset:
//!
//! - The in-flight window is `[start, end)`: SPSO (share-partition start offset) to SPEO. Offsets
//!   at or past `end` have never been acquired. The window grows only while it holds fewer than
//!   `max_locks` records (`share.partition.max.record.locks`), whole log batches at a time.
//! - Available -> Acquired (delivery count + 1, lock until now + `share.record.lock.duration.ms`)
//!   -> Acknowledged (ACCEPT) | Archived (REJECT, GAP) | Available (RELEASE, lock expiry, session
//!   end). Going back to Available with `count >= delivery limit` archives instead (Kafka's
//!   tryUpdateState): a poison record stops after `share.delivery.count.limit` deliveries.
//! - SPSO moves past every leading Acknowledged/Archived record.
//! - VayuMQ addition, retry backoff (`vayu.share.retry.backoff.ms`, 0 = off, Kafka's behaviour):
//!   a record going back to Available waits `backoff * 2^(count - 1)` (at most
//!   `vayu.share.retry.backoff.max.ms`) before it can be acquired again, so a failing job is
//!   retried later instead of at once. Records waiting so are still in flight.
//! - A record already delivered at least `ceil(limit / 2)` times is delivered on its own
//!   (Kafka's throttleRecordsDeliveryLimit), so one poison record cannot take a whole batch with
//!   it into the archive.

use std::collections::VecDeque;
use std::sync::Arc;
use std::time::{Duration, Instant};

use super::state::{ACKNOWLEDGED, ARCHIVED, AVAILABLE, Batch, Snapshot};

const INVALID_REQUEST: i16 = 42;
pub const INVALID_RECORD_STATE: i16 = 121;

/// Kafka's AcknowledgeType ids (0 = gap).
const GAP: i8 = 0;
const ACCEPT: i8 = 1;
const RELEASE: i8 = 2;
const REJECT: i8 = 3;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum St {
    Available,
    Acquired,
    Acked,
    Archived,
}

#[derive(Clone, Debug)]
struct Rec {
    st: St,
    count: u16,
    /// Acquired: the member holding the lock and when it runs out. Available: not before `until`
    /// (retry backoff), None = now.
    owner: Option<Arc<str>>,
    until: Option<Instant>,
}

impl Rec {
    fn terminal(&self) -> bool {
        matches!(self.st, St::Acked | St::Archived)
    }

    /// Available and not waiting out a retry backoff.
    fn ready(&self) -> bool {
        self.st == St::Available && self.until.is_none()
    }
}

/// Effective group settings (group configs over broker defaults).
#[derive(Clone, Debug, PartialEq)]
pub struct Limits {
    pub lock: Duration,
    pub delivery_limit: u16,
    pub max_locks: usize,
    /// Retry backoff: first delay and cap (zero first delay = none).
    pub backoff: Duration,
    pub backoff_max: Duration,
}

impl Limits {
    /// The wait before a record delivered `count` times may be acquired again.
    fn backoff_for(&self, count: u16) -> Duration {
        let doublings = count.saturating_sub(1).min(31) as u32;
        self.backoff.saturating_mul(1 << doublings).min(self.backoff_max)
    }
}

/// One acknowledgement batch of a ShareFetch/ShareAcknowledge request.
pub struct Ack {
    pub first: i64,
    pub last: i64,
    pub types: Vec<i8>,
}

#[derive(Clone, Debug)]
pub struct SharePartition {
    /// The partition leader epoch this state was loaded in.
    pub leader_epoch: i32,
    pub state_epoch: i32,
    start: i64,
    /// `recs[i]` is offset `start + i`.
    recs: VecDeque<Rec>,
}

impl SharePartition {
    /// From a persisted snapshot whose start offset is resolved. Nothing is acquired after a load:
    /// records some consumer held before are available again (with their delivery counts).
    pub fn load(s: &Snapshot, leader_epoch: i32) -> SharePartition {
        let mut sp = SharePartition { leader_epoch, state_epoch: s.state_epoch, start: s.start, recs: VecDeque::new() };
        for b in &s.batches {
            let st = match b.state {
                ACKNOWLEDGED => St::Acked,
                ARCHIVED => St::Archived,
                _ => St::Available,
            };
            // A malformed or out-of-order batch would corrupt the window: drop the rest.
            if b.first != sp.end() || b.last < b.first {
                tracing::warn!("share state: ignoring batches from {} (window ends at {})", b.first, sp.end());
                break;
            }
            for _ in b.first..=b.last {
                sp.recs.push_back(Rec { st, count: b.count, owner: None, until: None });
            }
        }
        sp.advance();
        sp
    }

    /// The state to persist: SPSO and every in-flight offset as runs of (state, delivery count).
    /// Acquired records are written as available with the count they were delivered with, so a
    /// crash of this leader redelivers them and still counts the delivery.
    pub fn snapshot(&self) -> Snapshot {
        let mut batches: Vec<Batch> = vec![];
        for (i, r) in self.recs.iter().enumerate() {
            let o = self.start + i as i64;
            let state = match r.st {
                St::Acked => ACKNOWLEDGED,
                St::Archived => ARCHIVED,
                St::Available | St::Acquired => AVAILABLE,
            };
            match batches.last_mut() {
                Some(b) if b.state == state && b.count == r.count => b.last = o,
                _ => batches.push(Batch { first: o, last: o, state, count: r.count }),
            }
        }
        Snapshot { state_epoch: self.state_epoch, leader_epoch: self.leader_epoch, start: self.start, batches }
    }

    pub fn start(&self) -> i64 {
        self.start
    }

    pub fn end(&self) -> i64 {
        self.start + self.recs.len() as i64
    }

    /// Where the next read of the log starts: the first available record, else the window end.
    pub fn fetch_offset(&self) -> i64 {
        self.recs.iter().position(Rec::ready).map_or(self.end(), |i| self.start + i as i64)
    }

    /// Something to deliver without new data: an available record inside the window.
    pub fn has_available(&self) -> bool {
        self.recs.iter().any(Rec::ready)
    }

    /// The log no longer has offsets below `log_start` (retention): archive what was in flight
    /// there and start at it (Kafka's archiveAvailableRecordsOnLsoMovement).
    pub fn skip_to(&mut self, log_start: i64) -> bool {
        if log_start <= self.start {
            return false;
        }
        let n = ((log_start - self.start) as usize).min(self.recs.len());
        self.recs.drain(..n);
        self.start = log_start;
        self.advance();
        true
    }

    /// Acquires records for `member` from the log batches read at `fetch_offset()`, given as
    /// (base offset, last offset). Whole batches, up to about `max_records` (a batch is never
    /// split, Kafka's soft limit). Returns the acquired ranges as (first, last, delivery count).
    pub fn acquire(
        &mut self,
        member: &Arc<str>,
        batches: &[(i64, i64)],
        max_records: usize,
        lim: &Limits,
        now: Instant,
    ) -> Vec<(i64, i64, i16)> {
        let throttle = lim.delivery_limit.div_ceil(2).max(2);
        let mut out: Vec<(i64, i64, i16)> = vec![];
        let mut taken = 0usize;
        let mut archived = false;
        let add = |out: &mut Vec<(i64, i64, i16)>, o: i64, count: u16| match out.last_mut() {
            Some((_, last, c)) if *last + 1 == o && *c == count as i16 => *last = o,
            _ => out.push((o, o, count as i16)),
        };
        let lock = |r: &mut Rec| {
            r.st = St::Acquired;
            r.count = r.count.saturating_add(1);
            r.owner = Some(member.clone());
            r.until = Some(now + lim.lock);
        };
        'batches: for &(base, last) in batches {
            if taken >= max_records {
                break;
            }
            let mut grew = false;
            // A gap between the window end and this batch (compacted away) is acquired with it;
            // the client acknowledges such offsets as GAP.
            let mut o = base.min(self.end()).max(self.start);
            while o <= last {
                let i = (o - self.start) as usize;
                if i < self.recs.len() {
                    // Already delivered `delivery_limit` times: a snapshot kept that count but
                    // not the final release (the leader crashed in between). Archive it, never
                    // deliver it once more (Kafka's limit check on the way back to AVAILABLE).
                    if self.recs[i].ready() && self.recs[i].count >= lim.delivery_limit {
                        self.set(i, St::Archived);
                        archived = true;
                        o += 1;
                        continue;
                    }
                    let r = &mut self.recs[i];
                    if r.ready() {
                        if r.count >= throttle {
                            if taken > 0 {
                                break 'batches;
                            }
                            lock(r);
                            add(&mut out, o, r.count);
                            break 'batches;
                        }
                        lock(r);
                        add(&mut out, o, r.count);
                        taken += 1;
                    }
                } else {
                    if !grew && self.recs.len() >= lim.max_locks {
                        break 'batches; // in-flight limit reached: no new batch
                    }
                    grew = true;
                    let mut r = Rec { st: St::Available, count: 0, owner: None, until: None };
                    lock(&mut r);
                    self.recs.push_back(r);
                    add(&mut out, o, 1);
                    taken += 1;
                }
                o += 1;
            }
        }
        if archived {
            self.advance();
        }
        out
    }

    /// read_committed: records of aborted transactions that `acquire` just handed to `member`
    /// are archived instead and taken out of `acquired` (Kafka's
    /// SharePartition.filterAbortedTransactionalAcquiredRecords). `aborted` are whole batches,
    /// (base offset, last offset), sorted.
    pub fn archive_aborted(
        &mut self,
        member: &str,
        acquired: Vec<(i64, i64, i16)>,
        aborted: &[(i64, i64)],
    ) -> Vec<(i64, i64, i16)> {
        if aborted.is_empty() {
            return acquired;
        }
        for &(first, last) in aborted {
            for o in first.max(self.start)..=last {
                let i = (o - self.start) as usize;
                if self.recs.get(i).is_some_and(|r| r.st == St::Acquired && r.owner.as_deref() == Some(member)) {
                    self.set(i, St::Archived);
                }
            }
        }
        let mut out = vec![];
        for (mut first, last, count) in acquired {
            for &(a, b) in aborted {
                if b < first || a > last {
                    continue;
                }
                if a > first {
                    out.push((first, a - 1, count));
                }
                first = b + 1;
            }
            if first <= last {
                out.push((first, last, count));
            }
        }
        self.advance();
        out
    }

    /// Applies one partition's acknowledgements from `member`, all or nothing (Kafka validates
    /// the batches in KafkaApis.validateAcknowledgementBatches, then SharePartition.acknowledge).
    pub fn acknowledge(&mut self, member: &str, acks: &[Ack], lim: &Limits, now: Instant) -> Result<(), i16> {
        let mut prev_end = -1;
        for a in acks {
            let n = a.last.saturating_sub(a.first).saturating_add(1);
            if a.first > a.last
                || a.first < prev_end
                || a.types.is_empty()
                || (a.types.len() > 1 && a.types.len() as i64 != n)
                || a.types.iter().any(|t| !(GAP..=REJECT).contains(t))
            {
                return Err(INVALID_REQUEST);
            }
            prev_end = a.last;
            for o in a.first.max(self.start)..=a.last {
                let owned = self
                    .recs
                    .get((o - self.start) as usize)
                    .is_some_and(|r| r.st == St::Acquired && r.owner.as_deref() == Some(member));
                if !owned {
                    return Err(INVALID_RECORD_STATE);
                }
            }
        }
        for a in acks {
            for o in a.first.max(self.start)..=a.last {
                let t = if a.types.len() == 1 { a.types[0] } else { a.types[(o - a.first) as usize] };
                let i = (o - self.start) as usize;
                match t {
                    ACCEPT => self.set(i, St::Acked),
                    RELEASE => self.make_available(i, lim, now),
                    _ => self.set(i, St::Archived), // REJECT, GAP
                }
            }
        }
        self.advance();
        Ok(())
    }

    /// Releases every record `member` holds (its share session ended). Returns whether any was.
    pub fn release(&mut self, member: &str, lim: &Limits, now: Instant) -> bool {
        self.release_where(lim, now, |r| r.owner.as_deref() == Some(member))
    }

    /// Releases records whose acquisition lock ran out. Returns whether any did.
    pub fn expire(&mut self, now: Instant, lim: &Limits) -> bool {
        self.release_where(lim, now, |r| r.until.is_some_and(|t| t <= now))
    }

    /// Records whose retry backoff ran out become acquirable. Returns whether any did.
    pub fn wake_due(&mut self, now: Instant) -> bool {
        let mut any = false;
        for r in self.recs.iter_mut().filter(|r| r.st == St::Available && r.until.is_some_and(|t| t <= now)) {
            r.until = None;
            any = true;
        }
        any
    }

    /// The earliest lock deadline or backoff end, if any.
    pub fn next_expiry(&self) -> Option<Instant> {
        self.recs.iter().filter_map(|r| r.until).min()
    }

    fn release_where(&mut self, lim: &Limits, now: Instant, f: impl Fn(&Rec) -> bool) -> bool {
        let hit: Vec<usize> =
            (0..self.recs.len()).filter(|&i| self.recs[i].st == St::Acquired && f(&self.recs[i])).collect();
        for &i in &hit {
            self.make_available(i, lim, now);
        }
        self.advance();
        !hit.is_empty()
    }

    fn set(&mut self, i: usize, st: St) {
        let r = &mut self.recs[i];
        (r.st, r.owner, r.until) = (st, None, None);
    }

    /// Back to available (after the retry backoff), or archived once delivered `delivery_limit` times.
    // Limit: the backoff is not persisted, a new partition leader redelivers at once (counts are kept)
    fn make_available(&mut self, i: usize, lim: &Limits, now: Instant) {
        let count = self.recs[i].count;
        let st = if count >= lim.delivery_limit { St::Archived } else { St::Available };
        self.set(i, st);
        let wait = lim.backoff_for(count);
        if st == St::Available && !wait.is_zero() {
            self.recs[i].until = Some(now + wait);
        }
    }

    /// Moves SPSO past leading acknowledged/archived records.
    fn advance(&mut self) {
        while self.recs.front().is_some_and(Rec::terminal) {
            self.recs.pop_front();
            self.start += 1;
        }
    }

    /// A share partition starting at `start` with nothing in flight.
    #[cfg(test)]
    pub fn new(start: i64, state_epoch: i32, leader_epoch: i32) -> SharePartition {
        SharePartition { leader_epoch, state_epoch, start, recs: VecDeque::new() }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn lim() -> Limits {
        Limits {
            lock: Duration::from_secs(30),
            delivery_limit: 5,
            max_locks: 2000,
            backoff: Duration::ZERO,
            backoff_max: Duration::ZERO,
        }
    }

    fn ack(first: i64, last: i64, t: i8) -> Ack {
        Ack { first, last, types: vec![t] }
    }

    fn m(s: &str) -> Arc<str> {
        s.into()
    }

    /// SharePartitionTest.testAcquireSingleRecord / testAcknowledgeSingleRecordBatch: acquire,
    /// accept, SPSO moves; acquired by someone else or not at all is INVALID_RECORD_STATE.
    #[test]
    fn acquire_accept_moves_spso() {
        let now = Instant::now();
        let mut sp = SharePartition::new(0, 0, 0);
        assert_eq!(sp.acquire(&m("a"), &[(0, 4)], 500, &lim(), now), vec![(0, 4, 1)]);
        assert_eq!((sp.start(), sp.end(), sp.fetch_offset()), (0, 5, 5));
        assert_eq!(sp.acknowledge("b", &[ack(0, 1, ACCEPT)], &lim(), Instant::now()), Err(INVALID_RECORD_STATE));
        assert_eq!(
            sp.acknowledge("a", &[ack(4, 5, ACCEPT)], &lim(), Instant::now()),
            Err(INVALID_RECORD_STATE),
            "5 never acquired"
        );
        sp.acknowledge("a", &[ack(0, 1, ACCEPT)], &lim(), Instant::now()).unwrap();
        assert_eq!(sp.start(), 2);
        assert_eq!(
            sp.acknowledge("a", &[ack(0, 1, ACCEPT)], &lim(), Instant::now()),
            Ok(()),
            "below SPSO: already done"
        );
        sp.acknowledge("a", &[ack(3, 4, ACCEPT)], &lim(), Instant::now()).unwrap();
        assert_eq!(sp.start(), 2, "2 still acquired");
        sp.acknowledge("a", &[ack(2, 2, ACCEPT)], &lim(), Instant::now()).unwrap();
        assert_eq!((sp.start(), sp.end()), (5, 5));
    }

    /// Request validation (KafkaApis.validateAcknowledgementBatches): bad ranges, type counts,
    /// unknown types, overlapping batches are INVALID_REQUEST and change nothing.
    #[test]
    fn invalid_acks_change_nothing() {
        let mut sp = SharePartition::new(0, 0, 0);
        sp.acquire(&m("a"), &[(0, 9)], 500, &lim(), Instant::now());
        for bad in [
            vec![ack(3, 2, ACCEPT)],
            vec![Ack { first: 0, last: 2, types: vec![1, 1] }],
            vec![Ack { first: 0, last: 0, types: vec![] }],
            vec![ack(0, 0, 4)], // RENEW needs v2
            vec![ack(4, 6, ACCEPT), ack(0, 1, ACCEPT)],
        ] {
            assert_eq!(sp.acknowledge("a", &bad, &lim(), Instant::now()), Err(INVALID_REQUEST));
        }
        // One bad batch fails the partition: the good one before it is not applied.
        assert_eq!(
            sp.acknowledge("a", &[ack(0, 0, ACCEPT), ack(5, 12, ACCEPT)], &lim(), Instant::now()),
            Err(INVALID_RECORD_STATE)
        );
        assert_eq!(sp.start(), 0);
    }

    /// ACCEPT, RELEASE, REJECT and GAP per offset in one batch: released records are delivered
    /// again (count 2), rejected/gap ones never.
    #[test]
    fn ack_types() {
        let now = Instant::now();
        let mut sp = SharePartition::new(10, 0, 0);
        sp.acquire(&m("a"), &[(10, 13)], 500, &lim(), now);
        sp.acknowledge(
            "a",
            &[Ack { first: 10, last: 13, types: vec![ACCEPT, RELEASE, REJECT, GAP] }],
            &lim(),
            Instant::now(),
        )
        .unwrap();
        assert_eq!((sp.start(), sp.end(), sp.fetch_offset()), (11, 14, 11));
        assert!(sp.has_available());
        assert_eq!(sp.acquire(&m("b"), &[(10, 13)], 500, &lim(), now), vec![(11, 11, 2)]);
        sp.acknowledge("b", &[ack(11, 11, ACCEPT)], &lim(), Instant::now()).unwrap();
        assert_eq!((sp.start(), sp.end()), (14, 14));
    }

    /// SharePartitionTest.testAcquisitionLockOnTimeout*: an expired lock makes the records
    /// available again; the old holder can no longer acknowledge them.
    #[test]
    fn lock_expiry_redelivers() {
        let t0 = Instant::now();
        let mut sp = SharePartition::new(0, 0, 0);
        sp.acquire(&m("a"), &[(0, 2)], 500, &lim(), t0);
        assert_eq!(sp.next_expiry(), Some(t0 + lim().lock));
        assert!(!sp.expire(t0 + Duration::from_secs(29), &lim()));
        assert!(sp.expire(t0 + Duration::from_secs(30), &lim()));
        assert_eq!(sp.acknowledge("a", &[ack(0, 2, ACCEPT)], &lim(), Instant::now()), Err(INVALID_RECORD_STATE));
        assert_eq!(sp.acquire(&m("b"), &[(0, 2)], 500, &lim(), t0), vec![(0, 2, 2)]);
        // A member whose session ends releases what it holds.
        assert!(sp.release("b", &lim(), Instant::now()));
        assert!(!sp.release("b", &lim(), Instant::now()));
        assert_eq!(sp.fetch_offset(), 0);
    }

    /// Retry backoff (VayuMQ): a released or timed-out record waits backoff * 2^(count-1), capped,
    /// before it can be acquired again; records behind it are not held up; the delivery limit
    /// still archives.
    #[test]
    fn retry_backoff_delays_redelivery() {
        let slow = Limits { backoff: Duration::from_secs(1), backoff_max: Duration::from_secs(3), ..lim() };
        let t0 = Instant::now();
        let s = |n: u64| t0 + Duration::from_millis(n);
        let mut sp = SharePartition::new(0, 0, 0);
        assert_eq!(sp.acquire(&m("a"), &[(0, 1)], 10, &slow, s(0)), vec![(0, 1, 1)]);
        sp.acknowledge("a", &[ack(0, 0, RELEASE)], &slow, s(0)).unwrap(); // 1st failure: 1 s
        assert!(!sp.has_available());
        assert_eq!(sp.fetch_offset(), 2);
        assert_eq!(sp.next_expiry(), Some(s(1000))); // offset 0's backoff, before offset 1's lock
        assert!(!sp.wake_due(s(999)));
        assert!(sp.wake_due(s(1000)));
        assert_eq!(sp.fetch_offset(), 0);
        assert_eq!(sp.acquire(&m("a"), &[(0, 0)], 10, &slow, s(1000)), vec![(0, 0, 2)]);
        // 2nd failure, a lock expiry this time: 2 s; the 3rd would be 4 s, capped at 3.
        assert!(sp.expire(s(1000) + slow.lock, &slow));
        assert_eq!(slow.backoff_for(2), Duration::from_secs(2));
        assert_eq!(slow.backoff_for(3), Duration::from_secs(3));
        assert_eq!(slow.backoff_for(40), Duration::from_secs(3));
        assert!(!sp.has_available());
        // No backoff configured: Kafka's behaviour, available at once.
        let mut sp = SharePartition::new(0, 0, 0);
        sp.acquire(&m("a"), &[(0, 0)], 10, &lim(), s(0));
        sp.acknowledge("a", &[ack(0, 0, RELEASE)], &lim(), s(0)).unwrap();
        assert!(sp.has_available());
    }

    /// SharePartitionTest.testAcquisitionLockTimeoutForBatchesPastDeliveryCount /
    /// testReleaseAcquiredRecordsBatchesPastDeliveryCount: after `delivery_limit` deliveries a
    /// released or expired record is archived, and the SPSO moves past it. With the default
    /// limit 5, a record already delivered 3 times (>= ceil(5/2)) comes on its own.
    #[test]
    fn delivery_limit_archives() {
        let t = Instant::now();
        // Released by the consumer every time: archived on the 5th release.
        let mut sp = SharePartition::new(0, 0, 0);
        for n in 1..=5 {
            assert_eq!(sp.acquire(&m("a"), &[(0, 0)], 500, &lim(), t), vec![(0, 0, n)], "delivery {n}");
            sp.acknowledge("a", &[ack(0, 0, RELEASE)], &lim(), Instant::now()).unwrap();
        }
        assert_eq!((sp.start(), sp.end()), (1, 1), "archived after 5 deliveries");
        assert!(sp.acquire(&m("a"), &[(0, 0)], 500, &lim(), t).is_empty());
        // The consumer crashes every time (lock expiry): the same.
        let mut sp = SharePartition::new(0, 0, 0);
        for n in 1..=5 {
            assert_eq!(sp.acquire(&m("a"), &[(0, 0)], 500, &lim(), t), vec![(0, 0, n)]);
            assert!(sp.expire(t + lim().lock, &lim()));
        }
        assert_eq!(sp.start(), 1);
        // Delivered 3 times (>= ceil(5/2)): each record comes alone.
        let mut sp = SharePartition::new(0, 0, 0);
        for _ in 0..3 {
            sp.acquire(&m("a"), &[(0, 1)], 500, &lim(), t);
            sp.acknowledge("a", &[ack(0, 1, RELEASE)], &lim(), Instant::now()).unwrap();
        }
        assert_eq!(sp.acquire(&m("a"), &[(0, 1)], 500, &lim(), t), vec![(0, 0, 4)]);
        assert_eq!(sp.acquire(&m("b"), &[(0, 1)], 500, &lim(), t), vec![(1, 1, 4)]);
    }

    /// The leader crashes during the 5th delivery after a snapshot (taken for another record's
    /// ack) recorded count 5: the next leader must archive the record, not deliver it a 6th time.
    #[test]
    fn delivery_limit_holds_across_a_reload() {
        let t = Instant::now();
        let mut sp = SharePartition::new(0, 0, 0);
        for _ in 1..=4 {
            sp.acquire(&m("a"), &[(0, 1)], 1, &lim(), t);
            sp.acknowledge("a", &[ack(0, 0, RELEASE)], &lim(), t).unwrap();
        }
        assert_eq!(sp.acquire(&m("a"), &[(0, 0)], 500, &lim(), t), vec![(0, 0, 5)]);
        let reloaded = SharePartition::load(&sp.snapshot(), 1);
        let mut sp = reloaded;
        let got = sp.acquire(&m("b"), &[(0, 1)], 500, &lim(), t);
        assert!(got.iter().all(|&(first, _, _)| first > 0), "record 0 delivered again: {got:?}");
        assert_eq!(sp.start(), 1, "record 0 archived");
    }

    /// Max in-flight records (share.partition.max.record.locks): no new batch once the window is
    /// full, but a batch that starts below the limit is taken whole; available records inside
    /// the window are still delivered.
    #[test]
    fn in_flight_limit() {
        let lim = Limits { max_locks: 10, ..lim() };
        let t = Instant::now();
        let mut sp = SharePartition::new(0, 0, 0);
        assert_eq!(sp.acquire(&m("a"), &[(0, 7), (8, 15), (16, 20)], 500, &lim, t), vec![(0, 15, 1)]);
        assert!(sp.acquire(&m("b"), &[(16, 20)], 500, &lim, t).is_empty());
        sp.acknowledge("a", &[ack(3, 3, RELEASE)], &lim, Instant::now()).unwrap();
        assert_eq!(sp.acquire(&m("b"), &[(0, 7), (8, 15), (16, 20)], 500, &lim, t), vec![(3, 3, 2)]);
        sp.acknowledge("a", &[ack(0, 2, ACCEPT), ack(4, 15, ACCEPT)], &lim, Instant::now()).unwrap();
        sp.acknowledge("b", &[ack(3, 3, ACCEPT)], &lim, Instant::now()).unwrap();
        assert_eq!(sp.acquire(&m("b"), &[(16, 20)], 500, &lim, t), vec![(16, 20, 1)]);
        // max_records is a soft limit at batch boundaries.
        let mut sp = SharePartition::new(0, 0, 0);
        assert_eq!(sp.acquire(&m("a"), &[(0, 4), (5, 9)], 3, &lim, t), vec![(0, 4, 1)]);
    }

    /// Snapshots persist SPSO, terminal states and delivery counts; a load forgets who held
    /// what (redelivery after a leader change), and gaps/out-of-order batches are refused.
    #[test]
    fn snapshot_round_trip() {
        let t = Instant::now();
        let mut sp = SharePartition::new(0, 3, 1);
        sp.acquire(&m("a"), &[(0, 9)], 500, &lim(), t);
        sp.acknowledge("a", &[ack(0, 1, ACCEPT), ack(3, 3, REJECT), ack(5, 6, RELEASE)], &lim(), Instant::now())
            .unwrap();
        let s = sp.snapshot();
        assert_eq!(s.start, 2);
        assert_eq!(
            s.batches,
            vec![
                Batch { first: 2, last: 2, state: AVAILABLE, count: 1 },
                Batch { first: 3, last: 3, state: ARCHIVED, count: 1 },
                Batch { first: 4, last: 9, state: AVAILABLE, count: 1 },
            ]
        );
        let mut back = SharePartition::load(&s, 2);
        assert_eq!((back.start(), back.end(), back.state_epoch, back.leader_epoch), (2, 10, 3, 2));
        assert_eq!(back.acknowledge("a", &[ack(2, 2, ACCEPT)], &lim(), Instant::now()), Err(INVALID_RECORD_STATE));
        assert_eq!(back.acquire(&m("b"), &[(0, 9)], 500, &lim(), t), vec![(2, 2, 2), (4, 9, 2)]);
        let bad = Snapshot { start: 0, batches: vec![Batch { first: 1, last: 2, state: AVAILABLE, count: 1 }], ..s };
        assert_eq!(SharePartition::load(&bad, 0).end(), 0);
    }

    /// Retention removed records below SPSO's window: they are archived and SPSO jumps.
    #[test]
    fn skip_to_log_start() {
        let mut sp = SharePartition::new(0, 0, 0);
        sp.acquire(&m("a"), &[(0, 9)], 500, &lim(), Instant::now());
        assert!(sp.skip_to(4));
        assert_eq!((sp.start(), sp.end()), (4, 10));
        assert!(sp.skip_to(20));
        assert_eq!((sp.start(), sp.end()), (20, 20));
        assert!(!sp.skip_to(5));
    }

    /// read_committed: an aborted transaction's batch is archived, not delivered; the batches
    /// around it are (SharePartitionTest.testAcquireWithAbortedTransactions*-style).
    #[test]
    fn aborted_batches_archived() {
        let mut sp = SharePartition::new(0, 0, 0);
        let got = sp.acquire(&m("a"), &[(0, 2), (3, 5), (6, 6), (7, 9)], 500, &lim(), Instant::now());
        assert_eq!(got, vec![(0, 9, 1)]);
        let got = sp.archive_aborted("a", got, &[(3, 5), (7, 9)]);
        assert_eq!(got, vec![(0, 2, 1), (6, 6, 1)]);
        sp.acknowledge("a", &[ack(0, 2, ACCEPT), ack(6, 6, ACCEPT)], &lim(), Instant::now()).unwrap();
        assert_eq!((sp.start(), sp.end()), (10, 10), "archived records count as done");
        assert_eq!(sp.acknowledge("a", &[ack(3, 3, ACCEPT)], &lim(), Instant::now()), Ok(()), "below SPSO");
        // Only this member's fresh acquisitions are touched.
        let mut sp = SharePartition::new(0, 0, 0);
        let got = sp.acquire(&m("a"), &[(0, 1)], 500, &lim(), Instant::now());
        assert_eq!(sp.archive_aborted("b", got.clone(), &[]), got);
        sp.archive_aborted("b", vec![], &[(0, 1)]);
        assert_eq!(sp.start(), 0);
    }

    /// A compacted gap between the window end and the next batch is acquired with it.
    #[test]
    fn gap_before_batch() {
        let mut sp = SharePartition::new(0, 0, 0);
        assert_eq!(sp.acquire(&m("a"), &[(3, 5)], 500, &lim(), Instant::now()), vec![(0, 5, 1)]);
    }
}
