// SPDX-License-Identifier: AGPL-3.0-only
// Copyright (c) 2026 Cubiconix Technologies Private Limited

//! The transaction state machine of one transactional id: pure functions from the current
//! metadata and a request to the metadata to write next (or an error), no I/O. Kafka
//! equivalents: `TransactionMetadata` (prepareIncrementProducerEpoch, prepareProducerIdRotation,
//! prepareFenceProducerEpoch, prepareAddPartitions, prepareAbortOrCommit, prepareComplete),
//! `TransactionState` and the checks in `TransactionCoordinator` (handleInitProducerId,
//! handleAddPartitionsToTransaction, handleVerifyPartitionsInTransaction, endTransaction for
//! transactions V1 and V2).
//!
//! Not done: two-phase commit (KIP-939, InitProducerId keepPreparedTxn and the next producer
//! epoch); InitProducerId is advertised up to v5 so clients never ask for it.

use std::collections::BTreeSet;

use serde::{Deserialize, Serialize};

pub const NOT_COORDINATOR: i16 = 16;
pub const INVALID_PRODUCER_EPOCH: i16 = 47;
pub const INVALID_TXN_STATE: i16 = 48;
pub const INVALID_PRODUCER_ID_MAPPING: i16 = 49;
pub const CONCURRENT_TRANSACTIONS: i16 = 51;
pub const PRODUCER_FENCED: i16 = 90;
pub const TRANSACTION_ABORTABLE: i16 = 124;

/// TransactionState, with Kafka's names (DescribeTransactions / ListTransactions show them).
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum State {
    Empty,
    Ongoing,
    PrepareCommit,
    PrepareAbort,
    CompleteCommit,
    CompleteAbort,
    Dead,
}

impl State {
    pub fn name(self) -> &'static str {
        match self {
            State::Empty => "Empty",
            State::Ongoing => "Ongoing",
            State::PrepareCommit => "PrepareCommit",
            State::PrepareAbort => "PrepareAbort",
            State::CompleteCommit => "CompleteCommit",
            State::CompleteAbort => "CompleteAbort",
            State::Dead => "Dead",
        }
    }
    pub const ALL: [State; 7] = [
        State::Empty,
        State::Ongoing,
        State::PrepareCommit,
        State::PrepareAbort,
        State::CompleteCommit,
        State::CompleteAbort,
        State::Dead,
    ];
    fn prepare(self) -> bool {
        matches!(self, State::PrepareCommit | State::PrepareAbort)
    }
    fn complete(self) -> bool {
        matches!(self, State::CompleteCommit | State::CompleteAbort)
    }
    /// Idle: no transaction in flight (Kafka: expiration allowed in these states).
    pub fn idle(self) -> bool {
        matches!(self, State::Empty | State::CompleteCommit | State::CompleteAbort | State::Dead)
    }
}

/// TransactionMetadata as stored in the transaction log (Kafka's TransactionLogValue).
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct TxnMeta {
    pub pid: i64,
    /// The producer id before the last rotation (-1 none).
    pub prev_pid: i64,
    /// TV2: the producer id to rotate to when this transaction completes (-1 none).
    pub next_pid: i64,
    pub epoch: i16,
    /// The epoch before the last bump (-1 none), to recognize a retried InitProducerId / EndTxn.
    pub last_epoch: i16,
    pub timeout_ms: i32,
    pub state: State,
    pub partitions: BTreeSet<(String, i32)>,
    /// When the transaction started (-1 none), ms.
    pub start_ms: i64,
    pub update_ms: i64,
    /// Transactions V2 (KIP-890): the client bumps the epoch on every EndTxn.
    pub tv2: bool,
}

/// isEpochExhausted: rotate the producer id instead of bumping further.
pub fn exhausted(epoch: i16) -> bool {
    epoch >= i16::MAX - 1
}

impl TxnMeta {
    /// A transactional id seen for the first time (epoch -1: the first bump gives 0).
    pub fn new(pid: i64, now: i64) -> TxnMeta {
        TxnMeta {
            pid,
            prev_pid: -1,
            next_pid: -1,
            epoch: -1,
            last_epoch: -1,
            timeout_ms: 0,
            state: State::Empty,
            partitions: BTreeSet::new(),
            start_ms: -1,
            update_ms: now,
            tv2: false,
        }
    }

    fn reset(&self, timeout_ms: i32, now: i64) -> TxnMeta {
        TxnMeta {
            timeout_ms,
            state: State::Empty,
            partitions: BTreeSet::new(),
            start_ms: -1,
            update_ms: now,
            ..self.clone()
        }
    }
}

pub enum Init {
    /// Write this (Empty, bumped epoch or new producer id) and return its id and epoch.
    Ready(TxnMeta),
    /// A transaction is open: write this abort (with a fencing epoch), then answer
    /// CONCURRENT_TRANSACTIONS so the client retries once it completed.
    Fence(TxnMeta),
}

/// handleInitProducerId for an existing transactional id. `expected`: the producer id and epoch
/// the client had (KIP-360), `new_pid` allocates a producer id when the epoch is exhausted.
pub fn init(
    m: &TxnMeta,
    expected: Option<(i64, i16)>,
    timeout_ms: i32,
    now: i64,
    new_pid: impl FnOnce() -> Result<i64, i16>,
) -> Result<Init, i16> {
    if m.state.prepare() {
        return Err(CONCURRENT_TRANSACTIONS);
    }
    // isValidProducerId: a client that names its old producer must still own the id.
    if let Some((pid, epoch)) = expected
        && !(m.epoch == -1 || pid == m.pid || (pid == m.prev_pid && exhausted(epoch)))
    {
        return Err(PRODUCER_FENCED);
    }
    if m.state == State::Ongoing {
        return Ok(Init::Fence(fence_abort(m, now)));
    }
    if exhausted(m.epoch) {
        // prepareProducerIdRotation
        let mut n = m.reset(timeout_ms, now);
        (n.prev_pid, n.pid, n.epoch) = (m.pid, new_pid()?, 0);
        n.last_epoch = if expected.is_some() { m.epoch } else { -1 };
        return Ok(Init::Ready(n));
    }
    // prepareIncrementProducerEpoch
    let mut n = m.reset(timeout_ms, now);
    match expected.map(|e| e.1) {
        None => (n.epoch, n.last_epoch) = (m.epoch + 1, -1),
        Some(e) if m.epoch == -1 || e == m.epoch => (n.epoch, n.last_epoch) = (m.epoch + 1, m.epoch),
        Some(e) if e == m.last_epoch => {} // a retry of a bump that succeeded
        Some(_) => return Err(PRODUCER_FENCED),
    }
    Ok(Init::Ready(n))
}

/// prepareFenceProducerEpoch + an abort not from the client (InitProducerId on an open
/// transaction, or its timeout): the epoch goes up so the old producer is fenced everywhere,
/// the markers carry it.
// Limit: no producer id rotation when the fenced epoch is exhausted (needs 32766 fences of one id)
pub fn fence_abort(m: &TxnMeta, now: i64) -> TxnMeta {
    TxnMeta {
        epoch: if m.epoch < i16::MAX { m.epoch + 1 } else { m.epoch },
        last_epoch: -1,
        state: State::PrepareAbort,
        update_ms: now,
        ..m.clone()
    }
}

fn check_producer(m: &TxnMeta, pid: i64, epoch: i16) -> Result<(), i16> {
    if pid != m.pid {
        return Err(INVALID_PRODUCER_ID_MAPPING);
    }
    if epoch != m.epoch {
        return Err(PRODUCER_FENCED);
    }
    if m.state.prepare() {
        return Err(CONCURRENT_TRANSACTIONS);
    }
    Ok(())
}

/// handleAddPartitionsToTransaction: the metadata to write, or None when every partition is
/// already in the open transaction.
pub fn add_partitions(
    m: &TxnMeta,
    pid: i64,
    epoch: i16,
    parts: &[(String, i32)],
    tv2: bool,
    now: i64,
) -> Result<Option<TxnMeta>, i16> {
    check_producer(m, pid, epoch)?;
    if m.state == State::Ongoing && parts.iter().all(|p| m.partitions.contains(p)) {
        return Ok(None);
    }
    let mut n = m.clone();
    if m.state != State::Ongoing {
        n.start_ms = now;
    }
    n.partitions.extend(parts.iter().cloned());
    (n.state, n.update_ms, n.tv2) = (State::Ongoing, now, tv2);
    Ok(Some(n))
}

/// handleVerifyPartitionsInTransaction (AddPartitionsToTxn v4+ verify only): per partition 0
/// when it is in the open transaction, else TRANSACTION_ABORTABLE.
pub fn verify(m: &TxnMeta, pid: i64, epoch: i16, parts: &[(String, i32)]) -> Vec<i16> {
    match check_producer(m, pid, epoch) {
        Err(code) => vec![code; parts.len()],
        Ok(()) => parts
            .iter()
            .map(|p| if m.state == State::Ongoing && m.partitions.contains(p) { 0 } else { TRANSACTION_ABORTABLE })
            .collect(),
    }
}

pub enum End {
    /// Nothing to write: a retry of the EndTxn that completed the transaction. Answer with this
    /// producer id and epoch.
    Done(i64, i16),
    /// Write this PrepareCommit / PrepareAbort, answer, then send the markers.
    Prepare(TxnMeta),
}

/// prepareAbortOrCommit. TV2 bumps the epoch (fencing the transaction's own producer epoch on
/// every partition through the markers) and, when it is exhausted, picks the next producer id.
fn prepare_end(m: &TxnMeta, commit: bool, tv2: bool, now: i64, no_partition: bool, next_pid: i64) -> TxnMeta {
    let mut n = m.clone();
    n.state = if commit { State::PrepareCommit } else { State::PrepareAbort };
    if tv2 {
        if !(m.epoch == i16::MAX && !commit) {
            n.epoch = m.epoch + 1;
        }
        n.last_epoch = m.epoch;
    }
    if no_partition {
        n.start_ms = now;
    }
    (n.next_pid, n.update_ms, n.tv2) = (next_pid, now, tv2);
    n
}

/// EndTxn (TransactionCoordinator.endTransactionWithTV1 / endTransaction for TV2), from a
/// client. `new_pid` allocates the next producer id when a TV2 epoch is exhausted.
pub fn end(
    m: &TxnMeta,
    pid: i64,
    epoch: i16,
    commit: bool,
    tv2: bool,
    now: i64,
    new_pid: impl FnOnce() -> Result<i64, i16>,
) -> Result<End, i16> {
    use State::*;
    if !tv2 {
        if pid != m.pid {
            return Err(INVALID_PRODUCER_ID_MAPPING);
        }
        if epoch != m.epoch {
            return Err(PRODUCER_FENCED);
        }
        return match (m.state, commit) {
            (Ongoing, _) => Ok(End::Prepare(prepare_end(m, commit, false, now, false, -1))),
            (CompleteCommit, true) | (CompleteAbort, false) => Ok(End::Done(-1, -1)),
            (PrepareCommit, true) | (PrepareAbort, false) => Err(CONCURRENT_TRANSACTIONS),
            _ => Err(INVALID_TXN_STATE),
        };
    }
    if m.state.prepare() {
        return Err(CONCURRENT_TRANSACTIONS);
    }
    let complete = m.state.complete();
    let retry_overflow = complete && pid != -1 && m.prev_pid == pid && epoch == i16::MAX - 1 && m.epoch == 0;
    let retry_bump = complete && m.epoch as i32 == epoch as i32 + 1;
    let valid_epoch = if complete { retry_bump || retry_overflow || epoch == m.epoch } else { epoch == m.epoch };
    if m.pid != pid && !retry_overflow {
        return Err(INVALID_PRODUCER_ID_MAPPING);
    }
    if !valid_epoch {
        return Err(PRODUCER_FENCED);
    }
    let retry = retry_bump || retry_overflow;
    let prepare = |commit: bool, no_partition: bool| -> Result<End, i16> {
        let next = if exhausted(m.epoch) { new_pid()? } else { -1 };
        Ok(End::Prepare(prepare_end(m, commit, true, now, no_partition, next)))
    };
    match (m.state, commit) {
        (Ongoing, _) => prepare(commit, false),
        (CompleteCommit, true) | (CompleteAbort, false) if retry => Ok(End::Done(m.pid, m.epoch)),
        (CompleteCommit, false) if retry => Err(INVALID_TXN_STATE),
        (CompleteAbort, true) if retry => Err(PRODUCER_FENCED),
        // An empty transaction (no partition added since the last EndTxn): just bump.
        _ => prepare(commit, true),
    }
}

/// The (producer id, epoch) an EndTxn that wrote `n` answers with (TV2: what the client uses next).
pub fn end_reply(n: &TxnMeta) -> (i64, i16) {
    if n.next_pid >= 0 { (n.next_pid, 0) } else { (n.pid, n.epoch) }
}

/// prepareComplete: every marker is written.
pub fn complete(m: &TxnMeta, now: i64) -> TxnMeta {
    let mut n = m.clone();
    n.state = if m.state == State::PrepareCommit { State::CompleteCommit } else { State::CompleteAbort };
    n.prev_pid = m.pid;
    if m.tv2 && m.next_pid >= 0 {
        (n.pid, n.epoch) = (m.next_pid, 0);
    }
    n.next_pid = -1;
    n.partitions.clear();
    n.update_ms = now;
    n
}

#[cfg(test)]
mod tests {
    use super::*;

    fn p(t: &str, i: i32) -> (String, i32) {
        (t.to_string(), i)
    }

    fn ready(r: Result<Init, i16>) -> TxnMeta {
        match r {
            Ok(Init::Ready(m)) => m,
            Ok(Init::Fence(_)) => panic!("fenced"),
            Err(e) => panic!("error {e}"),
        }
    }

    fn prepared(r: Result<End, i16>) -> TxnMeta {
        match r {
            Ok(End::Prepare(m)) => m,
            Ok(End::Done(..)) => panic!("no write"),
            Err(e) => panic!("error {e}"),
        }
    }

    /// TransactionCoordinatorTest: init, add, commit, complete; then a second init bumps the epoch.
    #[test]
    fn tv1_commit_cycle() {
        let m = ready(init(&TxnMeta::new(7, 0), None, 60_000, 1, || Ok(99)));
        assert_eq!((m.pid, m.epoch, m.state), (7, 0, State::Empty));
        let m = add_partitions(&m, 7, 0, &[p("a", 0), p("a", 1)], false, 5).unwrap().unwrap();
        assert_eq!((m.state, m.start_ms, m.partitions.len()), (State::Ongoing, 5, 2));
        assert_eq!(add_partitions(&m, 7, 0, &[p("a", 1)], false, 6), Ok(None));
        assert_eq!(add_partitions(&m, 7, 1, &[p("b", 0)], false, 6), Err(PRODUCER_FENCED));
        assert_eq!(add_partitions(&m, 8, 0, &[p("b", 0)], false, 6), Err(INVALID_PRODUCER_ID_MAPPING));
        assert_eq!(verify(&m, 7, 0, &[p("a", 0), p("z", 0)]), vec![0, TRANSACTION_ABORTABLE]);
        let pc = prepared(end(&m, 7, 0, true, false, 9, || Ok(99)));
        assert_eq!((pc.state, pc.epoch), (State::PrepareCommit, 0));
        assert_eq!(add_partitions(&pc, 7, 0, &[p("a", 0)], false, 9), Err(CONCURRENT_TRANSACTIONS));
        assert!(matches!(end(&pc, 7, 0, true, false, 9, || Ok(99)), Err(CONCURRENT_TRANSACTIONS)));
        assert!(matches!(init(&pc, None, 1, 9, || Ok(99)), Err(CONCURRENT_TRANSACTIONS)));
        let cc = complete(&pc, 10);
        assert_eq!((cc.state, cc.partitions.len(), cc.epoch), (State::CompleteCommit, 0, 0));
        assert!(matches!(end(&cc, 7, 0, true, false, 11, || Ok(99)), Ok(End::Done(..)))); // a retry
        assert!(matches!(end(&cc, 7, 0, false, false, 11, || Ok(99)), Err(INVALID_TXN_STATE)));
        let again = ready(init(&cc, None, 60_000, 12, || Ok(99)));
        assert_eq!((again.pid, again.epoch), (7, 1));
    }

    /// KIP-360: InitProducerId with the producer's current id and epoch bumps it; repeating that
    /// call (a lost reply) returns the same epoch; an older epoch is fenced.
    #[test]
    fn kip360_recovery() {
        let m = ready(init(&TxnMeta::new(7, 0), None, 1, 0, || Ok(99)));
        let m = ready(init(&m, None, 1, 0, || Ok(99))); // epoch 1, last -1
        let b = ready(init(&m, Some((7, 1)), 1, 0, || Ok(99)));
        assert_eq!((b.epoch, b.last_epoch), (2, 1));
        let retry = ready(init(&b, Some((7, 1)), 1, 0, || Ok(99)));
        assert_eq!((retry.epoch, retry.last_epoch), (2, 1));
        assert!(matches!(init(&b, Some((7, 0)), 1, 0, || Ok(99)), Err(PRODUCER_FENCED)));
        assert!(matches!(init(&b, Some((5, 2)), 1, 0, || Ok(99)), Err(PRODUCER_FENCED)));
        // An exhausted epoch rotates the producer id; the old id may still retry once.
        let old = TxnMeta { epoch: i16::MAX - 1, ..b.clone() };
        let r = ready(init(&old, Some((7, i16::MAX - 1)), 1, 0, || Ok(42)));
        assert_eq!((r.pid, r.epoch, r.prev_pid, r.last_epoch), (42, 0, 7, i16::MAX - 1));
        let r2 = ready(init(&r, Some((7, i16::MAX - 1)), 1, 0, || Ok(43)));
        assert_eq!((r2.pid, r2.epoch), (42, 0));
    }

    /// An InitProducerId while a transaction is open fences the producer and aborts it.
    #[test]
    fn init_fences_open_transaction() {
        let m = ready(init(&TxnMeta::new(7, 0), None, 1, 0, || Ok(99)));
        let m = add_partitions(&m, 7, 0, &[p("a", 0)], false, 1).unwrap().unwrap();
        let Ok(Init::Fence(f)) = init(&m, None, 1, 2, || Ok(99)) else { panic!("expected a fence") };
        assert_eq!((f.state, f.epoch, f.partitions.len()), (State::PrepareAbort, 1, 1));
        assert!(matches!(end(&f, 7, 0, true, false, 3, || Ok(99)), Err(PRODUCER_FENCED)));
        let done = complete(&f, 4);
        assert_eq!((done.state, done.epoch), (State::CompleteAbort, 1));
    }

    /// TV2 (KIP-890): every EndTxn bumps the epoch, the reply carries it, retries are recognized,
    /// an EndTxn with no partitions is an empty transaction, and epoch exhaustion rotates the id.
    #[test]
    fn tv2_epoch_bump() {
        let m = ready(init(&TxnMeta::new(7, 0), None, 1, 0, || Ok(99)));
        let m = add_partitions(&m, 7, 0, &[p("a", 0)], true, 1).unwrap().unwrap();
        let pc = prepared(end(&m, 7, 0, true, true, 2, || Ok(99)));
        assert_eq!((pc.epoch, pc.last_epoch, end_reply(&pc)), (1, 0, (7, 1)));
        let cc = complete(&pc, 3);
        assert_eq!((cc.state, cc.epoch), (State::CompleteCommit, 1));
        assert!(matches!(end(&cc, 7, 0, true, true, 4, || Ok(99)), Ok(End::Done(7, 1)))); // retry
        assert!(matches!(end(&cc, 7, 0, false, true, 4, || Ok(99)), Err(INVALID_TXN_STATE)));
        let empty = prepared(end(&cc, 7, 1, false, true, 5, || Ok(99)));
        assert_eq!((empty.state, empty.epoch, empty.partitions.len()), (State::PrepareAbort, 2, 0));
        let ca = complete(&empty, 6);
        assert!(matches!(end(&ca, 7, 1, true, true, 7, || Ok(99)), Err(PRODUCER_FENCED)));
        assert!(matches!(end(&ca, 7, 0, true, true, 7, || Ok(99)), Err(PRODUCER_FENCED)));
        // The next transaction uses epoch 2.
        let next = add_partitions(&ca, 7, 2, &[p("a", 0)], true, 8).unwrap().unwrap();
        assert_eq!(next.start_ms, 8);
        // Exhausted: the commit moves to a new producer id with epoch 0.
        let old = TxnMeta { epoch: i16::MAX - 1, ..next };
        let pc = prepared(end(&old, 7, i16::MAX - 1, true, true, 9, || Ok(42)));
        assert_eq!((pc.epoch, end_reply(&pc)), (i16::MAX, (42, 0)));
        let cc = complete(&pc, 10);
        assert_eq!((cc.pid, cc.epoch, cc.prev_pid), (42, 0, 7));
        assert!(matches!(end(&cc, 7, i16::MAX - 1, true, true, 11, || Ok(1)), Ok(End::Done(42, 0))));
    }

    /// The state names Kafka tools print and filter on.
    #[test]
    fn state_names() {
        let names: Vec<_> = State::ALL.iter().map(|s| s.name()).collect();
        assert_eq!(names.join(","), "Empty,Ongoing,PrepareCommit,PrepareAbort,CompleteCommit,CompleteAbort,Dead");
        assert!(State::CompleteAbort.idle() && !State::Ongoing.idle() && !State::PrepareAbort.idle());
    }
}
