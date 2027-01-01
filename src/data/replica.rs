// SPDX-License-Identifier: AGPL-3.0-only
// Copyright (c) 2026 The VayuMQ Authors

//! Replication inside one partition log. Kafka equivalents: `Partition` (leader/follower state,
//! `updateFollowerFetchState`, `maybeIncrementLeaderHW`, `maybeExpandIsr`, `getOutOfSyncReplicas`,
//! `checkEnoughReplicasReachOffset`, `readRecords` with the diverging-epoch check),
//! `LeaderEpochFileCache` (the epoch cache and `endOffsetFor`) and the follower side of
//! `AbstractFetcherThread` (`truncationOffset`). Who fetches from whom, and when roles change,
//! is decided in `cluster.rs`; this file owns what happens to the log.
//!
//! - Leader: stamps its leader epoch into each batch, tracks every follower's log end offset from
//!   its fetches and moves the high watermark to the lowest offset durable on every in-sync
//!   replica, and only while the ISR has at least min.insync.replicas members (Kafka 4, KIP-966).
//!   acks=all waits for the high watermark.
//!   ListOffsets and ISR expansion use the log end when this process became leader, even if
//!   the persisted epoch began earlier (Partition.leaderEpochStartOffsetOpt).
//! - Follower: appends the leader's batches unchanged (offsets and epochs kept), fsyncs them before
//!   its next fetch reports them (so the high watermark means "fsynced on every in-sync replica"),
//!   and truncates to the point where its log diverges from the leader's (KIP-101, KIP-279,
//!   KIP-320: the leader names it in the fetch reply).
//!
//! Invariant: a follower's fetch offset is its durable log end, so `hw` never counts data that a
//! replica could still lose in a crash. With flush.messages above 1 (`LogConfig::ack_before_fsync`)
//! "durable" means written, and the fsync follows (docs/replication.md, "Acknowledging before fsync").

use std::time::Instant;

use serde::{Deserialize, Serialize};

use super::*;

pub const NOT_LEADER_OR_FOLLOWER: i16 = 6;
pub const REQUEST_TIMED_OUT: i16 = 7;
pub const NOT_ENOUGH_REPLICAS: i16 = 19;
pub const NOT_ENOUGH_REPLICAS_AFTER_APPEND: i16 = 20;
pub const FENCED_LEADER_EPOCH: i16 = 74;
pub const UNKNOWN_LEADER_EPOCH: i16 = 75;
const INELIGIBLE_REPLICA: i16 = 107;

/// A follower drops out of the ISR when it has not caught up to the leader's log end for this
/// long (Kafka replica.lag.time.max.ms, default 30 s). Dead brokers leave sooner: the controller
/// fences them after its session timeout.
// Limit: fixed 10 s, a topic/broker setting if someone needs to tune it
pub const REPLICA_LAG_MAX: Duration = Duration::from_secs(10);
/// An ISR change proposed to the controller and not seen in metadata yet is retried after this.
pub(super) const ALTER_RETRY: Duration = Duration::from_secs(5);
/// A follower joins the ISR only on a fetch at most this old (a live one long-polls every 0.5 s).
pub(super) const JOIN_FETCH_AGE: Duration = Duration::from_secs(2);
const EPOCHS: &str = "leader-epoch-checkpoint";
/// Last known high watermark of every replicated partition (Kafka's replication-offset-checkpoint).
const HW_FILE: &str = "replication-offset-checkpoint";

/// This node's role for one partition, from cluster metadata.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Role {
    Leader,
    /// Following the given leader.
    Follower(i32),
    /// Not a replica, or the partition has no leader: serve nothing.
    Offline,
}

/// What metadata says about one partition (Kafka's LeaderAndIsr / PartitionRegistration).
#[derive(Clone, Debug, PartialEq)]
pub struct ReplicaState {
    pub role: Role,
    pub leader_epoch: i32,
    pub partition_epoch: i32,
    pub replicas: Vec<i32>,
    pub isr: Vec<i32>,
    /// During a reassignment (KIP-455): how many of `replicas` are being added (not caught up
    /// yet); 0 otherwise.
    pub adding: usize,
}

pub(super) struct Repl {
    pub(super) me: i32,
    pub(super) role: Role,
    pub(super) leader_epoch: i32,
    /// Leader only. The epoch cache keeps the original start for divergence checks, but after
    /// a restart even writes later in that same epoch may have been acknowledged before the crash.
    leader_epoch_start: i64,
    partition_epoch: i32,
    pub(super) isr: Vec<i32>,
    /// Every assigned replica (during a reassignment: target and removing ones).
    replicas: Vec<i32>,
    /// The replicas in place: all but those a reassignment is still adding. The min ISR default
    /// follows it, so a move or an RF increase does not block acks=all while new replicas catch up.
    settled: usize,
    /// Leader only: every other replica's fetch progress.
    pub(super) followers: HashMap<i32, Follower>,
    /// When the last ISR change was proposed; cleared once metadata shows a new partition epoch.
    alter_pending: Option<Instant>,
    /// The ISR change in flight (PendingExpandIsr / PendingShrinkIsr): until metadata shows a new
    /// partition epoch or the controller refuses it, the high watermark waits for its members too.
    proposed: Option<Vec<i32>>,
    /// Metadata has given this partition a role since the process started.
    assigned: bool,
    /// Fenced brokers (also every broker in controlled shutdown): never join the ISR.
    ineligible: Vec<i32>,
}

impl Repl {
    /// The partition's min.insync.replicas: the topic's, else `default_min_isr` of its replicas.
    pub(super) fn min_isr(&self, cfg: &LogConfig) -> usize {
        cfg.min_isr.unwrap_or_else(|| default_min_isr(self.settled))
    }

    /// Leader: a replica outside the ISR that is caught up and still fetching (isFollowerInSync:
    /// at the high watermark as of its fetch and past the start of this leader's epoch; isCaughtUp:
    /// not lagging, so a member just shrunk out for lag neither holds the high watermark nor
    /// rejoins at once); isReplicaIsrEligible: not fenced.
    fn can_join(&self, id: i32, f: &Follower, now: Instant) -> bool {
        !self.isr.contains(&id)
            && !self.ineligible.contains(&id)
            && f.leo >= 0
            && now - f.caught_up <= REPLICA_LAG_MAX
            && f.leo >= f.hw_then
            && f.leo >= self.leader_epoch_start
            && now - f.last_fetch <= JOIN_FETCH_AGE // still fetching: not a dead node's last word
    }

    /// A cluster partition before metadata says anything: serves nothing.
    pub(super) fn offline(me: i32) -> Repl {
        Repl {
            me,
            role: Role::Offline,
            leader_epoch: -1,
            leader_epoch_start: 0,
            partition_epoch: -1,
            isr: vec![],
            replicas: vec![],
            settled: 0,
            followers: HashMap::new(),
            alter_pending: None,
            proposed: None,
            assigned: false,
            ineligible: vec![],
        }
    }
}

/// Kafka's ReplicaState: log end offset (-1 = unknown), lastCaughtUpTime, the leader's log end at
/// the previous fetch, and the leader's high watermark when the last fetch arrived.
pub(super) struct Follower {
    leo: i64,
    /// Its log start as of its last fetch, -1 until then (Replica.logStartOffset).
    log_start: i64,
    pub(super) caught_up: Instant,
    pub(super) last_fetch: Instant,
    leader_leo_then: i64,
    hw_then: i64,
}

impl Follower {
    /// Partition.makeLeader resets every replica's state with lastCaughtUpTime = now (ISR members
    /// get the full lag time to send their first fetch before they can be shrunk out).
    fn new(now: Instant) -> Follower {
        Follower { leo: -1, log_start: -1, caught_up: now, last_fetch: now, leader_leo_then: -1, hw_then: i64::MAX }
    }
}

/// A follower's fetch (the replica side of Kafka's FetchRequest: replica_id, fetch_offset,
/// current_leader_epoch, last_fetched_epoch).
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct ReplicaFetch {
    pub topic: String,
    pub partition: i32,
    pub replica: i32,
    pub leader_epoch: i32,
    pub offset: i64,
    /// Epoch of the follower's last batch, -1 when it has none.
    pub last_epoch: i32,
    pub max_bytes: usize,
    /// The follower's log start (DeleteRecords waits for it); 0 from older nodes.
    #[serde(default)]
    pub log_start: i64,
}

/// The leader's answer; `records` travel after the JSON header.
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
pub struct ReplicaFetched {
    pub error: i16,
    pub hw: i64,
    pub log_start: i64,
    pub leo: i64,
    /// (epoch, end offset): the follower's log diverges from the leader's; truncate first.
    pub diverging: Option<(i32, i64)>,
    #[serde(skip)]
    pub records: Bytes,
}

impl Log {
    /// Moves the high watermark as far as this node's role allows; true if it moved.
    pub(super) fn update_hw(&mut self) -> bool {
        let old = self.hw;
        match &self.repl {
            None => self.hw = self.hw.max(self.durable),
            Some(r) if r.role == Role::Leader && r.isr.len() >= r.min_isr(&self.cfg) => {
                // Partition.maybeIncrementLeaderHW: every member of the maximal ISR (committed
                // ISR plus a change in flight; a shrink keeps the old members until it commits)
                // and every replica about to join (shouldWaitForReplicaToJoinIsr).
                let now = Instant::now();
                let joining = r.followers.iter().filter(|(id, f)| r.can_join(**id, f, now)).map(|(id, _)| id);
                let lowest = r
                    .isr
                    .iter()
                    .chain(r.proposed.iter().flatten())
                    .chain(joining)
                    .filter(|id| **id != r.me)
                    .map(|id| r.followers.get(id).map_or(-1, |f| f.leo))
                    .fold(self.durable, i64::min);
                self.hw = self.hw.max(lowest.min(self.next));
            }
            Some(_) => {}
        }
        self.hw != old
    }

    pub(super) fn latest_epoch(&self) -> i32 {
        self.epochs.last().map_or(-1, |e| e.0)
    }

    /// LeaderEpochFileCache.assign: a new epoch starting at `start`; entries that would no longer
    /// be monotonic are dropped. Persisted before any batch of the epoch is written.
    pub(super) fn assign_epoch(&mut self, dir: &Path, epoch: i32, start: i64) -> io::Result<()> {
        if self.latest_epoch() >= epoch {
            return Ok(());
        }
        self.epochs.retain(|&(e, s)| e < epoch && s < start);
        self.epochs.push((epoch, start));
        save_epochs(dir, &self.epochs)
    }

    /// LeaderEpochFileCache.endOffsetFor: (largest epoch <= `epoch`, the first offset after it),
    /// with the log end for the latest epoch, (-1, -1) when unknown.
    pub(super) fn end_offset_for(&self, epoch: i32) -> (i32, i64) {
        let Some(&(latest, _)) = self.epochs.last() else { return (-1, -1) };
        if epoch < 0 {
            return (-1, -1);
        }
        if epoch == latest {
            return (epoch, self.next);
        }
        let Some(&(_, higher_start)) = self.epochs.iter().find(|e| e.0 > epoch) else { return (-1, -1) };
        match self.epochs.iter().rev().find(|e| e.0 <= epoch) {
            Some(&(floor, _)) => (floor, higher_start),
            None => (epoch, higher_start),
        }
    }
}

/// Kafka's checkpoint format: version, count, then "epoch offset" lines. Entries past the log end
/// (left by a crash before their batches were written) are dropped.
pub(super) fn load_epochs(dir: &Path, next: i64) -> io::Result<Vec<(i32, i64)>> {
    let text = match fs::read_to_string(dir.join(EPOCHS)) {
        Ok(t) => t,
        Err(e) if e.kind() == io::ErrorKind::NotFound => return Ok(vec![]),
        Err(e) => return Err(e),
    };
    let mut v: Vec<(i32, i64)> = text
        .lines()
        .skip(2)
        .filter_map(|l| {
            let (e, o) = l.split_once(' ')?;
            Some((e.parse().ok()?, o.parse().ok()?))
        })
        .collect();
    v.retain(|e| e.1 <= next);
    Ok(v)
}

fn save_epochs(dir: &Path, epochs: &[(i32, i64)]) -> io::Result<()> {
    let mut s = format!("0\n{}\n", epochs.len());
    for (e, o) in epochs {
        s += &format!("{e} {o}\n");
    }
    write_atomic(dir, EPOCHS, s.as_bytes())
}

impl Log {
    /// This node follows the partition in `leader_epoch`.
    fn follows_in(&self, leader_epoch: i32) -> bool {
        self.repl.as_ref().is_some_and(|r| matches!(r.role, Role::Follower(_)) && r.leader_epoch == leader_epoch)
    }
}

/// AbstractFetcherThread.truncationOffset: where a follower with log end `leo` truncates when
/// the leader says its log diverges at (`epoch`, `end`).
pub(super) fn truncation_offset(follower: &Log, (epoch, end): (i32, i64)) -> i64 {
    let leo = follower.next;
    match follower.end_offset_for(epoch) {
        (-1, _) => end.min(leo),
        (e, my_end) if e != epoch => my_end.min(leo),
        (_, my_end) => my_end.min(end).min(leo),
    }
}

impl Log {
    /// A new leader whose high watermark is still below the start of its epoch does not yet know
    /// what is committed: ListOffsets answers OFFSET_NOT_AVAILABLE (retriable) instead of a stale
    /// end offset (KIP-207, Partition.fetchOffsetForTimestamp).
    pub(super) fn hw_behind_epoch_start(&self) -> bool {
        self.repl.as_ref().is_some_and(|r| r.role == Role::Leader && self.hw < r.leader_epoch_start)
    }

    /// Clients may only fetch from, and list offsets of, the leader; a client that names a leader
    /// epoch must name the current one (KafkaApis / Partition.getLeaderEpoch checks).
    pub(super) fn check_leader(&self, client_epoch: i32) -> Result<(), i16> {
        match &self.repl {
            None => Ok(()),
            Some(r) if r.role != Role::Leader => Err(NOT_LEADER_OR_FOLLOWER),
            Some(r) if client_epoch >= 0 && client_epoch < r.leader_epoch => Err(FENCED_LEADER_EPOCH),
            Some(r) if client_epoch > r.leader_epoch => Err(UNKNOWN_LEADER_EPOCH),
            Some(_) => Ok(()),
        }
    }
}

impl Partition {
    pub(super) fn check_leader(&self, client_epoch: i32) -> Result<(), i16> {
        self.log.lock().unwrap().check_leader(client_epoch)
    }

    /// KIP-392, a consumer fetching from this follower: allowed while metadata says it is one,
    /// with the same leader epoch checks as on the leader. It reads up to its own high watermark,
    /// which only ever holds committed data.
    pub(super) fn check_follower(&self, client_epoch: i32) -> Result<(), i16> {
        let log = self.log.lock().unwrap();
        match &log.repl {
            Some(r) if matches!(r.role, Role::Follower(_)) => match client_epoch {
                e if e >= 0 && e < r.leader_epoch => Err(FENCED_LEADER_EPOCH),
                e if e > r.leader_epoch => Err(UNKNOWN_LEADER_EPOCH),
                _ => Ok(()),
            },
            _ => Err(NOT_LEADER_OR_FOLLOWER),
        }
    }

    /// Kafka's ReplicaManager.findPreferredReadReplica with RackAwareReplicaSelector, on the
    /// leader: None while the leader is in the consumer's rack, else the most caught-up ISR
    /// follower in that rack that holds `offset` (log start <= offset <= log end).
    pub(super) fn preferred_replica(&self, offset: i64, in_rack: impl Fn(i32) -> bool) -> Option<i32> {
        let log = self.log.lock().unwrap();
        let r = log.repl.as_ref().filter(|r| r.role == Role::Leader)?;
        if in_rack(r.me) {
            return None;
        }
        r.followers
            .iter()
            .filter(|(id, f)| r.isr.contains(id) && in_rack(**id) && f.leo >= offset && f.log_start <= offset)
            .max_by_key(|(id, f)| (f.leo, -**id))
            .map(|(id, _)| *id)
    }

    /// Partition.makeLeader takes the log end on becoming leader, never on ISR-only changes.
    pub(super) fn set_state(&self, me: i32, st: &ReplicaState, saved_hw: Option<i64>) -> io::Result<()> {
        let mut log = self.log.lock().unwrap();
        if !log.repl.as_ref().is_some_and(|r| r.assigned) {
            // First role after start: what this node knew to be committed, never more.
            let start = log.start;
            log.hw = log.hw.min(saved_hw.unwrap_or(start).max(start));
        }
        let old = log.repl.as_ref().map(|r| (r.role, r.leader_epoch));
        let new_term = old != Some((st.role, st.leader_epoch));
        if !new_term
            && log.repl.as_ref().is_some_and(|r| {
                r.assigned
                    && r.partition_epoch == st.partition_epoch
                    && r.isr == st.isr
                    && r.replicas == st.replicas
                    && r.settled == st.replicas.len().saturating_sub(st.adding)
            })
        {
            return Ok(()); // nothing changed (reconcile calls this every second)
        }
        let next = log.next;
        if new_term && st.role == Role::Leader {
            log.assign_epoch(&self.dir, st.leader_epoch, next)?;
        }
        let now = Instant::now();
        let repl = log.repl.get_or_insert_with(|| Repl::offline(me));
        repl.assigned = true;
        if new_term {
            repl.followers.clear();
            repl.leader_epoch_start = next;
        }
        if st.role == Role::Leader {
            // Replicas a reassignment adds are tracked from now on, removed ones are forgotten
            // (Partition.updateAssignmentAndIsr).
            repl.followers.retain(|r, _| st.replicas.contains(r));
            for &r in st.replicas.iter().filter(|r| **r != me) {
                repl.followers.entry(r).or_insert_with(|| Follower::new(now));
            }
        }
        repl.replicas = st.replicas.clone();
        repl.settled = st.replicas.len().saturating_sub(st.adding);
        if new_term || repl.partition_epoch != st.partition_epoch {
            repl.alter_pending = None;
            repl.proposed = None;
        }
        (repl.role, repl.leader_epoch, repl.partition_epoch) = (st.role, st.leader_epoch, st.partition_epoch);
        repl.isr = st.isr.clone();
        log.update_hw();
        drop(log);
        self.hw_changed();
        Ok(())
    }

    /// Brokers the metadata shows fenced (Partition.isReplicaIsrEligible): they neither join the
    /// ISR nor hold the high watermark as joiners.
    pub(super) fn set_ineligible(&self, ids: &[i32]) {
        let mut log = self.log.lock().unwrap();
        let Some(r) = log.repl.as_mut().filter(|r| r.ineligible != ids) else { return };
        r.ineligible = ids.to_vec();
        if log.update_hw() {
            drop(log);
            self.hw_changed();
        }
    }

    /// acks=all: wait until the high watermark covers `target` while this node is still leader in
    /// `epoch` (Partition.checkEnoughReplicasReachOffset). Returns the error code (0 = acked).
    pub(super) async fn wait_replicated(&self, target: i64, epoch: i32, deadline: tokio::time::Instant) -> i16 {
        loop {
            let moved = self.hw_moved.notified();
            tokio::pin!(moved);
            moved.as_mut().enable();
            {
                let log = self.log.lock().unwrap();
                if log.deleted {
                    return UNKNOWN_TOPIC_OR_PARTITION;
                }
                if log.offline {
                    return KAFKA_STORAGE_ERROR; // a write or fsync failed: what we hold may not be durable
                }
                match &log.repl {
                    None => return 0,
                    Some(r) if r.role != Role::Leader || r.leader_epoch != epoch => return NOT_LEADER_OR_FOLLOWER,
                    Some(r) if log.hw >= target => {
                        return if r.isr.len() < r.min_isr(&log.cfg) { NOT_ENOUGH_REPLICAS_AFTER_APPEND } else { 0 };
                    }
                    Some(_) => {}
                }
            }
            if tokio::time::timeout_at(deadline, moved).await.is_err() {
                return REQUEST_TIMED_OUT;
            }
        }
    }

    /// Leader side of a follower fetch, before reading: epoch checks, divergence, and the
    /// follower's progress (Replica.updateFetchStateOrThrow) which may move the high watermark.
    /// Err is the reply to send as is; Ok(true) if the high watermark moved.
    pub(super) fn note_fetch(&self, f: &ReplicaFetch) -> Result<bool, ReplicaFetched> {
        let mut log = self.log.lock().unwrap();
        let (start, leo, hw) = (log.start, log.next, log.hw);
        let fail =
            |error, diverging| ReplicaFetched { error, hw: -1, log_start: start, leo, diverging, ..Default::default() };
        let Some(r) = log.repl.as_ref().filter(|r| r.role == Role::Leader) else {
            return Err(fail(NOT_LEADER_OR_FOLLOWER, None));
        };
        if f.leader_epoch != r.leader_epoch {
            let code = if f.leader_epoch < r.leader_epoch { FENCED_LEADER_EPOCH } else { UNKNOWN_LEADER_EPOCH };
            return Err(fail(code, None));
        }
        if f.last_epoch >= 0 {
            let (epoch, end) = log.end_offset_for(f.last_epoch);
            if epoch < 0 || end < 0 || f.offset < start {
                return Err(fail(OFFSET_OUT_OF_RANGE, None));
            }
            if epoch < f.last_epoch || end < f.offset {
                let mut d = fail(0, Some((epoch, end)));
                d.hw = log.hw;
                return Err(d);
            }
        }
        if f.offset < start || f.offset > leo {
            return Err(fail(OFFSET_OUT_OF_RANGE, None));
        }
        let now = Instant::now();
        let repl = log.repl.as_mut().expect("invariant: checked above");
        // ReplicaManager.updateFollowerFetchState: a broker that is not (or no longer) a replica
        // gets nothing and moves nothing.
        let Some(st) = repl.followers.get_mut(&f.replica) else {
            return Err(fail(NOT_LEADER_OR_FOLLOWER, None));
        };
        if f.offset >= leo {
            st.caught_up = now;
        } else if f.offset >= st.leader_leo_then {
            st.caught_up = st.last_fetch;
        }
        (st.leo, st.last_fetch, st.leader_leo_then, st.hw_then) = (f.offset, now, leo, hw);
        st.log_start = f.log_start;
        Ok(log.update_hw())
    }

    /// The ISR this leader wants now, if it differs from the current one and no change is in
    /// flight: lagging followers out (getOutOfSyncReplicas), caught-up ones in (isFollowerInSync:
    /// at the high watermark and past the start of this leader's epoch).
    /// Returns (leader epoch, partition epoch, new ISR).
    pub(super) fn isr_proposal(&self, now: Instant) -> Option<(i32, i32, Vec<i32>)> {
        let mut log = self.log.lock().unwrap();
        let leo = log.next;
        let r = log.repl.as_ref().filter(|r| r.role == Role::Leader)?;
        if r.alter_pending.is_some_and(|t| now - t < ALTER_RETRY) {
            return None;
        }
        // Unanswered: it may still commit, so send the same change again rather than a new one
        // (AlterPartitionManager retries the in-flight request until it gets an answer).
        if let Some(isr) = r.proposed.clone() {
            let out = (r.leader_epoch, r.partition_epoch, isr);
            log.repl.as_mut().expect("invariant: checked above").alter_pending = Some(now);
            return Some(out);
        }
        // An ISR member that has not fetched yet keeps its place for the lag time (Replica.isCaughtUp
        // with lastCaughtUpTime from makeLeader), instead of being shrunk out at the first tick.
        let in_sync =
            |id: &i32| r.followers.get(id).is_some_and(|f| f.leo == leo || now - f.caught_up <= REPLICA_LAG_MAX);
        let mut isr: Vec<i32> = r.isr.iter().copied().filter(|id| *id == r.me || in_sync(id)).collect();
        let mut joining: Vec<i32> = r
            .followers
            .iter()
            // Only replicas outside the current ISR: a lagging member being shrunk out would pass
            // (the high watermark waits for it), and must not be re-added in the same breath.
            // Caught up means at the high watermark *when its fetch arrived* (Kafka checks in
            // updateFollowerFetchState): compared with the high watermark now, a follower of a
            // partition taking writes would almost never be seen caught up on a tick.
            .filter(|(id, f)| r.can_join(**id, f, now))
            .map(|(id, _)| *id)
            .collect();
        joining.sort();
        isr.extend(joining);
        if isr == r.isr {
            return None;
        }
        let out = (r.leader_epoch, r.partition_epoch, isr.clone());
        let repl = log.repl.as_mut().expect("invariant: checked above");
        (repl.alter_pending, repl.proposed) = (Some(now), Some(isr));
        Some(out)
    }

    /// The controller refused an ISR change. Only INELIGIBLE_REPLICA says it was not applied and
    /// never will be: back to the committed ISR (Partition.handleAlterPartitionError). Any other
    /// answer waits for metadata.
    pub(super) fn isr_refused(&self, leader_epoch: i32, partition_epoch: i32, isr: &[i32], code: i16) {
        let mut log = self.log.lock().unwrap();
        let Some(r) = log.repl.as_mut() else { return };
        if code != INELIGIBLE_REPLICA
            || (r.leader_epoch, r.partition_epoch) != (leader_epoch, partition_epoch)
            || r.proposed.as_deref() != Some(isr)
        {
            return;
        }
        r.proposed = None;
        if log.update_hw() {
            drop(log);
            self.hw_moved.notify_waiters();
        }
    }

    /// Follower: appends the leader's batches as they are. Batches this log already has are
    /// skipped; anything else out of order is an error (the fetcher then truncates or retries).
    pub(super) fn append_replica(&self, records: &[u8]) -> io::Result<i64> {
        let mut log = self.log.lock().unwrap();
        if log.deleted || log.offline || !matches!(log.repl.as_ref().map(|r| r.role), Some(Role::Follower(_))) {
            return Err(io::Error::other("not a follower"));
        }
        let mut at = 0;
        while at + HEADER <= records.len() {
            let len = 12 + i32_at(records, at + 8).max(0) as usize;
            if at + len > records.len() {
                break;
            }
            let b = &records[at..at + len];
            at += len;
            let h =
                Header::parse(b).map_err(|code| io::Error::other(format!("bad batch from leader (error {code})")))?;
            let base = i64_at(b, 0);
            if base + (h.last_delta as i64) < log.next {
                continue;
            }
            if base < log.next {
                return Err(io::Error::other(format!("batch at {base} overlaps the log end {}", log.next)));
            }
            let sealed =
                self.seal(&log, b).map_err(|code| io::Error::other(format!("sealing a batch (error {code})")))?;
            let (b, h) = match &sealed {
                Some(s) => (&s[..], Header::read(s)),
                None => (b, h),
            };
            self.append_raw(&mut log, b, &h, base, true)?;
            self.journal(&mut log, b, super::journal::WITH_EPOCH);
        }
        Ok(log.next)
    }

    /// Appends one batch at the log end with its offsets and leader epoch as they are (replica
    /// appends, journal replay): epoch cache (`assign_epoch`), roll, write, index. A failed write
    /// takes the partition offline.
    pub(super) fn append_raw(
        &self,
        log: &mut Log,
        b: &[u8],
        h: &Header,
        base: i64,
        assign_epoch: bool,
    ) -> io::Result<()> {
        let epoch = i32_at(b, 12);
        if assign_epoch && epoch > log.latest_epoch() {
            log.assign_epoch(&self.dir, epoch, base)?;
        }
        if log.should_roll(b.len(), h.max_ts, base + h.last_delta as i64)
            && let Err(e) = self.roll(log)
        {
            self.io_failed(log, "segment roll", &e);
            return Err(e);
        }
        let seg = log.active();
        let pos = seg.size;
        if let Err(e) = seg.log.write_all_at(b, pos) {
            self.write_failed(log, pos, &e);
            return Err(e);
        }
        if let Err(e) = log.track(h, base, pos) {
            self.io_failed(log, "index write", &e);
            return Err(e);
        }
        Ok(())
    }

    /// Follower: the leader's high watermark, capped by what this log has.
    /// Follower: takes the leader's log start, never past its own high watermark
    /// (ReplicaFetcherThread: maybeIncrementLogStartOffset(LeaderOffsetIncremented)).
    /// Tiered: not past what this node's view of the remote segments covers, so the log start
    /// its own readers see never jumps over data only the metadata it has not applied yet names.
    pub(super) fn follow_start(&self, leader_start: i64) {
        let limit = {
            let log = self.log.lock().unwrap();
            let covered = if log.cfg.remote { (log.remote_end() + 1).max(log.remote.start) } else { i64::MAX };
            log.hw.min(covered)
        };
        let _ = self.advance_start(leader_start.min(limit), None); // a storage error is logged there
    }

    /// The lowest log start among this replica and every live one (Partition.lowWatermarkIfLeader;
    /// live = fetched within the replica lag time, Kafka: alive in the metadata).
    pub(super) fn low_watermark(&self) -> i64 {
        let log = self.log.lock().unwrap();
        let now = Instant::now();
        let Some(r) = log.repl.as_ref() else { return log.log_start() };
        r.followers
            .values()
            .filter(|f| now.duration_since(f.last_fetch) <= REPLICA_LAG_MAX)
            .map(|f| f.log_start)
            .fold(log.log_start(), i64::min)
    }

    /// Returns whether the high watermark moved (consumers fetching from this follower wake up).
    pub(super) fn follow_hw(&self, leader_hw: i64) -> bool {
        let mut log = self.log.lock().unwrap();
        let hw = leader_hw.min(log.durable);
        let moved = hw > log.hw;
        if moved {
            log.hw = hw;
        }
        moved
    }

    /// Removes everything at and after `offset` (UnifiedLog.truncateTo), or, when `offset` is not
    /// inside the log, wipes it and starts empty at `offset` (truncateFullyAndStartAt). The log is
    /// then reloaded from disk, which rebuilds indexes and producer state.
    // Limit: the reload re-scans the whole log; truncation only happens after an unclean
    // leader change, scan from a checkpoint before `offset` if logs get large
    ///
    /// `follower_in`: refuse (false) unless this node still follows in that leader epoch, checked
    /// under the same lock as the truncation (Partition.truncateTo under leaderIsrUpdateLock).
    pub(super) fn truncate_to(&self, offset: i64, follower_in: Option<i32>) -> io::Result<bool> {
        let mut log = self.log.lock().unwrap();
        if log.deleted || follower_in.is_some_and(|e| !log.follows_in(e)) {
            return Ok(false);
        }
        if offset == log.next {
            // No data to cut, but an epoch this node started as a short-lived leader without
            // writing in it must still go (LeaderEpochFileCache.truncateFromEnd), or the leader
            // keeps reporting the same divergence and this follower never catches up.
            if log.epochs.iter().any(|e| e.1 >= offset) {
                log.epochs.retain(|e| e.1 < offset);
                save_epochs(&self.dir, &log.epochs)?;
            }
            return Ok(true);
        }
        let wipe = offset <= log.segs[0].base || offset > log.next;
        tracing::warn!(
            "{}: {} at offset {offset} (log end {})",
            self.dir.display(),
            if wipe { "replica restarts" } else { "truncating diverged log" },
            log.next
        );
        if self.journal.is_some() {
            // Journal records of the cut batches must not come back on replay: make what stays
            // durable in the segment (earlier segments were fsynced on roll), then move to a new
            // generation, then cut. A crash in between leaves the log uncut, as before.
            if !wipe {
                log.active().sync()?;
            }
            super::journal::save_generation(&self.dir, log.generation + 1)?;
            log.generation += 1;
        }
        for s in log.segs.iter().filter(|s| wipe || s.base >= offset) {
            remove_segment(&self.dir, s.base)?;
        }
        if wipe {
            log.epochs.clear();
            Segment::open(&self.dir, offset)?;
        } else if let Some(s) = log.segs.iter().rev().find(|s| s.base < offset)
            && let Some((pos, _)) = s.find(offset)?
        {
            if offset < log.zero_copy_to {
                // A zero-copy fetch may still be sending this file's bytes from its open fd (only
                // possible when committed records are cut, e.g. after a forced unclean leader):
                // the kept part goes to a new file, so that fd keeps the bytes it was promised.
                // ponytail: copies up to a segment under the log lock; rare (unclean only), copy
                // outside the lock if it ever shows.
                let (path, cut) = (seg_path(&self.dir, s.base, "log"), seg_path(&self.dir, s.base, "log.cut"));
                let mut to = File::create(&cut)?;
                io::copy(&mut File::open(&path)?.take(pos), &mut to)?;
                to.sync_all()?;
                fs::rename(&cut, &path)?;
                File::open(&self.dir)?.sync_all()?;
            } else {
                s.log.set_len(pos)?;
                s.log.sync_data()?;
            }
        }
        log.epochs.retain(|e| e.1 < offset);
        save_epochs(&self.dir, &log.epochs)?;
        // Held until the reopen: a checkpoint captured before this point (fsyncing outside the
        // log lock) is refused, and none lands between removing the file and reopening.
        let mut ckpt = self.ckpt.lock().unwrap();
        ckpt.0 += 1;
        match fs::remove_file(self.dir.join(CHECKPOINT)) {
            Err(e) if e.kind() != io::ErrorKind::NotFound => return Err(e),
            _ => File::open(&self.dir)?.sync_all()?,
        }
        let fresh = Partition::open(&self.dir, log.cfg.clone())?;
        let mut new = fresh.log.into_inner().unwrap();
        new.repl = log.repl.take();
        new.remote = std::mem::take(&mut log.remote);
        new.hw = log.hw.min(new.next);
        // Ranges already handed out keep their own fds; the cut files hold nothing above `offset`.
        (new.zero_copy_to, new.truncations) = (log.zero_copy_to.min(offset), log.truncations + 1);
        *log = new;
        let (_, next, base) = fresh.ckpt.into_inner().unwrap();
        (ckpt.1, ckpt.2) = (next, base);
        Ok(true)
    }
}

impl Store {
    /// Applies metadata to one local partition.
    pub fn set_replica_state(&self, topic: &str, p: i32, me: i32, st: &ReplicaState) -> io::Result<()> {
        let Some(part) = self.partition(topic, p) else { return Ok(()) };
        let saved = self.saved_hw.lock().unwrap().get(&(topic.to_string(), p)).copied();
        part.set_state(me, st, saved)?; // wakes the partition's fetches
        part.set_ineligible(&self.ineligible.lock().unwrap());
        self.appended.notify_waiters();
        Ok(())
    }

    /// The brokers metadata shows fenced, for every local partition (see `Partition::set_ineligible`).
    pub fn set_ineligible_replicas(&self, ids: Vec<i32>) {
        let mut cur = self.ineligible.lock().unwrap();
        if *cur == ids {
            return;
        }
        *cur = ids;
        for t in self.topics.read().unwrap().values() {
            for part in &t.parts {
                part.set_ineligible(&cur);
            }
        }
        self.appended.notify_waiters();
    }

    /// This node's role for the partition and its leader epoch, if the partition exists here.
    pub fn replica_role(&self, topic: &str, p: i32) -> Option<(Role, i32)> {
        let part = self.partition(topic, p)?;
        let log = part.log.lock().unwrap();
        log.repl.as_ref().map(|r| (r.role, r.leader_epoch))
    }

    /// Leader: answers a follower fetch, long-polling up to `max_wait` for new data.
    pub async fn serve_replica_fetch(&self, f: &ReplicaFetch, max_wait: Duration) -> ReplicaFetched {
        let Some(part) = self.partition(&f.topic, f.partition) else {
            return ReplicaFetched { error: UNKNOWN_TOPIC_OR_PARTITION, ..Default::default() };
        };
        match part.note_fetch(f) {
            Err(reply) => return reply,
            Ok(true) => {
                part.hw_changed(); // consumers waiting on the high watermark
                self.appended.notify_waiters();
            }
            Ok(false) => {}
        }
        let deadline = tokio::time::Instant::now() + max_wait;
        loop {
            let notified = part.readable.notified();
            tokio::pin!(notified);
            notified.as_mut().enable();
            // Still the leader of the epoch the follower fetched for? Re-checked after every wait,
            // as Kafka's DelayedFetch does: a leader that a reassignment just removed drops its
            // data, and an answer from that empty log ("out of range, log end 0") would make the
            // follower wipe its copy.
            let leading = |log: &Log| {
                log.repl.as_ref().is_some_and(|r| r.role == Role::Leader && r.leader_epoch == f.leader_epoch)
            };
            let (log_start, leo) = {
                let log = part.log.lock().unwrap();
                if !leading(&log) {
                    return ReplicaFetched { error: NOT_LEADER_OR_FOLLOWER, hw: -1, ..Default::default() };
                }
                (log.start, log.next)
            };
            let (error, hw, records) = match part.read_upto(f.offset, f.max_bytes, true, Upto::End) {
                Ok((hw, r)) => (0, hw, r),
                Err(_) if !leading(&part.log.lock().unwrap()) => (NOT_LEADER_OR_FOLLOWER, -1, Bytes::new()),
                Err(code) => (code, -1, Bytes::new()),
            };
            if error != 0 || !records.is_empty() || tokio::time::Instant::now() >= deadline {
                return ReplicaFetched { error, hw, log_start, leo, diverging: None, records };
            }
            let _ = tokio::time::timeout_at(deadline, notified).await;
        }
    }

    /// Leader: answers one follower's fetch for many partitions at once (Kafka's FetchRequest from
    /// a replica fetcher thread, one per leader). Returns once any partition has records or an
    /// error, or at `max_wait`. Records come from the partitions in order up to `max_total` bytes;
    /// the first partition with any sends at least one batch. `caps`: per partition, at most this
    /// many bytes (0: none this time, a throttled replica). Each partition gets the checks of
    /// `serve_replica_fetch`.
    pub async fn serve_replica_fetches(
        &self,
        fs: &[ReplicaFetch],
        caps: &[usize],
        max_wait: Duration,
        max_total: usize,
    ) -> Vec<ReplicaFetched> {
        let mut out: Vec<Option<ReplicaFetched>> = vec![None; fs.len()];
        let mut parts = Vec::with_capacity(fs.len());
        let mut moved = false;
        for (i, f) in fs.iter().enumerate() {
            let part = self.partition(&f.topic, f.partition);
            match part.as_ref().map(|p| p.note_fetch(f)) {
                None => out[i] = Some(ReplicaFetched { error: UNKNOWN_TOPIC_OR_PARTITION, ..Default::default() }),
                Some(Err(reply)) => out[i] = Some(reply),
                Some(Ok(true)) => {
                    part.as_ref().expect("invariant: matched Some").hw_changed(); // consumers waiting on the high watermark
                    moved = true;
                }
                Some(Ok(false)) => {}
            }
            parts.push(part.filter(|_| out[i].is_none()));
        }
        if moved {
            self.appended.notify_waiters();
        }
        let deadline = tokio::time::Instant::now() + max_wait;
        loop {
            let mut woken: Vec<_> = parts.iter().flatten().map(|p| Box::pin(p.readable.notified())).collect();
            for n in &mut woken {
                n.as_mut().enable();
            }
            let (mut left, mut found) = (max_total, out.iter().any(Option::is_some));
            let mut round = out.clone();
            for (i, (f, part)) in fs.iter().zip(&parts).enumerate() {
                let Some(part) = part else { continue };
                // Still the leader of the epoch the follower fetched for (see `serve_replica_fetch`).
                let leading = |log: &Log| {
                    log.repl.as_ref().is_some_and(|r| r.role == Role::Leader && r.leader_epoch == f.leader_epoch)
                };
                let (log_start, leo, lead) = {
                    let log = part.log.lock().unwrap();
                    (log.start, log.next, leading(&log))
                };
                let r = if !lead {
                    ReplicaFetched { error: NOT_LEADER_OR_FOLLOWER, hw: -1, ..Default::default() }
                } else {
                    let limit = f.max_bytes.min(caps[i]).min(left);
                    let first = left == max_total && caps[i] > 0;
                    match part.read_upto(f.offset, limit, first, Upto::End) {
                        Ok((hw, records)) => ReplicaFetched { error: 0, hw, log_start, leo, diverging: None, records },
                        Err(_) if !leading(&part.log.lock().unwrap()) => {
                            ReplicaFetched { error: NOT_LEADER_OR_FOLLOWER, hw: -1, ..Default::default() }
                        }
                        Err(code) => ReplicaFetched { error: code, hw: -1, ..Default::default() },
                    }
                };
                left = left.saturating_sub(r.records.len());
                found |= r.error != 0 || !r.records.is_empty();
                round[i] = Some(r);
            }
            if found || tokio::time::Instant::now() >= deadline {
                return round.into_iter().map(Option::unwrap_or_default).collect();
            }
            // ponytail: rechecks every partition on any wake-up; incremental fetch sessions
            // (KIP-227) would send and recheck only the partitions that changed.
            let any = std::future::poll_fn(|cx| match woken.iter_mut().any(|n| n.as_mut().poll(cx).is_ready()) {
                true => std::task::Poll::Ready(()),
                false => std::task::Poll::Pending,
            });
            let _ = tokio::time::timeout_at(deadline, any).await;
        }
    }

    /// Follower: (log end, epoch of the last batch, log start) to fetch from. None when offline
    /// after a write failure: its log end may not be fsynced, so it stops fetching.
    pub fn follower_position(&self, topic: &str, p: i32) -> Option<(i64, i32, i64)> {
        let part = self.partition(topic, p)?;
        let log = part.log.lock().unwrap();
        if log.offline {
            return None;
        }
        Some((log.next, log.latest_epoch(), log.start))
    }

    /// Follower: append what the leader sent, fsync it, then take the leader's high watermark.
    pub async fn follower_append(&self, topic: &str, p: i32, f: &ReplicaFetched) -> io::Result<()> {
        let Some(part) = self.partition(topic, p) else { return Ok(()) };
        if !f.records.is_empty() {
            let res = part.append_replica(&f.records);
            // Batches before a failing one were written; the next fetch reports them to the
            // leader, so fsync them first.
            let next = part.log.lock().unwrap().next;
            part.clone().make_durable(next).await;
            res?;
        }
        if part.follow_hw(f.hw) {
            self.wake(&part); // consumers fetching from this follower (KIP-392)
        }
        part.follow_start(f.log_start);
        Ok(())
    }

    /// DeleteRecords on the leader (Partition.deleteRecordsOnLeader, then DelayedDeleteRecords):
    /// moves the log start to `offset` (-1: the high watermark) and waits until every live
    /// replica has moved too. Returns (low watermark, error code).
    pub async fn delete_records(&self, topic: &str, p: i32, offset: i64, timeout: Duration) -> (i64, i16) {
        let Some(part) = self.partition(topic, p) else { return (-1, UNKNOWN_TOPIC_OR_PARTITION) };
        self.delete_records_on(part, offset, None, timeout).await
    }

    /// DeleteRecords fenced by the leader epoch the caller wrote in (coordinator log compaction).
    pub async fn delete_records_in(
        &self,
        topic: &str,
        p: i32,
        epoch: i32,
        offset: i64,
        timeout: Duration,
    ) -> (i64, i16) {
        let Some(part) = self.partition(topic, p) else { return (-1, UNKNOWN_TOPIC_OR_PARTITION) };
        self.delete_records_on(part, offset, Some(epoch), timeout).await
    }

    /// Scheduler GC is bound to the source topic incarnation and leadership epoch.
    pub async fn delete_scheduled_records(
        &self,
        topic: &str,
        id: Uuid,
        p: i32,
        epoch: i32,
        offset: i64,
        timeout: Duration,
    ) -> (i64, i16) {
        let Some(t) = self.get(topic).filter(|t| t.info.id == id) else { return (-1, UNKNOWN_TOPIC_OR_PARTITION) };
        let Some(part) = usize::try_from(p).ok().and_then(|p| t.parts.get(p)) else {
            return (-1, UNKNOWN_TOPIC_OR_PARTITION);
        };
        self.delete_records_on(part.clone(), offset, Some(epoch), timeout).await
    }

    async fn delete_records_on(
        &self,
        part: Arc<Partition>,
        offset: i64,
        expected: Option<i32>,
        timeout: Duration,
    ) -> (i64, i16) {
        let (target, epoch) = {
            let log = part.log.lock().unwrap();
            let epoch = match log.leader_check(false) {
                Ok(epoch) => epoch,
                Err(code) => return (-1, code),
            };
            if expected.is_some() && expected != epoch {
                return (-1, FENCED_LEADER_EPOCH);
            }
            if !log.cfg.delete {
                return (-1, POLICY_VIOLATION); // compact-only topic
            }
            (if offset == -1 { log.hw } else { offset }, epoch)
        };
        if target < 0 {
            return (-1, OFFSET_OUT_OF_RANGE);
        }
        if let Err(code) = part.advance_start(target, epoch) {
            return (-1, code);
        }
        let deadline = Instant::now() + timeout;
        loop {
            if let Err(code) = part.check_leader(epoch.unwrap_or(-1)) {
                return (-1, code);
            }
            let low = part.low_watermark();
            if low >= target {
                return (low, 0);
            }
            if Instant::now() >= deadline {
                return (low, REQUEST_TIMED_OUT);
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    }

    /// Follower: handle the leader's reply to a fetch sent in `leader_epoch` that the logs
    /// diverge (or that our offset is out of its range), by truncating. Returns the offset
    /// truncated to; None if nothing to do or this node no longer follows in that epoch.
    pub fn follower_truncate(
        &self,
        topic: &str,
        p: i32,
        leader_epoch: i32,
        f: &ReplicaFetched,
    ) -> io::Result<Option<i64>> {
        let Some(part) = self.partition(topic, p) else { return Ok(None) };
        let target = {
            let log = part.log.lock().unwrap();
            if !log.follows_in(leader_epoch) {
                return Ok(None);
            }
            match f.diverging {
                Some(d) => truncation_offset(&log, d),
                // AbstractFetcherThread.fetchOffsetAndTruncate: ahead of the leader -> its end;
                // behind its log start -> start over there.
                None if log.next > f.leo => f.leo,
                None if log.next < f.log_start => f.log_start,
                None => return Ok(None),
            }
        };
        Ok(part.truncate_to(target, Some(leader_epoch))?.then_some(target))
    }

    /// Leader: the controller refused an ISR change from `isr_proposals`.
    pub fn isr_refused(&self, topic: &str, p: i32, leader_epoch: i32, partition_epoch: i32, isr: &[i32], code: i16) {
        if let Some(part) = self.partition(topic, p) {
            part.isr_refused(leader_epoch, partition_epoch, isr, code);
        }
    }

    /// Leader: ISR changes to propose, as (topic, partition, leader epoch, partition epoch, ISR).
    pub fn isr_proposals(&self) -> Vec<(String, i32, i32, i32, Vec<i32>)> {
        let now = Instant::now();
        let topics: Vec<_> = self.topics.read().unwrap().values().cloned().collect();
        let mut out = vec![];
        for t in topics {
            for (i, part) in t.parts.iter().enumerate() {
                if let Some((le, pe, isr)) = part.isr_proposal(now) {
                    out.push((t.info.name.clone(), i as i32, le, pe, isr));
                }
            }
        }
        out
    }

    /// Leader: appends one batch with acks=all semantics and waits for the ISR (internal writers:
    /// the group coordinator). Returns the error code, 0 when replicated.
    pub async fn append_replicated(&self, topic: &str, p: i32, batch: &[u8], timeout: Duration) -> i16 {
        self.append_replicated_at(topic, p, batch, None, timeout).await
    }

    /// `append_replicated` as a compare-and-append: refused with FENCED_LEADER_EPOCH unless the
    /// log ends at `expect_next` (see `Partition::append_as_leader_at`).
    pub async fn append_replicated_at(
        &self,
        topic: &str,
        p: i32,
        batch: &[u8],
        expect_next: Option<i64>,
        timeout: Duration,
    ) -> i16 {
        match self.append_internal(topic, p, batch, expect_next, None, timeout).await {
            Ok(_) => 0,
            Err(code) => code,
        }
    }

    /// `append_replicated_at`, returning (base offset, log end after the batch, leader epoch).
    /// With `leader_epoch`, refused with FENCED_LEADER_EPOCH unless this node leads in it.
    pub async fn append_internal(
        &self,
        topic: &str,
        p: i32,
        batch: &[u8],
        expect_next: Option<i64>,
        leader_epoch: Option<i32>,
        timeout: Duration,
    ) -> Result<(i64, i64, Option<i32>), i16> {
        let part = self.partition(topic, p).ok_or(UNKNOWN_TOPIC_OR_PARTITION)?;
        if part.log_dir.full() {
            return Err(KAFKA_STORAGE_ERROR);
        }
        let fence = |e: Option<i32>| match leader_epoch {
            Some(want) if e != Some(want) => Err(FENCED_LEADER_EPOCH),
            _ => Ok(()),
        };
        let (base, target, epoch) = part.append_checked(batch, true, None, expect_next, false, fence)?;
        match self.finish_internal_append(part, target, epoch, timeout).await {
            0 => Ok((base, target, epoch)),
            code => Err(code),
        }
    }

    /// Fence an internal append against a topic incarnation and the writer's ownership.
    /// With `replay` and an expected offset, only a cached duplicate at that offset can
    /// succeed after the log end has moved. Without an expected offset, replay can also
    /// deduplicate earlier batches of a non-wrapping producer from its latest sequence.
    pub async fn append_scheduled(
        &self,
        (topic, id, p): (&str, Uuid, i32),
        batch: &[u8],
        expect_next: Option<i64>,
        replay: bool,
        fence: impl FnOnce(Option<i32>) -> Result<(), i16>,
        timeout: Duration,
    ) -> i16 {
        let Some(t) = self.get(topic).filter(|t| t.info.id == id) else { return UNKNOWN_TOPIC_OR_PARTITION };
        let Some(part) = usize::try_from(p).ok().and_then(|p| t.parts.get(p)) else {
            return UNKNOWN_TOPIC_OR_PARTITION;
        };
        if part.log_dir.full() {
            return KAFKA_STORAGE_ERROR;
        }
        match part.append_checked(batch, true, None, expect_next, replay, fence) {
            Ok((_, target, epoch)) => self.finish_internal_append(part.clone(), target, epoch, timeout).await,
            Err(code) => code,
        }
    }

    async fn finish_internal_append(
        &self,
        part: Arc<Partition>,
        target: i64,
        epoch: Option<i32>,
        timeout: Duration,
    ) -> i16 {
        self.wake(&part);
        // Like Produce, the fsync finishes even if the caller is cancelled after the append
        // (`make_durable` queues it at once). Otherwise the log end could stay ahead of the high
        // watermark and fence all retries.
        let durable = part.clone().make_durable(target);
        match epoch {
            // The high watermark never passes what is durable here.
            Some(e) => part.wait_replicated(target, e, tokio::time::Instant::now() + timeout).await,
            None if durable.await => 0,
            None => KAFKA_STORAGE_ERROR,
        }
    }

    /// Every batch of the partition, log start to log end (a new group coordinator loading).
    pub fn read_all(&self, topic: &str, p: i32) -> Result<Vec<Bytes>, i16> {
        let part = self.partition(topic, p).ok_or(UNKNOWN_TOPIC_OR_PARTITION)?;
        let mut at = part.log_start();
        let mut out = vec![];
        loop {
            let (_, bytes) = part.read_upto(at, 8 << 20, true, Upto::End)?;
            if bytes.is_empty() {
                return Ok(out);
            }
            let mut pos = 0;
            while pos + HEADER <= bytes.len() {
                at = i64_at(&bytes, pos) + i32_at(&bytes, pos + 23) as i64 + 1;
                pos += 12 + i32_at(&bytes, pos + 8).max(0) as usize;
            }
            out.push(bytes);
        }
    }

    /// This node is no longer a replica (a reassignment moved it away): drop the data, keeping
    /// the log start (Kafka's StopReplica with delete). Returns true if there was data to drop.
    pub fn drop_replica_data(&self, topic: &str, p: i32) -> io::Result<bool> {
        let Some(part) = self.partition(topic, p) else { return Ok(false) };
        let start = {
            let log = part.log.lock().unwrap();
            if log.next == log.segs[0].base && log.epochs.is_empty() {
                return Ok(false);
            }
            log.segs[0].base
        };
        part.truncate_to(start, None)?;
        Ok(true)
    }

    /// OffsetForLeaderEpoch (Partition.lastOffsetForLeaderEpoch, consumers: leader only): the
    /// largest epoch <= `epoch` this log knows and the offset where it ends (the log end for the
    /// current epoch), or (-1, -1) when unknown.
    pub fn offset_for_leader_epoch(&self, topic: &str, p: i32, current: i32, epoch: i32) -> Result<(i32, i64), i16> {
        let part = self.partition(topic, p).ok_or(UNKNOWN_TOPIC_OR_PARTITION)?;
        part.check_leader(current)?;
        let log = part.log.lock().unwrap();
        Ok(log.end_offset_for(epoch))
    }

    /// Writes every replicated partition's high watermark (called periodically).
    pub fn save_hws(&self) -> io::Result<()> {
        let topics: Vec<_> = self.topics.read().unwrap().values().cloned().collect();
        let mut s = String::new();
        for t in topics {
            for (i, part) in t.parts.iter().enumerate() {
                let log = part.log.lock().unwrap();
                if log.repl.is_some() {
                    s += &format!("{} {i} {}\n", t.info.name, log.hw);
                }
            }
        }
        write_atomic(&self.dir, HW_FILE, s.as_bytes())
    }
}

/// Reads `HW_FILE`: (topic, partition) -> high watermark.
pub(super) fn load_hws(dir: &Path) -> HashMap<(String, i32), i64> {
    let text = fs::read_to_string(dir.join(HW_FILE)).unwrap_or_default();
    text.lines()
        .filter_map(|l| {
            let mut it = l.rsplitn(3, ' ');
            let (hw, p, t) = (it.next()?.parse().ok()?, it.next()?.parse().ok()?, it.next()?);
            Some(((t.to_string(), p), hw))
        })
        .collect()
}
