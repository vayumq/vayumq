// SPDX-License-Identifier: AGPL-3.0-only
// Copyright (c) 2026 Cubiconix Technologies Private Limited

//! Broker leases. Like openraft's leader lease (`RaftCore::handle_get_linearizer`: the quorum
//! acknowledgement is stamped at heartbeat send, `SendStamp`, and compared strictly), anchor
//! the deadline at send, never receipt. As openraft requires an election timeout of at least
//! the lease, the controller fences a broker only after its session outlives any lease it
//! could hold. Transfer otherwise requires resignation. Only heartbeats pay for a quorum
//! ReadIndex, never client reads. See docs/replication.md.
//!
//! Brokers can renew ahead of finalization so the switch need not interrupt traffic.
//! Only the applied metadata level gates enforcement, including for queued replies.

use super::*;
use crate::metrics;
use tokio::time::Instant as LeaseTime;

const LEASE: Duration = Duration::from_millis(3500);
const DRIFT_MARGIN: Duration = Duration::from_secs(1);

#[derive(Default)]
pub(super) struct Lease {
    expires: Option<LeaseTime>,
    generation: u64,
    last_warning: Option<Instant>,
}

impl Lease {
    pub(super) fn new(timeout: Duration) -> Self {
        // lease_ms < session_ms - drift_margin_ms. Even at +/-10% clock rate error,
        // 3500 / 0.9 < 5000 / 1.1 in real milliseconds. Network delay only shortens it.
        // Limit: Instant must advance during pauses. Use ReadIndex per request on hosts
        // whose monotonic clock stops during suspend or VM migration.
        assert!(LEASE + DRIFT_MARGIN < timeout);
        Self::default()
    }

    fn valid(&self, generation: u64, now: LeaseTime) -> bool {
        generation == self.generation && self.expires.is_some_and(|end| now < end)
    }

    fn resign(&mut self) {
        self.generation += 1;
        self.expires = None;
    }

    fn renew(&mut self, generation: u64, sent: LeaseTime, ack: bool, now: LeaseTime) {
        if !ack || generation != self.generation || sent + LEASE <= now {
            return;
        }
        // A response started before an expiry cannot ride a new lease after a pause.
        if self.expires.is_some_and(|end| end <= now) {
            self.resign();
        }
        self.expires = Some(sent + LEASE);
    }
}

#[derive(Default)]
pub(super) struct Sessions {
    term: Option<u64>,
    pub(super) seen: HashMap<i32, Instant>,
    /// Kafka BrokerRegistration.supportedFeatures, here a range from zero to this level.
    pub(super) levels: HashMap<i32, u32>,
}

impl Sessions {
    // Even a controller re-elected between two ticks has lost the intervening heartbeats.
    pub(super) fn enter(&mut self, term: u64) {
        if self.term != Some(term) {
            self.term = Some(term);
            self.seen.clear();
            self.levels.clear();
        }
    }

    pub(super) fn expired(&mut self, node: i32, now: Instant) -> bool {
        now.duration_since(*self.seen.entry(node).or_insert(now)) >= SESSION_TIMEOUT
    }

    pub(super) fn supports(&self, term: u64, node: &i32, level: u32, now: Instant) -> bool {
        self.term == Some(term)
            && self.levels.get(node).is_some_and(|max| *max >= level)
            && self.seen.get(node).is_some_and(|last| now.duration_since(*last) < SESSION_TIMEOUT)
    }
}

impl Cluster {
    pub(crate) fn lease_generation(&self) -> u64 {
        self.lease.lock().unwrap().generation
    }

    pub(crate) fn valid_lease(&self, generation: u64) -> bool {
        self.lease.lock().unwrap().valid(generation, LeaseTime::now()) || !self.meta.lock().unwrap().leases_enabled()
    }

    pub(crate) fn refused(&self, topic: &str, partition: i32, epoch: i32) {
        metrics::add(&metrics::LEASE_EXPIRED, 1);
        let mut lease = self.lease.lock().unwrap();
        let now = Instant::now();
        if lease.last_warning.is_none_or(|last| now.duration_since(last) >= SESSION_TIMEOUT) {
            lease.last_warning = Some(now);
            tracing::warn!("leader lease expired: refusing {topic}-{partition} epoch {epoch}");
        }
    }

    pub(super) fn resign(&self) {
        self.lease.lock().unwrap().resign();
    }

    pub(super) fn renew(&self, generation: u64, sent: LeaseTime, ack: Option<u64>) {
        // Even an unfenced broker may still have pre-failover metadata. Additionally the
        // data path checks the local replica against this applied image (reconcile can lag).
        let applied = self.raft.metrics().borrow_watched().last_applied.map(|l| l.index);
        let current = ack.zip(applied).is_some_and(|(required, have)| have >= required);
        self.lease.lock().unwrap().renew(generation, sent, current, LeaseTime::now());
    }

    /// Serialize the decision through apply with heartbeat grants. ReadIndex applies the
    /// current term's barrier first. A stale controller cannot grant itself a lease, nor
    /// carry a fence or handoff decision into another term (openraft WriteRequest::with_leader).
    pub(super) async fn controller_write(&self, cmd: Cmd) -> Result<Reply> {
        self.write_as_controller(cmd, true).await
    }

    /// Controlled shutdown: fence a broker that is still alive but has already resigned its
    /// lease and stopped heartbeating (`Cluster::controlled_shutdown`), so its session needn't
    /// expire first.
    pub(super) async fn fence_stopping(&self, node: i32) -> Result<Reply> {
        tracing::info!("controller: broker {node} is shutting down; moving its leaderships");
        self.write_as_controller(Cmd::Fence { node }, false).await
    }

    async fn write_as_controller(&self, cmd: Cmd, check_session: bool) -> Result<Reply> {
        // Defer finalization during admission without delaying fencing for a slow learner.
        let _membership = if matches!(cmd, Cmd::SetVersion { .. }) { Some(self.changing.try_lock()?) } else { None };
        let guard = self.grants.clone().write_owned().await;
        let read = self.raft.ensure_linearizable(openraft::ReadPolicy::ReadIndex).await?;
        if let Cmd::SetVersion { level } = cmd {
            // Recheck after any intervening election, registration or legacy heartbeat.
            let term = read.committed_leader_id().term;
            if level > LEVEL || !(self.can_finalize(level, term) || self.founding_allows(level)) {
                return Ok(Err((UNSUPPORTED_VERSION, format!("cannot finalize metadata level {level}"))));
            }
        }
        if let Cmd::Fence { node } = cmd
            && check_session
        {
            let mut sessions = self.sessions.lock().unwrap();
            sessions.enter(read.committed_leader_id().term);
            if !sessions.expired(node, Instant::now()) {
                return Ok(Err((REQUEST_TIMED_OUT, format!("broker {node} session still active"))));
            }
        }
        if let Cmd::Maintenance { node, on: true } = cmd {
            // Stopping a voter must leave a majority of the *current* quorum.
            let (voters, _) = self.members();
            let m = self.meta.lock().unwrap();
            let sessions = self.sessions.lock().unwrap();
            let now = Instant::now();
            let live = voters
                .iter()
                .filter(|id| {
                    **id != node
                        && m.brokers.get(id).is_some_and(|b| !b.fenced)
                        && (**id == self.me || sessions.supports(read.committed_leader_id().term, id, m.version, now))
                })
                .count();
            if live * 2 <= voters.len() {
                return Ok(Err((INVALID_REQUEST, format!("stopping node {node} would lose the Raft majority"))));
            }
        }
        let retiring = self.meta.lock().unwrap().retiring(&cmd);
        for node in retiring {
            if node == self.me {
                self.resign();
            } else {
                let addr = self.addr_of(node).context("no address for retiring leader")?;
                let reply = rpc::Conn::new(addr).call(rpc::RESIGN, &[], HEARTBEAT_EVERY).await?;
                anyhow::ensure!(serde_json::from_slice::<i32>(&reply)? == node, "wrong retiring broker");
            }
        }
        let raft = self.raft.clone();
        // Don't release the grant lock on cancellation after submission. Otherwise an
        // abandoned proposal could commit after the next successful heartbeat.
        tokio::spawn(async move {
            let _guard = guard;
            let (tx, rx) = openraft::impls::ProgressResponder::complete_only();
            raft.write(cmd).with_leader(*read.committed_leader_id()).responder(tx).await?;
            Ok(rx.await??.data)
        })
        .await?
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// TiKV lease read: a delayed response buys only the remainder of the original lease.
    #[test]
    fn lease_needs_ack_and_expires_at_send_plus_duration() {
        let mut lease = Lease::new(SESSION_TIMEOUT);
        let sent = LeaseTime::now();
        let ack = sent + HEARTBEAT_EVERY;
        lease.renew(0, sent, false, ack);
        assert!(!lease.valid(0, ack));
        lease.renew(0, sent, true, ack);
        assert!(lease.valid(0, ack));
        lease.renew(0, ack, false, ack);
        assert!(lease.valid(0, sent + LEASE - Duration::from_nanos(1)));
        assert!(!lease.valid(0, sent + LEASE));
        lease.renew(0, sent, true, sent + LEASE);
        assert!(!lease.valid(0, sent + LEASE));
    }

    /// CockroachDB lease transfers: old grants and queued responses cannot cross a handoff.
    #[test]
    fn lease_generation_survives_only_continuous_renewal() {
        let mut lease = Lease::new(SESSION_TIMEOUT);
        let t = LeaseTime::now();
        lease.renew(0, t, true, t);
        lease.renew(0, t + HEARTBEAT_EVERY, true, t + HEARTBEAT_EVERY);
        assert!(lease.valid(0, t + LEASE));
        let later = t + SESSION_TIMEOUT;
        lease.renew(0, later, true, later);
        assert!(lease.valid(1, later));
        assert!(!lease.valid(0, later));
        lease.resign();
        lease.renew(1, later, true, later);
        assert!(!lease.valid(2, later));
    }

    /// BrokerHeartbeatManagerTest: recheck the session when fencing, even after changing terms.
    #[test]
    fn fence_waits_for_last_heartbeat_and_new_term() {
        let mut sessions = Sessions::default();
        let t = Instant::now();
        sessions.enter(1);
        assert!(!sessions.expired(2, t));
        let last = t + HEARTBEAT_EVERY;
        sessions.seen.insert(2, last);
        sessions.levels.insert(2, LEVEL);
        assert!(sessions.supports(1, &2, LEVEL, last));
        assert!(!sessions.expired(2, last + LEASE));
        let deadline = last + SESSION_TIMEOUT;
        assert!(!sessions.expired(2, deadline - Duration::from_nanos(1)));
        assert!(sessions.expired(2, deadline));
        assert!(!sessions.supports(1, &2, LEVEL, deadline));
        sessions.seen.insert(2, deadline);
        assert!(!sessions.expired(2, deadline));
        sessions.enter(3);
        assert!(!sessions.expired(2, deadline + SESSION_TIMEOUT));
        assert!(!sessions.supports(3, &2, LEVEL, deadline + SESSION_TIMEOUT));
    }
}
