// SPDX-License-Identifier: AGPL-3.0-only
// Copyright (c) 2026 Cubiconix Technologies Private Limited

//! The classic consumer group state machine (Kafka's `ClassicGroup`, `ClassicGroupState` and the
//! `classicGroup*` methods of `GroupMetadataManager`): Empty -> PreparingRebalance ->
//! CompletingRebalance -> Stable, member join/sync/heartbeat/leave, rebalance timers.
//! Pure in-memory logic, no I/O: `group.rs` decodes requests, takes the groups lock and calls in.
//! When a generation completes or the group empties, the group asks (`take_store`) for its
//! metadata record to be written, as Kafka appends a GroupMetadata record; `stored` continues.
//!
//! Invariants:
//! - a member id in `pending` (handed out with MEMBER_ID_REQUIRED) is not in `members` yet.
//! - the leader, if any, is a member; `generation` only grows.
//! - every parked JoinGroup/SyncGroup sender is answered exactly once: sent, or dropped (which
//!   the handler turns into UNKNOWN_MEMBER_ID).

use super::*;

#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub(super) enum State {
    Empty,
    PreparingRebalance,
    CompletingRebalance,
    Stable,
}

impl State {
    pub(super) fn name(self) -> &'static str {
        match self {
            State::Empty => "Empty",
            State::PreparingRebalance => "PreparingRebalance",
            State::CompletingRebalance => "CompletingRebalance",
            State::Stable => "Stable",
        }
    }
}

#[derive(Clone, Copy)]
pub(super) enum JoinTimer {
    Complete,
    /// Kafka's `tryCompleteInitialRebalanceElseSchedule`.
    Initial {
        delay: Duration,
        remaining: Duration,
    },
}

pub(super) type JoinTx = oneshot::Sender<JoinGroupResponse>;
pub(super) type SyncTx = oneshot::Sender<SyncGroupResponse>;

pub(super) struct Member {
    pub(super) instance_id: Option<String>,
    /// (name, metadata) in the member's preference order.
    pub(super) protocols: Vec<(String, Bytes)>,
    pub(super) session: Duration,
    pub(super) rebalance: Duration,
    pub(super) assignment: Bytes,
    /// Parked JoinGroup (Kafka: awaitingJoinFuture). Dropping it answers UNKNOWN_MEMBER_ID.
    pub(super) join_tx: Option<JoinTx>,
    /// Parked SyncGroup (Kafka: awaitingSyncFuture).
    pub(super) sync_tx: Option<SyncTx>,
    pub(super) is_new: bool,
    /// Session expiry (Kafka's heartbeat timer key); None once fired.
    pub(super) heartbeat: Option<Instant>,
    /// From the JoinGroup that added the member (ClassicGroupMember.clientId / clientHost).
    // Limit: not in the group metadata record, so empty after a coordinator restart or failover
    // until the member joins again; add them to record 3 if describe output must survive that
    pub(super) client_id: String,
    pub(super) client_host: String,
}

impl Member {
    pub(super) fn metadata(&self, protocol: Option<&str>) -> Bytes {
        self.protocols.iter().find(|(n, _)| Some(n.as_str()) == protocol).map(|(_, m)| m.clone()).unwrap_or_default()
    }
}

/// A JoinGroup request, decoded once.
pub(super) struct Join {
    pub(super) member_id: String,
    pub(super) instance_id: Option<String>,
    pub(super) protocol_type: String,
    pub(super) protocols: Vec<(String, Bytes)>,
    pub(super) session: Duration,
    pub(super) rebalance: Duration,
    /// The request header's client id, and "/" + the client's address.
    pub(super) client_id: String,
    pub(super) client_host: String,
}

pub(super) struct Group {
    pub(super) state: State,
    pub(super) prev: State,
    pub(super) generation: i32,
    pub(super) protocol_type: Option<String>,
    pub(super) protocol: Option<String>,
    pub(super) leader: Option<String>,
    pub(super) members: BTreeMap<String, Member>,
    /// Member ids handed out with MEMBER_ID_REQUIRED, with their expiry.
    pub(super) pending: HashMap<String, Instant>,
    pub(super) pending_sync: HashSet<String>,
    pub(super) join_timer: Option<(Instant, JoinTimer)>,
    pub(super) sync_timer: Option<(Instant, i32)>,
    pub(super) new_member_added: bool,
    /// The metadata record must be written (see `take_store`).
    pub(super) store: bool,
    /// A background write of it is on its way.
    pub(super) queued: bool,
}

pub(super) fn join_err(code: i16, member_id: &str) -> JoinGroupResponse {
    JoinGroupResponse::default().with_error_code(code).with_member_id(s(member_id))
}

pub(super) fn send<T>(tx: oneshot::Sender<T>, v: T) {
    let _ = tx.send(v); // the client may be gone; nothing to do then
}

impl Group {
    pub(super) fn new() -> Group {
        Group {
            state: State::Empty,
            prev: State::Empty,
            generation: 0,
            protocol_type: None,
            protocol: None,
            leader: None,
            members: BTreeMap::new(),
            pending: HashMap::new(),
            pending_sync: HashSet::new(),
            join_timer: None,
            sync_timer: None,
            new_member_added: false,
            store: false,
            queued: false,
        }
    }

    /// The group as loaded from its last metadata record (GroupMetadataManager.replay of a
    /// GroupMetadataValue, then onLoaded reschedules every member's heartbeat).
    pub(super) fn restore(meta: GroupMeta, now: Instant) -> Group {
        let mut g = Group::new();
        g.state = if meta.members.is_empty() { State::Empty } else { State::Stable };
        g.prev = g.state;
        g.generation = meta.generation;
        g.protocol_type = Some(meta.protocol_type).filter(|t| !t.is_empty());
        g.leader = meta.leader;
        for m in meta.members {
            let session = ms(m.session_ms);
            let protocols = meta.protocol.iter().map(|p| (p.clone(), m.subscription.clone())).collect();
            g.members.insert(
                m.id,
                Member {
                    instance_id: m.instance_id,
                    protocols,
                    session,
                    rebalance: ms(m.rebalance_ms),
                    assignment: m.assignment,
                    join_tx: None,
                    sync_tx: None,
                    is_new: false,
                    heartbeat: Some(now + session),
                    client_id: String::new(),
                    client_host: String::new(),
                },
            );
        }
        g.protocol = meta.protocol;
        g
    }

    /// The metadata record to write, if the state machine asked for one: (generation, record).
    /// The caller writes it, then calls `stored`.
    pub(super) fn take_store(&mut self) -> Option<(i32, GroupMeta)> {
        if !std::mem::take(&mut self.store) {
            return None;
        }
        let members = self
            .members
            .iter()
            .map(|(id, m)| MemberMeta {
                id: id.clone(),
                instance_id: m.instance_id.clone(),
                session_ms: m.session.as_millis() as i32,
                rebalance_ms: m.rebalance.as_millis() as i32,
                subscription: m.metadata(self.protocol.as_deref()),
                assignment: m.assignment.clone(),
            })
            .collect();
        let meta = GroupMeta {
            generation: self.generation,
            protocol_type: self.protocol_type.clone().unwrap_or_default(),
            protocol: self.protocol.clone(),
            leader: self.leader.clone(),
            members,
        };
        Some((self.generation, meta))
    }

    /// The record of `generation` was written (`ok`) or not. Kafka's SyncGroup appendFuture: only
    /// a group still completing that generation goes on, to Stable with the leader's assignment,
    /// or on failure every member gets the error and the group rebalances.
    pub(super) fn stored(&mut self, generation: i32, ok: bool, now: Instant) {
        if self.state != State::CompletingRebalance || self.generation != generation {
            return; // an emptied group, or one that moved on while the record was written
        }
        if ok {
            self.propagate_assignment(0, now);
            self.transition(State::Stable);
        } else {
            for m in self.members.values_mut() {
                m.assignment = Bytes::new();
            }
            self.propagate_assignment(COORDINATOR_NOT_AVAILABLE, now);
            self.maybe_prepare_rebalance_or_complete_join(now);
        }
    }

    /// Answers every parked JoinGroup/SyncGroup with `code` (the group is converted to a consumer
    /// group: ClassicGroup.completeAllJoinFutures / completeAllSyncFutures).
    pub(super) fn fail_parked(&mut self, code: i16) {
        for (id, m) in self.members.iter_mut() {
            if let Some(tx) = m.join_tx.take() {
                send(tx, join_err(code, id));
            }
            if let Some(tx) = m.sync_tx.take() {
                send(tx, SyncGroupResponse::default().with_error_code(code));
            }
        }
    }

    pub(super) fn transition(&mut self, to: State) {
        self.prev = self.state;
        self.state = to;
    }

    pub(super) fn is_leader(&self, id: &str) -> bool {
        self.leader.as_deref() == Some(id)
    }

    pub(super) fn static_member(&self, instance: &str) -> Option<String> {
        self.members.iter().find(|(_, m)| m.instance_id.as_deref() == Some(instance)).map(|(id, _)| id.clone())
    }

    pub(super) fn rebalance_timeout(&self) -> Duration {
        self.members.values().map(|m| m.rebalance).max().unwrap_or_default()
    }

    pub(super) fn all_joined(&self) -> bool {
        self.pending.is_empty() && self.members.values().all(|m| m.join_tx.is_some())
    }

    /// ClassicGroup.supportsProtocols.
    pub(super) fn supports(&self, j: &Join) -> bool {
        if self.state == State::Empty {
            return !j.protocol_type.is_empty() && !j.protocols.is_empty();
        }
        self.protocol_type.as_deref() == Some(j.protocol_type.as_str())
            && j.protocols.iter().any(|(n, _)| self.members.values().all(|m| m.protocols.iter().any(|(p, _)| p == n)))
    }

    /// ClassicGroup.selectProtocol: each member votes for its first protocol that every member supports.
    pub(super) fn select_protocol(&self) -> Option<String> {
        let first = self.members.values().next()?;
        let candidates: Vec<&str> = first
            .protocols
            .iter()
            .map(|(n, _)| n.as_str())
            .filter(|n| self.members.values().all(|m| m.protocols.iter().any(|(p, _)| p == n)))
            .collect();
        let mut votes: BTreeMap<&str, usize> = BTreeMap::new();
        for m in self.members.values() {
            if let Some((n, _)) = m.protocols.iter().find(|(n, _)| candidates.contains(&n.as_str())) {
                *votes.entry(n.as_str()).or_default() += 1;
            }
        }
        candidates
            .into_iter()
            .max_by_key(|c| (votes.get(c).copied().unwrap_or(0), std::cmp::Reverse(*c)))
            .map(String::from)
    }

    /// ClassicGroup.validateMember.
    pub(super) fn validate_member(&self, id: &str, instance: Option<&str>) -> Result<(), i16> {
        if let Some(inst) = instance {
            match self.static_member(inst) {
                None => return Err(UNKNOWN_MEMBER_ID),
                Some(existing) if existing != id => return Err(FENCED_INSTANCE_ID),
                _ => {}
            }
        }
        if self.members.contains_key(id) { Ok(()) } else { Err(UNKNOWN_MEMBER_ID) }
    }

    pub(super) fn member_list(&self) -> Vec<JoinGroupResponseMember> {
        self.members
            .iter()
            .map(|(id, m)| {
                JoinGroupResponseMember::default()
                    .with_member_id(s(id))
                    .with_group_instance_id(m.instance_id.as_deref().map(s))
                    .with_metadata(m.metadata(self.protocol.as_deref()))
            })
            .collect()
    }

    pub(super) fn join_ok(&self, member_id: &str, with_members: bool) -> JoinGroupResponse {
        JoinGroupResponse::default()
            .with_generation_id(self.generation)
            .with_protocol_type(self.protocol_type.as_deref().map(s))
            .with_protocol_name(self.protocol.as_deref().map(s))
            .with_leader(s(self.leader.as_deref().unwrap_or("")))
            .with_member_id(s(member_id))
            .with_members(if with_members { self.member_list() } else { vec![] })
    }

    // --- JoinGroup -----------------------------------------------------------

    /// GroupMetadataManager.classicGroupJoinNewMember.
    pub(super) fn join_new(&mut self, j: Join, version: i16, tx: JoinTx, now: Instant) {
        if !self.supports(&j) {
            return send(tx, join_err(INCONSISTENT_GROUP_PROTOCOL, ""));
        }
        // ClassicGroupMember id: the instance id or else the client id, then a UUID.
        let id = format!("{}-{}", j.instance_id.as_deref().unwrap_or(&j.client_id), Uuid::new_v4());
        match j.instance_id.as_deref().map(|i| self.static_member(i)) {
            Some(Some(old)) => self.replace_static_member(old, id, j, version, tx, now),
            Some(None) => self.add_member(id, j, tx, now),
            None if version >= 4 => {
                self.pending.insert(id.clone(), now + j.session);
                send(tx, join_err(MEMBER_ID_REQUIRED, &id))
            }
            None => self.add_member(id, j, tx, now),
        }
    }

    /// GroupMetadataManager.classicGroupJoinExistingMember.
    pub(super) fn join_existing(&mut self, j: Join, tx: JoinTx, now: Instant) {
        let id = j.member_id.clone();
        if !self.supports(&j) {
            return send(tx, join_err(INCONSISTENT_GROUP_PROTOCOL, &id));
        }
        if self.pending.contains_key(&id) {
            return self.add_member(id, j, tx, now);
        }
        if let Err(code) = self.validate_member(&id, j.instance_id.as_deref()) {
            return send(tx, join_err(code, &id));
        }
        let same = self.members[&id].protocols == j.protocols;
        match self.state {
            State::PreparingRebalance => self.update_member_then_rebalance(&id, j, tx, now),
            State::CompletingRebalance if same => send(tx, self.join_ok(&id, self.is_leader(&id))),
            State::Stable if same && !self.is_leader(&id) => send(tx, self.join_ok(&id, false)),
            State::CompletingRebalance | State::Stable => self.update_member_then_rebalance(&id, j, tx, now),
            State::Empty => send(tx, join_err(UNKNOWN_MEMBER_ID, &id)),
        }
    }

    pub(super) fn update_member(&mut self, id: &str, j: Join, tx: JoinTx) {
        let m = self.members.get_mut(id).expect("invariant: callers validated the member");
        m.protocols = j.protocols;
        m.rebalance = j.rebalance;
        m.session = j.session;
        m.join_tx = Some(tx); // replaces (and so fails) any earlier parked join of this member
    }

    pub(super) fn update_member_then_rebalance(&mut self, id: &str, j: Join, tx: JoinTx, now: Instant) {
        self.update_member(id, j, tx);
        self.maybe_prepare_rebalance_or_complete_join(now);
    }

    /// ClassicGroup.computeSubscribedTopics: None when unknown (not the consumer protocol, or
    /// member metadata that does not parse).
    pub(super) fn subscribed_topics(&self) -> Option<HashSet<String>> {
        if self.protocol_type.as_deref() != Some("consumer") {
            return None;
        }
        if self.members.is_empty() {
            return Some(HashSet::new());
        }
        let protocol = self.protocol.as_deref()?;
        let mut all = HashSet::new();
        for m in self.members.values() {
            let sub = super::consumer::decode_subscription(&m.metadata(Some(protocol)))?;
            all.extend(sub.topics.iter().map(|t| t.to_string()));
        }
        Some(all)
    }

    /// addMemberThenRebalanceOrCompleteJoin.
    pub(super) fn add_member(&mut self, id: String, j: Join, tx: JoinTx, now: Instant) {
        if self.state == State::PreparingRebalance && self.prev == State::Empty {
            self.new_member_added = true;
        }
        if self.members.is_empty() {
            self.protocol_type = Some(j.protocol_type.clone());
        }
        if self.leader.is_none() {
            self.leader = Some(id.clone());
        }
        self.pending.remove(&id);
        let m = Member {
            instance_id: j.instance_id,
            protocols: j.protocols,
            session: j.session,
            rebalance: j.rebalance,
            assignment: Bytes::new(),
            join_tx: Some(tx),
            sync_tx: None,
            is_new: true,
            // A new member can't heartbeat while its join is parked; Kafka bounds that wait instead.
            heartbeat: Some(now + NEW_MEMBER_JOIN_TIMEOUT),
            client_id: j.client_id,
            client_host: j.client_host,
        };
        self.members.insert(id, m);
        self.maybe_prepare_rebalance_or_complete_join(now);
    }

    /// updateStaticMemberThenRebalanceOrCompleteJoin: a static member rejoined with an unknown
    /// member id; it takes over the old id's place (and assignment), fencing the old one.
    pub(super) fn replace_static_member(
        &mut self,
        old: String,
        new: String,
        j: Join,
        version: i16,
        tx: JoinTx,
        now: Instant,
    ) {
        let current_leader = self.leader.clone();
        let mut m = self.members.remove(&old).expect("invariant: `old` came from static_member");
        if let Some(t) = m.join_tx.take() {
            send(t, join_err(FENCED_INSTANCE_ID, &old));
        }
        if let Some(t) = m.sync_tx.take() {
            send(t, SyncGroupResponse::default().with_error_code(FENCED_INSTANCE_ID));
        }
        if self.is_leader(&old) {
            self.leader = Some(new.clone());
        }
        m.heartbeat = Some(now + m.session);
        // The new instance is a new ClassicGroupMember (replaceStaticMember), with its own client.
        (m.client_id, m.client_host) = (j.client_id.clone(), j.client_host.clone());
        self.members.insert(new.clone(), m);
        self.update_member(&new, j, tx);

        match self.state {
            State::Stable if self.select_protocol() == self.protocol => {
                // Nothing the assignment depends on changed: no rebalance. The new id is written
                // first, so the fenced old id stays fenced after a restart; join_group answers
                // once that write is done (and with its error if it failed).
                self.store = true;
                let is_leader = self.is_leader(&new);
                let resp = if version >= 9 {
                    self.join_ok(&new, is_leader).with_skip_assignment(is_leader)
                } else {
                    self.join_ok(&new, false).with_leader(s(current_leader.as_deref().unwrap_or("")))
                };
                let m = self.members.get_mut(&new).expect("invariant: inserted above");
                let tx = m.join_tx.take().expect("invariant: update_member parked this join");
                send(tx, resp);
            }
            State::Stable => self.maybe_prepare_rebalance_or_complete_join(now),
            State::CompletingRebalance => self.prepare_rebalance(now),
            _ => self.maybe_complete_join_phase(now),
        }
    }

    // --- rebalance -----------------------------------------------------------

    pub(super) fn maybe_prepare_rebalance_or_complete_join(&mut self, now: Instant) {
        if self.state == State::PreparingRebalance {
            self.maybe_complete_join_phase(now);
        } else {
            self.prepare_rebalance(now);
        }
    }

    pub(super) fn prepare_rebalance(&mut self, now: Instant) {
        if self.state == State::CompletingRebalance {
            for m in self.members.values_mut() {
                m.assignment = Bytes::new();
            }
            self.propagate_assignment(REBALANCE_IN_PROGRESS, now);
        }
        self.pending_sync.clear();
        self.sync_timer = None;
        let initial = self.state == State::Empty;
        if initial {
            // A new group waits a little for more members before its first generation.
            let remaining = self.rebalance_timeout().saturating_sub(INITIAL_REBALANCE_DELAY);
            let t = JoinTimer::Initial { delay: INITIAL_REBALANCE_DELAY, remaining };
            self.join_timer = Some((now + INITIAL_REBALANCE_DELAY, t));
        }
        self.transition(State::PreparingRebalance);
        if !initial {
            if self.all_joined() {
                self.complete_join(now);
            } else {
                self.join_timer = Some((now + self.rebalance_timeout(), JoinTimer::Complete));
            }
        }
    }

    pub(super) fn maybe_complete_join_phase(&mut self, now: Instant) {
        if self.state == State::PreparingRebalance && self.prev != State::Empty && self.all_joined() {
            self.complete_join(now);
        }
    }

    /// completeClassicGroupJoin: drop dynamic members that didn't rejoin, start the next generation,
    /// answer every parked join (the leader gets the member list) and wait for SyncGroup.
    pub(super) fn complete_join(&mut self, now: Instant) {
        self.join_timer = None;
        let gone: Vec<String> = self
            .members
            .iter()
            .filter(|(_, m)| m.join_tx.is_none() && m.instance_id.is_none())
            .map(|(id, _)| id.clone())
            .collect();
        for id in gone {
            self.remove(&id);
        }
        if !self.elect_joined_leader() && !self.members.is_empty() {
            // Nobody rejoined: wait until session expiry removes the silent members.
            self.join_timer = Some((now + self.rebalance_timeout(), JoinTimer::Complete));
            return;
        }
        self.generation += 1;
        self.pending_sync.clear();
        if self.members.is_empty() {
            self.protocol = None;
            self.transition(State::Empty);
            self.store = true;
            return;
        }
        self.protocol = self.select_protocol();
        self.transition(State::CompletingRebalance);
        let ids: Vec<String> = self.members.keys().cloned().collect();
        for id in ids {
            let resp = self.join_ok(&id, self.is_leader(&id));
            let m = self.members.get_mut(&id).expect("invariant: ids are the current members");
            if let Some(tx) = m.join_tx.take() {
                send(tx, resp);
            }
            m.heartbeat = Some(now + m.session);
            m.is_new = false;
            self.pending_sync.insert(id);
        }
        self.sync_timer = Some((now + self.rebalance_timeout(), self.generation));
    }

    /// ClassicGroup.maybeElectNewJoinedLeader.
    pub(super) fn elect_joined_leader(&mut self) -> bool {
        let Some(leader) = &self.leader else { return false };
        if self.members.get(leader).is_some_and(|m| m.join_tx.is_some()) {
            return true;
        }
        match self.members.iter().find(|(_, m)| m.join_tx.is_some()) {
            Some((id, _)) => {
                self.leader = Some(id.clone());
                true
            }
            None => false,
        }
    }

    /// Answers every parked SyncGroup with its assignment (or `error`).
    pub(super) fn propagate_assignment(&mut self, error: i16, now: Instant) {
        let (pt, pn) = (self.protocol_type.as_deref().map(s), self.protocol.as_deref().map(s));
        for m in self.members.values_mut() {
            if let Some(tx) = m.sync_tx.take() {
                let mut r = SyncGroupResponse::default().with_error_code(error).with_assignment(m.assignment.clone());
                if error == 0 {
                    r = r.with_protocol_type(pt.clone()).with_protocol_name(pn.clone());
                }
                send(tx, r);
                m.heartbeat = Some(now + m.session);
            }
        }
    }

    /// ClassicGroup.remove. Dropping the member's parked senders answers them with an error.
    pub(super) fn remove(&mut self, id: &str) {
        self.members.remove(id);
        if self.is_leader(id) {
            self.leader = self.members.keys().next().cloned();
        }
        self.pending.remove(id);
        self.pending_sync.remove(id);
    }

    /// removeMemberAndUpdateClassicGroup (session expiry).
    pub(super) fn remove_member_and_update(&mut self, id: &str, now: Instant) {
        self.remove(id);
        match self.state {
            State::Stable | State::CompletingRebalance => self.maybe_prepare_rebalance_or_complete_join(now),
            State::PreparingRebalance if self.all_joined() => self.complete_join(now),
            _ => {}
        }
    }

    /// Fires whatever timers are due.
    pub(super) fn tick(&mut self, now: Instant) {
        let expired: Vec<String> = self.pending.iter().filter(|(_, d)| **d <= now).map(|(id, _)| id.clone()).collect();
        for id in expired {
            self.pending.remove(&id);
            if self.state == State::PreparingRebalance && self.all_joined() {
                self.complete_join(now);
            }
        }
        let expired: Vec<String> = self
            .members
            .iter()
            .filter(|(_, m)| m.heartbeat.is_some_and(|d| d <= now))
            .map(|(id, _)| id.clone())
            .collect();
        for id in expired {
            // An earlier removal in this loop may have rebalanced and rescheduled it.
            let Some(m) = self.members.get_mut(&id).filter(|m| m.heartbeat.is_some_and(|d| d <= now)) else { continue };
            m.heartbeat = None;
            // Members parked in a rebalance count as alive; new members don't (hasSatisfiedHeartbeat).
            if m.is_new || (m.join_tx.is_none() && m.sync_tx.is_none()) {
                tracing::info!("member {id} session expired");
                self.remove_member_and_update(&id, now);
            }
        }
        if let Some((at, t)) = self.join_timer
            && at <= now
        {
            self.join_timer = None;
            match t {
                JoinTimer::Initial { delay, remaining } if self.new_member_added && !remaining.is_zero() => {
                    self.new_member_added = false;
                    let next = INITIAL_REBALANCE_DELAY.min(remaining);
                    let t = JoinTimer::Initial { delay: next, remaining: remaining.saturating_sub(delay) };
                    self.join_timer = Some((now + next, t));
                }
                _ => self.complete_join(now),
            }
        }
        if let Some((at, generation)) = self.sync_timer
            && at <= now
        {
            self.sync_timer = None;
            // expirePendingSync: members that never sent SyncGroup are dropped.
            let late =
                matches!(self.state, State::CompletingRebalance | State::Stable) && !self.pending_sync.is_empty();
            if generation == self.generation && late {
                let ids: Vec<String> = self.pending_sync.drain().collect();
                for id in ids {
                    self.remove(&id);
                }
                self.prepare_rebalance(now);
            }
        }
    }

    // --- SyncGroup / Heartbeat / LeaveGroup -----------------------------------

    /// classicGroupSyncToClassicGroup.
    pub(super) fn sync(&mut self, r: SyncGroupRequest, tx: SyncTx) {
        let id = r.member_id.to_string();
        let err = |code| SyncGroupResponse::default().with_error_code(code);
        if self.state == State::Empty {
            return send(tx, err(UNKNOWN_MEMBER_ID));
        }
        if let Err(code) = self.validate_member(&id, r.group_instance_id.as_deref()) {
            return send(tx, err(code));
        }
        if r.generation_id != self.generation {
            return send(tx, err(ILLEGAL_GENERATION));
        }
        let inconsistent = |req: &Option<StrBytes>, ours: &Option<String>| matches!((req, ours), (Some(a), Some(b)) if a.as_str() != b);
        if inconsistent(&r.protocol_type, &self.protocol_type) || inconsistent(&r.protocol_name, &self.protocol) {
            return send(tx, err(INCONSISTENT_GROUP_PROTOCOL));
        }
        match self.state {
            State::PreparingRebalance => send(tx, err(REBALANCE_IN_PROGRESS)),
            State::CompletingRebalance => {
                self.members.get_mut(&id).expect("invariant: validate_member passed").sync_tx = Some(tx);
                self.remove_pending_sync(&id);
                if self.is_leader(&id) {
                    let mut assignments: HashMap<String, Bytes> =
                        r.assignments.into_iter().map(|a| (a.member_id.to_string(), a.assignment)).collect();
                    for (mid, m) in self.members.iter_mut() {
                        m.assignment = assignments.remove(mid).unwrap_or_default();
                    }
                    // Kafka answers only once the GroupMetadata record is written, so members that
                    // got this generation find it again after a restart: `stored` continues.
                    self.store = true;
                }
            }
            State::Stable => {
                self.remove_pending_sync(&id);
                let resp = SyncGroupResponse::default()
                    .with_protocol_type(self.protocol_type.as_deref().map(s))
                    .with_protocol_name(self.protocol.as_deref().map(s))
                    .with_assignment(self.members[&id].assignment.clone());
                send(tx, resp)
            }
            State::Empty => unreachable!("Empty was answered at the top"),
        }
    }

    pub(super) fn remove_pending_sync(&mut self, id: &str) {
        self.pending_sync.remove(id);
        if self.pending_sync.is_empty() {
            self.sync_timer = None;
        }
    }

    /// classicGroupHeartbeatToClassicGroup.
    pub(super) fn heartbeat(&mut self, r: &HeartbeatRequest, now: Instant) -> i16 {
        let id = r.member_id.as_str();
        if let Err(code) = self.validate_member(id, r.group_instance_id.as_deref()) {
            return code;
        }
        if r.generation_id != self.generation {
            return ILLEGAL_GENERATION;
        }
        let m = self.members.get_mut(id).expect("invariant: validate_member passed");
        m.heartbeat = Some(now + m.session);
        if self.state == State::PreparingRebalance { REBALANCE_IN_PROGRESS } else { 0 }
    }

    /// classicGroupLeaveToClassicGroup.
    pub(super) fn leave(&mut self, members: Vec<MemberIdentity>, now: Instant) -> Vec<MemberResponse> {
        let mut out = vec![];
        for mi in members {
            let id = mi.member_id.to_string();
            let instance = mi.group_instance_id.as_deref();
            let code = if id.is_empty() {
                // Admin removal by group.instance.id alone.
                match instance.and_then(|i| self.static_member(i)) {
                    Some(sid) => {
                        self.remove(&sid);
                        0
                    }
                    None => UNKNOWN_MEMBER_ID,
                }
            } else if self.pending.remove(&id).is_some() {
                0
            } else {
                match self.validate_member(&id, instance) {
                    Ok(()) => {
                        self.remove(&id);
                        0
                    }
                    Err(c) => c,
                }
            };
            out.push(
                MemberResponse::default()
                    .with_member_id(mi.member_id)
                    .with_group_instance_id(mi.group_instance_id)
                    .with_error_code(code),
            );
        }
        // Like Kafka, any member answered without error (pending ids included) moves the group on.
        if out.iter().any(|m| m.error_code == 0) {
            match self.state {
                State::Stable | State::CompletingRebalance => self.maybe_prepare_rebalance_or_complete_join(now),
                State::PreparingRebalance => self.maybe_complete_join_phase(now),
                State::Empty => {}
            }
        }
        out
    }

    /// ClassicGroup.validateOffsetCommit.
    pub(super) fn validate_commit(&self, member_id: &str, instance: Option<&str>, generation: i32) -> Result<(), i16> {
        if generation < 0 && self.state == State::Empty {
            return Ok(()); // simple (assign-based) consumer or admin client
        }
        if generation >= 0 || !member_id.is_empty() || instance.is_some() {
            self.validate_member(member_id, instance)?;
            if generation != self.generation {
                return Err(ILLEGAL_GENERATION);
            }
        } else if self.state != State::Empty {
            return Err(UNKNOWN_MEMBER_ID);
        }
        if self.state == State::CompletingRebalance {
            return Err(REBALANCE_IN_PROGRESS);
        }
        Ok(())
    }

    pub(super) fn describe(&self, group_id: GroupId) -> DescribedGroup {
        let stable = self.state == State::Stable;
        let members = self
            .members
            .iter()
            .map(|(id, m)| {
                let d = DescribedGroupMember::default()
                    .with_member_id(s(id))
                    .with_group_instance_id(m.instance_id.as_deref().map(s))
                    .with_client_id(s(&m.client_id))
                    .with_client_host(s(&m.client_host));
                if stable {
                    d.with_member_metadata(m.metadata(self.protocol.as_deref()))
                        .with_member_assignment(m.assignment.clone())
                } else {
                    d
                }
            })
            .collect();
        DescribedGroup::default()
            .with_group_id(group_id)
            .with_group_state(s(self.state.name()))
            .with_protocol_type(s(self.protocol_type.as_deref().unwrap_or("")))
            .with_protocol_data(s(if stable { self.protocol.as_deref().unwrap_or("") } else { "" }))
            .with_members(members)
    }
}
