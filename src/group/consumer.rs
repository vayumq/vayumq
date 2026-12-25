// SPDX-License-Identifier: AGPL-3.0-only
// Copyright (c) 2026 Cubiconix Technologies Private Limited

//! The consumer group protocol (KIP-848, `group.protocol=consumer`): Kafka's `ConsumerGroup`,
//! `ConsumerGroupMember`, `CurrentAssignmentBuilder`, `TargetAssignmentBuilder` and the
//! `consumerGroup*` / `classicGroup*ToConsumerGroup` methods of `GroupMetadataManager`.
//! Pure in-memory logic, no I/O: `group.rs` decodes requests, takes the groups lock and calls in.
//!
//! A heartbeat (1) creates or updates the member; a changed subscription, assignor or subscribed
//! topic metadata bumps the group epoch; (2) a group epoch above the assignment epoch recomputes
//! every member's target assignment with the server-side assignor; (3) the member's current
//! assignment moves one step towards its target (`reconcile`): partitions it must give up are
//! revoked first, at its current epoch (UNREVOKED_PARTITIONS), and only once the member no
//! longer reports them does it move to the target epoch and get the new partitions; partitions
//! another member still owns are held back (UNRELEASED_PARTITIONS) until released.
//!
//! Members that use the classic protocol (JoinGroup/SyncGroup) can be in a consumer group too:
//! a classic group is converted when the first consumer-protocol member joins (online upgrade,
//! `group.consumer.migration.policy`), and classic members are then served the server-side
//! assignment through JoinGroup/SyncGroup, asked to rejoin with REBALANCE_IN_PROGRESS.
//!
//! Invariants:
//! - a partition is owned (assigned or pending revocation) by at most one member (`owners`);
//! - a member's assigned partitions are a subset of its target, except partitions being revoked;
//! - `epoch >= assignment_epoch`; members' epochs never exceed the assignment epoch.
//!
//! The whole group is one JSON snapshot record (`offsets.rs` type 6), written whenever `dirty`
//! (Kafka writes per-member delta records instead).

use std::collections::{BTreeSet, HashMap};

use bytes::BytesMut;
use kafka_protocol::messages::consumer_group_describe_response as cgd;
use kafka_protocol::messages::consumer_protocol_assignment::TopicPartition as AssignedTopic;
use kafka_protocol::protocol::{Decodable, Encodable};
use serde::{Deserialize, Serialize};

use super::assignor::{self, Spec};
use super::*;

/// Partition -> the epoch it was assigned at, per topic id.
pub(super) type Parts = BTreeMap<Uuid, BTreeMap<i32, i32>>;
/// Partitions per topic id.
pub(super) type Assignment = BTreeMap<Uuid, BTreeSet<i32>>;

pub(super) const LEAVE_EPOCH: i32 = -1;
pub(super) const STATIC_LEAVE_EPOCH: i32 = -2;
/// KIP-848 regexes are resolved again at most this often (GroupMetadataManager
/// REGEX_BATCH_REFRESH_MIN_INTERVAL_MS); Kafka also refreshes on a 10 min timer.
const REGEX_REFRESH: Duration = Duration::from_secs(10);
const CONSUMER_PROTOCOL: &str = "consumer";
pub(super) const UNSUPPORTED_VERSION: i16 = 35;
pub(super) const FENCED_MEMBER_EPOCH: i16 = 110;
pub(super) const UNRELEASED_INSTANCE_ID: i16 = 111;
pub(super) const UNSUPPORTED_ASSIGNOR: i16 = 112;
pub(super) const STALE_MEMBER_EPOCH: i16 = 113;
pub(super) const INVALID_REGULAR_EXPRESSION: i16 = 128;

/// `group.consumer.migration.policy` (ConsumerGroupMigrationPolicy).
#[derive(Clone, Copy, PartialEq, Eq, Debug, clap::ValueEnum)]
pub enum Migration {
    Disabled,
    Upgrade,
    Downgrade,
    Bidirectional,
}

/// Broker settings of the consumer group protocol (GroupCoordinatorConfig `group.consumer.*`).
#[derive(Clone, Debug)]
pub struct Config {
    /// `group.consumer.assignors`: server-side assignors, the first is the default.
    pub assignors: Vec<String>,
    pub migration: Migration,
    /// `group.consumer.session.timeout.ms`
    pub session_ms: i32,
    /// `group.consumer.heartbeat.interval.ms`
    pub heartbeat_ms: i32,
}

impl Default for Config {
    fn default() -> Config {
        Config {
            assignors: assignor::ALL.iter().map(|a| a.to_string()).collect(),
            migration: Migration::Bidirectional,
            session_ms: 45_000,
            heartbeat_ms: 5_000,
        }
    }
}

impl Config {
    pub fn validate(&self) -> Result<(), String> {
        if self.assignors.is_empty() {
            return Err("group.consumer.assignors must name at least one assignor".into());
        }
        match self.assignors.iter().find(|a| !assignor::ALL.contains(&a.as_str())) {
            Some(a) => Err(format!("unknown assignor {a} (supported: {})", assignor::ALL.join(", "))),
            None => Ok(()),
        }
    }
    pub(super) fn upgrade(&self) -> bool {
        matches!(self.migration, Migration::Upgrade | Migration::Bidirectional)
    }
    fn downgrade(&self) -> bool {
        matches!(self.migration, Migration::Downgrade | Migration::Bidirectional)
    }
}

/// The cluster's topics, as one request sees them.
pub(super) struct Topics {
    by_name: HashMap<String, (Uuid, i32)>,
    by_id: HashMap<Uuid, (String, i32)>,
}

impl Topics {
    pub(super) fn new(infos: Vec<crate::data::TopicInfo>) -> Topics {
        let by_id = infos.iter().map(|t| (t.id, (t.name.clone(), t.partitions))).collect();
        let by_name = infos.into_iter().map(|t| (t.name, (t.id, t.partitions))).collect();
        Topics { by_name, by_id }
    }
    pub(super) fn id(&self, name: &str) -> Option<Uuid> {
        self.by_name.get(name).map(|t| t.0)
    }
    pub(super) fn name(&self, id: &Uuid) -> Option<&str> {
        self.by_id.get(id).map(|t| t.0.as_str())
    }
    pub(super) fn partitions(&self, name: &str) -> Option<i32> {
        self.by_name.get(name).map(|t| t.1)
    }
}

#[derive(Clone, Copy, PartialEq, Eq, Debug, Default, Serialize, Deserialize)]
pub(super) enum MemberState {
    #[default]
    Stable,
    UnrevokedPartitions,
    UnreleasedPartitions,
}

/// What a member that uses the classic protocol sent in JoinGroup (ClassicMemberMetadata).
#[derive(Clone, Debug, PartialEq, Default, Serialize, Deserialize)]
pub(super) struct Classic {
    pub(super) session_ms: i32,
    /// (name, metadata) in the member's preference order.
    pub(super) protocols: Vec<(String, Vec<u8>)>,
}

#[derive(Clone, Debug, PartialEq, Default, Serialize, Deserialize)]
pub(super) struct Member {
    pub(super) instance_id: Option<String>,
    pub(super) rack_id: Option<String>,
    pub(super) client_id: String,
    pub(super) client_host: String,
    pub(super) rebalance_timeout_ms: i32,
    /// Subscribed topic names, sorted.
    pub(super) topics: Vec<String>,
    /// Subscribed regex, "" for none.
    pub(super) regex: String,
    pub(super) assignor: Option<String>,
    pub(super) epoch: i32,
    pub(super) prev_epoch: i32,
    pub(super) state: MemberState,
    pub(super) assigned: Parts,
    pub(super) revoking: Parts,
    pub(super) target: Assignment,
    pub(super) classic: Option<Classic>,
}

impl Member {
    fn set_epoch(&mut self, epoch: i32) {
        self.prev_epoch = self.epoch;
        self.epoch = epoch;
    }
    fn reconciled_to(&self, epoch: i32) -> bool {
        self.state == MemberState::Stable && self.epoch == epoch
    }
    fn session(&self, cfg: &Config) -> Duration {
        ms(self.classic.as_ref().map_or(cfg.session_ms, |c| c.session_ms))
    }
}

/// Deadlines of a member (Kafka's timer keys); not stored.
#[derive(Default)]
struct Timers {
    session: Option<Instant>,
    /// Revocation deadline for the epoch the member is revoking at.
    rebalance: Option<(Instant, i32)>,
    /// Classic members: rejoin after REBALANCE_IN_PROGRESS, SyncGroup after JoinGroup.
    join: Option<Instant>,
    sync: Option<Instant>,
}

/// A decoded ConsumerGroupHeartbeat; None fields didn't change since the last heartbeat.
pub(super) struct Heartbeat {
    pub(super) member_id: String,
    pub(super) epoch: i32,
    pub(super) instance_id: Option<String>,
    pub(super) rack_id: Option<String>,
    pub(super) rebalance_timeout_ms: i32,
    pub(super) topics: Option<Vec<String>>,
    pub(super) regex: Option<String>,
    pub(super) assignor: Option<String>,
    pub(super) owned: Option<Assignment>,
    pub(super) client_id: String,
    pub(super) client_host: String,
}

pub(super) struct HeartbeatOk {
    pub(super) member_id: String,
    pub(super) epoch: i32,
    pub(super) assignment: Option<Assignment>,
}

pub(super) type Error = (i16, String);

fn err<T>(code: i16, msg: impl Into<String>) -> Result<T, Error> {
    Err((code, msg.into()))
}

#[derive(Clone)]
struct Resolved {
    topics: BTreeSet<String>,
    at: Instant,
}

#[derive(Default, Serialize, Deserialize)]
pub(super) struct ConsumerGroup {
    pub(super) epoch: i32,
    pub(super) assignment_epoch: i32,
    pub(super) members: BTreeMap<String, Member>,
    /// Hash of the subscribed topics' ids and sizes (Kafka's metadata hash); 0 = not known, the
    /// next heartbeat records it without a bump.
    metadata_hash: u64,
    #[serde(skip)]
    timers: HashMap<String, Timers>,
    /// Partition -> (owning member, assignment epoch): assigned or pending revocation.
    #[serde(skip)]
    owners: HashMap<(Uuid, i32), (String, i32)>,
    #[serde(skip)]
    regexes: HashMap<String, Resolved>,
    /// The snapshot record must be written.
    #[serde(skip)]
    pub(super) dirty: bool,
    /// A background write of it is on its way.
    #[serde(skip)]
    pub(super) queued: bool,
}

/// `^(?:re)$`: Kafka matches the whole topic name (RE2J `matcher().matches()`).
fn compile(re: &str) -> Result<regex_automata::meta::Regex, String> {
    regex_automata::meta::Regex::new(&format!("^(?:{re})$")).map_err(|e| e.to_string())
}

fn keys(p: &Parts) -> Assignment {
    p.iter().map(|(t, ps)| (*t, ps.keys().copied().collect())).collect()
}

fn owns_any(owned: Option<&Assignment>, parts: &Parts) -> bool {
    let Some(owned) = owned else { return true }; // not reported: assume nothing was released
    owned.iter().any(|(t, ps)| parts.get(t).is_some_and(|r| ps.iter().any(|p| r.contains_key(p))))
}

impl ConsumerGroup {
    /// The group as loaded from its snapshot (replay + onLoaded: sessions restart, members still
    /// revoking get a new revocation deadline).
    pub(super) fn restore(snapshot: &[u8], cfg: &Config, now: Instant) -> Option<ConsumerGroup> {
        let mut g: ConsumerGroup = serde_json::from_slice(snapshot).ok()?;
        for (id, m) in &g.members {
            for (t, ps) in m.assigned.iter().chain(&m.revoking) {
                for (p, e) in ps {
                    g.owners.insert((*t, *p), (id.clone(), *e));
                }
            }
            let rebalance =
                (m.state == MemberState::UnrevokedPartitions).then(|| (now + ms(m.rebalance_timeout_ms), m.epoch));
            g.timers.insert(id.clone(), Timers { session: Some(now + m.session(cfg)), rebalance, ..Timers::default() });
        }
        Some(g)
    }

    /// The snapshot to write, if anything changed since the last one.
    // Limit: the whole group is written on every change (Kafka writes per-member records); write
    // member deltas if groups of thousands of members churn often
    pub(super) fn take_snapshot(&mut self) -> Option<Bytes> {
        self.queued = false;
        std::mem::take(&mut self.dirty).then(|| Bytes::from(serde_json::to_vec(self).expect("serializable")))
    }

    /// ConsumerGroup.maybeUpdateGroupState.
    pub(super) fn state(&self) -> &'static str {
        if self.members.is_empty() {
            "Empty"
        } else if self.epoch > self.assignment_epoch {
            "Assigning"
        } else if self.members.values().any(|m| !m.reconciled_to(self.assignment_epoch)) {
            "Reconciling"
        } else {
            "Stable"
        }
    }

    fn static_member(&self, instance: &str) -> Option<&String> {
        self.members.iter().find(|(_, m)| m.instance_id.as_deref() == Some(instance)).map(|(id, _)| id)
    }

    /// Puts the member (replacing any with that id), keeping `owners` in step.
    fn put(&mut self, id: &str, m: Member) {
        if let Some(old) = self.members.get(id) {
            if *old == m {
                return;
            }
            for (t, ps) in old.assigned.iter().chain(&old.revoking) {
                for p in ps.keys() {
                    self.owners.remove(&(*t, *p));
                }
            }
        }
        for (t, ps) in m.assigned.iter().chain(&m.revoking) {
            for (p, e) in ps {
                if let Some((other, _)) = self.owners.insert((*t, *p), (id.to_string(), *e))
                    && other != id
                {
                    // ConsumerGroup.addPartitionEpochs refuses this the same way (IllegalStateException).
                    tracing::error!("partition {t}-{p} given to {id} while {other} still owns it");
                    debug_assert!(false, "partition {t}-{p} owned by {other} and {id}");
                }
            }
        }
        self.members.insert(id.to_string(), m);
        self.dirty = true;
    }

    fn remove(&mut self, id: &str) {
        if let Some(old) = self.members.remove(id) {
            for (t, ps) in old.assigned.iter().chain(&old.revoking) {
                for p in ps.keys() {
                    self.owners.remove(&(*t, *p));
                }
            }
            self.dirty = true;
        }
        self.timers.remove(id);
    }

    /// consumerGroupFenceMembers: drop the members and bump the group epoch so the others are
    /// given their partitions.
    fn fence(&mut self, ids: &[String]) {
        if ids.is_empty() {
            return;
        }
        for id in ids {
            tracing::info!("consumer group member {id} removed");
            self.remove(id);
        }
        self.epoch += 1;
        if self.members.is_empty() {
            self.assignment_epoch = self.epoch;
        }
        // Without a topic view here, the next heartbeat records the new subscription's hash; its
        // target assignment is recomputed anyway (the epoch was bumped).
        self.metadata_hash = 0;
        let used: BTreeSet<&str> = self.members.values().map(|m| m.regex.as_str()).collect();
        self.regexes.retain(|re, _| used.contains(re.as_str()));
        self.dirty = true;
    }

    /// The topics a member subscribes to that exist: names plus its regex's matches.
    fn subscribed(&self, m: &Member, topics: &Topics) -> BTreeSet<Uuid> {
        let by_regex = self.regexes.get(&m.regex).filter(|_| !m.regex.is_empty()).map(|r| &r.topics);
        m.topics.iter().chain(by_regex.into_iter().flatten()).filter_map(|n| topics.id(n)).collect()
    }

    /// ModernGroup.computeMetadataHash over every subscribed topic (by name and by regex).
    /// ModernGroup.isSubscribedToTopic: a member names the topic or its regex matched it.
    pub(super) fn subscribed_to(&self, topic: &str) -> bool {
        self.members.values().any(|m| m.topics.iter().any(|t| t == topic))
            || self.regexes.values().any(|r| r.topics.contains(topic))
    }

    fn metadata_hash(&self, topics: &Topics) -> u64 {
        use std::hash::{Hash, Hasher};
        let mut names: BTreeSet<&str> = BTreeSet::new();
        for m in self.members.values() {
            names.extend(m.topics.iter().map(String::as_str));
            if let Some(r) = self.regexes.get(&m.regex).filter(|_| !m.regex.is_empty()) {
                names.extend(r.topics.iter().map(String::as_str));
            }
        }
        let mut h = std::collections::hash_map::DefaultHasher::new();
        for n in names {
            (n, topics.by_name.get(n)).hash(&mut h);
        }
        h.finish().max(1)
    }

    /// The assignor the group uses: the one most members asked for, else the default
    /// (ConsumerGroup.computePreferredServerAssignor).
    pub(super) fn assignor(&self, cfg: &Config) -> String {
        let mut votes: BTreeMap<&str, usize> = BTreeMap::new();
        for a in self.members.values().filter_map(|m| m.assignor.as_deref()) {
            *votes.entry(a).or_default() += 1;
        }
        votes
            .into_iter()
            .max_by_key(|(a, n)| (*n, std::cmp::Reverse(*a)))
            .map_or_else(|| cfg.assignors[0].clone(), |(a, _)| a.to_string())
    }

    /// Resolves the regexes members subscribe to that are new or stale; returns whether any
    /// resolution changed. Only topics `describable` passes are kept (Kafka filters by DESCRIBE).
    fn refresh_regexes(&mut self, topics: &Topics, describable: &dyn Fn(&str) -> bool, now: Instant) -> bool {
        let used: BTreeSet<String> = self.members.values().map(|m| m.regex.clone()).filter(|r| !r.is_empty()).collect();
        self.regexes.retain(|re, _| used.contains(re));
        let mut changed = false;
        for re in used {
            if self.regexes.get(&re).is_some_and(|r| r.at + REGEX_REFRESH > now) {
                continue;
            }
            let matched: BTreeSet<String> = match compile(&re) {
                Ok(rx) => {
                    topics.by_name.keys().filter(|n| rx.is_match(n.as_str()) && describable(n)).cloned().collect()
                }
                Err(e) => {
                    tracing::error!("regex {re:?} no longer compiles ({e}); it matches nothing");
                    BTreeSet::new()
                }
            };
            changed |= self.regexes.get(&re).is_none_or(|r| r.topics != matched);
            self.regexes.insert(re, Resolved { topics: matched, at: now });
        }
        changed
    }

    /// Steps (1) and (2) after a member changed: bump the epoch if needed, then recompute the
    /// target assignment if the epoch moved past it.
    fn update_epoch_and_target(&mut self, bump: bool, topics: &Topics, cfg: &Config) {
        let hash = self.metadata_hash(topics);
        if bump || (self.metadata_hash != 0 && hash != self.metadata_hash) {
            self.epoch += 1;
            tracing::info!("consumer group epoch bumped to {}", self.epoch);
        }
        if self.metadata_hash != hash {
            self.metadata_hash = hash;
            self.dirty = true;
        }
        if self.epoch > self.assignment_epoch {
            self.update_target(topics, cfg);
        }
    }

    /// TargetAssignmentBuilder: run the group's assignor over every member.
    fn update_target(&mut self, topics: &Topics, cfg: &Config) {
        let name = self.assignor(cfg);
        let subscribed: Vec<BTreeSet<Uuid>> = self.members.values().map(|m| self.subscribed(m, topics)).collect();
        let partitions: HashMap<Uuid, i32> =
            subscribed.iter().flatten().filter_map(|t| Some((*t, topics.by_id.get(t)?.1))).collect();
        let specs: Vec<Spec> = self
            .members
            .iter()
            .zip(subscribed)
            .map(|((id, m), topics)| Spec {
                instance_id: m.instance_id.as_deref(),
                member_id: id,
                topics,
                current: &m.target,
            })
            .collect();
        let targets = assignor::assign(&name, &specs, &partitions);
        for (m, target) in self.members.values_mut().zip(targets) {
            m.target = target;
        }
        self.assignment_epoch = self.epoch;
        self.dirty = true;
    }

    /// CurrentAssignmentBuilder.build: one step of the member towards its target.
    fn reconcile(
        &self,
        id: &str,
        m: &Member,
        owned: Option<&Assignment>,
        sub_changed: bool,
        topics: &Topics,
    ) -> Member {
        if !sub_changed && m.reconciled_to(self.assignment_epoch) {
            return m.clone();
        }
        let subscribed = self.subscribed(m, topics);
        match m.state {
            MemberState::Stable if m.epoch != self.assignment_epoch => self.next_assignment(id, m, owned, &subscribed),
            MemberState::Stable if sub_changed => update_current(m, owned, &subscribed),
            MemberState::Stable => m.clone(),
            MemberState::UnrevokedPartitions if owns_any(owned, &m.revoking) => {
                if sub_changed {
                    update_current(m, owned, &subscribed)
                } else {
                    m.clone()
                }
            }
            _ => self.next_assignment(id, m, owned, &subscribed),
        }
    }

    /// CurrentAssignmentBuilder.computeNextAssignment.
    fn next_assignment(&self, id: &str, m: &Member, owned: Option<&Assignment>, subscribed: &BTreeSet<Uuid>) -> Member {
        let target_epoch = self.assignment_epoch;
        let (mut assigned, mut revoking, mut pending) = (Parts::new(), Parts::new(), Assignment::new());
        let mut unreleased = false;
        let empty = BTreeSet::new();
        let all: BTreeSet<&Uuid> = m.target.keys().chain(m.assigned.keys()).collect();
        for t in all {
            let target = if subscribed.contains(t) { m.target.get(t).unwrap_or(&empty) } else { &empty };
            let current = m.assigned.get(t);
            let (keep, give_up): (BTreeMap<i32, i32>, BTreeMap<i32, i32>) =
                current.into_iter().flatten().partition(|(p, _)| target.contains(p));
            for &p in target.iter().filter(|p| !keep.contains_key(p)) {
                // Still owned by another member: wait for it to be released.
                if self.owners.get(&(*t, p)).is_some_and(|(o, _)| o != id) {
                    unreleased = true;
                } else {
                    pending.entry(*t).or_default().insert(p);
                }
            }
            if !keep.is_empty() {
                assigned.insert(*t, keep);
            }
            if !give_up.is_empty() {
                revoking.insert(*t, give_up);
            }
        }
        let mut next = m.clone();
        if !revoking.is_empty() && owns_any(owned, &revoking) {
            // Revoke first, at the current epoch.
            next.state = MemberState::UnrevokedPartitions;
            next.set_epoch(m.epoch);
            next.assigned = assigned;
            next.revoking = revoking;
            return next;
        }
        for (t, ps) in pending {
            let e = assigned.entry(t).or_default();
            for p in ps {
                e.insert(p, target_epoch);
            }
        }
        next.state = if unreleased { MemberState::UnreleasedPartitions } else { MemberState::Stable };
        next.set_epoch(target_epoch);
        next.assigned = assigned;
        next.revoking = Parts::new();
        next
    }

    /// Step (3) for the member: reconcile it and keep its revocation deadline.
    fn reconcile_member(
        &mut self,
        id: &str,
        owned: Option<&Assignment>,
        sub_changed: bool,
        topics: &Topics,
        now: Instant,
    ) {
        let m = &self.members[id];
        let next = self.reconcile(id, m, owned, sub_changed, topics);
        if next == *m {
            return;
        }
        let t = self.timers.entry(id.to_string()).or_default();
        // Classic members are bounded by their join/sync deadlines instead.
        t.rebalance = (next.state == MemberState::UnrevokedPartitions && next.classic.is_none())
            .then(|| (now + ms(next.rebalance_timeout_ms), next.epoch));
        self.put(id, next);
    }

    // --- ConsumerGroupHeartbeat ---------------------------------------------

    /// throwIfConsumerGroupMemberEpochIsInvalid.
    fn check_epoch(m: &Member, epoch: i32, owned: Option<&Assignment>) -> Result<(), Error> {
        if epoch == 0 || epoch == m.epoch {
            return Ok(());
        }
        // The previous epoch with a subset of the assignment: the response that bumped it was lost.
        let subset = owned.is_some_and(|o| {
            o.iter().all(|(t, ps)| m.assigned.get(t).is_some_and(|a| ps.iter().all(|p| a.contains_key(p))))
        });
        if epoch < m.epoch && epoch == m.prev_epoch && subset {
            return Ok(());
        }
        err(FENCED_MEMBER_EPOCH, format!("member epoch {epoch} is fenced, the coordinator has {}", m.epoch))
    }

    /// getOrMaybeSubscribeStaticConsumerGroupMember: the member and, when it replaces a previous
    /// member with the same instance id, that member's id.
    fn static_member_for(
        &self,
        id: &str,
        instance: &str,
        epoch: i32,
        owned: Option<&Assignment>,
        joining: bool,
        classic: bool,
    ) -> Result<(Member, Option<String>), Error> {
        if !joining {
            let Some(sid) = self.static_member(instance) else {
                return err(UNKNOWN_MEMBER_ID, format!("instance id {instance} is unknown"));
            };
            if sid != id {
                return err(FENCED_INSTANCE_ID, format!("instance id {instance} belongs to member {sid}"));
            }
            let m = &self.members[sid];
            if !classic {
                Self::check_epoch(m, epoch, owned)?;
            }
            return Ok((m.clone(), None));
        }
        if let Some(m) = self.members.get(id) {
            if m.instance_id.as_deref() != Some(instance) {
                return err(INVALID_REQUEST, format!("member id {id} is used by another member"));
            }
            if m.epoch == STATIC_LEAVE_EPOCH {
                return Ok((Member { epoch: 0, prev_epoch: 0, ..m.clone() }, None));
            }
            return Ok((m.clone(), None));
        }
        let Some(prev) = self.static_member(instance) else { return Ok((Member::default(), None)) };
        let p = &self.members[prev];
        if !classic && p.classic.is_none() && p.epoch != STATIC_LEAVE_EPOCH {
            return err(UNRELEASED_INSTANCE_ID, format!("instance id {instance} is still used by member {prev}"));
        }
        Ok((Member { epoch: 0, prev_epoch: 0, ..p.clone() }, Some(prev.clone())))
    }

    /// GroupMetadataManager.consumerGroupHeartbeat (the regular, non-leaving heartbeat).
    /// `r.member_id` is never empty here (v0 clients get one generated by the caller).
    pub(super) fn heartbeat(
        &mut self,
        r: Heartbeat,
        topics: &Topics,
        describable: &dyn Fn(&str) -> bool,
        cfg: &Config,
        now: Instant,
    ) -> Result<HeartbeatOk, Error> {
        let joining = r.epoch == 0;
        // A full request (joining, or after an error) gets the whole assignment back.
        let full = r.rebalance_timeout_ms != -1 && (r.topics.is_some() || r.regex.is_some()) && r.owned.is_some();
        let owned = r.owned.as_ref();
        // Validate everything before changing anything.
        let (old, replaced) = match r.instance_id.as_deref() {
            None => match self.members.get(&r.member_id) {
                Some(m) => {
                    Self::check_epoch(m, r.epoch, owned)?;
                    (m.clone(), None)
                }
                None if joining => (Member::default(), None),
                None => return err(UNKNOWN_MEMBER_ID, format!("member {} is not in the group", r.member_id)),
            },
            Some(i) => self.static_member_for(&r.member_id, i, r.epoch, owned, joining, false)?,
        };
        if let Some(re) = r.regex.as_deref().filter(|re| !re.is_empty() && *re != old.regex) {
            compile(re).or_else(|e| err(INVALID_REGULAR_EXPRESSION, format!("invalid regex {re:?}: {e}")))?;
        }
        let mut m = old.clone();
        if r.instance_id.is_some() {
            m.instance_id = r.instance_id;
        }
        if r.rack_id.is_some() {
            m.rack_id = r.rack_id;
        }
        if r.rebalance_timeout_ms != -1 {
            m.rebalance_timeout_ms = r.rebalance_timeout_ms;
        }
        if r.assignor.is_some() {
            m.assignor = r.assignor;
        }
        if let Some(mut t) = r.topics {
            t.sort();
            t.dedup();
            m.topics = t;
        }
        if let Some(re) = r.regex {
            m.regex = re;
        }
        m.client_id = r.client_id;
        m.client_host = r.client_host;
        m.classic = None;
        let names_changed = m.topics != old.topics;
        let regex_changed = m.regex != old.regex;
        let assignor_before = self.assignor(cfg);

        if let Some(prev) = &replaced {
            // The new member carries the previous one's assignment and target (replaceMember).
            tracing::info!("static member {} replaces {prev}", r.member_id);
            self.remove(prev);
        }
        let id = r.member_id;
        if !self.members.contains_key(&id) {
            tracing::info!("member {id} joins the consumer group");
        }
        self.put(&id, m);
        let regexes_changed = self.refresh_regexes(topics, describable, now);
        let bump = names_changed || regex_changed || self.assignor(cfg) != assignor_before || regexes_changed;
        self.update_epoch_and_target(bump, topics, cfg);
        self.reconcile_member(&id, owned, names_changed || regex_changed, topics, now);
        let t = self.timers.entry(id.clone()).or_default();
        t.session = Some(now + ms(cfg.session_ms));

        let m = &self.members[&id];
        let changed = keys(&m.assigned) != keys(&old.assigned) || replaced.is_some();
        let assignment = (joining || full || changed).then(|| keys(&m.assigned));
        Ok(HeartbeatOk { member_id: id, epoch: m.epoch, assignment })
    }

    /// consumerGroupLeave: epoch -1 leaves for good; -2 is a static member leaving for now (its
    /// partitions stay reserved until it rejoins or its session expires).
    pub(super) fn leave(&mut self, member_id: &str, instance: Option<&str>, epoch: i32) -> Result<HeartbeatOk, Error> {
        let id = match instance {
            None if self.members.contains_key(member_id) => member_id.to_string(),
            None => return err(UNKNOWN_MEMBER_ID, format!("member {member_id} is not in the group")),
            Some(i) => match self.static_member(i) {
                None => return err(UNKNOWN_MEMBER_ID, format!("instance id {i} is unknown")),
                Some(sid) if sid != member_id => {
                    return err(FENCED_INSTANCE_ID, format!("instance id {i} belongs to member {sid}"));
                }
                Some(sid) => sid.clone(),
            },
        };
        if instance.is_some() && epoch == STATIC_LEAVE_EPOCH {
            tracing::info!("static member {id} leaves the consumer group for now");
            let mut m = self.members[&id].clone();
            m.epoch = STATIC_LEAVE_EPOCH;
            m.revoking = Parts::new();
            for ps in m.assigned.values_mut() {
                ps.values_mut().for_each(|e| *e = 0);
            }
            self.put(&id, m);
        } else {
            self.fence(std::slice::from_ref(&id));
        }
        Ok(HeartbeatOk { member_id: id, epoch, assignment: None })
    }

    /// Fires due session, revocation and classic join/sync deadlines; returns whether any did.
    pub(super) fn tick(&mut self, now: Instant) -> bool {
        let due = |d: Option<Instant>| d.is_some_and(|d| d <= now);
        let expired: Vec<String> = self
            .timers
            .iter()
            .filter(|(id, t)| {
                let revoking = t.rebalance.is_some_and(|(d, e)| {
                    d <= now
                        && self
                            .members
                            .get(*id)
                            .is_some_and(|m| m.epoch == e && m.state == MemberState::UnrevokedPartitions)
                });
                due(t.session) || revoking || due(t.join) || due(t.sync)
            })
            .map(|(id, _)| id.clone())
            .collect();
        self.fence(&expired);
        !expired.is_empty()
    }

    // --- offsets ------------------------------------------------------------

    /// ConsumerGroup.validateOffsetCommit; `partition_ok` then checks each partition
    /// (createAssignmentEpochValidator) when the member committed with an older epoch.
    pub(super) fn validate_commit(&self, member_id: &str, epoch: i32, version: i16) -> Result<Option<&Member>, i16> {
        if epoch < 0 && self.members.is_empty() {
            return Ok(None);
        }
        let m = self.members.get(member_id).ok_or(UNKNOWN_MEMBER_ID)?;
        if m.classic.is_none() && version < 9 {
            return Err(UNSUPPORTED_VERSION);
        }
        if epoch > m.epoch {
            return Err(if m.classic.is_some() { ILLEGAL_GENERATION } else { STALE_MEMBER_EPOCH });
        }
        Ok((epoch < m.epoch).then_some(m))
    }

    /// The per-partition check of a commit with an epoch older than the member's: the partition
    /// must be the member's (assigned or being revoked) since at most that epoch.
    pub(super) fn partition_ok(m: &Member, epoch: i32, topic: Option<Uuid>, p: i32) -> Result<(), i16> {
        let at = topic.and_then(|t| m.assigned.get(&t).or(m.revoking.get(&t)).and_then(|ps| ps.get(&p)));
        match at {
            Some(&e) if epoch >= e => Ok(()),
            _ if m.classic.is_some() => Err(ILLEGAL_GENERATION),
            _ => Err(STALE_MEMBER_EPOCH),
        }
    }

    /// ConsumerGroup.validateOffsetFetch.
    pub(super) fn validate_fetch(&self, member_id: Option<&str>, epoch: i32) -> Result<(), i16> {
        let Some(id) = member_id.filter(|_| epoch >= 0) else { return Ok(()) };
        let m = self.members.get(id).ok_or(UNKNOWN_MEMBER_ID)?;
        match (m.epoch == epoch, m.classic.is_some()) {
            (true, _) => Ok(()),
            (false, true) => Err(ILLEGAL_GENERATION),
            (false, false) => Err(STALE_MEMBER_EPOCH),
        }
    }

    // --- ConsumerGroupDescribe -------------------------------------------------

    pub(super) fn describe(&self, id: GroupId, topics: &Topics, cfg: &Config, version: i16) -> cgd::DescribedGroup {
        let parts = |a: &Assignment| {
            let tps = a
                .iter()
                .filter_map(|(t, ps)| {
                    let name = topics.name(t)?;
                    Some(
                        cgd::TopicPartitions::default()
                            .with_topic_id(*t)
                            .with_topic_name(TopicName(s(name)))
                            .with_partitions(ps.iter().copied().collect()),
                    )
                })
                .collect();
            cgd::Assignment::default().with_topic_partitions(tps)
        };
        let members = self
            .members
            .iter()
            .map(|(mid, m)| {
                let d = cgd::Member::default()
                    .with_member_id(s(mid))
                    .with_instance_id(m.instance_id.as_deref().map(s))
                    .with_rack_id(m.rack_id.as_deref().map(s))
                    .with_member_epoch(m.epoch)
                    .with_client_id(s(&m.client_id))
                    .with_client_host(s(&m.client_host))
                    .with_subscribed_topic_names(m.topics.iter().map(|t| TopicName(s(t))).collect())
                    .with_subscribed_topic_regex(Some(&m.regex).filter(|r| !r.is_empty()).map(|r| s(r)))
                    .with_assignment(parts(&keys(&m.assigned)))
                    .with_target_assignment(parts(&m.target));
                if version >= 1 { d.with_member_type(if m.classic.is_some() { 0 } else { 1 }) } else { d }
            })
            .collect();
        cgd::DescribedGroup::default()
            .with_group_id(id)
            .with_group_state(s(self.state()))
            .with_group_epoch(self.epoch)
            .with_assignment_epoch(self.assignment_epoch)
            .with_assignor_name(s(&self.assignor(cfg)))
            .with_members(members)
    }

    // --- classic members (online upgrade) --------------------------------------

    /// ConsumerGroup.fromClassicGroup: the classic group's members, their last assignment and
    /// generation become the consumer group's. Fails (GROUP_ID_NOT_FOUND, as Kafka) when the group
    /// does not use the consumer embedded protocol or an assignment can't be carried over.
    pub(super) fn from_classic(g: &Group, topics: &Topics, cfg: &Config, now: Instant) -> Result<ConsumerGroup, Error> {
        let not_found = |why: &str| err(GROUP_ID_NOT_FOUND, format!("cannot upgrade the classic group: {why}"));
        if g.protocol_type.as_deref() != Some(CONSUMER_PROTOCOL) {
            return not_found("it does not use the consumer protocol");
        }
        let mut cg = ConsumerGroup { epoch: g.generation, assignment_epoch: g.generation, ..ConsumerGroup::default() };
        for (id, cm) in &g.members {
            let Some(sub) = cm.protocols.first().and_then(|(_, meta)| decode_subscription(meta)) else {
                return not_found("a member's subscription is malformed");
            };
            let assignment = match decode_assignment(&cm.assignment) {
                Some(a) if a.user_data.as_ref().is_some_and(|u| !u.is_empty()) => {
                    return not_found("userData from a custom assignor would be lost");
                }
                Some(a) => a.assigned_partitions.into_iter().map(|tp| (tp.topic.to_string(), tp.partitions)).collect(),
                None if cm.assignment.is_empty() => vec![],
                None => return not_found("a member's assignment is malformed"),
            };
            let mut target = Assignment::new();
            for (name, ps) in assignment {
                let Some(t) = topics.id(&name) else { continue };
                for p in ps.into_iter().filter(|p| !cg.owners.contains_key(&(t, *p))) {
                    target.entry(t).or_default().insert(p);
                }
            }
            let assigned = target.iter().map(|(t, ps)| (*t, ps.iter().map(|p| (*p, g.generation)).collect())).collect();
            let m = Member {
                instance_id: cm.instance_id.clone(),
                rack_id: sub.rack_id.map(|r| r.to_string()),
                rebalance_timeout_ms: cm.rebalance.as_millis() as i32,
                topics: sorted(sub.topics.iter().map(|t| t.to_string())),
                epoch: g.generation,
                prev_epoch: g.generation,
                assigned,
                target,
                classic: Some(Classic {
                    session_ms: cm.session.as_millis() as i32,
                    protocols: cm.protocols.iter().map(|(n, b)| (n.clone(), b.to_vec())).collect(),
                }),
                client_id: cm.client_id.clone(),
                client_host: cm.client_host.clone(),
                ..Member::default()
            };
            cg.timers.insert(id.clone(), Timers { session: Some(now + m.session(cfg)), ..Timers::default() });
            cg.put(id, m);
        }
        cg.metadata_hash = cg.metadata_hash(topics);
        Ok(cg)
    }

    /// classicGroupJoinToConsumerGroup: answered at once with the member's server-side assignment
    /// to collect in SyncGroup (no leader, no member list).
    pub(super) fn join_classic(
        &mut self,
        j: &Join,
        version: i16,
        topics: &Topics,
        cfg: &Config,
        now: Instant,
    ) -> Result<JoinGroupResponse, Error> {
        let unknown = j.member_id.is_empty();
        let id = if unknown { Uuid::new_v4().to_string() } else { j.member_id.clone() };
        let supported = j.protocol_type == CONSUMER_PROTOCOL
            && !j.protocols.is_empty()
            && j.protocols.iter().any(|(n, _)| {
                self.members
                    .values()
                    .filter_map(|m| m.classic.as_ref())
                    .all(|c| c.protocols.iter().any(|(p, _)| p == n))
            });
        if !supported {
            return err(INCONSISTENT_GROUP_PROTOCOL, format!("member {id}'s protocols are not supported"));
        }
        if unknown && version >= 4 && j.instance_id.is_none() {
            return Ok(join_err(MEMBER_ID_REQUIRED, &id));
        }
        let (old, replaced) = match j.instance_id.as_deref() {
            None => (self.members.get(&id).cloned().unwrap_or_default(), None),
            Some(i) => self.static_member_for(&id, i, -1, None, unknown, true)?,
        };
        let Some(sub) = decode_subscription(&j.protocols[0].1) else {
            return err(INCONSISTENT_GROUP_PROTOCOL, "malformed consumer protocol subscription");
        };
        let mut m = old.clone();
        if j.instance_id.is_some() {
            m.instance_id = j.instance_id.clone();
        }
        if let Some(rack) = &sub.rack_id {
            m.rack_id = Some(rack.to_string());
        }
        m.rebalance_timeout_ms = j.rebalance.as_millis() as i32;
        (m.client_id, m.client_host) = (j.client_id.clone(), j.client_host.clone());
        m.topics = sorted(sub.topics.iter().map(|t| t.to_string()));
        m.regex = String::new();
        m.classic = Some(Classic {
            session_ms: j.session.as_millis() as i32,
            protocols: j.protocols.iter().map(|(n, b)| (n.clone(), b.to_vec())).collect(),
        });
        let changed = m.topics != old.topics || m.regex != old.regex;
        if let Some(prev) = &replaced {
            self.remove(prev);
        }
        self.put(&id, m);
        self.update_epoch_and_target(changed, topics, cfg);
        let owned: Assignment = sub
            .owned_partitions
            .iter()
            .filter_map(|tp| Some((topics.id(&tp.topic)?, tp.partitions.iter().copied().collect())))
            .collect();
        self.reconcile_member(&id, Some(&owned), changed, topics, now);
        let m = &self.members[&id];
        let t = self.timers.entry(id.clone()).or_default();
        t.join = None;
        t.session = Some(now + m.session(cfg));
        t.sync = Some(now + ms(m.rebalance_timeout_ms));
        Ok(JoinGroupResponse::default()
            .with_member_id(s(&id))
            .with_generation_id(m.epoch)
            .with_protocol_type(Some(s(CONSUMER_PROTOCOL)))
            .with_protocol_name(Some(s(&j.protocols[0].0)))
            .with_leader(s("")))
    }

    /// validateConsumerGroupMember + throwIfMemberDoesNotUseClassicProtocol.
    fn classic_member(&self, id: &str, instance: Option<&str>) -> Result<&Member, i16> {
        let m = match instance {
            None => self.members.get(id).ok_or(UNKNOWN_MEMBER_ID)?,
            Some(i) => {
                let sid = self.static_member(i).ok_or(UNKNOWN_MEMBER_ID)?;
                if sid != id {
                    return Err(FENCED_INSTANCE_ID);
                }
                &self.members[sid]
            }
        };
        if m.classic.is_none() { Err(UNKNOWN_MEMBER_ID) } else { Ok(m) }
    }

    /// A classic member must rejoin: a newer assignment epoch, or it has to revoke, or what it
    /// waited for was released.
    fn classic_must_rejoin(&self, id: &str, m: &Member) -> bool {
        let waiting = || {
            m.target.iter().any(|(t, ps)| {
                ps.iter().any(|p| {
                    !m.assigned.get(t).is_some_and(|a| a.contains_key(p))
                        && self.owners.get(&(*t, *p)).is_some_and(|(o, _)| o != id)
                })
            })
        };
        m.epoch < self.assignment_epoch
            || m.state == MemberState::UnrevokedPartitions
            || (m.state == MemberState::UnreleasedPartitions && !waiting())
    }

    /// classicGroupSyncToConsumerGroup: the member's assigned partitions, in the consumer
    /// protocol version it joined with.
    pub(super) fn sync_classic(
        &mut self,
        r: &SyncGroupRequest,
        topics: &Topics,
        cfg: &Config,
        now: Instant,
    ) -> Result<SyncGroupResponse, i16> {
        let id = r.member_id.as_str();
        let m = self.classic_member(id, r.group_instance_id.as_deref())?;
        if r.generation_id != m.epoch {
            return Err(ILLEGAL_GENERATION);
        }
        let protocol = &m.classic.as_ref().expect("classic member").protocols[0];
        if r.protocol_type.as_ref().is_some_and(|t| t.as_str() != CONSUMER_PROTOCOL)
            || r.protocol_name.as_ref().is_some_and(|n| n.as_str() != protocol.0)
        {
            return Err(INCONSISTENT_GROUP_PROTOCOL);
        }
        let (sid, session, rebalance) = (id.to_string(), m.session(cfg), ms(m.rebalance_timeout_ms));
        if self.assignment_epoch > m.epoch && m.state != MemberState::UnrevokedPartitions {
            self.timers.entry(sid).or_default().join.get_or_insert(now + rebalance);
            return Err(REBALANCE_IN_PROGRESS);
        }
        let version = protocol.1.get(..2).map_or(0, |v| i16::from_be_bytes([v[0], v[1]]));
        let assignment = encode_assignment(&keys(&m.assigned), topics, version);
        let resp = SyncGroupResponse::default()
            .with_protocol_type(r.protocol_type.clone())
            .with_protocol_name(r.protocol_name.clone())
            .with_assignment(assignment);
        let t = self.timers.entry(sid).or_default();
        t.sync = None;
        t.session = Some(now + session);
        Ok(resp)
    }

    /// classicGroupHeartbeatToConsumerGroup.
    pub(super) fn heartbeat_classic(
        &mut self,
        r: &HeartbeatRequest,
        topics: &Topics,
        cfg: &Config,
        now: Instant,
    ) -> i16 {
        let id = r.member_id.as_str();
        let m = match self.classic_member(id, r.group_instance_id.as_deref()) {
            Ok(m) if m.epoch != r.generation_id => return ILLEGAL_GENERATION,
            Ok(m) => m,
            Err(code) => return code,
        };
        let session = m.session(cfg);
        self.timers.entry(id.to_string()).or_default().session = Some(now + session);
        self.update_epoch_and_target(false, topics, cfg);
        let m = &self.members[id];
        if !self.classic_must_rejoin(id, m) {
            return 0;
        }
        let rebalance = ms(m.rebalance_timeout_ms);
        self.timers.entry(id.to_string()).or_default().join.get_or_insert(now + rebalance);
        REBALANCE_IN_PROGRESS
    }

    /// classicGroupLeaveToConsumerGroup.
    pub(super) fn leave_classic(&mut self, members: Vec<MemberIdentity>) -> Vec<MemberResponse> {
        let mut gone = vec![];
        let out = members
            .into_iter()
            .map(|mi| {
                let found = match mi.group_instance_id.as_deref() {
                    None => self
                        .members
                        .contains_key(mi.member_id.as_str())
                        .then(|| mi.member_id.to_string())
                        .ok_or(UNKNOWN_MEMBER_ID),
                    Some(i) => match self.static_member(i) {
                        None => Err(UNKNOWN_MEMBER_ID),
                        Some(sid) if !mi.member_id.is_empty() && sid != mi.member_id.as_str() => {
                            Err(FENCED_INSTANCE_ID)
                        }
                        Some(sid) => Ok(sid.clone()),
                    },
                };
                let code = found.map(|id| gone.push(id)).err().unwrap_or(0);
                MemberResponse::default()
                    .with_member_id(mi.member_id)
                    .with_group_instance_id(mi.group_instance_id)
                    .with_error_code(code)
            })
            .collect();
        self.fence(&gone);
        out
    }

    /// For ListGroups/DescribeGroups/delete: whether the group can be dropped for a classic
    /// group (downgrade from an empty consumer group).
    pub(super) fn can_downgrade(&self, cfg: &Config) -> bool {
        self.members.is_empty() && cfg.downgrade()
    }
}

/// CurrentAssignmentBuilder.updateCurrentAssignment: the subscription changed; drop the topics
/// no longer subscribed, revoking them if the member still owns them.
fn update_current(m: &Member, owned: Option<&Assignment>, subscribed: &BTreeSet<Uuid>) -> Member {
    let (mut assigned, mut revoking) = (m.assigned.clone(), m.revoking.clone());
    if subscribed.is_empty() && m.revoking.is_empty() {
        revoking = std::mem::take(&mut assigned);
    } else {
        for t in m.assigned.keys().filter(|t| !subscribed.contains(t)) {
            let ps = assigned.remove(t).expect("key of the same map");
            revoking.entry(*t).or_default().extend(ps);
        }
    }
    if assigned == m.assigned {
        return m.clone();
    }
    let mut next = m.clone();
    next.set_epoch(m.epoch);
    next.assigned = assigned;
    if !revoking.is_empty() && owns_any(owned, &revoking) {
        next.state = MemberState::UnrevokedPartitions;
        next.revoking = revoking;
    }
    next
}

fn sorted(it: impl Iterator<Item = String>) -> Vec<String> {
    let mut v: Vec<String> = it.collect();
    v.sort();
    v.dedup();
    v
}

/// ConsumerProtocol.deserializeConsumerProtocolSubscription: `version i16 | subscription`.
pub(super) fn decode_subscription(meta: &[u8]) -> Option<ConsumerProtocolSubscription> {
    let mut b = Bytes::copy_from_slice(meta);
    let version = i16::from_be_bytes(meta.get(..2)?.try_into().ok()?);
    let _ = b.split_to(2);
    ConsumerProtocolSubscription::decode(&mut b, version.clamp(0, 3)).ok()
}

fn decode_assignment(bytes: &[u8]) -> Option<ConsumerProtocolAssignment> {
    let version = i16::from_be_bytes(bytes.get(..2)?.try_into().ok()?);
    let mut b = Bytes::copy_from_slice(&bytes[2..]);
    ConsumerProtocolAssignment::decode(&mut b, version.clamp(0, 3)).ok()
}

/// ConsumerProtocol.serializeAssignment, by topic name.
fn encode_assignment(a: &Assignment, topics: &Topics, version: i16) -> Bytes {
    let version = version.clamp(0, 3);
    let parts = a
        .iter()
        .filter_map(|(t, ps)| {
            Some(
                AssignedTopic::default()
                    .with_topic(TopicName(s(topics.name(t)?)))
                    .with_partitions(ps.iter().copied().collect()),
            )
        })
        .collect();
    let mut out = BytesMut::new();
    out.extend_from_slice(&version.to_be_bytes());
    ConsumerProtocolAssignment::default()
        .with_assigned_partitions(parts)
        .encode(&mut out, version)
        .expect("assignment encodes");
    out.freeze()
}

#[cfg(test)]
#[path = "consumer_tests.rs"]
mod tests;
