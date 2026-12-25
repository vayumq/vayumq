// SPDX-License-Identifier: AGPL-3.0-only
// Copyright (c) 2026 Cubiconix Technologies Private Limited

//! Streams groups (KIP-1071, `group.protocol=streams`): Kafka's `StreamsGroup`,
//! `StreamsGroupMember`, `CurrentAssignmentBuilder`, `TargetAssignmentBuilder`, the `topics/`
//! package (internal topic validation) and the `streamsGroup*` methods of `GroupMetadataManager`
//! (group-coordinator/src/main/java/org/apache/kafka/coordinator/group/streams/). Pure in-memory
//! logic, no I/O: `group.rs` decodes requests, takes the groups lock and calls in.
//!
//! The first member to join sends the application's topology (subtopologies with their source,
//! repartition and changelog topics); it is the group's until the group is deleted. A heartbeat
//! (1) creates or updates the member; (2) configures the topology against the cluster's topics
//! (`configure`, Kafka's InternalTopicManager.configureTopics): missing source topics, wrongly
//! partitioned topics and missing internal topics are reported as statuses and the internal
//! topics to create are handed back; (3) bumps the group epoch on a change of members, topology
//! readiness or topic metadata; (4) recomputes every member's target assignment with the sticky
//! task assignor (`task_assignor.rs`) when the group epoch is past the assignment epoch, after
//! the initial rebalance delay of a new group; (5) moves the member one step towards its target
//! (`reconcile`): tasks to give up are revoked first (UNREVOKED_TASKS), tasks another member still
//! holds wait (UNRELEASED_TASKS).
//!
//! Invariants: `assignment_epoch <= epoch`; a member's epoch never exceeds the assignment epoch; an
//! active task is assigned or pending revocation at one member at most (only granted once no
//! process holds it, `Owners`).
//!
//! The whole group is one JSON snapshot record (`{"streams": ...}` in `offsets.rs` record type 6,
//! the consumer group record: 0.7 brokers skip it as an unreadable consumer group instead of
//! stopping replay); Kafka writes per-member delta records instead. Warm-up tasks are carried
//! through reconciliation but never assigned: Kafka assigns them only through an assignment
//! refiner, which is a no-op by default (NoOpAssignmentRefiner).

use std::collections::{BTreeSet, HashMap};

use kafka_protocol::messages::streams_group_describe_response as sgd;
use kafka_protocol::messages::streams_group_heartbeat_request as sgh;
use serde::{Deserialize, Serialize};

use super::consumer::Topics;
use super::task_assignor::{self, TaskId};
use super::*;

/// Partitions per subtopology id.
pub(super) type Tasks = BTreeMap<String, BTreeSet<i32>>;
/// Active tasks with the assignment epoch each was given at.
pub(super) type EpochTasks = BTreeMap<String, BTreeMap<i32, i32>>;

pub(super) const LEAVE_EPOCH: i32 = -1;
pub(super) const STATIC_LEAVE_EPOCH: i32 = -2;
pub(super) const STREAMS_INVALID_TOPOLOGY: i16 = 130;
pub(super) const STREAMS_INVALID_TOPOLOGY_EPOCH: i16 = 131;
const UNSUPPORTED_VERSION: i16 = 35;
const FENCED_MEMBER_EPOCH: i16 = 110;
const UNRELEASED_INSTANCE_ID: i16 = 111;
const STALE_MEMBER_EPOCH: i16 = 113;

// StreamsGroupHeartbeatResponse.Status codes.
pub(super) const STALE_TOPOLOGY: i8 = 0;
pub(super) const MISSING_SOURCE_TOPICS: i8 = 1;
pub(super) const INCORRECTLY_PARTITIONED_TOPICS: i8 = 2;
pub(super) const MISSING_INTERNAL_TOPICS: i8 = 3;
pub(super) const SHUTDOWN_APPLICATION: i8 = 4;
pub(super) const ASSIGNMENT_DELAYED: i8 = 5;

/// Broker settings of streams groups (GroupCoordinatorConfig `group.streams.*`).
#[derive(Clone, Debug)]
pub struct Config {
    /// `group.streams.session.timeout.ms`
    pub session_ms: i32,
    /// `group.streams.heartbeat.interval.ms`
    pub heartbeat_ms: i32,
    /// `group.streams.num.standby.replicas`
    pub num_standby: i32,
    /// `group.streams.initial.rebalance.delay.ms`
    pub initial_delay_ms: i32,
}

/// `group.streams.max.standby.replicas` (Kafka's default; not a setting here).
pub const MAX_STANDBY: i32 = 2;
/// `group.streams.task.offset.interval.ms`
pub(super) const TASK_OFFSET_INTERVAL_MS: i32 = 60_000;
/// `group.streams.acceptable.recovery.lag` (response v1+ only).
pub(super) const ACCEPTABLE_RECOVERY_LAG: i64 = 10_000;

impl Default for Config {
    fn default() -> Config {
        Config { session_ms: 45_000, heartbeat_ms: 5_000, num_standby: 0, initial_delay_ms: 3_000 }
    }
}

impl Config {
    pub fn validate(&self) -> Result<(), String> {
        if self.session_ms <= 0 || self.heartbeat_ms <= 0 || self.initial_delay_ms < 0 {
            return Err("group.streams timeouts must be positive".into());
        }
        if !(0..=MAX_STANDBY).contains(&self.num_standby) {
            return Err(format!("group.streams.num.standby.replicas must be between 0 and {MAX_STANDBY}"));
        }
        Ok(())
    }
}

pub(super) type Error = (i16, String);

fn err<T>(code: i16, msg: impl Into<String>) -> Result<T, Error> {
    Err((code, msg.into()))
}

// --- tasks ------------------------------------------------------------------

/// TasksTuple: tasks by role, without epochs (target assignments, owned tasks).
#[derive(Clone, Debug, PartialEq, Eq, Default, Serialize, Deserialize)]
pub(super) struct TasksTuple {
    pub(super) active: Tasks,
    pub(super) standby: Tasks,
    pub(super) warmup: Tasks,
}

/// TasksTupleWithEpochs: a member's assigned (or revoking) tasks.
#[derive(Clone, Debug, PartialEq, Eq, Default, Serialize, Deserialize)]
pub(super) struct Assigned {
    pub(super) active: EpochTasks,
    pub(super) standby: Tasks,
    pub(super) warmup: Tasks,
}

fn has(tasks: &Tasks, sub: &str, p: i32) -> bool {
    tasks.get(sub).is_some_and(|ps| ps.contains(&p))
}

fn put(tasks: &mut Tasks, sub: &str, p: i32) {
    tasks.entry(sub.to_string()).or_default().insert(p);
}

fn remove(tasks: &mut Tasks, sub: &str, p: i32) {
    if let Some(ps) = tasks.get_mut(sub)
        && ps.remove(&p)
        && ps.is_empty()
    {
        tasks.remove(sub);
    }
}

fn keys(t: &EpochTasks) -> Tasks {
    t.iter().map(|(s, ps)| (s.clone(), ps.keys().copied().collect())).collect()
}

fn with_epoch(t: &Tasks, epoch: i32) -> EpochTasks {
    t.iter().map(|(s, ps)| (s.clone(), ps.iter().map(|p| (*p, epoch)).collect())).collect()
}

impl Assigned {
    pub(super) fn is_empty(&self) -> bool {
        self.active.is_empty() && self.standby.is_empty() && self.warmup.is_empty()
    }
    pub(super) fn tasks(&self) -> TasksTuple {
        TasksTuple { active: keys(&self.active), standby: self.standby.clone(), warmup: self.warmup.clone() }
    }
    /// TasksTupleWithEpochs.merge: `other`'s epochs win for tasks in both.
    fn merge(mut self, other: Assigned) -> Assigned {
        for (s, ps) in other.active {
            self.active.entry(s).or_default().extend(ps);
        }
        for (s, ps) in other.standby {
            self.standby.entry(s).or_default().extend(ps);
        }
        for (s, ps) in other.warmup {
            self.warmup.entry(s).or_default().extend(ps);
        }
        self
    }
}

impl TasksTuple {
    /// TasksTuple.containsAny.
    fn contains_any(&self, other: &Assigned) -> bool {
        let any = |a: &Tasks, b: &Tasks| a.iter().any(|(s, ps)| b.get(s).is_some_and(|o| !o.is_disjoint(ps)));
        any(&self.active, &keys(&other.active))
            || any(&self.standby, &other.standby)
            || any(&self.warmup, &other.warmup)
    }
    /// Every task in `self` is in `assigned` (areOwnedTasksContainedInAssignedTasks*).
    fn within(&self, assigned: &Assigned) -> bool {
        let sub =
            |a: &Tasks, b: &Tasks| a.iter().all(|(s, ps)| ps.is_empty() || b.get(s).is_some_and(|o| ps.is_subset(o)));
        sub(&self.active, &keys(&assigned.active))
            && sub(&self.standby, &assigned.standby)
            && sub(&self.warmup, &assigned.warmup)
    }
}

// --- members ------------------------------------------------------------------

/// MemberState (UNKNOWN only exists for downgrades in Kafka; never written here).
#[derive(Clone, Copy, PartialEq, Eq, Debug, Default, Serialize, Deserialize)]
pub(super) enum MemberState {
    #[default]
    Stable,
    UnrevokedTasks,
    UnreleasedTasks,
}

/// StreamsGroupMember (without its id, the key of `members`).
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub(super) struct Member {
    pub(super) instance_id: Option<String>,
    pub(super) rack_id: Option<String>,
    pub(super) client_id: String,
    pub(super) client_host: String,
    pub(super) rebalance_timeout_ms: i32,
    pub(super) topology_epoch: i32,
    pub(super) process_id: String,
    pub(super) user_endpoint: Option<(String, u16)>,
    pub(super) client_tags: BTreeMap<String, String>,
    pub(super) epoch: i32,
    pub(super) prev_epoch: i32,
    pub(super) state: MemberState,
    pub(super) assigned: Assigned,
    pub(super) revoking: Assigned,
}

impl Default for Member {
    /// StreamsGroupMember.Builder.withDefaults.
    fn default() -> Member {
        Member {
            instance_id: None,
            rack_id: None,
            client_id: String::new(),
            client_host: String::new(),
            rebalance_timeout_ms: -1,
            topology_epoch: -1,
            process_id: String::new(),
            user_endpoint: None,
            client_tags: BTreeMap::new(),
            epoch: 0,
            prev_epoch: 0,
            state: MemberState::Stable,
            assigned: Assigned::default(),
            revoking: Assigned::default(),
        }
    }
}

impl Member {
    /// Builder.updateMemberEpoch.
    fn update_epoch(&mut self, epoch: i32) {
        self.prev_epoch = self.epoch;
        self.epoch = epoch;
    }
    pub(super) fn reconciled_to(&self, epoch: i32) -> bool {
        self.state == MemberState::Stable && self.epoch == epoch
    }
    /// GroupMetadataManager.hasEpochRelevantMemberConfigChanged (static members).
    fn epoch_relevant_change(&self, other: &Member) -> bool {
        self.topology_epoch != other.topology_epoch
            || self.rack_id != other.rack_id
            || self.client_tags != other.client_tags
            || self.process_id != other.process_id
    }
}

/// The processes currently holding each task (StreamsGroup.currentActiveTaskProcessId and
/// friends), as functions so tests can give fixed answers as Kafka's do.
pub(super) struct Owners<'a> {
    pub(super) active: &'a dyn Fn(&str, i32) -> Option<String>,
    pub(super) standby: &'a dyn Fn(&str, i32) -> BTreeSet<String>,
    pub(super) warmup: &'a dyn Fn(&str, i32) -> BTreeSet<String>,
}

/// One set of task -> holders maps, from every member's assigned and revoking tasks.
#[derive(Default)]
struct Holders {
    active: HashMap<TaskId, String>,
    standby: HashMap<TaskId, BTreeSet<String>>,
    warmup: HashMap<TaskId, BTreeSet<String>>,
}

impl Holders {
    fn of(members: &BTreeMap<String, Member>) -> Holders {
        let mut h = Holders::default();
        for m in members.values() {
            for a in [&m.assigned, &m.revoking] {
                for (s, ps) in &a.active {
                    for p in ps.keys() {
                        h.active.insert((s.clone(), *p), m.process_id.clone());
                    }
                }
                for (map, tasks) in [(&mut h.standby, &a.standby), (&mut h.warmup, &a.warmup)] {
                    for (s, ps) in tasks {
                        for p in ps {
                            map.entry((s.clone(), *p)).or_default().insert(m.process_id.clone());
                        }
                    }
                }
            }
        }
        h
    }
}

// --- CurrentAssignmentBuilder ------------------------------------------------

/// CurrentAssignmentBuilder.build: one step of `m` towards `target` (at `target_epoch`).
/// `owned` is None when the heartbeat did not report all three owned task sets.
pub(super) fn reconcile(
    m: &Member,
    target_epoch: i32,
    target: &TasksTuple,
    owners: &Owners,
    owned: Option<&TasksTuple>,
) -> Member {
    match m.state {
        MemberState::Stable if m.epoch != target_epoch => {
            next_assignment(m, m.epoch, target_epoch, target, owners, owned)
        }
        MemberState::Stable => m.clone(),
        // Waits until the member no longer reports the tasks pending revocation, then moves on to
        // the next epoch (CurrentAssignmentBuilder, UNREVOKED_TASKS).
        MemberState::UnrevokedTasks if not_released(owned, &m.revoking) => m.clone(),
        MemberState::UnrevokedTasks => next_assignment(m, m.epoch + 1, target_epoch, target, owners, owned),
        MemberState::UnreleasedTasks => next_assignment(m, m.epoch, target_epoch, target, owners, owned),
    }
}

/// hasNotReleased: without a report the tasks are taken as still held.
fn not_released(owned: Option<&TasksTuple>, revoking: &Assigned) -> bool {
    owned.is_none_or(|o| o.contains_any(revoking))
}

/// computeAssignmentDifference for one role: (kept, to revoke, to assign, any unreleased).
fn diff(current: &Tasks, target: &Tasks, unreleased: impl Fn(&str, i32) -> bool) -> (Tasks, Tasks, Tasks, bool) {
    let (mut kept, mut revoke, mut assign, mut any) = (Tasks::new(), Tasks::new(), Tasks::new(), false);
    let empty = BTreeSet::new();
    let subs: BTreeSet<&String> = current.keys().chain(target.keys()).collect();
    for s in subs {
        let (cur, tgt) = (current.get(s).unwrap_or(&empty), target.get(s).unwrap_or(&empty));
        for p in cur {
            if tgt.contains(p) { put(&mut kept, s, *p) } else { put(&mut revoke, s, *p) }
        }
        for p in tgt.iter().filter(|p| !cur.contains(p)) {
            if unreleased(s, *p) {
                any = true;
            } else {
                put(&mut assign, s, *p);
            }
        }
    }
    (kept, revoke, assign, any)
}

/// computeNextAssignment.
fn next_assignment(
    m: &Member,
    member_epoch: i32,
    target_epoch: i32,
    target: &TasksTuple,
    owners: &Owners,
    owned: Option<&TasksTuple>,
) -> Member {
    let a = &m.assigned;
    let me = m.process_id.as_str();
    let current_active = keys(&a.active);
    // isUnreleased{Active,Standby,Warmup}Task: a task waits while another holder still has it.
    let other_here =
        |holders: &BTreeSet<String>, mine: &Tasks, s: &str, p: i32| holders.contains(me) && !has(mine, s, p);
    let (kept_active, revoke_active, assign_active, unreleased_active) =
        diff(&current_active, &target.active, |s, p| {
            (owners.active)(s, p).is_some()
                || other_here(&(owners.standby)(s, p), &a.standby, s, p)
                || other_here(&(owners.warmup)(s, p), &a.warmup, s, p)
        });
    let (mut standby, mut revoke_standby, mut assign_standby, unreleased_standby) =
        diff(&a.standby, &target.standby, |s, p| {
            ((owners.active)(s, p).as_deref() == Some(me) && !has(&current_active, s, p))
                || (owners.standby)(s, p).contains(me)
                || other_here(&(owners.warmup)(s, p), &a.warmup, s, p)
        });
    let (mut warmup, mut revoke_warmup, mut assign_warmup, unreleased_warmup) =
        diff(&a.warmup, &target.warmup, |s, p| {
            (owners.active)(s, p).as_deref() == Some(me)
                || other_here(&(owners.standby)(s, p), &a.standby, s, p)
                || (owners.warmup)(s, p).contains(me)
        });
    // Role changes that depend on no other member take effect at once, so the client recycles the
    // task instead of closing and re-creating it: an active task demoted to standby (it still
    // goes through revocation as an active task), standby <-> warm-up.
    for (s, ps) in &current_active {
        for p in ps {
            if has(&assign_standby, s, *p) {
                remove(&mut assign_standby, s, *p);
                put(&mut standby, s, *p);
            }
        }
    }
    let convert = |from: &Tasks, revoke: &mut Tasks, assign: &mut Tasks, to: &mut Tasks| {
        for (s, ps) in from {
            for p in ps {
                if has(assign, s, *p) {
                    remove(assign, s, *p);
                    put(to, s, *p);
                    remove(revoke, s, *p);
                }
            }
        }
    };
    convert(&a.standby, &mut revoke_standby, &mut assign_warmup, &mut warmup);
    convert(&a.warmup, &mut revoke_warmup, &mut assign_standby, &mut standby);
    // applyPromotionsToActive: a standby or warm-up promoted to active needs no revocation, and is
    // kept until the active task is granted.
    let promoted = |s: &str, p: i32| has(&target.active, s, p);
    for (from, revoke) in [(&a.standby, &mut revoke_standby), (&a.warmup, &mut revoke_warmup)] {
        for (s, ps) in from {
            for p in ps.iter().filter(|p| promoted(s, **p)) {
                remove(revoke, s, *p);
            }
        }
    }
    let revoke = Assigned {
        active: revoke_active
            .iter()
            .map(|(s, ps)| (s.clone(), ps.iter().map(|p| (*p, a.active[s][p])).collect()))
            .collect(),
        standby: revoke_standby,
        warmup: revoke_warmup,
    };
    let to_revoke = !revoke.is_empty() && not_released(owned, &revoke);
    for (from, to) in [(&a.standby, &mut standby), (&a.warmup, &mut warmup)] {
        for (s, ps) in from {
            for p in ps.iter().filter(|p| promoted(s, **p)) {
                let granted = !to_revoke && has(&assign_active, s, *p);
                if !granted {
                    put(to, s, *p);
                }
            }
        }
    }
    let kept = Assigned {
        active: kept_active
            .iter()
            .map(|(s, ps)| (s.clone(), ps.iter().map(|p| (*p, a.active[s][p])).collect()))
            .collect(),
        standby,
        warmup,
    };
    let pending =
        Assigned { active: with_epoch(&assign_active, target_epoch), standby: assign_standby, warmup: assign_warmup };
    let unreleased = unreleased_active || unreleased_standby || unreleased_warmup;
    // buildNewMember.
    let mut next = m.clone();
    if to_revoke {
        next.state = MemberState::UnrevokedTasks;
        next.update_epoch(member_epoch);
        next.assigned = kept;
        next.revoking = revoke;
    } else {
        next.state = if unreleased { MemberState::UnreleasedTasks } else { MemberState::Stable };
        next.update_epoch(target_epoch);
        next.assigned = if pending.is_empty() { kept } else { kept.merge(pending) };
        next.revoking = Assigned::default();
    }
    next
}

// --- topology -------------------------------------------------------------------

#[derive(Clone, Debug, PartialEq, Eq, Default, Serialize, Deserialize)]
pub(super) struct TopicInfo {
    pub(super) name: String,
    /// 0: not fixed by the topology.
    pub(super) partitions: i32,
    /// 0: the broker default.
    pub(super) replication_factor: i16,
    pub(super) configs: Vec<(String, String)>,
}

#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Default, Serialize, Deserialize)]
pub(super) struct Copartition {
    pub(super) source_topics: Vec<i16>,
    pub(super) source_topic_regex: Vec<i16>,
    pub(super) repartition_source_topics: Vec<i16>,
}

/// StreamsGroupTopologyValue.Subtopology.
#[derive(Clone, Debug, PartialEq, Eq, Default, Serialize, Deserialize)]
pub(super) struct Subtopology {
    pub(super) source_topics: Vec<String>,
    pub(super) source_topic_regex: Vec<String>,
    pub(super) repartition_sink_topics: Vec<String>,
    pub(super) repartition_source_topics: Vec<TopicInfo>,
    pub(super) state_changelog_topics: Vec<TopicInfo>,
    pub(super) copartition_groups: Vec<Copartition>,
}

/// StreamsTopology: the topology the group was initialized with.
#[derive(Clone, Debug, PartialEq, Eq, Default, Serialize, Deserialize)]
pub(super) struct Topology {
    pub(super) epoch: i32,
    pub(super) subtopologies: BTreeMap<String, Subtopology>,
}

fn topic_info(t: &sgh::TopicInfo) -> TopicInfo {
    TopicInfo {
        name: t.name.to_string(),
        partitions: t.partitions,
        replication_factor: t.replication_factor,
        configs: t.topic_configs.iter().map(|kv| (kv.key.to_string(), kv.value.to_string())).collect(),
    }
}

impl Topology {
    /// StreamsTopology.fromHeartbeatRequest (copartition groups normalized, as
    /// normalizeCopartitionGroups). A subtopology id given twice is an invalid topology.
    pub(super) fn from_request(t: &sgh::Topology) -> Result<Topology, Error> {
        let mut subtopologies = BTreeMap::new();
        for s in &t.subtopologies {
            let mut groups: Vec<Copartition> = s
                .copartition_groups
                .iter()
                .map(|g| {
                    let sorted = |v: &[i16]| {
                        let mut v = v.to_vec();
                        v.sort();
                        v
                    };
                    Copartition {
                        source_topics: sorted(&g.source_topics),
                        source_topic_regex: sorted(&g.source_topic_regex),
                        repartition_source_topics: sorted(&g.repartition_source_topics),
                    }
                })
                .collect();
            groups.sort();
            let sub = Subtopology {
                source_topics: s.source_topics.iter().map(|t| t.to_string()).collect(),
                source_topic_regex: s.source_topic_regex.iter().map(|t| t.to_string()).collect(),
                repartition_sink_topics: s.repartition_sink_topics.iter().map(|t| t.to_string()).collect(),
                repartition_source_topics: s.repartition_source_topics.iter().map(topic_info).collect(),
                state_changelog_topics: s.state_changelog_topics.iter().map(topic_info).collect(),
                copartition_groups: groups,
            };
            if subtopologies.insert(s.subtopology_id.to_string(), sub).is_some() {
                return err(STREAMS_INVALID_TOPOLOGY, format!("Duplicate subtopology id {}.", s.subtopology_id));
            }
        }
        Ok(Topology { epoch: t.epoch, subtopologies })
    }

    /// StreamsTopology.requiredTopics: source, repartition source and changelog topics.
    pub(super) fn required_topics(&self) -> BTreeSet<&str> {
        let mut out = BTreeSet::new();
        for s in self.subtopologies.values() {
            out.extend(s.source_topics.iter().map(String::as_str));
            out.extend(s.repartition_source_topics.iter().map(|t| t.name.as_str()));
            out.extend(s.state_changelog_topics.iter().map(|t| t.name.as_str()));
        }
        out
    }

    /// StreamsTopology.sourceTopicMap: the subtopology reading each (repartition) source topic.
    pub(super) fn subtopology_of(&self, topic: &str) -> Option<&str> {
        self.subtopologies.iter().find_map(|(id, s)| {
            let reads = s.source_topics.iter().any(|t| t == topic)
                || s.repartition_source_topics.iter().any(|t| t.name == topic);
            reads.then_some(id.as_str())
        })
    }
}

// --- topic configuration (topics/ package) -------------------------------------

/// ConfiguredInternalTopic.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(super) struct Internal {
    pub(super) partitions: i32,
    /// 0: the broker default.
    pub(super) replication_factor: i16,
    pub(super) configs: BTreeMap<String, String>,
}

/// ConfiguredSubtopology.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(super) struct ConfiguredSub {
    pub(super) tasks: i32,
    pub(super) source_topics: BTreeSet<String>,
    pub(super) repartition_source: BTreeMap<String, Internal>,
    pub(super) repartition_sink: BTreeSet<String>,
    pub(super) changelogs: BTreeMap<String, Internal>,
}

/// ConfiguredTopology. Ready when there is no `status` (TopicConfigurationException).
#[derive(Clone, Debug, PartialEq, Eq)]
pub(super) struct Configured {
    pub(super) epoch: i32,
    pub(super) subtopologies: Option<BTreeMap<String, ConfiguredSub>>,
    /// Internal topics to create (name -> config).
    pub(super) to_create: BTreeMap<String, Internal>,
    pub(super) status: Option<(i8, String)>,
}

impl Configured {
    pub(super) fn ready(&self) -> bool {
        self.status.is_none()
    }
}

/// Why configuring fails: a status for the members (TopicConfigurationException) or an invalid
/// topology (StreamsInvalidTopologyException, the heartbeat fails).
enum Fail {
    Status(i8, String),
    Invalid(String),
}

/// InternalTopicManager.summarizeTopics.
fn summarize<'a>(topics: impl IntoIterator<Item = &'a String>) -> String {
    let all: Vec<&String> = topics.into_iter().collect();
    if all.is_empty() {
        return "<none>".into();
    }
    let shown: Vec<&str> = all.iter().take(3).map(|s| s.as_str()).collect();
    let more = all.len().saturating_sub(3);
    let rest = if more > 0 { format!(" and {more} additional topics") } else { String::new() };
    format!("{}{rest}", shown.join(", "))
}

/// InternalTopicManager.configureTopics: validates the topology against the cluster's topics and
/// decides every internal topic's partition count. Err only for an invalid topology.
pub(super) fn configure(t: &Topology, topics: &Topics) -> Result<Configured, Error> {
    let failed = |status, msg| Configured {
        epoch: t.epoch,
        subtopologies: None,
        to_create: BTreeMap::new(),
        status: Some((status, msg)),
    };
    match configure_inner(t, topics) {
        Ok(c) => Ok(c),
        Err(Fail::Status(s, msg)) => Ok(failed(s, msg)),
        Err(Fail::Invalid(msg)) => err(STREAMS_INVALID_TOPOLOGY, msg),
    }
}

fn configure_inner(t: &Topology, topics: &Topics) -> Result<Configured, Fail> {
    // throwOnMissingSourceTopics.
    let missing: BTreeSet<String> = t
        .subtopologies
        .values()
        .flat_map(|s| &s.source_topics)
        .filter(|n| topics.partitions(n).is_none())
        .cloned()
        .collect();
    if !missing.is_empty() {
        return Err(Fail::Status(MISSING_SOURCE_TOPICS, format!("Source topics {} are missing.", summarize(&missing))));
    }
    let mut decided: BTreeMap<String, i32> = BTreeMap::new();
    let count = |decided: &BTreeMap<String, i32>, n: &str| topics.partitions(n).or_else(|| decided.get(n).copied());
    // RepartitionTopics.setup.
    decided.extend(repartition_counts(t, &|n| count(&BTreeMap::new(), n))?);
    // enforceCopartitioning.
    let (mut fixed, mut flexible) = (BTreeSet::new(), BTreeSet::new());
    for s in t.subtopologies.values() {
        for r in &s.repartition_source_topics {
            if r.partitions != 0 {
                fixed.insert(r.name.clone())
            } else {
                flexible.insert(r.name.clone())
            };
        }
    }
    for s in t.subtopologies.values() {
        for g in &s.copartition_groups {
            let mut names = BTreeSet::new();
            for &i in &g.source_topics {
                let n = s
                    .source_topics
                    .get(i as usize)
                    .ok_or_else(|| Fail::Invalid(format!("Copartition group index {i} is out of range.")))?;
                names.insert(n.clone());
            }
            for &i in &g.repartition_source_topics {
                let n = s
                    .repartition_source_topics
                    .get(i as usize)
                    .ok_or_else(|| Fail::Invalid(format!("Copartition group index {i} is out of range.")))?;
                names.insert(n.name.clone());
            }
            let enforced = enforce_copartitioning(&names, &fixed, &flexible, &|n| count(&decided, n))?;
            decided.extend(enforced);
        }
    }
    // ChangelogTopics.setup: as many partitions as the subtopology's widest source topic.
    for s in t.subtopologies.values() {
        let widest = s
            .source_topics
            .iter()
            .chain(s.repartition_source_topics.iter().map(|r| &r.name))
            .map(|n| {
                count(&decided, n).ok_or_else(|| Fail::Invalid(format!("No partition count for source topic {n}")))
            })
            .collect::<Result<Vec<i32>, Fail>>()?
            .into_iter()
            .max();
        let Some(widest) = widest else {
            return Err(Fail::Invalid(format!("No source topics found for subtopology {}", t.epoch)));
        };
        for c in &s.state_changelog_topics {
            decided.insert(c.name.clone(), widest);
        }
    }
    let internal = |i: &TopicInfo| -> Result<Internal, Fail> {
        let partitions = match i.partitions {
            0 => *decided
                .get(&i.name)
                .ok_or_else(|| Fail::Invalid(format!("Number of partitions must be set for topic {}", i.name)))?,
            n => n,
        };
        Ok(Internal {
            partitions,
            replication_factor: i.replication_factor,
            configs: i.configs.iter().cloned().collect(),
        })
    };
    let mut subs = BTreeMap::new();
    for (id, s) in &t.subtopologies {
        let tasks = s
            .source_topics
            .iter()
            .chain(s.repartition_source_topics.iter().map(|r| &r.name))
            .filter_map(|n| count(&decided, n))
            .max()
            .ok_or_else(|| Fail::Invalid("Subtopology does not contain any source topics".into()))?;
        let mut repartition_source = BTreeMap::new();
        for r in &s.repartition_source_topics {
            repartition_source.insert(r.name.clone(), internal(r)?);
        }
        let mut changelogs = BTreeMap::new();
        for c in &s.state_changelog_topics {
            changelogs.insert(c.name.clone(), internal(c)?);
        }
        let sub = ConfiguredSub {
            tasks,
            source_topics: s.source_topics.iter().cloned().collect(),
            repartition_source,
            repartition_sink: s.repartition_sink_topics.iter().cloned().collect(),
            changelogs,
        };
        subs.insert(id.clone(), sub);
    }
    // missingInternalTopics: internal topics that do not exist yet; one that exists with another
    // partition count is wrongly partitioned.
    let mut to_create: BTreeMap<String, Internal> = BTreeMap::new();
    for s in subs.values() {
        to_create.extend(s.repartition_source.iter().chain(&s.changelogs).map(|(n, i)| (n.clone(), i.clone())));
    }
    for n in t.required_topics() {
        if let Some(have) = topics.partitions(n)
            && let Some(want) = to_create.remove(n)
            && have != want.partitions
        {
            return Err(Fail::Status(
                INCORRECTLY_PARTITIONED_TOPICS,
                format!(
                    "Existing topic {n} has different number of partitions: expected {}, found {have}",
                    want.partitions
                ),
            ));
        }
    }
    let status = (!to_create.is_empty())
        .then(|| (MISSING_INTERNAL_TOPICS, format!("Internal topics are missing: {}", summarize(to_create.keys()))));
    Ok(Configured { epoch: t.epoch, subtopologies: Some(subs), to_create, status })
}

/// RepartitionTopics.setup: a fixed-point iteration, each repartition sink topic gets as many
/// partitions as the widest source of the subtopology writing it.
fn repartition_counts(t: &Topology, count: &dyn Fn(&str) -> Option<i32>) -> Result<BTreeMap<String, i32>, Fail> {
    let mut counts: BTreeMap<String, i32> = BTreeMap::new();
    for s in t.subtopologies.values() {
        for r in s.repartition_source_topics.iter().filter(|r| r.partitions != 0) {
            counts.insert(r.name.clone(), r.partitions);
        }
    }
    loop {
        let (mut needed, mut progress) = (false, false);
        for s in t.subtopologies.values() {
            for sink in &s.repartition_sink_topics {
                if counts.contains_key(sink) {
                    continue;
                }
                let n = s
                    .repartition_source_topics
                    .iter()
                    .filter_map(|r| counts.get(&r.name).copied())
                    .chain(s.source_topics.iter().filter_map(|n| count(n)))
                    .max();
                match n {
                    Some(n) => {
                        counts.insert(sink.clone(), n);
                        progress = true;
                    }
                    None => needed = true,
                }
            }
        }
        if needed && !progress {
            return Err(Fail::Invalid(
                "Failed to compute number of partitions for all repartition topics. There may be loops in the topology that cannot be resolved.".into(),
            ));
        }
        if !needed {
            break;
        }
    }
    if t.subtopologies.values().flat_map(|s| &s.repartition_source_topics).any(|r| !counts.contains_key(&r.name)) {
        return Err(Fail::Invalid(
            "Failed to compute number of partitions for all repartition topics, because a repartition source topic is never used as a sink topic.".into(),
        ));
    }
    Ok(counts)
}

/// CopartitionedTopicsEnforcer.enforce: the partition count of every repartition topic in the
/// copartition group.
fn enforce_copartitioning(
    group: &BTreeSet<String>,
    fixed: &BTreeSet<String>,
    flexible: &BTreeSet<String>,
    count: &dyn Fn(&str) -> Option<i32>,
) -> Result<BTreeMap<String, i32>, Fail> {
    if group.is_empty() {
        return Ok(BTreeMap::new());
    }
    let get =
        |n: &String| count(n).ok_or_else(|| Fail::Invalid(format!("Number of partitions is not set for topic: {n}")));
    let mut repartition = BTreeMap::new();
    let mut others = BTreeMap::new();
    for n in group {
        if fixed.contains(n) || flexible.contains(n) {
            repartition.insert(n.clone(), get(n)?)
        } else {
            others.insert(n.clone(), get(n)?)
        };
    }
    let same = |m: &BTreeMap<String, i32>| -> Result<i32, Fail> {
        let first = *m.values().next().expect("non-empty");
        if m.values().any(|v| *v != first) {
            let list: Vec<String> = m.iter().map(|(k, v)| format!("{k}={v}")).collect();
            return Err(Fail::Status(
                INCORRECTLY_PARTITIONED_TOPICS,
                format!("Following topics do not have the same number of partitions: [{{{}}}]", list.join(", ")),
            ));
        }
        Ok(first)
    };
    let n = if others.is_empty() {
        let fixed_here: BTreeMap<String, i32> =
            repartition.iter().filter(|(k, _)| fixed.contains(*k)).map(|(k, v)| (k.clone(), *v)).collect();
        if !fixed_here.is_empty() {
            same(&fixed_here)?
        } else {
            let max = repartition.values().copied().max().unwrap_or(0);
            if max == 0 {
                return Err(Fail::Invalid(format!(
                    "All topics in the copartition group had undefined partition number: {:?}",
                    repartition.keys().collect::<Vec<_>>()
                )));
            }
            max
        }
    } else {
        same(&others)?
    };
    let mut out = BTreeMap::new();
    for (k, v) in repartition {
        if fixed.contains(&k) && v != n {
            return Err(Fail::Status(
                INCORRECTLY_PARTITIONED_TOPICS,
                format!(
                    "Number of partitions [{v}] of repartition topic [{k}] doesn't match number of partitions [{n}] of the source topic."
                ),
            ));
        }
        out.insert(k, n);
    }
    Ok(out)
}

// --- the group -------------------------------------------------------------------

/// Deadlines of a member (Kafka's timer keys); not stored.
#[derive(Clone, Default)]
struct Timers {
    session: Option<Instant>,
    /// Revocation deadline for the epoch the member is revoking at.
    rebalance: Option<(Instant, i32)>,
}

/// MemberTaskOffsets: what a member last reported; transient (not stored), as in Kafka.
#[derive(Clone, Default)]
pub(super) struct Offsets {
    pub(super) offsets: BTreeMap<TaskId, i64>,
    pub(super) end_offsets: BTreeMap<TaskId, i64>,
}

#[derive(Clone, Serialize, Deserialize)]
pub(super) struct StreamsGroup {
    pub(super) epoch: i32,
    pub(super) assignment_epoch: i32,
    metadata_hash: u64,
    /// The topology epoch last configured without a status (-1: none).
    validated_topology_epoch: i32,
    pub(super) topology: Option<Topology>,
    pub(super) members: BTreeMap<String, Member>,
    pub(super) target: BTreeMap<String, TasksTuple>,
    endpoint_epoch: i32,
    /// The standby replicas the last target assignment used (lastAssignmentConfigs).
    num_standby: i32,
    #[serde(skip)]
    pub(super) configured: Option<Configured>,
    #[serde(skip)]
    timers: HashMap<String, Timers>,
    #[serde(skip)]
    pub(super) offsets: HashMap<String, Offsets>,
    /// The member that asked every client to shut down, until the group empties.
    #[serde(skip)]
    shutdown: Option<String>,
    /// The initial rebalance delay of a new group (StreamsGroup.initialRebalanceTimeoutKey).
    #[serde(skip)]
    initial_delay: Option<Instant>,
    #[serde(skip)]
    pub(super) dirty: bool,
    #[serde(skip)]
    pub(super) queued: bool,
}

#[derive(Serialize)]
struct SnapshotRef<'a> {
    streams: &'a StreamsGroup,
}

#[derive(Deserialize)]
struct Snapshot {
    streams: StreamsGroup,
}

/// A decoded StreamsGroupHeartbeat; None fields didn't change since the last heartbeat.
pub(super) struct Heartbeat {
    pub(super) member_id: String,
    pub(super) epoch: i32,
    pub(super) endpoint_epoch: i32,
    pub(super) instance_id: Option<String>,
    pub(super) rack_id: Option<String>,
    pub(super) rebalance_timeout_ms: i32,
    pub(super) topology: Option<Topology>,
    /// All three owned task sets, or None if any was not sent.
    pub(super) owned: Option<TasksTuple>,
    pub(super) process_id: Option<String>,
    pub(super) user_endpoint: Option<(String, u16)>,
    pub(super) client_tags: Option<BTreeMap<String, String>>,
    pub(super) task_offsets: Option<BTreeMap<TaskId, i64>>,
    pub(super) task_end_offsets: Option<BTreeMap<TaskId, i64>>,
    pub(super) shutdown_application: bool,
    pub(super) client_id: String,
    pub(super) client_host: String,
}

/// One user endpoint and the source partitions of its member's tasks (EndpointToPartitions).
pub(super) struct EndpointPartitions {
    pub(super) endpoint: (String, u16),
    pub(super) active: Vec<(String, Vec<i32>)>,
    pub(super) standby: Vec<(String, Vec<i32>)>,
}

pub(super) struct HeartbeatOk {
    pub(super) member_id: String,
    pub(super) epoch: i32,
    pub(super) assignment: Option<TasksTuple>,
    pub(super) status: Vec<(i8, String)>,
    pub(super) endpoint_epoch: i32,
    pub(super) endpoints: Option<Vec<EndpointPartitions>>,
    /// Internal topics the caller should create: (name, config).
    pub(super) to_create: Vec<(String, Internal)>,
}

impl StreamsGroup {
    pub(super) fn new() -> StreamsGroup {
        StreamsGroup {
            epoch: 0,
            assignment_epoch: 0,
            metadata_hash: 0,
            validated_topology_epoch: -1,
            topology: None,
            members: BTreeMap::new(),
            target: BTreeMap::new(),
            endpoint_epoch: 0,
            num_standby: Config::default().num_standby,
            configured: None,
            timers: HashMap::new(),
            offsets: HashMap::new(),
            shutdown: None,
            initial_delay: None,
            dirty: false,
            queued: false,
        }
    }

    /// The group from its snapshot, or None if the snapshot is not a streams group (a consumer
    /// group's). Sessions restart, members still revoking get a new revocation deadline.
    pub(super) fn restore(snapshot: &[u8], cfg: &Config, now: Instant) -> Option<StreamsGroup> {
        let mut g = serde_json::from_slice::<Snapshot>(snapshot).ok()?.streams;
        for (id, m) in &g.members {
            let rebalance =
                (m.state == MemberState::UnrevokedTasks).then(|| (now + ms(m.rebalance_timeout_ms), m.epoch));
            g.timers.insert(id.clone(), Timers { session: Some(now + ms(cfg.session_ms)), rebalance });
        }
        Some(g)
    }

    /// The snapshot to write, if anything changed since the last one.
    // Limit: the whole group is written on every change (Kafka writes per-member records); write
    // member deltas if groups of thousands of members churn often
    pub(super) fn take_snapshot(&mut self) -> Option<Bytes> {
        self.queued = false;
        std::mem::take(&mut self.dirty)
            .then(|| Bytes::from(serde_json::to_vec(&SnapshotRef { streams: self }).expect("serializable")))
    }

    /// StreamsGroup.maybeUpdateGroupState.
    pub(super) fn state(&self) -> &'static str {
        if self.members.is_empty() {
            "Empty"
        } else if self.topology.as_ref().is_none_or(|t| t.epoch != self.validated_topology_epoch) {
            "NotReady"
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

    fn remove(&mut self, id: &str) {
        self.members.remove(id);
        self.target.remove(id);
        self.timers.remove(id);
        self.offsets.remove(id);
        if self.members.is_empty() {
            self.shutdown = None;
        }
        self.dirty = true;
    }

    /// streamsGroupFenceMember: drop the member and bump the group epoch so the others are given
    /// its tasks; the last member leaving makes the assignment epoch the group epoch.
    fn fence(&mut self, id: &str, why: &str) {
        tracing::info!("streams group member {id} removed: {why}");
        self.remove(id);
        self.epoch += 1;
        if self.members.is_empty() {
            self.assignment_epoch = self.epoch;
        }
    }

    /// ModernGroup.isSubscribedToTopic: a non-empty group reads the topic.
    pub(super) fn subscribed_to(&self, topic: &str) -> bool {
        !self.members.is_empty() && self.topology.as_ref().is_some_and(|t| t.subtopology_of(topic).is_some())
    }

    /// computeMetadataHash over the topology's required topics that exist.
    fn metadata_hash(t: &Topology, topics: &Topics) -> u64 {
        use std::hash::{Hash, Hasher};
        let mut h = std::collections::hash_map::DefaultHasher::new();
        for n in t.required_topics() {
            (n, topics.id(n), topics.partitions(n)).hash(&mut h);
        }
        h.finish().max(1)
    }

    /// TargetAssignmentBuilder with the sticky assignor: a target for every member (empty ones
    /// while the topology is not ready).
    fn update_target(&mut self, num_standby: i32) {
        // A member moved to the group epoch during the initial delay (`reconcile_member`) must
        // see a newer epoch with the computed target.
        if self.members.values().any(|m| m.epoch >= self.epoch) {
            self.epoch += 1;
        }
        let configured = self.configured.as_ref().filter(|c| c.ready()).and_then(|c| c.subtopologies.as_ref());
        let targets: BTreeMap<String, TasksTuple> = match configured {
            Some(subs) => {
                let subtopologies: Vec<task_assignor::Subtopology> = subs
                    .iter()
                    .map(|(id, s)| task_assignor::Subtopology {
                        id,
                        tasks: s.tasks,
                        stateful: !s.changelogs.is_empty(),
                    })
                    .collect();
                let none = BTreeMap::new();
                let active: BTreeMap<&String, Tasks> =
                    self.members.iter().map(|(id, m)| (id, keys(&m.assigned.active))).collect();
                let specs: Vec<task_assignor::MemberSpec> = self
                    .members
                    .iter()
                    .map(|(id, m)| task_assignor::MemberSpec {
                        member_id: id,
                        process_id: &m.process_id,
                        active: &active[id],
                        standby: &m.assigned.standby,
                        warmup: &m.assigned.warmup,
                        task_offsets: self.offsets.get(id).map_or(&none, |o| &o.offsets),
                    })
                    .collect();
                task_assignor::assign(&subtopologies, &specs, num_standby)
                    .into_iter()
                    .map(|(id, (active, standby))| (id, TasksTuple { active, standby, warmup: Tasks::new() }))
                    .collect()
            }
            None => self.members.keys().map(|id| (id.clone(), TasksTuple::default())).collect(),
        };
        self.target = targets;
        self.assignment_epoch = self.epoch;
        self.dirty = true;
        tracing::info!("streams group: target assignment computed for epoch {}", self.epoch);
    }

    /// maybeUpdateStreamsTargetAssignment: recompute the target if the group epoch moved past it
    /// and no initial rebalance delay is running; adds ASSIGNMENT_DELAYED while one is (true).
    fn maybe_update_target(&mut self, num_standby: i32, status: &mut Vec<(i8, String)>, now: Instant) -> bool {
        if self.initial_delay.is_some_and(|d| d > now) {
            status
                .push((ASSIGNMENT_DELAYED, "Assignment delayed due to the configured initial rebalance delay.".into()));
            return true;
        }
        self.initial_delay = None;
        if self.assignment_epoch < self.epoch {
            self.update_target(num_standby);
        }
        false
    }

    /// maybeReconcile: one reconciliation step of member `id`, keeping its revocation deadline.
    /// While the initial delay runs (`delayed`), the member moves to the group epoch keeping what it
    /// has, as Kafka answers a member joining then: a member left at epoch 0 would have to send a
    /// full join again (the Kafka Streams client sends its rebalance timeout only when joining).
    fn reconcile_member(&mut self, id: &str, owned: Option<&TasksTuple>, delayed: bool, now: Instant) {
        let m = &self.members[id];
        let (target_epoch, kept) = match delayed {
            true => (self.epoch, Some(m.assigned.tasks())),
            false => (self.assignment_epoch, None),
        };
        if m.reconciled_to(target_epoch) {
            return;
        }
        let holders = Holders::of(&self.members);
        let active = |s: &str, p: i32| holders.active.get(&(s.to_string(), p)).cloned();
        let standby = |s: &str, p: i32| holders.standby.get(&(s.to_string(), p)).cloned().unwrap_or_default();
        let warmup = |s: &str, p: i32| holders.warmup.get(&(s.to_string(), p)).cloned().unwrap_or_default();
        let owners = Owners { active: &active, standby: &standby, warmup: &warmup };
        let empty = TasksTuple::default();
        let target = kept.as_ref().or(self.target.get(id)).unwrap_or(&empty);
        let next = reconcile(m, target_epoch, target, &owners, owned);
        if next == *m {
            return;
        }
        let t = self.timers.entry(id.to_string()).or_default();
        t.rebalance =
            (next.state == MemberState::UnrevokedTasks).then(|| (now + ms(next.rebalance_timeout_ms), next.epoch));
        self.members.insert(id.to_string(), next);
        self.dirty = true;
    }

    /// throwIfStreamsGroupMemberEpochIsInvalid.
    fn check_epoch(m: &Member, epoch: i32, owned: Option<&TasksTuple>) -> Result<(), Error> {
        if epoch == 0 || epoch == m.epoch {
            return Ok(());
        }
        let msg = |rel: &str| {
            format!(
                "The streams group member has a {rel} member epoch ({epoch}) than the one known by the group coordinator ({}). The member must abandon all its partitions and rejoin.",
                m.epoch
            )
        };
        if epoch > m.epoch {
            return err(FENCED_MEMBER_EPOCH, msg("greater"));
        }
        // The previous epoch with a subset of the assignment: the response that bumped it was lost.
        if epoch != m.prev_epoch || !owned.is_some_and(|o| o.within(&m.assigned)) {
            return err(FENCED_MEMBER_EPOCH, msg("smaller"));
        }
        Ok(())
    }

    /// getOrMaybeCreateStaticStreamsGroupMember: the member and, when it replaces a previous
    /// member with the same instance id, that member's id.
    fn static_member_for(
        &self,
        id: &str,
        instance: &str,
        epoch: i32,
        owned: Option<&TasksTuple>,
        joining: bool,
    ) -> Result<(Member, Option<String>), Error> {
        if !joining {
            let Some(sid) = self.static_member(instance) else {
                return err(UNKNOWN_MEMBER_ID, format!("Instance id {instance} is unknown."));
            };
            if sid != id {
                let msg = format!("Static member {id} with instance id {instance} was fenced by member {sid}.");
                return err(FENCED_INSTANCE_ID, msg);
            }
            let m = &self.members[sid];
            Self::check_epoch(m, epoch, owned)?;
            return Ok((m.clone(), None));
        }
        if let Some(m) = self.members.get(id) {
            if m.instance_id.as_deref() != Some(instance) {
                let msg = format!(
                    "Member {id} has instance id {:?}, but the request has instance id {instance}.",
                    m.instance_id
                );
                return err(INVALID_REQUEST, msg);
            }
            if m.epoch == STATIC_LEAVE_EPOCH {
                return Ok((Member { epoch: 0, prev_epoch: 0, ..m.clone() }, None));
            }
            return Ok((m.clone(), None));
        }
        let Some(prev) = self.static_member(instance) else { return Ok((Member::default(), None)) };
        let p = &self.members[prev];
        if p.epoch != STATIC_LEAVE_EPOCH {
            let msg = format!(
                "Static member {id} with instance id {instance} cannot join the group because the instance id is owned by {prev} member."
            );
            return err(UNRELEASED_INSTANCE_ID, msg);
        }
        Ok((Member { epoch: 0, prev_epoch: 0, ..p.clone() }, Some(prev.clone())))
    }

    /// maybeUpdateTopology: the request's topology initializes the group's; a lower epoch is
    /// ignored (the member is stale), a different one with the same epoch is fenced, a higher one is
    /// not supported (topology updates).
    fn update_topology(&mut self, t: Option<Topology>) -> Result<(), Error> {
        let Some(t) = t else { return Ok(()) };
        match &self.topology {
            None => {
                tracing::info!("streams group initialized with topology epoch {}", t.epoch);
                self.topology = Some(t);
                self.dirty = true;
                Ok(())
            }
            Some(g) if g.epoch > t.epoch => Ok(()),
            Some(g) if *g != t && g.epoch == t.epoch => err(
                STREAMS_INVALID_TOPOLOGY_EPOCH,
                format!(
                    "The topology sent by the member differs from the group's topology with the same epoch {}. Make sure all members of the group run the same topology.",
                    t.epoch
                ),
            ),
            Some(g) if *g != t => err(INVALID_REQUEST, "Topology updates are not supported yet."),
            Some(_) => Ok(()),
        }
    }

    /// GroupMetadataManager.streamsGroupHeartbeat (the regular, non-leaving heartbeat), on a copy
    /// of the group the caller keeps only on success. `r.member_id` is not empty here.
    pub(super) fn heartbeat(
        &mut self,
        r: Heartbeat,
        topics: &Topics,
        cfg: &Config,
        now: Instant,
    ) -> Result<HeartbeatOk, Error> {
        let joining = r.epoch == 0;
        let created = self.members.is_empty() && self.topology.is_none();
        let owned = r.owned.as_ref();
        let (old, replaced) = match r.instance_id.as_deref() {
            None => match self.members.get(&r.member_id) {
                Some(m) => {
                    Self::check_epoch(m, r.epoch, owned)?;
                    (m.clone(), None)
                }
                None if joining => (Member::default(), None),
                None => return err(UNKNOWN_MEMBER_ID, format!("Member {} is not a member of the group.", r.member_id)),
            },
            Some(i) => self.static_member_for(&r.member_id, i, r.epoch, owned, joining)?,
        };
        if joining {
            tracing::info!("member {} joins the streams group", r.member_id);
        }
        // 1. Create or update the member.
        let mut m = old.clone();
        if r.instance_id.is_some() {
            m.instance_id = r.instance_id.clone();
        }
        if r.rebalance_timeout_ms != -1 {
            m.rebalance_timeout_ms = r.rebalance_timeout_ms;
        }
        if let Some(t) = &r.topology {
            m.topology_epoch = t.epoch;
        }
        m.client_id = r.client_id;
        m.client_host = r.client_host;
        if let Some(p) = r.process_id {
            m.process_id = p;
        }
        if let Some(tags) = r.client_tags {
            m.client_tags = tags;
        }
        if joining {
            m.user_endpoint = r.user_endpoint;
            m.rack_id = r.rack_id;
        } else {
            if r.user_endpoint.is_some() {
                m.user_endpoint = r.user_endpoint;
            }
            if r.rack_id.is_some() {
                m.rack_id = r.rack_id;
            }
        }
        // hasStreamsMemberMetadataChanged (replaced members are compared with what they copy).
        let mut bump = m != old && (r.instance_id.is_none() || old.epoch_relevant_change(&m));
        // 2. Initialize or check the topology.
        let had_topology = self.topology.is_some();
        self.update_topology(r.topology)?;
        let topology = self.topology.clone().expect("a joining member brings a topology");
        let mut status = vec![];
        if m.topology_epoch < topology.epoch {
            let msg = format!(
                "The member's topology epoch {} is behind the group's topology epoch {}.",
                m.topology_epoch, topology.epoch
            );
            status.push((STALE_TOPOLOGY, msg));
        }
        // 3. Configure the topology: when it is new, not configured yet (after a load) or the
        // topics it needs changed.
        let hash = Self::metadata_hash(&topology, topics);
        let mut reconfigure = !had_topology;
        if hash != self.metadata_hash {
            bump = true;
            reconfigure = true;
        }
        if reconfigure || self.configured.is_none() {
            let was_ready = self.configured.as_ref().map(Configured::ready);
            let c = configure(&topology, topics)?;
            if was_ready.is_some_and(|w| w != c.ready()) {
                self.endpoint_epoch += 1;
            }
            match &c.status {
                None => tracing::info!("streams group topology epoch {} is configured", topology.epoch),
                Some((_, msg)) => tracing::info!("streams group topology epoch {}: {msg}", topology.epoch),
            }
            self.configured = Some(c);
        }
        let configured = self.configured.clone().expect("configured above");
        // 3b. Validate the reported tasks against a ready topology.
        let mut validated = -1;
        if configured.ready() {
            validated = topology.epoch;
            let subs = configured.subtopologies.as_ref().expect("ready");
            for (s, ps) in owned.iter().flat_map(|o| o.active.iter().chain(&o.standby).chain(&o.warmup)) {
                let Some(sub) = subs.get(s) else {
                    return err(INVALID_REQUEST, format!("Subtopology {s} does not exist in the topology."));
                };
                if let Some(p) = ps.iter().find(|p| **p < 0 || **p >= sub.tasks) {
                    return err(
                        INVALID_REQUEST,
                        format!(
                            "Task {p} for subtopology {s} is invalid. Number of tasks for this subtopology: {}",
                            sub.tasks
                        ),
                    );
                }
            }
        }
        if r.task_offsets.is_some() || r.task_end_offsets.is_some() {
            let o = self.offsets.entry(r.member_id.clone()).or_default();
            if let Some(x) = r.task_offsets {
                o.offsets = x;
            }
            if let Some(x) = r.task_end_offsets {
                o.end_offsets = x;
            }
        }
        if validated != self.validated_topology_epoch {
            bump = true;
        }
        // Assignment configs: a change of the standby replicas rebalances.
        if !bump && cfg.num_standby != self.num_standby {
            tracing::info!("streams group: standby replicas changed to {}, rebalancing", cfg.num_standby);
            bump = true;
        }
        if bump {
            self.epoch += 1;
            self.metadata_hash = hash;
            self.validated_topology_epoch = validated;
            self.num_standby = cfg.num_standby;
            tracing::info!("streams group epoch bumped to {}", self.epoch);
        }
        // A new group waits for more members before its first assignment.
        if self.members.is_empty() && cfg.initial_delay_ms > 0 && self.initial_delay.is_none() {
            self.initial_delay = Some(now + ms(cfg.initial_delay_ms));
        }
        if let Some(prev) = &replaced {
            // replaceStreamsMember: the new member takes the previous one's target.
            tracing::info!("static member {} replaces {prev}", r.member_id);
            let target = self.target.remove(prev);
            self.remove(prev);
            if let Some(t) = target {
                self.target.insert(r.member_id.clone(), t);
            }
        }
        let id = r.member_id;
        if self.members.get(&id) != Some(&m) {
            self.members.insert(id.clone(), m);
            self.dirty = true;
        }
        // 4. The target assignment, 5. reconcile the member towards it.
        let delayed = self.maybe_update_target(cfg.num_standby, &mut status, now);
        self.reconcile_member(&id, owned, delayed, now);
        self.timers.entry(id.clone()).or_default().session = Some(now + ms(cfg.session_ms));
        if r.shutdown_application && self.shutdown.is_none() {
            tracing::info!("streams group member {id} asked the whole application to shut down");
            self.shutdown = Some(id.clone());
        }
        let m = &self.members[&id];
        let changed = m.assigned != old.assigned;
        let assignment = (joining || changed || owned.is_some()).then(|| m.assigned.tasks());
        let endpoint_changed = m.user_endpoint != old.user_endpoint;
        if endpoint_changed || (changed && m.user_endpoint.is_some()) {
            self.endpoint_epoch += 1;
            self.dirty = true;
        }
        let endpoints = (self.endpoint_epoch != r.endpoint_epoch).then(|| self.endpoints(topics));
        let mut to_create = vec![];
        if let Some((code, msg)) = &configured.status {
            to_create = configured.to_create.iter().map(|(n, i)| (n.clone(), i.clone())).collect();
            status.push((*code, msg.clone()));
        }
        if let Some(who) = &self.shutdown {
            let msg = format!(
                "Streams group member {who} encountered a fatal error and requested a shutdown for the entire application."
            );
            status.push((SHUTDOWN_APPLICATION, msg));
        }
        let m = &self.members[&id];
        Ok(HeartbeatOk {
            member_id: id,
            epoch: m.epoch,
            assignment,
            status,
            // A group created by this heartbeat answers 0, as Kafka (its epoch is not stored yet).
            endpoint_epoch: if created { 0 } else { self.endpoint_epoch },
            endpoints,
            to_create,
        })
    }

    /// buildEndpointToPartitions: per member with a user endpoint, the source partitions of its
    /// active and standby (+ warm-up) tasks; empty while the topology is not ready.
    fn endpoints(&self, topics: &Topics) -> Vec<EndpointPartitions> {
        let Some(subs) = self.configured.as_ref().filter(|c| c.ready()).and_then(|c| c.subtopologies.as_ref()) else {
            return vec![];
        };
        let parts = |tasks: &Tasks| {
            let mut out = vec![];
            for (s, ps) in tasks {
                let Some(sub) = subs.get(s) else { continue };
                for t in sub.source_topics.iter().chain(sub.repartition_source.keys()) {
                    let n = topics.partitions(t).unwrap_or(0);
                    let ps: Vec<i32> = ps.iter().copied().filter(|p| *p < n).collect();
                    if !ps.is_empty() {
                        out.push((t.clone(), ps));
                    }
                }
            }
            out
        };
        self.members
            .values()
            .filter_map(|m| {
                let endpoint = m.user_endpoint.clone()?;
                let mut standby = m.assigned.standby.clone();
                for (s, ps) in &m.assigned.warmup {
                    standby.entry(s.clone()).or_default().extend(ps);
                }
                Some(EndpointPartitions {
                    endpoint,
                    active: parts(&keys(&m.assigned.active)),
                    standby: parts(&standby),
                })
            })
            .collect()
    }

    /// streamsGroupLeave: -1 leaves for good; -2 is a static member leaving for now (its tasks
    /// stay reserved until it rejoins or its session expires).
    pub(super) fn leave(
        &mut self,
        member_id: &str,
        instance: Option<&str>,
        epoch: i32,
        shutdown: bool,
    ) -> Result<i32, Error> {
        if shutdown && self.shutdown.is_none() {
            self.shutdown = Some(member_id.to_string());
        }
        let id = match instance {
            None if self.members.contains_key(member_id) => member_id.to_string(),
            None => return err(UNKNOWN_MEMBER_ID, format!("Member {member_id} is not a member of the group.")),
            Some(i) => match self.static_member(i) {
                None => return err(UNKNOWN_MEMBER_ID, format!("Instance id {i} is unknown.")),
                Some(sid) if sid != member_id => {
                    let msg = format!("Static member {member_id} with instance id {i} was fenced by member {sid}.");
                    return err(FENCED_INSTANCE_ID, msg);
                }
                Some(sid) => sid.clone(),
            },
        };
        if instance.is_some() && epoch == STATIC_LEAVE_EPOCH {
            tracing::info!("static member {id} leaves the streams group for now");
            let m = self.members.get_mut(&id).expect("found above");
            m.epoch = STATIC_LEAVE_EPOCH;
            m.revoking = Assigned::default();
            for ps in m.assigned.active.values_mut() {
                ps.values_mut().for_each(|e| *e = 0);
            }
            self.dirty = true;
            return Ok(STATIC_LEAVE_EPOCH);
        }
        self.fence(&id, "it left the group");
        Ok(epoch)
    }

    /// Fires due session and revocation deadlines and the end of the initial rebalance delay
    /// (computeDelayedTargetAssignment).
    pub(super) fn tick(&mut self, now: Instant) {
        let due: Vec<(String, &str)> = self
            .timers
            .iter()
            .filter_map(|(id, t)| {
                if t.session.is_some_and(|d| d <= now) {
                    return Some((id.clone(), "the member session expired"));
                }
                let revoking = t.rebalance.is_some_and(|(d, e)| {
                    d <= now
                        && self.members.get(id).is_some_and(|m| m.epoch == e && m.state == MemberState::UnrevokedTasks)
                });
                revoking.then(|| (id.clone(), "it did not revoke its tasks within the rebalance timeout"))
            })
            .collect();
        for (id, why) in due {
            self.fence(&id, why);
        }
        if self.initial_delay.is_some_and(|d| d <= now) {
            self.initial_delay = None;
            if !self.members.is_empty() && self.configured.is_some() && self.assignment_epoch < self.epoch {
                self.update_target(self.num_standby);
            }
        }
    }

    // --- offsets ----------------------------------------------------------------------

    /// StreamsGroup.validateOffsetCommit; `partition_ok` then checks each partition
    /// (createAssignmentEpochValidator) when the member committed with an older epoch.
    pub(super) fn validate_commit(
        &self,
        member_id: &str,
        instance: Option<&str>,
        epoch: i32,
        transactional: bool,
        version: i16,
    ) -> Result<Option<CommitCheck>, i16> {
        if epoch < 0 && self.members.is_empty() {
            return Ok(None);
        }
        if transactional && epoch == -1 && member_id.is_empty() && instance.is_none() {
            return Ok(None);
        }
        let m = self.members.get(member_id).ok_or(UNKNOWN_MEMBER_ID)?;
        if !transactional && version < 9 {
            return Err(UNSUPPORTED_VERSION);
        }
        if epoch == m.epoch {
            return Ok(None);
        }
        if epoch > m.epoch {
            return Err(STALE_MEMBER_EPOCH);
        }
        let topology = self.topology.clone().ok_or(STALE_MEMBER_EPOCH)?;
        Ok(Some(CommitCheck { topology, assigned: m.assigned.active.clone(), revoking: m.revoking.active.clone() }))
    }

    /// StreamsGroup.validateOffsetFetch.
    pub(super) fn validate_fetch(&self, member_id: Option<&str>, epoch: i32) -> Result<(), i16> {
        let Some(id) = member_id else {
            return if epoch < 0 { Ok(()) } else { Err(UNKNOWN_MEMBER_ID) };
        };
        let m = self.members.get(id).ok_or(UNKNOWN_MEMBER_ID)?;
        if m.epoch != epoch { Err(STALE_MEMBER_EPOCH) } else { Ok(()) }
    }

    // --- StreamsGroupDescribe ------------------------------------------------------------

    /// StreamsGroup.asDescribedGroup: the configured topology when ready, else the stored one.
    pub(super) fn describe(&self, id: GroupId, version: i16) -> sgd::DescribedGroup {
        let kv = |k: &String, v: &String| sgd::KeyValue::default().with_key(s(k)).with_value(s(v));
        let info = |name: &str, i: &TopicInfo| {
            sgd::TopicInfo::default()
                .with_name(TopicName(s(name)))
                .with_partitions(i.partitions)
                .with_replication_factor(i.replication_factor)
                .with_topic_configs(i.configs.iter().map(|(k, v)| kv(k, v)).collect())
        };
        let internal = |name: &str, i: &Internal| {
            sgd::TopicInfo::default()
                .with_name(TopicName(s(name)))
                .with_partitions(i.partitions)
                .with_replication_factor(i.replication_factor)
                .with_topic_configs(i.configs.iter().map(|(k, v)| kv(k, v)).collect())
        };
        let names = |v: &mut dyn Iterator<Item = &String>| {
            let mut v: Vec<&String> = v.collect();
            v.sort();
            v.into_iter().map(|t| TopicName(s(t))).collect::<Vec<_>>()
        };
        let topology = match (
            self.configured.as_ref().filter(|c| c.ready()).and_then(|c| c.subtopologies.as_ref()),
            &self.topology,
        ) {
            (Some(subs), Some(t)) => Some(
                sgd::Topology::default().with_epoch(t.epoch).with_subtopologies(Some(
                    subs.iter()
                        .map(|(sid, c)| {
                            sgd::Subtopology::default()
                                .with_subtopology_id(s(sid))
                                .with_source_topics(names(&mut c.source_topics.iter()))
                                .with_repartition_sink_topics(names(&mut c.repartition_sink.iter()))
                                .with_state_changelog_topics(c.changelogs.iter().map(|(n, i)| internal(n, i)).collect())
                                .with_repartition_source_topics(
                                    c.repartition_source.iter().map(|(n, i)| internal(n, i)).collect(),
                                )
                        })
                        .collect(),
                )),
            ),
            (_, Some(t)) => Some(
                sgd::Topology::default().with_epoch(t.epoch).with_subtopologies(Some(
                    t.subtopologies
                        .iter()
                        .map(|(sid, st)| {
                            let mut rs: Vec<_> =
                                st.repartition_source_topics.iter().map(|i| info(&i.name, i)).collect();
                            rs.sort_by(|a, b| a.name.cmp(&b.name));
                            let mut cl: Vec<_> = st.state_changelog_topics.iter().map(|i| info(&i.name, i)).collect();
                            cl.sort_by(|a, b| a.name.cmp(&b.name));
                            sgd::Subtopology::default()
                                .with_subtopology_id(s(sid))
                                .with_source_topics(names(&mut st.source_topics.iter()))
                                .with_repartition_sink_topics(names(&mut st.repartition_sink_topics.iter()))
                                .with_repartition_source_topics(rs)
                                .with_state_changelog_topics(cl)
                        })
                        .collect(),
                )),
            ),
            _ => None,
        };
        let task_ids = |t: &Tasks| {
            t.iter()
                .map(|(sid, ps)| {
                    sgd::TaskIds::default().with_subtopology_id(s(sid)).with_partitions(ps.iter().copied().collect())
                })
                .collect::<Vec<_>>()
        };
        let assignment = |t: &TasksTuple| {
            sgd::Assignment::default()
                .with_active_tasks(task_ids(&t.active))
                .with_standby_tasks(task_ids(&t.standby))
                .with_warmup_tasks(task_ids(&t.warmup))
        };
        let offsets = |o: Option<&BTreeMap<TaskId, i64>>| {
            o.into_iter()
                .flatten()
                .map(|((sid, p), off)| {
                    sgd::TaskOffset::default().with_subtopology_id(s(sid)).with_partition(*p).with_offset(*off)
                })
                .collect::<Vec<_>>()
        };
        let empty = TasksTuple::default();
        let members = self
            .members
            .iter()
            .map(|(mid, m)| {
                let o = self.offsets.get(mid);
                sgd::Member::default()
                    .with_member_id(s(mid))
                    .with_member_epoch(m.epoch)
                    .with_instance_id(m.instance_id.as_deref().map(s))
                    .with_rack_id(m.rack_id.as_deref().map(s))
                    .with_client_id(s(&m.client_id))
                    .with_client_host(s(&m.client_host))
                    .with_topology_epoch(m.topology_epoch)
                    .with_process_id(s(&m.process_id))
                    .with_user_endpoint(
                        m.user_endpoint.as_ref().map(|(h, p)| sgd::Endpoint::default().with_host(s(h)).with_port(*p)),
                    )
                    .with_client_tags(m.client_tags.iter().map(|(k, v)| kv(k, v)).collect())
                    .with_task_offsets(offsets(o.map(|o| &o.offsets)))
                    .with_task_end_offsets(offsets(o.map(|o| &o.end_offsets)))
                    .with_assignment(assignment(&m.assigned.tasks()))
                    .with_target_assignment(assignment(self.target.get(mid).unwrap_or(&empty)))
            })
            .collect();
        let d = sgd::DescribedGroup::default()
            .with_group_id(id)
            .with_group_state(s(self.state()))
            .with_group_epoch(self.epoch)
            .with_assignment_epoch(self.assignment_epoch)
            .with_topology(topology)
            .with_members(members);
        // v1: no topology description plugin here (NOT_REQUESTED or NOT_STORED).
        if version >= 1 { d.with_assignor_name(Some(s("sticky"))) } else { d }
    }
}

/// createAssignmentEpochValidator for a commit with an older member epoch.
#[derive(Clone)]
pub(super) struct CommitCheck {
    topology: Topology,
    assigned: EpochTasks,
    revoking: EpochTasks,
}

impl CommitCheck {
    /// The partition's task must be the member's (assigned or being revoked) since at most `epoch`.
    pub(super) fn partition_ok(&self, epoch: i32, topic: &str, p: i32) -> Result<(), i16> {
        let sub = self.topology.subtopology_of(topic).ok_or(STALE_MEMBER_EPOCH)?;
        let at = self
            .assigned
            .get(sub)
            .and_then(|ps| ps.get(&p))
            .or_else(|| self.revoking.get(sub).and_then(|ps| ps.get(&p)));
        match at {
            Some(&e) if epoch >= e => Ok(()),
            _ => Err(STALE_MEMBER_EPOCH),
        }
    }
}

/// Response and heartbeat decoding helpers.
pub(super) fn tasks_of(ts: &[sgh::TaskIds]) -> Tasks {
    let mut out = Tasks::new();
    for t in ts {
        out.entry(t.subtopology_id.to_string()).or_default().extend(t.partitions.iter().copied());
    }
    out.retain(|_, ps| !ps.is_empty());
    out
}

pub(super) fn offsets_of(ts: &[sgh::TaskOffset]) -> BTreeMap<TaskId, i64> {
    ts.iter().map(|t| ((t.subtopology_id.to_string(), t.partition), t.offset)).collect()
}

#[cfg(test)]
#[path = "streams_tests.rs"]
mod tests;
