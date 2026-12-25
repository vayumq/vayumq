// SPDX-License-Identifier: AGPL-3.0-only
// Copyright (c) 2026 Cubiconix Technologies Private Limited

//! The `sticky` task assignor of streams groups (KIP-1071): Kafka's
//! group-coordinator/.../streams/assignor/StickyTaskAssignor.java and ProcessState.java. Pure:
//! subtopologies (task counts, stateful or not) and members (process, current tasks) in, one
//! active + standby assignment per member out.
//!
//! Active tasks: stateful ones first, then stateless, each pass (1) keeps a task with its previous
//! active owner while that member is below the per-member quota of the pass, (2) else with a
//! previous standby/warm-up holder, (3) the rest go to the least-loaded process (tasks per member
//! of the process; the fewest stateless active tasks breaks ties) and within it to its
//! least-loaded member. Standby tasks (`num_standby` replicas of every stateful task) go to the
//! previous active owner or a previous standby holder below the total quota, the rest to the
//! least-loaded process that does not hold the task yet.
//!
//! Differs from Kafka: ties Kafka leaves to hash/heap order are broken by process id, member id
//! and task id, so the result is deterministic; no rack-aware standby placement
//! (`group.streams.rack.aware.assignment.tags` is not supported, Kafka's default is empty).

use std::collections::{BTreeMap, BTreeSet, HashSet};

use super::streams::Tasks;

/// A task: (subtopology id, partition).
pub(super) type TaskId = (String, i32);

/// A subtopology as the assignor sees it (TopologyDescriber).
pub(super) struct Subtopology<'a> {
    pub(super) id: &'a str,
    /// ConfiguredSubtopology.numberOfTasks: the most partitions of any of its source topics.
    pub(super) tasks: i32,
    /// It has state changelog topics (TopologyMetadata.isStateful).
    pub(super) stateful: bool,
}

/// A member as the assignor sees it (MemberAssignmentState: its current tasks, not its target).
pub(super) struct MemberSpec<'a> {
    pub(super) member_id: &'a str,
    pub(super) process_id: &'a str,
    pub(super) active: &'a Tasks,
    pub(super) standby: &'a Tasks,
    pub(super) warmup: &'a Tasks,
    /// Reported changelog offset sums per task (ranks standby candidates).
    pub(super) task_offsets: &'a BTreeMap<TaskId, i64>,
}

/// Active and standby tasks per member id.
pub(super) type GroupAssignment = BTreeMap<String, (Tasks, Tasks)>;

#[derive(Default)]
struct Process {
    capacity: i32,
    task_count: i32,
    active_count: i32,
    stateful_active_count: i32,
    member_counts: BTreeMap<String, i32>,
    active: BTreeMap<String, BTreeSet<TaskId>>,
    standby: BTreeMap<String, BTreeSet<TaskId>>,
    assigned: HashSet<TaskId>,
}

impl Process {
    /// ProcessState.load: tasks per member (-1 without members).
    fn load(&self) -> f64 {
        if self.capacity <= 0 { -1.0 } else { self.task_count as f64 / self.capacity as f64 }
    }
    fn stateless_active_load(&self) -> f64 {
        if self.capacity <= 0 {
            -1.0
        } else {
            (self.active_count - self.stateful_active_count) as f64 / self.capacity as f64
        }
    }
    fn add(&mut self, member: &str, task: &TaskId, active: bool, stateful: bool) -> i32 {
        self.task_count += 1;
        self.assigned.insert(task.clone());
        if active {
            self.active_count += 1;
            self.stateful_active_count += stateful as i32;
            self.active.entry(member.to_string()).or_default().insert(task.clone());
        } else {
            self.standby.entry(member.to_string()).or_default().insert(task.clone());
        }
        let n = self.member_counts.get_mut(member).expect("member of this process");
        *n += 1;
        *n
    }
    /// addTaskToLeastLoadedMember; the lowest member id breaks ties.
    fn add_to_least_loaded(&mut self, task: &TaskId, active: bool, stateful: bool) -> Option<i32> {
        let member = self.member_counts.iter().min_by_key(|(id, n)| (**n, *id)).map(|(id, _)| id.clone())?;
        Some(self.add(&member, task, active, stateful))
    }
}

#[derive(Clone)]
struct Member {
    process: String,
    id: String,
}

struct State {
    processes: BTreeMap<String, Process>,
    active_prev: BTreeMap<TaskId, Member>,
    standby_prev: BTreeMap<TaskId, Vec<Member>>,
    num_standby: i32,
    stateful_active_total: i32,
    active_total: i32,
    tasks_total: i32,
    stateful_capacity: i32,
    active_capacity: i32,
    tasks_capacity: i32,
    stateful_per_member: i32,
    active_per_member: i32,
    tasks_per_member: i32,
}

/// computeTasksPerMember: ceil(tasks / members), 0 without members.
fn per_member(tasks: i32, members: i32) -> i32 {
    if members == 0 { 0 } else { (tasks + members - 1) / members }
}

impl State {
    fn count(&self, m: &Member) -> i32 {
        self.processes[&m.process].member_counts[&m.id]
    }
    fn update_stateful(&mut self, n: i32) {
        if n == self.stateful_per_member {
            self.stateful_capacity -= 1;
            self.stateful_active_total -= n;
            self.stateful_per_member = per_member(self.stateful_active_total, self.stateful_capacity);
        }
    }
    fn update_active(&mut self, n: i32) {
        if n == self.active_per_member {
            self.active_capacity -= 1;
            self.active_total -= n;
            self.active_per_member = per_member(self.active_total, self.active_capacity);
        }
    }
    fn update_total(&mut self, n: i32) {
        if n == self.tasks_per_member {
            self.tasks_capacity -= 1;
            self.tasks_total -= n;
            self.tasks_per_member = per_member(self.tasks_total, self.tasks_capacity);
        }
    }
    fn add_active(&mut self, m: &Member, task: &TaskId, stateful: bool) {
        let n = self.processes.get_mut(&m.process).expect("known process").add(&m.id, task, true, stateful);
        if stateful {
            self.update_stateful(n);
        }
        self.update_active(n);
        self.update_total(n);
    }
    /// hasUnfulfilledActiveTaskQuota.
    fn below_active_quota(&self, m: &Member, stateful: bool) -> bool {
        self.count(m) < if stateful { self.stateful_per_member } else { self.active_per_member }
    }
    /// hasUnfulfilledTaskQuota.
    fn below_total_quota(&self, m: &Member) -> bool {
        self.count(m) < self.tasks_per_member
    }

    /// findPrevMemberWithLeastLoad: the first eligible member, replaced only by one whose process
    /// and member loads are both lower.
    fn prev_with_least_load(&self, members: Option<&Vec<Member>>, standby_of: Option<&TaskId>) -> Option<Member> {
        let mut best: Option<(Member, f64, f64)> = None;
        for m in members.into_iter().flatten() {
            let p = &self.processes[&m.process];
            if standby_of.is_some_and(|t| p.assigned.contains(t)) {
                continue;
            }
            let (pl, ml) = (p.load(), p.member_counts[&m.id] as f64);
            if best.as_ref().is_none_or(|(_, bp, bm)| pl < *bp && ml < *bm) {
                best = Some((m.clone(), pl, ml));
            }
        }
        best.map(|(m, ..)| m)
    }

    /// assignActive.
    fn assign_active(&mut self, mut tasks: Vec<TaskId>, stateful: bool) {
        tasks.sort_by(|a, b| (a.1, &a.0).cmp(&(b.1, &b.0)));
        // 1. The previous active owner, while below the quota.
        tasks.retain(|t| {
            let Some(m) = self.active_prev.get(t).cloned() else { return true };
            if self.below_active_quota(&m, stateful) {
                self.add_active(&m, t, stateful);
                return false;
            }
            true
        });
        // 2. A previous standby (or warm-up) holder.
        tasks.retain(|t| {
            let Some(m) = self.prev_with_least_load(self.standby_prev.get(t), None) else { return true };
            if self.below_active_quota(&m, stateful) {
                self.add_active(&m, t, stateful);
                return false;
            }
            true
        });
        // 3. The least-loaded process, then its least-loaded member.
        tasks.sort();
        for t in tasks {
            // Limit: O(processes) per task; a heap if groups reach thousands of processes
            let Some(pid) = self
                .processes
                .iter()
                .min_by(|a, b| {
                    let key = |p: &Process| (p.load(), p.stateless_active_load());
                    key(a.1).partial_cmp(&key(b.1)).expect("finite loads").then(a.0.cmp(b.0))
                })
                .map(|(id, _)| id.clone())
            else {
                return;
            };
            if let Some(n) = self.processes.get_mut(&pid).expect("known").add_to_least_loaded(&t, true, stateful) {
                self.update_active(n);
                self.update_total(n);
            }
        }
    }

    /// findPrevMemberForStandby: the previous active owner, else the least-loaded previous standby
    /// holder, each only below the total quota and on a process without the task.
    fn prev_for_standby(&self, t: &TaskId) -> Option<Member> {
        if let Some(m) = self.active_prev.get(t)
            && !self.processes[&m.process].assigned.contains(t)
            && self.below_total_quota(m)
        {
            return Some(m.clone());
        }
        self.prev_with_least_load(self.standby_prev.get(t), Some(t)).filter(|m| self.below_total_quota(m))
    }

    /// assignStandby (without rack awareness).
    fn assign_standby(&mut self, mut tasks: Vec<TaskId>) {
        tasks.sort_by(|a, b| (b.1, &b.0).cmp(&(a.1, &a.0)));
        let mut rest: Vec<(TaskId, i32)> = vec![];
        for t in tasks {
            for i in 0..self.num_standby {
                if let Some(m) = self.prev_for_standby(&t) {
                    let n = self.processes.get_mut(&m.process).expect("known").add(&m.id, &t, false, true);
                    self.update_total(n);
                    continue;
                }
                rest.push((t.clone(), self.num_standby - i));
                break;
            }
        }
        rest.sort_by(|a, b| b.0.cmp(&a.0));
        for (t, replicas) in rest {
            for i in 0..replicas {
                // assignStandbyToMemberWithLeastLoad: the least-loaded process without the task.
                let pid = self
                    .processes
                    .iter()
                    .filter(|(_, p)| !p.assigned.contains(&t))
                    .min_by(|a, b| a.1.load().partial_cmp(&b.1.load()).expect("finite").then(a.0.cmp(b.0)))
                    .map(|(id, _)| id.clone());
                let n = pid.and_then(|pid| self.processes.get_mut(&pid)?.add_to_least_loaded(&t, false, true));
                match n {
                    Some(n) => self.update_total(n),
                    None => {
                        tracing::warn!(
                            "unable to assign {} of {} standby tasks for task {}_{}: add application instances or threads",
                            replicas - i,
                            self.num_standby,
                            t.0,
                            t.1
                        );
                        break;
                    }
                }
            }
        }
    }
}

/// StickyTaskAssignor.assign.
pub(super) fn assign(subtopologies: &[Subtopology], members: &[MemberSpec], num_standby: i32) -> GroupAssignment {
    let (mut stateful, mut stateless) = (vec![], vec![]);
    let (mut stateful_total, mut active_total, mut tasks_total) = (0, 0, 0);
    for s in subtopologies {
        let ids = (0..s.tasks).map(|p| (s.id.to_string(), p));
        if s.stateful {
            stateful.extend(ids)
        } else {
            stateless.extend(ids)
        }
        tasks_total += s.tasks;
        active_total += s.tasks;
        if s.stateful {
            stateful_total += s.tasks;
            tasks_total += s.tasks * num_standby;
        }
    }
    let n = members.len() as i32;
    let mut st = State {
        processes: BTreeMap::new(),
        active_prev: BTreeMap::new(),
        standby_prev: BTreeMap::new(),
        num_standby,
        stateful_active_total: stateful_total,
        active_total,
        tasks_total,
        stateful_capacity: n,
        active_capacity: n,
        tasks_capacity: n,
        stateful_per_member: per_member(stateful_total, n),
        active_per_member: per_member(active_total, n),
        tasks_per_member: per_member(tasks_total, n),
    };
    // Standby candidates: (member, held as standby/warm-up, offset sum) per task.
    let mut candidates: BTreeMap<TaskId, Vec<(Member, bool, i64)>> = BTreeMap::new();
    for m in members {
        let member = Member { process: m.process_id.to_string(), id: m.member_id.to_string() };
        let p = st.processes.entry(m.process_id.to_string()).or_default();
        p.member_counts.insert(m.member_id.to_string(), 0);
        p.capacity += 1;
        for (sub, ps) in m.active {
            for p in ps {
                st.active_prev.insert((sub.clone(), *p), member.clone());
            }
        }
        let mut held = BTreeSet::new();
        for (sub, ps) in m.standby.iter().chain(m.warmup) {
            for p in ps {
                let t = (sub.clone(), *p);
                let offset = m.task_offsets.get(&t).copied().unwrap_or(0);
                held.insert(t.clone());
                candidates.entry(t).or_default().push((member.clone(), true, offset));
            }
        }
        for (t, offset) in m.task_offsets.iter().filter(|(t, _)| !held.contains(*t)) {
            candidates.entry(t.clone()).or_default().push((member.clone(), false, *offset));
        }
    }
    for (t, mut c) in candidates {
        // STANDBY_CANDIDATE_ORDER: held ones first, then the most caught-up (stable sort).
        c.sort_by(|a, b| b.1.cmp(&a.1).then(b.2.cmp(&a.2)));
        st.standby_prev.insert(t, c.into_iter().map(|(m, ..)| m).collect());
    }
    st.assign_active(stateful.clone(), true);
    st.assign_active(stateless, false);
    if num_standby > 0 {
        st.assign_standby(stateful);
    }
    let compact = |ts: Option<&BTreeSet<TaskId>>| {
        let mut out = Tasks::new();
        for (sub, p) in ts.into_iter().flatten() {
            out.entry(sub.clone()).or_default().insert(*p);
        }
        out
    };
    members
        .iter()
        .map(|m| {
            let p = &st.processes[m.process_id];
            (m.member_id.to_string(), (compact(p.active.get(m.member_id)), compact(p.standby.get(m.member_id))))
        })
        .collect()
}
