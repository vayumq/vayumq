// SPDX-License-Identifier: AGPL-3.0-only
// Copyright (c) 2026 Cubiconix Technologies Private Limited

//! Ported from Kafka's group-coordinator tests (streams/CurrentAssignmentBuilderTest.java,
//! streams/assignor/StickyTaskAssignorTest.java, streams/topics/*Test.java,
//! streams/StreamsGroupTest.java); each test names the one it follows. Kafka's tests that are
//! parameterized over the task role loop over `ROLES` here.

use super::*;
use crate::group::task_assignor as ta;

const S1: &str = "subtopology1";
const S2: &str = "subtopology2";
const PROCESS: &str = "process_id";

#[derive(Clone, Copy, Debug)]
enum Role {
    Active,
    Standby,
    Warmup,
}

const ROLES: [Role; 3] = [Role::Active, Role::Standby, Role::Warmup];

fn mk(entries: &[(&str, &[i32])]) -> Tasks {
    entries
        .iter()
        .filter(|(_, ps)| !ps.is_empty())
        .map(|(s, ps)| (s.to_string(), ps.iter().copied().collect()))
        .collect()
}

/// mkTasksTuple.
fn tuple(role: Role, t: Tasks) -> TasksTuple {
    let mut out = TasksTuple::default();
    match role {
        Role::Active => out.active = t,
        Role::Standby => out.standby = t,
        Role::Warmup => out.warmup = t,
    }
    out
}

/// mkTasksTupleWithCommonEpoch.
fn epochs(role: Role, epoch: i32, t: Tasks) -> Assigned {
    let mut out = Assigned::default();
    match role {
        Role::Active => out.active = with_epoch(&t, epoch),
        Role::Standby => out.standby = t,
        Role::Warmup => out.warmup = t,
    }
    out
}

fn member(state: MemberState, process: &str, epoch: i32, prev: i32, assigned: Assigned, revoking: Assigned) -> Member {
    Member { state, process_id: process.into(), epoch, prev_epoch: prev, assigned, revoking, ..Member::default() }
}

/// CurrentAssignmentBuilder with fixed holders: the active owner's process and the processes
/// holding the task as standby / warm-up.
fn build(
    m: &Member,
    target_epoch: i32,
    target: &TasksTuple,
    active: impl Fn(&str, i32) -> Option<String>,
    standby: impl Fn(&str, i32) -> BTreeSet<String>,
    warmup: impl Fn(&str, i32) -> BTreeSet<String>,
    owned: Option<&TasksTuple>,
) -> Member {
    let owners = Owners { active: &active, standby: &standby, warmup: &warmup };
    reconcile(m, target_epoch, target, &owners, owned)
}

fn none(_: &str, _: i32) -> BTreeSet<String> {
    BTreeSet::new()
}

fn here(_: &str, _: i32) -> BTreeSet<String> {
    [PROCESS.to_string()].into()
}

fn mine(_: &str, _: i32) -> Option<String> {
    Some(PROCESS.into())
}

fn free(_: &str, _: i32) -> Option<String> {
    None
}

#[test]
fn stable_to_stable() {
    // testStableToStable
    for role in ROLES {
        let t = mk(&[(S1, &[1, 2]), (S2, &[3, 4])]);
        let m = member(MemberState::Stable, PROCESS, 10, 10, epochs(role, 10, t.clone()), Assigned::default());
        let got = build(&m, 11, &tuple(role, t.clone()), mine, none, none, None);
        let want = member(MemberState::Stable, PROCESS, 11, 10, epochs(role, 10, t), Assigned::default());
        assert_eq!(got, want, "{role:?}");
    }
}

#[test]
fn stable_to_stable_at_target_epoch() {
    // testStableToStableAtTargetEpoch
    for role in ROLES {
        let t = mk(&[(S1, &[1, 2]), (S2, &[3, 4])]);
        let m = member(MemberState::Stable, PROCESS, 10, 10, epochs(role, 10, t.clone()), Assigned::default());
        assert_eq!(build(&m, 10, &tuple(role, t), mine, none, none, None), m, "{role:?}");
    }
}

#[test]
fn stable_to_stable_with_new_tasks() {
    // testStableToStableWithNewTasks: kept active tasks keep their epochs, new ones get the target's.
    for role in ROLES {
        let mut assigned = epochs(role, 0, mk(&[(S1, &[1, 2]), (S2, &[3, 4])]));
        if let Role::Active = role {
            assigned.active = [(S1.into(), [(1, 9), (2, 8)].into()), (S2.into(), [(3, 9), (4, 8)].into())].into();
        }
        let m = member(MemberState::Stable, PROCESS, 10, 10, assigned, Assigned::default());
        let target = tuple(role, mk(&[(S1, &[1, 2, 4]), (S2, &[3, 4, 7])]));
        let got = build(&m, 11, &target, free, none, none, None);
        let mut want_assigned = epochs(role, 0, mk(&[(S1, &[1, 2, 4]), (S2, &[3, 4, 7])]));
        if let Role::Active = role {
            want_assigned.active =
                [(S1.into(), [(1, 9), (2, 8), (4, 11)].into()), (S2.into(), [(3, 9), (4, 8), (7, 11)].into())].into();
        }
        assert_eq!(got, member(MemberState::Stable, PROCESS, 11, 10, want_assigned, Assigned::default()), "{role:?}");
    }
}

#[test]
fn stable_to_unrevoked_tasks() {
    // testStableToUnrevokedTasks
    for role in ROLES {
        let m = member(
            MemberState::Stable,
            PROCESS,
            10,
            10,
            epochs(role, 10, mk(&[(S1, &[1, 2]), (S2, &[3, 4])])),
            Assigned::default(),
        );
        let got = build(&m, 11, &tuple(role, mk(&[(S1, &[2, 3]), (S2, &[4, 5])])), free, none, none, None);
        let want = member(
            MemberState::UnrevokedTasks,
            PROCESS,
            10,
            10,
            epochs(role, 10, mk(&[(S1, &[2]), (S2, &[4])])),
            epochs(role, 10, mk(&[(S1, &[1]), (S2, &[3])])),
        );
        assert_eq!(got, want, "{role:?}");
    }
}

#[test]
fn stable_to_unrevoked_with_empty_assignment() {
    // testStableToUnrevokedWithEmptyAssignment
    for role in ROLES {
        let t = mk(&[(S1, &[1, 2]), (S2, &[3, 4])]);
        let m = member(MemberState::Stable, PROCESS, 10, 10, epochs(role, 10, t.clone()), Assigned::default());
        let got = build(&m, 11, &TasksTuple::default(), mine, none, none, None);
        let want = member(MemberState::UnrevokedTasks, PROCESS, 10, 10, Assigned::default(), epochs(role, 10, t));
        assert_eq!(got, want, "{role:?}");
    }
}

#[test]
fn stable_to_unreleased_tasks() {
    // testStableToUnreleasedTasks: new tasks still held by this process wait.
    for role in ROLES {
        let t = mk(&[(S1, &[1, 2]), (S2, &[3, 4])]);
        let m = member(MemberState::Stable, PROCESS, 10, 10, epochs(role, 10, t.clone()), Assigned::default());
        let got = build(&m, 11, &tuple(role, mk(&[(S1, &[1, 2, 4]), (S2, &[3, 4, 7])])), mine, none, none, None);
        let want = member(MemberState::UnreleasedTasks, PROCESS, 11, 10, epochs(role, 10, t), Assigned::default());
        assert_eq!(got, want, "{role:?}");
    }
}

#[test]
fn stable_to_unreleased_with_owned_tasks_not_having_revoked_tasks() {
    // testStableToUnreleasedTasksWithOwnedTasksNotHavingRevokedTasks
    for role in ROLES {
        let m = member(
            MemberState::Stable,
            PROCESS,
            10,
            10,
            epochs(role, 10, mk(&[(S1, &[1, 2]), (S2, &[3, 4])])),
            Assigned::default(),
        );
        let target = tuple(role, mk(&[(S1, &[1, 2]), (S2, &[3, 5])]));
        let active = |s: &str, _: i32| (s == S2).then(|| PROCESS.to_string());
        let got = build(&m, 11, &target, active, none, none, Some(&tuple(role, Tasks::new())));
        let want = member(
            MemberState::UnreleasedTasks,
            PROCESS,
            11,
            10,
            epochs(role, 10, mk(&[(S1, &[1, 2]), (S2, &[3])])),
            Assigned::default(),
        );
        assert_eq!(got, want, "{role:?}");
    }
}

#[test]
fn unrevoked_tasks_to_stable() {
    // testUnrevokedTasksToStable
    for role in ROLES {
        let kept = mk(&[(S1, &[2, 3]), (S2, &[5, 6])]);
        let m = member(
            MemberState::UnrevokedTasks,
            PROCESS,
            10,
            10,
            epochs(role, 10, kept.clone()),
            epochs(role, 10, mk(&[(S1, &[1]), (S2, &[4])])),
        );
        let owned = tuple(role, kept.clone());
        let got = build(&m, 11, &tuple(role, kept.clone()), free, none, none, Some(&owned));
        assert_eq!(
            got,
            member(MemberState::Stable, PROCESS, 11, 10, epochs(role, 10, kept), Assigned::default()),
            "{role:?}"
        );
    }
}

#[test]
fn remains_in_unrevoked_tasks() {
    // testRemainsInUnrevokedTasks: until the member stops reporting a revoked task.
    for role in ROLES {
        let m = member(
            MemberState::UnrevokedTasks,
            PROCESS,
            10,
            10,
            epochs(role, 10, mk(&[(S1, &[2, 3]), (S2, &[5, 6])])),
            epochs(role, 10, mk(&[(S1, &[1]), (S2, &[4])])),
        );
        let target = tuple(role, mk(&[(S1, &[3]), (S2, &[6])]));
        assert_eq!(build(&m, 12, &target, free, none, none, None), m);
        let owned = tuple(role, mk(&[(S1, &[1, 2, 3]), (S2, &[5, 6])]));
        assert_eq!(build(&m, 12, &target, free, none, none, Some(&owned)), m);
        let owned = tuple(role, mk(&[(S1, &[2, 3]), (S2, &[4, 5, 6])]));
        assert_eq!(build(&m, 12, &target, free, none, none, Some(&owned)), m, "{role:?}");
    }
}

#[test]
fn unrevoked_tasks_to_unrevoked_tasks() {
    // testUnrevokedTasksToUnrevokedTasks
    for role in ROLES {
        let m = member(
            MemberState::UnrevokedTasks,
            PROCESS,
            10,
            10,
            epochs(role, 10, mk(&[(S1, &[2, 3]), (S2, &[5, 6])])),
            epochs(role, 10, mk(&[(S1, &[1]), (S2, &[4])])),
        );
        let owned = tuple(role, mk(&[(S1, &[2, 3]), (S2, &[5, 6])]));
        let got = build(&m, 12, &tuple(role, mk(&[(S1, &[3]), (S2, &[6])])), free, none, none, Some(&owned));
        let want = member(
            MemberState::UnrevokedTasks,
            PROCESS,
            11,
            10,
            epochs(role, 10, mk(&[(S1, &[3]), (S2, &[6])])),
            epochs(role, 10, mk(&[(S1, &[2]), (S2, &[5])])),
        );
        assert_eq!(got, want, "{role:?}");
    }
}

#[test]
fn unrevoked_tasks_to_unreleased_tasks() {
    // testUnrevokedTasksToUnreleasedTasks
    for role in ROLES {
        let kept = mk(&[(S1, &[2, 3]), (S2, &[5, 6])]);
        let m = member(
            MemberState::UnrevokedTasks,
            PROCESS,
            11,
            10,
            epochs(role, 11, kept.clone()),
            epochs(role, 11, mk(&[(S1, &[1]), (S2, &[4])])),
        );
        let target = tuple(role, mk(&[(S1, &[2, 3, 4]), (S2, &[5, 6, 7])]));
        let got = build(&m, 11, &target, mine, none, none, Some(&tuple(role, kept.clone())));
        let want = member(MemberState::UnreleasedTasks, PROCESS, 11, 11, epochs(role, 11, kept), Assigned::default());
        assert_eq!(got, want, "{role:?}");
    }
}

#[test]
fn unreleased_tasks_to_stable() {
    // testUnreleasedTasksToStable: holders on another process do not block.
    for role in ROLES {
        let t = mk(&[(S1, &[2, 3]), (S2, &[5, 6])]);
        let m =
            member(MemberState::UnreleasedTasks, "process1", 11, 11, epochs(role, 11, t.clone()), Assigned::default());
        let got = build(&m, 12, &tuple(role, t.clone()), mine, here, here, None);
        assert_eq!(
            got,
            member(MemberState::Stable, "process1", 12, 11, epochs(role, 11, t), Assigned::default()),
            "{role:?}"
        );
    }
}

#[test]
fn unreleased_tasks_to_stable_with_new_tasks() {
    // testUnreleasedTasksToStableWithNewTasks
    for role in ROLES {
        let m = member(
            MemberState::UnreleasedTasks,
            "process1",
            11,
            11,
            epochs(role, 11, mk(&[(S1, &[2, 3]), (S2, &[5, 6])])),
            Assigned::default(),
        );
        let all = mk(&[(S1, &[2, 3, 4]), (S2, &[5, 6, 7])]);
        let got = build(&m, 11, &tuple(role, all.clone()), free, none, none, None);
        assert_eq!(
            got,
            member(MemberState::Stable, "process1", 11, 11, epochs(role, 11, all), Assigned::default()),
            "{role:?}"
        );
    }
}

#[test]
fn unreleased_tasks_to_unreleased_tasks() {
    // testUnreleasedTasksToUnreleasedTasks
    for role in ROLES {
        let m = member(
            MemberState::UnreleasedTasks,
            PROCESS,
            11,
            11,
            epochs(role, 11, mk(&[(S1, &[2, 3]), (S2, &[5, 6])])),
            Assigned::default(),
        );
        let target = tuple(role, mk(&[(S1, &[2, 3, 4]), (S2, &[5, 6, 7])]));
        assert_eq!(build(&m, 11, &target, mine, here, here, None), m, "{role:?}");
    }
}

#[test]
fn unreleased_tasks_to_unreleased_tasks_other_unreleased_task_role() {
    // testUnreleasedTasksToUnreleasedTasksOtherUnreleasedTaskRole
    for role in ROLES {
        let m = member(
            MemberState::UnreleasedTasks,
            PROCESS,
            11,
            11,
            epochs(role, 11, mk(&[(S1, &[2, 3]), (S2, &[5, 6])])),
            Assigned::default(),
        );
        let target = tuple(role, mk(&[(S1, &[2, 3, 4]), (S2, &[5, 6, 7])]));
        let standby = move |s: &str, p: i32| if let Role::Standby = role { none(s, p) } else { here(s, p) };
        let warmup = move |s: &str, p: i32| if let Role::Standby = role { here(s, p) } else { none(s, p) };
        assert_eq!(build(&m, 11, &target, free, standby, warmup, None), m, "{role:?}");
    }
}

#[test]
fn unreleased_tasks_to_unreleased_tasks_any_active_owner() {
    // testUnreleasedTasksToUnreleasedTasksAnyActiveOwner
    let m = member(
        MemberState::UnreleasedTasks,
        PROCESS,
        11,
        11,
        epochs(Role::Active, 11, mk(&[(S1, &[2, 3]), (S2, &[5, 6])])),
        Assigned::default(),
    );
    let target = tuple(Role::Active, mk(&[(S1, &[2, 3, 4]), (S2, &[5, 6, 7])]));
    let active = |s: &str, p: i32| (s == S1 && p == 4).then(|| "anyOtherProcess".to_string());
    let want = member(
        MemberState::UnreleasedTasks,
        PROCESS,
        11,
        11,
        epochs(Role::Active, 11, mk(&[(S1, &[2, 3]), (S2, &[5, 6, 7])])),
        Assigned::default(),
    );
    assert_eq!(build(&m, 11, &target, active, none, none, None), want);
}

#[test]
fn unreleased_tasks_to_unrevoked_tasks() {
    // testUnreleasedTasksToUnrevokedTasks
    for role in ROLES {
        let m = member(
            MemberState::UnreleasedTasks,
            "process1",
            11,
            11,
            epochs(role, 11, mk(&[(S1, &[2, 3]), (S2, &[5, 6])])),
            epochs(role, 11, mk(&[(S1, &[4]), (S2, &[7])])),
        );
        let got = build(&m, 12, &tuple(role, mk(&[(S1, &[3]), (S2, &[6])])), mine, none, none, None);
        let want = member(
            MemberState::UnrevokedTasks,
            "process1",
            11,
            11,
            epochs(role, 11, mk(&[(S1, &[3]), (S2, &[6])])),
            epochs(role, 11, mk(&[(S1, &[2]), (S2, &[5])])),
        );
        assert_eq!(got, want, "{role:?}");
    }
}

#[test]
fn standby_promoted_to_active_when_active_is_released() {
    // testStandbyPromotedToActiveWhenActiveIsReleased
    let m =
        member(MemberState::Stable, PROCESS, 10, 10, epochs(Role::Standby, 10, mk(&[(S1, &[0])])), Assigned::default());
    let got = build(&m, 11, &tuple(Role::Active, mk(&[(S1, &[0])])), free, here, none, None);
    let want =
        member(MemberState::Stable, PROCESS, 11, 10, epochs(Role::Active, 11, mk(&[(S1, &[0])])), Assigned::default());
    assert_eq!(got, want);
}

#[test]
fn standby_promotion_holds_standby_while_active_owned_by_another_member() {
    // testStandbyPromotionHoldsStandbyWhileActiveOwnedByAnotherMember
    let m =
        member(MemberState::Stable, PROCESS, 10, 10, epochs(Role::Standby, 10, mk(&[(S1, &[0])])), Assigned::default());
    let other = |_: &str, _: i32| Some("other_process_id".to_string());
    let got = build(&m, 11, &tuple(Role::Active, mk(&[(S1, &[0])])), other, here, none, None);
    let want = member(
        MemberState::UnreleasedTasks,
        PROCESS,
        11,
        10,
        epochs(Role::Standby, 10, mk(&[(S1, &[0])])),
        Assigned::default(),
    );
    assert_eq!(got, want);
}

#[test]
fn active_not_granted_while_another_member_on_same_process_holds_standby() {
    // testActiveNotGrantedWhileAnotherMemberOnSameProcessHoldsStandby
    let m = member(MemberState::Stable, PROCESS, 10, 10, Assigned::default(), Assigned::default());
    let got = build(&m, 11, &tuple(Role::Active, mk(&[(S1, &[0])])), free, here, none, None);
    assert_eq!(got, member(MemberState::UnreleasedTasks, PROCESS, 11, 10, Assigned::default(), Assigned::default()));
}

#[test]
fn active_demoted_to_standby_in_place() {
    // testActiveDemotedToStandbyInPlace, then testActiveDemotionCompletesWhenRevocationIsAcknowledged
    let m =
        member(MemberState::Stable, PROCESS, 10, 10, epochs(Role::Active, 10, mk(&[(S1, &[0])])), Assigned::default());
    let target = tuple(Role::Standby, mk(&[(S1, &[0])]));
    let got = build(&m, 11, &target, mine, none, none, None);
    let want = member(
        MemberState::UnrevokedTasks,
        PROCESS,
        10,
        10,
        epochs(Role::Standby, 10, mk(&[(S1, &[0])])),
        epochs(Role::Active, 10, mk(&[(S1, &[0])])),
    );
    assert_eq!(got, want);
    let done = build(&got, 11, &target, mine, here, none, Some(&target));
    let want =
        member(MemberState::Stable, PROCESS, 11, 10, epochs(Role::Standby, 10, mk(&[(S1, &[0])])), Assigned::default());
    assert_eq!(done, want);
}

#[test]
fn standby_converted_to_warmup_in_place() {
    // testStandbyConvertedToWarmupInPlace
    let m =
        member(MemberState::Stable, PROCESS, 10, 10, epochs(Role::Standby, 10, mk(&[(S1, &[0])])), Assigned::default());
    let got = build(&m, 11, &tuple(Role::Warmup, mk(&[(S1, &[0])])), free, here, none, None);
    let want =
        member(MemberState::Stable, PROCESS, 11, 10, epochs(Role::Warmup, 10, mk(&[(S1, &[0])])), Assigned::default());
    assert_eq!(got, want);
}

// --- StickyTaskAssignorTest -------------------------------------------------------------

struct Spec {
    id: &'static str,
    process: &'static str,
    active: Tasks,
    standby: Tasks,
    warmup: Tasks,
    offsets: BTreeMap<TaskId, i64>,
}

fn spec(id: &'static str, process: &'static str) -> Spec {
    Spec { id, process, active: Tasks::new(), standby: Tasks::new(), warmup: Tasks::new(), offsets: BTreeMap::new() }
}

fn assign(members: &[Spec], subs: &[(&str, i32, bool)], standby: i32) -> ta::GroupAssignment {
    let subtopologies: Vec<ta::Subtopology> =
        subs.iter().map(|(id, tasks, stateful)| ta::Subtopology { id, tasks: *tasks, stateful: *stateful }).collect();
    let specs: Vec<ta::MemberSpec> = members
        .iter()
        .map(|m| ta::MemberSpec {
            member_id: m.id,
            process_id: m.process,
            active: &m.active,
            standby: &m.standby,
            warmup: &m.warmup,
            task_offsets: &m.offsets,
        })
        .collect();
    ta::assign(&subtopologies, &specs, standby)
}

fn count(t: &Tasks) -> usize {
    t.values().map(BTreeSet::len).sum()
}

fn merged<'a>(ts: impl Iterator<Item = &'a Tasks>) -> Tasks {
    let mut out = Tasks::new();
    for t in ts {
        for (s, ps) in t {
            out.entry(s.clone()).or_default().extend(ps);
        }
    }
    out
}

#[test]
fn should_assign_one_active_task_to_each_process_when_task_count_same_as_process_count() {
    // shouldAssignOneActiveTaskToEachProcessWhenTaskCountSameAsProcessCount
    let r = assign(
        &[spec("member1", "process1"), spec("member2", "process2"), spec("member3", "process3")],
        &[("s", 3, false)],
        0,
    );
    for m in ["member1", "member2", "member3"] {
        assert_eq!(count(&r[m].0), 1);
    }
    assert_eq!(merged(r.values().map(|a| &a.0)), mk(&[("s", &[0, 1, 2])]));
}

#[test]
fn should_assign_topic_group_id_evenly_across_clients_with_standby_tasks() {
    // shouldAssignTopicGroupIdEvenlyAcrossClientsWithNoStandByTasks / ...WithStandByTasks
    let members: Vec<Spec> = [("m11", "p1"), ("m12", "p1"), ("m21", "p2"), ("m22", "p2"), ("m31", "p3"), ("m32", "p3")]
        .into_iter()
        .map(|(m, p)| spec(m, p))
        .collect();
    for standby in [0, 1] {
        let r = assign(&members, &[("s1", 3, standby > 0), ("s2", 3, standby > 0)], standby);
        for a in r.values() {
            assert_eq!(count(&a.0), 1);
        }
        assert_eq!(merged(r.values().map(|a| &a.0)), mk(&[("s1", &[0, 1, 2]), ("s2", &[0, 1, 2])]));
        if standby > 0 {
            assert_eq!(merged(r.values().map(|a| &a.1)), mk(&[("s1", &[0, 1, 2]), ("s2", &[0, 1, 2])]));
        }
    }
}

#[test]
fn should_not_migrate_active_task_to_other_process() {
    // shouldNotMigrateActiveTaskToOtherProcess
    let mut m1 = spec("member1", "process1");
    m1.active = mk(&[("s", &[0])]);
    let mut m2 = spec("member2", "process2");
    m2.active = mk(&[("s", &[1])]);
    let r = assign(&[m1, m2], &[("s", 3, false)], 0);
    assert!(r["member1"].0["s"].contains(&0));
    assert!(r["member2"].0["s"].contains(&1));
    assert_eq!(count(&r["member1"].0) + count(&r["member2"].0), 3);
}

#[test]
fn should_migrate_active_tasks_to_new_process_without_changing_all_assignments() {
    // shouldMigrateActiveTasksToNewProcessWithoutChangingAllAssignments
    let mut m1 = spec("member1", "process1");
    m1.active = mk(&[("s", &[0, 2])]);
    let mut m2 = spec("member2", "process2");
    m2.active = mk(&[("s", &[1])]);
    let r = assign(&[m1, m2, spec("member3", "process3")], &[("s", 3, false)], 0);
    assert_eq!(r["member2"].0, mk(&[("s", &[1])]));
    assert_eq!(count(&r["member1"].0), 1);
    assert_eq!(count(&r["member3"].0), 1);
    assert!(r["member1"].0["s"].is_subset(&[0, 2].into()));
}

#[test]
fn should_assign_based_on_capacity() {
    // shouldAssignBasedOnCapacity
    let r = assign(
        &[spec("member1", "process1"), spec("member2_1", "process2"), spec("member2_2", "process2")],
        &[("s", 3, false)],
        0,
    );
    for m in ["member1", "member2_1", "member2_2"] {
        assert_eq!(count(&r[m].0), 1);
    }
}

#[test]
fn should_assign_tasks_to_client_with_previous_standby_tasks() {
    // shouldAssignTasksToClientWithPreviousStandbyTasks (and ...WithPreviousWarmupTasks)
    let mut m1 = spec("member1", "process1");
    m1.standby = mk(&[("s", &[2])]);
    let mut m2 = spec("member2", "process2");
    m2.warmup = mk(&[("s", &[1])]);
    let mut m3 = spec("member3", "process3");
    m3.standby = mk(&[("s", &[0])]);
    let r = assign(&[m1, m2, m3], &[("s", 3, false)], 0);
    assert_eq!(r["member1"].0, mk(&[("s", &[2])]));
    assert_eq!(r["member2"].0, mk(&[("s", &[1])]));
    assert_eq!(r["member3"].0, mk(&[("s", &[0])]));
}

#[test]
fn should_assign_standby_tasks_to_different_client_than_corresponding_active_task() {
    // shouldAssignStandbyTasksToDifferentClientThanCorrespondingActiveTaskIsAssignedTo
    let members: Vec<Spec> = (0..4)
        .map(|i| {
            let ids =
                [("member1", "process1"), ("member2", "process2"), ("member3", "process3"), ("member4", "process4")];
            let mut m = spec(ids[i].0, ids[i].1);
            m.active = mk(&[("s", &[i as i32])]);
            m
        })
        .collect();
    let r = assign(&members, &[("s", 4, true)], 1);
    for (i, m) in ["member1", "member2", "member3", "member4"].iter().enumerate() {
        assert_eq!(r[*m].0, mk(&[("s", &[i as i32])]), "sticky active");
        assert!(!has(&r[*m].1, "s", i as i32));
        assert!(count(&r[*m].1) <= 2);
    }
    assert_eq!(merged(r.values().map(|a| &a.1)), mk(&[("s", &[0, 1, 2, 3])]));
}

#[test]
fn should_assign_multiple_replicas_of_standby_task() {
    // shouldAssignMultipleReplicasOfStandbyTask
    let members: Vec<Spec> = [("member1", "process1", 0), ("member2", "process2", 1), ("member3", "process3", 2)]
        .into_iter()
        .map(|(m, p, t)| {
            let mut s = spec(m, p);
            s.active = mk(&[("s", &[t])]);
            s
        })
        .collect();
    let r = assign(&members, &[("s", 3, true)], 2);
    assert_eq!(r["member1"].1, mk(&[("s", &[1, 2])]));
    assert_eq!(r["member2"].1, mk(&[("s", &[0, 2])]));
    assert_eq!(r["member3"].1, mk(&[("s", &[0, 1])]));
}

#[test]
fn should_not_assign_standby_task_replicas_when_no_client_available() {
    // shouldNotAssignStandbyTaskReplicasWhenNoClientAvailableWithoutHavingTheTaskAssigned
    let r = assign(&[spec("member1", "process1")], &[("s", 1, true)], 1);
    assert!(r["member1"].1.is_empty());
    assert_eq!(r["member1"].0, mk(&[("s", &[0])]));
}

#[test]
fn should_balance_stateful_and_stateless_active_tasks_independently() {
    // shouldBalanceStatefulAndStatelessActiveTasksIndependently
    let r = assign(
        &[spec("member1", "process1"), spec("member2", "process2"), spec("member3", "process3")],
        &[("stateful", 4, true), ("stateless", 4, false)],
        0,
    );
    for sub in ["stateful", "stateless"] {
        let mut counts: Vec<usize> = r.values().map(|a| a.0.get(sub).map_or(0, BTreeSet::len)).collect();
        counts.sort();
        assert_eq!(counts, [1, 1, 2], "{sub}");
    }
}

#[test]
fn should_keep_each_flavor_sticky_only_within_its_own_quota_when_scaling_up() {
    // shouldKeepEachFlavorStickyOnlyWithinItsOwnQuotaWhenScalingUp
    let mut m1 = spec("member1", "process1");
    m1.active = mk(&[("stateless", &[0, 1, 2, 3])]);
    let mut m2 = spec("member2", "process2");
    m2.active = mk(&[("stateful", &[0, 1, 2, 3])]);
    let r = assign(&[m1, m2, spec("member3", "process3")], &[("stateful", 4, true), ("stateless", 4, false)], 0);
    assert_eq!(r["member2"].0["stateful"], [0, 1].into());
    assert_eq!(r["member1"].0["stateful"].len(), 1);
    assert_eq!(r["member3"].0["stateful"].len(), 1);
    assert_eq!(r["member1"].0["stateless"], [0, 1].into());
    assert_eq!(r["member2"].0["stateless"], [3].into());
    assert_eq!(r["member3"].0["stateless"], [2].into());
}

#[test]
fn should_not_let_stateful_and_stateless_quotas_add_up_beyond_the_active_quota() {
    // shouldNotLetStatefulAndStatelessQuotasAddUpBeyondTheActiveQuota
    let mut m1 = spec("member1", "process1");
    m1.active = mk(&[("stateful", &[0, 1, 2]), ("stateless", &[0, 1, 2])]);
    let r = assign(&[m1, spec("member2", "process2")], &[("stateful", 3, true), ("stateless", 3, false)], 0);
    assert_eq!(r["member1"].0, mk(&[("stateful", &[0, 1]), ("stateless", &[0])]));
    assert_eq!(r["member2"].0, mk(&[("stateful", &[2]), ("stateless", &[1, 2])]));
}

#[test]
fn should_balance_both_flavors_across_members_of_processes_with_different_capacity() {
    // shouldBalanceBothFlavorsAcrossMembersOfProcessesWithDifferentCapacity
    let r = assign(
        &[spec("member1_1", "process1"), spec("member1_2", "process1"), spec("member2", "process2")],
        &[("stateful", 3, true), ("stateless", 3, false)],
        0,
    );
    for a in r.values() {
        assert_eq!(a.0["stateful"].len(), 1);
        assert_eq!(a.0["stateless"].len(), 1);
    }
}

#[test]
fn should_return_its_own_output_when_reassigning_with_unchanged_members() {
    // shouldReturnItsOwnOutputWhenReassigningWithUnchangedMembers
    let subs = [("a", 5, true), ("b", 3, false)];
    let mut members: Vec<Spec> =
        [("m1", "p1"), ("m2", "p1"), ("m3", "p2"), ("m4", "p3")].into_iter().map(|(m, p)| spec(m, p)).collect();
    let first = assign(&members, &subs, 1);
    for m in &mut members {
        m.active = first[m.id].0.clone();
        m.standby = first[m.id].1.clone();
    }
    assert_eq!(assign(&members, &subs, 1), first);
}

// --- topics/ (RepartitionTopicsTest, CopartitionedTopicsEnforcerTest, InternalTopicManagerTest) --

fn topics(list: &[(&str, i32)]) -> Topics {
    Topics::new(
        list.iter()
            .map(|(n, p)| crate::data::TopicInfo { name: n.to_string(), id: Uuid::new_v4(), partitions: *p })
            .collect(),
    )
}

fn info(name: &str, partitions: i32) -> TopicInfo {
    TopicInfo { name: name.into(), partitions, ..TopicInfo::default() }
}

/// Two subtopologies: s1 reads `source` and writes `repartition`, s2 reads `repartition` and has
/// a changelog.
fn word_count() -> Topology {
    let s1 = Subtopology {
        source_topics: vec!["source".into()],
        repartition_sink_topics: vec!["repartition".into()],
        ..Default::default()
    };
    let s2 = Subtopology {
        repartition_source_topics: vec![info("repartition", 0)],
        state_changelog_topics: vec![info("changelog", 0)],
        ..Default::default()
    };
    Topology { epoch: 0, subtopologies: [("0".to_string(), s1), ("1".to_string(), s2)].into() }
}

#[test]
fn should_report_missing_source_topics() {
    // InternalTopicManagerTest: missing source topics are a MISSING_SOURCE_TOPICS status.
    let c = configure(&word_count(), &topics(&[])).unwrap();
    assert_eq!(c.status, Some((MISSING_SOURCE_TOPICS, "Source topics source are missing.".into())));
    assert!(!c.ready());
}

#[test]
fn should_compute_internal_topics_to_create() {
    // InternalTopicManagerTest.testShouldReturnMissingInternalTopics, RepartitionTopicsTest,
    // ChangelogTopicsTest: repartition and changelog topics get the source topic's partitions.
    let c = configure(&word_count(), &topics(&[("source", 4)])).unwrap();
    assert_eq!(c.status.as_ref().unwrap().0, MISSING_INTERNAL_TOPICS);
    assert_eq!(c.to_create.keys().collect::<Vec<_>>(), ["changelog", "repartition"]);
    assert!(c.to_create.values().all(|i| i.partitions == 4));
    let ready = configure(&word_count(), &topics(&[("source", 4), ("repartition", 4), ("changelog", 4)])).unwrap();
    assert!(ready.ready());
    let subs = ready.subtopologies.unwrap();
    assert_eq!((subs["0"].tasks, subs["1"].tasks), (4, 4));
}

#[test]
fn should_report_incorrectly_partitioned_internal_topic() {
    // InternalTopicManagerTest: an existing internal topic with another partition count.
    let c = configure(&word_count(), &topics(&[("source", 4), ("repartition", 2), ("changelog", 4)])).unwrap();
    assert_eq!(c.status.unwrap().0, INCORRECTLY_PARTITIONED_TOPICS);
}

#[test]
fn should_throw_on_repartition_source_never_used_as_sink() {
    // RepartitionTopicsTest.shouldThrowStreamsMissingSourceTopicsExceptionIfMissingSourceTopics
    // / ...IfPartitionCountCannotBeComputedForAllRepartitionTopics
    let mut t = word_count();
    t.subtopologies.get_mut("0").unwrap().repartition_sink_topics.clear();
    let e = configure(&t, &topics(&[("source", 4)])).unwrap_err();
    assert_eq!(e.0, STREAMS_INVALID_TOPOLOGY);
}

#[test]
fn should_use_fixed_repartition_partition_count() {
    // RepartitionTopicsTest.shouldSetupRepartitionTopics with a fixed count.
    let mut t = word_count();
    t.subtopologies.get_mut("1").unwrap().repartition_source_topics[0].partitions = 6;
    let c = configure(&t, &topics(&[("source", 4)])).unwrap();
    assert_eq!(c.to_create["repartition"].partitions, 6);
    assert_eq!(c.to_create["changelog"].partitions, 6);
}

#[test]
fn copartitioned_topics_must_have_the_same_partitions() {
    // CopartitionedTopicsEnforcerTest.shouldThrowTopologyExceptionIfPartitionCountsForCoPartitionedTopicsDontMatch
    // and shouldSetNumPartitionsToMaximumPartitionsWhenAllTopicsAreRepartitionTopics
    let (fixed, flexible) = (BTreeSet::new(), BTreeSet::from(["r1".to_string(), "r2".to_string()]));
    let group: BTreeSet<String> = ["a".to_string(), "b".to_string()].into();
    let counts = |n: &str| match n {
        "a" => Some(2),
        "b" => Some(3),
        "r1" => Some(1),
        "r2" => Some(5),
        _ => None,
    };
    assert!(matches!(
        enforce_copartitioning(&group, &fixed, &flexible, &counts),
        Err(Fail::Status(INCORRECTLY_PARTITIONED_TOPICS, _))
    ));
    let group: BTreeSet<String> = ["r1".to_string(), "r2".to_string()].into();
    let got = enforce_copartitioning(&group, &fixed, &flexible, &counts).ok().unwrap();
    assert_eq!(got, BTreeMap::from([("r1".to_string(), 5), ("r2".to_string(), 5)]));
}

// --- the group (StreamsGroupTest, GroupMetadataManagerTest streams cases) -------------------

fn hb(member: &str, epoch: i32, topology: Option<Topology>, owned: Option<TasksTuple>) -> Heartbeat {
    Heartbeat {
        member_id: member.into(),
        epoch,
        endpoint_epoch: 0,
        instance_id: None,
        rack_id: None,
        rebalance_timeout_ms: if epoch == 0 { 30_000 } else { -1 },
        topology,
        owned,
        process_id: (epoch == 0).then(|| format!("process-{member}")),
        user_endpoint: None,
        client_tags: None,
        task_offsets: None,
        task_end_offsets: None,
        shutdown_application: false,
        client_id: "client".into(),
        client_host: "/127.0.0.1".into(),
    }
}

fn no_delay() -> Config {
    Config { initial_delay_ms: 0, ..Config::default() }
}

fn ready_topics() -> Topics {
    topics(&[("source", 4), ("repartition", 4), ("changelog", 4)])
}

#[test]
fn group_states_follow_topology_and_assignment() {
    // StreamsGroupTest.testGroupState* / testMaybeUpdateGroupState
    let (cfg, now) = (no_delay(), Instant::now());
    let mut g = StreamsGroup::new();
    assert_eq!(g.state(), "Empty");
    let ok = g.heartbeat(hb("m1", 0, Some(word_count()), None), &topics(&[("source", 4)]), &cfg, now).unwrap();
    assert_eq!(g.state(), "NotReady");
    assert_eq!(ok.status.iter().map(|s| s.0).collect::<Vec<_>>(), [MISSING_INTERNAL_TOPICS]);
    assert_eq!(ok.to_create.len(), 2);
    assert_eq!(ok.assignment, Some(TasksTuple::default()));
    // The internal topics appear: the next heartbeat configures the topology and assigns.
    let ok = g.heartbeat(hb("m1", ok.epoch, None, None), &ready_topics(), &cfg, now).unwrap();
    assert!(ok.status.is_empty());
    assert_eq!(g.state(), "Stable");
    let a = ok.assignment.unwrap();
    assert_eq!(a.active, mk(&[("0", &[0, 1, 2, 3]), ("1", &[0, 1, 2, 3])]));
    assert_eq!(ok.epoch, g.epoch);
}

#[test]
fn second_member_takes_tasks_after_the_first_revokes() {
    // GroupMetadataManagerTest.testStreamsGroupHeartbeatFullFlow-like: revoke, then reassign.
    let (cfg, now, t) = (no_delay(), Instant::now(), ready_topics());
    let mut g = StreamsGroup::new();
    let ok1 = g.heartbeat(hb("m1", 0, Some(word_count()), None), &t, &cfg, now).unwrap();
    let all = ok1.assignment.unwrap();
    assert_eq!(count(&all.active), 8);
    let ok2 = g.heartbeat(hb("m2", 0, Some(word_count()), None), &t, &cfg, now).unwrap();
    assert_eq!(g.state(), "Reconciling");
    // m2 waits: every task is still m1's.
    assert_eq!(ok2.assignment, Some(TasksTuple::default()));
    // m1 is asked to revoke half of its tasks.
    let ok1 = g.heartbeat(hb("m1", ok1.epoch, None, Some(all.clone())), &t, &cfg, now).unwrap();
    let kept = ok1.assignment.unwrap();
    assert_eq!(count(&kept.active), 4);
    assert_eq!(g.members["m1"].state, MemberState::UnrevokedTasks);
    // Offsets of a revoking task are still accepted from the old epoch (createAssignmentEpochValidator).
    let check = g.validate_commit("m1", None, ok1.epoch - 1, false, 9);
    assert!(check.is_ok());
    // m1 acknowledges: it reaches the new epoch; m2 then gets the released tasks.
    let ok1 = g.heartbeat(hb("m1", ok1.epoch, None, Some(kept.clone())), &t, &cfg, now).unwrap();
    assert_eq!(ok1.epoch, g.epoch);
    let ok2 = g.heartbeat(hb("m2", ok2.epoch, None, Some(TasksTuple::default())), &t, &cfg, now).unwrap();
    let got = ok2.assignment.unwrap();
    assert_eq!(count(&got.active), 4);
    assert!(got.active.iter().all(|(s, ps)| kept.active.get(s).is_none_or(|k| k.is_disjoint(ps))));
    assert_eq!(g.state(), "Stable");
    // validateOffsetCommit / validateOffsetFetch.
    assert_eq!(g.validate_commit("m2", None, ok2.epoch + 1, false, 9).err(), Some(STALE_MEMBER_EPOCH));
    assert_eq!(g.validate_commit("m2", None, ok2.epoch, false, 8).err(), Some(UNSUPPORTED_VERSION));
    assert_eq!(g.validate_commit("nobody", None, 1, false, 9).err(), Some(UNKNOWN_MEMBER_ID));
    assert!(g.validate_commit("", None, -1, true, 5).unwrap().is_none());
    assert_eq!(g.validate_fetch(Some("m2"), ok2.epoch), Ok(()));
    assert_eq!(g.validate_fetch(Some("m2"), ok2.epoch - 1), Err(STALE_MEMBER_EPOCH));
    assert_eq!(g.validate_fetch(None, -1), Ok(()));
    // A leave gives the tasks back.
    assert_eq!(g.leave("m2", None, LEAVE_EPOCH, false), Ok(LEAVE_EPOCH));
    let ok1 = g.heartbeat(hb("m1", ok1.epoch, None, Some(kept)), &t, &cfg, now).unwrap();
    assert_eq!(count(&ok1.assignment.unwrap().active), 8);
}

#[test]
fn older_epoch_commit_checks_the_tasks_assignment_epoch() {
    // StreamsGroupTest.testValidateOffsetCommit
    let mut g = StreamsGroup::new();
    g.topology = Some(word_count());
    let mut m = Member { epoch: 10, prev_epoch: 9, ..Member::default() };
    m.assigned.active = [("0".to_string(), [(0, 9)].into())].into();
    g.members.insert("m".into(), m);
    let c = g.validate_commit("m", None, 9, false, 9).unwrap().unwrap();
    assert_eq!(c.partition_ok(9, "source", 0), Ok(()));
    assert_eq!(c.partition_ok(8, "source", 0), Err(STALE_MEMBER_EPOCH));
    assert_eq!(c.partition_ok(9, "source", 1), Err(STALE_MEMBER_EPOCH));
    assert_eq!(c.partition_ok(9, "unknown", 0), Err(STALE_MEMBER_EPOCH));
}

#[test]
fn heartbeat_errors() {
    // GroupMetadataManagerTest: fenced epochs, unknown members, topology epoch mismatch.
    let (cfg, now, t) = (no_delay(), Instant::now(), ready_topics());
    let mut g = StreamsGroup::new();
    let ok = g.heartbeat(hb("m1", 0, Some(word_count()), None), &t, &cfg, now).unwrap();
    let e = g.clone().heartbeat(hb("m1", ok.epoch + 1, None, None), &t, &cfg, now).err().unwrap();
    assert_eq!(e.0, FENCED_MEMBER_EPOCH);
    let e = g.clone().heartbeat(hb("x", 3, None, None), &t, &cfg, now).err().unwrap();
    assert_eq!(e.0, UNKNOWN_MEMBER_ID);
    let mut other = word_count();
    other.subtopologies.get_mut("0").unwrap().source_topics.push("extra".into());
    let e = g.clone().heartbeat(hb("m2", 0, Some(other.clone()), None), &t, &cfg, now).err().unwrap();
    assert_eq!(e.0, STREAMS_INVALID_TOPOLOGY_EPOCH);
    other.epoch = 1;
    let e = g.clone().heartbeat(hb("m2", 0, Some(other), None), &t, &cfg, now).err().unwrap();
    assert_eq!(e, (INVALID_REQUEST, "Topology updates are not supported yet.".to_string()));
    // A reported task outside the topology (throwIfRequestContainsInvalidTasks).
    let bad = tuple(Role::Active, mk(&[("0", &[7])]));
    let e = g.clone().heartbeat(hb("m1", ok.epoch, None, Some(bad)), &t, &cfg, now).err().unwrap();
    assert_eq!(e.0, INVALID_REQUEST);
}

#[test]
fn initial_rebalance_delay_holds_the_first_assignment() {
    // GroupMetadataManagerTest.testStreamsInitialRebalanceDelayEmptyDuringDelayAssignsAfterTimer:
    // the joining member gets the group epoch (1) during the delay, and epoch 2 with its tasks after.
    let (cfg, now, t) = (Config::default(), Instant::now(), ready_topics());
    let mut g = StreamsGroup::new();
    let ok = g.heartbeat(hb("m1", 0, Some(word_count()), None), &t, &cfg, now).unwrap();
    assert!(ok.status.iter().any(|s| s.0 == ASSIGNMENT_DELAYED));
    assert_eq!((ok.epoch, ok.assignment), (1, Some(TasksTuple::default())));
    assert_eq!(g.state(), "Assigning");
    // A heartbeat within the delay keeps the member at epoch 1.
    let ok = g.heartbeat(hb("m1", 1, None, Some(TasksTuple::default())), &t, &cfg, now).unwrap();
    assert_eq!(ok.epoch, 1);
    g.tick(now + Duration::from_millis(3_001));
    let ok = g
        .heartbeat(hb("m1", ok.epoch, None, Some(TasksTuple::default())), &t, &cfg, now + Duration::from_secs(4))
        .unwrap();
    assert_eq!(ok.epoch, 2);
    assert_eq!(count(&ok.assignment.unwrap().active), 8);
}

#[test]
fn session_expiry_and_static_leave() {
    // GroupMetadataManagerTest.testStreamsSessionTimeoutExpiration / testStreamsStaticMemberLeave
    let (cfg, now, t) = (no_delay(), Instant::now(), ready_topics());
    let mut g = StreamsGroup::new();
    let mut h = hb("m1", 0, Some(word_count()), None);
    h.instance_id = Some("i1".into());
    let ok = g.heartbeat(h, &t, &cfg, now).unwrap();
    // -2: the static member keeps its tasks with assignment epochs reset.
    assert_eq!(g.leave("m1", Some("i1"), STATIC_LEAVE_EPOCH, false), Ok(STATIC_LEAVE_EPOCH));
    assert_eq!(g.members["m1"].epoch, STATIC_LEAVE_EPOCH);
    assert!(g.members["m1"].assigned.active.values().flat_map(|ps| ps.values()).all(|e| *e == 0));
    // A new member id with the same instance id replaces it and gets its tasks.
    let mut h = hb("m1b", 0, Some(word_count()), None);
    h.instance_id = Some("i1".into());
    let ok2 = g.heartbeat(h, &t, &cfg, now).unwrap();
    assert!(!g.members.contains_key("m1"));
    assert_eq!(count(&ok2.assignment.unwrap().active), 8);
    assert!(ok2.epoch >= ok.epoch);
    g.tick(now + Duration::from_millis(cfg.session_ms as u64 + 1));
    assert!(g.members.is_empty());
    assert_eq!(g.state(), "Empty");
}

#[test]
fn snapshot_round_trip_and_consumer_records_are_not_streams() {
    let (cfg, now, t) = (no_delay(), Instant::now(), ready_topics());
    let mut g = StreamsGroup::new();
    g.heartbeat(hb("m1", 0, Some(word_count()), None), &t, &cfg, now).unwrap();
    let snap = g.take_snapshot().unwrap();
    let back = StreamsGroup::restore(&snap, &cfg, now).unwrap();
    assert_eq!(back.members, g.members);
    assert_eq!(back.topology, g.topology);
    assert_eq!((back.epoch, back.assignment_epoch), (g.epoch, g.assignment_epoch));
    // A consumer group's record is not a streams group, and the reverse (offsets.rs type 6).
    let mut cg = super::super::ConsumerGroup::default();
    cg.dirty = true;
    let consumer = cg.take_snapshot().unwrap();
    assert!(StreamsGroup::restore(&consumer, &cfg, now).is_none());
    assert!(super::super::ConsumerGroup::restore(&snap, &crate::group::ConsumerConfig::default(), now).is_none());
}
