// SPDX-License-Identifier: AGPL-3.0-only
// Copyright (c) 2026 Cubiconix Technologies Private Limited

//! Server-side partition assignors of the consumer group protocol (KIP-848,
//! `group.consumer.assignors`): `uniform` (assignor/UniformAssignor.java) and `range`
//! (assignor/RangeAssignor.java). Pure functions: members and topic sizes in, one target
//! assignment per member out, in the members' order.
//!
//! - `uniform`: balance first (members' partition counts differ by at most one among members that
//!   could take the partition), then stickiness (a member keeps what it had as far as balance
//!   allows). One algorithm for homogeneous and heterogeneous subscriptions; Kafka has two
//!   builders, this gives the same balance and stickiness properties.
//! - `range`: per topic, contiguous ranges over the subscribed members sorted by instance id
//!   (static members first) then member id; co-partitioned when every member subscribes to the
//!   same equally-sized topics. Not sticky, like Kafka's.

use std::collections::{BTreeSet, HashMap};

use uuid::Uuid;

use super::consumer::Assignment;

pub(super) const UNIFORM: &str = "uniform";
pub(super) const RANGE: &str = "range";
pub(super) const ALL: &[&str] = &[UNIFORM, RANGE];

/// One member as the assignor sees it (Kafka's MemberSubscription + current target).
pub(super) struct Spec<'a> {
    pub(super) instance_id: Option<&'a str>,
    pub(super) member_id: &'a str,
    /// Subscribed topics that exist.
    pub(super) topics: BTreeSet<Uuid>,
    /// The member's current target assignment.
    pub(super) current: &'a Assignment,
}

/// Runs the assignor `name` (one of `ALL`); `partitions` has every subscribed topic's size.
pub(super) fn assign(name: &str, members: &[Spec], partitions: &HashMap<Uuid, i32>) -> Vec<Assignment> {
    match name {
        RANGE => range(members, partitions),
        _ => uniform(members, partitions),
    }
}

// Limit: O(P * M^2) in the worst case (P partitions moved one at a time, M members scanned per move);
// fine for thousands of partitions, a heap of members by count if groups get far bigger
fn uniform(members: &[Spec], partitions: &HashMap<Uuid, i32>) -> Vec<Assignment> {
    let n = members.len();
    let mut owned: Vec<BTreeSet<(Uuid, i32)>> = vec![BTreeSet::new(); n];
    let mut taken: HashMap<(Uuid, i32), usize> = HashMap::new();
    // Stickiness: keep every current partition that is still subscribed and exists.
    for (i, m) in members.iter().enumerate() {
        for (t, ps) in m.current {
            let Some(&count) = partitions.get(t).filter(|_| m.topics.contains(t)) else { continue };
            for &p in ps.iter().filter(|&&p| p < count) {
                if taken.insert((*t, p), i).is_none() {
                    owned[i].insert((*t, p));
                }
            }
        }
    }
    // The rest, most constrained topics first, each to the subscriber with the fewest partitions.
    let mut topics: Vec<(usize, Uuid)> = partitions
        .keys()
        .map(|t| (members.iter().filter(|m| m.topics.contains(t)).count(), *t))
        .filter(|(subscribers, _)| *subscribers > 0)
        .collect();
    topics.sort();
    for (_, t) in topics {
        for p in 0..partitions[&t] {
            if taken.contains_key(&(t, p)) {
                continue;
            }
            let i = (0..n).filter(|&i| members[i].topics.contains(&t)).min_by_key(|&i| owned[i].len());
            if let Some(i) = i {
                owned[i].insert((t, p));
                taken.insert((t, p), i);
            }
        }
    }
    // Balance: move partitions from a fuller member to one with at least two fewer that can take them.
    loop {
        let mut order: Vec<usize> = (0..n).collect();
        order.sort_by_key(|&i| std::cmp::Reverse(owned[i].len()));
        let mv = order.iter().find_map(|&from| {
            order.iter().rev().take_while(|&&to| owned[from].len() > owned[to].len() + 1).find_map(|&to| {
                let tp = owned[from].iter().rev().find(|(t, _)| members[to].topics.contains(t))?;
                Some((from, to, *tp))
            })
        });
        let Some((from, to, tp)) = mv else { break };
        owned[from].remove(&tp);
        owned[to].insert(tp);
    }
    owned.into_iter().map(to_assignment).collect()
}

fn range(members: &[Spec], partitions: &HashMap<Uuid, i32>) -> Vec<Assignment> {
    let mut order: Vec<usize> = (0..members.len()).collect();
    // Static members first, by instance id; then the others by member id (RangeAssignor.sortMemberIds).
    order.sort_by(|&a, &b| {
        let (a, b) = (&members[a], &members[b]);
        match (a.instance_id, b.instance_id) {
            (Some(x), Some(y)) => x.cmp(y),
            (Some(_), None) => std::cmp::Ordering::Less,
            (None, Some(_)) => std::cmp::Ordering::Greater,
            (None, None) => a.member_id.cmp(b.member_id),
        }
    });
    let mut out = vec![Assignment::new(); members.len()];
    for (&t, &count) in partitions {
        let subscribers: Vec<usize> = order.iter().copied().filter(|&i| members[i].topics.contains(&t)).collect();
        if subscribers.is_empty() {
            continue;
        }
        let (quota, mut extra) = (count / subscribers.len() as i32, count % subscribers.len() as i32);
        let mut next = 0;
        for i in subscribers {
            let size = quota + i32::from(extra > 0);
            extra -= i32::from(extra > 0);
            if size > 0 {
                out[i].insert(t, (next..next + size).collect());
            }
            next += size;
        }
    }
    out
}

fn to_assignment(parts: BTreeSet<(Uuid, i32)>) -> Assignment {
    let mut a = Assignment::new();
    for (t, p) in parts {
        a.entry(t).or_default().insert(p);
    }
    a
}

#[cfg(test)]
mod tests {
    use super::*;

    fn topic(n: u128) -> Uuid {
        Uuid::from_u128(n)
    }

    fn specs<'a>(subs: &[&[u128]], current: &'a [Assignment], ids: &'a [String]) -> Vec<Spec<'a>> {
        subs.iter()
            .enumerate()
            .map(|(i, ts)| Spec {
                instance_id: None,
                member_id: &ids[i],
                topics: ts.iter().map(|&t| topic(t)).collect(),
                current: &current[i],
            })
            .collect()
    }

    fn counts(a: &[Assignment]) -> Vec<usize> {
        a.iter().map(|m| m.values().map(BTreeSet::len).sum()).collect()
    }

    /// Every partition of every subscribed topic is assigned exactly once, to a subscriber.
    fn check_complete(a: &[Assignment], subs: &[&[u128]], partitions: &HashMap<Uuid, i32>) {
        let mut seen = BTreeSet::new();
        for (i, m) in a.iter().enumerate() {
            for (t, ps) in m {
                assert!(subs[i].iter().any(|&s| topic(s) == *t), "member {i} got unsubscribed topic");
                for p in ps {
                    assert!(seen.insert((*t, *p)), "{t}-{p} assigned twice");
                }
            }
        }
        let want: usize = partitions.values().map(|&n| n as usize).sum();
        assert_eq!(seen.len(), want);
    }

    /// UniformHomogeneousAssignmentBuilderTest: balanced within one, and a member joining or
    /// leaving moves only what balance needs (the others keep their partitions).
    #[test]
    fn uniform_balance_and_stickiness() {
        let partitions: HashMap<Uuid, i32> = [(topic(1), 7), (topic(2), 4)].into();
        let ids: Vec<String> = (0..4).map(|i| format!("m{i}")).collect();
        let subs: &[&[u128]] = &[&[1, 2], &[1, 2], &[1, 2]];
        let empty = vec![Assignment::new(); 3];
        let first = uniform(&specs(subs, &empty, &ids), &partitions);
        check_complete(&first, subs, &partitions);
        let mut c = counts(&first);
        c.sort();
        assert_eq!(c, [3, 4, 4]);
        // Same members again: nothing moves.
        assert_eq!(uniform(&specs(subs, &first, &ids), &partitions), first);
        // A fourth member joins: it takes only from the others; everything else stays.
        let subs4: &[&[u128]] = &[&[1, 2], &[1, 2], &[1, 2], &[1, 2]];
        let mut cur = first.clone();
        cur.push(Assignment::new());
        let next = uniform(&specs(subs4, &cur, &ids), &partitions);
        check_complete(&next, subs4, &partitions);
        assert!(counts(&next).iter().all(|&n| n == 2 || n == 3), "{:?}", counts(&next));
        let moved: usize = (0..3)
            .map(|i| {
                first[i]
                    .iter()
                    .map(|(t, ps)| ps.difference(next[i].get(t).unwrap_or(&BTreeSet::new())).count())
                    .sum::<usize>()
            })
            .sum();
        assert_eq!(moved, counts(&next)[3], "only the new member's share moved");
        // Member 1 leaves: its partitions go to the others, who keep theirs.
        let subs2: &[&[u128]] = &[&[1, 2], &[1, 2]];
        let cur = vec![first[0].clone(), first[2].clone()];
        let after = uniform(&specs(subs2, &cur, &ids), &partitions);
        check_complete(&after, subs2, &partitions);
        for (i, before) in cur.iter().enumerate() {
            for (t, ps) in before {
                assert!(ps.is_subset(&after[i][t]), "member {i} lost a partition");
            }
        }
    }

    /// UniformHeterogeneousAssignmentBuilderTest: members only get topics they subscribe to,
    /// and the members that can share a topic are balanced.
    #[test]
    fn uniform_heterogeneous() {
        let partitions: HashMap<Uuid, i32> = [(topic(1), 3), (topic(2), 6), (topic(3), 2)].into();
        let ids: Vec<String> = (0..3).map(|i| format!("m{i}")).collect();
        let subs: &[&[u128]] = &[&[1], &[1, 2], &[2, 3]];
        let empty = vec![Assignment::new(); 3];
        let a = uniform(&specs(subs, &empty, &ids), &partitions);
        check_complete(&a, subs, &partitions);
        let c = counts(&a);
        assert!(c.iter().max().unwrap() - c.iter().min().unwrap() <= 1, "{c:?}");
        assert_eq!(uniform(&specs(subs, &a, &ids), &partitions), a, "stable on recompute");
    }

    /// RangeAssignorTest: co-partitioned ranges, extra partitions to the first members, static
    /// members ordered by instance id first.
    #[test]
    fn range_ranges() {
        let partitions: HashMap<Uuid, i32> = [(topic(1), 3), (topic(2), 3)].into();
        let ids: Vec<String> = vec!["b".into(), "a".into()];
        let subs: &[&[u128]] = &[&[1, 2], &[1, 2]];
        let empty = vec![Assignment::new(); 2];
        let a = range(&specs(subs, &empty, &ids), &partitions);
        let want0: Assignment = [(topic(1), [2].into()), (topic(2), [2].into())].into();
        let want1: Assignment = [(topic(1), [0, 1].into()), (topic(2), [0, 1].into())].into();
        assert_eq!(a, vec![want0.clone(), want1.clone()], "member a sorts first");
        let mut s = specs(subs, &empty, &ids);
        s[0].instance_id = Some("i0"); // static "b" now sorts before dynamic "a"
        assert_eq!(range(&s, &partitions), vec![want1, want0]);
        // Heterogeneous: a topic is split only over its subscribers.
        let subs: &[&[u128]] = &[&[1], &[1, 2]];
        let a = range(&specs(subs, &empty, &ids), &partitions);
        check_complete(&a, subs, &partitions);
        assert_eq!(a[0][&topic(1)], [2].into());
        assert_eq!(a[1][&topic(2)], [0, 1, 2].into());
    }
}
