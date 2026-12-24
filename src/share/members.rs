// SPDX-License-Identifier: AGPL-3.0-only
// Copyright (c) 2026 Cubiconix Technologies Private Limited

//! Share-group membership on the group coordinator (pure, no I/O): ShareGroupHeartbeat's member
//! epochs and the server-side assignment. Follows Kafka's GroupMetadataManager.shareGroupHeartbeat
//! / shareGroupLeave / throwIfShareGroupMemberEpochIsInvalid, modern/share/ShareGroup.java and
//! assignor/SimpleAssignor.java:
//!
//! - epoch 0 joins (or rejoins with the same member id), -1 leaves; any other epoch must be the
//!   member's current or previous one (FENCED_MEMBER_EPOCH; an unknown member: UNKNOWN_MEMBER_ID).
//! - Share groups have no revocation step: whenever the target assignment changes the group epoch
//!   goes up and every member takes the new assignment and epoch with its next heartbeat.
//! - The simple assignor spreads each subscription's partitions over the members that share it:
//!   fewer members than partitions, partition i goes to member i mod M; more members than
//!   partitions, member j reads partition j mod P (partitions are shared, which is what share
//!   groups allow). Balanced to one partition, like Kafka's; not sticky (Kafka also prefers balance).

use std::collections::{BTreeMap, BTreeSet};
use std::time::{Duration, Instant};

const UNKNOWN_MEMBER_ID: i16 = 25;
const FENCED_MEMBER_EPOCH: i16 = 110;

/// topic -> partitions
pub type Assignment = BTreeMap<String, Vec<i32>>;

#[derive(Clone, Debug)]
pub struct Member {
    pub epoch: i32,
    pub prev_epoch: i32,
    pub rack: Option<String>,
    pub client_id: String,
    pub client_host: String,
    pub topics: BTreeSet<String>,
    pub assignment: Assignment,
    pub expires: Instant,
}

#[derive(Default, Debug)]
pub struct Group {
    pub epoch: i32,
    pub members: BTreeMap<String, Member>,
}

/// One heartbeat, as validated by the handler.
pub struct Beat<'a> {
    pub member: &'a str,
    pub epoch: i32,
    pub rack: Option<String>,
    pub topics: Option<Vec<String>>,
    pub client_id: &'a str,
    pub client_host: &'a str,
    pub session: Duration,
}

/// The heartbeat's answer: member epoch, and the assignment if it must be sent.
#[derive(Debug, PartialEq)]
pub struct Reply {
    pub epoch: i32,
    pub assignment: Option<Assignment>,
}

impl Group {
    /// Handles one heartbeat; `partitions(topic)` is the topic's partition count, if it exists.
    /// The caller persists the group when its epoch changed.
    pub fn heartbeat(&mut self, b: Beat, partitions: &dyn Fn(&str) -> Option<i32>, now: Instant) -> Result<Reply, i16> {
        if b.epoch == -1 {
            self.members.remove(b.member).ok_or(UNKNOWN_MEMBER_ID)?;
            self.reassign(partitions, true);
            return Ok(Reply { epoch: -1, assignment: None });
        }
        let full = b.topics.is_some();
        match self.members.get(b.member) {
            None if b.epoch != 0 => return Err(UNKNOWN_MEMBER_ID),
            Some(m) if b.epoch != 0 && b.epoch != m.epoch && b.epoch != m.prev_epoch => {
                return Err(FENCED_MEMBER_EPOCH);
            }
            _ => {}
        }
        // Kafka bumps the group epoch for a new member or a subscription change, even when the
        // target stays the same (so a member never gets epoch 0 back).
        let mut bump = !self.members.contains_key(b.member);
        let m = self.members.entry(b.member.to_string()).or_insert_with(|| Member {
            epoch: 0,
            prev_epoch: 0,
            rack: None,
            client_id: String::new(),
            client_host: String::new(),
            topics: BTreeSet::new(),
            assignment: Assignment::new(),
            expires: now,
        });
        if let Some(t) = b.topics {
            let t: BTreeSet<String> = t.into_iter().collect();
            bump |= t != m.topics;
            m.topics = t;
        }
        if b.rack.is_some() {
            m.rack = b.rack;
        }
        (m.client_id, m.client_host) = (b.client_id.to_string(), b.client_host.to_string());
        m.expires = now + b.session;
        self.reassign(partitions, bump);
        // A member behind the group epoch has not seen its current assignment yet.
        let m = &self.members[b.member];
        let assignment = (b.epoch == 0 || full || b.epoch != m.epoch).then(|| m.assignment.clone());
        Ok(Reply { epoch: m.epoch, assignment })
    }

    /// Removes members whose session ran out. Returns their ids.
    pub fn expire(&mut self, now: Instant, partitions: &dyn Fn(&str) -> Option<i32>) -> Vec<String> {
        let gone: Vec<String> =
            self.members.iter().filter(|(_, m)| m.expires <= now).map(|(id, _)| id.clone()).collect();
        for id in &gone {
            self.members.remove(id);
        }
        if !gone.is_empty() {
            self.reassign(partitions, true);
        }
        gone
    }

    /// Recomputes the target assignment; when it changed or `bump` (members or subscriptions
    /// changed), bumps the group epoch and moves every member to it.
    pub fn reassign(&mut self, partitions: &dyn Fn(&str) -> Option<i32>, bump: bool) {
        let subs: Vec<(&str, &BTreeSet<String>)> =
            self.members.iter().map(|(id, m)| (id.as_str(), &m.topics)).collect();
        let target = assign(&subs, partitions);
        let changed = self.members.iter().any(|(id, m)| target.get(id).unwrap_or(&Assignment::new()) != &m.assignment);
        if changed || bump {
            self.epoch += 1;
        }
        for (id, m) in self.members.iter_mut() {
            if m.epoch != self.epoch {
                (m.prev_epoch, m.epoch) = (m.epoch, self.epoch);
            }
            m.assignment = target.get(id).cloned().unwrap_or_default();
        }
    }
}

/// The simple assignor: members grouped by identical subscriptions, each group's partitions
/// dealt round-robin (see the module comment).
// Limit: not sticky and ignores racks; partitions move when membership changes (unacked records are
// released to the new owner by lock expiry or session end)
pub fn assign(
    members: &[(&str, &BTreeSet<String>)],
    partitions: &dyn Fn(&str) -> Option<i32>,
) -> BTreeMap<String, Assignment> {
    let mut by_sub: BTreeMap<&BTreeSet<String>, Vec<&str>> = BTreeMap::new();
    for (id, topics) in members {
        by_sub.entry(*topics).or_default().push(id);
    }
    let mut out: BTreeMap<String, Assignment> = BTreeMap::new();
    for (topics, mut ids) in by_sub {
        ids.sort();
        let targets: Vec<(&String, i32)> =
            topics.iter().flat_map(|t| (0..partitions(t).unwrap_or(0)).map(move |p| (t, p))).collect();
        if targets.is_empty() {
            continue;
        }
        let pairs: Vec<(usize, usize)> = if ids.len() <= targets.len() {
            (0..targets.len()).map(|i| (i % ids.len(), i)).collect()
        } else {
            (0..ids.len()).map(|j| (j, j % targets.len())).collect()
        };
        for (m, t) in pairs {
            let (topic, p) = targets[t];
            out.entry(ids[m].to_string()).or_default().entry(topic.clone()).or_default().push(p);
        }
    }
    out
}

#[cfg(test)]
mod tests {
    use super::*;

    fn parts(t: &str) -> Option<i32> {
        match t {
            "a" => Some(3),
            "b" => Some(1),
            _ => None,
        }
    }

    fn beat<'a>(member: &'a str, epoch: i32, topics: Option<&[&str]>) -> Beat<'a> {
        Beat {
            member,
            epoch,
            rack: None,
            topics: topics.map(|t| t.iter().map(|s| s.to_string()).collect()),
            client_id: "c",
            client_host: "/127.0.0.1",
            session: Duration::from_secs(45),
        }
    }

    fn a(pairs: &[(&str, &[i32])]) -> Assignment {
        pairs.iter().map(|(t, p)| (t.to_string(), p.to_vec())).collect()
    }

    /// SimpleAssignorTest: balanced within one partition; more members than partitions share.
    #[test]
    fn simple_assignor() {
        let ab: BTreeSet<String> = ["a".into(), "b".into()].into();
        let only_b: BTreeSet<String> = ["b".into()].into();
        let got = assign(&[("m1", &ab), ("m2", &ab)], &parts);
        assert_eq!(got["m1"], a(&[("a", &[0, 2])]));
        assert_eq!(got["m2"], a(&[("a", &[1]), ("b", &[0])]));
        let got = assign(&[("m1", &only_b), ("m2", &only_b), ("m3", &ab)], &parts);
        assert_eq!(got["m1"], a(&[("b", &[0])]));
        assert_eq!(got["m2"], a(&[("b", &[0])]));
        assert_eq!(got["m3"], a(&[("a", &[0, 1, 2]), ("b", &[0])]));
        let none: BTreeSet<String> = ["missing".into()].into();
        assert!(assign(&[("m1", &none)], &parts).is_empty());
    }

    /// GroupMetadataManagerTest.testShareGroup*: join, epochs, leave, fencing, session expiry.
    #[test]
    fn heartbeats() {
        let t = Instant::now();
        let mut g = Group::default();
        assert_eq!(g.heartbeat(beat("m1", 1, None), &parts, t), Err(UNKNOWN_MEMBER_ID));
        let r = g.heartbeat(beat("m1", 0, Some(&["a"])), &parts, t).unwrap();
        assert_eq!(r, Reply { epoch: 1, assignment: Some(a(&[("a", &[0, 1, 2])])) });
        // Nothing changed: no assignment in the answer.
        assert_eq!(g.heartbeat(beat("m1", 1, None), &parts, t).unwrap(), Reply { epoch: 1, assignment: None });
        let r = g.heartbeat(beat("m2", 0, Some(&["a"])), &parts, t).unwrap();
        assert_eq!(r, Reply { epoch: 2, assignment: Some(a(&[("a", &[1])])) });
        // m1 learns the new epoch and its smaller assignment; its previous epoch is still accepted.
        let r = g.heartbeat(beat("m1", 1, None), &parts, t).unwrap();
        assert_eq!(r, Reply { epoch: 2, assignment: Some(a(&[("a", &[0, 2])])) });
        assert_eq!(g.heartbeat(beat("m1", 1, None), &parts, t).unwrap().epoch, 2);
        assert_eq!(g.heartbeat(beat("m1", 3, None), &parts, t), Err(FENCED_MEMBER_EPOCH));
        // m2 leaves: m1 gets everything back.
        assert_eq!(g.heartbeat(beat("m2", -1, None), &parts, t).unwrap().epoch, -1);
        assert_eq!(g.heartbeat(beat("m1", 2, None), &parts, t).unwrap().assignment, Some(a(&[("a", &[0, 1, 2])])));
        assert_eq!(g.epoch, 3);
        // Sessions run out.
        g.heartbeat(beat("m3", 0, Some(&["a"])), &parts, t + Duration::from_secs(40)).unwrap();
        assert_eq!(g.expire(t + Duration::from_secs(45), &parts), vec!["m1".to_string()]);
        assert_eq!(g.members["m3"].assignment, a(&[("a", &[0, 1, 2])]));
        // Rejoining with epoch 0 and the same id keeps the member.
        assert_eq!(
            g.heartbeat(beat("m3", 0, Some(&["a"])), &parts, t).unwrap().assignment,
            Some(a(&[("a", &[0, 1, 2])]))
        );
    }

    /// SH2: shareGroupHeartbeat bumps the group epoch for a new member or a subscription change
    /// even when the target assignment stays the same, so a member never gets epoch 0 back
    /// (its next heartbeat would read as a fresh join).
    #[test]
    fn new_member_without_partitions_gets_a_real_epoch() {
        let t = Instant::now();
        let mut g = Group::default();
        let r = g.heartbeat(beat("m1", 0, Some(&["missing"])), &parts, t).unwrap();
        assert_eq!(r, Reply { epoch: 1, assignment: Some(Assignment::new()) });
        assert_eq!(g.heartbeat(beat("m1", 1, None), &parts, t).unwrap(), Reply { epoch: 1, assignment: None });
        let r = g.heartbeat(beat("m1", 1, Some(&["missing", "other"])), &parts, t).unwrap();
        assert_eq!(r.epoch, 2, "subscription changed");
    }
}
