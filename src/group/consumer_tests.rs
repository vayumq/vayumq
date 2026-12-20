// SPDX-License-Identifier: AGPL-3.0-only
// Copyright (c) 2026 Cubiconix Technologies Private Limited

//! Consumer group protocol tests: reconciliation, epochs, static members, upgrade from classic.
//! Edge cases cite the Kafka test they follow (group-coordinator/src/test/.../GroupMetadataManagerTest,
//! CurrentAssignmentBuilderTest, ConsumerGroupTest).

use super::*;

const T1: Uuid = Uuid::from_u128(1);
const T2: Uuid = Uuid::from_u128(2);

fn topics() -> Topics {
    let t = |name: &str, id, partitions| crate::data::TopicInfo { name: name.into(), id, partitions };
    Topics::new(vec![t("t1", T1, 4), t("t2", T2, 2), t("other", Uuid::from_u128(3), 1)])
}

fn all(_: &str) -> bool {
    true
}

fn hb(id: &str, epoch: i32, topics: Option<&[&str]>, owned: Option<Assignment>) -> Heartbeat {
    Heartbeat {
        member_id: id.into(),
        epoch,
        instance_id: None,
        rack_id: None,
        rebalance_timeout_ms: if epoch == 0 { 30_000 } else { -1 },
        topics: topics.map(|ts| ts.iter().map(|t| t.to_string()).collect()),
        regex: None,
        assignor: None,
        owned,
        client_id: "c".into(),
        client_host: "/127.0.0.1".into(),
    }
}

fn owned(a: &Option<Assignment>) -> Option<Assignment> {
    a.clone()
}

/// A simulated client: what it owns (from the last assignment it got) and its epoch.
struct Client {
    id: String,
    epoch: i32,
    owned: Assignment,
}

impl Client {
    fn beat(&mut self, g: &mut ConsumerGroup, topics: &Topics, now: Instant) -> HeartbeatOk {
        let cfg = Config::default();
        let subs: &[&str] = &["t1", "t2"];
        let r = if self.epoch == 0 {
            hb(&self.id, 0, Some(subs), Some(Assignment::new()))
        } else {
            hb(&self.id, self.epoch, None, Some(self.owned.clone()))
        };
        let ok = g.heartbeat(r, topics, &all, &cfg, now).expect("heartbeat");
        self.epoch = ok.epoch;
        if let Some(a) = &ok.assignment {
            // The client revokes what is no longer assigned and takes the rest.
            self.owned = a.clone();
        }
        ok
    }
}

fn count(a: &Assignment) -> usize {
    a.values().map(BTreeSet::len).sum()
}

/// Nobody owns a partition another client owns, on the clients' side.
fn no_double_ownership(clients: &[Client]) {
    let mut seen = BTreeSet::new();
    for c in clients {
        for (t, ps) in &c.owned {
            for p in ps {
                assert!(seen.insert((*t, *p)), "{t}-{p} owned by two clients at once");
            }
        }
    }
}

/// CurrentAssignmentBuilderTest + GroupMetadataManagerTest.testReconciliationProcess: a member
/// joining a stable group gets partitions only after the owner revoked them; at no step do two
/// clients own one partition; the group ends Stable and balanced.
#[test]
fn revoke_before_assign() {
    let (topics, now) = (topics(), Instant::now());
    let mut g = ConsumerGroup::default();
    let mut a = Client { id: "a".into(), epoch: 0, owned: Assignment::new() };
    a.beat(&mut g, &topics, now);
    assert_eq!(count(&a.owned), 6, "single member owns everything");
    assert_eq!((a.epoch, g.state()), (1, "Stable"));

    let mut b = Client { id: "b".into(), epoch: 0, owned: Assignment::new() };
    let r = b.beat(&mut g, &topics, now);
    assert_eq!(g.epoch, 2);
    assert_eq!(count(&b.owned), 0, "nothing for b while a still owns it: {:?}", r.assignment);
    assert_eq!(g.members["b"].state, MemberState::UnreleasedPartitions);
    assert_eq!(g.state(), "Reconciling");
    let mut clients = [a, b];
    for round in 0..6 {
        for i in 0..2 {
            clients[i].beat(&mut g, &topics, now);
            no_double_ownership(&clients);
        }
        if round == 0 {
            // a's first heartbeat after the bump asks it to revoke, at its old epoch.
            assert!(clients[0].epoch <= 2);
        }
    }
    assert_eq!(g.state(), "Stable");
    assert_eq!((count(&clients[0].owned), count(&clients[1].owned)), (3, 3));
    assert!(clients.iter().all(|c| c.epoch == 2));
}

/// The UNREVOKED step itself: the owner keeps its epoch and is told the smaller assignment;
/// only when it stops reporting the revoked partitions does it move to the new epoch.
#[test]
fn unrevoked_partitions_wait_for_the_client() {
    let (topics, now, cfg) = (topics(), Instant::now(), Config::default());
    let mut g = ConsumerGroup::default();
    let a = g.heartbeat(hb("a", 0, Some(&["t1"]), Some(Assignment::new())), &topics, &all, &cfg, now).unwrap();
    let all_t1 = a.assignment.clone().unwrap();
    g.heartbeat(hb("b", 0, Some(&["t1"]), Some(Assignment::new())), &topics, &all, &cfg, now).unwrap();
    let r = g.heartbeat(hb("a", 1, None, owned(&Some(all_t1.clone()))), &topics, &all, &cfg, now).unwrap();
    assert_eq!(r.epoch, 1, "revoking at the current epoch");
    assert_eq!(g.members["a"].state, MemberState::UnrevokedPartitions);
    let kept = r.assignment.unwrap();
    assert_eq!(count(&kept), 2);
    // Still reporting the revoked ones: nothing moves.
    let r = g.heartbeat(hb("a", 1, None, Some(all_t1)), &topics, &all, &cfg, now).unwrap();
    assert_eq!((r.epoch, g.members["a"].state), (1, MemberState::UnrevokedPartitions));
    // Revoked: a moves to epoch 2; b gets the released partitions.
    let r = g.heartbeat(hb("a", 1, None, Some(kept)), &topics, &all, &cfg, now).unwrap();
    assert_eq!((r.epoch, g.members["a"].state), (2, MemberState::Stable));
    let r = g.heartbeat(hb("b", 2, None, Some(Assignment::new())), &topics, &all, &cfg, now).unwrap();
    assert_eq!(count(&r.assignment.unwrap()), 2);
    assert_eq!(g.state(), "Stable");
}

/// GroupMetadataManagerTest.testConsumerGroupMemberEpochValidation and testMemberJoinsEmptyConsumerGroup errors.
#[test]
fn epoch_fencing() {
    let (topics, now, cfg) = (topics(), Instant::now(), Config::default());
    let mut g = ConsumerGroup::default();
    let a = g.heartbeat(hb("a", 0, Some(&["t1"]), Some(Assignment::new())), &topics, &all, &cfg, now).unwrap();
    assert_eq!(a.epoch, 1);
    let code = |r: Result<HeartbeatOk, Error>| r.err().map(|e| e.0);
    assert_eq!(code(g.heartbeat(hb("a", 5, None, None), &topics, &all, &cfg, now)), Some(FENCED_MEMBER_EPOCH));
    assert_eq!(code(g.heartbeat(hb("zz", 1, None, None), &topics, &all, &cfg, now)), Some(UNKNOWN_MEMBER_ID));
    // A previous epoch with a subset of the assignment is accepted (lost response), else fenced.
    let full = a.assignment.unwrap();
    g.heartbeat(hb("b", 0, Some(&["t1"]), Some(Assignment::new())), &topics, &all, &cfg, now).unwrap();
    g.heartbeat(hb("a", 1, None, Some(full.clone())), &topics, &all, &cfg, now).unwrap(); // revoking at 1
    let kept = keys(&g.members["a"].assigned);
    g.heartbeat(hb("a", 1, None, Some(kept.clone())), &topics, &all, &cfg, now).unwrap(); // now at 2
    assert_eq!(g.members["a"].epoch, 2);
    assert!(g.heartbeat(hb("a", 1, None, Some(kept)), &topics, &all, &cfg, now).is_ok());
    assert_eq!(code(g.heartbeat(hb("a", 1, None, Some(full)), &topics, &all, &cfg, now)), Some(FENCED_MEMBER_EPOCH));
    // Offset commits: newer epoch is stale; older epoch checks the partition's assignment epoch.
    assert_eq!(g.validate_commit("a", 3, 9).err(), Some(STALE_MEMBER_EPOCH));
    assert_eq!(g.validate_commit("a", 2, 8).err(), Some(UNSUPPORTED_VERSION));
    assert_eq!(g.validate_commit("zz", 2, 9).err(), Some(UNKNOWN_MEMBER_ID));
    assert!(g.validate_commit("a", 2, 9).unwrap().is_none());
    let m = g.validate_commit("a", 1, 9).unwrap().unwrap();
    let (t, p) = m.assigned.iter().map(|(t, ps)| (*t, *ps.keys().next().unwrap())).next().unwrap();
    assert!(ConsumerGroup::partition_ok(m, 1, Some(t), p).is_ok(), "assigned at epoch 1");
    assert_eq!(ConsumerGroup::partition_ok(m, 0, Some(t), p), Err(STALE_MEMBER_EPOCH));
    assert_eq!(g.validate_fetch(Some("a"), 1), Err(STALE_MEMBER_EPOCH));
    assert_eq!(g.validate_fetch(None, -1), Ok(()));
    // Leaving bumps the group epoch; leaving twice is UNKNOWN_MEMBER_ID.
    g.leave("b", None, LEAVE_EPOCH).unwrap();
    assert_eq!(g.epoch, 3);
    assert_eq!(code(g.leave("b", None, LEAVE_EPOCH)), Some(UNKNOWN_MEMBER_ID));
}

/// GroupMetadataManagerTest.testStaticMemberRejoinsWithNewMemberId / testUnreleasedInstanceId:
/// a static member leaving with -2 keeps its partitions reserved; a new member id with the same
/// instance id takes them over without a rebalance; taking an unreleased instance id fails.
#[test]
fn static_member_rejoin() {
    let (topics, now, cfg) = (topics(), Instant::now(), Config::default());
    let mut g = ConsumerGroup::default();
    let st = |id: &str, epoch, subs| Heartbeat {
        instance_id: Some("i1".into()),
        ..hb(id, epoch, subs, if epoch == 0 { Some(Assignment::new()) } else { None })
    };
    let r = g.heartbeat(st("a", 0, Some(&["t1"])), &topics, &all, &cfg, now).unwrap();
    let before = r.assignment.unwrap();
    assert_eq!(count(&before), 4);
    let code = g.heartbeat(st("a2", 0, Some(&["t1"])), &topics, &all, &cfg, now).err().map(|e| e.0);
    assert_eq!(code, Some(UNRELEASED_INSTANCE_ID));
    let code = g.leave("other", Some("i1"), STATIC_LEAVE_EPOCH).err().map(|e| e.0);
    assert_eq!(code, Some(FENCED_INSTANCE_ID));
    g.leave("a", Some("i1"), STATIC_LEAVE_EPOCH).unwrap();
    assert_eq!(g.members["a"].epoch, STATIC_LEAVE_EPOCH);
    assert_eq!(g.owners.len(), 4, "partitions stay reserved");
    let epoch = g.epoch;
    let r = g.heartbeat(st("a2", 0, Some(&["t1"])), &topics, &all, &cfg, now).unwrap();
    assert_eq!(r.assignment.unwrap(), before, "same partitions back");
    assert_eq!(g.epoch, epoch, "no rebalance");
    assert!(!g.members.contains_key("a") && g.members["a2"].instance_id.as_deref() == Some("i1"));
    assert_eq!(g.state(), "Stable");
}

/// Session expiry and the revocation deadline fence members (consumerGroupFenceMember).
#[test]
fn timeouts_fence_members() {
    let (topics, now, cfg) = (topics(), Instant::now(), Config::default());
    let mut g = ConsumerGroup::default();
    let a = g.heartbeat(hb("a", 0, Some(&["t1"]), Some(Assignment::new())), &topics, &all, &cfg, now).unwrap();
    g.heartbeat(hb("b", 0, Some(&["t1"]), Some(Assignment::new())), &topics, &all, &cfg, now).unwrap();
    // a must revoke but never does: fenced after its rebalance timeout (30 s), before its session.
    g.heartbeat(hb("a", 1, None, a.assignment), &topics, &all, &cfg, now).unwrap();
    let t = now + Duration::from_secs(20);
    g.heartbeat(hb("b", 2, None, Some(Assignment::new())), &topics, &all, &cfg, t).unwrap();
    assert!(!g.tick(now + Duration::from_secs(29)));
    assert!(g.tick(now + Duration::from_secs(31)));
    assert!(!g.members.contains_key("a"));
    assert!(g.owners.values().all(|(o, _)| o == "b"));
    // b's session (45 s from its last heartbeat) expires: the group empties.
    assert!(g.tick(t + Duration::from_secs(46)));
    assert_eq!((g.state(), g.epoch, g.assignment_epoch), ("Empty", 4, 4));
}

/// KIP-848 regex subscriptions resolve against topic names (whole-name match), filtered by
/// the describable check; an invalid regex is INVALID_REGULAR_EXPRESSION.
#[test]
fn regex_subscription() {
    let (topics, now, cfg) = (topics(), Instant::now(), Config::default());
    let mut g = ConsumerGroup::default();
    let rx = |re: &str| Heartbeat { regex: Some(re.into()), ..hb("a", 0, None, Some(Assignment::new())) };
    let code = g.heartbeat(rx("t[0-9"), &topics, &all, &cfg, now).err().map(|e| e.0);
    assert_eq!(code, Some(INVALID_REGULAR_EXPRESSION));
    let no_t2 = |t: &str| t != "t2";
    let r = g.heartbeat(rx("t."), &topics, &no_t2, &cfg, now).unwrap();
    assert_eq!(r.assignment.unwrap().keys().copied().collect::<Vec<_>>(), vec![T1]);
}

/// Snapshot write + restore keeps epochs, assignments and partition owners.
#[test]
fn snapshot_roundtrip() {
    let (topics, now, cfg) = (topics(), Instant::now(), Config::default());
    let mut g = ConsumerGroup::default();
    g.heartbeat(hb("a", 0, Some(&["t1", "t2"]), Some(Assignment::new())), &topics, &all, &cfg, now).unwrap();
    let snap = g.take_snapshot().unwrap();
    assert!(g.take_snapshot().is_none(), "clean after the snapshot");
    let r = ConsumerGroup::restore(&snap, &cfg, now).unwrap();
    assert_eq!((r.epoch, r.assignment_epoch, &r.members), (g.epoch, g.assignment_epoch, &g.members));
    assert_eq!(r.owners, g.owners);
    assert!(r.timers["a"].session.is_some());
}

fn subscription(topics: &[&str], owned: &[(&str, &[i32])]) -> Bytes {
    use kafka_protocol::messages::consumer_protocol_subscription::TopicPartition;
    let sub = ConsumerProtocolSubscription::default()
        .with_topics(topics.iter().map(|t| s(t)).collect())
        .with_owned_partitions(
            owned
                .iter()
                .map(|(t, ps)| TopicPartition::default().with_topic(TopicName(s(t))).with_partitions(ps.to_vec()))
                .collect(),
        );
    let mut b = BytesMut::new();
    b.extend_from_slice(&3i16.to_be_bytes());
    sub.encode(&mut b, 3).unwrap();
    b.freeze()
}

fn classic_assignment(parts: &[(&str, &[i32])]) -> Bytes {
    let a: Assignment = parts.iter().map(|(t, ps)| (topics().id(t).unwrap(), ps.iter().copied().collect())).collect();
    encode_assignment(&a, &topics(), 3)
}

/// GroupMetadataManagerTest.testOnlineUpgradeWithClassicMembers: a stable classic group becomes a
/// consumer group when a consumer-protocol member joins; the classic members keep their
/// partitions, are asked to rejoin, revoke through JoinGroup, and get the server-side assignment
/// in SyncGroup; no partition is owned twice.
#[test]
fn classic_group_upgrade() {
    let (topics, now, cfg) = (topics(), Instant::now(), Config::default());
    let mut classic = Group::new();
    classic.state = State::Stable;
    classic.generation = 5;
    classic.protocol_type = Some("consumer".into());
    classic.protocol = Some("range".into());
    for (id, ps) in [("c1", &[0, 1][..]), ("c2", &[2, 3][..])] {
        let m = state::Member {
            instance_id: None,
            protocols: vec![("range".into(), subscription(&["t1"], &[]))],
            session: Duration::from_secs(10),
            rebalance: Duration::from_secs(30),
            assignment: classic_assignment(&[("t1", ps)]),
            join_tx: None,
            sync_tx: None,
            is_new: false,
            heartbeat: None,
            client_id: "c".into(),
            client_host: "/127.0.0.1".into(),
        };
        classic.members.insert(id.into(), m);
    }
    let mut reg = Registry::default();
    reg.classic.insert("g".into(), classic);
    // Disabled upgrade: refused.
    let off = ConsumerConfig { migration: Migration::Disabled, ..cfg.clone() };
    let r = reg.consumer_heartbeat("g", hb("n", 0, Some(&["t1"]), Some(Assignment::new())), &topics, &all, &off, now);
    assert_eq!(r.err().map(|e| e.0), Some(GROUP_ID_NOT_FOUND));
    assert!(reg.classic.contains_key("g"));

    let r = reg
        .consumer_heartbeat("g", hb("n", 0, Some(&["t1"]), Some(Assignment::new())), &topics, &all, &cfg, now)
        .unwrap();
    assert!(!reg.classic.contains_key("g"), "converted");
    let g = reg.consumer.get_mut("g").unwrap();
    assert_eq!((g.epoch, r.epoch), (6, 6));
    assert!(r.assignment.unwrap().is_empty(), "the new member waits for the classic members to release");
    // The classic members' heartbeat says rejoin.
    let beat = |g: &mut ConsumerGroup, id: &str, gen_id| {
        let r = HeartbeatRequest::default().with_member_id(s(id)).with_generation_id(gen_id);
        g.heartbeat_classic(&r, &topics, &cfg, now)
    };
    assert_eq!(beat(g, "c1", 5), REBALANCE_IN_PROGRESS);
    assert_eq!(beat(g, "c1", 4), ILLEGAL_GENERATION);
    let join = |g: &mut ConsumerGroup, id: &str, owned: &[(&str, &[i32])]| {
        let j = Join {
            member_id: id.into(),
            instance_id: None,
            protocol_type: "consumer".into(),
            protocols: vec![("range".into(), subscription(&["t1"], owned))],
            session: Duration::from_secs(10),
            rebalance: Duration::from_secs(30),
            client_id: "c".into(),
            client_host: "/127.0.0.1".into(),
        };
        g.join_classic(&j, 9, &topics, &cfg, now).unwrap()
    };
    let sync = |g: &mut ConsumerGroup, id: &str, gen_id| {
        let r = SyncGroupRequest::default()
            .with_member_id(s(id))
            .with_generation_id(gen_id)
            .with_protocol_type(Some(s("consumer")))
            .with_protocol_name(Some(s("range")));
        let a = g.sync_classic(&r, &topics, &cfg, now).unwrap().assignment;
        decode_assignment(&a).unwrap().assigned_partitions.iter().map(|tp| tp.partitions.len()).sum::<usize>()
    };
    // Cooperative rejoin still owning both: revoke one first, at generation 5.
    let j = join(g, "c1", &[("t1", &[0, 1])]);
    assert_eq!((j.error_code, j.generation_id, j.leader.as_str()), (0, 5, ""));
    assert_eq!(sync(g, "c1", 5), 1);
    // Rejoin having revoked: moves to generation 6.
    let j = join(g, "c1", &[("t1", &[0])]);
    assert_eq!(j.generation_id, 6);
    assert_eq!(sync(g, "c1", 6), 1);
    let j = join(g, "c2", &[]); // eager: revoked everything before rejoining
    assert_eq!(j.generation_id, 6);
    assert_eq!(sync(g, "c2", 6), 2, "uniform keeps c2's two (2/1/1 split)");
    let r = g.heartbeat(hb("n", 6, None, Some(Assignment::new())), &topics, &all, &cfg, now).unwrap();
    assert_eq!(count(&r.assignment.unwrap()), 1, "the consumer member got the partition c1 released");
    assert_eq!(beat(g, "c1", 6), 0);
    assert_eq!(g.state(), "Stable");
    let total: usize = g.members.values().map(|m| m.assigned.values().map(BTreeMap::len).sum::<usize>()).sum();
    assert_eq!((total, g.owners.len()), (4, 4));
    // A classic member leaves: fenced, epoch bumped.
    let out = g.leave_classic(vec![MemberIdentity::default().with_member_id(s("c2"))]);
    assert_eq!(out[0].error_code, 0);
    assert_eq!(g.epoch, 7);
}

/// An empty classic group is simply replaced; an empty consumer group goes back to classic on a
/// JoinGroup (can_downgrade).
#[test]
fn empty_group_type_changes() {
    let (topics, now, cfg) = (topics(), Instant::now(), Config::default());
    let mut reg = Registry::default();
    reg.classic.insert("g".into(), Group::new());
    reg.consumer_heartbeat("g", hb("a", 0, Some(&["t1"]), Some(Assignment::new())), &topics, &all, &cfg, now).unwrap();
    assert!(reg.consumer.contains_key("g") && !reg.classic.contains_key("g"));
    let g = reg.consumer.get_mut("g").unwrap();
    assert!(!g.can_downgrade(&cfg));
    g.leave("a", None, LEAVE_EPOCH).unwrap();
    assert!(g.can_downgrade(&cfg));
    assert!(!g.can_downgrade(&ConsumerConfig { migration: Migration::Upgrade, ..cfg }));
}
