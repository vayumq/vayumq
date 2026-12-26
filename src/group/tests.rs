// SPDX-License-Identifier: AGPL-3.0-only
// Copyright (c) 2026 Cubiconix Technologies Private Limited

//! Group coordinator tests: rebalances, timeouts, static members, offset commits/fetches.
//! Edge cases cite the Kafka test they follow (reference/kafka/group-coordinator/src/test/).

use super::*;
use crate::data::Store;
use kafka_protocol::messages::join_group_request::JoinGroupRequestProtocol;
use kafka_protocol::messages::offset_commit_request::{OffsetCommitRequestPartition, OffsetCommitRequestTopic};
use kafka_protocol::messages::offset_fetch_request::OffsetFetchRequestGroup;
use kafka_protocol::messages::sync_group_request::SyncGroupRequestAssignment;

const G: &str = "g";

fn broker(dir: &Path) -> Arc<Broker> {
    Arc::new(Broker {
        store: Store::open(dir).unwrap(),
        groups: Coordinator::open(dir).unwrap(),
        txn: crate::txn::Coordinator::open(dir).unwrap(),
        node_id: 0,
        host: "localhost".into(),
        port: 9092,
        listeners: vec![],
        default_partitions: 1,
        cluster: None,
    })
}

fn tmpdir(name: &str) -> std::path::PathBuf {
    let d = std::env::temp_dir().join(format!("vayumq-group-{name}-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&d);
    d
}

fn join_req(member: &str, instance: Option<&str>) -> JoinGroupRequest {
    JoinGroupRequest::default()
        .with_group_id(GroupId(s(G)))
        .with_session_timeout_ms(10_000)
        .with_rebalance_timeout_ms(10_000)
        .with_member_id(s(member))
        .with_group_instance_id(instance.map(s))
        .with_protocol_type(s("consumer"))
        .with_protocols(vec![
            JoinGroupRequestProtocol::default().with_name(s("range")).with_metadata(Bytes::from_static(b"m")),
        ])
}

/// The request header's client id and the peer address, as server.rs passes them.
fn client() -> (String, String) {
    ("c1".into(), "/127.0.0.1".into())
}

/// Starts a JoinGroup (v9) for `member` ("" = new: does the MEMBER_ID_REQUIRED handshake first).
async fn join(b: &Arc<Broker>, member: &str) -> tokio::task::JoinHandle<JoinGroupResponse> {
    let mut id = member.to_string();
    if id.is_empty() {
        let r = join_group(b, join_req("", None), 9, client()).await;
        assert_eq!(r.error_code, MEMBER_ID_REQUIRED);
        id = r.member_id.to_string();
    }
    let b = b.clone();
    let h = tokio::spawn(async move { join_group(&b, join_req(&id, None), 9, client()).await });
    tokio::task::yield_now().await; // let it park before the caller goes on
    h
}

async fn sync(b: &Arc<Broker>, member: &str, gen_id: i32, assign: &[(&str, &'static [u8])]) -> SyncGroupResponse {
    let r = SyncGroupRequest::default()
        .with_group_id(GroupId(s(G)))
        .with_generation_id(gen_id)
        .with_member_id(s(member))
        .with_assignments(
            assign
                .iter()
                .map(|(m, a)| {
                    SyncGroupRequestAssignment::default().with_member_id(s(m)).with_assignment(Bytes::from_static(a))
                })
                .collect(),
        );
    sync_group(b, r, 5).await
}

async fn hb(b: &Arc<Broker>, member: &str, gen_id: i32) -> i16 {
    let r =
        HeartbeatRequest::default().with_group_id(GroupId(s(G))).with_generation_id(gen_id).with_member_id(s(member));
    heartbeat(b, r, 4).await.error_code
}

async fn state(b: &Arc<Broker>) -> (String, usize) {
    let d = describe_groups(b, DescribeGroupsRequest::default().with_groups(vec![GroupId(s(G))]), 5).await;
    (d.groups[0].group_state.to_string(), d.groups[0].members.len())
}

/// Two members reach Stable; returns (a, b, generation).
async fn two_stable(b: &Arc<Broker>) -> (String, String, i32) {
    let ja = join(b, "").await;
    let jb = join(b, "").await;
    let (ra, rb) = (ja.await.unwrap(), jb.await.unwrap()); // after the 3 s initial delay
    assert_eq!((ra.error_code, rb.error_code), (0, 0));
    assert_eq!(ra.generation_id, rb.generation_id);
    let (leader, follower) = if ra.leader == ra.member_id { (ra, rb) } else { (rb, ra) };
    assert_eq!(leader.members.len(), 2, "leader gets every member's metadata");
    assert!(follower.members.is_empty());
    let (l, f, g) = (leader.member_id.to_string(), follower.member_id.to_string(), leader.generation_id);
    let b2 = b.clone();
    let f2 = f.clone();
    let fs = tokio::spawn(async move { sync(&b2, &f2, g, &[]).await }); // follower parks until the leader syncs
    tokio::task::yield_now().await;
    let ls = sync(b, &l, g, &[(&l, b"L"), (&f, b"F")]).await;
    assert_eq!(&ls.assignment[..], b"L");
    assert_eq!(&fs.await.unwrap().assignment[..], b"F");
    assert_eq!(state(b).await, ("Stable".into(), 2));
    (l, f, g)
}

#[tokio::test(start_paused = true)]
async fn join_sync_rebalance_and_leave() {
    let dir = tmpdir("join");
    let b = broker(&dir);
    let (l, f, g) = two_stable(&b).await;
    assert_eq!(hb(&b, &l, g).await, 0);
    assert_eq!(hb(&b, &l, g + 1).await, ILLEGAL_GENERATION);
    assert_eq!(hb(&b, "nobody", g).await, UNKNOWN_MEMBER_ID);

    // A third member joins: the others learn of the rebalance through heartbeats and rejoin.
    let jc = join(&b, "").await;
    assert_eq!(state(&b).await.0, "PreparingRebalance");
    assert_eq!(hb(&b, &f, g).await, REBALANCE_IN_PROGRESS);
    let (jl, jf) = (join(&b, &l).await, join(&b, &f).await);
    let (rl, rf, rc) = (jl.await.unwrap(), jf.await.unwrap(), jc.await.unwrap());
    assert_eq!((rl.generation_id, rf.generation_id, rc.generation_id), (g + 1, g + 1, g + 1));
    assert_eq!(rl.members.len(), 3);
    assert_eq!(rl.protocol_name.as_deref(), Some("range"));
    assert_eq!(state(&b).await.0, "CompletingRebalance");

    // The new member leaves before syncing: back to rebalancing with the remaining two.
    let leave = LeaveGroupRequest::default()
        .with_group_id(GroupId(s(G)))
        .with_members(vec![MemberIdentity::default().with_member_id(rc.member_id.clone())]);
    assert_eq!(leave_group(&b, leave, 5).await.members[0].error_code, 0);
    assert_eq!(hb(&b, &l, g + 1).await, REBALANCE_IN_PROGRESS);
    let (jl, jf) = (join(&b, &l).await, join(&b, &f).await);
    let (rl, rf) = (jl.await.unwrap(), jf.await.unwrap());
    assert_eq!((rl.generation_id, rf.generation_id), (g + 2, g + 2));
    assert_eq!(rl.members.len(), 2);
    let _ = std::fs::remove_dir_all(&dir);
}

#[tokio::test(start_paused = true)]
async fn session_expiry_removes_member() {
    let dir = tmpdir("expiry");
    let b = broker(&dir);
    let (l, _f, g) = two_stable(&b).await;
    // Only the leader keeps heartbeating; the follower's 10 s session runs out.
    let mut code = 0;
    for _ in 0..10 {
        tokio::time::sleep(Duration::from_secs(3)).await;
        code = hb(&b, &l, g).await;
        if code != 0 {
            break;
        }
    }
    assert_eq!(code, REBALANCE_IN_PROGRESS);
    let r = join(&b, &l).await.await.unwrap();
    assert_eq!((r.error_code, r.generation_id, r.members.len()), (0, g + 1, 1));
    // And when the last member goes silent too, the group ends up Empty.
    assert_eq!(sync(&b, &l, g + 1, &[]).await.error_code, 0);
    tokio::time::sleep(Duration::from_secs(11)).await;
    assert_eq!(state(&b).await, ("Empty".into(), 0));
    let _ = std::fs::remove_dir_all(&dir);
}

#[tokio::test(start_paused = true)]
async fn static_member_rejoin_keeps_assignment() {
    let dir = tmpdir("static");
    let b = broker(&dir);
    let r = join_group(&b, join_req("", Some("i1")), 9, client()).await; // static: no MEMBER_ID_REQUIRED round
    assert_eq!(r.error_code, 0);
    let (old, g) = (r.member_id.to_string(), r.generation_id);
    assert_eq!(&sync(&b, &old, g, &[(&old, b"A")]).await.assignment[..], b"A");
    // Restarted instance: unknown member id, same instance id. Replaces the old id, no rebalance.
    let r = join_group(&b, join_req("", Some("i1")), 9, client()).await;
    assert_eq!((r.error_code, r.generation_id), (0, g));
    assert!(r.skip_assignment);
    let new = r.member_id.to_string();
    assert_ne!(new, old);
    assert_eq!(&sync(&b, &new, g, &[]).await.assignment[..], b"A");
    let fenced = HeartbeatRequest::default()
        .with_group_id(GroupId(s(G)))
        .with_generation_id(g)
        .with_member_id(s(&old))
        .with_group_instance_id(Some(s("i1")));
    assert_eq!(heartbeat(&b, fenced.clone(), 4).await.error_code, FENCED_INSTANCE_ID);
    assert_eq!(state(&b).await, ("Stable".into(), 1));
    // The replacement was written before it was answered: after a coordinator restart the old
    // id stays fenced (GroupMetadataManager.updateStaticMemberThenRebalanceOrCompleteJoin).
    drop(b);
    let b = broker(&dir);
    assert_eq!(heartbeat(&b, fenced, 4).await.error_code, FENCED_INSTANCE_ID);
    assert_eq!(hb(&b, &new, g).await, 0);
    let _ = std::fs::remove_dir_all(&dir);
}

fn commit_req(offset: i64) -> OffsetCommitRequest {
    OffsetCommitRequest::default()
        .with_group_id(GroupId(s(G)))
        .with_generation_id_or_member_epoch(-1) // assign()-style simple commit
        .with_topics(vec![OffsetCommitRequestTopic::default().with_name(TopicName(s("t"))).with_partitions(vec![
            OffsetCommitRequestPartition::default().with_partition_index(1).with_committed_offset(offset),
            OffsetCommitRequestPartition::default().with_partition_index(7).with_committed_offset(offset),
        ])])
}

async fn fetch_all(b: &Arc<Broker>) -> Vec<(String, i32, i64)> {
    let r = OffsetFetchRequest::default()
        .with_groups(vec![OffsetFetchRequestGroup::default().with_group_id(GroupId(s(G))).with_topics(None)]);
    let resp = offset_fetch(b, r, 9).await;
    let g = &resp.groups[0];
    g.topics
        .iter()
        .flat_map(|t| t.partitions.iter().map(|p| (t.name.to_string(), p.partition_index, p.committed_offset)))
        .collect()
}

#[tokio::test]
async fn offsets_survive_reopen() {
    let dir = tmpdir("offsets");
    {
        let b = broker(&dir);
        b.store.create_topic("t", 2).unwrap();
        let resp = offset_commit(&b, commit_req(5), 9).await;
        let codes: Vec<i16> = resp.topics[0].partitions.iter().map(|p| p.error_code).collect();
        assert_eq!(codes, vec![0, UNKNOWN_TOPIC_OR_PARTITION]);
        offset_commit(&b, commit_req(42), 8).await;
        // v1 single-group fetch, explicit partitions; unknown ones read as -1.
        let r = OffsetFetchRequest::default().with_group_id(GroupId(s(G))).with_topics(Some(vec![
            kafka_protocol::messages::offset_fetch_request::OffsetFetchRequestTopic::default()
                .with_name(TopicName(s("t")))
                .with_partition_indexes(vec![0, 1]),
        ]));
        let resp = offset_fetch(&b, r, 1).await;
        let got: Vec<i64> = resp.topics[0].partitions.iter().map(|p| p.committed_offset).collect();
        assert_eq!(got, vec![-1, 42]);
    }
    // Torn tail from a crash mid-append is dropped.
    let log = dir.join("consumer_offsets.log");
    let mut f = std::fs::OpenOptions::new().append(true).open(&log).unwrap();
    std::io::Write::write_all(&mut f, &[0, 0, 0, 40, 1, 2]).unwrap();
    drop(f);

    let b = broker(&dir);
    assert_eq!(fetch_all(&b).await, vec![("t".into(), 1, 42)]);
    let l = list_groups(&b, ListGroupsRequest::default(), 5).await;
    assert_eq!(l.groups[0].group_state.as_str(), "Empty");
    let d = delete_groups(&b, DeleteGroupsRequest::default().with_groups_names(vec![GroupId(s(G))]), 2).await;
    assert_eq!(d.results[0].error_code, 0);
    drop(b);
    let b = broker(&dir);
    assert!(fetch_all(&b).await.is_empty());
    assert!(list_groups(&b, ListGroupsRequest::default(), 5).await.groups.is_empty());
    let _ = std::fs::remove_dir_all(&dir);
}

/// GroupMetadataManagerTest.testReplayGroupMetadataRecords / testOnLoadedSchedulesClassicGroupMemberHeartbeats
/// / testOnLoadedSessionTimeoutExpiration: after a restart a group comes back Stable with its
/// members, generation and assignments (so a Kafka Connect worker keeps its member id and its
/// tasks), members that stay silent expire after their session timeout, and the emptied group
/// is stored too.
#[tokio::test(start_paused = true)]
async fn membership_survives_restart() {
    let dir = tmpdir("restart");
    let b = broker(&dir);
    let (l, f, g) = two_stable(&b).await;
    // DescribeGroups shows each member's client (kafka-consumer-groups.sh --members CLIENT-ID, HOST).
    let d = describe_groups(&b, DescribeGroupsRequest::default().with_groups(vec![GroupId(s(G))]), 5).await;
    let clients: Vec<_> =
        d.groups[0].members.iter().map(|m| (m.client_id.to_string(), m.client_host.to_string())).collect();
    assert_eq!(clients, vec![client(), client()]);
    // ClassicGroupMember ids start with the client id.
    assert!(d.groups[0].members.iter().all(|m| m.member_id.starts_with("c1-")));
    // ConsumerGroupDescribe on a classic group and an unknown one (kafka-consumer-groups.sh tries it first).
    let req = ConsumerGroupDescribeRequest::default().with_group_ids(vec![GroupId(s(G)), GroupId(s("nope"))]);
    let d = consumer_group_describe(&b, req, 0).await;
    let got: Vec<_> = d.groups.iter().map(|g| (g.error_code, g.error_message.as_deref().unwrap_or(""))).collect();
    let not_consumer = format!("Group {G} is not a consumer group.");
    assert_eq!(got, [(GROUP_ID_NOT_FOUND, not_consumer.as_str()), (GROUP_ID_NOT_FOUND, "Group nope not found.")]);
    drop(b);
    let b = broker(&dir);
    assert_eq!(state(&b).await, ("Stable".into(), 2));
    assert_eq!((hb(&b, &l, g).await, hb(&b, &f, g).await), (0, 0));
    assert_eq!(&sync(&b, &f, g, &[]).await.assignment[..], b"F");
    let d = describe_groups(&b, DescribeGroupsRequest::default().with_groups(vec![GroupId(s(G))]), 5).await;
    assert_eq!(d.groups[0].protocol_data.as_str(), "range");
    // The leader rejoining (as a Connect worker does) starts the next generation right away.
    let (jl, jf) = (join(&b, &l).await, join(&b, &f).await);
    let (rl, rf) = (jl.await.unwrap(), jf.await.unwrap());
    assert_eq!((rl.error_code, rl.generation_id, rf.generation_id), (0, g + 1, g + 1));
    assert_eq!(rl.leader.as_str(), l);
    drop(b);
    // Generation g+1 never synced, so it was never stored: the group reloads as of generation g.
    // Reloaded members are on the session timer: silent ones expire and the group empties.
    let b = broker(&dir);
    assert_eq!(state(&b).await, ("Stable".into(), 2));
    tokio::time::sleep(Duration::from_secs(11)).await;
    assert_eq!(state(&b).await, ("Empty".into(), 0));
    tokio::time::sleep(Duration::from_secs(1)).await; // let the tick's store task finish
    drop(b);
    let b = broker(&dir);
    assert_eq!(state(&b).await, ("Empty".into(), 0));
    let _ = std::fs::remove_dir_all(&dir);
}

// ---------------------------------------------------------------------------
// Edge cases from Kafka's group coordinator tests
// (reference/kafka/group-coordinator/src/test/java/org/apache/kafka/coordinator/group/
// GroupMetadataManagerTest.java, classic/ClassicGroupTest.java, OffsetMetadataManagerTest.java).

fn commit(member: &str, generation: i32, topic: &str, partition: i32, metadata: Option<String>) -> OffsetCommitRequest {
    OffsetCommitRequest::default()
        .with_group_id(GroupId(s(G)))
        .with_member_id(s(member))
        .with_generation_id_or_member_epoch(generation)
        .with_topics(vec![OffsetCommitRequestTopic::default().with_name(TopicName(s(topic))).with_partitions(vec![
            OffsetCommitRequestPartition::default()
                .with_partition_index(partition)
                .with_committed_offset(10)
                .with_committed_metadata(metadata.map(StrBytes::from_string)),
        ])])
}

async fn commit_code(b: &Arc<Broker>, r: OffsetCommitRequest, v: i16) -> i16 {
    offset_commit(b, r, v).await.topics[0].partitions[0].error_code
}

/// testJoinGroupShouldReceiveErrorIfGroupIdIsEmpty (GroupCoordinatorService), testJoinGroupWithTooSmall/
/// TooLargeSessionTimeout, testJoinGroupUnknownMemberIdWithNoExistingGroup (UNKNOWN_MEMBER_ID),
/// testJoinGroupInconsistentProtocolType / testJoinGroupWithEmptyProtocolType.
#[tokio::test(start_paused = true)]
async fn join_group_validation() {
    let dir = tmpdir("joinval");
    let b = broker(&dir);
    let code = |r: JoinGroupRequest| {
        let b = b.clone();
        async move { join_group(&b, r, 9, client()).await.error_code }
    };
    assert_eq!(code(join_req("", None).with_group_id(GroupId(s("")))).await, INVALID_GROUP_ID);
    assert_eq!(code(join_req("", None).with_session_timeout_ms(MIN_SESSION_MS - 1)).await, INVALID_SESSION_TIMEOUT);
    assert_eq!(code(join_req("", None).with_session_timeout_ms(MAX_SESSION_MS + 1)).await, INVALID_SESSION_TIMEOUT);
    assert_eq!(code(join_req("ghost", None)).await, UNKNOWN_MEMBER_ID); // no such group yet
    assert_eq!(code(join_req("", None).with_protocol_type(s(""))).await, INCONSISTENT_GROUP_PROTOCOL);
    assert_eq!(code(join_req("", None).with_protocols(vec![])).await, INCONSISTENT_GROUP_PROTOCOL);
    assert_eq!(code(join_req("", None).with_session_timeout_ms(MIN_SESSION_MS)).await, MEMBER_ID_REQUIRED);
    let (l, _f, _g) = two_stable(&b).await;
    // An existing group: another protocol type, or no common protocol, is inconsistent.
    assert_eq!(code(join_req("", None).with_protocol_type(s("connect"))).await, INCONSISTENT_GROUP_PROTOCOL);
    let other = vec![JoinGroupRequestProtocol::default().with_name(s("roundrobin")).with_metadata(Bytes::new())];
    assert_eq!(code(join_req("", None).with_protocols(other)).await, INCONSISTENT_GROUP_PROTOCOL);
    assert_eq!(code(join_req("member-unknown", None)).await, UNKNOWN_MEMBER_ID);
    assert_eq!(code(join_req(&l, Some("not-static"))).await, UNKNOWN_MEMBER_ID); // instance id unknown
    let _ = std::fs::remove_dir_all(&dir);
}

/// testSyncGroupFromUnknownGroup / testSyncGroupFromUnknownMember / testSyncGroupFromIllegalGeneration /
/// testJoinGroupFromUnchangedFollowerDoesRebalance-style: sync during PreparingRebalance and with
/// an inconsistent protocol name; heartbeat errors (testHeartbeatUnknownGroup, testHeartbeatDuringRebalanceCausesRebalanceInProgress).
#[tokio::test(start_paused = true)]
async fn sync_and_heartbeat_errors() {
    let dir = tmpdir("syncerr");
    let b = broker(&dir);
    assert_eq!(sync(&b, "x", 1, &[]).await.error_code, UNKNOWN_MEMBER_ID); // unknown group
    let empty = SyncGroupRequest::default().with_group_id(GroupId(s(""))).with_member_id(s("x"));
    assert_eq!(sync_group(&b, empty, 5).await.error_code, INVALID_GROUP_ID);
    let empty_hb = HeartbeatRequest::default().with_group_id(GroupId(s(""))).with_member_id(s("x"));
    assert_eq!(heartbeat(&b, empty_hb, 4).await.error_code, INVALID_GROUP_ID);
    assert_eq!(hb(&b, "x", 0).await, UNKNOWN_MEMBER_ID);
    let (l, f, g) = two_stable(&b).await;
    assert_eq!(sync(&b, "nobody", g, &[]).await.error_code, UNKNOWN_MEMBER_ID);
    assert_eq!(sync(&b, &f, g + 1, &[]).await.error_code, ILLEGAL_GENERATION);
    let wrong = SyncGroupRequest::default()
        .with_group_id(GroupId(s(G)))
        .with_generation_id(g)
        .with_member_id(s(&f))
        .with_protocol_name(Some(s("roundrobin")));
    assert_eq!(sync_group(&b, wrong, 5).await.error_code, INCONSISTENT_GROUP_PROTOCOL);
    // Stable: a late SyncGroup from a member just gets its assignment again.
    assert_eq!(&sync(&b, &f, g, &[]).await.assignment[..], b"F");
    // The leader rejoins with new metadata: PreparingRebalance; sync is refused, heartbeats say so.
    let changed = join_req(&l, None).with_protocols(vec![
        JoinGroupRequestProtocol::default().with_name(s("range")).with_metadata(Bytes::from_static(b"new")),
    ]);
    let b2 = b.clone();
    let jl = tokio::spawn(async move { join_group(&b2, changed, 9, client()).await });
    tokio::task::yield_now().await;
    assert_eq!(state(&b).await.0, "PreparingRebalance");
    assert_eq!(sync(&b, &f, g, &[]).await.error_code, REBALANCE_IN_PROGRESS);
    assert_eq!(hb(&b, &f, g).await, REBALANCE_IN_PROGRESS);
    let rf = join(&b, &f).await.await.unwrap();
    let rl = jl.await.unwrap();
    assert_eq!((rl.generation_id, rf.generation_id), (g + 1, g + 1));
    // Heartbeat with the old generation after the rebalance (testHeartbeatIllegalGeneration).
    assert_eq!(hb(&b, &f, g).await, ILLEGAL_GENERATION);
    assert_eq!(hb(&b, &f, g + 1).await, 0); // CompletingRebalance: heartbeats are fine
    let _ = std::fs::remove_dir_all(&dir);
}

/// testJoinGroupCompletingRebalanceSameMetadata (a member rejoining with unchanged metadata while
/// the group awaits SyncGroup gets the current generation, no new rebalance) and
/// testJoinGroupCompletingRebalanceChangedMetadata... rejoin with new metadata starts one.
#[tokio::test(start_paused = true)]
async fn rejoin_during_completing_rebalance() {
    let dir = tmpdir("rejoin");
    let b = broker(&dir);
    let ja = join(&b, "").await;
    let jb = join(&b, "").await;
    let (ra, rb) = (ja.await.unwrap(), jb.await.unwrap());
    let g = ra.generation_id;
    assert_eq!(state(&b).await.0, "CompletingRebalance");
    let again = join_group(&b, join_req(&rb.member_id, None), 9, client()).await;
    assert_eq!((again.error_code, again.generation_id), (0, g));
    assert_eq!(state(&b).await.0, "CompletingRebalance");
    let changed = join_req(&rb.member_id, None).with_protocols(vec![
        JoinGroupRequestProtocol::default().with_name(s("range")).with_metadata(Bytes::from_static(b"zz")),
    ]);
    let b2 = b.clone();
    let h = tokio::spawn(async move { join_group(&b2, changed, 9, client()).await });
    tokio::task::yield_now().await;
    assert_eq!(state(&b).await.0, "PreparingRebalance");
    let ra2 = join(&b, &ra.member_id).await.await.unwrap();
    assert_eq!((ra2.generation_id, h.await.unwrap().generation_id), (g + 1, g + 1));
    let _ = std::fs::remove_dir_all(&dir);
}

/// ClassicGroup pending-sync expiry (GroupMetadataManager.expirePendingSync,
/// testSyncGroupFollowerTimeout-style): a member that never sends SyncGroup is removed after the
/// rebalance timeout and the group rebalances without it.
#[tokio::test(start_paused = true)]
async fn member_that_never_syncs_is_removed() {
    let dir = tmpdir("nosync");
    let b = broker(&dir);
    let ja = join(&b, "").await;
    let jb = join(&b, "").await;
    let (ra, rb) = (ja.await.unwrap(), jb.await.unwrap());
    let (leader, follower) = if ra.leader == ra.member_id { (ra, rb) } else { (rb, ra) };
    let (l, g) = (leader.member_id.to_string(), leader.generation_id);
    assert_eq!(sync(&b, &l, g, &[(&l, b"L")]).await.error_code, 0);
    assert_eq!(state(&b).await, ("Stable".into(), 2));
    tokio::time::sleep(Duration::from_secs(5)).await;
    assert_eq!(hb(&b, &l, g).await, 0); // the leader stays alive
    tokio::time::sleep(Duration::from_secs(6)).await; // past the 10 s rebalance timeout
    assert_eq!(hb(&b, &follower.member_id, g).await, UNKNOWN_MEMBER_ID);
    assert_eq!(hb(&b, &l, g).await, REBALANCE_IN_PROGRESS);
    let r = join(&b, &l).await.await.unwrap();
    assert_eq!((r.generation_id, r.members.len()), (g + 1, 1));
    let _ = std::fs::remove_dir_all(&dir);
}

/// OffsetMetadataManagerTest: testGenericGroupOffsetCommitWithUnknownGroup (GROUP_ID_NOT_FOUND from
/// v9, ILLEGAL_GENERATION before), WithIllegalGeneration, WithUnknownMemberId, WhileInCompletingRebalanceState,
/// WithEmptyMemberIdAndGeneration on a non-empty group, testOffsetCommitWithOffsetMetadataTooLarge;
/// commits to unknown/deleted topics; the empty group id is accepted (GroupCoordinatorService
/// "backwards compatibility"); ids too long for the offsets log are INVALID_GROUP_ID.
#[tokio::test(start_paused = true)]
async fn offset_commit_validation() {
    let dir = tmpdir("commitval");
    let b = broker(&dir);
    b.store.create_topic("t", 1).unwrap();
    assert_eq!(commit_code(&b, commit("m", 1, "t", 0, None), 9).await, GROUP_ID_NOT_FOUND);
    assert_eq!(commit_code(&b, commit("m", 1, "t", 0, None), 8).await, ILLEGAL_GENERATION);
    assert_eq!(commit_code(&b, commit("", -1, "t", 0, None).with_group_id(GroupId(s(""))), 9).await, 0);
    assert_eq!(
        commit_code(&b, commit("", -1, "t", 0, None).with_group_id(GroupId(s(&"g".repeat(40_000)))), 9).await,
        INVALID_GROUP_ID
    );
    assert_eq!(commit_code(&b, commit("", -1, "nope", 0, None), 9).await, UNKNOWN_TOPIC_OR_PARTITION);
    assert_eq!(commit_code(&b, commit("", -1, "t", 1, None), 9).await, UNKNOWN_TOPIC_OR_PARTITION);
    assert_eq!(commit_code(&b, commit("", -1, "t", -1, None), 9).await, UNKNOWN_TOPIC_OR_PARTITION);
    assert_eq!(commit_code(&b, commit("", -1, "t", 0, Some("m".repeat(OFFSET_METADATA_MAX))), 9).await, 0);
    assert_eq!(
        commit_code(&b, commit("", -1, "t", 0, Some("m".repeat(OFFSET_METADATA_MAX + 1))), 9).await,
        OFFSET_METADATA_TOO_LARGE
    );

    // A group in CompletingRebalance, then Stable.
    let ja = join(&b, "").await;
    let jb = join(&b, "").await;
    let (ra, rb) = (ja.await.unwrap(), jb.await.unwrap());
    let g = ra.generation_id;
    let a = ra.member_id.to_string();
    assert_eq!(commit_code(&b, commit(&a, g, "t", 0, None), 9).await, REBALANCE_IN_PROGRESS);
    let (leader, follower) = if ra.leader == ra.member_id {
        (a.clone(), rb.member_id.to_string())
    } else {
        (rb.member_id.to_string(), a.clone())
    };
    let b2 = b.clone();
    let f2 = follower.clone();
    let fs = tokio::spawn(async move { sync(&b2, &f2, g, &[]).await });
    tokio::task::yield_now().await;
    sync(&b, &leader, g, &[]).await;
    fs.await.unwrap();
    assert_eq!(commit_code(&b, commit(&a, g, "t", 0, None), 9).await, 0);
    assert_eq!(commit_code(&b, commit(&a, g - 1, "t", 0, None), 9).await, ILLEGAL_GENERATION);
    assert_eq!(commit_code(&b, commit("intruder", g, "t", 0, None), 9).await, UNKNOWN_MEMBER_ID);
    assert_eq!(commit_code(&b, commit("", -1, "t", 0, None), 9).await, UNKNOWN_MEMBER_ID); // simple commit to a live group
    let _ = std::fs::remove_dir_all(&dir);
}

/// G2: validation and queueing are one step (Kafka runs both in one coordinator event). A commit
/// validated before a rebalance completed is ordered before it, even while it waits for the
/// write; one validated after it is refused.
#[tokio::test(start_paused = true)]
async fn offset_commit_is_validated_where_it_queues() {
    use std::sync::atomic::{AtomicBool, Ordering};
    let dir = tmpdir("commit-race");
    let b = broker(&dir);
    b.store.create_topic("t", 1).unwrap();
    let (l, _f, g) = two_stable(&b).await;
    let (early, late) = b
        .groups
        .offsets
        .with_writer_held(G, async {
            // The request's bytes (here its topic name) are freed once it is queued, so the
            // connection reads the next request meanwhile (server.rs `Release`).
            struct Frame(Arc<AtomicBool>);
            impl AsRef<[u8]> for Frame {
                fn as_ref(&self) -> &[u8] {
                    b"t"
                }
            }
            impl Drop for Frame {
                fn drop(&mut self) {
                    self.0.store(true, Ordering::SeqCst);
                }
            }
            let freed = Arc::new(AtomicBool::new(false));
            let mut r = commit(&l, g, "t", 0, None);
            let name = bytes::Bytes::from_owner(Frame(freed.clone()));
            r.topics[0].name = TopicName(StrBytes::from_utf8(name).unwrap());
            let early = tokio::spawn(offset_commit(&b, r, 9));
            for _ in 0..10 {
                tokio::task::yield_now().await; // validated and queued, waiting for the writer
            }
            assert!(freed.load(Ordering::SeqCst), "queued commits hold no request bytes");
            b.groups.groups.lock().unwrap().classic.get_mut(G).unwrap().generation += 1; // rebalanced
            let late = tokio::spawn(offset_commit(&b, commit(&l, g, "t", 0, None), 9));
            for _ in 0..10 {
                tokio::task::yield_now().await;
            }
            assert!(!early.is_finished(), "answered once durable");
            (early, late)
        })
        .await;
    let code = |r: OffsetCommitResponse| r.topics[0].partitions[0].error_code;
    assert_eq!(code(early.await.unwrap()), 0);
    assert_eq!(code(late.await.unwrap()), ILLEGAL_GENERATION);
    let _ = std::fs::remove_dir_all(&dir);
}

/// testFetchOffsetsWithUnknownGroup / testFetchAllOffsetsWithUnknownGroup (offsets read as -1,
/// no error), testDeleteGroupsWithUnknownGroup / NonEmptyGroup, LeaveGroup unknown group/member.
#[tokio::test(start_paused = true)]
async fn unknown_groups_and_members() {
    let dir = tmpdir("unknown");
    let b = broker(&dir);
    let r = OffsetFetchRequest::default().with_groups(vec![
        OffsetFetchRequestGroup::default().with_group_id(GroupId(s("nobody"))).with_topics(Some(vec![
            kafka_protocol::messages::offset_fetch_request::OffsetFetchRequestTopics::default()
                .with_name(TopicName(s("t")))
                .with_partition_indexes(vec![0, 3]),
        ])),
    ]);
    let resp = offset_fetch(&b, r, 9).await;
    assert_eq!(resp.groups[0].error_code, 0);
    let got: Vec<(i64, i16)> =
        resp.groups[0].topics[0].partitions.iter().map(|p| (p.committed_offset, p.error_code)).collect();
    assert_eq!(got, vec![(-1, 0), (-1, 0)]);
    assert!(fetch_all(&b).await.is_empty());
    let del = |names: Vec<&str>| {
        DeleteGroupsRequest::default().with_groups_names(names.into_iter().map(|n| GroupId(s(n))).collect())
    };
    assert_eq!(delete_groups(&b, del(vec!["nobody"]), 2).await.results[0].error_code, GROUP_ID_NOT_FOUND);
    let leave = |member: &str| {
        LeaveGroupRequest::default()
            .with_group_id(GroupId(s(G)))
            .with_members(vec![MemberIdentity::default().with_member_id(s(member))])
    };
    assert_eq!(leave_group(&b, leave("x"), 5).await.error_code, UNKNOWN_MEMBER_ID); // unknown group
    let empty = LeaveGroupRequest::default().with_group_id(GroupId(s(""))).with_member_id(s("x"));
    assert_eq!(leave_group(&b, empty, 1).await.error_code, INVALID_GROUP_ID);
    let (l, _f, _g) = two_stable(&b).await;
    assert_eq!(delete_groups(&b, del(vec![G]), 2).await.results[0].error_code, NON_EMPTY_GROUP);
    let r = leave_group(&b, leave("stranger"), 5).await;
    assert_eq!((r.error_code, r.members[0].error_code), (0, UNKNOWN_MEMBER_ID));
    let old = LeaveGroupRequest::default().with_group_id(GroupId(s(G))).with_member_id(s("stranger"));
    assert_eq!(leave_group(&b, old, 2).await.error_code, UNKNOWN_MEMBER_ID); // v0-2: top-level
    assert_eq!(leave_group(&b, leave(&l), 5).await.members[0].error_code, 0);
    assert_eq!(state(&b).await, ("PreparingRebalance".into(), 1));
    let _ = std::fs::remove_dir_all(&dir);
}

/// Kafka's GroupCoordinator.onPartitionsDeleted: deleting a topic drops every group's offsets
/// for it, durably, so a recreated topic with the same name doesn't resume from stale offsets.
#[tokio::test]
async fn deleted_topic_offsets_are_dropped() {
    let dir = tmpdir("deltopic");
    {
        let b = broker(&dir);
        b.store.create_topic("t", 2).unwrap();
        b.store.create_topic("keep", 1).unwrap();
        assert_eq!(commit_code(&b, commit("", -1, "t", 1, None), 9).await, 0);
        assert_eq!(commit_code(&b, commit("", -1, "keep", 0, None), 9).await, 0);
        crate::admin::delete_topic(&b, "t").await.unwrap();
        b.store.create_topic("t", 2).unwrap();
        assert_eq!(fetch_all(&b).await, vec![("keep".into(), 0, 10)]);
    }
    let b = broker(&dir);
    assert_eq!(fetch_all(&b).await, vec![("keep".into(), 0, 10)]);
    let _ = std::fs::remove_dir_all(&dir);
}

fn cg_hb(member: &str, epoch: i32, owned: Option<Vec<(Uuid, Vec<i32>)>>) -> ConsumerGroupHeartbeatRequest {
    use kafka_protocol::messages::consumer_group_heartbeat_request::TopicPartitions as Tp;
    let join = epoch == 0;
    ConsumerGroupHeartbeatRequest::default()
        .with_group_id(GroupId(s(G)))
        .with_member_id(s(member))
        .with_member_epoch(epoch)
        .with_rebalance_timeout_ms(if join { 30_000 } else { -1 })
        .with_subscribed_topic_names(join.then(|| vec![TopicName(s("t"))]))
        .with_topic_partitions(
            owned.map(|o| o.into_iter().map(|(t, ps)| Tp::default().with_topic_id(t).with_partitions(ps)).collect()),
        )
}

async fn cg(b: &Arc<Broker>, r: ConsumerGroupHeartbeatRequest) -> ConsumerGroupHeartbeatResponse {
    consumer_group_heartbeat(b, r, 1, ("c".into(), "/127.0.0.1".into()), &|_| true).await
}

/// The KIP-848 handlers end to end: join, epochs survive a coordinator restart (the snapshot in
/// the group log), ListGroups types, DescribeGroups vs ConsumerGroupDescribe, OffsetCommit
/// member-epoch checks, DeleteGroups.
#[tokio::test]
async fn consumer_protocol_group_survives_restart() {
    let dir = tmpdir("cgproto");
    let (id, epoch) = {
        let b = broker(&dir);
        b.store.create_topic("t", 3).unwrap();
        let bad = cg(&b, cg_hb("", 0, Some(vec![])).with_subscribed_topic_names(None)).await;
        assert_eq!(bad.error_code, INVALID_REQUEST);
        let bad = cg(&b, cg_hb("m1", 0, Some(vec![])).with_server_assignor(Some(s("sticky")))).await;
        assert_eq!(bad.error_code, consumer::UNSUPPORTED_ASSIGNOR);
        let r = cg(&b, cg_hb("m1", 0, Some(vec![]))).await;
        assert_eq!((r.error_code, r.member_epoch), (0, 1));
        let a = r.assignment.unwrap();
        assert_eq!(a.topic_partitions[0].partitions, vec![0, 1, 2]);
        let c = commit("m1", 2, "t", 0, None);
        assert_eq!(commit_code(&b, c, 9).await, consumer::STALE_MEMBER_EPOCH);
        assert_eq!(commit_code(&b, commit("m1", 1, "t", 0, None), 9).await, 0);
        ("m1".to_string(), r.member_epoch)
    };
    let b = broker(&dir);
    let topic = b.topic_info("t").unwrap().id;
    let r = cg(&b, cg_hb(&id, epoch, Some(vec![(topic, vec![0, 1, 2])]))).await;
    assert_eq!((r.error_code, r.member_epoch), (0, epoch), "same epoch after the restart");
    let l = list_groups(&b, ListGroupsRequest::default(), 5).await;
    assert_eq!((l.groups[0].group_type.as_str(), l.groups[0].group_state.as_str()), ("consumer", "Stable"));
    let typed = ListGroupsRequest::default().with_types_filter(vec![s("classic")]);
    assert!(list_groups(&b, typed, 5).await.groups.is_empty());
    let names = vec![GroupId(s(G)), GroupId(s("nope"))];
    let d = describe_groups(&b, DescribeGroupsRequest::default().with_groups(names), 6).await;
    let got: Vec<_> = d.groups.iter().map(|g| (g.error_code, g.error_message.as_deref().unwrap_or(""))).collect();
    let not_classic = format!("Group {G} is not a classic group.");
    assert_eq!(got, [(GROUP_ID_NOT_FOUND, not_classic.as_str()), (GROUP_ID_NOT_FOUND, "Group nope not found.")]);
    let req = ConsumerGroupDescribeRequest::default().with_group_ids(vec![GroupId(s(G))]);
    let d = consumer_group_describe(&b, req, 0).await;
    assert_eq!((d.groups[0].error_code, d.groups[0].group_state.as_str(), d.groups[0].members.len()), (0, "Stable", 1));
    assert_eq!(fetch_all(&b).await, vec![("t".into(), 0, 10)]);
    let del = DeleteGroupsRequest::default().with_groups_names(vec![GroupId(s(G))]);
    assert_eq!(delete_groups(&b, del.clone(), 2).await.results[0].error_code, NON_EMPTY_GROUP);
    assert_eq!(cg(&b, cg_hb(&id, consumer::LEAVE_EPOCH, None)).await.error_code, 0);
    assert_eq!(delete_groups(&b, del, 2).await.results[0].error_code, 0);
    drop(b);
    let b = broker(&dir);
    assert!(list_groups(&b, ListGroupsRequest::default(), 5).await.groups.is_empty());
    let _ = std::fs::remove_dir_all(&dir);
}

fn offset_delete_req(group: &str, topic: &str, parts: &[i32]) -> OffsetDeleteRequest {
    use kafka_protocol::messages::offset_delete_request::{OffsetDeleteRequestPartition, OffsetDeleteRequestTopic};
    OffsetDeleteRequest::default().with_group_id(GroupId(s(group))).with_topics(vec![
        OffsetDeleteRequestTopic::default().with_name(TopicName(s(topic))).with_partitions(
            parts.iter().map(|p| OffsetDeleteRequestPartition::default().with_partition_index(*p)).collect(),
        ),
    ])
}

fn codes(r: &OffsetDeleteResponse) -> Vec<i16> {
    r.topics.iter().flat_map(|t| t.partitions.iter().map(|p| p.error_code)).collect()
}

/// OffsetMetadataManagerTest.testDeleteOffsets / testDeleteGroupOffsetsWithSubscribedTopic,
/// ClassicGroupTest.testValidateOffsetDelete: unsubscribed offsets go (and stay gone after a
/// restart), subscribed topics and unknown partitions are refused, a non-consumer group that has
/// members refuses the whole request.
#[tokio::test]
async fn offset_delete_rules() {
    let dir = tmpdir("offsetdelete");
    {
        let b = broker(&dir);
        b.store.create_topic("t", 2).unwrap();
        offset_commit(&b, commit_req(42), 9).await;
        let nobody = offset_delete(&b, offset_delete_req("nobody", "t", &[1]), 0).await;
        assert_eq!(nobody.error_code, GROUP_ID_NOT_FOUND);
        let r = offset_delete(&b, offset_delete_req(G, "t", &[1, 0, 9]), 0).await;
        assert_eq!((r.error_code, codes(&r)), (0, vec![0, 0, UNKNOWN_TOPIC_OR_PARTITION]));
        assert!(fetch_all(&b).await.is_empty());
        // A consumer-protocol member whose metadata doesn't parse: every topic counts as subscribed.
        offset_commit(&b, commit_req(43), 9).await;
        let _m = join(&b, "").await;
        let r = offset_delete(&b, offset_delete_req(G, "t", &[1]), 0).await;
        assert_eq!(codes(&r), vec![GROUP_SUBSCRIBED_TO_TOPIC]);
    }
    let b = broker(&dir);
    assert_eq!(fetch_all(&b).await, vec![("t".into(), 1, 43)]); // the delete was durable, the later commit too

    // A non-empty group of another protocol type refuses (NON_EMPTY_GROUP).
    let dir2 = tmpdir("offsetdelete2");
    let b = broker(&dir2);
    let first = join_group(&b, join_req("", None).with_protocol_type(s("connect")), 9, client()).await;
    let id = first.member_id.to_string();
    let b2 = b.clone();
    let _m = tokio::spawn(async move {
        join_group(&b2, join_req(&id, None).with_protocol_type(s("connect")), 9, client()).await
    });
    tokio::task::yield_now().await;
    assert_eq!(offset_delete(&b, offset_delete_req(G, "t", &[1]), 0).await.error_code, NON_EMPTY_GROUP);
    let _ = std::fs::remove_dir_all(&dir);
    let _ = std::fs::remove_dir_all(&dir2);
}
