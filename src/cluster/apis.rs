// SPDX-License-Identifier: AGPL-3.0-only
// Copyright (c) 2026 Cubiconix Technologies Private Limited

//! Kafka APIs for operating a cluster, as KafkaApis / ControllerApis answer them:
//! AlterPartitionReassignments, ListPartitionReassignments (`kafka-reassign-partitions.sh`),
//! ElectLeaders (`kafka-leader-election.sh`), AddRaftVoter / RemoveRaftVoter / DescribeQuorum
//! (KIP-853, `kafka-metadata-quorum.sh`, `vayu cluster`), plus two read APIs that also work on a
//! single node: OffsetForLeaderEpoch (KIP-320 truncation detection by consumers) and
//! DescribeTopicPartitions (KIP-966, newer `kafka-topics.sh --describe`).
//!
//! Every change goes through the controller as a metadata command (`meta.rs`), so the rules and
//! error codes live there; this file maps requests and replies, and checks authorization:
//! ALTER on the cluster for changes, DESCRIBE on the cluster for reads, DESCRIBE on the topic
//! for the per-topic reads.

use kafka_protocol::messages::alter_partition_reassignments_response::{
    ReassignablePartitionResponse, ReassignableTopicResponse,
};
use kafka_protocol::messages::describe_quorum_response::{self as dq, ReplicaState};
use kafka_protocol::messages::describe_topic_partitions_response::{
    Cursor, DescribeTopicPartitionsResponsePartition, DescribeTopicPartitionsResponseTopic,
};
use kafka_protocol::messages::elect_leaders_response::{PartitionResult, ReplicaElectionResult};
use kafka_protocol::messages::list_partition_reassignments_response::{
    OngoingPartitionReassignment, OngoingTopicReassignment,
};
use kafka_protocol::messages::offset_for_leader_epoch_response::{EpochEndOffset, OffsetForLeaderTopicResult};
use kafka_protocol::messages::*;
use kafka_protocol::protocol::StrBytes;

use super::{Change, Cmd, Election, NO_LEADER};
use crate::auth::{self, Authz, acl};
use crate::server::Broker;

pub const SUPPORTED: &[(ApiKey, i16, i16)] = &[
    (ApiKey::OffsetForLeaderEpoch, 2, 4),
    (ApiKey::ElectLeaders, 0, 2),
    (ApiKey::AlterPartitionReassignments, 0, 1),
    (ApiKey::ListPartitionReassignments, 0, 0),
    (ApiKey::DescribeQuorum, 0, 2),
    (ApiKey::AddRaftVoter, 0, 0),
    (ApiKey::RemoveRaftVoter, 0, 0),
    (ApiKey::DescribeTopicPartitions, 0, 0),
    (ApiKey::DescribeLogDirs, 1, 4),
    (ApiKey::AlterReplicaLogDirs, 1, 2),
];

/// Private flexible Kafka request tag ("VAYU") guarding moves and the final voter
/// removal against an interrupted or superseded remove-node. Untagged clients are unchanged.
pub(super) const DRAIN_TAG: i32 = 0x56415955;
/// RemoveRaftVoter tagged field from `vayu cluster recover`: the JSON list of lost brokers.
pub(super) const RECOVER_TAG: i32 = 0x56415956;
/// AddRaftVoter tagged field from `vayu cluster add-node --broker-only` (any value): add the
/// node as, or demote it to, a broker-only learner. Older brokers ignore it, so the CLI checks
/// the resulting role.
pub(super) const BROKER_ONLY_TAG: i32 = 0x56415957;

const UNKNOWN_TOPIC_OR_PARTITION: i16 = 3;
const LEADER_NOT_AVAILABLE: i16 = 5;
const INVALID_TOPIC_EXCEPTION: i16 = 17;
const INVALID_REQUEST: i16 = 42;
const KAFKA_STORAGE_ERROR: i16 = 56;
const ELECTION_NOT_NEEDED: i16 = 84;
/// The metadata "topic" DescribeQuorum reports on (Kafka's __cluster_metadata).
const METADATA_TOPIC: &str = "__cluster_metadata";
/// KRaft's max.request.partition.size.limit default.
const MAX_PARTITIONS_PER_RESPONSE: i32 = 2000;

fn s(v: impl Into<String>) -> StrBytes {
    StrBytes::from_string(v.into())
}

fn ids(v: &[i32]) -> Vec<BrokerId> {
    v.iter().map(|r| BrokerId(*r)).collect()
}

fn not_a_cluster() -> (i16, String) {
    (INVALID_REQUEST, "this broker runs as a single node: start it with --node-id and --peers to form a cluster".into())
}

pub async fn alter_reassignments(
    b: &Broker,
    az: &Authz,
    r: AlterPartitionReassignmentsRequest,
) -> AlterPartitionReassignmentsResponse {
    let resp = AlterPartitionReassignmentsResponse::default()
        .with_error_message(None)
        .with_allow_replication_factor_change(r.allow_replication_factor_change);
    if !az.cluster(acl::ALTER) {
        return resp.with_error_code(auth::CLUSTER_AUTHORIZATION_FAILED);
    }
    let drain = match r.unknown_tagged_fields.get(&DRAIN_TAG) {
        Some(bytes) => match serde_json::from_slice(bytes) {
            Ok(guard) => Some(guard),
            Err(_) => return resp.with_error_code(INVALID_REQUEST),
        },
        None => None,
    };
    let mut topics = vec![];
    for t in r.topics {
        let mut parts = vec![];
        for p in t.partitions {
            let cmd = Cmd::Reassign {
                topic: t.name.to_string(),
                partition: p.partition_index,
                target: p.replicas.map(|v| v.iter().map(|r| r.0).collect()),
                allow_rf_change: r.allow_replication_factor_change,
                drain,
            };
            let res = match &b.cluster {
                Some(c) => c.propose(cmd).await,
                None => Err(not_a_cluster()),
            };
            let (code, msg) = res.err().unwrap_or((0, String::new()));
            parts.push(
                ReassignablePartitionResponse::default()
                    .with_partition_index(p.partition_index)
                    .with_error_code(code)
                    .with_error_message((code != 0).then(|| s(msg))),
            );
        }
        topics.push(ReassignableTopicResponse::default().with_name(t.name).with_partitions(parts));
    }
    resp.with_responses(topics)
}

pub fn list_reassignments(
    b: &Broker,
    az: &Authz,
    r: ListPartitionReassignmentsRequest,
) -> ListPartitionReassignmentsResponse {
    let resp = ListPartitionReassignmentsResponse::default().with_error_message(None);
    if !az.cluster(acl::DESCRIBE) {
        return resp.with_error_code(auth::CLUSTER_AUTHORIZATION_FAILED);
    }
    let Some(c) = &b.cluster else { return resp };
    let m = c.meta();
    let ongoing = |name: &str, wanted: Option<&[i32]>| -> Option<OngoingTopicReassignment> {
        let t = m.topics.get(name)?;
        let parts: Vec<_> = t
            .parts
            .iter()
            .enumerate()
            .filter(|(i, p)| p.reassigning() && wanted.is_none_or(|w| w.contains(&(*i as i32))))
            .map(|(i, p)| {
                OngoingPartitionReassignment::default()
                    .with_partition_index(i as i32)
                    .with_replicas(ids(&p.replicas))
                    .with_adding_replicas(ids(&p.adding))
                    .with_removing_replicas(ids(&p.removing))
            })
            .collect();
        (!parts.is_empty())
            .then(|| OngoingTopicReassignment::default().with_name(TopicName(s(name))).with_partitions(parts))
    };
    let topics = match r.topics {
        None => m.topics.keys().filter_map(|n| ongoing(n, None)).collect(),
        Some(ts) => ts.iter().filter_map(|t| ongoing(&t.name, Some(&t.partition_indexes))).collect(),
    };
    resp.with_topics(topics)
}

pub async fn elect_leaders(b: &Broker, az: &Authz, r: ElectLeadersRequest, version: i16) -> ElectLeadersResponse {
    let resp = ElectLeadersResponse::default();
    if !az.cluster(acl::ALTER) {
        // v0 has no top-level error: every partition carries it (KafkaApis.handleElectLeaders).
        let results = r
            .topic_partitions
            .unwrap_or_default()
            .into_iter()
            .map(|t| {
                let parts = t
                    .partitions
                    .iter()
                    .map(|p| {
                        PartitionResult::default()
                            .with_partition_id(*p)
                            .with_error_code(auth::CLUSTER_AUTHORIZATION_FAILED)
                            .with_error_message(None)
                    })
                    .collect();
                ReplicaElectionResult::default().with_topic(t.topic).with_partition_result(parts)
            })
            .collect();
        let code = if version >= 1 { auth::CLUSTER_AUTHORIZATION_FAILED } else { 0 };
        return resp.with_error_code(code).with_replica_election_results(results);
    }
    // ElectionType: 0 preferred, 1 unclean (v0 is always preferred).
    let election = match r.election_type {
        0 => Election::Preferred,
        1 => Election::Unclean,
        t => {
            tracing::debug!("ElectLeaders: unknown election type {t}");
            return resp.with_error_code(INVALID_REQUEST);
        }
    };
    let all = r.topic_partitions.is_none();
    let wanted: Vec<(String, Vec<i32>)> = match r.topic_partitions {
        Some(ts) => ts.into_iter().map(|t| (t.topic.to_string(), t.partitions)).collect(),
        None => match &b.cluster {
            Some(c) => c.meta().topics.iter().map(|(n, t)| (n.clone(), (0..t.parts.len() as i32).collect())).collect(),
            None => b.store.topics().into_iter().map(|t| (t.name, (0..t.partitions).collect())).collect(),
        },
    };
    let mut results = vec![];
    for (topic, partitions) in wanted {
        let mut out = vec![];
        for partition in partitions {
            let res = match &b.cluster {
                Some(c) => c.propose(Cmd::Elect { topic: topic.clone(), partition, election }).await,
                // A single node is every partition's only replica and leader.
                None if b.store.topic(&topic).is_some_and(|t| (0..t.partitions).contains(&partition)) => {
                    Err((ELECTION_NOT_NEEDED, "Leader election not needed for topic partition.".into()))
                }
                None => Err((UNKNOWN_TOPIC_OR_PARTITION, format!("No such partition as {topic}-{partition}"))),
            };
            let (code, msg) = res.err().unwrap_or((0, String::new()));
            // Electing every partition reports only the ones that needed it (ReplicationControlManager).
            if all && code == ELECTION_NOT_NEEDED {
                continue;
            }
            out.push(
                PartitionResult::default()
                    .with_partition_id(partition)
                    .with_error_code(code)
                    .with_error_message((code != 0).then(|| s(msg))),
            );
        }
        results.push(ReplicaElectionResult::default().with_topic(TopicName(s(topic))).with_partition_result(out));
    }
    resp.with_replica_election_results(results)
}

pub async fn add_raft_voter(b: &Broker, az: &Authz, r: AddRaftVoterRequest) -> AddRaftVoterResponse {
    let resp = AddRaftVoterResponse::default();
    if !az.cluster(acl::ALTER) {
        return resp.with_error_code(auth::CLUSTER_AUTHORIZATION_FAILED);
    }
    let res = match (&b.cluster, r.listeners.first()) {
        (None, _) => Err(not_a_cluster()),
        (Some(_), None) => {
            Err((INVALID_REQUEST, "AddRaftVoter needs the node's internal address as a listener".into()))
        }
        (Some(c), Some(l)) => {
            let addr = if l.host.contains(':') {
                format!("[{}]:{}", l.host, l.port)
            } else {
                format!("{}:{}", l.host, l.port)
            };
            let broker_only = r.unknown_tagged_fields.contains_key(&BROKER_ONLY_TAG);
            c.change(Change::Add { node: r.voter_id, addr, broker_only }).await
        }
    };
    match res {
        Ok(()) => resp,
        Err((code, msg)) => resp.with_error_code(code).with_error_message(Some(s(msg))),
    }
}

pub async fn remove_raft_voter(b: &Broker, az: &Authz, r: RemoveRaftVoterRequest) -> RemoveRaftVoterResponse {
    let resp = RemoveRaftVoterResponse::default();
    if !az.cluster(acl::ALTER) {
        return resp.with_error_code(auth::CLUSTER_AUTHORIZATION_FAILED);
    }
    let change = if let Some(bytes) = r.unknown_tagged_fields.get(&RECOVER_TAG) {
        match serde_json::from_slice::<Vec<i32>>(bytes) {
            Ok(dead) => Change::Recover { dead },
            Err(_) => return resp.with_error_code(INVALID_REQUEST),
        }
    } else {
        let token = match r.unknown_tagged_fields.get(&DRAIN_TAG) {
            Some(bytes) => match uuid::Uuid::from_slice(bytes) {
                Ok(token) => Some(token),
                Err(_) => return resp.with_error_code(INVALID_REQUEST),
            },
            None => None,
        };
        Change::Remove { node: r.voter_id, token }
    };
    let res = match &b.cluster {
        None => Err(not_a_cluster()),
        Some(c) => c.change(change).await,
    };
    match res {
        Ok(()) => resp,
        Err((code, msg)) => resp.with_error_code(code).with_error_message(Some(s(msg))),
    }
}

/// DescribeQuorum (KafkaRaftClient.handleDescribeQuorumRequest): the controller's view; log end
/// offsets are Raft log indexes, the leader epoch is the Raft term.
pub async fn describe_quorum(b: &Broker, az: &Authz) -> DescribeQuorumResponse {
    let resp = DescribeQuorumResponse::default().with_error_message(None);
    if !az.cluster(acl::DESCRIBE) {
        return resp.with_error_code(auth::CLUSTER_AUTHORIZATION_FAILED);
    }
    let q = match &b.cluster {
        Some(c) => c.controller_quorum().await,
        None => super::Quorum {
            leader: b.node_id,
            voters: vec![(b.node_id, format!("{}:{}", b.host, b.port), 0)],
            ..Default::default()
        },
    };
    let now = crate::client::now_ms();
    let state = |(id, _, end): &(i32, String, i64)| {
        let caught_up = *end >= q.committed && *end >= 0;
        ReplicaState::default()
            .with_replica_id(BrokerId(*id))
            .with_log_end_offset(*end)
            .with_last_fetch_timestamp(if *end >= 0 { now } else { -1 })
            .with_last_caught_up_timestamp(if caught_up { now } else { -1 })
    };
    let part = dq::PartitionData::default()
        .with_leader_id(BrokerId(q.leader))
        .with_leader_epoch(q.term as i32)
        .with_high_watermark(q.committed)
        .with_error_message(None)
        .with_current_voters(q.voters.iter().map(state).collect())
        .with_observers(q.learners.iter().map(state).collect());
    let nodes = q
        .voters
        .iter()
        .chain(&q.learners)
        .filter_map(|(id, addr, _)| {
            let (host, port) = addr.rsplit_once(':')?;
            let l = dq::Listener::default()
                .with_name(s("INTERNAL"))
                .with_host(s(host.trim_start_matches('[').trim_end_matches(']')))
                .with_port(port.parse().ok()?);
            Some(dq::Node::default().with_node_id(BrokerId(*id)).with_listeners(vec![l]))
        })
        .collect();
    resp.with_topics(vec![
        dq::TopicData::default().with_topic_name(TopicName(s(METADATA_TOPIC))).with_partitions(vec![part]),
    ])
    .with_nodes(nodes)
}

/// OffsetForLeaderEpoch for consumers (KafkaApis.handleOffsetForLeaderEpochRequest,
/// Partition.lastOffsetForLeaderEpoch): answered by the leader, DESCRIBE on the topic.
pub fn offset_for_leader_epoch(b: &Broker, az: &Authz, r: OffsetForLeaderEpochRequest) -> OffsetForLeaderEpochResponse {
    // A broker fetching as a replica needs CLUSTER_ACTION (inter-broker request).
    let replica = r.replica_id.0 >= 0;
    let topics = r
        .topics
        .into_iter()
        .map(|t| {
            let allowed = if replica { az.cluster(acl::CLUSTER_ACTION) } else { az.topic(acl::DESCRIBE, &t.topic) };
            let parts = t
                .partitions
                .iter()
                .map(|p| {
                    let out = EpochEndOffset::default().with_partition(p.partition);
                    let res = if allowed {
                        b.store.offset_for_leader_epoch(&t.topic, p.partition, p.current_leader_epoch, p.leader_epoch)
                    } else if replica {
                        Err(auth::CLUSTER_AUTHORIZATION_FAILED)
                    } else {
                        Err(auth::TOPIC_AUTHORIZATION_FAILED)
                    };
                    match res {
                        Ok((epoch, end)) => out.with_leader_epoch(epoch).with_end_offset(end),
                        Err(code) => out.with_error_code(code).with_leader_epoch(-1).with_end_offset(-1),
                    }
                })
                .collect();
            OffsetForLeaderTopicResult::default().with_topic(t.topic).with_partitions(parts)
        })
        .collect();
    OffsetForLeaderEpochResponse::default().with_topics(topics)
}

/// DescribeTopicPartitions (DescribeTopicPartitionsRequestHandler, KRaftMetadataCache
/// .describeTopicResponse): topics in name order from the cursor, at most
/// `response_partition_limit` partitions (capped at 2000), and a cursor where it stopped.
pub fn describe_topic_partitions(
    b: &Broker,
    az: &Authz,
    r: DescribeTopicPartitionsRequest,
) -> Result<DescribeTopicPartitionsResponse, (i16, String)> {
    let all = r.topics.is_empty();
    let from = r.cursor.as_ref().map_or(String::new(), |c| c.topic_name.to_string());
    let mut names: Vec<String> = if all {
        b.topic_infos().into_iter().map(|t| t.name).collect()
    } else {
        r.topics.iter().map(|t| t.name.to_string()).collect()
    };
    names.retain(|n| *n >= from);
    names.sort();
    names.dedup();
    if let Some(c) = &r.cursor {
        if !all && !names.contains(&from) {
            return Err((INVALID_REQUEST, format!("topic list should contain the cursor topic: {from}")));
        }
        if c.partition_index < 0 {
            return Err((INVALID_REQUEST, "cursor partition must be valid".into()));
        }
    }
    let meta = b.cluster.as_ref().map(|c| c.meta());
    let mut remaining = r.response_partition_limit.clamp(1, MAX_PARTITIONS_PER_RESPONSE);
    let mut resp = DescribeTopicPartitionsResponse::default();
    let mut denied = vec![];
    for name in names {
        if !az.topic(acl::DESCRIBE, &name) {
            if !all {
                denied.push(
                    DescribeTopicPartitionsResponseTopic::default()
                        .with_name(Some(TopicName(s(&name))))
                        .with_error_code(auth::TOPIC_AUTHORIZATION_FAILED),
                );
            }
            continue;
        }
        if remaining == 0 {
            resp.next_cursor = Some(Cursor::default().with_topic_name(TopicName(s(name))).with_partition_index(0));
            break;
        }
        let Some(info) = b.topic_info(&name) else {
            if !all {
                let code = if crate::data::validate_topic_name(&name).is_ok() {
                    UNKNOWN_TOPIC_OR_PARTITION
                } else {
                    INVALID_TOPIC_EXCEPTION
                };
                resp.topics.push(
                    DescribeTopicPartitionsResponseTopic::default()
                        .with_name(Some(TopicName(s(&name))))
                        .with_error_code(code)
                        .with_is_internal(crate::server::internal_topic(b, &name)),
                );
            }
            continue;
        };
        let start = r.cursor.as_ref().filter(|c| c.topic_name.as_str() == name).map_or(0, |c| c.partition_index);
        let end = (start + remaining).min(info.partitions);
        let parts: Vec<_> = (start..end)
            .map(|i| {
                let p = DescribeTopicPartitionsResponsePartition::default()
                    .with_partition_index(i)
                    .with_eligible_leader_replicas(Some(vec![]))
                    .with_last_known_elr(Some(vec![]));
                match meta.as_ref().and_then(|m| Some((m, m.topics.get(&name)?.parts.get(i as usize)?))) {
                    Some((m, _)) if let Some((leader, live)) = m.s3_view(&name, i, None) => p
                        .with_error_code(if leader == NO_LEADER { LEADER_NOT_AVAILABLE } else { 0 })
                        .with_leader_id(BrokerId(leader))
                        .with_replica_nodes(ids(&live))
                        .with_isr_nodes(ids(&live)),
                    Some((m, cp)) => {
                        let offline: Vec<i32> = cp
                            .replicas
                            .iter()
                            .copied()
                            .filter(|r| m.brokers.get(r).is_none_or(|b| b.fenced) || cp.offline.contains(r))
                            .collect();
                        p.with_error_code(if cp.leader == NO_LEADER { LEADER_NOT_AVAILABLE } else { 0 })
                            .with_leader_id(BrokerId(cp.leader))
                            .with_leader_epoch(cp.leader_epoch)
                            .with_replica_nodes(ids(&cp.replicas))
                            .with_isr_nodes(ids(&cp.isr))
                            .with_offline_replicas(ids(&offline))
                            .with_eligible_leader_replicas(Some(ids(&cp.elr)))
                            .with_last_known_elr(Some(ids(&cp.last_known_elr)))
                    }
                    None => {
                        let me = [b.node_id];
                        p.with_leader_id(BrokerId(b.node_id)).with_replica_nodes(ids(&me)).with_isr_nodes(ids(&me))
                    }
                }
            })
            .collect();
        remaining -= parts.len() as i32;
        resp.topics.push(
            DescribeTopicPartitionsResponseTopic::default()
                .with_name(Some(TopicName(s(&name))))
                .with_topic_id(info.id)
                .with_is_internal(crate::server::internal_topic(b, &name))
                .with_partitions(parts),
        );
        if end < info.partitions {
            resp.next_cursor = Some(Cursor::default().with_topic_name(TopicName(s(name))).with_partition_index(end));
            break;
        }
    }
    resp.topics.extend(denied);
    Ok(resp)
}

/// DescribeLogDirs (KafkaApis.handleDescribeLogDirsRequest, ReplicaManager.describeLogDirs): each
/// data dir with its size and free space and the requested partitions (null = all) that have a
/// log there, moves in progress as future logs with their offset lag; an offline dir only with
/// KAFKA_STORAGE_ERROR. Kafka tools ask for it before a reassignment (kafka-reassign-partitions.sh).
pub fn describe_log_dirs(b: &Broker, az: &Authz, r: DescribeLogDirsRequest) -> DescribeLogDirsResponse {
    use kafka_protocol::messages::describe_log_dirs_response::{
        DescribeLogDirsPartition, DescribeLogDirsResult, DescribeLogDirsTopic,
    };
    if !az.cluster(acl::DESCRIBE) {
        return DescribeLogDirsResponse::default().with_error_code(auth::CLUSTER_AUTHORIZATION_FAILED);
    }
    let wanted = |t: &str, p: i32| {
        r.topics.as_ref().is_none_or(|ts| ts.iter().any(|x| x.topic.as_str() == t && x.partitions.contains(&p)))
    };
    let mut results = vec![];
    for d in b.store.describe_dirs() {
        let path = std::fs::canonicalize(&d.path).unwrap_or_else(|_| d.path.clone());
        let res = DescribeLogDirsResult::default().with_log_dir(s(path.to_string_lossy()));
        let space = if d.online { crate::data::disk::space(&d.path).ok() } else { None };
        let Some((total, usable)) = space else {
            results.push(res.with_error_code(KAFKA_STORAGE_ERROR));
            continue;
        };
        let mut topics: Vec<DescribeLogDirsTopic> = vec![];
        for (name, p, bytes, future, lag) in d.parts.into_iter().filter(|x| wanted(&x.0, x.1)) {
            let part = DescribeLogDirsPartition::default()
                .with_partition_index(p)
                .with_partition_size(bytes as i64)
                .with_offset_lag(lag)
                .with_is_future_key(future);
            match topics.iter_mut().find(|t| t.name.as_str() == name) {
                Some(t) => t.partitions.push(part),
                None => topics
                    .push(DescribeLogDirsTopic::default().with_name(TopicName(s(name))).with_partitions(vec![part])),
            }
        }
        results.push(res.with_topics(topics).with_total_bytes(total as i64).with_usable_bytes(usable as i64));
    }
    DescribeLogDirsResponse::default().with_results(results)
}

/// AlterReplicaLogDirs (KafkaApis.handleAlterReplicaLogDirsRequest, ReplicaManager.alterReplicaLogDirs):
/// moves each partition's log to the given data dir of this broker while it keeps serving
/// (data/dirs.rs). A path that is not a data dir is LOG_DIR_NOT_FOUND (LogManager.isLogDirOnline),
/// an offline one KAFKA_STORAGE_ERROR, a partition without a log here REPLICA_NOT_AVAILABLE.
pub fn alter_replica_log_dirs(b: &Broker, az: &Authz, r: AlterReplicaLogDirsRequest) -> AlterReplicaLogDirsResponse {
    use kafka_protocol::messages::alter_replica_log_dirs_response::{
        AlterReplicaLogDirPartitionResult, AlterReplicaLogDirTopicResult,
    };
    let mut results: Vec<AlterReplicaLogDirTopicResult> = vec![];
    for d in r.dirs {
        for t in d.topics {
            let parts = t.partitions.iter().map(|&p| {
                let code = if !az.cluster(acl::ALTER) {
                    auth::CLUSTER_AUTHORIZATION_FAILED
                } else {
                    b.store.alter_replica_dir(t.name.as_str(), p, d.path.as_str()).err().unwrap_or(0)
                };
                AlterReplicaLogDirPartitionResult::default().with_partition_index(p).with_error_code(code)
            });
            match results.iter_mut().find(|x| x.topic_name == t.name) {
                Some(x) => x.partitions.extend(parts),
                None => results.push(
                    AlterReplicaLogDirTopicResult::default()
                        .with_topic_name(t.name.clone())
                        .with_partitions(parts.collect()),
                ),
            }
        }
    }
    AlterReplicaLogDirsResponse::default().with_results(results)
}
