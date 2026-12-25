// SPDX-License-Identifier: AGPL-3.0-only
// Copyright (c) 2026 Cubiconix Technologies Private Limited

//! Per-API authorization at the dispatch layer, mirroring where Kafka's KafkaApis /
//! ControllerApis / AclApis / ConfigHelper check (reference/kafka/core/src/main/scala/kafka/server/):
//! requests are filtered before the handler runs and the denied parts are merged back into the
//! response, so data.rs and group.rs know nothing about security. Also the ACL and SCRAM admin
//! APIs (CreateAcls, DescribeAcls, DeleteAcls, AlterUserScramCredentials, DescribeUserScramCredentials).

use std::collections::BTreeMap;

use kafka_protocol::messages::alter_user_scram_credentials_response::AlterUserScramCredentialsResult;
use kafka_protocol::messages::consumer_group_describe_response::DescribedGroup as ConsumerDescribedGroup;
use kafka_protocol::messages::create_acls_response::AclCreationResult;
use kafka_protocol::messages::create_partitions_response::CreatePartitionsTopicResult;
use kafka_protocol::messages::create_topics_response::CreatableTopicResult;
use kafka_protocol::messages::delete_acls_response::{DeleteAclsFilterResult, DeleteAclsMatchingAcl};
use kafka_protocol::messages::delete_groups_response::DeletableGroupResult;
use kafka_protocol::messages::delete_records_response::{DeleteRecordsPartitionResult, DeleteRecordsTopicResult};
use kafka_protocol::messages::delete_topics_response::DeletableTopicResult;
use kafka_protocol::messages::describe_acls_response::{AclDescription, DescribeAclsResource};
use kafka_protocol::messages::describe_configs_response::DescribeConfigsResult;
use kafka_protocol::messages::describe_groups_response::DescribedGroup;
use kafka_protocol::messages::describe_user_scram_credentials_response::{
    CredentialInfo, DescribeUserScramCredentialsResult,
};
use kafka_protocol::messages::fetch_response::{FetchableTopicResponse, PartitionData};
use kafka_protocol::messages::incremental_alter_configs_response::AlterConfigsResourceResponse;
use kafka_protocol::messages::list_offsets_response::{ListOffsetsPartitionResponse, ListOffsetsTopicResponse};
use kafka_protocol::messages::offset_commit_response::{OffsetCommitResponsePartition, OffsetCommitResponseTopic};
use kafka_protocol::messages::offset_delete_response::{OffsetDeleteResponsePartition, OffsetDeleteResponseTopic};
use kafka_protocol::messages::produce_response::PartitionProduceResponse;
use kafka_protocol::messages::txn_offset_commit_response::{
    TxnOffsetCommitResponsePartition, TxnOffsetCommitResponseTopic,
};
use kafka_protocol::messages::*;

use super::acl::{self, Acl, Filter};
use super::scram::{self, Mechanism};
use super::*;
use crate::schedule;
use crate::server::Broker;

// ConfigResource.Type
const CONFIG_TOPIC: i8 = 2;
const CONFIG_BROKER: i8 = 4;
const CONFIG_BROKER_LOGGER: i8 = 8;
const CONFIG_CLIENT_METRICS: i8 = 16;
const CONFIG_GROUP: i8 = 32;

fn ppr(index: i32, code: i16) -> PartitionProduceResponse {
    PartitionProduceResponse::default()
        .with_index(index)
        .with_error_code(code)
        .with_base_offset(-1)
        .with_log_start_offset(-1)
}

/// RequestUtils.hasTransactionalRecords: some v2 batch has the transactional attribute (bit 4).
/// Malformed bytes are left for produce validation to answer.
fn transactional(records: Option<&Bytes>) -> bool {
    let mut b: &[u8] = records.map_or(&[], |r| &r[..]);
    // RecordBatch header: baseOffset(8) batchLength(4) partitionLeaderEpoch(4) magic(1) crc(4)
    // attributes(2), big-endian.
    while b.len() >= 23 {
        if b[16] >= 2 && b[22] & 0x10 != 0 {
            return true;
        }
        let next = i32::from_be_bytes([b[8], b[9], b[10], b[11]]);
        match usize::try_from(next).ok().and_then(|n| n.checked_add(12)) {
            Some(n) if n <= b.len() => b = &b[n..],
            _ => break,
        }
    }
    false
}

/// Produce (KafkaApis.handleProduceRequest): transactional records need WRITE on the
/// transactional id (and one), then WRITE per topic. For `vayu.schedule`, also WRITE on every
/// record's target topic, or scheduling would be a way to write where the client may not.
pub fn produce(az: &Authz, r: &mut ProduceRequest) -> Vec<(TopicName, PartitionProduceResponse)> {
    let mut out = vec![];
    let txn = r.topic_data.iter().flat_map(|t| &t.partition_data).any(|p| transactional(p.records.as_ref()));
    let txn_denied = txn && r.transactional_id.as_ref().is_none_or(|t| !az.ok(acl::WRITE, acl::TRANSACTIONAL_ID, t));
    for t in &mut r.topic_data {
        let topic_ok = !txn_denied && az.topic(acl::WRITE, &t.name);
        let code = if txn_denied { TRANSACTIONAL_ID_AUTHORIZATION_FAILED } else { TOPIC_AUTHORIZATION_FAILED };
        let sched = *t.name.0 == *schedule::TOPIC;
        t.partition_data.retain(|p| {
            let ok = topic_ok && (!sched || schedule_targets_ok(az, p.records.clone().unwrap_or_default()));
            if !ok {
                out.push((t.name.clone(), ppr(p.index, code)));
            }
            ok
        });
    }
    r.topic_data.retain(|t| !t.partition_data.is_empty());
    out
}

fn schedule_targets_ok(az: &Authz, records: Bytes) -> bool {
    // Undecodable batches are left for schedule::reject_invalid to answer (CORRUPT_MESSAGE), so
    // nothing reaches the log unchecked. Compressed batches are decoded like the scheduler does.
    let Ok(recs) = crate::client::decode_produced(records) else { return true };
    recs.iter().all(|rec| schedule::parse(rec).map_or(true, |(_, target)| az.topic(acl::WRITE, &target)))
}

/// Fetch (KafkaApis.handleFetchRequest): READ per topic.
pub fn fetch(az: &Authz, r: &mut FetchRequest) -> Vec<FetchableTopicResponse> {
    let mut out = vec![];
    r.topics.retain(|t| {
        let ok = az.topic(acl::READ, &t.topic);
        if !ok {
            let parts = t
                .partitions
                .iter()
                .map(|p| {
                    PartitionData::default()
                        .with_partition_index(p.partition)
                        .with_error_code(TOPIC_AUTHORIZATION_FAILED)
                        .with_high_watermark(-1)
                })
                .collect();
            out.push(FetchableTopicResponse::default().with_topic(t.topic.clone()).with_partitions(parts));
        }
        ok
    });
    if r.topics.is_empty() && !out.is_empty() {
        r.max_wait_ms = 0; // nothing left to wait for
    }
    out
}

/// ListOffsets: DESCRIBE per topic.
pub fn list_offsets(az: &Authz, r: &mut ListOffsetsRequest) -> Vec<ListOffsetsTopicResponse> {
    let mut out = vec![];
    r.topics.retain(|t| {
        let ok = az.topic(acl::DESCRIBE, &t.name);
        if !ok {
            let parts = t
                .partitions
                .iter()
                .map(|p| {
                    ListOffsetsPartitionResponse::default()
                        .with_partition_index(p.partition_index)
                        .with_error_code(TOPIC_AUTHORIZATION_FAILED)
                        .with_timestamp(-1)
                        .with_offset(-1)
                })
                .collect();
            out.push(ListOffsetsTopicResponse::default().with_name(t.name.clone()).with_partitions(parts));
        }
        ok
    });
    out
}

/// InitProducerId (KafkaApis.handleInitProducerIdRequest): WRITE on the transactional id, else
/// IDEMPOTENT_WRITE on the cluster or WRITE on some topic (authorizeByResourceType).
/// Some(response) = denied.
pub fn init_producer_id(az: &Authz, r: &InitProducerIdRequest) -> Option<InitProducerIdResponse> {
    let code = match &r.transactional_id {
        Some(t) if !az.ok(acl::WRITE, acl::TRANSACTIONAL_ID, t) => TRANSACTIONAL_ID_AUTHORIZATION_FAILED,
        None if !az.cluster(acl::IDEMPOTENT_WRITE)
            && !az.sec.allowed_any(&az.principal, &az.host, acl::WRITE, acl::TOPIC) =>
        {
            CLUSTER_AUTHORIZATION_FAILED
        }
        _ => return None,
    };
    Some(
        InitProducerIdResponse::default()
            .with_error_code(code)
            .with_producer_id(ProducerId(-1))
            .with_producer_epoch(-1),
    )
}

/// CreateTopics, after the handler (ReplicationControlManager.createTopic): a created topic's
/// configs, partition count and replication factor are only returned with DESCRIBE_CONFIGS on it
/// (ControllerApis checks it with logIfDenied false).
pub fn create_topics_configs(az: &Authz, resp: &mut CreateTopicsResponse) {
    for t in resp.topics.iter_mut().filter(|t| t.error_code == 0 && !az.may(acl::DESCRIBE_CONFIGS, acl::TOPIC, &t.name))
    {
        t.topic_config_error_code = TOPIC_AUTHORIZATION_FAILED;
        t.num_partitions = -1;
        t.replication_factor = -1;
        t.configs = Some(vec![]);
    }
}

/// CreateTopics (ControllerApis.createTopics): CREATE on the cluster, or CREATE per topic.
pub fn create_topics(az: &Authz, r: &mut CreateTopicsRequest) -> Vec<CreatableTopicResult> {
    if az.cluster(acl::CREATE) {
        return vec![];
    }
    let mut out = vec![];
    r.topics.retain(|t| {
        let ok = az.topic(acl::CREATE, &t.name);
        if !ok {
            out.push(
                CreatableTopicResult::default()
                    .with_name(t.name.clone())
                    .with_error_code(TOPIC_AUTHORIZATION_FAILED)
                    .with_error_message(Some(s("Authorization failed."))),
            );
        }
        ok
    });
    out
}

/// DeleteTopics (ControllerApis.deleteTopics): DELETE on the cluster, or DESCRIBE + DELETE per
/// topic; a topic given by id that the client may not describe is answered without its name.
pub fn delete_topics(b: &Broker, az: &Authz, r: &mut DeleteTopicsRequest) -> Vec<DeletableTopicResult> {
    if az.cluster(acl::DELETE) {
        return vec![];
    }
    let mut out = vec![];
    let deny = |name: Option<TopicName>, id| {
        DeletableTopicResult::default().with_name(name).with_topic_id(id).with_error_code(TOPIC_AUTHORIZATION_FAILED)
    };
    r.topic_names.retain(|n| {
        let ok = az.topic(acl::DESCRIBE, n) && az.topic(acl::DELETE, n);
        if !ok {
            out.push(deny(Some(n.clone()), Default::default()));
        }
        ok
    });
    let topics = b.store.topics();
    r.topics.retain(|t| {
        let name = t
            .name
            .as_ref()
            .map(|n| n.to_string())
            .or_else(|| topics.iter().find(|x| x.id == t.topic_id).map(|x| x.name.clone()));
        let Some(name) = name else { return true }; // unknown id: the handler says UNKNOWN_TOPIC_ID
        let describe = az.topic(acl::DESCRIBE, &name);
        let ok = describe && az.topic(acl::DELETE, &name);
        if !ok {
            out.push(deny((describe || t.name.is_some()).then(|| TopicName(s(name))), t.topic_id));
        }
        ok
    });
    out
}

/// CreatePartitions: ALTER per topic.
pub fn create_partitions(az: &Authz, r: &mut CreatePartitionsRequest) -> Vec<CreatePartitionsTopicResult> {
    let mut out = vec![];
    r.topics.retain(|t| {
        let ok = az.topic(acl::ALTER, &t.name);
        if !ok {
            out.push(
                CreatePartitionsTopicResult::default()
                    .with_name(t.name.clone())
                    .with_error_code(TOPIC_AUTHORIZATION_FAILED)
                    .with_error_message(None),
            );
        }
        ok
    });
    out
}

/// DeleteRecords (KafkaApis.handleDeleteRecordsRequest): DELETE per topic.
pub fn delete_records(az: &Authz, r: &mut DeleteRecordsRequest) -> Vec<DeleteRecordsTopicResult> {
    let mut out = vec![];
    r.topics.retain(|t| {
        let ok = az.topic(acl::DELETE, &t.name);
        if !ok {
            let parts = t.partitions.iter().map(|p| {
                DeleteRecordsPartitionResult::default()
                    .with_partition_index(p.partition_index)
                    .with_low_watermark(-1)
                    .with_error_code(TOPIC_AUTHORIZATION_FAILED)
            });
            out.push(DeleteRecordsTopicResult::default().with_name(t.name.clone()).with_partitions(parts.collect()));
        }
        ok
    });
    out
}

/// OffsetDelete (KafkaApis.handleDeleteOffsetsRequest): DELETE on the group (Err: the whole
/// request fails), READ per topic.
pub fn offset_delete(az: &Authz, r: &mut OffsetDeleteRequest) -> Result<Vec<OffsetDeleteResponseTopic>, i16> {
    if !az.group(acl::DELETE, &r.group_id) {
        return Err(GROUP_AUTHORIZATION_FAILED);
    }
    let mut out = vec![];
    r.topics.retain(|t| {
        let ok = az.topic(acl::READ, &t.name);
        if !ok {
            let parts = t.partitions.iter().map(|p| {
                OffsetDeleteResponsePartition::default()
                    .with_partition_index(p.partition_index)
                    .with_error_code(TOPIC_AUTHORIZATION_FAILED)
            });
            out.push(OffsetDeleteResponseTopic::default().with_name(t.name.clone()).with_partitions(parts.collect()));
        }
        ok
    });
    Ok(out)
}

/// Config resources (ConfigHelper.handleDescribeConfigsRequest /
/// ControllerApis.authorizeAlterResource): topics by name, the broker, broker loggers and client
/// metrics via the cluster, groups by name. Some(error) = denied.
fn config_denied(az: &Authz, op: i8, resource_type: i8, name: &str) -> Option<i16> {
    match resource_type {
        CONFIG_TOPIC if !az.topic(op, name) => Some(TOPIC_AUTHORIZATION_FAILED),
        CONFIG_BROKER | CONFIG_BROKER_LOGGER | CONFIG_CLIENT_METRICS if !az.cluster(op) => {
            Some(CLUSTER_AUTHORIZATION_FAILED)
        }
        CONFIG_GROUP if !az.group(op, name) => Some(GROUP_AUTHORIZATION_FAILED),
        _ => None,
    }
}

pub fn describe_configs(az: &Authz, r: &mut DescribeConfigsRequest) -> Vec<DescribeConfigsResult> {
    let mut out = vec![];
    r.resources.retain(|res| match config_denied(az, acl::DESCRIBE_CONFIGS, res.resource_type, &res.resource_name) {
        Some(code) => {
            out.push(
                DescribeConfigsResult::default()
                    .with_resource_type(res.resource_type)
                    .with_resource_name(res.resource_name.clone())
                    .with_error_code(code)
                    .with_error_message(None),
            );
            false
        }
        None => true,
    });
    out
}

pub fn incremental_alter_configs(
    az: &Authz,
    r: &mut IncrementalAlterConfigsRequest,
) -> Vec<AlterConfigsResourceResponse> {
    let mut out = vec![];
    r.resources.retain(|res| {
        match config_denied(az, acl::ALTER_CONFIGS, res.resource_type, &res.resource_name).or_else(|| {
            (res.resource_type == CONFIG_BROKER
                && res.configs.iter().any(|op| op.name.as_str() == crate::cluster::meta::DRAIN)
                && !az.cluster(acl::ALTER))
            .then_some(CLUSTER_AUTHORIZATION_FAILED)
        }) {
            Some(code) => {
                out.push(
                    AlterConfigsResourceResponse::default()
                        .with_resource_type(res.resource_type)
                        .with_resource_name(res.resource_name.clone())
                        .with_error_code(code)
                        .with_error_message(None),
                );
                false
            }
            None => true,
        }
    });
    out
}

/// FindCoordinator (KafkaApis.handleFindCoordinatorRequest): DESCRIBE on the group, on the
/// transactional id, or CLUSTER_ACTION for a share coordinator (brokers only). Applied to the
/// response.
pub fn find_coordinator(
    az: &Authz,
    key_type: i8,
    mut resp: FindCoordinatorResponse,
    version: i16,
    key: &str,
) -> FindCoordinatorResponse {
    let denied = |k: &str| match key_type {
        0 => (!az.group(acl::DESCRIBE, k)).then_some(GROUP_AUTHORIZATION_FAILED),
        1 => (!az.ok(acl::DESCRIBE, acl::TRANSACTIONAL_ID, k)).then_some(TRANSACTIONAL_ID_AUTHORIZATION_FAILED),
        2 => (!az.cluster(acl::CLUSTER_ACTION)).then_some(CLUSTER_AUTHORIZATION_FAILED),
        _ => None,
    };
    if version < 4
        && let Some(code) = denied(key)
    {
        resp = resp
            .with_error_code(code)
            .with_error_message(None)
            .with_node_id(BrokerId(-1))
            .with_host(s(""))
            .with_port(-1);
    }
    for c in &mut resp.coordinators {
        if let Some(code) = denied(&c.key) {
            c.error_code = code;
            c.error_message = None;
            c.node_id = BrokerId(-1);
            c.host = s("");
            c.port = -1;
        }
    }
    resp
}

/// JoinGroup/SyncGroup/Heartbeat/LeaveGroup need READ on the group.
pub fn group_read_denied(az: &Authz, group: &str) -> bool {
    !az.group(acl::READ, group)
}

/// ConsumerGroupHeartbeat (KafkaApis.handleConsumerGroupHeartbeat), after READ on the group:
/// DESCRIBE on every subscribed topic name, else the whole heartbeat fails. Regex matches are
/// filtered by DESCRIBE when the regex is resolved (group.rs gets a filter for that).
pub fn consumer_group_heartbeat(
    az: &Authz,
    r: &ConsumerGroupHeartbeatRequest,
) -> Option<ConsumerGroupHeartbeatResponse> {
    let names = r.subscribed_topic_names.as_ref()?;
    names
        .iter()
        .any(|t| !az.topic(acl::DESCRIBE, t))
        .then(|| ConsumerGroupHeartbeatResponse::default().with_error_code(TOPIC_AUTHORIZATION_FAILED))
}

/// StreamsGroupHeartbeat (KafkaApis.handleStreamsGroupHeartbeat), after READ on the group: the
/// topology may not use internal topics (`internal`, Kafka's Topic.isInternal) or invalid topic
/// names, and needs DESCRIBE on every topic it names, else the whole heartbeat fails.
pub fn streams_group_heartbeat(
    az: &Authz,
    r: &StreamsGroupHeartbeatRequest,
    internal: impl Fn(&str) -> bool,
) -> Option<StreamsGroupHeartbeatResponse> {
    const STREAMS_INVALID_TOPOLOGY: i16 = 130;
    let mut topics: Vec<&str> = vec![];
    for st in &r.topology.as_ref()?.subtopologies {
        topics.extend(st.source_topics.iter().map(|t| t.as_str()));
        topics.extend(st.repartition_sink_topics.iter().map(|t| t.as_str()));
        topics.extend(st.repartition_source_topics.iter().map(|t| t.name.as_str()));
        topics.extend(st.state_changelog_topics.iter().map(|t| t.name.as_str()));
    }
    let mut seen = std::collections::HashSet::new();
    topics.retain(|t| seen.insert(*t));
    let fail = |code: i16, msg: Option<String>| {
        Some(StreamsGroupHeartbeatResponse::default().with_error_code(code).with_error_message(msg.map(s)))
    };
    let prohibited: Vec<&str> = topics.iter().copied().filter(|t| internal(t)).collect();
    if !prohibited.is_empty() {
        let msg =
            format!("Use of Kafka internal topics {} in a Kafka Streams topology is prohibited.", prohibited.join(","));
        return fail(STREAMS_INVALID_TOPOLOGY, Some(msg));
    }
    let invalid: Vec<&str> = topics.iter().copied().filter(|t| crate::data::validate_topic_name(t).is_err()).collect();
    if !invalid.is_empty() {
        let msg = format!("Topic names {} are not valid topic names.", invalid.join(","));
        return fail(STREAMS_INVALID_TOPOLOGY, Some(msg));
    }
    if topics.iter().any(|t| !az.topic(acl::DESCRIBE, t)) {
        return fail(TOPIC_AUTHORIZATION_FAILED, None);
    }
    None
}

/// StreamsGroupHeartbeat: CREATE on the cluster or on the topic, for internal topics.
pub fn may_create_topic(az: &Authz, topic: &str) -> bool {
    az.cluster(acl::CREATE) || az.topic(acl::CREATE, topic)
}

/// StreamsGroupDescribe: DESCRIBE per group; the others are answered GROUP_AUTHORIZATION_FAILED.
pub fn streams_group_describe(
    az: &Authz,
    r: &mut StreamsGroupDescribeRequest,
) -> Vec<kafka_protocol::messages::streams_group_describe_response::DescribedGroup> {
    use kafka_protocol::messages::streams_group_describe_response::DescribedGroup as Described;
    let mut out = vec![];
    r.group_ids.retain(|g| {
        let ok = az.group(acl::DESCRIBE, g);
        if !ok {
            out.push(Described::default().with_group_id(g.clone()).with_error_code(GROUP_AUTHORIZATION_FAILED));
        }
        ok
    });
    out
}

/// ConsumerGroupDescribe: DESCRIBE per group; the others are answered GROUP_AUTHORIZATION_FAILED.
pub fn consumer_group_describe(az: &Authz, r: &mut ConsumerGroupDescribeRequest) -> Vec<ConsumerDescribedGroup> {
    let mut out = vec![];
    r.group_ids.retain(|g| {
        let ok = az.group(acl::DESCRIBE, g);
        if !ok {
            out.push(
                ConsumerDescribedGroup::default().with_group_id(g.clone()).with_error_code(GROUP_AUTHORIZATION_FAILED),
            );
        }
        ok
    });
    out
}

/// ConsumerGroupDescribe: a group whose (target) assignments name a topic the client may not
/// DESCRIBE is answered TOPIC_AUTHORIZATION_FAILED instead; the others carry their authorized
/// operations when asked for.
pub fn consumer_group_describe_topics(az: &Authz, with_ops: bool, resp: &mut ConsumerGroupDescribeResponse) {
    for g in &mut resp.groups {
        if with_ops && g.error_code == 0 {
            g.authorized_operations = az.operations(acl::GROUP, &g.group_id);
        }
        let hidden = g
            .members
            .iter()
            .flat_map(|m| m.assignment.topic_partitions.iter().chain(&m.target_assignment.topic_partitions))
            .any(|tp| !az.topic(acl::DESCRIBE, &tp.topic_name));
        if hidden {
            *g = ConsumerDescribedGroup::default()
                .with_group_id(g.group_id.clone())
                .with_error_code(TOPIC_AUTHORIZATION_FAILED);
        }
    }
}

/// OffsetCommit: READ on the group (else every partition fails), READ per topic.
pub fn offset_commit(az: &Authz, r: &mut OffsetCommitRequest) -> Vec<OffsetCommitResponseTopic> {
    let group_ok = az.group(acl::READ, &r.group_id);
    let mut out = vec![];
    r.topics.retain(|t| {
        let code = if !group_ok {
            GROUP_AUTHORIZATION_FAILED
        } else if !az.topic(acl::READ, &t.name) {
            TOPIC_AUTHORIZATION_FAILED
        } else {
            return true;
        };
        let parts = t
            .partitions
            .iter()
            .map(|p| {
                OffsetCommitResponsePartition::default().with_partition_index(p.partition_index).with_error_code(code)
            })
            .collect();
        out.push(
            OffsetCommitResponseTopic::default()
                .with_name(t.name.clone())
                .with_topic_id(t.topic_id)
                .with_partitions(parts),
        );
        false
    });
    out
}

/// TxnOffsetCommit (KafkaApis.handleTxnOffsetCommitRequest): WRITE on the transactional id and
/// READ on the group (else every partition fails), READ per topic.
pub fn txn_offset_commit(az: &Authz, r: &mut TxnOffsetCommitRequest) -> Vec<TxnOffsetCommitResponseTopic> {
    let txn_ok = az.ok(acl::WRITE, acl::TRANSACTIONAL_ID, &r.transactional_id);
    let group_ok = az.group(acl::READ, &r.group_id);
    let mut out = vec![];
    r.topics.retain(|t| {
        let code = if !txn_ok {
            TRANSACTIONAL_ID_AUTHORIZATION_FAILED
        } else if !group_ok {
            GROUP_AUTHORIZATION_FAILED
        } else if !az.topic(acl::READ, &t.name) {
            TOPIC_AUTHORIZATION_FAILED
        } else {
            return true;
        };
        let parts = t
            .partitions
            .iter()
            .map(|p| {
                TxnOffsetCommitResponsePartition::default()
                    .with_partition_index(p.partition_index)
                    .with_error_code(code)
            })
            .collect();
        out.push(TxnOffsetCommitResponseTopic::default().with_name(t.name.clone()).with_partitions(parts));
        false
    });
    out
}

/// What OffsetFetch asked for, kept to judge the response.
pub struct OffsetFetchScope {
    group: String,
    all: bool,
    all_groups: Vec<String>,
}

pub fn offset_fetch_scope(r: &OffsetFetchRequest) -> OffsetFetchScope {
    OffsetFetchScope {
        group: r.group_id.to_string(),
        all: r.topics.is_none(),
        all_groups: r.groups.iter().filter(|g| g.topics.is_none()).map(|g| g.group_id.to_string()).collect(),
    }
}

macro_rules! deny_parts {
    ($t:expr, $code:expr) => {
        for p in &mut $t.partitions {
            p.error_code = $code;
            p.committed_offset = -1;
            p.metadata = None;
        }
    };
}

/// OffsetFetch (KafkaApis.handleOffsetFetchRequest): DESCRIBE on the group; per topic DESCRIBE,
/// unauthorized topics fail when named and are left out when all topics were asked for.
/// Read-only, so applied to the response.
pub fn offset_fetch(az: &Authz, sc: &OffsetFetchScope, mut resp: OffsetFetchResponse) -> OffsetFetchResponse {
    if resp.groups.is_empty() {
        // v0-7: one group, top-level topics.
        if !az.group(acl::DESCRIBE, &sc.group) {
            resp.error_code = GROUP_AUTHORIZATION_FAILED;
            if sc.all {
                resp.topics.clear();
            }
            for t in &mut resp.topics {
                deny_parts!(t, GROUP_AUTHORIZATION_FAILED);
            }
            return resp;
        }
        if sc.all {
            resp.topics.retain(|t| az.topic(acl::DESCRIBE, &t.name));
        }
        for t in resp.topics.iter_mut().filter(|t| !az.topic(acl::DESCRIBE, &t.name)) {
            deny_parts!(t, TOPIC_AUTHORIZATION_FAILED);
        }
    }
    for g in &mut resp.groups {
        if !az.group(acl::DESCRIBE, &g.group_id) {
            g.error_code = GROUP_AUTHORIZATION_FAILED;
            g.topics.clear();
            continue;
        }
        if sc.all_groups.iter().any(|a| a.as_str() == &**g.group_id) {
            g.topics.retain(|t| az.topic(acl::DESCRIBE, &t.name));
        }
        for t in g.topics.iter_mut().filter(|t| !az.topic(acl::DESCRIBE, &t.name)) {
            deny_parts!(t, TOPIC_AUTHORIZATION_FAILED);
        }
    }
    resp
}

/// ListGroups: all with DESCRIBE on the cluster, else only describable groups.
pub fn list_groups(az: &Authz, mut resp: ListGroupsResponse) -> ListGroupsResponse {
    if !az.cluster(acl::DESCRIBE) {
        resp.groups.retain(|g| az.group(acl::DESCRIBE, &g.group_id));
    }
    resp
}

/// DescribeGroups (KafkaApis.handleDescribeGroupsRequest): DESCRIBE per group; the authorized
/// operations of each described group when asked for (v3+).
pub fn describe_groups(az: &Authz, with_ops: bool, mut resp: DescribeGroupsResponse) -> DescribeGroupsResponse {
    for g in &mut resp.groups {
        if !az.group(acl::DESCRIBE, &g.group_id) {
            *g = DescribedGroup::default()
                .with_group_id(g.group_id.clone())
                .with_error_code(GROUP_AUTHORIZATION_FAILED)
                .with_error_message(None);
        } else if with_ops && g.error_code == 0 {
            g.authorized_operations = az.operations(acl::GROUP, &g.group_id);
        }
    }
    resp
}

/// DeleteGroups: DELETE per group.
pub fn delete_groups(az: &Authz, r: &mut DeleteGroupsRequest) -> Vec<DeletableGroupResult> {
    let mut out = vec![];
    r.groups_names.retain(|g| {
        let ok = az.group(acl::DELETE, g);
        if !ok {
            out.push(
                DeletableGroupResult::default().with_group_id(g.clone()).with_error_code(GROUP_AUTHORIZATION_FAILED),
            );
        }
        ok
    });
    out
}

// ---------------------------------------------------------------------------
// ACL APIs (AclApis.scala): CreateAcls/DeleteAcls need ALTER on the cluster, DescribeAcls
// DESCRIBE; SECURITY_DISABLED without an authorizer.

fn opt(v: &Option<StrBytes>) -> Option<String> {
    v.as_ref().map(|x| x.to_string())
}

fn audit_acl(az: &Authz, action: &'static str, a: &Acl) {
    if az.sec.audit.get().is_some() {
        az.changed(
            action,
            &format!(
                "{}:{} {} {} {} {} from {}",
                acl::type_name(a.resource_type),
                a.name,
                if a.pattern == acl::PREFIXED { "PREFIXED" } else { "LITERAL" },
                if a.permission == acl::ALLOW { "ALLOW" } else { "DENY" },
                acl::op_name(a.operation),
                a.principal,
                a.host
            ),
        );
    }
}

pub async fn create_acls(az: &Authz, r: CreateAclsRequest) -> CreateAclsResponse {
    let fail = |code, msg: &str| AclCreationResult::default().with_error_code(code).with_error_message(Some(s(msg)));
    let results = if !az.cluster(acl::ALTER) {
        r.creations.iter().map(|_| fail(CLUSTER_AUTHORIZATION_FAILED, "Cluster authorization failed.")).collect()
    } else if !az.sec.cfg.authorizer {
        r.creations.iter().map(|_| fail(SECURITY_DISABLED, "No Authorizer is configured.")).collect()
    } else {
        let new: Vec<Result<Acl, String>> = r
            .creations
            .iter()
            .map(|c| {
                let a = Acl {
                    resource_type: c.resource_type,
                    name: c.resource_name.to_string(),
                    pattern: c.resource_pattern_type,
                    principal: c.principal.to_string(),
                    host: c.host.to_string(),
                    operation: c.operation,
                    permission: c.permission_type,
                };
                acl::validate(&a).map(|_| a)
            })
            .collect();
        let saved = az.sec.add_acls(new.iter().flatten().cloned().collect()).await;
        new.iter()
            .map(|a| match (a, &saved) {
                (Err(e), _) => fail(INVALID_REQUEST, e),
                (Ok(_), Err(e)) => fail(-1, &format!("{e:#}")),
                (Ok(a), Ok(())) => {
                    audit_acl(az, "create_acl", a);
                    AclCreationResult::default().with_error_message(None)
                }
            })
            .collect()
    };
    CreateAclsResponse::default().with_results(results)
}

fn filter(
    resource_type: i8,
    name: &Option<StrBytes>,
    pattern: i8,
    principal: &Option<StrBytes>,
    host: &Option<StrBytes>,
    operation: i8,
    permission: i8,
) -> Filter {
    Filter {
        resource_type,
        name: opt(name),
        pattern,
        principal: opt(principal),
        host: opt(host),
        operation,
        permission,
    }
}

pub fn describe_acls(az: &Authz, r: DescribeAclsRequest) -> DescribeAclsResponse {
    let resp = DescribeAclsResponse::default().with_error_message(None);
    if !az.cluster(acl::DESCRIBE) {
        return resp.with_error_code(CLUSTER_AUTHORIZATION_FAILED);
    }
    if !az.sec.cfg.authorizer {
        return resp
            .with_error_code(SECURITY_DISABLED)
            .with_error_message(Some(s("No Authorizer is configured on the broker")));
    }
    let f = filter(
        r.resource_type_filter,
        &r.resource_name_filter,
        r.pattern_type_filter,
        &r.principal_filter,
        &r.host_filter,
        r.operation,
        r.permission_type,
    );
    if let Err(e) = f.validate() {
        return resp.with_error_code(INVALID_REQUEST).with_error_message(Some(s(e)));
    }
    let mut grouped: BTreeMap<(i8, String, i8), Vec<AclDescription>> = BTreeMap::new();
    for a in az.sec.acls().into_iter().filter(|a| f.matches(a)) {
        grouped.entry((a.resource_type, a.name.clone(), a.pattern)).or_default().push(
            AclDescription::default()
                .with_principal(s(a.principal))
                .with_host(s(a.host))
                .with_operation(a.operation)
                .with_permission_type(a.permission),
        );
    }
    let resources = grouped
        .into_iter()
        .map(|((rt, name, pattern), acls)| {
            DescribeAclsResource::default()
                .with_resource_type(rt)
                .with_resource_name(s(name))
                .with_pattern_type(pattern)
                .with_acls(acls)
        })
        .collect();
    resp.with_resources(resources)
}

pub async fn delete_acls(az: &Authz, r: DeleteAclsRequest) -> DeleteAclsResponse {
    let fail =
        |code, msg: &str| DeleteAclsFilterResult::default().with_error_code(code).with_error_message(Some(s(msg)));
    if !az.cluster(acl::ALTER) || !az.sec.cfg.authorizer {
        let (code, msg) = if az.sec.cfg.authorizer {
            (CLUSTER_AUTHORIZATION_FAILED, "Cluster authorization failed.")
        } else {
            (SECURITY_DISABLED, "No Authorizer is configured.")
        };
        return DeleteAclsResponse::default().with_filter_results(r.filters.iter().map(|_| fail(code, msg)).collect());
    }
    let filters: Vec<Filter> = r
        .filters
        .iter()
        .map(|f| {
            filter(
                f.resource_type_filter,
                &f.resource_name_filter,
                f.pattern_type_filter,
                &f.principal_filter,
                &f.host_filter,
                f.operation,
                f.permission_type,
            )
        })
        .collect();
    // AclControlManager.deleteAcls: an invalid filter fails alone; the others still apply.
    let invalid: Vec<Option<String>> = filters.iter().map(|f| f.validate().err()).collect();
    let valid = filters.into_iter().zip(&invalid).filter(|(_, e)| e.is_none()).map(|(f, _)| f).collect();
    let removed = az.sec.delete_acls(valid).await;
    let results = match removed {
        Err(e) => r.filters.iter().map(|_| fail(-1, &format!("{e:#}"))).collect(),
        Ok(removed) => {
            let mut removed = removed.into_iter();
            invalid
                .into_iter()
                .map(|e| match e {
                    Some(e) => fail(INVALID_REQUEST, &e),
                    None => DeleteAclsFilterResult::default().with_error_message(None).with_matching_acls(
                        removed
                            .next()
                            .unwrap_or_default()
                            .into_iter()
                            .map(|a| {
                                audit_acl(az, "delete_acl", &a);
                                DeleteAclsMatchingAcl::default()
                                    .with_error_message(None)
                                    .with_resource_type(a.resource_type)
                                    .with_resource_name(s(a.name))
                                    .with_pattern_type(a.pattern)
                                    .with_principal(s(a.principal))
                                    .with_host(s(a.host))
                                    .with_operation(a.operation)
                                    .with_permission_type(a.permission)
                            })
                            .collect(),
                    ),
                })
                .collect()
        }
    };
    DeleteAclsResponse::default().with_filter_results(results)
}

// ---------------------------------------------------------------------------
// SCRAM credential APIs (ControllerApis.handleAlterUserScramCredentials -> ScramControlManager,
// KafkaApis.handleDescribeUserScramCredentialsRequest -> ScramImage.describe). The client sends
// salt + salted password, never the password, as kafka-configs.sh does.

pub async fn alter_scram(az: &Authz, r: AlterUserScramCredentialsRequest) -> AlterUserScramCredentialsResponse {
    let mut errors: BTreeMap<String, (i16, String)> = BTreeMap::new();
    let mut seen = std::collections::HashSet::new();
    let mut ops: Vec<(String, Mechanism, Option<scram::Credential>)> = vec![];
    let denied = !az.cluster(acl::ALTER);
    let dels = r.deletions.iter().map(|d| (d.name.to_string(), d.mechanism, None));
    let ups = r.upsertions.iter().map(|u| (u.name.to_string(), u.mechanism, Some(u)));
    let current = az.sec.users();
    for (name, mech, up) in dels.chain(ups) {
        let err = |code, msg: &str| Some((code, msg.to_string()));
        let m = Mechanism::from_wire(mech);
        let e = if denied {
            err(CLUSTER_AUTHORIZATION_FAILED, "Cluster authorization failed.")
        } else if name.is_empty() {
            err(UNACCEPTABLE_CREDENTIAL, "Username must not be empty")
        } else if m.is_none() {
            err(UNSUPPORTED_SASL_MECHANISM, "Unknown SCRAM mechanism")
        } else if !seen.insert(name.clone()) {
            // Per user, whatever the mechanism (ScramControlManager.alterCredentials).
            err(DUPLICATE_RESOURCE, "A user credential cannot be altered twice in the same request")
        } else {
            match up {
                Some(u) if u.iterations < scram::MIN_ITERATIONS as i32 => {
                    err(UNACCEPTABLE_CREDENTIAL, "Too few iterations")
                }
                Some(u) if u.iterations > scram::MAX_ITERATIONS as i32 => {
                    err(UNACCEPTABLE_CREDENTIAL, "Too many iterations")
                }
                Some(u) if u.salt.is_empty() || u.salted_password.is_empty() => {
                    err(UNACCEPTABLE_CREDENTIAL, "Empty salt or salted password")
                }
                None if !current
                    .get(&name)
                    .is_some_and(|c| c.contains_key(&m.expect("invariant: m.is_none() answered above"))) =>
                {
                    err(RESOURCE_NOT_FOUND, "Attempt to delete a user credential that does not exist")
                }
                _ => None,
            }
        };
        match e {
            Some(e) => {
                errors.entry(name).or_insert(e);
            }
            None => {
                let m = m.expect("invariant: m.is_none() is an error above");
                let cred =
                    up.map(|u| scram::credential_from_salted(m, &u.salt, &u.salted_password, u.iterations as u32));
                ops.push((name, m, cred));
            }
        }
    }
    ops.retain(|(n, ..)| !errors.contains_key(n));
    let mut users: Vec<String> = ops.iter().map(|o| o.0.clone()).collect();
    users.dedup();
    if !ops.is_empty()
        && let Err(e) = az
            .sec
            .alter_users(|u| {
                for (name, m, cred) in ops {
                    let creds = u.entry(name).or_default();
                    match cred {
                        Some(c) => creds.insert(m, c),
                        None => creds.remove(&m),
                    };
                }
            })
            .await
    {
        for n in users.drain(..) {
            errors.insert(n, (-1, format!("{e:#}")));
        }
    }
    for user in &users {
        az.changed("alter_user", user);
    }
    let mut results: Vec<_> = users
        .into_iter()
        .map(|u| AlterUserScramCredentialsResult::default().with_user(s(u)).with_error_message(None))
        .collect();
    results.extend(errors.into_iter().map(|(u, (code, msg))| {
        AlterUserScramCredentialsResult::default()
            .with_user(s(u))
            .with_error_code(code)
            .with_error_message(Some(s(msg)))
    }));
    AlterUserScramCredentialsResponse::default().with_results(results)
}

pub fn describe_scram(az: &Authz, r: DescribeUserScramCredentialsRequest) -> DescribeUserScramCredentialsResponse {
    let resp = DescribeUserScramCredentialsResponse::default().with_error_message(None);
    if !az.cluster(acl::DESCRIBE) {
        return resp
            .with_error_code(CLUSTER_AUTHORIZATION_FAILED)
            .with_error_message(Some(s("Cluster authorization failed.")));
    }
    let users = az.sec.users();
    let wanted: Vec<String> = match &r.users {
        Some(v) if !v.is_empty() => v.iter().map(|u| u.name.to_string()).collect(),
        _ => users.keys().cloned().collect(),
    };
    let mut unique: Vec<&String> = vec![];
    for u in &wanted {
        if !unique.contains(&u) {
            unique.push(u);
        }
    }
    let results = unique
        .into_iter()
        .map(|u| {
            let out = DescribeUserScramCredentialsResult::default().with_user(s(u.clone())).with_error_message(None);
            if wanted.iter().filter(|x| *x == u).count() > 1 {
                return out.with_error_code(DUPLICATE_RESOURCE).with_error_message(Some(s(format!(
                    "Cannot describe SCRAM credentials for the same user twice in a single request: {u}"
                ))));
            }
            match users.get(u) {
                Some(c) => out.with_credential_infos(
                    c.iter()
                        .map(|(m, c)| {
                            CredentialInfo::default().with_mechanism(m.wire()).with_iterations(c.iterations as i32)
                        })
                        .collect(),
                ),
                None => out.with_error_code(RESOURCE_NOT_FOUND).with_error_message(Some(s(format!(
                    "Attempt to describe a user credential that does not exist: {u}"
                )))),
            }
        })
        .collect();
    resp.with_results(results)
}

#[cfg(test)]
mod tests {
    //! Per-API authorization, as KafkaApis / ControllerApis check it (KafkaApisTest
    //! testDescribeConfigsWithAuthorizer, testIncrementalAlterConfigsWithAuthorizer,
    //! testHandleJoinGroupRequestAuthorizationFailed, testHandleOffsetFetchAuthorization,
    //! testListGroupsRequestFiltersUnauthorizedGroups*, testUnauthorizedTopicMetadataRequest;
    //! StandardAuthorizerTest testAllowEveryoneIfNoAclFoundConfigEnabled/Disabled).
    use std::sync::Arc;

    use kafka_protocol::messages::create_partitions_request::CreatePartitionsTopic;
    use kafka_protocol::messages::create_topics_request::CreatableTopic;
    use kafka_protocol::messages::delete_topics_request::DeleteTopicState;
    use kafka_protocol::messages::describe_configs_request::DescribeConfigsResource;
    use kafka_protocol::messages::fetch_request::FetchTopic;
    use kafka_protocol::messages::list_groups_response::ListedGroup;
    use kafka_protocol::messages::list_offsets_request::ListOffsetsTopic;
    use kafka_protocol::messages::offset_commit_request::{OffsetCommitRequestPartition, OffsetCommitRequestTopic};
    use kafka_protocol::messages::produce_request::{PartitionProduceData, TopicProduceData};

    use super::*;

    const ALICE: &str = "User:alice";

    fn tmp(name: &str) -> std::path::PathBuf {
        let d = std::env::temp_dir().join(format!("vayu-apis-{name}-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&d);
        d
    }

    /// An authorizer with `acls` for alice from 10.0.0.1.
    fn authz(dir: &std::path::Path, acls: Vec<Acl>, allow_if_no_acl: bool) -> Authz {
        let cfg = Config { authorizer: true, allow_if_no_acl, ..Config::default() };
        let _ = std::fs::remove_file(dir.join(crate::auth::ACLS_FILE)); // exactly `acls`, nothing left from before
        let sec = Security::open(dir, cfg).unwrap();
        futures_util::FutureExt::now_or_never(sec.add_acls(acls)).expect("single node: completes at once").unwrap();
        Authz { sec: Arc::new(sec), principal: ALICE.into(), host: "10.0.0.1".into() }
    }

    fn allow(rt: i8, name: &str, pattern: i8, op: i8) -> Acl {
        Acl {
            resource_type: rt,
            name: name.into(),
            pattern,
            principal: ALICE.into(),
            host: "*".into(),
            operation: op,
            permission: acl::ALLOW,
        }
    }

    fn deny(rt: i8, name: &str, op: i8) -> Acl {
        Acl { permission: acl::DENY, ..allow(rt, name, acl::LITERAL, op) }
    }

    fn deny_prefix(rt: i8, name: &str, op: i8) -> Acl {
        Acl { permission: acl::DENY, ..allow(rt, name, acl::PREFIXED, op) }
    }

    /// A v2 batch header (61 bytes, no records), transactional or not.
    fn batch(transactional: bool) -> Bytes {
        let mut b = vec![0u8; 61];
        b[8..12].copy_from_slice(&49i32.to_be_bytes());
        b[16] = 2;
        b[22] = if transactional { 0x10 } else { 0 };
        Bytes::from(b)
    }

    #[test]
    fn transactional_records_and_coordinators() {
        let d = tmp("txn");
        let az = authz(&d, vec![allow(acl::TOPIC, "t", acl::LITERAL, acl::WRITE)], false);
        let req = |txn: Option<&str>, records: Bytes| {
            ProduceRequest::default().with_transactional_id(txn.map(|t| TransactionalId(s(t)))).with_topic_data(vec![
                TopicProduceData::default()
                    .with_name(tn("t"))
                    .with_partition_data(vec![PartitionProduceData::default().with_records(Some(records))]),
            ])
        };
        // KafkaApis.handleProduceRequest: the transactional id is checked only for transactional records.
        assert!(produce(&az, &mut req(Some("tx"), batch(false))).is_empty());
        assert_eq!(
            produce(&az, &mut req(Some("tx"), batch(true)))[0].1.error_code,
            TRANSACTIONAL_ID_AUTHORIZATION_FAILED
        );
        assert_eq!(produce(&az, &mut req(None, batch(true)))[0].1.error_code, TRANSACTIONAL_ID_AUTHORIZATION_FAILED);
        // The second batch is the transactional one; a bad length stops the scan without panicking.
        let two = Bytes::from([batch(false), batch(true)].concat());
        assert!(transactional(Some(&two)));
        let mut bad = batch(false).to_vec();
        bad[8..12].copy_from_slice(&i32::MIN.to_be_bytes());
        assert!(!transactional(Some(&Bytes::from(bad))) && !transactional(Some(&Bytes::from_static(b"short"))));
        let az = authz(
            &d,
            vec![
                allow(acl::TRANSACTIONAL_ID, "tx", acl::LITERAL, acl::WRITE),
                allow(acl::TOPIC, "t", acl::LITERAL, acl::WRITE),
            ],
            false,
        );
        assert!(produce(&az, &mut req(Some("tx"), batch(true))).is_empty());
        // FindCoordinator for a share coordinator needs CLUSTER_ACTION.
        let resp = FindCoordinatorResponse::default().with_node_id(BrokerId(0)).with_host(s("h")).with_port(9092);
        assert_eq!(find_coordinator(&az, 2, resp.clone(), 3, "g:t:0").error_code, CLUSTER_AUTHORIZATION_FAILED);
        let az = authz(&d, vec![allow(acl::CLUSTER, acl::CLUSTER_NAME, acl::LITERAL, acl::CLUSTER_ACTION)], false);
        assert_eq!(find_coordinator(&az, 2, resp, 3, "g:t:0").error_code, 0);
        let _ = std::fs::remove_dir_all(&d);
    }

    #[test]
    fn authorized_operations_and_create_topic_configs() {
        let d = tmp("ops");
        let az = authz(
            &d,
            vec![
                allow(acl::TOPIC, "t", acl::LITERAL, acl::WRITE),
                allow(acl::TOPIC, "t", acl::LITERAL, acl::ALTER_CONFIGS),
                allow(acl::GROUP, "g", acl::LITERAL, acl::ALL),
                deny(acl::GROUP, "g", acl::DELETE),
            ],
            false,
        );
        let bits = |ops: &[i8]| ops.iter().fold(0, |b, o| b | 1 << o);
        // WRITE implies DESCRIBE, ALTER_CONFIGS implies DESCRIBE_CONFIGS (AuthHelper.authorizedOperations).
        assert_eq!(
            az.operations(acl::TOPIC, "t"),
            bits(&[acl::WRITE, acl::DESCRIBE, acl::ALTER_CONFIGS, acl::DESCRIBE_CONFIGS])
        );
        assert_eq!(
            az.operations(acl::GROUP, "g"),
            bits(&[acl::READ, acl::DESCRIBE, acl::DESCRIBE_CONFIGS, acl::ALTER_CONFIGS])
        );
        assert_eq!(az.operations(acl::CLUSTER, acl::CLUSTER_NAME), 0);
        let dg = || {
            DescribeGroupsResponse::default()
                .with_groups(vec![DescribedGroup::default().with_group_id(GroupId(s("g")))])
        };
        assert_eq!(describe_groups(&az, true, dg()).groups[0].authorized_operations, az.operations(acl::GROUP, "g"));
        assert_eq!(describe_groups(&az, false, dg()).groups[0].authorized_operations, i32::MIN);
        // CreateTopics: no DESCRIBE_CONFIGS, no configs or counts in the answer.
        let created = |n: &str| {
            CreatableTopicResult::default().with_name(tn(n)).with_num_partitions(3).with_replication_factor(1)
        };
        let mut resp = CreateTopicsResponse::default().with_topics(vec![created("t"), created("u")]);
        create_topics_configs(&az, &mut resp);
        assert_eq!((resp.topics[0].topic_config_error_code, resp.topics[0].num_partitions), (0, 3));
        assert_eq!(
            (resp.topics[1].topic_config_error_code, resp.topics[1].num_partitions),
            (TOPIC_AUTHORIZATION_FAILED, -1)
        );
        // Broker loggers and client metrics are cluster resources.
        let res = |t: i8| DescribeConfigsResource::default().with_resource_type(t).with_resource_name(s("x"));
        let mut r = DescribeConfigsRequest::default()
            .with_resources(vec![res(CONFIG_BROKER_LOGGER), res(CONFIG_CLIENT_METRICS)]);
        let codes: Vec<i16> = describe_configs(&az, &mut r).iter().map(|x| x.error_code).collect();
        assert_eq!(codes, [CLUSTER_AUTHORIZATION_FAILED; 2]);
        let _ = std::fs::remove_dir_all(&d);
    }

    #[tokio::test]
    async fn acl_apis_reject_unknown_codes() {
        let d = tmp("aclapi");
        let az = authz(&d, vec![allow(acl::CLUSTER, acl::CLUSTER_NAME, acl::LITERAL, acl::ALL)], false);
        let describe = |rt: i8, pattern: i8| {
            DescribeAclsRequest::default()
                .with_resource_type_filter(rt)
                .with_pattern_type_filter(pattern)
                .with_operation(acl::ANY)
                .with_permission_type(acl::ANY)
        };
        assert_eq!(describe_acls(&az, describe(acl::ANY, acl::ANY)).error_code, 0);
        assert_eq!(describe_acls(&az, describe(0, acl::ANY)).error_code, INVALID_REQUEST);
        assert_eq!(describe_acls(&az, describe(acl::ANY, 9)).error_code, INVALID_REQUEST);
        // DeleteAcls: the bad filter fails alone, the good one still deletes.
        use kafka_protocol::messages::delete_acls_request::DeleteAclsFilter;
        let f = |rt: i8| {
            DeleteAclsFilter::default()
                .with_resource_type_filter(rt)
                .with_resource_name_filter(None)
                .with_principal_filter(None)
                .with_host_filter(None)
                .with_pattern_type_filter(acl::ANY)
                .with_operation(acl::ANY)
                .with_permission_type(acl::ANY)
        };
        let resp = delete_acls(&az, DeleteAclsRequest::default().with_filters(vec![f(0), f(acl::CLUSTER)])).await;
        let codes: Vec<(i16, usize)> =
            resp.filter_results.iter().map(|r| (r.error_code, r.matching_acls.len())).collect();
        assert_eq!(codes, [(INVALID_REQUEST, 0), (0, 1)]);
        // CreateAcls: every resource type Kafka has, CIDR hosts; a bad CIDR is INVALID_REQUEST.
        use kafka_protocol::messages::create_acls_request::AclCreation;
        let c = |rt: i8, name: &str, host: &str, op: i8| {
            AclCreation::default()
                .with_resource_type(rt)
                .with_resource_name(s(name))
                .with_resource_pattern_type(acl::LITERAL)
                .with_principal(s("User:bob"))
                .with_host(s(host))
                .with_operation(op)
                .with_permission_type(acl::ALLOW)
        };
        let _ = std::fs::remove_file(d.join(crate::auth::ACLS_FILE));
        let cfg = Config { authorizer: true, super_users: vec!["User:admin".into()], ..Config::default() };
        let az =
            Authz { sec: Arc::new(Security::open(&d, cfg).unwrap()), principal: "User:admin".into(), host: "h".into() };
        let r = CreateAclsRequest::default().with_creations(vec![
            c(acl::DELEGATION_TOKEN, "tok", "*", acl::DESCRIBE),
            c(acl::USER, "User:carol", "10.0.0.0/8", acl::CREATE_TOKENS),
            c(acl::TRANSACTIONAL_ID, "tx", "2001:db8::/32", acl::TWO_PHASE_COMMIT),
            c(acl::TOPIC, "t", "10.0.0.0/40", acl::READ),
            c(acl::TOPIC, "t", "", acl::READ),
        ]);
        let codes: Vec<i16> = create_acls(&az, r).await.results.iter().map(|r| r.error_code).collect();
        assert_eq!(codes, [0, 0, 0, INVALID_REQUEST, INVALID_REQUEST]);
        assert_eq!(az.sec.acls().len(), 3);
        let _ = std::fs::remove_dir_all(&d);
    }

    fn tn(n: &str) -> TopicName {
        TopicName(s(n))
    }

    #[test]
    fn produce_fetch_and_list_offsets_per_topic() {
        let d = tmp("data");
        let az = authz(
            &d,
            vec![
                allow(acl::TOPIC, "ok", acl::LITERAL, acl::ALL),
                allow(acl::TOPIC, "w", acl::LITERAL, acl::WRITE),
                deny(acl::TOPIC, "w", acl::READ),
            ],
            false,
        );
        let part = |i| PartitionProduceData::default().with_index(i).with_records(Some(Bytes::new()));
        let mut r = ProduceRequest::default().with_topic_data(vec![
            TopicProduceData::default().with_name(tn("ok")).with_partition_data(vec![part(0)]),
            TopicProduceData::default().with_name(tn("w")).with_partition_data(vec![part(0)]),
            TopicProduceData::default().with_name(tn("no")).with_partition_data(vec![part(0), part(1)]),
        ]);
        let denied = produce(&az, &mut r);
        assert_eq!(r.topic_data.iter().map(|t| t.name.to_string()).collect::<Vec<_>>(), ["ok", "w"]);
        assert_eq!(denied.len(), 2);
        assert!(
            denied
                .iter()
                .all(|(t, p)| t.as_str() == "no" && p.error_code == TOPIC_AUTHORIZATION_FAILED && p.base_offset == -1)
        );

        // Fetch: READ; WRITE alone (or a DENY on READ) is not enough; nothing left -> no long poll.
        let mut f = FetchRequest::default()
            .with_max_wait_ms(500)
            .with_topics(vec![FetchTopic::default().with_topic(tn("w")), FetchTopic::default().with_topic(tn("ok"))]);
        assert_eq!(fetch(&az, &mut f).len(), 1);
        assert_eq!((f.topics.len(), f.max_wait_ms), (1, 500));
        let mut f =
            FetchRequest::default().with_max_wait_ms(500).with_topics(vec![FetchTopic::default().with_topic(tn("w"))]);
        fetch(&az, &mut f);
        assert_eq!(f.max_wait_ms, 0);
        // ListOffsets: DESCRIBE, implied by WRITE (StandardAuthorizerData IMPLIES_DESCRIBE).
        let mut l = ListOffsetsRequest::default().with_topics(vec![
            ListOffsetsTopic::default().with_name(tn("w")),
            ListOffsetsTopic::default().with_name(tn("no")),
        ]);
        let out = list_offsets(&az, &mut l);
        assert_eq!((l.topics.len(), out.len(), out[0].name.as_str()), (1, 1, "no"));
        let _ = std::fs::remove_dir_all(&d);
    }

    #[test]
    fn idempotent_producer_needs_idempotent_write_or_some_topic_write() {
        let d = tmp("idem");
        let r = InitProducerIdRequest::default().with_transactional_id(None);
        assert_eq!(init_producer_id(&authz(&d, vec![], false), &r).unwrap().error_code, CLUSTER_AUTHORIZATION_FAILED);
        assert!(
            init_producer_id(
                &authz(&d, vec![allow(acl::CLUSTER, acl::CLUSTER_NAME, acl::LITERAL, acl::IDEMPOTENT_WRITE)], false),
                &r
            )
            .is_none()
        );
        assert!(
            init_producer_id(&authz(&d, vec![allow(acl::TOPIC, "x-", acl::PREFIXED, acl::WRITE)], false), &r).is_none()
        );
        // A prefix DENY that dominates the only ALLOW leaves no topic to write (Kafka subtracts it).
        let dominated =
            vec![allow(acl::TOPIC, "x-1", acl::LITERAL, acl::WRITE), deny_prefix(acl::TOPIC, "x-", acl::WRITE)];
        assert_eq!(
            init_producer_id(&authz(&d, dominated, false), &r).unwrap().error_code,
            CLUSTER_AUTHORIZATION_FAILED
        );
        let tx = InitProducerIdRequest::default().with_transactional_id(Some(TransactionalId(s("t"))));
        assert_eq!(
            init_producer_id(&authz(&d, vec![allow(acl::TOPIC, "*", acl::LITERAL, acl::ALL)], false), &tx)
                .unwrap()
                .error_code,
            TRANSACTIONAL_ID_AUTHORIZATION_FAILED
        );
        let _ = std::fs::remove_dir_all(&d);
    }

    #[test]
    fn topic_admin_apis() {
        let d = tmp("admin");
        // CREATE on the cluster covers every topic; otherwise per topic.
        let mut r = CreateTopicsRequest::default().with_topics(vec![
            CreatableTopic::default().with_name(tn("a")),
            CreatableTopic::default().with_name(tn("b")),
        ]);
        assert!(
            create_topics(
                &authz(&d, vec![allow(acl::CLUSTER, acl::CLUSTER_NAME, acl::LITERAL, acl::CREATE)], false),
                &mut r
            )
            .is_empty()
        );
        let out = create_topics(&authz(&d, vec![allow(acl::TOPIC, "a", acl::LITERAL, acl::CREATE)], false), &mut r);
        assert_eq!((r.topics.len(), out[0].name.as_str(), out[0].error_code), (1, "b", TOPIC_AUTHORIZATION_FAILED));
        // CreatePartitions: ALTER per topic.
        let mut r = CreatePartitionsRequest::default()
            .with_topics(vec![CreatePartitionsTopic::default().with_name(tn("a")).with_count(3)]);
        assert_eq!(
            create_partitions(&authz(&d, vec![allow(acl::TOPIC, "a", acl::LITERAL, acl::DESCRIBE)], false), &mut r)
                .len(),
            1
        );
        // Configs: topic by name, broker via the cluster, group by name.
        let res = |t: i8, n: &str| DescribeConfigsResource::default().with_resource_type(t).with_resource_name(s(n));
        let mut r = DescribeConfigsRequest::default().with_resources(vec![
            res(CONFIG_TOPIC, "a"),
            res(CONFIG_BROKER, "0"),
            res(CONFIG_GROUP, "g"),
            res(CONFIG_TOPIC, "b"),
        ]);
        let az = authz(&d, vec![allow(acl::TOPIC, "a", acl::LITERAL, acl::ALTER_CONFIGS)], false); // implies DESCRIBE_CONFIGS
        let codes: Vec<i16> = describe_configs(&az, &mut r).iter().map(|x| x.error_code).collect();
        assert_eq!(codes, [CLUSTER_AUTHORIZATION_FAILED, GROUP_AUTHORIZATION_FAILED, TOPIC_AUTHORIZATION_FAILED]);
        assert_eq!(r.resources.len(), 1);
        let _ = std::fs::remove_dir_all(&d);
    }

    #[tokio::test]
    async fn delete_topics_hides_names_the_client_may_not_describe() {
        let d = tmp("del");
        let b = Broker {
            store: crate::data::Store::open(&d).unwrap(),
            groups: crate::group::Coordinator::open(&d).unwrap(),
            txn: crate::txn::Coordinator::open(&d).unwrap(),
            node_id: 0,
            host: "h".into(),
            port: 1,
            listeners: vec![],
            default_partitions: 1,
            cluster: None,
        };
        let secret = b.store.create_topic("secret", 1).unwrap();
        let mine = b.store.create_topic("mine", 1).unwrap();
        let az = authz(&d, vec![allow(acl::TOPIC, "mine", acl::LITERAL, acl::DELETE)], false);
        let mut r = DeleteTopicsRequest::default().with_topics(vec![
            DeleteTopicState::default().with_topic_id(secret.id),
            DeleteTopicState::default().with_topic_id(mine.id),
            DeleteTopicState::default().with_topic_id(uuid::Uuid::new_v4()),
        ]);
        let out = delete_topics(&b, &az, &mut r);
        assert_eq!(out.len(), 1);
        assert_eq!(
            (out[0].name.clone(), out[0].topic_id, out[0].error_code),
            (None, secret.id, TOPIC_AUTHORIZATION_FAILED)
        );
        assert_eq!(r.topics.len(), 2, "mine, and the unknown id left for UNKNOWN_TOPIC_ID");
        let mut by_name = DeleteTopicsRequest::default().with_topic_names(vec![tn("secret"), tn("mine")]);
        assert_eq!(delete_topics(&b, &az, &mut by_name).len(), 1);
        let _ = std::fs::remove_dir_all(&d);
    }

    #[test]
    fn group_apis() {
        let d = tmp("groups");
        let az = authz(
            &d,
            vec![allow(acl::GROUP, "app-", acl::PREFIXED, acl::READ), allow(acl::TOPIC, "t", acl::LITERAL, acl::READ)],
            false,
        );
        assert!(!group_read_denied(&az, "app-1"));
        assert!(group_read_denied(&az, "other"));
        let topic = |n: &str| {
            OffsetCommitRequestTopic::default()
                .with_name(tn(n))
                .with_partitions(vec![OffsetCommitRequestPartition::default()])
        };
        let mut r =
            OffsetCommitRequest::default().with_group_id(GroupId(s("app-1"))).with_topics(vec![topic("t"), topic("u")]);
        let out = offset_commit(&az, &mut r);
        assert_eq!((r.topics.len(), out[0].partitions[0].error_code), (1, TOPIC_AUTHORIZATION_FAILED));
        let mut r = OffsetCommitRequest::default().with_group_id(GroupId(s("other"))).with_topics(vec![topic("t")]);
        assert_eq!(offset_commit(&az, &mut r)[0].partitions[0].error_code, GROUP_AUTHORIZATION_FAILED);
        // ListGroups keeps describable groups only (READ implies DESCRIBE); DescribeGroups masks.
        let lg = |n: &str| ListedGroup::default().with_group_id(GroupId(s(n)));
        let resp = list_groups(&az, ListGroupsResponse::default().with_groups(vec![lg("app-1"), lg("other")]));
        assert_eq!(resp.groups.len(), 1);
        let dg = DescribeGroupsResponse::default().with_groups(vec![
            DescribedGroup::default().with_group_id(GroupId(s("other"))).with_group_state(s("Stable")),
        ]);
        let g = &describe_groups(&az, true, dg).groups[0];
        assert_eq!((g.error_code, g.group_state.as_str()), (GROUP_AUTHORIZATION_FAILED, ""));
        let mut r = DeleteGroupsRequest::default().with_groups_names(vec![GroupId(s("app-1"))]);
        assert_eq!(delete_groups(&az, &mut r).len(), 1, "READ does not imply DELETE");
        let _ = std::fs::remove_dir_all(&d);
    }

    #[test]
    fn allow_everyone_if_no_acl_found() {
        let d = tmp("noacl");
        // Only resources with no ACL at all fall back to the default; any ACL on it (for anyone) counts.
        let other = Acl { principal: "User:bob".into(), ..allow(acl::TOPIC, "bobs", acl::LITERAL, acl::READ) };
        let az = authz(&d, vec![other], true);
        assert!(az.topic(acl::READ, "free"));
        assert!(!az.topic(acl::READ, "bobs"));
        let az = authz(&d, vec![], false);
        assert!(!az.topic(acl::READ, "free"));
        let _ = std::fs::remove_dir_all(&d);
    }

    /// ScramControlManager.alterCredentials: one change per user and request, across mechanisms
    /// (kafka-configs.sh --add-config 'SCRAM-SHA-256=[..],SCRAM-SHA-512=[..]' fails as in Kafka);
    /// separate requests are fine.
    #[tokio::test]
    async fn scram_one_change_per_user() {
        use kafka_protocol::messages::alter_user_scram_credentials_request::ScramCredentialUpsertion;
        let d = tmp("scram-dup");
        let az = authz(&d, vec![], true);
        let up = |user: &str, m: Mechanism| {
            ScramCredentialUpsertion::default()
                .with_name(s(user))
                .with_mechanism(m.wire())
                .with_iterations(scram::MIN_ITERATIONS as i32)
                .with_salt(bytes::Bytes::from_static(b"salt"))
                .with_salted_password(bytes::Bytes::from_static(b"salted"))
        };
        let req = |ups| AlterUserScramCredentialsRequest::default().with_upsertions(ups);
        let codes = |r: AlterUserScramCredentialsResponse| -> Vec<(String, i16)> {
            r.results.iter().map(|x| (x.user.to_string(), x.error_code)).collect()
        };
        let both = vec![up("alice", Mechanism::Sha256), up("alice", Mechanism::Sha512), up("bob", Mechanism::Sha256)];
        assert_eq!(codes(alter_scram(&az, req(both)).await), [("bob".into(), 0), ("alice".into(), DUPLICATE_RESOURCE)]);
        assert!(!az.sec.users().contains_key("alice"), "neither of alice's changes applied");
        assert_eq!(codes(alter_scram(&az, req(vec![up("alice", Mechanism::Sha512)])).await), [("alice".into(), 0)]);
        let _ = std::fs::remove_dir_all(&d);
    }
}
