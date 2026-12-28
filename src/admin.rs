// SPDX-License-Identifier: AGPL-3.0-only
// Copyright (c) 2026 The VayuMQ Authors

//! Admin APIs: DescribeConfigs, IncrementalAlterConfigs, AlterConfigs, DeleteTopics,
//! CreatePartitions, DescribeCluster, DeleteRecords. Storage-side work lives in `data.rs`.

use crate::quota;
use kafka_protocol::messages::create_partitions_response::CreatePartitionsTopicResult;
use kafka_protocol::messages::delete_records_response::{DeleteRecordsPartitionResult, DeleteRecordsTopicResult};
use kafka_protocol::messages::delete_topics_response::DeletableTopicResult;
use kafka_protocol::messages::describe_cluster_response::DescribeClusterBroker;
use kafka_protocol::messages::describe_configs_response::{
    DescribeConfigsResourceResult, DescribeConfigsResult, DescribeConfigsSynonym,
};
use kafka_protocol::messages::incremental_alter_configs_response::AlterConfigsResourceResponse;
use kafka_protocol::messages::*;
use kafka_protocol::protocol::StrBytes;
use uuid::Uuid;

use crate::cluster::{
    Cmd,
    meta::{DRAIN, Drain, MAINTENANCE},
};
use crate::data::{self, TOPIC_CONFIGS, config_note, validate_config};
use crate::server::Broker;
use crate::txn;

/// APIs this module answers, with advertised version ranges. Add a row only once its handler is real.
const POLICY_VIOLATION: i16 = 44;

pub const SUPPORTED: &[(ApiKey, i16, i16)] = &[
    (ApiKey::DescribeConfigs, 1, 4),
    (ApiKey::IncrementalAlterConfigs, 0, 1),
    (ApiKey::AlterConfigs, 0, 2),
    (ApiKey::DeleteTopics, 1, 6),
    (ApiKey::CreatePartitions, 0, 3),
    (ApiKey::DescribeCluster, 0, 2),
    (ApiKey::DeleteRecords, 0, 2),
];

const UNKNOWN_SERVER_ERROR: i16 = -1;
const UNKNOWN_TOPIC_OR_PARTITION: i16 = 3;
const INVALID_PARTITIONS: i16 = 37;
const INVALID_REPLICA_ASSIGNMENT: i16 = 39;
const INVALID_CONFIG: i16 = 40;
const INVALID_REQUEST: i16 = 42;
const UNSUPPORTED_VERSION: i16 = 35;
const UNKNOWN_TOPIC_ID: i16 = 100;

// ConfigResource.Type
const TOPIC: i8 = 2;
const BROKER: i8 = 4;
const BROKER_LOGGER: i8 = 8;
const CLIENT_METRICS: i8 = 16;
const GROUP: i8 = 32;
// DescribeConfigsResponse.ConfigSource
const TOPIC_CONFIG: i8 = 1;
const DYNAMIC_BROKER_CONFIG: i8 = 2;
const DYNAMIC_DEFAULT_BROKER_CONFIG: i8 = 3;
const STATIC_BROKER_CONFIG: i8 = 4;
const DEFAULT_CONFIG: i8 = 5;
// ConfigEntry.ConfigType
const INT: i8 = 3;
const SHORT: i8 = 4;
const LONG: i8 = 5;
const DOUBLE: i8 = 6;
const LIST: i8 = 7;
const STRING: i8 = 2;
// AlterConfigOp.OpType
const SET: i8 = 0;
const DELETE: i8 = 1;
const APPEND: i8 = 2;
const SUBTRACT: i8 = 3;

fn s(v: impl Into<String>) -> StrBytes {
    StrBytes::from_string(v.into())
}

fn config_type(name: &str) -> i8 {
    match name {
        DRAIN => STRING,
        MAINTENANCE | "remote.storage.enable" => 1, // BOOLEAN
        "cleanup.policy"
        | "log.cleanup.policy"
        | "leader.replication.throttled.replicas"
        | "follower.replication.throttled.replicas" => LIST,
        "min.cleanable.dirty.ratio" | "log.cleaner.min.cleanable.ratio" => DOUBLE,
        "segment.bytes"
        | "log.segment.bytes"
        | "log.retention.hours"
        | "log.roll.hours"
        | "broker.id"
        | "num.partitions"
        | "log.index.interval.bytes" => INT,
        "max.message.bytes" | "message.max.bytes" => INT,
        "producer.id.expiration.ms" | "producer.id.expiration.check.interval.ms" => INT,
        "transaction.max.timeout.ms" | "transactional.id.expiration.ms" => INT,
        "transaction.version" => SHORT,
        "advertised.listeners" | "message.timestamp.type" | "log.message.timestamp.type" | "compression.type" => STRING,
        "compression.gzip.level" | "compression.zstd.level" => INT,
        _ => LONG,
    }
}

fn load(v: &std::sync::atomic::AtomicI64) -> String {
    v.load(std::sync::atomic::Ordering::Relaxed).to_string()
}

/// The broker config a topic config defaults to (ServerTopicConfigSynonyms) and its value. Kafka's
/// defaults for retention and segment roll are set in hours (log.retention.hours=168,
/// log.roll.hours=168); their .ms synonyms have no default.
fn broker_default(topic_config: &str, value: &str) -> (String, String) {
    let hours = || (value.parse::<i64>().unwrap_or(0) / 3_600_000).to_string();
    match topic_config {
        "retention.ms" => ("log.retention.hours".into(), hours()),
        "segment.ms" => ("log.roll.hours".into(), hours()),
        k => (broker_name(k), value.into()),
    }
}

/// Broker-level name of a topic config's default (its Kafka synonym).
fn broker_name(topic_config: &str) -> String {
    match topic_config {
        "max.message.bytes" => "message.max.bytes".into(),
        "min.cleanable.dirty.ratio" => "log.cleaner.min.cleanable.ratio".into(),
        "delete.retention.ms" | "min.compaction.lag.ms" | "max.compaction.lag.ms" => {
            format!("log.cleaner.{topic_config}")
        }
        k if k.starts_with("compression.") => k.into(),
        k => format!("log.{k}"),
    }
}

fn synonym(name: &str, value: &str, source: i8) -> DescribeConfigsSynonym {
    DescribeConfigsSynonym::default().with_name(s(name)).with_value(Some(s(value))).with_source(source)
}

/// One config; its synonyms are itself, as for a static or default broker config (ConfigHelper).
fn entry(name: &str, value: &str, source: i8, read_only: bool, docs: bool) -> DescribeConfigsResourceResult {
    let doc = (name == "cleanup.policy").then_some(data::CLEANUP_POLICY_DOC);
    DescribeConfigsResourceResult::default()
        .with_name(s(name))
        .with_value(Some(s(value)))
        .with_read_only(read_only)
        .with_config_source(source)
        .with_config_type(config_type(name))
        .with_documentation(doc.filter(|_| docs).map(s))
        .with_synonyms(vec![synonym(name, value, source)])
}

/// ConfigHelper.createTopicConfigEntry: the override (if any), then the broker default it falls
/// back to. The replication throttle lists have no broker synonym (ServerTopicConfigSynonyms).
fn topic_entry(name: &str, value: &str, overridden: bool, docs: bool) -> DescribeConfigsResourceResult {
    let mut synonyms = vec![];
    if overridden {
        synonyms.push(synonym(name, value, TOPIC_CONFIG));
    }
    // Topic-only: no broker synonym (ServerTopicConfigSynonyms).
    let topic_only = name.ends_with(".throttled.replicas") || name == "remote.storage.enable" || name == "vayu.storage";
    if let Some((_, default)) = TOPIC_CONFIGS.iter().find(|c| c.0 == name && !topic_only) {
        let (k, v) = broker_default(name, default);
        synonyms.push(synonym(&k, &v, DEFAULT_CONFIG));
    }
    let source = if overridden { TOPIC_CONFIG } else { DEFAULT_CONFIG };
    entry(name, value, source, false, docs).with_synonyms(synonyms)
}

pub async fn describe_configs(b: &Broker, mut r: DescribeConfigsRequest, _v: i16) -> DescribeConfigsResponse {
    let (docs, synonyms) = (r.include_documentation, r.include_synonyms);
    // Replicated broker settings are readable through any broker, even while the
    // requested node is down. Static settings still require the broker itself.
    let meta =
        b.cluster.as_ref().filter(|_| r.resources.iter().any(|res| res.resource_type == BROKER)).map(|c| c.meta());
    let groups = crate::share::take_group_configs(&mut r);
    let results = r
        .resources
        .into_iter()
        .map(|res| {
            let name = res.resource_name.to_string();
            let out = DescribeConfigsResult::default()
                .with_resource_type(res.resource_type)
                .with_resource_name(res.resource_name);
            let wanted = |k: &str| {
                res.configuration_keys.as_ref().is_none_or(|keys| keys.is_empty() || keys.iter().any(|w| &**w == k))
            };
            let configs: Vec<_> = match res.resource_type {
                TOPIC => match b.store.topic_configs(&name) {
                    None => {
                        return out
                            .with_error_code(UNKNOWN_TOPIC_OR_PARTITION)
                            .with_error_message(Some(s(format!("unknown topic {name}"))));
                    }
                    Some(cs) => {
                        // Unset min.insync.replicas of a replicated topic: the cluster default
                        // (default_min_isr), reported as a default (DEFAULT_CONFIG): nobody set it, so tools must not
                        // point at a broker setting or a topic override.
                        let rf = b.cluster.as_ref().and_then(|c| {
                            c.meta().topics.get(&name).and_then(|t| t.parts.first()).map(|p| p.original().len())
                        });
                        let min_isr = crate::data::default_min_isr(rf.unwrap_or(1));
                        cs.iter()
                            .map(|(k, v, default)| match k.as_str() {
                                "min.insync.replicas" if *default && min_isr > 1 => {
                                    entry(k, &min_isr.to_string(), DEFAULT_CONFIG, false, docs)
                                }
                                _ => topic_entry(k, v, !*default, docs),
                            })
                            .collect()
                    }
                },
                BROKER
                    if !name.is_empty()
                        && name != b.node_id.to_string()
                        && meta.is_some()
                        && res.configuration_keys.as_ref().is_some_and(|keys| {
                            !keys.is_empty() && keys.iter().all(|k| matches!(k.as_str(), MAINTENANCE | DRAIN))
                        })
                        && name.parse::<i32>().is_ok_and(|id| id >= 0) =>
                {
                    vec![]
                }
                BROKER if name.is_empty() || name == b.node_id.to_string() => {
                    // Broker settings are fixed at startup: read-only, and never "dynamic".
                    let mut cs = vec![
                        entry("broker.id", &b.node_id.to_string(), STATIC_BROKER_CONFIG, true, docs),
                        entry("num.partitions", &b.default_partitions.to_string(), STATIC_BROKER_CONFIG, true, docs),
                        entry("advertised.listeners", &b.advertised_listeners(), STATIC_BROKER_CONFIG, true, docs),
                        entry("log.index.interval.bytes", "4096", DEFAULT_CONFIG, true, docs),
                        entry(
                            "producer.id.expiration.ms",
                            &load(&data::PRODUCER_ID_EXPIRATION_MS),
                            STATIC_BROKER_CONFIG,
                            true,
                            docs,
                        ),
                        entry(
                            "producer.id.expiration.check.interval.ms",
                            &load(&data::PRODUCER_ID_EXPIRATION_CHECK_MS),
                            STATIC_BROKER_CONFIG,
                            true,
                            docs,
                        ),
                        entry(
                            "transaction.max.timeout.ms",
                            &txn::MAX_TIMEOUT_MS.to_string(),
                            DEFAULT_CONFIG,
                            true,
                            docs,
                        ),
                        entry(
                            "transactional.id.expiration.ms",
                            &txn::ID_EXPIRATION_MS.to_string(),
                            DEFAULT_CONFIG,
                            true,
                            docs,
                        ),
                        entry(
                            "transaction.version",
                            &txn::TRANSACTION_VERSION.load(std::sync::atomic::Ordering::Relaxed).to_string(),
                            STATIC_BROKER_CONFIG,
                            true,
                            docs,
                        ),
                    ];
                    cs.extend(
                        TOPIC_CONFIGS
                            .iter()
                            .filter(|(k, _)| {
                                !k.ends_with(".replication.throttled.replicas")
                                    && *k != "remote.storage.enable"
                                    && *k != "vayu.storage"
                            }) // topic-only
                            .map(|(k, v)| broker_default(k, v))
                            .map(|(k, v)| entry(&k, &v, DEFAULT_CONFIG, true, docs)),
                    );
                    // Dynamic configs (cluster): this broker's own, else the cluster-wide default.
                    if let (Some(c), Some(m)) = (&b.cluster, &meta) {
                        for key in BROKER_DYNAMIC {
                            let own = m.broker_configs.get(&b.node_id).and_then(|c| c.get(*key));
                            let default = m.broker_configs.get(&-1).and_then(|c| c.get(*key));
                            match (own, default) {
                                (Some(v), default) => {
                                    let mut e = entry(key, v, DYNAMIC_BROKER_CONFIG, false, docs);
                                    e.synonyms.extend(default.map(|d| synonym(key, d, DYNAMIC_DEFAULT_BROKER_CONFIG)));
                                    cs.push(e)
                                }
                                (None, Some(v)) => cs.push(entry(key, v, DYNAMIC_DEFAULT_BROKER_CONFIG, false, docs)),
                                _ => {}
                            }
                        }
                        if let Some(r) = c.rack.get() {
                            cs.push(entry(crate::cluster::meta::RACK, r, STATIC_BROKER_CONFIG, true, docs));
                        }
                    }
                    cs
                }
                t => {
                    return out
                        .with_error_code(INVALID_REQUEST)
                        .with_error_message(Some(s(format!("unsupported resource type {t} / name {name:?}"))));
                }
            };
            let mut configs = configs;
            if res.resource_type == BROKER
                && let (Some(m), Ok(id)) = (&meta, name.parse::<i32>())
            {
                if let Some(drain) = m.drains.get(&id) {
                    let value = serde_json::to_string(drain).expect("invariant: Drain serializes");
                    configs.push(entry(DRAIN, &value, DYNAMIC_BROKER_CONFIG, false, docs));
                }
                let on = m.maintenance == Some(id);
                configs.push(entry(
                    MAINTENANCE,
                    if on { "true" } else { "false" },
                    if on { DYNAMIC_BROKER_CONFIG } else { DEFAULT_CONFIG },
                    false,
                    docs,
                ));
            }
            let configs = configs.into_iter().filter(|c| wanted(&c.name));
            // Synonyms only when asked (DescribeConfigsRequest.includeSynonyms).
            out.with_configs(configs.map(|c| if synonyms { c } else { c.with_synonyms(vec![]) }).collect())
        })
        .collect::<Vec<_>>();
    let mut results = results;
    results.extend(crate::share::describe_configs(b, groups, docs).await);
    DescribeConfigsResponse::default().with_results(results)
}

/// Both AlterConfigs versions and local console changes share this completion path.
pub async fn apply_configs(
    b: &Broker,
    az: &crate::auth::Authz,
    r: IncrementalAlterConfigsRequest,
    v: i16,
) -> IncrementalAlterConfigsResponse {
    let apply = !r.validate_only;
    let resp = incremental_alter_configs(b, r, v).await;
    if apply && az.sec.audit.get().is_some() {
        for res in resp.responses.iter().filter(|r| r.error_code == 0) {
            let kind = match res.resource_type {
                TOPIC => "TOPIC",
                GROUP => "GROUP",
                _ => "BROKER",
            };
            az.changed("alter_configs", &format!("{kind}:{}", res.resource_name));
        }
    }
    resp
}

async fn incremental_alter_configs(
    b: &Broker,
    r: IncrementalAlterConfigsRequest,
    _v: i16,
) -> IncrementalAlterConfigsResponse {
    let mut r = r;
    let groups = crate::share::take_group_alters(&mut r);
    let mut responses = crate::share::alter_configs(b, groups, r.validate_only).await;
    for res in r.resources {
        let out = AlterConfigsResourceResponse::default()
            .with_resource_type(res.resource_type)
            .with_resource_name(res.resource_name.clone());
        let (code, msg) = if res.resource_type == BROKER && b.cluster.is_some() {
            alter_broker(b, &res, r.validate_only).await
        } else {
            alter_topic(b, &res, r.validate_only).await
        };
        responses.push(out.with_error_code(code).with_error_message(msg.map(s)));
    }
    IncrementalAlterConfigsResponse::default().with_responses(responses)
}

/// AlterConfigs, the old non-incremental API: the request is a resource's whole set of overrides,
/// so every override it does not list goes back to its default (Kafka's
/// ConfigurationControlManager.legacyAlterConfigResource). Translated to IncrementalAlterConfigs:
/// listed keys SET (a null value DELETE), every other override DELETE. Returns the incremental
/// request and the answers for resources refused up front (unknown type, listed twice).
pub fn legacy_alter_configs(
    b: &Broker,
    r: AlterConfigsRequest,
) -> (IncrementalAlterConfigsRequest, Vec<alter_configs_response::AlterConfigsResourceResponse>) {
    use incremental_alter_configs_request::{AlterConfigsResource, AlterableConfig};
    let refuse = |res: &alter_configs_request::AlterConfigsResource, code: i16, msg: String| {
        alter_configs_response::AlterConfigsResourceResponse::default()
            .with_resource_type(res.resource_type)
            .with_resource_name(res.resource_name.clone())
            .with_error_code(code)
            .with_error_message(Some(s(msg)))
    };
    let key = |res: &alter_configs_request::AlterConfigsResource| (res.resource_type, res.resource_name.to_string());
    let mut refused = vec![];
    let mut seen = std::collections::HashMap::new();
    for res in &r.resources {
        *seen.entry(key(res)).or_insert(0) += 1;
    }
    let mut reported = std::collections::HashSet::new();
    let mut resources = vec![];
    for res in &r.resources {
        if ![TOPIC, BROKER, BROKER_LOGGER, CLIENT_METRICS, GROUP].contains(&res.resource_type) {
            refused.push(refuse(res, UNSUPPORTED_VERSION, format!("Unknown resource type {}.", res.resource_type)));
            continue;
        }
        if seen[&key(res)] > 1 {
            // One answer per duplicated resource, none of its copies applied.
            if reported.insert(key(res)) {
                refused.push(refuse(res, INVALID_REQUEST, "Duplicate resource.".into()));
            }
            continue;
        }
        let listed: Vec<String> = res.configs.iter().map(|c| c.name.to_string()).collect();
        let mut ops: Vec<AlterableConfig> = res
            .configs
            .iter()
            .map(|c| {
                let op = if c.value.is_some() { SET } else { DELETE };
                AlterableConfig::default()
                    .with_name(c.name.clone())
                    .with_config_operation(op)
                    .with_value(c.value.clone())
            })
            .collect();
        let name = res.resource_name.to_string();
        let overridden: Vec<String> = match res.resource_type {
            TOPIC => b
                .store
                .topic_configs(&name)
                .map(|cs| cs.into_iter().filter(|c| !c.2).map(|c| c.0).collect())
                .unwrap_or_default(),
            BROKER => BROKER_DYNAMIC.iter().map(|k| k.to_string()).collect(),
            GROUP => crate::share::group_config_names().map(str::to_string).collect(),
            _ => vec![],
        };
        for k in overridden.into_iter().filter(|k| !listed.contains(k)) {
            ops.push(AlterableConfig::default().with_name(s(k)).with_config_operation(DELETE));
        }
        resources.push(
            AlterConfigsResource::default()
                .with_resource_type(res.resource_type)
                .with_resource_name(res.resource_name.clone())
                .with_configs(ops),
        );
    }
    let inc = IncrementalAlterConfigsRequest::default().with_resources(resources).with_validate_only(r.validate_only);
    (inc, refused)
}

/// The incremental answers in AlterConfigs' response shape.
pub fn legacy_alter_configs_response(
    inc: Vec<AlterConfigsResourceResponse>,
    refused: Vec<alter_configs_response::AlterConfigsResourceResponse>,
) -> AlterConfigsResponse {
    let mut out: Vec<_> = inc
        .into_iter()
        .map(|x| {
            alter_configs_response::AlterConfigsResourceResponse::default()
                .with_resource_type(x.resource_type)
                .with_resource_name(x.resource_name)
                .with_error_code(x.error_code)
                .with_error_message(x.error_message)
        })
        .collect();
    out.extend(refused);
    AlterConfigsResponse::default().with_responses(out)
}

/// Broker configs that can change at runtime (cluster mode), Kafka's QuotaConfig. The log-dir
/// throttle is accepted so kafka-reassign-partitions.sh can clear it, but moves between data dirs
/// (data/dirs.rs) are not throttled.
const BROKER_DYNAMIC: &[&str] =
    &[crate::cluster::LEADER_RATE, crate::cluster::FOLLOWER_RATE, "replica.alter.log.dirs.io.max.bytes.per.second"];

/// IncrementalAlterConfigs on a BROKER resource ("" = every broker): the replication throttle
/// rates, replicated through the cluster metadata.
async fn alter_broker(
    b: &Broker,
    res: &incremental_alter_configs_request::AlterConfigsResource,
    validate_only: bool,
) -> (i16, Option<String>) {
    let name = res.resource_name.to_string();
    let Some(c) = &b.cluster else {
        return (INVALID_REQUEST, Some("broker configs are fixed at startup on a single node".into()));
    };
    let broker = match name.as_str() {
        "" => -1,
        n => match n.parse::<i32>() {
            Ok(id) if id >= 0 => id,
            _ => return (INVALID_REQUEST, Some(format!("bad broker id {n:?}"))),
        },
    };
    if let [op] = res.configs.as_slice()
        && op.name.as_str() == DRAIN
    {
        if broker < 0 {
            return (INVALID_REQUEST, Some(format!("{DRAIN} needs a broker id")));
        }
        let drain = match (op.config_operation, op.value.as_deref()) {
            (DELETE, None) => None,
            (SET, Some(v)) => match serde_json::from_str::<Drain>(v) {
                Ok(d) => Some(d),
                Err(e) => return (INVALID_CONFIG, Some(format!("invalid {DRAIN}: {e}"))),
            },
            _ => return (INVALID_CONFIG, Some(format!("invalid operation for {DRAIN}"))),
        };
        let result = c.set_drain(broker, drain, validate_only).await;
        return result.map_or_else(|(code, msg)| (code, Some(msg)), |_| (0, None));
    }
    if let [op] = res.configs.as_slice()
        && op.name.as_str() == MAINTENANCE
    {
        if broker < 0 {
            return (INVALID_REQUEST, Some(format!("{MAINTENANCE} needs a broker id")));
        }
        let on = match (op.config_operation, op.value.as_deref()) {
            (SET, Some("true")) => true,
            (SET, Some("false")) | (DELETE, None) => false,
            _ => return (INVALID_CONFIG, Some(format!("{MAINTENANCE} expects true or false"))),
        };
        let cmd = Cmd::Maintenance { node: broker, on };
        let result = if validate_only { c.meta().apply(&cmd) } else { c.propose(cmd).await };
        return match result {
            Ok(()) => (0, None),
            Err((code, msg)) => (code, Some(msg)),
        };
    }
    let mut configs = c.meta().broker_configs.get(&broker).cloned().unwrap_or_default();
    for op in &res.configs {
        let key = op.name.to_string();
        if !BROKER_DYNAMIC.contains(&key.as_str()) {
            return (INVALID_CONFIG, Some(format!("broker config {key} can't be changed at runtime")));
        }
        match (op.config_operation, op.value.as_deref()) {
            (DELETE, _) => {
                configs.remove(&key);
            }
            (SET, Some(v)) => match v.trim().parse::<i64>() {
                Ok(n) if n >= 0 => {
                    configs.insert(key, n.to_string());
                }
                _ => {
                    return (
                        INVALID_CONFIG,
                        Some(format!("{key} must be a number of bytes per second >= 0, got {v:?}")),
                    );
                }
            },
            (o, _) => return (INVALID_CONFIG, Some(format!("operation {o} is not valid for {key}"))),
        }
    }
    if validate_only {
        return (0, None);
    }
    match c.propose(crate::cluster::Cmd::SetBrokerConfigs { broker, configs: configs.clone() }).await {
        Ok(()) => {
            c.wait_for(|m| m.broker_configs.get(&broker).cloned().unwrap_or_default() == configs).await;
            (0, None)
        }
        Err((code, msg)) => (code, Some(msg)),
    }
}

/// One IncrementalAlterConfigs resource, all-or-nothing. Returns (error code, message).
async fn alter_topic(
    b: &Broker,
    res: &incremental_alter_configs_request::AlterConfigsResource,
    validate_only: bool,
) -> (i16, Option<String>) {
    let name = res.resource_name.to_string();
    if res.resource_type != TOPIC {
        return (
            INVALID_REQUEST,
            Some("only topic configs can be altered; broker configs are fixed at startup".into()),
        );
    }
    let Some(current) = b.store.topic_configs(&name) else {
        return (UNKNOWN_TOPIC_OR_PARTITION, Some(format!("unknown topic {name}")));
    };
    let mut changes: Vec<(String, Option<String>)> = vec![];
    for c in &res.configs {
        let key = c.name.to_string();
        let value = c.value.as_deref().map(str::to_string);
        let change = match (c.config_operation, value) {
            (DELETE, _) => None,
            (SET, Some(v)) => Some(v),
            (op @ (APPEND | SUBTRACT), Some(v)) if config_type(&key) == LIST => {
                let now = current.iter().find(|e| e.0 == key).map_or(String::new(), |e| e.1.clone());
                let mut items: Vec<&str> = now.split(',').map(str::trim).filter(|i| !i.is_empty()).collect();
                for item in v.split(',').map(str::trim) {
                    if op == APPEND && !items.contains(&item) {
                        items.push(item);
                    } else if op == SUBTRACT {
                        items.retain(|i| *i != item);
                    }
                }
                Some(items.join(","))
            }
            (op, _) => return (INVALID_CONFIG, Some(format!("operation {op} is not valid for {key}"))),
        };
        let valid = match &change {
            Some(v) => validate_config(&key, v),
            // Deleting a Kafka config VayuMQ never sets is a no-op, as deleting an unset one is in Kafka.
            None if data::KAFKA_TOPIC_CONFIGS.contains(&key.as_str()) || crate::ext::is_config(&key) => Ok(()),
            None => data::unsupported_config(&key),
        };
        if let Err(e) = valid {
            return (INVALID_CONFIG, Some(e));
        }
        changes.push((key, change));
    }
    let flush = changes.iter().find(|c| c.0 == "flush.messages").and_then(|c| c.1.as_deref());
    if let Some(msg) = crate::server::flush_refused(b, &name, flush) {
        return (POLICY_VIOLATION, Some(msg));
    }
    // Cross-config rules (LogConfig.validateValues) too, so validate_only says what a real change would.
    if let Err(e) = b.store.check_topic_configs(&name, &changes) {
        return (INVALID_CONFIG, Some(e));
    }
    if crate::ext::get().is_some()
        && let (Some(old), Ok(new)) = (b.store.topic_overrides(&name), b.store.merged_topic_configs(&name, &changes))
        && let Err(e) = crate::ext::check_topic_change(&name, Some(&old), &new)
    {
        return (INVALID_CONFIG, Some(e));
    }
    let set = changes.iter().filter_map(|(k, v)| Some((k.as_str(), v.as_deref()?)));
    if let Some(e) = b.store.remote_refused(set) {
        return (INVALID_CONFIG, Some(e));
    }
    if let Some(c) = &b.cluster {
        // A cluster changes the replicated metadata; every node applies it to its partitions.
        let configs = match b.store.merged_topic_configs(&name, &changes) {
            Ok(m) => m,
            Err(e) => return (INVALID_CONFIG, Some(e)),
        };
        if let Err((code, msg)) = crate::cluster::meta::check_schedule_configs(&name, &configs) {
            return (code, Some(msg));
        }
        if let Err((code, msg)) = c.meta().check_topic_configs(configs.keys()) {
            return (code, Some(msg));
        }
        if validate_only {
            return (0, None);
        }
        return match c.propose(crate::cluster::Cmd::SetConfigs { name: name.clone(), configs: configs.clone() }).await {
            Ok(()) => {
                c.wait_for(|m| m.topics.get(&name).is_some_and(|t| t.configs == configs)).await;
                (0, None)
            }
            Err((code, msg)) => (code, Some(msg)),
        };
    }
    if !validate_only && let Err(e) = b.store.set_topic_configs(&name, &changes) {
        tracing::warn!("alter configs of {name}: {e:#}");
        return (UNKNOWN_SERVER_ERROR, Some(format!("{e:#}")));
    }
    // Accepted but not acted on: say so instead of pretending.
    let note = changes.iter().find_map(|(k, v)| v.as_deref().and_then(|v| config_note(k, v)));
    (0, note.map(String::from))
}

/// Deletes a topic's data and every group's committed offsets for it (Kafka's
/// GroupCoordinator.onPartitionsDeleted), so a new topic with the same name starts clean
/// instead of handing consumers offsets from the old one.
pub async fn delete_topic(b: &Broker, name: &str) -> anyhow::Result<()> {
    if let Some(c) = &b.cluster {
        // Each coordinator drops the topic's committed offsets once its metadata shows the
        // delete (the group loop in cluster.rs, `Coordinator::drop_deleted_topics`).
        c.propose(crate::cluster::Cmd::DeleteTopic { name: name.to_string() })
            .await
            .map_err(|(code, msg)| anyhow::anyhow!("delete {name}: error {code}: {msg}"))?;
        c.wait_for(|m| !m.topics.contains_key(name)).await;
        return Ok(());
    }
    b.store.delete_topic(name)?;
    b.groups.delete_topic_offsets(name).await?;
    Ok(())
}

/// `q`: the topics' partitions count against controller_mutation_rate (ReplicationControlManager
/// .deleteTopic).
pub async fn delete_topics(b: &Broker, r: DeleteTopicsRequest, q: &mut quota::Mutations) -> DeleteTopicsResponse {
    // v6+ names topics by name or id; older versions by name only.
    let wanted: Vec<(Option<String>, Uuid)> = if r.topics.is_empty() {
        r.topic_names.iter().map(|n| (Some(n.to_string()), Uuid::nil())).collect()
    } else {
        r.topics.iter().map(|t| (t.name.as_ref().map(|n| n.to_string()), t.topic_id)).collect()
    };
    let mut responses = vec![];
    for (name, id) in wanted {
        responses.push({
            let topic = match &name {
                Some(n) => b.topic_info(n),
                None => b.topic_infos().into_iter().find(|t| t.id == id),
            };
            let out =
                DeletableTopicResult::default().with_name(name.clone().map(|n| TopicName(s(n)))).with_topic_id(id);
            match topic {
                None => out.with_error_code(if name.is_some() { UNKNOWN_TOPIC_OR_PARTITION } else { UNKNOWN_TOPIC_ID }),
                Some(t) => {
                    let out = out.with_name(Some(TopicName(s(t.name.clone())))).with_topic_id(t.id);
                    if b.cluster.is_some() && crate::schedule::internal_topic(&t.name) {
                        out.with_error_code(POLICY_VIOLATION)
                            .with_error_message(Some(s(format!("Cannot delete scheduler topic {}", t.name))))
                    } else if crate::server::old_cdc_topic(&t.name) {
                        out.with_error_code(POLICY_VIOLATION)
                            .with_error_message(Some(s(format!("Cannot delete {}: vayu-connect imports it", t.name))))
                    } else if let Err((code, msg)) = q.record(t.partitions) {
                        out.with_error_code(code).with_error_message(Some(s(msg)))
                    } else {
                        match delete_topic(b, &t.name).await {
                            Ok(()) => out,
                            Err(e) => {
                                tracing::warn!("delete {}: {e:#}", t.name);
                                out.with_error_code(UNKNOWN_SERVER_ERROR).with_error_message(Some(s(format!("{e:#}"))))
                            }
                        }
                    }
                }
            }
        });
    }
    DeleteTopicsResponse::default().with_responses(responses)
}

/// DeleteRecords (ReplicaManager.deleteRecords): every partition at once, each waiting up to
/// `timeout_ms` for its replicas.
pub async fn delete_records(b: &Broker, r: DeleteRecordsRequest, _v: i16) -> DeleteRecordsResponse {
    let timeout = std::time::Duration::from_millis(r.timeout_ms.max(0) as u64);
    let calls = r.topics.iter().map(|t| {
        futures_util::future::join_all(t.partitions.iter().map(|p| async move {
            if b.cluster.is_some() && crate::schedule::internal_topic(&t.name) || crate::server::old_cdc_topic(&t.name)
            {
                return (-1, POLICY_VIOLATION);
            }
            if let Some(done) = b.store.delete_s3_records(b, &t.name, p.partition_index, p.offset).await {
                return done;
            }
            if let Err(code) = b.store.delete_remote_records(b, &t.name, p.partition_index, p.offset).await {
                return (-1, code);
            }
            b.store.delete_records(&t.name, p.partition_index, p.offset, timeout).await
        }))
    });
    let done = futures_util::future::join_all(calls).await;
    let topics = r.topics.iter().zip(done).map(|(t, done)| {
        let parts = t.partitions.iter().zip(done).map(|(p, (low, code))| {
            DeleteRecordsPartitionResult::default()
                .with_partition_index(p.partition_index)
                .with_low_watermark(low)
                .with_error_code(code)
        });
        DeleteRecordsTopicResult::default().with_name(t.name.clone()).with_partitions(parts.collect())
    });
    DeleteRecordsResponse::default().with_topics(topics.collect())
}

/// `q`: the added partitions count against controller_mutation_rate (ReplicationControlManager
/// .createPartitions, after validation and before validate_only).
pub async fn create_partitions(
    b: &Broker,
    r: CreatePartitionsRequest,
    q: &mut quota::Mutations,
) -> CreatePartitionsResponse {
    let results = r
        .topics
        .into_iter()
        .map(|t| {
            let name = t.name.to_string();
            let checked = check_partitions(b, &name, &t).and_then(|(a, add)| q.record(add).map(|()| a));
            let (code, msg, assignment) = match checked {
                Err((code, msg)) => (code, Some(msg), vec![]),
                Ok(_) if r.validate_only => (0, None, vec![]),
                Ok(assignment) if b.cluster.is_some() => (-2, None, assignment), // proposed below
                Ok(_) => match b.store.add_partitions(&name, t.count) {
                    Ok(()) => (0, None, vec![]),
                    Err(e) => (UNKNOWN_SERVER_ERROR, Some(format!("{e:#}")), vec![]),
                },
            };
            (
                CreatePartitionsTopicResult::default()
                    .with_name(t.name)
                    .with_error_code(code)
                    .with_error_message(msg.map(s)),
                t.count,
                assignment,
            )
        })
        .collect::<Vec<_>>();
    let mut out = vec![];
    for (mut res, total, assignment) in results {
        if let (-2, Some(c)) = (res.error_code, &b.cluster) {
            let name = res.name.to_string();
            res.error_code =
                match c.propose(crate::cluster::Cmd::AddPartitions { name: name.clone(), total, assignment }).await {
                    Ok(()) => {
                        c.wait_for(|m| m.topics.get(&name).is_some_and(|t| t.parts.len() as i32 >= total)).await;
                        0
                    }
                    Err((code, msg)) => {
                        res.error_message = Some(s(msg));
                        code
                    }
                };
        }
        out.push(res);
    }
    CreatePartitionsResponse::default().with_results(out)
}

/// One topic of a CreatePartitions request, checked in ReplicationControlManager.createPartitions'
/// order. Ok: the new partitions' replicas as the client gave them (empty: placed by the controller),
/// and how many are added.
fn check_partitions(
    b: &Broker,
    name: &str,
    t: &create_partitions_request::CreatePartitionsTopic,
) -> Result<(Vec<Vec<i32>>, i32), (i16, String)> {
    let Some(info) = b.topic_info(name) else {
        return Err((UNKNOWN_TOPIC_OR_PARTITION, format!("unknown topic {name}")));
    };
    let (have, add) = (info.partitions, t.count - info.partitions);
    if add <= 0 {
        return Err((INVALID_PARTITIONS, crate::cluster::meta::not_an_increase(name, have, t.count)));
    }
    // Groups and transactional ids are assigned to partitions by count: a new count would move
    // them away from their state (Kafka allows it and warns against it).
    if b.cluster.is_some() && (name == crate::cluster::OFFSETS_TOPIC || name == crate::txn::TXN_TOPIC) {
        return Err((POLICY_VIOLATION, format!("the partition count of {name} is fixed")));
    }
    let assignment: Vec<Vec<i32>> =
        t.assignments.iter().flatten().map(|a| a.broker_ids.iter().map(|id| id.0).collect()).collect();
    if t.assignments.is_some() && assignment.len() as i32 != add {
        let msg = format!(
            "Attempted to add {add} additional partition(s), but only {} assignment(s) were specified.",
            assignment.len()
        );
        return Err((INVALID_REPLICA_ASSIGNMENT, msg));
    }
    if add > crate::data::MAX_PARTITIONS_PER_REQUEST {
        return Err((POLICY_VIOLATION, "Too many partitions in request.".to_string()));
    }
    if !assignment.is_empty() {
        // The controller checks again when it applies them; this answers validate_only too.
        match &b.cluster {
            Some(c) => {
                let m = c.meta();
                let rf = m.topics.get(name).map_or(1, |t| t.parts[0].original().len());
                m.assign(have, &assignment, Some(rf))?
            }
            None => crate::cluster::Meta::single(b.node_id).assign(have, &assignment, Some(1))?,
        };
    }
    Ok((assignment, add))
}

/// `listener`: the connection's (its brokers' endpoints are those it gets).
pub async fn describe_cluster(b: &Broker, r: DescribeClusterRequest, listener: usize) -> DescribeClusterResponse {
    // Single node: it is both the only broker and the controller, whichever endpoint type is asked
    // for. A cluster: its live brokers, and the Raft leader as controller.
    let racks = b.racks();
    let brokers = b
        .brokers(listener)
        .into_iter()
        .map(|(id, host, port)| {
            DescribeClusterBroker::default()
                .with_broker_id(BrokerId(id))
                .with_host(s(host))
                .with_port(port)
                .with_rack(racks.get(&id).cloned().map(s))
        })
        .collect();
    DescribeClusterResponse::default()
        .with_endpoint_type(r.endpoint_type)
        .with_cluster_id(StrBytes::from_static_str("vayumq"))
        .with_controller_id(BrokerId(b.controller_id()))
        .with_brokers(brokers)
}

#[cfg(test)]
mod tests {
    //! Admin API edges from Kafka's ConfigAdminManager / ConfigurationControlManagerTest
    //! (testIncrementalAlterConfigs, testIncrementalAlterConfigsWithoutExistence, APPEND/SUBTRACT on
    //! non-list configs), ReplicationControlManagerTest.testCreatePartitions* and
    //! testDeleteTopics / UNKNOWN_TOPIC_ID.
    use std::sync::Arc;

    use kafka_protocol::messages::create_partitions_request::{CreatePartitionsAssignment, CreatePartitionsTopic};
    use kafka_protocol::messages::delete_topics_request::DeleteTopicState;
    use kafka_protocol::messages::describe_configs_request::DescribeConfigsResource;
    use kafka_protocol::messages::incremental_alter_configs_request::{AlterConfigsResource, AlterableConfig};

    use super::*;

    fn broker(name: &str) -> (Arc<Broker>, std::path::PathBuf) {
        let dir = std::env::temp_dir().join(format!("vayumq-admin-{name}-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        let b = Arc::new(Broker {
            store: data::Store::open(&dir).unwrap(),
            groups: crate::group::Coordinator::open(&dir).unwrap(),
            txn: crate::txn::Coordinator::open(&dir).unwrap(),
            node_id: 0,
            host: "h".into(),
            port: 9092,
            listeners: vec![],
            default_partitions: 1,
            cluster: None,
        });
        b.store.create_topic("t", 2).unwrap();
        (b, dir)
    }

    fn alter(name: &str, ops: &[(&str, i8, Option<&str>)], validate_only: bool) -> IncrementalAlterConfigsRequest {
        let configs = ops
            .iter()
            .map(|(k, op, v)| {
                AlterableConfig::default().with_name(s(*k)).with_config_operation(*op).with_value(v.map(s))
            })
            .collect();
        IncrementalAlterConfigsRequest::default().with_validate_only(validate_only).with_resources(vec![
            AlterConfigsResource::default().with_resource_type(TOPIC).with_resource_name(s(name)).with_configs(configs),
        ])
    }

    async fn alter_code(b: &Broker, r: IncrementalAlterConfigsRequest) -> i16 {
        incremental_alter_configs(b, r, 1).await.responses[0].error_code
    }

    fn config(b: &Broker, k: &str) -> String {
        b.store.topic_configs("t").unwrap().into_iter().find(|c| c.0 == k).unwrap().1
    }

    fn legacy(resources: &[(i8, &str, &[(&str, Option<&str>)])], validate_only: bool) -> AlterConfigsRequest {
        use alter_configs_request::{AlterConfigsResource, AlterableConfig};
        AlterConfigsRequest::default().with_validate_only(validate_only).with_resources(
            resources
                .iter()
                .map(|(t, n, cs)| {
                    AlterConfigsResource::default().with_resource_type(*t).with_resource_name(s(*n)).with_configs(
                        cs.iter()
                            .map(|(k, v)| AlterableConfig::default().with_name(s(*k)).with_value(v.map(s)))
                            .collect(),
                    )
                })
                .collect(),
        )
    }

    async fn legacy_codes(b: &Broker, r: AlterConfigsRequest) -> Vec<(String, i16)> {
        let (inc, refused) = legacy_alter_configs(b, r);
        let resp = legacy_alter_configs_response(incremental_alter_configs(b, inc, 1).await.responses, refused);
        resp.responses.iter().map(|x| (x.resource_name.to_string(), x.error_code)).collect()
    }

    /// AlterConfigs replaces the whole set of overrides (ConfigurationControlManagerTest
    /// testLegacyAlterConfigs): unlisted overrides go back to their defaults.
    #[tokio::test]
    async fn legacy_alter_configs_replaces_the_override_set() {
        let (b, dir) = broker("legacy");
        let default_retention = config(&b, "retention.ms");
        let set = alter("t", &[("retention.ms", SET, Some("60000")), ("cleanup.policy", SET, Some("compact"))], false);
        assert_eq!(alter_code(&b, set).await, 0);

        // validate_only checks but changes nothing
        let r = legacy(&[(TOPIC, "t", &[("segment.bytes", Some("1048576"))])], true);
        assert_eq!(legacy_codes(&b, r).await, vec![("t".into(), 0)]);
        assert_eq!(config(&b, "retention.ms"), "60000");

        // the listed key is set, the two unlisted overrides are reset
        let r = legacy(&[(TOPIC, "t", &[("segment.bytes", Some("1048576"))])], false);
        assert_eq!(legacy_codes(&b, r).await, vec![("t".into(), 0)]);
        assert_eq!(config(&b, "segment.bytes"), "1048576");
        assert_eq!(config(&b, "retention.ms"), default_retention);
        assert_eq!(config(&b, "cleanup.policy"), "delete");
        let overrides = |b: &Broker| b.store.topic_configs("t").unwrap().into_iter().filter(|c| !c.2).count();
        assert_eq!(overrides(&b), 1);

        // a null value removes the override; an empty list removes them all
        let r = legacy(&[(TOPIC, "t", &[("segment.bytes", None)])], false);
        assert_eq!(legacy_codes(&b, r).await, vec![("t".into(), 0)]);
        assert_eq!(overrides(&b), 0);

        // an invalid value fails the resource and changes nothing
        let set = alter("t", &[("retention.ms", SET, Some("60000"))], false);
        assert_eq!(alter_code(&b, set).await, 0);
        let r = legacy(&[(TOPIC, "t", &[("segment.bytes", Some("nope"))])], false);
        assert_eq!(legacy_codes(&b, r).await, vec![("t".into(), INVALID_CONFIG)]);
        assert_eq!(config(&b, "retention.ms"), "60000");

        // unknown topic, unknown resource type, and a resource listed twice (refused once, not applied)
        let r = legacy(
            &[(TOPIC, "nope", &[]), (99, "x", &[]), (TOPIC, "t", &[("retention.ms", Some("1000"))]), (TOPIC, "t", &[])],
            false,
        );
        let mut codes = legacy_codes(&b, r).await;
        codes.sort();
        assert_eq!(
            codes,
            vec![
                ("nope".into(), UNKNOWN_TOPIC_OR_PARTITION),
                ("t".into(), INVALID_REQUEST),
                ("x".into(), UNSUPPORTED_VERSION)
            ]
        );
        assert_eq!(config(&b, "retention.ms"), "60000");
        let _ = std::fs::remove_dir_all(dir);
    }

    /// AlterReplicaLogDirs with one data dir: the broker's own dir is a no-op success, another path
    /// is LOG_DIR_NOT_FOUND (LogManager.isLogDirOnline), a partition without a log here
    /// REPLICA_NOT_AVAILABLE (ReplicaManager.alterReplicaLogDirs maps NotLeaderOrFollower to it).
    #[tokio::test]
    async fn alter_replica_log_dirs_with_one_dir() {
        use kafka_protocol::messages::alter_replica_log_dirs_request::{AlterReplicaLogDir, AlterReplicaLogDirTopic};
        let (b, dir) = broker("logdirs");
        let az = crate::auth::Authz {
            sec: Arc::new(crate::auth::Security::disabled()),
            principal: "User:ANONYMOUS".into(),
            host: "h".into(),
        };
        let req = |path: &std::path::Path, parts: Vec<i32>| {
            AlterReplicaLogDirsRequest::default().with_dirs(vec![
                AlterReplicaLogDir::default().with_path(s(path.to_string_lossy())).with_topics(vec![
                    AlterReplicaLogDirTopic::default().with_name(TopicName(s("t"))).with_partitions(parts),
                ]),
            ])
        };
        let codes = |r| {
            crate::cluster::apis::alter_replica_log_dirs(&b, &az, r).results[0]
                .partitions
                .iter()
                .map(|p| (p.partition_index, p.error_code))
                .collect::<Vec<_>>()
        };
        let have: Vec<i32> = (0..2).filter(|p| dir.join(format!("t-{p}")).is_dir()).collect();
        assert!(!have.is_empty(), "the topic has partition dirs");
        assert_eq!(codes(req(&dir, have.clone())), have.iter().map(|&p| (p, 0)).collect::<Vec<_>>());
        assert_eq!(codes(req(&dir, vec![7])), vec![(7, 9)]);
        assert_eq!(codes(req(std::path::Path::new("/nonexistent"), vec![0])), vec![(0, 57)]);
        let _ = std::fs::remove_dir_all(dir);
    }

    #[tokio::test]
    async fn incremental_alter_configs_edges() {
        let (b, dir) = broker("alter");
        assert_eq!(alter_code(&b, alter("t", &[("retention.ms", APPEND, Some("5"))], false)).await, INVALID_CONFIG);
        assert_eq!(alter_code(&b, alter("t", &[("retention.ms", SET, None)], false)).await, INVALID_CONFIG);
        assert_eq!(alter_code(&b, alter("t", &[("retention.ms", 9, Some("5"))], false)).await, INVALID_CONFIG);
        assert_eq!(alter_code(&b, alter("t", &[("no.such", DELETE, None)], false)).await, INVALID_CONFIG);
        assert_eq!(alter_code(&b, alter("t", &[("segment.bytes", SET, Some("1"))], false)).await, INVALID_CONFIG);
        assert_eq!(
            alter_code(&b, alter("nope", &[("retention.ms", SET, Some("5"))], false)).await,
            UNKNOWN_TOPIC_OR_PARTITION
        );
        // All or nothing: one bad change leaves the good one unapplied.
        assert_eq!(
            alter_code(&b, alter("t", &[("retention.ms", SET, Some("5")), ("segment.ms", SET, Some("0"))], false))
                .await,
            INVALID_CONFIG
        );
        assert_eq!(config(&b, "retention.ms"), "604800000");
        // validate_only checks but changes nothing.
        assert_eq!(alter_code(&b, alter("t", &[("retention.ms", SET, Some("5"))], true)).await, 0);
        assert_eq!(config(&b, "retention.ms"), "604800000");
        // List ops: APPEND keeps order and skips duplicates, SUBTRACT of a missing item is fine.
        assert_eq!(alter_code(&b, alter("t", &[("cleanup.policy", APPEND, Some("compact,delete"))], false)).await, 0);
        assert_eq!(config(&b, "cleanup.policy"), "delete,compact");
        assert_eq!(alter_code(&b, alter("t", &[("cleanup.policy", SUBTRACT, Some("delete,nothing"))], false)).await, 0);
        assert_eq!(config(&b, "cleanup.policy"), "compact");
        assert_eq!(alter_code(&b, alter("t", &[("cleanup.policy", DELETE, None)], false)).await, 0);
        assert_eq!(config(&b, "cleanup.policy"), "delete");
        // Conflicting configs together (LogConfig.validateValues) fail the resource.
        let lags = [("min.compaction.lag.ms", SET, Some("10")), ("max.compaction.lag.ms", SET, Some("5"))];
        assert_eq!(alter_code(&b, alter("t", &lags, false)).await, INVALID_CONFIG);
        assert_eq!(alter_code(&b, alter("t", &lags, true)).await, INVALID_CONFIG, "validate_only too");
        // Broker configs are read-only here.
        let mut r = alter("0", &[("log.retention.ms", SET, Some("5"))], false);
        r.resources[0].resource_type = BROKER;
        assert_eq!(alter_code(&b, r).await, INVALID_REQUEST);
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[tokio::test]
    async fn describe_configs_edges() {
        let (b, dir) = broker("describe");
        let res = |t: i8, n: &str, keys: Option<Vec<&str>>| {
            DescribeConfigsResource::default()
                .with_resource_type(t)
                .with_resource_name(s(n))
                .with_configuration_keys(keys.map(|k| k.into_iter().map(s).collect()))
        };
        let r = DescribeConfigsRequest::default().with_resources(vec![
            res(TOPIC, "t", Some(vec!["retention.ms", "no.such"])),
            res(TOPIC, "nope", None),
            res(BROKER, "7", None),
            res(BROKER, "", Some(vec![])),
            res(32, "g", None),
        ]);
        let out = describe_configs(&b, r, 4).await.results;
        assert_eq!((out[0].error_code, out[0].configs.len()), (0, 1));
        assert_eq!(out[1].error_code, UNKNOWN_TOPIC_OR_PARTITION);
        assert_eq!(out[2].error_code, INVALID_REQUEST); // another broker id
        assert!(out[3].configs.iter().all(|c| c.read_only) && !out[3].configs.is_empty());
        let broker_cfg =
            |n: &str| out[3].configs.iter().find(|c| c.name.as_str() == n).map(|c| c.value.clone().unwrap());
        assert!(broker_cfg("producer.id.expiration.ms").is_some());
        assert!(broker_cfg("producer.id.expiration.check.interval.ms").is_some());
        assert!(broker_cfg("transaction.version").is_some());
        // GROUP (32): the share-group configs, defaults until set (share.rs).
        assert_eq!((out[4].error_code, out[4].configs.len()), (0, 9));
        assert!(out.iter().flat_map(|r| &r.configs).all(|c| c.synonyms.is_empty()), "only when asked");
        // ConfigHelper synonyms (kafka-configs.sh --describe): the override, then the broker default.
        assert_eq!(alter_code(&b, alter("t", &[("retention.ms", SET, Some("5000"))], false)).await, 0);
        let keys = Some(vec!["retention.ms", "cleanup.policy", "leader.replication.throttled.replicas"]);
        let broker_keys = Some(vec!["num.partitions", "log.roll.hours", "log.retention.hours", "log.retention.ms"]);
        let r = DescribeConfigsRequest::default()
            .with_include_synonyms(true)
            .with_resources(vec![res(TOPIC, "t", keys), res(BROKER, "", broker_keys)]);
        let out = describe_configs(&b, r, 4).await.results;
        let syn = |i: usize, k: &str| -> Vec<(String, String, i8)> {
            let c = out[i].configs.iter().find(|c| c.name.as_str() == k).unwrap();
            c.synonyms.iter().map(|y| (y.name.to_string(), y.value.as_deref().unwrap().to_string(), y.source)).collect()
        };
        let o = |n: &str, v: &str, src| (n.to_string(), v.to_string(), src);
        assert_eq!(
            syn(0, "retention.ms"),
            [o("retention.ms", "5000", TOPIC_CONFIG), o("log.retention.hours", "168", DEFAULT_CONFIG)]
        );
        assert_eq!(syn(0, "cleanup.policy"), [o("log.cleanup.policy", "delete", DEFAULT_CONFIG)]);
        assert_eq!(syn(0, "leader.replication.throttled.replicas"), []);
        assert_eq!(
            syn(1, "num.partitions"),
            [o("num.partitions", &b.default_partitions.to_string(), STATIC_BROKER_CONFIG)]
        );
        // Kafka's retention and roll defaults are in hours; log.retention.ms has no value to show.
        let names: Vec<_> = out[1].configs.iter().map(|c| (c.name.as_str(), c.value.as_deref().unwrap())).collect();
        let parts = b.default_partitions.to_string();
        assert_eq!(
            names,
            [("num.partitions", parts.as_str()), ("log.retention.hours", "168"), ("log.roll.hours", "168")]
        );
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[tokio::test]
    async fn create_partitions_and_delete_topics_edges() {
        let (b, dir) = broker("parts");
        let cp = |n: &str, count: i32, to: Option<i32>| {
            let a = to.map(|id| vec![CreatePartitionsAssignment::default().with_broker_ids(vec![BrokerId(id)])]);
            CreatePartitionsTopic::default().with_name(TopicName(s(n))).with_count(count).with_assignments(a)
        };
        let req = |ts: Vec<CreatePartitionsTopic>, v: bool| {
            CreatePartitionsRequest::default().with_validate_only(v).with_topics(ts)
        };
        let codes = |r: CreatePartitionsResponse| r.results.iter().map(|x| x.error_code).collect::<Vec<_>>();
        let r = create_partitions(
            &b,
            req(
                vec![
                    cp("t", 2, None),
                    cp("t", 1, None),
                    cp("nope", 3, None),
                    cp("t", 3, Some(5)),
                    cp("t", 2 + data::MAX_PARTITIONS_PER_REQUEST + 1, None),
                ],
                false,
            ),
            &mut quota::Mutations::unbounded(),
        )
        .await;
        assert_eq!(
            codes(r),
            [
                INVALID_PARTITIONS,
                INVALID_PARTITIONS,
                UNKNOWN_TOPIC_OR_PARTITION,
                INVALID_REPLICA_ASSIGNMENT,
                POLICY_VIOLATION
            ]
        );
        assert_eq!(
            codes(
                create_partitions(&b, req(vec![cp("t", 3, Some(0))], true), &mut quota::Mutations::unbounded()).await
            ),
            [0]
        );
        // ReplicationControlManager.createPartitions' messages: one assignment per new partition.
        let r = create_partitions(
            &b,
            req(vec![cp("t", 5, Some(0)), cp("t", 2, None), cp("t", 1, None)], true),
            &mut quota::Mutations::unbounded(),
        )
        .await;
        let got: Vec<_> = r.results.iter().map(|x| (x.error_code, x.error_message.as_deref().unwrap_or(""))).collect();
        assert_eq!(
            got,
            [
                (
                    INVALID_REPLICA_ASSIGNMENT,
                    "Attempted to add 3 additional partition(s), but only 1 assignment(s) were specified."
                ),
                (INVALID_PARTITIONS, "Topic already has 2 partition(s)."),
                (INVALID_PARTITIONS, "The topic t currently has 2 partition(s); 1 would not be an increase."),
            ]
        );
        assert_eq!(b.store.topic("t").unwrap().partitions, 2);
        assert_eq!(
            codes(
                create_partitions(
                    &b,
                    req(vec![cp("t", 2 + data::MAX_PARTITIONS_PER_REQUEST, None)], false),
                    &mut quota::Mutations::unbounded()
                )
                .await
            ),
            [0]
        );

        let r = DeleteTopicsRequest::default().with_topics(vec![
            DeleteTopicState::default().with_topic_id(Uuid::new_v4()),
            DeleteTopicState::default().with_name(Some(TopicName(s("nope")))),
        ]);
        let out = delete_topics(&b, r, &mut quota::Mutations::unbounded()).await.responses;
        assert_eq!((out[0].error_code, out[1].error_code), (UNKNOWN_TOPIC_ID, UNKNOWN_TOPIC_OR_PARTITION));
        let id = b.store.topic("t").unwrap().id;
        let out = delete_topics(
            &b,
            DeleteTopicsRequest::default().with_topics(vec![DeleteTopicState::default().with_topic_id(id)]),
            &mut quota::Mutations::unbounded(),
        )
        .await
        .responses;
        assert_eq!((out[0].error_code, out[0].name.as_ref().map(|n| n.to_string())), (0, Some("t".into())));
        let again = delete_topics(
            &b,
            DeleteTopicsRequest::default().with_topic_names(vec![TopicName(s("t"))]),
            &mut quota::Mutations::unbounded(),
        )
        .await
        .responses;
        assert_eq!(again[0].error_code, UNKNOWN_TOPIC_OR_PARTITION);
        let _ = std::fs::remove_dir_all(&dir);
    }
}
