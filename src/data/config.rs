// SPDX-License-Identifier: AGPL-3.0-only
// Copyright (c) 2026 The VayuMQ Authors

//! Topic configs and names: which configs VayuMQ accepts, their Kafka defaults and validation
//! (Kafka's `LogConfig` / `TopicConfig`), the effective per-partition `LogConfig`, and topic-name
//! rules (`org.apache.kafka.common.internals.Topic`).
//!
//! Invariant: a `LogConfig` is only ever built from overrides that passed `validate_config` and
//! `validate_configs`, so its numbers are in range.

use super::*;

/// Topic configs VayuMQ honours, with Kafka's defaults (LogConfig.java). Anything else is rejected.
pub const TOPIC_CONFIGS: &[(&str, &str)] = &[
    ("cleanup.policy", "delete"),
    // producer keeps the producer's codec; any other codec recompresses batches not already in it.
    ("compression.type", "producer"),
    ("compression.gzip.level", "-1"),
    ("compression.zstd.level", "3"),
    ("delete.retention.ms", "86400000"),
    // VayuMQ fsyncs before every ack (1). Above 1 a topic acks without waiting for fsync, which
    // then runs after this many records or flush.ms, whichever comes first (Kafka's semantics).
    ("flush.messages", "1"),
    ("flush.ms", "100"),
    // Replication throttle (cluster): which replicas the broker throttle rates apply to.
    ("follower.replication.throttled.replicas", ""),
    ("leader.replication.throttled.replicas", ""),
    // Tiered storage (remote.rs): how much stays on local disk once a segment is in the remote
    // store; -2 means the same as retention.ms / retention.bytes (Kafka's defaults).
    ("local.retention.bytes", "-2"),
    ("local.retention.ms", "-2"),
    ("max.compaction.lag.ms", "9223372036854775807"),
    ("max.message.bytes", "1048588"),
    ("message.timestamp.after.max.ms", "3600000"),
    ("message.timestamp.before.max.ms", "9223372036854775807"),
    ("message.timestamp.type", "CreateTime"),
    ("min.cleanable.dirty.ratio", "0.5"),
    ("min.compaction.lag.ms", "0"),
    // acks=all needs this many in-sync replicas; unset, `default_min_isr` (2 once replicated).
    ("min.insync.replicas", "1"),
    // Copy closed segments to the remote store (`--remote-storage-bucket`), KIP-405.
    ("remote.storage.enable", "false"),
    ("retention.bytes", "-1"),
    ("retention.ms", "604800000"),
    ("segment.bytes", "1073741824"),
    ("segment.ms", "604800000"),
    // Where records live: "local" (broker disks, replicated) or "s3" (the object store, s3.rs).
    // Set when the topic is created, never changed.
    ("vayu.storage", "local"),
];

/// Kafka's TopicConfig.CLEANUP_POLICY_DOC (DescribeConfigs documentation).
pub const CLEANUP_POLICY_DOC: &str = "The retention policy for old log segments: \"delete\" (the default) discards \
    segments past their retention time or size, \"compact\" keeps the latest value for each key (log compaction), \
    \"compact,delete\" does both. An empty list keeps segments forever.";

/// min.insync.replicas of a topic that does not set it: 2 once it has 2 or more replicas, so
/// acks=all survives one lost replica, never two; else Kafka's 1. A cluster default, like Kafka's
/// broker-level min.insync.replicas, not a topic override: AlterConfigs that replaces a topic's
/// overrides (Terraform, kafka-configs.sh) keeps it, and DescribeConfigs shows no override the
/// user did not set.
pub fn default_min_isr(replicas: usize) -> usize {
    if replicas >= 2 { 2 } else { 1 }
}

/// Validates one topic config like Kafka's LogConfig. `Err` is the reason, for INVALID_CONFIG.
pub fn validate_config(name: &str, value: &str) -> Result<(), String> {
    // ConfigDef's messages: "Invalid value <v> for configuration <name>: <reason>".
    let invalid = |reason: &str| Err(format!("Invalid value {value} for configuration {name}: {reason}"));
    match name {
        "cleanup.policy" => {
            return match value.split(',').map(str::trim).all(|p| matches!(p, "delete" | "compact" | "")) {
                true => Ok(()),
                false => invalid("String must be one of: compact, delete"),
            };
        }
        "min.cleanable.dirty.ratio" => {
            return match value.trim().parse::<f64>() {
                Ok(v) if v.is_nan() => invalid("Not a number of type DOUBLE"),
                Ok(v) if v < 0.0 => invalid("Value must be at least 0"),
                Ok(v) if v > 1.0 => invalid("Value must be no more than 1"),
                Ok(_) => Ok(()),
                Err(_) => invalid("Not a number of type DOUBLE"),
            };
        }
        // BrokerCompressionType.names(); GZIP.levelValidator.
        "compression.type" => {
            return match value.trim() {
                "uncompressed" | "zstd" | "lz4" | "snappy" | "gzip" | "producer" => Ok(()),
                _ => invalid("String must be one of: uncompressed, zstd, lz4, snappy, gzip, producer"),
            };
        }
        "compression.gzip.level" => {
            return match value.trim().parse::<i32>() {
                Ok(v) if v == -1 || (1..=9).contains(&v) => Ok(()),
                Ok(_) => invalid("Value must be between 1 and 9 or equal to -1"),
                Err(_) => invalid("Not a number of type INT"),
            };
        }
        // Kafka: BOOLEAN, case-insensitive.
        "remote.storage.enable" => {
            return match value.trim().to_ascii_lowercase().as_str() {
                "true" | "false" => Ok(()),
                _ => invalid("Expected value to be either true or false"),
            };
        }
        "vayu.storage" => {
            return match value.trim() {
                "local" | "s3" => Ok(()),
                _ => invalid("String must be one of: local, s3"),
            };
        }
        "message.timestamp.type" => {
            return match value.trim() {
                "CreateTime" | "LogAppendTime" => Ok(()),
                _ => invalid("String must be one of: CreateTime, LogAppendTime"),
            };
        }
        // ThrottledReplicaListValidator: "*", or "partition:broker" entries.
        "leader.replication.throttled.replicas" | "follower.replication.throttled.replicas" => {
            let entry_ok = |e: &str| {
                e.split_once(':')
                    .is_some_and(|(p, b)| p.trim().parse::<u32>().is_ok() && b.trim().parse::<u32>().is_ok())
            };
            let v = value.trim();
            return match v.is_empty() || v == "*" || v.split(',').all(entry_ok) {
                true => Ok(()),
                false => invalid(
                    "must be the list [partitionId]:[brokerId],[partitionId]:[brokerId],... or the wildcard '*'",
                ),
            };
        }
        _ if let Some(e) = crate::ext::get()
            && e.topic_configs().iter().any(|c| c.0 == name) =>
        {
            return e.validate_config(name, value);
        }
        _ if !TOPIC_CONFIGS.iter().any(|c| c.0 == name) => return unsupported_config(name),
        _ => {}
    }
    let int = matches!(name, "max.message.bytes" | "segment.bytes" | "compression.zstd.level");
    let Ok(v) = value.trim().parse::<i64>() else {
        return invalid(if int { "Not a number of type INT" } else { "Not a number of type LONG" });
    };
    let (min, max) = match name {
        "max.message.bytes" => (0, i32::MAX as i64),
        "segment.bytes" => (1 << 20, i32::MAX as i64),
        "min.insync.replicas" | "max.compaction.lag.ms" | "segment.ms" | "flush.messages" => (1, i64::MAX),
        "retention.ms" => (-1, i64::MAX),
        "local.retention.ms" | "local.retention.bytes" => (-2, i64::MAX),
        "compression.zstd.level" => (-131072, 22), // ZSTD.levelValidator
        "retention.bytes" => (i64::MIN, i64::MAX),
        _ => (0, i64::MAX), // the remaining *.ms configs
    };
    match v {
        v if v < min => invalid(&format!("Value must be at least {min}")),
        v if v > max => invalid(&format!("Value must be no more than {max}")),
        _ => Ok(()),
    }
}

/// A topic config name VayuMQ does not take: Kafka's own error for a name Kafka does not know
/// either (LogConfig.validateNames), else a plain "not supported".
pub fn unsupported_config(name: &str) -> Result<(), String> {
    match KAFKA_TOPIC_CONFIGS.contains(&name) {
        true => Err(format!("Topic config {name} is not supported by VayuMQ")),
        false => Err(format!("Unknown topic config name: {name}")),
    }
}

/// Every topic config Kafka knows (TopicConfig and the replication throttles: LogConfig.configNames).
pub const KAFKA_TOPIC_CONFIGS: &[&str] = &[
    "segment.bytes",
    "segment.ms",
    "segment.jitter.ms",
    "segment.index.bytes",
    "flush.messages",
    "flush.ms",
    "retention.bytes",
    "retention.ms",
    "remote.storage.enable",
    "local.retention.ms",
    "local.retention.bytes",
    "remote.log.copy.disable",
    "remote.copy.lag.ms",
    "remote.copy.lag.bytes",
    "remote.log.delete.on.disable",
    "max.message.bytes",
    "max.decompressed.message.bytes",
    "index.interval.bytes",
    "file.delete.delay.ms",
    "delete.retention.ms",
    "min.compaction.lag.ms",
    "max.compaction.lag.ms",
    "min.cleanable.dirty.ratio",
    "cleanup.policy",
    "unclean.leader.election.enable",
    "mirror.unclean.leader.election.enable",
    "min.insync.replicas",
    "compression.type",
    "compression.gzip.level",
    "compression.lz4.level",
    "compression.zstd.level",
    "preallocate",
    "message.timestamp.type",
    "message.timestamp.before.max.ms",
    "message.timestamp.after.max.ms",
    "message.downconversion.enable",
    "errors.deadletterqueue.group.enable",
    "leader.replication.throttled.replicas",
    "follower.replication.throttled.replicas",
];

/// A note to send back with a successful config change that VayuMQ stores but does not act on.
/// Every accepted config is acted on now (compaction included), so there is none; kept until the
/// call sites in server.rs (CreateTopics) and admin.rs go.
pub fn config_note(_name: &str, _value: &str) -> Option<&'static str> {
    None
}

/// Cross-config check of the effective configs (LogConfig.validateValues).
pub(super) fn validate_configs(c: &BTreeMap<String, String>) -> anyhow::Result<()> {
    let cfg = LogConfig::new(c);
    if cfg.min_compaction_lag_ms > cfg.max_compaction_lag_ms {
        anyhow::bail!(
            "conflict topic config setting min.compaction.lag.ms ({}) > max.compaction.lag.ms ({})",
            cfg.min_compaction_lag_ms,
            cfg.max_compaction_lag_ms
        );
    }
    if cfg.s3 {
        let policy = c.get("cleanup.policy").map_or("delete", String::as_str).trim();
        if !matches!(policy, "delete" | "") {
            anyhow::bail!("S3 topics (vayu.storage=s3) only support cleanup.policy=delete.");
        }
        if cfg.remote {
            anyhow::bail!(
                "S3 topics (vayu.storage=s3) keep everything in the object store: remove remote.storage.enable."
            );
        }
    }
    // LogConfig.validateTopicLogConfigValues for remote.storage.enable=true.
    if cfg.remote {
        let policy = c.get("cleanup.policy").map_or("delete", String::as_str).trim();
        if !matches!(policy, "delete" | "") {
            anyhow::bail!(
                "Remote log storage only supports topics with cleanup.policy=delete or cleanup.policy being an empty list."
            );
        }
        for (local, total, value, limit) in [
            ("local.retention.bytes", "retention.bytes", cfg.local_retention_bytes, cfg.retention_bytes),
            ("local.retention.ms", "retention.ms", cfg.local_retention_ms, cfg.retention_ms),
        ] {
            if limit > -1 && value == -1 {
                anyhow::bail!(
                    "Invalid value -1 for configuration {local}: Value must not be -1 as {total} value is set as {limit}."
                );
            }
            if limit > -1 && value > limit {
                anyhow::bail!(
                    "Invalid value {value} for configuration {local}: Value must not be more than {total} property value: {limit}"
                );
            }
        }
    }
    Ok(())
}

/// The cross-config rules for a new topic's overrides (CreateTopics, before a cluster proposes it).
pub fn check_new_topic_configs(configs: &[(String, String)]) -> Result<(), String> {
    let c: BTreeMap<String, String> = configs.iter().map(|(k, v)| (k.clone(), v.trim().to_string())).collect();
    validate_configs(&c).map_err(|e| e.to_string())
}

/// `current` overrides with `changes` applied (None = back to the default), validated one by one
/// and together.
pub(super) fn merge_configs(
    current: &BTreeMap<String, String>,
    changes: &[(String, Option<String>)],
) -> Result<BTreeMap<String, String>, String> {
    let mut configs = current.clone();
    for (k, v) in changes {
        validate_config(k, v.as_deref().unwrap_or(default_of(k)))?;
        match v {
            Some(v) => configs.insert(k.clone(), v.trim().to_string()),
            None => configs.remove(k),
        };
    }
    validate_configs(&configs).map_err(|e| e.to_string())?;
    // Kafka before remote.log.delete.on.disable: once on, a topic keeps its remote data.
    if LogConfig::new(current).remote && !LogConfig::new(&configs).remote {
        return Err("Disabling remote storage feature on the topic level is not supported.".into());
    }
    if LogConfig::new(current).s3 != LogConfig::new(&configs).s3 {
        return Err("vayu.storage can only be set when a topic is created.".into());
    }
    Ok(configs)
}

pub(super) fn default_of(name: &str) -> &'static str {
    let ext = crate::ext::get().map_or(&[][..], |e| e.topic_configs());
    TOPIC_CONFIGS.iter().chain(ext).find(|c| c.0 == name).map_or("", |c| c.1)
}

/// The effective configs one partition log acts on.
#[derive(Clone, Debug)]
pub(super) struct LogConfig {
    pub(super) segment_bytes: u64,
    pub(super) segment_ms: i64,
    pub(super) retention_ms: i64,
    pub(super) retention_bytes: i64,
    /// cleanup.policy includes delete (compact alone keeps everything, as in Kafka).
    pub(super) delete: bool,
    /// cleanup.policy includes compact: produce requires keys (LogValidator.validateKey), and the
    /// cleaner keeps only the latest record per key (compact.rs).
    pub(super) compact: bool,
    pub(super) delete_retention_ms: i64,
    pub(super) min_compaction_lag_ms: i64,
    pub(super) max_compaction_lag_ms: i64,
    pub(super) min_cleanable_ratio: f64,
    pub(super) max_message_bytes: u64,
    /// compression.type: the codec batches are stored in, None for producer (as sent).
    pub(super) compression: Option<i16>,
    /// compression.gzip.level / compression.zstd.level for that codec; None: the default.
    pub(super) compression_level: Option<i32>,
    /// message.timestamp.type is LogAppendTime.
    pub(super) log_append_time: bool,
    pub(super) ts_before_ms: i64,
    pub(super) ts_after_ms: i64,
    /// min.insync.replicas as set: acks=all and the high watermark need an ISR at least this big.
    /// None: `default_min_isr` of the partition's replicas.
    pub(super) min_isr: Option<usize>,
    /// flush.messages: 1 fsyncs before every ack; above 1 acks first and fsyncs after this many
    /// records (or `flush_ms`) in the background.
    pub(super) flush_messages: i64,
    pub(super) flush_ms: i64,
    /// producer.id.expiration.ms, a broker setting (`PRODUCER_ID_EXPIRATION_MS`) read when the
    /// config is built.
    pub(super) producer_expiration_ms: i64,
    /// remote.storage.enable: closed segments are copied to the remote store, and local ones go
    /// after local.retention.* once copied (remote.rs).
    pub(super) remote: bool,
    /// local.retention.ms / local.retention.bytes as set (-2: the same as retention.*).
    pub(super) local_retention_ms: i64,
    pub(super) local_retention_bytes: i64,
    /// The extension configs set (ext.rs), None when there are none (always in `vayu`).
    pub(super) ext: Option<Arc<crate::ext::Configs>>,
    /// vayu.storage=s3: records live in the object store (s3.rs), not in this log.
    pub(super) s3: bool,
}

impl LogConfig {
    pub(super) fn new(overrides: &BTreeMap<String, String>) -> LogConfig {
        let get = |k: &str| overrides.get(k).map_or(default_of(k), String::as_str);
        let num = |k: &str| {
            get(k)
                .trim()
                .parse::<i64>()
                .unwrap_or_else(|_| default_of(k).parse().expect("invariant: TOPIC_CONFIGS defaults are numbers"))
        };
        LogConfig {
            segment_bytes: num("segment.bytes") as u64,
            segment_ms: num("segment.ms"),
            retention_ms: num("retention.ms"),
            retention_bytes: num("retention.bytes"),
            delete: get("cleanup.policy").split(',').any(|p| p.trim() == "delete"),
            compact: get("cleanup.policy").split(',').any(|p| p.trim() == "compact"),
            delete_retention_ms: num("delete.retention.ms"),
            min_compaction_lag_ms: num("min.compaction.lag.ms"),
            max_compaction_lag_ms: num("max.compaction.lag.ms"),
            min_cleanable_ratio: get("min.cleanable.dirty.ratio").trim().parse().unwrap_or(0.5),
            max_message_bytes: num("max.message.bytes") as u64,
            compression: match get("compression.type").trim() {
                "uncompressed" => Some(0),
                "gzip" => Some(1),
                "snappy" => Some(2),
                "lz4" => Some(3),
                "zstd" => Some(4),
                _ => None,
            },
            compression_level: match get("compression.type").trim() {
                "gzip" => Some(num("compression.gzip.level") as i32).filter(|l| *l > 0),
                "zstd" => Some(num("compression.zstd.level") as i32),
                _ => None,
            },
            log_append_time: get("message.timestamp.type").trim() == "LogAppendTime",
            ts_before_ms: num("message.timestamp.before.max.ms"),
            ts_after_ms: num("message.timestamp.after.max.ms"),
            min_isr: overrides
                .contains_key("min.insync.replicas")
                .then(|| num("min.insync.replicas").clamp(1, 1 << 16) as usize),
            flush_messages: num("flush.messages").max(1),
            flush_ms: num("flush.ms"),
            producer_expiration_ms: PRODUCER_ID_EXPIRATION_MS.load(std::sync::atomic::Ordering::Relaxed),
            remote: get("remote.storage.enable").trim().eq_ignore_ascii_case("true"),
            local_retention_ms: num("local.retention.ms"),
            local_retention_bytes: num("local.retention.bytes"),
            ext: crate::ext::configs_of(overrides).map(Arc::new),
            s3: s3_topic(overrides),
        }
    }

    /// The retention local segments get (LogConfig.localRetentionMs/Bytes with remote storage on).
    pub(super) fn local_retention(&self) -> (i64, i64) {
        if !self.remote {
            return (self.retention_ms, self.retention_bytes);
        }
        let or = |v: i64, total: i64| if v == -2 { total } else { v };
        (or(self.local_retention_ms, self.retention_ms), or(self.local_retention_bytes, self.retention_bytes))
    }

    /// Acks wait for replication but not for fsync (flush.messages above 1).
    pub(super) fn ack_before_fsync(&self) -> bool {
        self.flush_messages > 1
    }

    /// LogConfig.maxSegmentMs: a compacted log also rolls by max.compaction.lag.ms, so the
    /// (never cleaned) active segment can't hold dirty records longer than that.
    pub(super) fn max_segment_ms(&self) -> i64 {
        if self.compact { self.segment_ms.min(self.max_compaction_lag_ms) } else { self.segment_ms }
    }
}

/// The topic overrides make an S3 topic (vayu.storage=s3).
pub fn s3_topic(overrides: &BTreeMap<String, String>) -> bool {
    overrides.get("vayu.storage").is_some_and(|v| v.trim() == "s3")
}

/// Kafka's Topic.validate: 1-249 chars of `[a-zA-Z0-9._-]`, not "." or "..". Also what keeps a
/// name safe to use as a path component. `Err` is Kafka's message, for INVALID_TOPIC_EXCEPTION.
pub fn validate_topic_name(name: &str) -> Result<(), String> {
    if name.is_empty() {
        return Err("Topic name is illegal, it can't be empty".into());
    }
    if name == "." || name == ".." {
        return Err("Topic name cannot be \".\" or \"..\"".into());
    }
    if name.len() > 249 {
        return Err(format!("Topic name is illegal, it can't be longer than 249 characters, topic name: {name}"));
    }
    if !name.chars().all(|c| c.is_ascii_alphanumeric() || matches!(c, '.' | '_' | '-')) {
        return Err(format!(
            "Topic name {name:?} is illegal, it contains a character other than ASCII alphanumerics, '.', '_' and '-'"
        ));
    }
    Ok(())
}

/// Kafka's Topic.hasCollision, checked on create (ReplicationControlManager.createTopic): '.' and
/// '_' collide in metric names, so "a.b" and "a_b" can't both exist.
pub(super) fn colliding<'a>(existing: impl Iterator<Item = &'a String>, name: &str) -> Option<String> {
    let unify = |n: &str| n.replace('.', "_");
    let want = unify(name);
    existing.filter(|e| *e != name).find(|e| unify(e) == want).cloned()
}

/// Max partitions created by one request, as Kafka's controller enforces
/// (KRaftConfigs.CONTROLLER_MAX_RECORDS_PER_BATCH_DEFAULT, ReplicationControlManager
/// "Too many partitions in request."). Also stops one request from freezing the broker.
pub const MAX_PARTITIONS_PER_REQUEST: i32 = 10_000;
