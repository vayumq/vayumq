// SPDX-License-Identifier: AGPL-3.0-only
// Copyright (c) 2026 VayuMQ authors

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
    ("delete.retention.ms", "86400000"),
    // Replication throttle (cluster): which replicas the broker throttle rates apply to.
    ("follower.replication.throttled.replicas", ""),
    ("leader.replication.throttled.replicas", ""),
    ("max.compaction.lag.ms", "9223372036854775807"),
    ("max.message.bytes", "1048588"),
    ("message.timestamp.after.max.ms", "3600000"),
    ("message.timestamp.before.max.ms", "9223372036854775807"),
    ("message.timestamp.type", "CreateTime"),
    ("min.cleanable.dirty.ratio", "0.5"),
    ("min.compaction.lag.ms", "0"),
    // acks=all needs this many in-sync replicas (a cluster creates replicated topics with 2).
    ("min.insync.replicas", "1"),
    ("retention.bytes", "-1"),
    ("retention.ms", "604800000"),
    ("segment.bytes", "1073741824"),
    ("segment.ms", "604800000"),
];

/// Kafka's TopicConfig.CLEANUP_POLICY_DOC (DescribeConfigs documentation).
pub const CLEANUP_POLICY_DOC: &str = "The retention policy for old log segments: \"delete\" (the default) discards \
    segments past their retention time or size, \"compact\" keeps the latest value for each key (log compaction), \
    \"compact,delete\" does both. An empty list keeps segments forever.";

/// Validates one topic config like Kafka's LogConfig. `Err` is the reason, for INVALID_CONFIG.
pub fn validate_config(name: &str, value: &str) -> Result<(), String> {
    let num = || value.trim().parse::<i64>().map_err(|_| format!("{name} must be a number, got {value:?}"));
    let at_least = |min: i64| match num()? {
        v if v < min => Err(format!("{name} must be at least {min}")),
        _ => Ok(()),
    };
    match name {
        "cleanup.policy" => match value.split(',').map(str::trim).find(|p| !matches!(*p, "delete" | "compact" | "")) {
            Some(p) => Err(format!("cleanup.policy: unknown policy {p:?} (expected delete and/or compact)")),
            None => Ok(()),
        },
        "max.message.bytes" => match num()? {
            v if (0..=i32::MAX as i64).contains(&v) => Ok(()),
            _ => Err(format!("max.message.bytes must be between 0 and {}", i32::MAX)),
        },
        "message.timestamp.after.max.ms" | "message.timestamp.before.max.ms" => at_least(0),
        "delete.retention.ms" | "min.compaction.lag.ms" => at_least(0),
        "min.insync.replicas" => at_least(1),
        "max.compaction.lag.ms" => at_least(1),
        "min.cleanable.dirty.ratio" => match value.trim().parse::<f64>() {
            Ok(v) if (0.0..=1.0).contains(&v) => Ok(()),
            _ => Err(format!("min.cleanable.dirty.ratio must be a number between 0 and 1, got {value:?}")),
        },
        "message.timestamp.type" => match value.trim() {
            "CreateTime" | "LogAppendTime" => Ok(()),
            v => Err(format!("message.timestamp.type must be CreateTime or LogAppendTime, got {v:?}")),
        },
        "retention.bytes" => num().map(drop),
        // ThrottledReplicaListValidator: "*", or "partition:broker" entries.
        "leader.replication.throttled.replicas" | "follower.replication.throttled.replicas" => {
            let entry_ok = |e: &str| {
                e.split_once(':')
                    .is_some_and(|(p, b)| p.trim().parse::<u32>().is_ok() && b.trim().parse::<u32>().is_ok())
            };
            let v = value.trim();
            if v.is_empty() || v == "*" || v.split(',').all(entry_ok) {
                Ok(())
            } else {
                Err(format!(
                    "{name} must be the list [partitionId]:[brokerId],[partitionId]:[brokerId],... or the wildcard '*', got {value:?}"
                ))
            }
        }
        "retention.ms" => at_least(-1),
        "segment.ms" => at_least(1),
        "segment.bytes" => match num()? {
            v if (1 << 20..=i32::MAX as i64).contains(&v) => Ok(()),
            _ => Err(format!("segment.bytes must be between {} and {}", 1 << 20, i32::MAX)),
        },
        _ => Err(format!("unsupported topic config {name}")),
    }
}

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
    Ok(())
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
    Ok(configs)
}

pub(super) fn default_of(name: &str) -> &'static str {
    TOPIC_CONFIGS.iter().find(|c| c.0 == name).map_or("", |c| c.1)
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
    /// message.timestamp.type is LogAppendTime.
    pub(super) log_append_time: bool,
    pub(super) ts_before_ms: i64,
    pub(super) ts_after_ms: i64,
    /// min.insync.replicas: acks=all and the high watermark need an ISR at least this big.
    pub(super) min_isr: usize,
    /// producer.id.expiration.ms, a broker setting (`PRODUCER_ID_EXPIRATION_MS`) read when the
    /// config is built.
    pub(super) producer_expiration_ms: i64,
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
            log_append_time: get("message.timestamp.type").trim() == "LogAppendTime",
            ts_before_ms: num("message.timestamp.before.max.ms"),
            ts_after_ms: num("message.timestamp.after.max.ms"),
            min_isr: num("min.insync.replicas").clamp(1, 1 << 16) as usize,
            producer_expiration_ms: PRODUCER_ID_EXPIRATION_MS.load(std::sync::atomic::Ordering::Relaxed),
        }
    }

    /// LogConfig.maxSegmentMs: a compacted log also rolls by max.compaction.lag.ms, so the
    /// (never cleaned) active segment can't hold dirty records longer than that.
    pub(super) fn max_segment_ms(&self) -> i64 {
        if self.compact { self.segment_ms.min(self.max_compaction_lag_ms) } else { self.segment_ms }
    }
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
