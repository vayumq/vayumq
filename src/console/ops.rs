// SPDX-License-Identifier: AGPL-3.0-only
// Copyright (c) 2026 Cubiconix Technologies Private Limited

//! Console logic shared by both backends (the built-in broker and any Kafka-compatible cluster):
//! message scanning with filters, consumer-group offset-reset planning, topic-config validation
//! and cluster-type detection. Pure functions where possible, so they are unit-tested here.

use std::collections::{HashMap, VecDeque};
use std::time::{Duration, Instant};

use anyhow::{Result, bail};
use bytes::Bytes;
use kafka_protocol::records::Record;
use serde_json::{Value, json};

use super::settings::Masker;

pub const MAX_RECORDS: usize = 500;
pub const DEFAULT_RECORDS: usize = 50;
pub const MAX_BYTES: usize = 1 << 20;
pub const DEFAULT_VALUE_BYTES: usize = 4 << 10;
pub const MAX_VALUE_BYTES: usize = 64 << 10;
/// Records looked at per request when a filter is set (and at most), and the time allowed.
const DEFAULT_SCAN: usize = 10_000;
const MAX_SCAN: usize = 200_000;
const SCAN_TIME: Duration = Duration::from_secs(8);

// ---------------------------------------------------------------------------
// Message filters

/// What a message must contain to be shown. Query: q (text, case-insensitive), in = any | key |
/// value | headers, path + eq (JSON field equals; path alone = field exists), until (epoch ms).
#[derive(Default, Debug)]
pub struct Filter {
    text: Option<String>,
    scope: Scope,
    path: Option<Vec<String>>,
    eq: Option<Value>,
    eq_raw: Option<String>,
    until: Option<i64>,
}

#[derive(Default, Debug, PartialEq, Clone, Copy)]
enum Scope {
    #[default]
    Any,
    Key,
    Value,
    Headers,
}

impl Filter {
    pub fn from_query(q: &HashMap<String, String>) -> Result<Filter> {
        let get = |k: &str| q.get(k).map(|s| s.trim()).filter(|s| !s.is_empty());
        let scope = match get("in") {
            None | Some("any") => Scope::Any,
            Some("key") => Scope::Key,
            Some("value") => Scope::Value,
            Some("headers") => Scope::Headers,
            Some(o) => bail!("in must be any, key, value or headers (got {o})"),
        };
        let path = get("path").map(|p| p.trim_start_matches("$.").split('.').map(str::to_string).collect());
        let eq_raw = q.get("eq").filter(|s| !s.is_empty()).cloned();
        let until = get("until")
            .map(|s| s.parse::<i64>())
            .transpose()
            .map_err(|_| anyhow::anyhow!("until must be epoch milliseconds"))?;
        Ok(Filter {
            text: get("q").map(str::to_lowercase),
            scope,
            path,
            eq: eq_raw.as_deref().map(|s| serde_json::from_str(s).unwrap_or_else(|_| Value::String(s.to_string()))),
            eq_raw,
            until,
        })
    }

    pub fn active(&self) -> bool {
        self.text.is_some() || self.path.is_some() || self.until.is_some()
    }

    // A number/bool field must equal the filter text as written (`amount=499`), so compare its JSON text.
    #[allow(clippy::cmp_owned)]
    pub fn matches(&self, r: &Record) -> bool {
        if self.until.is_some_and(|u| r.timestamp > u) {
            return false;
        }
        if let Some(t) = &self.text {
            let has = |b: &Option<Bytes>| b.as_deref().is_some_and(|b| contains_ci(b, t));
            let found = match self.scope {
                Scope::Key => has(&r.key),
                Scope::Value => has(&r.value),
                Scope::Headers => r.headers.iter().any(|(k, v)| contains_ci(k.as_bytes(), t) || has(v)),
                Scope::Any => {
                    has(&r.key)
                        || has(&r.value)
                        || r.headers.iter().any(|(k, v)| contains_ci(k.as_bytes(), t) || has(v))
                }
            };
            if !found {
                return false;
            }
        }
        if let Some(path) = &self.path {
            let Some(v) = r.value.as_deref().and_then(|b| serde_json::from_slice::<Value>(b).ok()) else {
                return false;
            };
            let Some(found) = walk(&v, path) else { return false };
            if let Some(eq) = &self.eq {
                let raw = self.eq_raw.as_deref().unwrap_or("");
                return found == eq || found.as_str() == Some(raw) || (!found.is_string() && found.to_string() == raw);
            }
        }
        true
    }
}

fn walk<'a>(v: &'a Value, path: &[String]) -> Option<&'a Value> {
    path.iter().try_fold(v, |v, seg| match v {
        Value::Array(a) => a.get(seg.parse::<usize>().ok()?),
        _ => v.get(seg),
    })
}

/// Case-insensitive substring test on (lossy) UTF-8; `needle` is already lower case.
fn contains_ci(hay: &[u8], needle: &str) -> bool {
    String::from_utf8_lossy(hay).to_lowercase().contains(needle)
}

// ---------------------------------------------------------------------------
// Scanning partitions

/// Reads one partition from an offset (the backend's Fetch).
pub type ReadFut<'a> = std::pin::Pin<Box<dyn std::future::Future<Output = Result<Vec<Record>>> + Send + 'a>>;

pub struct ScanOpts {
    pub limit: usize,
    pub value_bytes: usize,
    pub budget: usize,
    /// `from=latest`: keep the newest matches and list them newest first.
    pub newest_first: bool,
    pub filter: Filter,
}

impl ScanOpts {
    pub fn from_query(q: &HashMap<String, String>) -> Result<ScanOpts> {
        let num = |k: &str| {
            q.get(k)
                .filter(|s| !s.is_empty())
                .map(|s| s.parse::<i64>().map_err(|_| anyhow::anyhow!("{k} must be a number")))
                .transpose()
        };
        let filter = Filter::from_query(q)?;
        let limit = num("limit")?.map_or(DEFAULT_RECORDS, |n| n.clamp(1, MAX_RECORDS as i64) as usize);
        Ok(ScanOpts {
            limit,
            value_bytes: num("value_bytes")?
                .map_or(DEFAULT_VALUE_BYTES, |n| n.clamp(16, MAX_VALUE_BYTES as i64) as usize),
            // Without a filter each partition reads at most `limit` records anyway (its window or
            // its first `limit`), so the budget must not stop the scan after the first partition.
            budget: num("scan")?.map_or(if filter.active() { DEFAULT_SCAN } else { MAX_SCAN }, |n| {
                (n.max(1) as usize).clamp(limit, MAX_SCAN)
            }),
            newest_first: q.get("from").is_none_or(|f| f == "latest"),
            filter,
        })
    }

    /// Where `from=latest` starts in a partition: far enough back to find `limit` matches.
    pub fn latest_start(&self, start: i64, end: i64, partitions: usize) -> i64 {
        let window = if self.filter.active() { (self.budget / partitions.max(1)).max(self.limit) } else { self.limit };
        (end - window as i64).max(start)
    }
}

/// Read each (partition, from, end) forward with `read(partition, offset)`, mask, filter and render
/// the records. Bounded by the record budget, a time limit and the response byte cap.
pub async fn scan<'r>(
    topic: &str,
    starts: Vec<(i32, i64, i64)>,
    o: &ScanOpts,
    mask: &Masker,
    mut read: impl FnMut(i32, i64) -> ReadFut<'r>,
) -> Result<Value> {
    let deadline = Instant::now() + SCAN_TIME;
    let (mut out, mut bytes, mut scanned, mut stopped) = (Vec::new(), 0usize, 0usize, None::<&str>);
    let mut next = serde_json::Map::new();
    for (p, mut pos, end) in starts {
        let mut got: VecDeque<(Value, usize)> = VecDeque::new();
        'part: while pos < end && (o.newest_first || got.len() < o.limit) {
            if scanned >= o.budget {
                stopped.get_or_insert("budget");
                break;
            }
            if Instant::now() > deadline {
                stopped = Some("time");
                break;
            }
            let recs = read(p, pos).await?;
            if recs.is_empty() {
                break;
            }
            for r in recs {
                if r.offset < pos {
                    continue;
                }
                if r.offset >= end || scanned >= o.budget || (!o.newest_first && got.len() >= o.limit) {
                    break 'part;
                }
                pos = r.offset + 1;
                scanned += 1;
                let r = mask.apply(topic, r);
                if !o.filter.matches(&r) {
                    continue;
                }
                let rec = record(p, &r, o.value_bytes);
                let size = rec.to_string().len();
                got.push_back((rec, size));
                bytes += size;
                if o.newest_first && got.len() > o.limit {
                    bytes -= got.pop_front().map_or(0, |g| g.1);
                }
                if bytes > MAX_BYTES {
                    stopped = Some("bytes");
                    break 'part;
                }
            }
        }
        next.insert(p.to_string(), json!(pos));
        out.extend(got.into_iter().map(|g| g.0));
        if stopped == Some("bytes") || stopped == Some("time") {
            break;
        }
    }
    let key = |r: &Value| (r["timestamp"].as_i64(), r["offset"].as_i64(), r["partition"].as_i64());
    if o.newest_first {
        out.sort_by_key(|r| std::cmp::Reverse(key(r)));
    } else {
        out.sort_by_key(key);
    }
    out.truncate(o.limit);
    Ok(json!({"topic": topic, "count": out.len(), "records": out, "next": next, "truncated": stopped == Some("bytes"),
              "max_bytes": MAX_BYTES, "scanned": scanned, "stopped": stopped, "filtered": o.filter.active()}))
}

/// One record as JSON: text when UTF-8, else base64; cut at `max` bytes with the full size kept.
pub fn record(p: i32, r: &Record, max: usize) -> Value {
    let bytes = |b: &Option<Bytes>| b.as_deref().map_or(Value::Null, |b| render(b, max));
    let headers: Vec<Value> = r.headers.iter().map(|(k, v)| json!([k.to_string(), bytes(v)])).collect();
    json!({"partition": p, "offset": r.offset, "timestamp": r.timestamp, "key": bytes(&r.key), "value": bytes(&r.value), "headers": headers})
}

pub fn render(b: &[u8], max: usize) -> Value {
    use base64::Engine;
    let cut = &b[..b.len().min(max)];
    let text = match std::str::from_utf8(cut) {
        Ok(s) => Some(s),
        // Cut in the middle of a multi-byte character: keep the valid prefix.
        Err(e) if e.error_len().is_none() && cut.len() < b.len() => std::str::from_utf8(&cut[..e.valid_up_to()]).ok(),
        Err(_) => None,
    };
    let mut v = match text {
        Some(s) => json!({"text": s}),
        None => json!({"b64": base64::engine::general_purpose::STANDARD.encode(cut)}),
    };
    v["size"] = json!(b.len());
    if cut.len() < b.len() {
        v["cut"] = json!(true);
    }
    // Maybe a Schema Registry record (magic 0, schema id): the whole bytes, for the console to
    // decode with the registry (console::decode_wire), which removes this field.
    if b.len() >= 5 && b[0] == 0 && b.len() <= MAX_WIRE {
        v["wire"] = json!(base64::engine::general_purpose::STANDARD.encode(b));
    }
    v
}

/// Largest record value the message browser decodes with the Schema Registry.
const MAX_WIRE: usize = 1 << 20;

pub fn value_bytes(q: &HashMap<String, String>) -> usize {
    q.get("value_bytes")
        .and_then(|s| s.parse::<usize>().ok())
        .map_or(DEFAULT_VALUE_BYTES, |n| n.clamp(16, MAX_VALUE_BYTES))
}

const TAIL_FOR: Duration = Duration::from_secs(30 * 60);
const TAIL_BATCH: usize = 200;

/// Live tail over SSE: poll each partition from `pos`, push new matching records as events
/// (`data: {"records": [...], "skipped": n}`), until the browser goes away (or 30 minutes).
pub async fn tail(
    topic: &str,
    mut pos: Vec<(i32, i64)>,
    filter: &Filter,
    mask: &Masker,
    value_bytes: usize,
    tx: &mut http_body_util::channel::Sender<Bytes, std::convert::Infallible>,
    mut read: impl FnMut(i32, i64) -> ReadFut<'static>,
) -> Result<()> {
    let until = Instant::now() + TAIL_FOR;
    let mut ping = Instant::now();
    if tx
        .send_data(Bytes::from(format!("retry: 3000\nevent: start\ndata: {}\n\n", json!({"partitions": pos.len()}))))
        .await
        .is_err()
    {
        return Ok(());
    }
    while Instant::now() < until {
        let (mut batch, mut skipped, mut read_any) = (vec![], 0usize, false);
        for (p, at) in pos.iter_mut() {
            let recs = match read(*p, *at).await {
                Ok(r) => r,
                Err(e) => {
                    let _ = tx
                        .send_data(Bytes::from(format!(
                            "event: problem\ndata: {}\n\n",
                            json!({"error": format!("{e:#}")})
                        )))
                        .await;
                    tokio::time::sleep(Duration::from_secs(2)).await;
                    continue;
                }
            };
            for r in recs {
                if r.offset < *at {
                    continue;
                }
                *at = r.offset + 1;
                read_any = true;
                let r = mask.apply(topic, r);
                if !filter.matches(&r) {
                    continue;
                }
                if batch.len() < TAIL_BATCH { batch.push(record(*p, &r, value_bytes)) } else { skipped += 1 }
            }
        }
        if !batch.is_empty() || skipped > 0 {
            let msg = format!("data: {}\n\n", json!({"records": batch, "skipped": skipped}));
            if tx.send_data(Bytes::from(msg)).await.is_err() {
                return Ok(());
            }
            ping = Instant::now();
        } else if ping.elapsed() > Duration::from_secs(15) {
            if tx.send_data(Bytes::from_static(b": ping\n\n")).await.is_err() {
                return Ok(());
            }
            ping = Instant::now();
        }
        if !read_any {
            tokio::time::sleep(Duration::from_millis(800)).await;
        }
    }
    Ok(())
}

// ---------------------------------------------------------------------------
// Producing one message from the console

/// Key, value and headers of the Produce dialog. `headers` is {"name": "value"} or
/// [["name", "value"], ...] (repeats allowed); `tombstone: true` sends a null value.
pub fn produce_parts(v: &Value) -> Result<(Option<Bytes>, Option<Bytes>, crate::client::Headers)> {
    let s = |k: &str| v[k].as_str().map(|s| Bytes::from(s.to_string()));
    let mut headers = crate::client::Headers::new();
    let mut add = |k: &str, val: &Value| {
        let val = if val.is_null() {
            None
        } else {
            Some(Bytes::from(val.as_str().map_or_else(|| val.to_string(), String::from)))
        };
        headers.insert(StrBytes::from_string(k.to_string()), val);
    };
    match &v["headers"] {
        Value::Object(m) => m.iter().for_each(|(k, val)| add(k, val)),
        Value::Array(a) => {
            for pair in a {
                let k = pair[0]
                    .as_str()
                    .filter(|k| !k.is_empty())
                    .ok_or_else(|| anyhow::anyhow!("each header needs a name"))?;
                add(k, &pair[1]);
            }
        }
        Value::Null => {}
        _ => bail!("headers must be an object or a list of [name, value]"),
    }
    let value = if v["tombstone"].as_bool() == Some(true) { None } else { Some(s("value").unwrap_or_default()) };
    Ok((s("key").filter(|k| !k.is_empty()), value, headers))
}

/// Explicit partition, else by key hash (Kafka's default partitioner, murmur2), else any.
pub fn pick_partition(v: &Value, key: Option<&Bytes>, n: i32) -> Result<i32> {
    let n = n.max(1);
    Ok(match (v["partition"].as_i64(), key) {
        (Some(p), _) => i32::try_from(p)
            .ok()
            .filter(|p| (0..n).contains(p))
            .ok_or_else(|| anyhow::anyhow!("partition {p} does not exist"))?,
        (None, Some(k)) => (crate::cli::murmur2(k) & 0x7fff_ffff) % n,
        (None, None) => (crate::client::now_ms() % n as i64) as i32,
    })
}

// ---------------------------------------------------------------------------
// Consumer group offset reset, with kafka-consumer-groups.sh --reset-offsets semantics:
// reference/kafka/tools/src/main/java/org/apache/kafka/tools/consumer/group/ConsumerGroupCommand.java
// (resetOffsets: only Empty/Dead groups; dry run unless executed) and
// reference/kafka/tools/src/main/java/org/apache/kafka/tools/GroupOffsetsResetter.java
// (checkOffsetsRange clamps to [log start, log end]; a timestamp with no offset falls back to the
// log end; shift-by needs a committed offset). Kafbat kafka-ui's OffsetsResetService does the same.

#[derive(Debug, Clone, PartialEq)]
pub enum ResetTo {
    Earliest,
    Latest,
    Offset(i64),
    Shift(i64),
    Time(i64),
}

impl ResetTo {
    pub fn parse(v: &Value) -> Result<ResetTo> {
        let n = |k: &str| v[k].as_i64().or_else(|| v[k].as_str().and_then(|s| s.trim().parse().ok()));
        Ok(match v["to"].as_str() {
            Some("earliest") => ResetTo::Earliest,
            Some("latest") => ResetTo::Latest,
            Some("offset") => ResetTo::Offset(n("offset").ok_or_else(|| anyhow::anyhow!("offset must be a number"))?),
            Some("shift") => {
                ResetTo::Shift(n("by").ok_or_else(|| anyhow::anyhow!("by must be a number (negative moves back)"))?)
            }
            Some("time") => ResetTo::Time(n("at").ok_or_else(|| anyhow::anyhow!("at must be epoch milliseconds"))?),
            _ => bail!("to must be earliest, latest, offset, shift or time"),
        })
    }
}

/// Kafka resets only groups with no running consumers.
pub fn check_resettable(group: &str, state: &str) -> Result<()> {
    match state {
        "Empty" | "Dead" | "" => Ok(()),
        s => {
            bail!("Offsets can only be reset while the group is inactive (stop its consumers first): '{group}' is {s}")
        }
    }
}

/// The new committed offset of one partition. `by_time` is ListOffsets(timestamp) (-1 = none).
pub fn reset_target(to: &ResetTo, current: Option<i64>, start: i64, end: i64, by_time: Option<i64>) -> Result<i64> {
    let clamp = |o: i64| o.clamp(start, end.max(start));
    Ok(match to {
        ResetTo::Earliest => start,
        ResetTo::Latest => end,
        ResetTo::Offset(o) => clamp(*o),
        ResetTo::Shift(by) => {
            clamp(current.ok_or_else(|| anyhow::anyhow!("can't shift: this partition has no committed offset"))? + by)
        }
        ResetTo::Time(_) => match by_time {
            Some(o) if o >= 0 => clamp(o),
            _ => end,
        },
    })
}

/// Which partitions a reset touches, as kafka-consumer-groups.sh: `topic` (optionally with
/// `partitions`) = every partition of that topic; no topic = every partition the group has
/// committed (--all-topics).
pub fn reset_scope(
    v: &Value,
    committed: &[(String, i32, i64)],
    parts_of: impl Fn(&str) -> Option<Vec<i32>>,
) -> Result<Vec<(String, i32)>> {
    let mut out: Vec<(String, i32)> = match v["topic"].as_str().filter(|t| !t.is_empty()) {
        Some(t) => {
            let all = parts_of(t).ok_or_else(|| anyhow::anyhow!("no topic {t}"))?;
            let want: Option<Vec<i32>> =
                v["partitions"].as_array().map(|a| a.iter().filter_map(|p| p.as_i64().map(|p| p as i32)).collect());
            if let Some(w) = &want
                && let Some(bad) = w.iter().find(|p| !all.contains(p))
            {
                bail!("partition {bad} does not exist in {t}");
            }
            all.into_iter()
                .filter(|p| want.as_ref().is_none_or(|w| w.contains(p)))
                .map(|p| (t.to_string(), p))
                .collect()
        }
        None => committed.iter().map(|c| (c.0.clone(), c.1)).collect(),
    };
    out.sort();
    out.dedup();
    if out.is_empty() {
        bail!("nothing to reset: the group has no committed offsets; pick a topic");
    }
    Ok(out)
}

type Offs = HashMap<(String, i32), i64>;

/// Rows to show and (topic, partition, new offset) to commit.
pub fn reset_plan(
    to: &ResetTo,
    tps: &[(String, i32)],
    committed: &[(String, i32, i64)],
    starts: &Offs,
    ends: &Offs,
    by_time: &Offs,
) -> Result<(Vec<Value>, Vec<(String, i32, i64)>)> {
    let (mut rows, mut commit) = (vec![], vec![]);
    for (t, p) in tps {
        let k = (t.clone(), *p);
        let (Some(&start), Some(&end)) = (starts.get(&k), ends.get(&k)) else {
            bail!("can't read the offsets of {t}-{p} (no leader?)")
        };
        let cur = committed.iter().find(|c| c.0 == *t && c.1 == *p).map(|c| c.2);
        let target =
            reset_target(to, cur, start, end, by_time.get(&k).copied()).map_err(|e| anyhow::anyhow!("{t}-{p}: {e}"))?;
        rows.push(plan_row(t, *p, cur, start, end, target));
        commit.push((t.clone(), *p, target));
    }
    Ok((rows, commit))
}

/// One row of the plan shown before (and after) a reset.
pub fn plan_row(topic: &str, p: i32, current: Option<i64>, start: i64, end: i64, target: i64) -> Value {
    json!({"topic": topic, "partition": p, "current": current, "start": start, "end": end, "target": target,
           "lag_before": current.map(|c| (end - c).max(0)), "lag_after": (end - target).max(0),
           "moves": current.map_or(target - start, |c| target - c)})
}

// ---------------------------------------------------------------------------
// Topic config edits: checked here for a clear message, then by the broker.

pub fn validate_config(name: &str, value: &str) -> Result<(), String> {
    if name.is_empty() || !name.bytes().all(|c| c.is_ascii_lowercase() || c.is_ascii_digit() || c == b'.' || c == b'_')
    {
        return Err(format!("{name:?} is not a config name"));
    }
    let v = value.trim();
    let int = |min: i64| match v.parse::<i64>() {
        Ok(n) if n >= min => Ok(()),
        Ok(_) => Err(format!("{name} must be at least {min}")),
        Err(_) => Err(format!("{name} must be a whole number")),
    };
    let one_of = |opts: &[&str]| {
        if opts.contains(&v) { Ok(()) } else { Err(format!("{name} must be one of: {}", opts.join(", "))) }
    };
    match name {
        "cleanup.policy" => {
            let parts: Vec<&str> = v.split(',').map(str::trim).collect();
            if !parts.is_empty() && parts.iter().all(|p| *p == "delete" || *p == "compact") {
                Ok(())
            } else {
                Err("cleanup.policy must be delete, compact or compact,delete".into())
            }
        }
        "retention.ms" | "retention.bytes" | "local.retention.ms" | "local.retention.bytes" => int(-2),
        "min.cleanable.dirty.ratio" => match v.parse::<f64>() {
            Ok(f) if (0.0..=1.0).contains(&f) => Ok(()),
            _ => Err("min.cleanable.dirty.ratio must be between 0 and 1 (for example 0.5)".into()),
        },
        "min.insync.replicas" => int(1),
        "segment.bytes" => int(14),
        "max.message.bytes" => int(0),
        "message.timestamp.type" => one_of(&["CreateTime", "LogAppendTime"]),
        "compression.type" => one_of(&["producer", "uncompressed", "gzip", "snappy", "lz4", "zstd"]),
        "unclean.leader.election.enable" | "preallocate" | "message.downconversion.enable" => {
            one_of(&["true", "false"])
        }
        n if n.ends_with(".ms") || n.ends_with(".bytes") => int(0),
        _ => Ok(()),
    }
}

// ---------------------------------------------------------------------------
// Which software runs the cluster (shown in the header; decides the VayuMQ-only panels).

/// VayuMQ reports cluster id "vayumq" (server.rs, admin.rs); Redpanda ids start with "redpanda."
/// (observed as a black box: Metadata of redpandadata/redpanda v26.3); anything else is treated
/// as Apache Kafka (KRaft ids are 22-character base64 UUIDs).
pub fn detect_kind(cluster_id: Option<&str>) -> &'static str {
    match cluster_id.unwrap_or("") {
        id if id == "vayumq" || id.starts_with("vayumq") => "vayumq",
        id if id.starts_with("redpanda") => "redpanda",
        _ => "kafka",
    }
}

pub fn kind_label(kind: &str) -> &'static str {
    match kind {
        "vayumq" => "VayuMQ",
        "redpanda" => "Redpanda",
        _ => "Apache Kafka",
    }
}

// ---------------------------------------------------------------------------
// Admin requests built once, sent by either backend (in process or over the wire).

use kafka_protocol::messages::*;
use kafka_protocol::protocol::StrBytes;

fn sb(s: &str) -> StrBytes {
    StrBytes::from_string(s.to_string())
}

/// `{"set": {"retention.ms": "86400000"}, "delete": ["segment.ms"]}` (delete = back to default).
pub fn alter_configs_request(resource_type: i8, name: &str, v: &Value) -> Result<IncrementalAlterConfigsRequest> {
    use incremental_alter_configs_request::{AlterConfigsResource, AlterableConfig};
    let mut configs = vec![];
    for (k, val) in v["set"].as_object().into_iter().flatten() {
        let val = val.as_str().map(str::to_string).unwrap_or_else(|| val.to_string());
        validate_config(k, &val).map_err(|e| anyhow::anyhow!(e))?;
        configs.push(
            AlterableConfig::default().with_name(sb(k)).with_config_operation(0).with_value(Some(sb(val.trim()))),
        );
    }
    for k in v["delete"].as_array().into_iter().flatten().filter_map(Value::as_str) {
        configs.push(AlterableConfig::default().with_name(sb(k)).with_config_operation(1).with_value(None));
    }
    if configs.is_empty() {
        bail!("nothing to change: send set and/or delete");
    }
    Ok(IncrementalAlterConfigsRequest::default()
        .with_validate_only(v["validate_only"].as_bool().unwrap_or(false))
        .with_resources(vec![
            AlterConfigsResource::default()
                .with_resource_type(resource_type)
                .with_resource_name(sb(name))
                .with_configs(configs),
        ]))
}

pub fn alter_configs_result(r: IncrementalAlterConfigsResponse) -> Result<Value> {
    for x in &r.responses {
        if x.error_code != 0 {
            bail!("{}", x.error_message.as_deref().map(str::to_string).unwrap_or_else(|| err_name(x.error_code)));
        }
    }
    Ok(json!({"ok": true}))
}

pub fn create_partitions_request(topic: &str, count: i64) -> Result<CreatePartitionsRequest> {
    let count = i32::try_from(count)
        .ok()
        .filter(|c| *c >= 1)
        .ok_or_else(|| anyhow::anyhow!("count must be a positive number"))?;
    Ok(CreatePartitionsRequest::default().with_timeout_ms(30_000).with_topics(vec![
        create_partitions_request::CreatePartitionsTopic::default()
            .with_name(crate::client::topic_name(topic))
            .with_count(count)
            .with_assignments(None),
    ]))
}

pub fn create_partitions_result(r: CreatePartitionsResponse) -> Result<Value> {
    for x in &r.results {
        if x.error_code != 0 {
            bail!("{}", x.error_message.as_deref().map(str::to_string).unwrap_or_else(|| err_name(x.error_code)));
        }
    }
    Ok(json!({"ok": true}))
}

/// Resource types / patterns / operations / permissions by name or number (Kafka's enums).
fn acl_code(v: &Value, k: &str, names: &[(&str, i8)]) -> Result<i8> {
    if let Some(n) = v[k].as_i64() {
        return Ok(n as i8);
    }
    let s = v[k].as_str().unwrap_or("").to_ascii_lowercase().replace([' ', '_', '-'], "");
    names.iter().find(|(n, _)| *n == s).map(|x| x.1).ok_or_else(|| anyhow::anyhow!("unknown {k} {:?}", v[k]))
}
const RES: &[(&str, i8)] =
    &[("topic", 2), ("group", 3), ("cluster", 4), ("transactionalid", 5), ("delegationtoken", 6), ("user", 7)];
const PAT: &[(&str, i8)] = &[("literal", 3), ("prefixed", 4)];
const OPS: &[(&str, i8)] = &[
    ("all", 2),
    ("read", 3),
    ("write", 4),
    ("create", 5),
    ("delete", 6),
    ("alter", 7),
    ("describe", 8),
    ("clusteraction", 9),
    ("describeconfigs", 10),
    ("alterconfigs", 11),
    ("idempotentwrite", 12),
    ("createtokens", 13),
    ("describetokens", 14),
    ("twophasecommit", 15),
];
const PERM: &[(&str, i8)] = &[("deny", 2), ("allow", 3)];

pub struct AclSpec {
    pub resource_type: i8,
    pub name: String,
    pub pattern: i8,
    pub principal: String,
    pub host: String,
    pub operation: i8,
    pub permission: i8,
}

pub fn acl_spec(v: &Value) -> Result<AclSpec> {
    let principal = v["principal"].as_str().unwrap_or("").trim().to_string();
    if !principal.contains(':') {
        bail!("principal must look like User:alice");
    }
    let mut name = v["name"].as_str().unwrap_or("").trim().to_string();
    let resource_type = acl_code(v, "resource_type", RES)?;
    if resource_type == 4 {
        name = "kafka-cluster".into();
    }
    if name.is_empty() {
        bail!("name the topic, group or transactional id (or * for all)");
    }
    Ok(AclSpec {
        resource_type,
        name,
        pattern: if v["pattern"].is_null() { 3 } else { acl_code(v, "pattern", PAT)? },
        principal,
        host: v["host"].as_str().map(str::trim).filter(|h| !h.is_empty()).unwrap_or("*").to_string(),
        operation: acl_code(v, "operation", OPS)?,
        permission: if v["permission"].is_null() { 3 } else { acl_code(v, "permission", PERM)? },
    })
}

pub fn create_acls_request(a: &AclSpec) -> CreateAclsRequest {
    CreateAclsRequest::default().with_creations(vec![
        create_acls_request::AclCreation::default()
            .with_resource_type(a.resource_type)
            .with_resource_name(sb(&a.name))
            .with_resource_pattern_type(a.pattern)
            .with_principal(sb(&a.principal))
            .with_host(sb(&a.host))
            .with_operation(a.operation)
            .with_permission_type(a.permission),
    ])
}

pub fn create_acls_result(r: CreateAclsResponse) -> Result<Value> {
    for x in &r.results {
        if x.error_code != 0 {
            bail!("{}", x.error_message.as_deref().map(str::to_string).unwrap_or_else(|| err_name(x.error_code)));
        }
    }
    Ok(json!({"ok": true}))
}

/// Deletes exactly this binding.
pub fn delete_acls_request(a: &AclSpec) -> DeleteAclsRequest {
    DeleteAclsRequest::default().with_filters(vec![
        delete_acls_request::DeleteAclsFilter::default()
            .with_resource_type_filter(a.resource_type)
            .with_resource_name_filter(Some(sb(&a.name)))
            .with_pattern_type_filter(a.pattern)
            .with_principal_filter(Some(sb(&a.principal)))
            .with_host_filter(Some(sb(&a.host)))
            .with_operation(a.operation)
            .with_permission_type(a.permission),
    ])
}

pub fn delete_acls_result(r: DeleteAclsResponse) -> Result<Value> {
    let mut n = 0;
    for x in &r.filter_results {
        if x.error_code != 0 {
            bail!("{}", x.error_message.as_deref().map(str::to_string).unwrap_or_else(|| err_name(x.error_code)));
        }
        n += x.matching_acls.len();
    }
    Ok(json!({"deleted": n}))
}

/// DescribeAcls for everything, flattened to the rows the Security screen shows.
pub fn describe_acls_request() -> DescribeAclsRequest {
    DescribeAclsRequest::default()
        .with_resource_type_filter(1)
        .with_resource_name_filter(None)
        .with_pattern_type_filter(1)
        .with_principal_filter(None)
        .with_host_filter(None)
        .with_operation(1)
        .with_permission_type(1)
}

pub fn acl_rows(r: &DescribeAclsResponse) -> Vec<Value> {
    r.resources
        .iter()
        .flat_map(|res| {
            res.acls.iter().map(move |a| {
                json!({"resource_type": res.resource_type, "name": res.resource_name.to_string(), "pattern": res.pattern_type,
                       "principal": a.principal.to_string(), "host": a.host.to_string(), "operation": a.operation, "permission": a.permission_type})
            })
        })
        .collect()
}

pub fn commit_request(group: &str, offsets: &[(String, i32, i64)]) -> OffsetCommitRequest {
    use offset_commit_request::{OffsetCommitRequestPartition, OffsetCommitRequestTopic};
    let mut by: std::collections::BTreeMap<&str, Vec<OffsetCommitRequestPartition>> = Default::default();
    for (t, p, o) in offsets {
        by.entry(t.as_str()).or_default().push(
            OffsetCommitRequestPartition::default()
                .with_partition_index(*p)
                .with_committed_offset(*o)
                .with_committed_leader_epoch(-1),
        );
    }
    OffsetCommitRequest::default()
        .with_group_id(GroupId(sb(group)))
        .with_generation_id_or_member_epoch(-1)
        .with_member_id(sb(""))
        .with_topics(
            by.into_iter()
                .map(|(t, ps)| {
                    OffsetCommitRequestTopic::default().with_name(crate::client::topic_name(t)).with_partitions(ps)
                })
                .collect(),
        )
}

pub fn commit_result(r: &OffsetCommitResponse) -> Result<()> {
    for t in &r.topics {
        for p in &t.partitions {
            if p.error_code != 0 {
                bail!("commit {}-{}: {}", t.name.0, p.partition_index, err_name(p.error_code));
            }
        }
    }
    Ok(())
}

pub fn delete_group_result(r: &DeleteGroupsResponse) -> Result<Value> {
    for g in &r.results {
        if g.error_code != 0 {
            bail!(
                "{}",
                match g.error_code {
                    68 => "the group still has members: stop its consumers first (NON_EMPTY_GROUP)".to_string(),
                    c => err_name(c),
                }
            );
        }
    }
    Ok(json!({"ok": true}))
}

/// Delete records body: `{"partition": 0, "offset": 600}`. No partition = every partition of the
/// topic (`parts`); no offset or -1 = up to the high watermark (everything written so far).
pub fn delete_records_spec(v: &Value, parts: &[i32]) -> Result<Vec<(i32, i64)>> {
    let offset = match &v["offset"] {
        Value::Null => -1,
        o => o
            .as_i64()
            .filter(|o| *o >= -1)
            .ok_or_else(|| anyhow::anyhow!("offset must be a number >= 0, or -1 for all"))?,
    };
    match &v["partition"] {
        Value::Null => Ok(parts.iter().map(|p| (*p, offset)).collect()),
        p => {
            let p = p.as_i64().and_then(|p| i32::try_from(p).ok()).filter(|p| parts.contains(p));
            Ok(vec![(p.ok_or_else(|| anyhow::anyhow!("no such partition"))?, offset)])
        }
    }
}

pub fn delete_records_request(topic: &str, spec: &[(i32, i64)]) -> DeleteRecordsRequest {
    use delete_records_request::{DeleteRecordsPartition, DeleteRecordsTopic};
    let parts = spec.iter().map(|(p, o)| DeleteRecordsPartition::default().with_partition_index(*p).with_offset(*o));
    DeleteRecordsRequest::default().with_timeout_ms(10_000).with_topics(vec![
        DeleteRecordsTopic::default().with_name(crate::client::topic_name(topic)).with_partitions(parts.collect()),
    ])
}

/// `{"partitions": [{"partition": 0, "low_watermark": 600}]}`, or the first error.
pub fn delete_records_result(r: &DeleteRecordsResponse) -> Result<Value> {
    let mut out = vec![];
    for p in r.topics.iter().flat_map(|t| &t.partitions) {
        match p.error_code {
            0 => out.push(json!({"partition": p.partition_index, "low_watermark": p.low_watermark})),
            44 => bail!("this topic is compacted only: records can be deleted when cleanup.policy includes delete"),
            1 => bail!("partition {}: the offset is past the end of the partition", p.partition_index),
            c => bail!("partition {}: {}", p.partition_index, err_name(c)),
        }
    }
    out.sort_by_key(|x| x["partition"].as_i64());
    Ok(json!({ "partitions": out }))
}

pub fn offset_delete_request(group: &str, topic: &str, parts: &[i32]) -> OffsetDeleteRequest {
    use offset_delete_request::{OffsetDeleteRequestPartition, OffsetDeleteRequestTopic};
    let ps = parts.iter().map(|p| OffsetDeleteRequestPartition::default().with_partition_index(*p));
    OffsetDeleteRequest::default().with_group_id(GroupId(sb(group))).with_topics(vec![
        OffsetDeleteRequestTopic::default().with_name(crate::client::topic_name(topic)).with_partitions(ps.collect()),
    ])
}

pub fn offset_delete_result(r: &OffsetDeleteResponse, topic: &str) -> Result<Value> {
    let why = |c: i16| match c {
        68 => "the group has members that are not on the consumer protocol: stop its consumers first (NON_EMPTY_GROUP)"
            .to_string(),
        86 => format!(
            "members of the group still read {topic}: stop them or unsubscribe first (GROUP_SUBSCRIBED_TO_TOPIC)"
        ),
        c => err_name(c),
    };
    if r.error_code != 0 {
        bail!("{}", why(r.error_code));
    }
    let mut n = 0;
    for p in r.topics.iter().flat_map(|t| &t.partitions) {
        if p.error_code != 0 {
            bail!("partition {}: {}", p.partition_index, why(p.error_code));
        }
        n += 1;
    }
    Ok(json!({ "deleted": n }))
}

/// Move a partition's replicas: `{"partition": 0, "replicas": [2, 3, 1]}` (the first broker is the
/// preferred leader; the replica count may not change), or `"replicas": null` to cancel a move in
/// progress. Kafka AlterPartitionReassignments, like `kafka-reassign-partitions.sh --execute`.
pub fn reassign_request(topic: &str, v: &Value) -> Result<AlterPartitionReassignmentsRequest> {
    use alter_partition_reassignments_request::{ReassignablePartition, ReassignableTopic};
    let p = v["partition"].as_i64().and_then(|p| i32::try_from(p).ok()).filter(|p| *p >= 0);
    let p = p.ok_or_else(|| anyhow::anyhow!("send the partition"))?;
    let replicas = match &v["replicas"] {
        Value::Null => None,
        Value::Array(a) => {
            let ids: Vec<i32> = a.iter().filter_map(|x| x.as_i64().and_then(|x| i32::try_from(x).ok())).collect();
            let mut uniq = ids.clone();
            uniq.sort_unstable();
            uniq.dedup();
            if ids.is_empty() || ids.len() != a.len() || uniq.len() != ids.len() {
                bail!("replicas must be distinct broker ids");
            }
            Some(ids.into_iter().map(BrokerId).collect())
        }
        _ => bail!("replicas must be a list of broker ids, or null to cancel"),
    };
    Ok(AlterPartitionReassignmentsRequest::default().with_timeout_ms(10_000).with_topics(vec![
        ReassignableTopic::default()
            .with_name(crate::client::topic_name(topic))
            .with_partitions(vec![ReassignablePartition::default().with_partition_index(p).with_replicas(replicas)]),
    ]))
}

pub fn reassign_result(r: &AlterPartitionReassignmentsResponse) -> Result<Value> {
    let msg = |c: i16, m: &Option<StrBytes>| m.as_deref().map(str::to_string).unwrap_or_else(|| err_name(c));
    if r.error_code != 0 {
        bail!("{}", msg(r.error_code, &r.error_message));
    }
    for p in r.responses.iter().flat_map(|t| &t.partitions) {
        if p.error_code != 0 {
            bail!("{}", msg(p.error_code, &p.error_message));
        }
    }
    Ok(json!({"ok": true}))
}

/// Moves in progress: `{"moves": [{"topic", "partition", "replicas", "adding", "removing"}]}`.
pub fn reassignments(r: &ListPartitionReassignmentsResponse) -> Result<Value> {
    if r.error_code != 0 {
        bail!("{}", r.error_message.as_deref().map(str::to_string).unwrap_or_else(|| err_name(r.error_code)));
    }
    let ids = |v: &[BrokerId]| v.iter().map(|b| b.0).collect::<Vec<_>>();
    let moves: Vec<Value> = r
        .topics
        .iter()
        .flat_map(|t| {
            t.partitions.iter().map(move |p| {
                json!({"topic": t.name.as_str(), "partition": p.partition_index, "replicas": ids(&p.replicas),
                       "adding": ids(&p.adding_replicas), "removing": ids(&p.removing_replicas)})
            })
        })
        .collect();
    Ok(json!({ "moves": moves }))
}

pub fn config_row(c: describe_configs_response::DescribeConfigsResourceResult) -> Value {
    // ConfigSource: 1 topic override, 2 dynamic broker, 3 dynamic default broker, 4 static broker,
    // 5 default, 6 dynamic broker logger, 7 client metrics, 8 group.
    let source = match c.config_source {
        1 => "topic",
        2 => "broker (dynamic)",
        3 => "cluster default (dynamic)",
        4 => "broker config file",
        5 => "default",
        _ => "other",
    };
    json!({"name": c.name.to_string(), "value": if c.is_sensitive { None } else { c.value.map(|v| v.to_string()) },
           "default": c.config_source != 1 && c.config_source != 2, "source": source, "read_only": c.read_only,
           "sensitive": c.is_sensitive, "doc": c.documentation.map(|d| d.to_string())})
}

/// Which member owns which partitions, from a classic consumer-protocol assignment.
pub fn assignment(b: &Bytes) -> Vec<(String, Vec<i32>)> {
    use kafka_protocol::protocol::Decodable;
    let mut buf = b.clone();
    if buf.len() < 2 {
        return vec![];
    }
    let v = i16::from_be_bytes([buf[0], buf[1]]);
    let _ = bytes::Buf::get_i16(&mut buf);
    match ConsumerProtocolAssignment::decode(&mut buf, v.clamp(0, 3)) {
        Ok(a) => a.assigned_partitions.into_iter().map(|tp| (tp.topic.0.to_string(), tp.partitions)).collect(),
        Err(_) => vec![],
    }
}

/// Error codes as their Kafka names (with a plain-words hint for the common ones).
pub fn err_name(code: i16) -> String {
    let s = match code {
        3 => "UNKNOWN_TOPIC_OR_PARTITION: no such topic or partition",
        7 => "REQUEST_TIMED_OUT",
        15 => "COORDINATOR_NOT_AVAILABLE: the group coordinator is starting, try again",
        16 => "NOT_COORDINATOR: try again",
        25 => "UNKNOWN_MEMBER_ID: the group has active members; stop its consumers first",
        29 => "TOPIC_AUTHORIZATION_FAILED: this user may not do that on the topic (ACL)",
        30 => "GROUP_AUTHORIZATION_FAILED: this user may not do that on the group (ACL)",
        31 => "CLUSTER_AUTHORIZATION_FAILED: this user may not do that on the cluster (ACL)",
        35 => "UNSUPPORTED_VERSION",
        36 => "TOPIC_ALREADY_EXISTS",
        37 => "INVALID_PARTITIONS: a topic's partition count can only grow",
        38 => "INVALID_REPLICATION_FACTOR",
        40 => "INVALID_CONFIG",
        42 => "INVALID_REQUEST",
        54 => "SECURITY_DISABLED: the cluster has no authorizer, so ACLs are not enforced",
        69 => "GROUP_ID_NOT_FOUND",
        44 => "POLICY_VIOLATION",
        86 => "GROUP_SUBSCRIBED_TO_TOPIC: members of the group still read this topic",
        _ => "",
    };
    if s.is_empty() { format!("broker error {code}") } else { s.to_string() }
}

#[cfg(test)]
mod tests {
    use super::*;
    use kafka_protocol::indexmap::IndexMap;
    use kafka_protocol::protocol::StrBytes;

    fn rec(off: i64, key: &str, value: &str) -> Record {
        let mut headers = IndexMap::new();
        headers.insert(StrBytes::from_static_str("trace"), Some(Bytes::from_static(b"abc-123")));
        Record {
            transactional: false,
            control: false,
            delete_horizon: false,
            partition_leader_epoch: -1,
            producer_id: -1,
            producer_epoch: -1,
            timestamp_type: kafka_protocol::records::TimestampType::Creation,
            offset: off,
            sequence: -1,
            timestamp: 1000 + off,
            key: Some(Bytes::from(key.to_string())),
            value: Some(Bytes::from(value.to_string())),
            headers,
        }
    }

    fn q(kv: &[(&str, &str)]) -> HashMap<String, String> {
        kv.iter().map(|(k, v)| (k.to_string(), v.to_string())).collect()
    }

    #[test]
    fn filters() {
        let r = rec(1, "order-7", r#"{"status": "PAID", "total": 499, "items": [{"sku": "A1"}]}"#);
        let m = |kv: &[(&str, &str)]| Filter::from_query(&q(kv)).unwrap().matches(&r);
        assert!(m(&[]));
        assert!(m(&[("q", "paid")]));
        assert!(m(&[("q", "ORDER"), ("in", "key")]));
        assert!(!m(&[("q", "order"), ("in", "value")]));
        assert!(m(&[("q", "abc-1"), ("in", "headers")]));
        assert!(m(&[("q", "trace"), ("in", "headers")]));
        assert!(m(&[("path", "status"), ("eq", "PAID")]));
        assert!(m(&[("path", "$.total"), ("eq", "499")]));
        assert!(!m(&[("path", "total"), ("eq", "500")]));
        assert!(m(&[("path", "items.0.sku"), ("eq", "A1")]));
        assert!(m(&[("path", "items.0.sku")]));
        assert!(!m(&[("path", "missing")]));
        assert!(m(&[("until", "1001")]));
        assert!(!m(&[("until", "1000")]));
        assert!(Filter::from_query(&q(&[("in", "nope")])).is_err());
        assert!(!Filter::from_query(&q(&[])).unwrap().active());
    }

    #[test]
    fn delete_records_and_reassign_bodies() {
        let parts = [0, 1, 2];
        assert_eq!(delete_records_spec(&json!({}), &parts).unwrap(), vec![(0, -1), (1, -1), (2, -1)]);
        assert_eq!(delete_records_spec(&json!({"partition": 1, "offset": 600}), &parts).unwrap(), vec![(1, 600)]);
        assert_eq!(delete_records_spec(&json!({"offset": 5}), &parts).unwrap().len(), 3);
        for bad in [json!({"partition": 9}), json!({"offset": -2}), json!({"offset": "5"}), json!({"partition": "x"})] {
            assert!(delete_records_spec(&bad, &parts).is_err(), "{bad}");
        }
        let r = reassign_request("t", &json!({"partition": 0, "replicas": [2, 3]})).unwrap();
        let p = &r.topics[0].partitions[0];
        assert_eq!(p.replicas.as_ref().unwrap().iter().map(|b| b.0).collect::<Vec<_>>(), vec![2, 3]);
        assert!(
            reassign_request("t", &json!({"partition": 0, "replicas": null})).unwrap().topics[0].partitions[0]
                .replicas
                .is_none()
        );
        for bad in [
            json!({"replicas": [1]}),
            json!({"partition": 0, "replicas": [1, 1]}),
            json!({"partition": 0, "replicas": []}),
            json!({"partition": 0, "replicas": ["a"]}),
            json!({"partition": 0, "replicas": 3}),
        ] {
            assert!(reassign_request("t", &bad).is_err(), "{bad}");
        }
    }

    #[tokio::test]
    async fn scan_without_filter_reads_every_partition() {
        let logs: Vec<Vec<Record>> = (0..3).map(|_| (0..10).map(|i| rec(i, "k", "v")).collect()).collect();
        for from in ["latest", "earliest"] {
            let o = ScanOpts::from_query(&q(&[("limit", "4"), ("from", from)])).unwrap();
            let starts = (0..3).map(|p| (p, if o.newest_first { o.latest_start(0, 10, 3) } else { 0 }, 10)).collect();
            let v = scan("t", starts, &o, &Masker::default(), |p, at| {
                let v: Vec<Record> = logs[p as usize].iter().filter(|r| r.offset >= at).cloned().collect();
                Box::pin(async move { Ok(v) })
            })
            .await
            .unwrap();
            let parts: std::collections::BTreeSet<i64> =
                v["records"].as_array().unwrap().iter().map(|r| r["partition"].as_i64().unwrap()).collect();
            assert_eq!(parts.len(), 3, "{from}: {v}");
            assert_eq!(v["count"], 4, "{from}");
        }
    }

    #[tokio::test]
    async fn scan_latest_keeps_newest_matches() {
        let o = ScanOpts::from_query(&q(&[("limit", "2"), ("q", "hit")])).unwrap();
        assert!(o.newest_first);
        let log: Vec<Record> = (0..10).map(|i| rec(i, "k", if i % 3 == 0 { "hit" } else { "miss" })).collect();
        let start = o.latest_start(0, 10, 1);
        let v = scan("t", vec![(0, start, 10)], &o, &Masker::default(), |_, at| {
            let v: Vec<Record> = log.iter().filter(|r| r.offset >= at).take(4).cloned().collect();
            Box::pin(async move { Ok(v) })
        })
        .await
        .unwrap();
        let offs: Vec<i64> = v["records"].as_array().unwrap().iter().map(|r| r["offset"].as_i64().unwrap()).collect();
        assert_eq!(offs, vec![9, 6]);
        assert_eq!(v["scanned"], 10);
        assert_eq!(v["next"]["0"], 10);
        // Oldest first stops after `limit` matches.
        let o = ScanOpts::from_query(&q(&[("limit", "2"), ("q", "hit"), ("from", "earliest")])).unwrap();
        let v = scan("t", vec![(0, 0, 10)], &o, &Masker::default(), |_, at| {
            let v: Vec<Record> = log.iter().filter(|r| r.offset >= at).take(4).cloned().collect();
            Box::pin(async move { Ok(v) })
        })
        .await
        .unwrap();
        let offs: Vec<i64> = v["records"].as_array().unwrap().iter().map(|r| r["offset"].as_i64().unwrap()).collect();
        assert_eq!(offs, vec![0, 3]);
        assert_eq!(v["next"]["0"], 4);
    }

    #[test]
    fn reset_planning_matches_kafka() {
        let t = |to: ResetTo, cur: Option<i64>, by: Option<i64>| reset_target(&to, cur, 10, 100, by);
        assert_eq!(t(ResetTo::Earliest, Some(50), None).unwrap(), 10);
        assert_eq!(t(ResetTo::Latest, Some(50), None).unwrap(), 100);
        assert_eq!(t(ResetTo::Offset(5), None, None).unwrap(), 10); // below log start: clamped
        assert_eq!(t(ResetTo::Offset(500), None, None).unwrap(), 100); // past the end: clamped
        assert_eq!(t(ResetTo::Offset(42), None, None).unwrap(), 42);
        assert_eq!(t(ResetTo::Shift(-20), Some(50), None).unwrap(), 30);
        assert_eq!(t(ResetTo::Shift(-200), Some(50), None).unwrap(), 10);
        assert!(t(ResetTo::Shift(1), None, None).is_err());
        assert_eq!(t(ResetTo::Time(0), Some(50), Some(70)).unwrap(), 70);
        assert_eq!(t(ResetTo::Time(0), Some(50), Some(-1)).unwrap(), 100); // no offset at that time: log end
        assert!(check_resettable("g", "Empty").is_ok());
        assert!(check_resettable("g", "Dead").is_ok());
        assert!(check_resettable("g", "Stable").unwrap_err().to_string().contains("Stable"));
        assert_eq!(ResetTo::parse(&json!({"to": "shift", "by": "-5"})).unwrap(), ResetTo::Shift(-5));
        assert_eq!(ResetTo::parse(&json!({"to": "time", "at": 123})).unwrap(), ResetTo::Time(123));
        assert!(ResetTo::parse(&json!({"to": "offset"})).is_err());
        let row = plan_row("t", 0, Some(50), 10, 100, 30);
        assert_eq!(
            (row["lag_before"].as_i64(), row["lag_after"].as_i64(), row["moves"].as_i64()),
            (Some(50), Some(70), Some(-20))
        );
    }

    #[test]
    fn config_validation() {
        assert!(validate_config("retention.ms", "-1").is_ok());
        assert!(validate_config("retention.ms", "7d").is_err());
        assert!(validate_config("cleanup.policy", "compact,delete").is_ok());
        assert!(validate_config("cleanup.policy", "keep").is_err());
        assert!(validate_config("min.cleanable.dirty.ratio", "0.5").is_ok());
        assert!(validate_config("min.cleanable.dirty.ratio", "2").is_err());
        assert!(validate_config("segment.ms", "-5").is_err());
        assert!(validate_config("message.timestamp.type", "LogAppendTime").is_ok());
        assert!(validate_config("Bad Name", "1").is_err());
        assert!(validate_config("some.future.flag", "anything").is_ok());
    }

    #[test]
    fn cluster_kind() {
        assert_eq!(detect_kind(Some("vayumq")), "vayumq");
        assert_eq!(detect_kind(Some("redpanda.4f9c1a2e-0000-4a7e-9d1b-0123456789ab")), "redpanda");
        assert_eq!(detect_kind(Some("MkU3OEVBNTcwNTJENDM2Qk")), "kafka");
        assert_eq!(detect_kind(None), "kafka");
        assert_eq!(kind_label("redpanda"), "Redpanda");
    }

    #[test]
    fn render_cuts() {
        assert_eq!(render(b"hi", 10), json!({"text": "hi", "size": 2}));
        assert_eq!(render(&[0xff, 0, 1], 10), json!({"b64": "/wAB", "size": 3}));
        assert_eq!(render(b"hello world", 5), json!({"text": "hello", "size": 11, "cut": true}));
    }
}
