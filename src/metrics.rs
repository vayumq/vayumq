// SPDX-License-Identifier: AGPL-3.0-only
// Copyright (c) 2026 Cubiconix Technologies Private Limited

//! Prometheus `/metrics` and lock-free counters for the console. Kafka's BrokerTopicStats and
//! RequestMetrics correspond to the traffic and request counters; partition health follows
//! Partition, ReplicaManager and ControllerMetadataMetrics. Consumer lag follows
//! ConsumerGroupCommand, reading committed offsets and the leaders' consumer-visible end offsets.
//! Traffic updates are per batch, and process counters survive topic deletion.

use std::collections::{BTreeMap, BTreeSet};
use std::fmt::Write;
use std::io;
use std::sync::Arc;
use std::sync::atomic::{AtomicI64, AtomicU64, Ordering::Relaxed};
use std::time::{Duration, Instant};

use futures_util::stream::{self, StreamExt};
use kafka_protocol::messages::ApiKey;
use serde::{Deserialize, Serialize};
use uuid::Uuid;

use crate::cluster::{Cluster, Meta, NO_LEADER, OFFSETS_TOPIC, partition_leader, rpc};
use crate::server::Broker;
use crate::{cdc, data, schedule};

/// Saturate even long-lived byte counters. The listener updates only atomics.
pub fn add(counter: &AtomicU64, n: u64) {
    counter.update(Relaxed, Relaxed, |value| value.saturating_add(n));
}

#[derive(Default)]
pub struct Rates {
    pub in_msgs: AtomicU64,
    pub in_bytes: AtomicU64,
    pub out_msgs: AtomicU64,
    pub out_bytes: AtomicU64,
}

impl Rates {
    pub const fn new() -> Rates {
        Rates {
            in_msgs: AtomicU64::new(0),
            in_bytes: AtomicU64::new(0),
            out_msgs: AtomicU64::new(0),
            out_bytes: AtomicU64::new(0),
        }
    }
    pub fn add_in(&self, msgs: u64, bytes: u64) {
        add(&self.in_msgs, msgs);
        add(&self.in_bytes, bytes);
    }
    pub fn add_out(&self, msgs: u64, bytes: u64) {
        add(&self.out_msgs, msgs);
        add(&self.out_bytes, bytes);
    }
    /// [in msgs, in bytes, out msgs, out bytes]
    pub fn get(&self) -> [u64; 4] {
        [&self.in_msgs, &self.in_bytes, &self.out_msgs, &self.out_bytes].map(|a| a.load(Relaxed))
    }
}

pub static REGISTRY_SCHEMAS: AtomicU64 = AtomicU64::new(0);
pub static REGISTRY_SUBJECTS: AtomicU64 = AtomicU64::new(0);
pub static REGISTRY_ERRORS: AtomicU64 = AtomicU64::new(0);
pub static PROXY_REQUESTS: AtomicU64 = AtomicU64::new(0);
pub static PROXY_ERRORS: AtomicU64 = AtomicU64::new(0);
pub static PROXY_RECORDS_IN: AtomicU64 = AtomicU64::new(0);
pub static PROXY_RECORDS_OUT: AtomicU64 = AtomicU64::new(0);
pub static AUDIT_EVENTS_DROPPED_TOTAL: AtomicU64 = AtomicU64::new(0);
pub static TOTAL: Rates = Rates::new();
pub static CONNECTIONS: AtomicI64 = AtomicI64::new(0);
pub static CONNECTIONS_TOTAL: AtomicU64 = AtomicU64::new(0);
pub static LEASE_EXPIRED: AtomicU64 = AtomicU64::new(0);
pub static PRODUCE_LATENCY: Histogram = Histogram::new();

// RequestMetrics.TotalTimeMs: from receipt of a full frame through response send (or error).
// Limit: fixed buckets keep the series count per API small; +Inf also counts requests over 60 s.
const REQUEST_US: [u64; 13] = [
    1_000, 2_500, 5_000, 10_000, 25_000, 50_000, 100_000, 250_000, 500_000, 1_000_000, 5_000_000, 30_000_000,
    60_000_000,
];
const API_SLOTS: usize = ApiKey::DeleteShareGroupOffsets as usize + 1;
static REQUESTS: [RequestStats; API_SLOTS] = [const { RequestStats::new() }; API_SLOTS];

struct RequestStats {
    buckets: [AtomicU64; REQUEST_US.len() + 1],
    sum_us: AtomicU64,
}

impl RequestStats {
    const fn new() -> Self {
        Self { buckets: [const { AtomicU64::new(0) }; REQUEST_US.len() + 1], sum_us: AtomicU64::new(0) }
    }

    fn record(&self, elapsed: Duration) {
        let us = elapsed.as_nanos().div_ceil(1000).min(u64::MAX as u128) as u64;
        add(&self.buckets[REQUEST_US.partition_point(|&bound| bound < us)], 1);
        add(&self.sum_us, us);
    }
}

/// Ends when the listener sends the response or drops the request on a connection failure.
pub struct RequestTimer {
    stats: &'static RequestStats,
    start: Instant,
}

impl RequestTimer {
    pub fn start(key: i16) -> Option<Self> {
        let api = ApiKey::try_from(key).ok()?;
        Some(Self { stats: REQUESTS.get(api as usize)?, start: Instant::now() })
    }
}

impl Drop for RequestTimer {
    fn drop(&mut self) {
        self.stats.record(self.start.elapsed());
    }
}

/// Log-linear histogram of microseconds: 4 sub-buckets per power of two (<= 25% error),
/// like a tiny HdrHistogram. 128 buckets reach ~2^33 us; larger values land in the last.
pub const BUCKETS: usize = 128;

pub struct Histogram {
    counts: [AtomicU64; BUCKETS],
    sum_us: AtomicU64,
}

impl Histogram {
    pub const fn new() -> Histogram {
        Histogram { counts: [const { AtomicU64::new(0) }; BUCKETS], sum_us: AtomicU64::new(0) }
    }
    pub fn record(&self, d: Duration) {
        let us = d.as_micros().min(u64::MAX as u128) as u64;
        add(&self.counts[bucket(us)], 1);
        add(&self.sum_us, us);
    }
    pub fn snapshot(&self) -> ([u64; BUCKETS], u64) {
        (std::array::from_fn(|i| self.counts[i].load(Relaxed)), self.sum_us.load(Relaxed))
    }
}

pub fn bucket(us: u64) -> usize {
    if us < 4 {
        return us as usize;
    }
    let e = 63 - us.leading_zeros() as usize; // >= 2
    ((e - 1) * 4 + ((us >> (e - 2)) & 3) as usize).min(BUCKETS - 1)
}

/// Exclusive upper bound of bucket `i` in microseconds.
pub fn upper(i: usize) -> u64 {
    if i < 4 {
        return i as u64 + 1;
    }
    let (e, sub) = (i / 4 + 1, (i % 4) as u64);
    (5 + sub) << (e - 2)
}

/// Quantile `q` (0..1) in microseconds of the counts in `c`, interpolated inside the bucket.
pub fn quantile(c: &[u64; BUCKETS], q: f64) -> Option<f64> {
    let n: u64 = c.iter().sum();
    if n == 0 {
        return None;
    }
    let rank = (q * n as f64).max(1.0);
    let mut seen = 0u64;
    for (i, &k) in c.iter().enumerate() {
        if k > 0 && (seen + k) as f64 >= rank {
            let lo = if i == 0 { 0 } else { upper(i - 1) } as f64;
            return Some(lo + (upper(i) as f64 - lo) * (rank - seen as f64) / k as f64);
        }
        seen += k;
    }
    None
}

fn label(value: &str) -> String {
    value.replace('\\', "\\\\").replace('"', "\\\"").replace('\n', "\\n")
}

fn family(s: &mut String, name: &str, kind: &str, help: &str, rows: Vec<(String, String)>) {
    let _ = writeln!(s, "# HELP {name} {help}\n# TYPE {name} {kind}");
    for (labels, v) in rows {
        let _ = writeln!(s, "{name}{labels} {v}");
    }
}

fn write_requests(s: &mut String, requests: &[RequestStats]) {
    let mut totals = Vec::new();
    let mut durations = Vec::new();
    for (key, stats) in requests.iter().enumerate() {
        let counts = stats.buckets.each_ref().map(|n| n.load(Relaxed));
        let count = counts.into_iter().fold(0u64, u64::saturating_add);
        if count == 0 {
            continue;
        }
        let api = ApiKey::try_from(key as i16).expect("invariant: only known API slots are recorded");
        let labels = format!("api=\"{api:?}\"");
        totals.push((format!("{{{labels}}}"), count.to_string()));
        let mut cum = 0u64;
        for (bound, n) in REQUEST_US.iter().zip(counts) {
            cum = cum.saturating_add(n);
            durations.push((format!("_bucket{{{labels},le=\"{}\"}}", *bound as f64 / 1e6), cum.to_string()));
        }
        durations.push((format!("_bucket{{{labels},le=\"+Inf\"}}"), count.to_string()));
        durations.push((format!("_sum{{{labels}}}"), (stats.sum_us.load(Relaxed) as f64 / 1e6).to_string()));
        durations.push((format!("_count{{{labels}}}"), count.to_string()));
    }
    family(s, "vayu_requests_total", "counter", "Completed or dropped Kafka client request frames by API.", totals);
    family(
        s,
        "vayu_request_latency_seconds",
        "histogram",
        "Kafka client request time from frame receipt to response send or drop.",
        durations,
    );
}

// Limit: examine the first 4096 committed group/topic/partition tuples per scrape, ordered by
// group, topic and partition. If more are needed, add opt-in group filters before raising the cap.
pub const LAG_LIMIT: usize = 4096;
const LAG_RPC_TIMEOUT: Duration = Duration::from_secs(1);

pub struct LagOffset {
    pub group: String,
    pub topic: String,
    pub partition: i32,
    pub id: Uuid,
    pub committed: i64,
}

#[derive(Serialize, Deserialize)]
struct LagPartition {
    topic: String,
    partition: i32,
    id: Uuid,
    epoch: i32,
}

fn leader(meta: &Meta, topic: &str, partition: i32, id: Uuid) -> Option<(i32, i32)> {
    let (topic_id, node, epoch) = partition_leader(meta, topic, partition)?;
    (topic_id == id).then_some((node, epoch))
}

/// The `__consumer_offsets` partitions this node coordinates, with the leader epochs they were
/// loaded in, when each is still led here in `m` and its high watermark is known. None otherwise,
/// or when it coordinates none: each node exports the lag of the groups it coordinates.
fn coordinator(b: &Broker, m: &Meta) -> Option<Coordinated> {
    let id = m.topics.get(OFFSETS_TOPIC)?.id;
    let loaded: BTreeMap<i32, i32> = b.groups.loaded().into_iter().collect();
    if loaded.is_empty() {
        return None;
    }
    for (&p, &epoch) in &loaded {
        if leader(m, OFFSETS_TOPIC, p, id)? != (b.node_id, epoch) {
            return None;
        }
        b.store.lag_end(OFFSETS_TOPIC, p, id, Some(epoch))?;
    }
    Some((id, loaded))
}

/// The offsets topic id and its partitions coordinated here, with their leader epochs.
type Coordinated = (Uuid, BTreeMap<i32, i32>);

fn decode_lag_request(body: &[u8]) -> io::Result<Vec<LagPartition>> {
    // Limit: 2 MiB covers LAG_LIMIT max-length topic names and keeps decoding bounded.
    if body.len() > 2 << 20 {
        return Err(io::Error::other("lag offsets request exceeds 2 MiB"));
    }
    let parts: Vec<LagPartition> = serde_json::from_slice(body)?;
    if parts.len() > LAG_LIMIT {
        return Err(io::Error::other("lag offsets request exceeds partition limit"));
    }
    Ok(parts)
}

pub fn serve_lag_ends(b: &Broker, body: &[u8]) -> io::Result<Vec<u8>> {
    let parts = decode_lag_request(body)?;
    let (_, meta) = b
        .cluster
        .as_ref()
        .and_then(|c| c.metrics_image())
        .ok_or_else(|| io::Error::other("metadata has not caught up for lag offsets request"))?;
    let ends: Vec<_> = parts
        .iter()
        .map(|p| {
            let end = b.store.lag_end(&p.topic, p.partition, p.id, Some(p.epoch))?;
            (leader(&meta, &p.topic, p.partition, p.id) == Some((b.node_id, p.epoch))).then_some(end)
        })
        .collect();
    Ok(serde_json::to_vec(&ends)?)
}

async fn peer_lag_ends(c: &Cluster, node: i32, parts: &[LagPartition]) -> io::Result<Vec<Option<i64>>> {
    let addr = c.addr_of(node).ok_or_else(|| io::Error::other("no internal address"))?;
    let body = serde_json::to_vec(parts)?;
    let reply = rpc::Conn::new(addr).call(rpc::LAG_ENDS, &body, LAG_RPC_TIMEOUT).await?;
    decode_lag_reply(&reply, parts.len())
}

fn decode_lag_reply(reply: &[u8], expected: usize) -> io::Result<Vec<Option<i64>>> {
    let ends: Vec<Option<i64>> = serde_json::from_slice(reply)?;
    if ends.len() != expected {
        return Err(io::Error::other("unexpected lag offsets reply length"));
    }
    Ok(ends)
}

#[derive(Default)]
struct RemoteLag {
    coordinator: Option<Coordinated>,
    incomplete: bool,
    // Topic ID and partition -> broker, leader epoch and high watermark.
    ends: BTreeMap<(Uuid, i32), (i32, i32, i64)>,
}

impl RemoteLag {
    fn end(&self, id: Uuid, partition: i32, leader: (i32, i32)) -> Option<i64> {
        let &(node, epoch, hw) = self.ends.get(&(id, partition))?;
        ((node, epoch) == leader).then_some(hw)
    }
}

fn lag_targets(b: &Broker, m: &Meta) -> BTreeMap<i32, Vec<LagPartition>> {
    let mut by_leader = BTreeMap::<_, Vec<_>>::new();
    let mut seen = BTreeSet::new();
    for o in b.groups.offsets().lag_offsets().0 {
        if seen.insert((o.topic.clone(), o.id, o.partition))
            && let Some((node, epoch)) = leader(m, &o.topic, o.partition, o.id)
            && node != b.node_id
        {
            by_leader.entry(node).or_default().push(LagPartition {
                topic: o.topic,
                partition: o.partition,
                id: o.id,
                epoch,
            });
        }
    }
    by_leader
}

async fn remote_lag(b: &Arc<Broker>, c: &Arc<Cluster>) -> io::Result<RemoteLag> {
    let broker = b.clone();
    let cluster = c.clone();
    let plan = tokio::task::spawn_blocking(move || {
        let (_, meta) = cluster.metrics_image()?;
        let owner = coordinator(&broker, &meta)?;
        Some((owner, lag_targets(&broker, &meta)))
    })
    .await?;
    let Some((owner, targets)) = plan else { return Ok(RemoteLag::default()) };
    let mut lag = RemoteLag { coordinator: Some(owner), ..Default::default() };
    // Limit: at most 16 peer sockets per scrape and one second for the entire fan-out.
    // One batch per leader. No group IDs or commits go over the wire.
    let deadline = tokio::time::Instant::now() + LAG_RPC_TIMEOUT;
    let mut pending = stream::iter(targets)
        .map(|(node, parts)| async move {
            let result = peer_lag_ends(c, node, &parts).await;
            (node, parts, result)
        })
        .buffer_unordered(16);
    loop {
        let (node, parts, result) = match tokio::time::timeout_at(deadline, pending.next()).await {
            Ok(Some(batch)) => batch,
            Ok(None) => break,
            Err(_) => {
                lag.incomplete = true;
                break;
            }
        };
        match result {
            Ok(ends) => {
                for (p, end) in parts.into_iter().zip(ends) {
                    if let Some(end) = end.filter(|end| *end >= 0) {
                        lag.ends.insert((p.id, p.partition), (node, p.epoch, end));
                    }
                }
            }
            Err(e) => {
                lag.incomplete = true;
                let first = &parts[0]; // a leader is queued only for a nonempty batch
                tracing::debug!(
                    "lag scrape: node {node} could not return high watermarks (starting at {}-{}): {e}",
                    first.topic,
                    first.partition
                );
            }
        }
    }
    Ok(lag)
}

fn consumer_lag(b: &Broker, meta: Option<&Meta>, remote: RemoteLag) -> Option<(Vec<(String, String)>, bool)> {
    // Re-read commits and leadership after the RPCs. A group or topic may have been deleted,
    // or either the offsets coordinator or the data leader may have changed in flight.
    if let Some(m) = meta
        && Some(coordinator(b, m)?) != remote.coordinator
    {
        return None;
    }
    let (offsets, truncated) = b.groups.offsets().lag_offsets();
    let mut ends = BTreeMap::new();
    let rows = offsets
        .into_iter()
        .filter_map(|o| {
            let key = (o.topic.clone(), o.id, o.partition);
            let end = *ends.entry(key).or_insert_with(|| {
                let mut expected = None;
                if let Some(m) = meta {
                    let (node, epoch) = leader(m, &o.topic, o.partition, o.id)?;
                    if node != b.node_id {
                        return remote.end(o.id, o.partition, (node, epoch));
                    }
                    expected = Some(epoch);
                }
                b.store.lag_end(&o.topic, o.partition, o.id, expected)
            });
            let labels = format!(
                "{{group=\"{}\",topic=\"{}\",partition=\"{}\"}}",
                label(&o.group),
                label(&o.topic),
                o.partition
            );
            Some((labels, (end? - o.committed).max(0).to_string()))
        })
        .collect();
    Some((rows, truncated || remote.incomplete))
}

// Limit: publish detail for the first 10,000 topics and partitions in name order and
// 256 connectors. Keep broker/cluster totals complete. Add scrape filters for larger fleets.
const DETAIL_LIMIT: usize = 10_000;
const CONNECTOR_LIMIT: usize = 256;

fn connector_lag(statuses: &BTreeMap<String, cdc::Status>) -> (Vec<(String, u64)>, bool) {
    let mut truncated = statuses.len() > CONNECTOR_LIMIT;
    let mut rows = Vec::new();
    for (name, status) in statuses.iter().take(CONNECTOR_LIMIT) {
        if name.len() > 50 {
            truncated = true;
        } else if status.state == "streaming"
            && let Some(lag) = status.lag_bytes
        {
            rows.push((name.clone(), lag));
        }
    }
    (rows, truncated)
}

#[derive(Default)]
struct Replication {
    leaders: usize,
    controller: bool,
    offline: usize,
    under_replicated: usize,
    partitions: Vec<(String, Vec<(bool, bool)>)>,
    shown: usize,
    truncated: bool,
    shrinks: u64,
    expands: u64,
}

impl Replication {
    fn topic(&mut self, name: &str, parts: impl Iterator<Item = (bool, bool, bool)>) {
        let mut detail = Vec::new();
        for (leader, urp, offline) in parts {
            self.leaders += usize::from(leader);
            if self.controller {
                self.offline += usize::from(offline);
                self.under_replicated += usize::from(urp);
                if self.shown < DETAIL_LIMIT {
                    detail.push((urp, offline));
                    self.shown += 1;
                } else {
                    self.truncated = true;
                }
            }
        }
        if !detail.is_empty() {
            self.partitions.push((name.to_string(), detail));
        }
    }
}

fn cluster_replication(meta: &Meta, node: i32, controller: bool) -> Replication {
    let mut r = Replication {
        controller,
        shrinks: meta.isr_changes.shrinks,
        expands: meta.isr_changes.expands,
        ..Default::default()
    };
    for (name, t) in &meta.topics {
        r.topic(name, t.parts.iter().map(|p| (p.leader == node, p.under_replicated(), p.leader == NO_LEADER)));
    }
    r
}

pub async fn prometheus(b: &Arc<Broker>, uptime: Duration, data_dir_bytes: u64) -> io::Result<String> {
    let remote = match &b.cluster {
        Some(c) => remote_lag(b, c).await?,
        None => RemoteLag::default(),
    };
    // Filesystem statistics, log snapshots and text formatting stay off the listener workers.
    let b = b.clone();
    Ok(tokio::task::spawn_blocking(move || render(&b, uptime, data_dir_bytes, remote)).await?)
}

fn write_broker(s: &mut String, b: &Broker, uptime: Duration, data_dir_bytes: u64) {
    let t = TOTAL.get();

    family(
        s,
        "vayu_up",
        "gauge",
        "1 while the broker runs.",
        vec![(format!("{{version=\"{}\"}}", env!("CARGO_PKG_VERSION")), "1".into())],
    );
    family(
        s,
        "vayu_uptime_seconds",
        "gauge",
        "Seconds since the broker started.",
        vec![(String::new(), uptime.as_secs().to_string())],
    );
    for (i, (name, help)) in [
        ("vayu_messages_in_total", "Records appended by produce requests."),
        ("vayu_bytes_in_total", "Record batch bytes appended by produce requests."),
        ("vayu_messages_out_total", "Records sent in fetch responses to clients."),
        ("vayu_bytes_out_total", "Record batch bytes sent in fetch responses to clients."),
    ]
    .into_iter()
    .enumerate()
    {
        family(s, name, "counter", help, vec![(String::new(), t[i].to_string())]);
    }
    family(
        s,
        "vayu_connections",
        "gauge",
        "Open Kafka client connections.",
        vec![(String::new(), CONNECTIONS.load(Relaxed).to_string())],
    );
    family(
        s,
        "vayu_connections_total",
        "counter",
        "Kafka client connections accepted.",
        vec![(String::new(), CONNECTIONS_TOTAL.load(Relaxed).to_string())],
    );
    for (name, kind, help, counter) in [
        ("vayu_schema_registry_schemas", "gauge", "Distinct schema IDs retained by the registry.", &REGISTRY_SCHEMAS),
        ("vayu_schema_registry_subjects", "gauge", "Subjects with live schema versions.", &REGISTRY_SUBJECTS),
        (
            "vayu_schema_registry_request_errors_total",
            "counter",
            "Schema Registry requests returning an error.",
            &REGISTRY_ERRORS,
        ),
        ("vayu_http_proxy_requests_total", "counter", "HTTP Proxy requests.", &PROXY_REQUESTS),
        ("vayu_http_proxy_request_errors_total", "counter", "HTTP Proxy requests returning an error.", &PROXY_ERRORS),
        (
            "vayu_http_proxy_records_produced_total",
            "counter",
            "Records produced through the HTTP Proxy.",
            &PROXY_RECORDS_IN,
        ),
        (
            "vayu_http_proxy_records_consumed_total",
            "counter",
            "Records returned to HTTP Proxy consumers.",
            &PROXY_RECORDS_OUT,
        ),
    ] {
        family(s, name, kind, help, vec![(String::new(), counter.load(Relaxed).to_string())]);
    }
    family(
        s,
        "vayu_audit_events_dropped_total",
        "counter",
        "Audit events lost to queue pressure or sink errors.",
        vec![(String::new(), AUDIT_EVENTS_DROPPED_TOTAL.load(Relaxed).to_string())],
    );
    family(
        s,
        "vayu_lease_expired_total",
        "counter",
        "Client partition operations refused because the leader lease expired or was revoked.",
        vec![(String::new(), LEASE_EXPIRED.load(Relaxed).to_string())],
    );
    let (c, sum) = PRODUCE_LATENCY.snapshot();
    let mut rows = vec![];
    let mut cum = 0u64;
    for (i, k) in c.iter().enumerate() {
        cum = cum.saturating_add(*k);
        // Report every power of two (each 4th fine bucket ends on one).
        if i % 4 == 3 && i < BUCKETS - 1 {
            rows.push((format!("_bucket{{le=\"{}\"}}", upper(i) as f64 / 1e6), cum.to_string()));
        }
    }
    rows.push(("_bucket{le=\"+Inf\"}".into(), cum.to_string()));
    rows.push(("_sum".into(), (sum as f64 / 1e6).to_string()));
    rows.push(("_count".into(), cum.to_string()));
    family(
        s,
        "vayu_produce_latency_seconds",
        "histogram",
        "Produce request time from decode to durable (fsynced) response.",
        rows,
    );
    family(
        s,
        "vayu_data_dir_bytes",
        "gauge",
        "Bytes under the data directory (refreshed every 10 s).",
        vec![(String::new(), data_dir_bytes.to_string())],
    );
    family(
        s,
        "vayu_disk_free_bytes",
        "gauge",
        "Bytes available to the broker on the data directory filesystem.",
        data::disk::space(b.store.dir()).into_iter().map(|(_, free)| (String::new(), free.to_string())).collect(),
    );
}

fn write_topics(s: &mut String, b: &Broker, meta: Option<&Meta>, replication: &mut Replication) {
    let mut topics = Vec::new();
    for info in b.store.topics() {
        if let Some(m) = meta {
            if topics.len() == DETAIL_LIMIT {
                replication.truncated = true;
                break;
            }
            if m.topics.get(&info.name).is_none_or(|t| t.id != info.id) {
                continue;
            }
        }
        let Some((current, stats)) = b.store.topic_stats(&info.name) else { continue };
        if current.id != info.id {
            continue;
        }
        if meta.is_none() {
            replication.topic(&info.name, stats.iter().map(|p| (!p.offline, false, p.offline)));
        }
        if topics.len() == DETAIL_LIMIT {
            replication.truncated = true;
            continue;
        }
        let mut traffic = [0u64; 4];
        let mut bytes = 0u64;
        let mut messages = 0i64;
        for p in &stats {
            for (total, n) in traffic.iter_mut().zip(p.rates) {
                *total = total.saturating_add(n);
            }
            bytes = bytes.saturating_add(p.bytes);
            messages = messages.saturating_add((p.end - p.start).max(0));
        }
        let name = label(&info.name);
        // A recreated topic has a different counter identity. No tombstone map is needed.
        let counters = format!("{{topic=\"{name}\",topic_id=\"{}\"}}", info.id);
        let gauges = format!("{{topic=\"{name}\"}}");
        topics.push((counters, traffic, gauges, [stats.len() as u64, bytes, messages as u64]));
    }
    for (i, (name, help)) in [
        ("vayu_topic_messages_in_total", "Records appended per topic incarnation."),
        ("vayu_topic_bytes_in_total", "Bytes appended, per topic."),
        ("vayu_topic_messages_out_total", "Records fetched by clients, per topic."),
        ("vayu_topic_bytes_out_total", "Bytes fetched by clients, per topic."),
    ]
    .into_iter()
    .enumerate()
    {
        family(
            s,
            name,
            "counter",
            help,
            topics.iter().map(|(labels, counts, ..)| (labels.clone(), counts[i].to_string())).collect(),
        );
    }
    for (i, (name, help)) in [
        ("vayu_topic_partitions", "Partitions per topic."),
        ("vayu_topic_log_bytes", "Local log segment bytes per topic."),
        ("vayu_topic_messages", "Local high watermark minus log start, summed over partitions."),
    ]
    .into_iter()
    .enumerate()
    {
        family(
            s,
            name,
            "gauge",
            help,
            topics.iter().map(|(_, _, labels, values)| (labels.clone(), values[i].to_string())).collect(),
        );
    }
}

fn write_replication(s: &mut String, node: i32, r: &Replication) {
    family(
        s,
        "vayu_leader_partitions",
        "gauge",
        "Partitions led by this broker.",
        vec![(format!("{{node_id=\"{}\"}}", node), r.leaders.to_string())],
    );
    family(
        s,
        "vayu_isr_shrinks_total",
        "counter",
        "Applied changes that removed at least one member of a partition ISR.",
        vec![(String::new(), r.shrinks.to_string())],
    );
    family(
        s,
        "vayu_isr_expands_total",
        "counter",
        "Applied changes that added at least one member to a partition ISR.",
        vec![(String::new(), r.expands.to_string())],
    );
    if r.controller {
        for (name, total_name, help, total_help, total, select) in [
            (
                "vayu_partition_under_replicated",
                "vayu_under_replicated_partitions",
                "1 if the partition has a leader and its ISR is smaller than its replication factor.",
                "Partitions that have a leader and whose ISR is smaller than their replication factor.",
                r.under_replicated,
                (|urp, _| urp) as fn(bool, bool) -> bool,
            ),
            (
                "vayu_partition_offline",
                "vayu_offline_partitions",
                "1 if the partition has no leader or its standalone log is offline.",
                "Partitions without a leader, including offline standalone logs.",
                r.offline,
                |_, offline| offline,
            ),
        ] {
            let mut rows = Vec::with_capacity(r.shown);
            for (topic, parts) in &r.partitions {
                let topic = label(topic);
                for (i, &(urp, offline)) in parts.iter().enumerate() {
                    let flag = usize::from(select(urp, offline));
                    rows.push((format!("{{topic=\"{topic}\",partition=\"{i}\"}}"), flag.to_string()));
                }
            }
            family(s, name, "gauge", help, rows);
            family(s, total_name, "gauge", total_help, vec![(String::new(), total.to_string())]);
        }
    }
}

fn write_schedule(s: &mut String, pending: usize) {
    family(
        s,
        "vayu_schedule_pending",
        "gauge",
        "Scheduled records waiting in the in-memory index.",
        vec![(String::new(), pending.to_string())],
    );
    family(
        s,
        "vayu_schedule_delivered_total",
        "counter",
        "Scheduled records delivered to their target topic.",
        vec![(String::new(), schedule::DELIVERED.load(Relaxed).to_string())],
    );
    family(
        s,
        "vayu_schedule_undeliverable_total",
        "counter",
        "Scheduled records skipped because their target topic refused them.",
        vec![(String::new(), schedule::UNDELIVERABLE.load(Relaxed).to_string())],
    );
}

fn write_workers(s: &mut String, node: i32, meta: Option<&Meta>) -> bool {
    // A scrape can see a leadership change before the supervisors stop their old workers.
    let owns =
        |topic, p| meta.is_none_or(|m| partition_leader(m, topic, p).is_some_and(|(_, leader, _)| leader == node));
    let pending = schedule::STATS
        .lock()
        .unwrap()
        .iter()
        .filter(|(p, _)| owns(schedule::TOPIC, **p))
        .map(|(_, stats)| stats.0)
        .reduce(usize::saturating_add);
    if meta.is_none() || pending.is_some() {
        write_schedule(s, pending.unwrap_or_default());
    }
    if !owns(cdc::STATE, 0) {
        return false;
    }
    let (cdc_lag, truncated) = connector_lag(&cdc::STATUS.lock().unwrap());
    family(
        s,
        "vayu_cdc_lag_bytes",
        "gauge",
        "Postgres WAL end minus the connector's confirmed position, in bytes.",
        cdc_lag
            .into_iter()
            .map(|(name, lag)| (format!("{{connector=\"{}\"}}", label(&name)), lag.to_string()))
            .collect(),
    );
    truncated
}

fn write_detail(s: &mut String, b: &Broker, remote: RemoteLag) -> bool {
    let image = b.cluster.as_ref().and_then(|c| c.metrics_image());
    let meta = image.as_ref().map(|(_, m)| m.as_ref());
    let mut r = match &image {
        Some((controller, m)) => cluster_replication(m, b.node_id, *controller == b.node_id),
        None if b.cluster.is_none() => Replication { controller: true, ..Default::default() },
        None => return false,
    };
    write_topics(s, b, meta, &mut r);
    if b.cluster.is_some() {
        // A rolling upgrade can install an older snapshot without the ISR fields.
        // Keep a process-local floor without changing the replicated metadata image.
        static SHRINKS: AtomicU64 = AtomicU64::new(0);
        static EXPANDS: AtomicU64 = AtomicU64::new(0);
        r.shrinks = r.shrinks.max(SHRINKS.fetch_max(r.shrinks, Relaxed));
        r.expands = r.expands.max(EXPANDS.fetch_max(r.expands, Relaxed));
    }
    write_replication(s, b.node_id, &r);
    family(
        s,
        "vayu_broker_maintenance",
        "gauge",
        "1 if this broker is in maintenance.",
        vec![(
            format!("{{node=\"{}\"}}", b.node_id),
            u8::from(meta.is_some_and(|m| m.maintenance == Some(b.node_id))).to_string(),
        )],
    );
    if let Some((rows, truncated)) = consumer_lag(b, meta, remote) {
        family(
            s,
            "vayu_consumer_group_lag",
            "gauge",
            "Consumer-visible end offset minus committed offset, floored at zero.",
            rows,
        );
        family(
            s,
            "vayu_consumer_group_lag_truncated",
            "gauge",
            "1 if a limit, peer failure or legacy commit prevented complete lag reporting.",
            vec![(String::new(), usize::from(truncated).to_string())],
        );
    }
    let cdc_truncated = write_workers(s, b.node_id, meta);
    r.truncated || cdc_truncated
}

fn render(b: &Broker, uptime: Duration, data_dir_bytes: u64, remote: RemoteLag) -> String {
    let mut output = String::new();
    let s = &mut output;
    write_broker(s, b, uptime, data_dir_bytes);
    let truncated = write_detail(s, b, remote);
    family(
        s,
        "vayu_metrics_truncated",
        "gauge",
        "1 if the topic, partition or connector detail limit was exceeded.",
        vec![(String::new(), usize::from(truncated).to_string())],
    );
    write_requests(s, &REQUESTS);
    output
}

#[cfg(test)]
mod tests {
    use super::*;

    /// BrokerTopicStats and RequestMetrics are monotonic, including the histogram sum.
    #[test]
    fn counter_saturation() {
        let rates = Rates::new();
        rates.add_in(1, u64::MAX);
        rates.add_out(u64::MAX, 2);
        rates.add_in(3, 1);
        rates.add_out(1, 4);
        assert_eq!(rates.get(), [4, u64::MAX, u64::MAX, 6]);
        let stats = RequestStats::new();
        stats.record(Duration::MAX);
        stats.record(Duration::from_secs(1));
        assert_eq!(stats.sum_us.load(Relaxed), u64::MAX);
        let h = Histogram::new();
        h.record(Duration::MAX);
        h.record(Duration::from_secs(1));
        assert_eq!(h.snapshot().1, u64::MAX);
    }

    #[test]
    fn connector_lag_bounds() {
        let live = cdc::Status { state: "streaming".into(), lag_bytes: Some(0), ..Default::default() };
        let mut statuses: BTreeMap<_, _> = (0..CONNECTOR_LIMIT).map(|i| (i.to_string(), live.clone())).collect();
        let (rows, truncated) = connector_lag(&statuses);
        assert_eq!(rows.len(), CONNECTOR_LIMIT);
        assert!(!truncated);
        statuses.insert("z".into(), live.clone());
        let (rows, truncated) = connector_lag(&statuses);
        assert_eq!(rows.len(), CONNECTOR_LIMIT);
        assert!(truncated);
        assert_eq!(connector_lag(&BTreeMap::from([("x".repeat(51), live)])), (vec![], true));
    }

    #[test]
    fn worker_samples_follow_local_leadership() {
        use crate::cluster::Cmd;

        let mut meta = Meta::default();
        meta.apply(&Cmd::BrokerUp { node: 1, host: "h".into(), port: 9001 }).unwrap();
        for name in [schedule::TOPIC, cdc::STATE] {
            meta.apply(&Cmd::CreateTopic {
                name: name.into(),
                id: Uuid::new_v4(),
                partitions: 1,
                replication_factor: 1,
                configs: BTreeMap::new(),
                assignment: vec![],
            })
            .unwrap();
        }
        // Leave the former workers' samples in place until after both scrapes.
        schedule::STATS.lock().unwrap().insert(0, (3, false, None));
        cdc::STATUS.lock().unwrap().insert(
            "metrics-owner".into(),
            cdc::Status { state: "streaming".into(), lag_bytes: Some(7), ..Default::default() },
        );
        let mut live = String::new();
        write_workers(&mut live, 1, Some(&meta));
        meta.apply(&Cmd::Fence { node: 1 }).unwrap();
        let mut fenced = String::new();
        write_workers(&mut fenced, 1, Some(&meta));
        schedule::STATS.lock().unwrap().remove(&0);
        cdc::STATUS.lock().unwrap().remove("metrics-owner");

        assert!(live.contains("vayu_schedule_pending 3\n"));
        assert!(live.contains("vayu_schedule_delivered_total "));
        assert!(live.contains(r#"vayu_cdc_lag_bytes{connector="metrics-owner"} 7"#));
        assert!(fenced.is_empty(), "{fenced}");
    }

    #[test]
    fn lag_request_bounds() {
        assert!(decode_lag_reply(b"", 0).is_err());
        assert!(decode_lag_reply(b"[]", 1).is_err());
        assert_eq!(decode_lag_reply(b"[1,null]", 2).unwrap(), [Some(1), None]);
        assert!(decode_lag_request(b"").is_err());
        assert!(decode_lag_request(b"[").is_err());
        assert!(decode_lag_request(b"[]").unwrap().is_empty());
        assert!(decode_lag_request(&vec![b' '; (2 << 20) + 1]).is_err());
        let part = LagPartition { topic: "x".repeat(249), partition: i32::MAX, id: Uuid::nil(), epoch: i32::MAX };
        let mut parts = vec![&part; LAG_LIMIT];
        assert_eq!(decode_lag_request(&serde_json::to_vec(&parts).unwrap()).unwrap().len(), LAG_LIMIT);
        parts.push(&part);
        assert!(decode_lag_request(&serde_json::to_vec(&parts).unwrap()).is_err());
    }

    /// GroupMetadataManager.loadGroupsAndOffsets and ConsumerGroupCommand: one lookup
    /// for shared data partitions, and no lag until this coordinator owns the loaded epoch.
    #[tokio::test]
    async fn lag_tracks_coordinator_and_data_epochs() {
        use crate::cluster::Cmd;
        use crate::group::offsets::Committed;
        let mut m = Meta::default();
        for node in [1, 2] {
            m.apply(&Cmd::BrokerUp { node, host: "h".into(), port: 9000 + node }).unwrap();
        }
        for name in [OFFSETS_TOPIC, "t"] {
            m.apply(&Cmd::CreateTopic {
                name: name.into(),
                id: Uuid::new_v4(),
                partitions: 2,
                replication_factor: 2,
                configs: BTreeMap::new(),
                assignment: vec![],
            })
            .unwrap();
        }
        let offsets = &m.topics[OFFSETS_TOPIC];
        let owner = offsets.parts[0].leader;
        let peer = 3 - owner;
        let dir = std::env::temp_dir().join(format!("vayu-lag-{}", Uuid::new_v4()));
        let b = Broker {
            store: data::Store::open(&dir).unwrap(),
            groups: crate::group::Coordinator::open(&dir).unwrap(),
            txn: crate::txn::Coordinator::open(&dir).unwrap(),
            node_id: owner,
            host: "h".into(),
            port: 0,
            default_partitions: 1,
            cluster: None,
        };
        b.store.create_topic_with_id(OFFSETS_TOPIC, offsets.id, 2, &[]).unwrap();
        let state = data::ReplicaState {
            role: data::Role::Leader,
            leader_epoch: 0,
            partition_epoch: 0,
            replicas: vec![owner, peer],
            isr: vec![owner, peer],
        };
        assert!(coordinator(&b, &m).is_none());
        b.groups.set_sink(std::sync::Arc::new(|_, _, _| Box::pin(async { Ok(()) })));
        b.groups.load(0, &[], 0);
        assert!(coordinator(&b, &m).is_none());
        b.store.set_replica_state(OFFSETS_TOPIC, 0, owner, &state).unwrap();
        let epoch = coordinator(&b, &m);
        assert_eq!(epoch, Some((offsets.id, BTreeMap::from([(0, 0)]))));
        let id = m.topics["t"].id;
        let partition = m.topics["t"].parts.iter().position(|p| p.leader == peer).unwrap() as i32;
        for group in ["a", "b"] {
            let value = Committed { offset: 1, leader_epoch: -1, metadata: String::new(), topic_id: Some(id) };
            b.groups.offsets().commit(group, vec![("t".into(), partition, value)]).await.unwrap();
        }
        let targets = lag_targets(&b, &m);
        assert_eq!(targets.len(), 1);
        assert_eq!(targets[&peer].len(), 1);
        let reply = || RemoteLag {
            coordinator: epoch.clone(),
            ends: BTreeMap::from([((id, partition), (peer, 0, 4))]),
            incomplete: false,
        };
        assert!(consumer_lag(&b, Some(&m), RemoteLag::default()).is_none());
        let (rows, partial) = consumer_lag(&b, Some(&m), reply()).unwrap();
        assert!(!partial);
        assert_eq!(rows.len(), 2);
        assert!(rows.iter().all(|(_, n)| n == "3"));
        b.groups.offsets().delete_group("a").await.unwrap();
        let failed = RemoteLag { coordinator: epoch.clone(), incomplete: true, ..Default::default() };
        assert_eq!(consumer_lag(&b, Some(&m), failed), Some((vec![], true)));
        assert_eq!(consumer_lag(&b, Some(&m), reply()).unwrap().0.len(), 1);
        m.apply(&Cmd::Fence { node: peer }).unwrap();
        assert!(lag_targets(&b, &m).is_empty());
        assert!(consumer_lag(&b, Some(&m), reply()).unwrap().0.is_empty());
        b.groups.unload(0);
        assert!(consumer_lag(&b, Some(&m), reply()).is_none());
        b.groups.load(0, &[], 1);
        assert!(coordinator(&b, &m).is_none());
        std::fs::remove_dir_all(dir).unwrap();
    }

    /// Kafka ReplicaManagerTest and PartitionTest: the image after a fence, controller
    /// change, delete and recreation must not report the old assignments or lag replies.
    #[test]
    fn replication_and_lag_follow_the_current_image() {
        use crate::cluster::Cmd;
        let mut meta = Meta::default();
        for node in [1, 2] {
            meta.apply(&Cmd::BrokerUp { node, host: "h".into(), port: 9000 + node }).unwrap();
        }
        let create = |id| Cmd::CreateTopic {
            name: "t".into(),
            id,
            partitions: 1,
            replication_factor: 2,
            configs: BTreeMap::new(),
            assignment: vec![],
        };
        let id = Uuid::new_v4();
        meta.apply(&create(id)).unwrap();
        let (first, epoch) = leader(&meta, "t", 0, id).unwrap();
        let next = 3 - first;
        let mut remote = RemoteLag::default();
        remote.ends.insert((id, 0), (first, epoch, 12));
        let end = |m: &Meta| remote.end(id, 0, leader(m, "t", 0, id)?);
        assert_eq!(end(&meta), Some(12));
        assert_eq!(leader(&meta, "t", -1, id), None);
        assert_eq!(leader(&meta, "t", 1, id), None);
        assert_eq!(cluster_replication(&meta, first, true).leaders, 1);
        meta.apply(&Cmd::Fence { node: first }).unwrap();
        assert_eq!(end(&meta), None);
        assert_eq!(leader(&meta, "t", 0, id), Some((next, epoch + 1)));
        assert_eq!(remote.end(id, 0, (first, epoch + 1)), None);
        let former = cluster_replication(&meta, first, false);
        assert_eq!(former.leaders, 0);
        assert!(former.partitions.is_empty());
        let mut output = String::new();
        write_replication(&mut output, first, &former);
        assert!(!output.contains("vayu_partition_"));
        assert!(!output.contains("vayu_offline_partitions"));
        assert!(output.contains("vayu_isr_shrinks_total 1"));
        let current = cluster_replication(&meta, next, true);
        assert_eq!((current.leaders, current.under_replicated, current.offline, current.shrinks), (1, 1, 0, 1));
        assert_eq!(current.partitions, vec![("t".into(), vec![(true, false)])]);
        output.clear();
        write_replication(&mut output, next, &current);
        assert!(output.contains(r#"vayu_partition_under_replicated{topic="t",partition="0"} 1"#));
        assert!(output.contains("vayu_under_replicated_partitions 1"));
        meta.apply(&Cmd::Fence { node: next }).unwrap();
        let down = cluster_replication(&meta, next, true);
        assert_eq!((down.leaders, down.under_replicated, down.offline), (0, 0, 1));
        assert_eq!(end(&meta), None);
        meta.apply(&Cmd::DeleteTopic { name: "t".into() }).unwrap();
        let deleted = cluster_replication(&meta, next, true);
        assert!(deleted.partitions.is_empty());
        assert_eq!((deleted.offline, deleted.shrinks), (0, 1));
        for node in [1, 2] {
            meta.apply(&Cmd::BrokerUp { node, host: "h".into(), port: 9000 + node }).unwrap();
        }
        meta.apply(&create(Uuid::new_v4())).unwrap();
        assert_eq!(end(&meta), None);
    }

    #[test]
    fn aggregate_partition_health_includes_partitions_over_the_limit() {
        let mut r = Replication { controller: true, ..Default::default() };
        r.topic("a", std::iter::repeat_n((true, false, false), DETAIL_LIMIT));
        assert!(!r.truncated);
        r.topic("b", [(false, false, true), (true, true, false)].into_iter());
        assert!(r.truncated);
        assert_eq!(r.shown, DETAIL_LIMIT);
        assert_eq!(r.partitions.len(), 1);
        assert_eq!((r.leaders, r.offline, r.under_replicated), (DETAIL_LIMIT + 1, 1, 1));
    }

    /// Kafka's RequestMetrics.TotalTimeMs and RequestsPerSec separate every API.
    #[test]
    fn request_histogram_includes_boundary_and_overflow() {
        let stats = [const { RequestStats::new() }; API_SLOTS];
        let produce = &stats[ApiKey::Produce as usize];
        produce.record(Duration::from_millis(1));
        produce.record(Duration::from_micros(1001));
        produce.record(Duration::from_secs(70));
        stats[ApiKey::Fetch as usize].record(Duration::ZERO);
        let mut output = String::new();
        write_requests(&mut output, &stats);
        for line in [
            "vayu_requests_total{api=\"Produce\"} 3",
            "vayu_requests_total{api=\"Fetch\"} 1",
            "vayu_request_latency_seconds_bucket{api=\"Produce\",le=\"0.001\"} 1",
            "vayu_request_latency_seconds_bucket{api=\"Produce\",le=\"0.0025\"} 2",
            "vayu_request_latency_seconds_bucket{api=\"Produce\",le=\"60\"} 2",
            "vayu_request_latency_seconds_bucket{api=\"Produce\",le=\"+Inf\"} 3",
            "vayu_request_latency_seconds_count{api=\"Produce\"} 3",
            "vayu_request_latency_seconds_sum{api=\"Produce\"} 70.002001",
            "vayu_request_latency_seconds_bucket{api=\"Fetch\",le=\"0.001\"} 1",
        ] {
            assert!(output.lines().any(|sample| sample == line), "missing {line}");
        }
        assert!(!output.contains("ApiVersions"), "unused APIs have no series");
        assert!(RequestTimer::start(-1).is_none());
        assert!(RequestTimer::start(i16::MAX).is_none());
    }

    #[test]
    fn buckets_are_contiguous_and_quantiles_close() {
        for i in 1..BUCKETS - 1 {
            assert_eq!(bucket(upper(i - 1)), i, "bucket {i}");
            assert_eq!(bucket(upper(i) - 1), i);
        }
        let h = Histogram::new();
        for us in 1..=10_000u64 {
            h.record(Duration::from_micros(us));
        }
        let (c, sum) = h.snapshot();
        assert_eq!(sum, 10_000 * 10_001 / 2);
        let p50 = quantile(&c, 0.5).unwrap();
        let p99 = quantile(&c, 0.99).unwrap();
        assert!((p50 - 5000.0).abs() < 1250.0, "{p50}");
        assert!((p99 - 9900.0).abs() < 2500.0, "{p99}");
        assert_eq!(quantile(&[0; BUCKETS], 0.5), None);
    }
}
