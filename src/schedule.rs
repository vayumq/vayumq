// SPDX-License-Identifier: AGPL-3.0-only
// Copyright (c) 2026 VayuMQ authors

//! Scheduled topics (delayed delivery). Any Kafka client schedules a record by producing it to
//! `vayu.schedule` with headers `vayu-target` (topic) and `vayu-deliver-at` (epoch ms or
//! ISO-8601 UTC/offset) or `vayu-deliver-after` (ms after the record timestamp, i.e. the
//! producer's clock, as Pulsar's `deliverAfter` = client now + delay, TypedMessageBuilderImpl.java).
//! At its due time the record is appended to the target with its key, value and other headers
//! (the three `vayu-*` headers are stripped, the timestamp is the delivery time); keyed records go
//! to murmur2(key) % partitions like Kafka's default partitioner, so they share a partition with
//! the key's unscheduled records; null keys go to schedule offset % partitions.
//!
//! Storage (Kafka's internal-topic pattern, so replication later covers it for free):
//!   `vayu.schedule`          the pending records themselves, retention off; whole segments below
//!                            the lowest undelivered offset are deleted by the scheduler.
//!   `__vayu_schedule_state`  one partition per schedule partition; its last record is the whole
//!                            scheduler state for that partition (retention.bytes keeps ~1 MiB).
//!
//! Progress is a time cursor, not a set of acked offsets: records are delivered in (due, offset)
//! order, so with state (K, S) the delivered records are exactly those with offset < S and
//! (due, offset) <= K. A record that arrives already past K ("late", e.g. a past due time) is
//! delivered by the next state write, which also advances S over it.
//!
//! Exactly once: every state record is written (fsynced) *before* its deliveries and lists them as
//! an intent: (target partition, first sequence, schedule offsets), sent with a producer id owned
//! by this scheduler incarnation. On restart the last intent is re-sent with the same producer id
//! and sequences, so whatever already landed is answered as a duplicate by the idempotent-producer
//! check in data.rs (`Log::check_seq`) and the rest is appended. Then a fresh producer id is used.
//!
//! Index: per partition a binary heap of (due ms, offset), 16 bytes per pending record; payloads
//! stay in the log and are read back when due. That is the in-memory part of Pulsar's
//! delayed-delivery trackers (InMemoryDelayedDeliveryTracker / the TripleLongPriorityQueue of
//! (timestamp, ledgerId, entryId) in BucketDelayedDeliveryTracker): one heap, one wakeup for the
//! earliest entry, never one timer per message. Memory is capped like a timing wheel's overflow
//! (Kafka TimingWheel.java): past `INDEX_CAP` entries the latest-due half is dropped and a horizon
//! H remembered; records due >= H are re-read from the log (from the lowest dropped offset) when H
//! comes near. Bound: <= 2 x INDEX_CAP x 16 B (Vec growth) per schedule partition.
// Limit: no on-disk index snapshot, restart re-reads the pending part of the log; Pulsar-style
// bucket snapshots (bucket/ImmutableBucket.java) if startup with 100M+ pending is too slow.
// Limit: a delivery replayed after a restart is deduplicated by producer state, which expires after
// producer.id.expiration.ms (default 1 day): a broker down longer than that may deliver it twice

use std::cmp::Reverse;
use std::collections::{BinaryHeap, HashMap, HashSet};
use std::sync::Arc;
use std::time::{Duration, Instant};

use anyhow::{Context, Result, bail};
use bytes::{Bytes, BytesMut};
use kafka_protocol::indexmap::IndexMap;
use kafka_protocol::messages::fetch_request::{FetchPartition, FetchTopic};
use kafka_protocol::messages::list_offsets_request::{ListOffsetsPartition, ListOffsetsTopic};
use kafka_protocol::messages::produce_response::{BatchIndexAndErrorMessage, PartitionProduceResponse};
use kafka_protocol::messages::*;
use kafka_protocol::protocol::StrBytes;
use kafka_protocol::records::{Compression, Record, RecordBatchEncoder, RecordEncodeOptions, TimestampType};

use crate::client::{self, topic_name};
use crate::data;
use crate::server::Broker;

pub const TOPIC: &str = "vayu.schedule";
pub const STATE_TOPIC: &str = "__vayu_schedule_state";
pub const H_TARGET: &str = "vayu-target";
pub const H_AT: &str = "vayu-deliver-at";
pub const H_AFTER: &str = "vayu-deliver-after";

const CORRUPT_MESSAGE: i16 = 2;
const INVALID_TOPIC_EXCEPTION: i16 = 17;
const INVALID_RECORD: i16 = 87;

/// Longest idle wait between scans; also bounds how late a newly produced due record is noticed.
const TICK_MS: i64 = 100;
/// Bytes of new schedule records read per scan.
const SCAN_BYTES: i32 = 1 << 20;
/// Most records / payload bytes delivered per state write (one batch per target partition).
const MAX_BATCH: usize = 2000;
const MAX_BATCH_BYTES: usize = 4 << 20;
/// Delivery batches stay under the default max.message.bytes (1 MiB) of target topics.
// Limit: fixed; read the target's max.message.bytes if someone lowers it below this
const DELIVERY_BYTES: usize = 512 << 10;
/// Upper bound of a record's framing (varints, header counts) on top of key/value/header bytes.
const RECORD_OVERHEAD: usize = 32;
/// In-memory index entries per schedule partition before far-future entries are dropped.
const INDEX_CAP: usize = 1 << 20;
/// Re-read dropped entries this long before the horizon is reached.
const LOOKAHEAD_MS: i64 = 1000;
const GC_EVERY: Duration = Duration::from_secs(10);

/// Read-only view for the console, per schedule partition: (indexed pending, more due after the
/// index horizon, next due ms). Updated once per scheduler loop.
// Limit: process-wide static (one broker per process); move onto Broker if that changes
pub static STATS: std::sync::Mutex<std::collections::BTreeMap<i32, PartitionStats>> =
    std::sync::Mutex::new(std::collections::BTreeMap::new());
/// (indexed pending, more due after the index horizon, next due ms).
pub type PartitionStats = (usize, bool, Option<i64>);
/// Soonest due times (ms) per schedule partition, at most UPCOMING_MAX, refreshed once a second.
/// For the console's delivery timeline.
pub static UPCOMING: std::sync::Mutex<std::collections::BTreeMap<i32, Vec<i64>>> =
    std::sync::Mutex::new(std::collections::BTreeMap::new());
pub const UPCOMING_MAX: usize = 200;
/// Records delivered since start, all partitions.
pub static DELIVERED: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);

// ---------------------------------------------------------------------------
// Schedule requests

fn header<'a>(r: &'a Record, name: &str) -> Option<&'a [u8]> {
    r.headers.iter().find(|(k, _)| **k == *name).map(|(_, v)| v.as_deref().unwrap_or_default())
}

/// (due ms, target topic) of a schedule record, or why it is invalid.
pub fn parse(r: &Record) -> Result<(i64, String), String> {
    let text = |name: &str| {
        header(r, name)
            .map(|v| std::str::from_utf8(v).map(str::trim).map_err(|_| format!("header {name} is not UTF-8")))
    };
    let target = text(H_TARGET).ok_or_else(|| format!("missing header {H_TARGET}"))??;
    if target.is_empty() {
        return Err(format!("header {H_TARGET} is empty"));
    }
    let due = match (text(H_AT).transpose()?, text(H_AFTER).transpose()?) {
        (Some(_), Some(_)) => return Err(format!("set only one of {H_AT} and {H_AFTER}")),
        (None, None) => return Err(format!("missing header {H_AT} or {H_AFTER}")),
        (Some(at), None) => at.parse::<i64>().ok().or_else(|| parse_iso(at)).ok_or_else(|| {
            format!("{H_AT} must be epoch milliseconds or ISO-8601 like 2026-01-31T09:30:00Z, got {at:?}")
        })?,
        (None, Some(after)) => {
            let ms = after.parse::<i64>().ok().filter(|ms| *ms >= 0);
            let ms = ms.ok_or_else(|| format!("{H_AFTER} must be milliseconds >= 0, got {after:?}"))?;
            if r.timestamp < 0 {
                return Err(format!("{H_AFTER} needs a record timestamp"));
            }
            r.timestamp.saturating_add(ms)
        }
    };
    Ok((due, target.to_string()))
}

/// `YYYY-MM-DDTHH:MM:SS[.fff]` then `Z` or `±HH:MM`. Epoch ms.
fn parse_iso(s: &str) -> Option<i64> {
    let b = s.as_bytes();
    let num = |at: usize, len: usize| -> Option<i64> {
        let d = b.get(at..at + len)?;
        d.iter().all(u8::is_ascii_digit).then(|| d.iter().fold(0, |n, c| n * 10 + (c - b'0') as i64))
    };
    if b.len() < 20 || b[4] != b'-' || b[7] != b'-' || !matches!(b[10], b'T' | b't') || b[13] != b':' || b[16] != b':' {
        return None;
    }
    let (y, mo, d, h, mi, sec) = (num(0, 4)?, num(5, 2)?, num(8, 2)?, num(11, 2)?, num(14, 2)?, num(17, 2)?);
    let leap = y % 4 == 0 && (y % 100 != 0 || y % 400 == 0);
    let month_days = [31, if leap { 29 } else { 28 }, 31, 30, 31, 30, 31, 31, 30, 31, 30, 31];
    if !(1..=12).contains(&mo) || d < 1 || d > month_days[mo as usize - 1] || h > 23 || mi > 59 || sec > 60 {
        return None; // like java.time.Instant.parse, 2026-02-30 is an error, not March 2nd
    }
    let mut at = 19;
    let mut ms = 0;
    if b[at] == b'.' {
        let digits = b[at + 1..].iter().take_while(|c| c.is_ascii_digit()).count();
        if digits == 0 {
            return None;
        }
        ms = num(at + 1, digits.min(3))? * [100, 10, 1][digits.min(3) - 1];
        at += 1 + digits;
    }
    let offset = match &b[at..] {
        [b'Z' | b'z'] => 0,
        [sign @ (b'+' | b'-'), _, _, b':', _, _] => {
            let m = num(at + 1, 2)? * 60 + num(at + 4, 2)?;
            if *sign == b'+' { m } else { -m }
        }
        _ => return None,
    };
    // Days from 1970-01-01 (Howard Hinnant's days_from_civil).
    let y = if mo <= 2 { y - 1 } else { y };
    let era = y.div_euclid(400);
    let yoe = y - era * 400;
    let doy = (153 * (if mo > 2 { mo - 3 } else { mo + 9 }) + 2) / 5 + d - 1;
    let days = era * 146_097 + yoe * 365 + yoe / 4 - yoe / 100 + doy - 719_468;
    Some(((days * 24 + h) * 60 + mi - offset) * 60_000 + sec * 1000 + ms)
}

/// Produce hook (before the append): partitions of `vayu.schedule` holding an invalid request are
/// removed from `req` and answered INVALID_RECORD with the reason, as Kafka fails a whole batch on
/// a bad record (record_errors + error_message). Appends to the state topic are refused like
/// Kafka's internal topics (ReplicaManager: "Cannot append to internal topic").
pub fn reject_invalid(b: &Broker, req: &mut ProduceRequest) -> Vec<(TopicName, PartitionProduceResponse)> {
    let mut out = vec![];
    for t in &mut req.topic_data {
        let internal = *t.name.0 == *STATE_TOPIC;
        if !internal && *t.name.0 != *TOPIC {
            continue;
        }
        t.partition_data.retain(|p| {
            let err = if internal {
                Some((INVALID_TOPIC_EXCEPTION, None, format!("Cannot append to internal topic {STATE_TOPIC}")))
            } else {
                check_batch(b, p.records.clone().unwrap_or_default()).err()
            };
            let Some((code, index, msg)) = err else { return true };
            let mut r = PartitionProduceResponse::default()
                .with_index(p.index)
                .with_error_code(code)
                .with_base_offset(-1)
                .with_log_start_offset(-1)
                .with_error_message(Some(StrBytes::from_string(msg.clone())));
            if let Some(i) = index {
                r = r.with_record_errors(vec![
                    BatchIndexAndErrorMessage::default()
                        .with_batch_index(i)
                        .with_batch_index_error_message(Some(StrBytes::from_string(msg))),
                ]);
            }
            out.push((t.name.clone(), r));
            false
        });
    }
    out
}

fn check_batch(b: &Broker, records: Bytes) -> Result<(), (i16, Option<i32>, String)> {
    let recs = client::decode_produced(records).map_err(|e| (CORRUPT_MESSAGE, None, format!("{TOPIC}: {e}")))?;
    for (i, r) in recs.iter().enumerate() {
        let bad = |m: String| (INVALID_RECORD, Some(i as i32), format!("{TOPIC}: record {i}: {m}"));
        let (_, target) = parse(r).map_err(bad)?;
        if target == TOPIC || target == STATE_TOPIC {
            return Err(bad(format!("{H_TARGET} cannot be the internal topic {target}")));
        }
        if b.store.topic(&target).is_none() {
            return Err(bad(format!("unknown {H_TARGET} topic {target:?} (create it first)")));
        }
    }
    Ok(())
}

/// Adds the answers for partitions `reject_invalid` removed.
pub fn add_rejected(
    mut resp: ProduceResponse,
    rejected: Vec<(TopicName, PartitionProduceResponse)>,
) -> ProduceResponse {
    for (name, r) in rejected {
        match resp.responses.iter_mut().find(|t| t.name == name) {
            Some(t) => t.partition_responses.push(r),
            None => resp.responses.push(
                produce_response::TopicProduceResponse::default().with_name(name).with_partition_responses(vec![r]),
            ),
        }
    }
    resp
}

// ---------------------------------------------------------------------------
// Broker-internal client helpers (the scheduler goes through the same Produce/Fetch/ListOffsets
// paths as any client, so it gets their validation, durability and dedup).

pub(crate) async fn read(
    b: &Broker,
    topic: &str,
    p: i32,
    at: i64,
    max_bytes: i32,
    wait_ms: i32,
) -> Result<Vec<Record>> {
    let req = FetchRequest::default()
        .with_replica_id(BrokerId(-1))
        .with_max_wait_ms(wait_ms)
        .with_min_bytes(1)
        .with_max_bytes(max_bytes)
        .with_topics(vec![FetchTopic::default().with_topic(topic_name(topic)).with_partitions(vec![
            FetchPartition::default().with_partition(p).with_fetch_offset(at).with_partition_max_bytes(max_bytes),
        ])]);
    let resp = data::fetch(b, req, 12).await;
    let r = &resp.responses[0].partitions[0];
    if r.error_code != 0 {
        bail!("read {topic}-{p} at {at}: error {}", r.error_code);
    }
    Ok(client::decode(r.records.clone().unwrap_or_default())?.into_iter().filter(|r| r.offset >= at).collect())
}

/// (log start, high watermark).
async fn bounds(b: &Broker, topic: &str, p: i32) -> Result<(i64, i64)> {
    let mut out = [0; 2];
    for (i, ts) in [-2, -1].into_iter().enumerate() {
        let req = ListOffsetsRequest::default().with_replica_id(BrokerId(-1)).with_topics(vec![
            ListOffsetsTopic::default()
                .with_name(topic_name(topic))
                .with_partitions(vec![ListOffsetsPartition::default().with_partition_index(p).with_timestamp(ts)]),
        ]);
        let resp = data::list_offsets(b, req, 8).await;
        let r = &resp.topics[0].partitions[0];
        if r.error_code != 0 {
            bail!("offsets of {topic}-{p}: error {}", r.error_code);
        }
        out[i] = r.offset;
    }
    Ok((out[0], out[1]))
}

async fn append(b: &Arc<Broker>, topic: &str, p: i32, batch: Bytes) -> i16 {
    let resp = data::produce(b, client::produce_request(topic, vec![(p, batch)], -1), 9).await;
    resp.responses[0].partition_responses[0].error_code
}

async fn new_pid(b: &Broker) -> Result<i64> {
    let r = data::init_producer_id(b, InitProducerIdRequest::default().with_transactional_id(None), 0).await;
    if r.error_code != 0 {
        bail!("allocate producer id: error {}", r.error_code);
    }
    Ok(r.producer_id.0)
}

fn now_ms() -> i64 {
    client::now_ms()
}

// ---------------------------------------------------------------------------
// Scheduler state record (value of the last record in __vayu_schedule_state-<p>):
// version u8 = 1 | K due i64 | K offset i64 | S i64 | producer id i64 | groups u32,
// per group: topic (u16 len + utf8) | partition i32 | first seq i32 | n u32 | n x schedule offset i64.

#[derive(Clone, Debug, PartialEq)]
struct Group {
    topic: String,
    part: i32,
    seq: i32,
    offsets: Vec<i64>,
}

#[derive(Debug, PartialEq)]
struct State {
    k: (i64, i64),
    s: i64,
    pid: i64,
    groups: Vec<Group>,
}

fn encode_state(st: &State) -> Vec<u8> {
    let mut v = vec![1u8];
    for x in [st.k.0, st.k.1, st.s, st.pid] {
        v.extend(x.to_be_bytes());
    }
    v.extend((st.groups.len() as u32).to_be_bytes());
    for g in &st.groups {
        v.extend((g.topic.len() as u16).to_be_bytes());
        v.extend(g.topic.as_bytes());
        v.extend(g.part.to_be_bytes());
        v.extend(g.seq.to_be_bytes());
        v.extend((g.offsets.len() as u32).to_be_bytes());
        for o in &g.offsets {
            v.extend(o.to_be_bytes());
        }
    }
    v
}

fn decode_state(mut b: &[u8]) -> Option<State> {
    let mut take = |n: usize| {
        let (h, t) = b.split_at_checked(n)?;
        b = t;
        Some(h)
    };
    if take(1)? != [1] {
        return None;
    }
    let mut i64s = [0i64; 4];
    for x in &mut i64s {
        *x = i64::from_be_bytes(take(8)?.try_into().ok()?);
    }
    let n = u32::from_be_bytes(take(4)?.try_into().ok()?);
    let mut groups = vec![];
    for _ in 0..n {
        let len = u16::from_be_bytes(take(2)?.try_into().ok()?) as usize;
        let topic = String::from_utf8(take(len)?.to_vec()).ok()?;
        let part = i32::from_be_bytes(take(4)?.try_into().ok()?);
        let seq = i32::from_be_bytes(take(4)?.try_into().ok()?);
        let count = u32::from_be_bytes(take(4)?.try_into().ok()?);
        let offsets = (0..count).map(|_| Some(i64::from_be_bytes(take(8)?.try_into().ok()?))).collect::<Option<_>>()?;
        groups.push(Group { topic, part, seq, offsets });
    }
    let [kd, ko, s, pid] = i64s;
    Some(State { k: (kd, ko), s, pid, groups })
}

/// One batch for a target partition, idempotent under (pid, epoch 0, seq).
fn encode_delivery(recs: &[Record], pid: i64, seq: i32, now: i64) -> Result<Bytes> {
    let out: Vec<Record> = recs
        .iter()
        .enumerate()
        .map(|(i, r)| Record {
            transactional: false,
            control: false,
            delete_horizon: false,
            partition_leader_epoch: -1,
            producer_id: pid,
            producer_epoch: 0,
            timestamp_type: TimestampType::Creation,
            offset: i as i64,
            sequence: seq.wrapping_add(i as i32),
            timestamp: now,
            key: r.key.clone(),
            value: r.value.clone(),
            headers: r
                .headers
                .iter()
                .filter(|(k, _)| ![H_TARGET, H_AT, H_AFTER].contains(&&***k))
                .map(|(k, v)| (k.clone(), v.clone()))
                .collect::<IndexMap<_, _>>(),
        })
        .collect();
    let mut buf = BytesMut::new();
    RecordBatchEncoder::encode(&mut buf, &out, &RecordEncodeOptions { version: 2, compression: Compression::None })?;
    Ok(buf.freeze())
}

/// Kafka sequences wrap to 0 after i32::MAX (data.rs `Header::last_seq`).
fn next_seq(seq: i32, n: usize) -> i32 {
    ((seq as i64 + n as i64) % (i32::MAX as i64 + 1)) as i32
}

// ---------------------------------------------------------------------------
// Per-partition scheduler

struct Sched {
    p: i32,
    /// Delivered = offset < s && (due, offset) <= k (see module docs). Durable as of the last state write.
    k: (i64, i64),
    s: i64,
    pid: i64,
    /// Next sequence per target partition, keyed by topic id: a target deleted and recreated
    /// under the same name has no state for our producer id and must start again at 0.
    seqs: HashMap<(uuid::Uuid, i32), i32>,
    /// Pending (due, offset) with offset < s, key > k, due < horizon.
    heap: BinaryHeap<Reverse<(i64, i64)>>,
    horizon: i64,
    /// Lowest offset of a pending record dropped from the heap (due >= horizon).
    far_from: Option<i64>,
    cap: usize,
    /// Scanned records already at or before k: delivered by the next step.
    late: Vec<Record>,
    /// Lowest schedule offset named by the last intent (kept on disk for replay).
    intent_min: i64,
    delivered: u64,
}

impl Sched {
    /// Load the last state, re-send its intent, rebuild the index from the log.
    async fn recover(b: &Arc<Broker>, p: i32, cap: usize) -> Result<Sched> {
        let (_, end) = bounds(b, STATE_TOPIC, p).await?;
        let (start, hw) = bounds(b, TOPIC, p).await?;
        let mut st = State { k: (i64::MIN, i64::MIN), s: start, pid: -1, groups: vec![] };
        if end > 0 {
            let last = read(b, STATE_TOPIC, p, end - 1, 1, 0).await?.into_iter().find(|r| r.offset == end - 1);
            let value = last.and_then(|r| r.value).context("scheduler state record missing")?;
            // Refuse to run rather than guess: a fresh state would deliver everything again.
            st = decode_state(&value)
                .with_context(|| format!("corrupt scheduler state at {STATE_TOPIC}-{p}@{}", end - 1))?;
        }
        if st.s > hw {
            tracing::warn!(
                "{TOPIC}-{p}: state is ahead of the log ({} > {hw}); topic was recreated, starting fresh",
                st.s
            );
            st = State { k: (i64::MIN, i64::MIN), s: start, pid: -1, groups: vec![] };
        }
        let mut s = Sched {
            p,
            k: st.k,
            s: st.s.max(start),
            pid: new_pid(b).await?,
            seqs: HashMap::new(),
            heap: BinaryHeap::new(),
            horizon: i64::MAX,
            far_from: None,
            cap,
            late: vec![],
            intent_min: st.groups.iter().flat_map(|g| g.offsets.iter().copied()).min().unwrap_or(i64::MAX),
            delivered: 0,
        };
        let now = now_ms();
        for g in &st.groups {
            let recs = s.fetch(b, &g.offsets).await?;
            let code = append(b, &g.topic, g.part, encode_delivery(&recs, st.pid, g.seq, now)?).await;
            match code {
                // Sent in order, so a batch older than the dedup window was applied before.
                45 => tracing::info!("{TOPIC}-{p}: intent batch for {}-{} already delivered", g.topic, g.part),
                0 => tracing::info!(
                    "{TOPIC}-{p}: replayed intent of {} records to {}-{} (duplicates dropped by producer id)",
                    recs.len(),
                    g.topic,
                    g.part
                ),
                c => tracing::error!(
                    "{TOPIC}-{p}: dropping {} scheduled records for {}-{}: error {c} on replay",
                    recs.len(),
                    g.topic,
                    g.part
                ),
            }
        }
        s.scan_range(b, start, s.s, i64::MIN).await?;
        tracing::info!("{TOPIC}-{p}: scheduler ready, {} pending, scanned up to offset {}", s.pending(), s.s);
        Ok(s)
    }

    fn pending(&self) -> String {
        match self.far_from {
            None => self.heap.len().to_string(),
            Some(_) => format!("{} indexed + more due after {}", self.heap.len(), self.horizon),
        }
    }

    fn index(&mut self, due: i64, off: i64) {
        // horizon == i64::MAX means "no horizon", so a record due at i64::MAX is still indexed.
        if due >= self.horizon && self.horizon != i64::MAX {
            self.far_from = Some(self.far_from.map_or(off, |f| f.min(off)));
            return;
        }
        self.heap.push(Reverse((due, off)));
        if self.heap.len() > self.cap {
            self.evict();
        }
    }

    /// Keep the earliest-due half, drop the rest (re-read from the log near the horizon).
    fn evict(&mut self) {
        let mut v: Vec<(i64, i64)> = std::mem::take(&mut self.heap).into_iter().map(|r| r.0).collect();
        v.sort_unstable();
        let cut_due = v[v.len() / 2].0;
        let keep = v.partition_point(|e| e.0 < cut_due);
        if keep == 0 {
            // Limit: over half the index shares one due ms; grow instead of looping, bound is soft then
            self.cap *= 2;
        } else {
            let min_off =
                v[keep..].iter().map(|e| e.1).min().expect("invariant: keep < v.len(), the median is in v[keep..]");
            self.far_from = Some(self.far_from.map_or(min_off, |f| f.min(min_off)));
            self.horizon = cut_due;
            v.truncate(keep);
            tracing::info!("{TOPIC}-{}: index full, records due from {cut_due} are re-read from the log later", self.p);
        }
        self.heap = v.into_iter().map(Reverse).collect();
    }

    /// Index records in [from, to) with due >= min_due that are not delivered yet.
    async fn scan_range(&mut self, b: &Broker, from: i64, to: i64, min_due: i64) -> Result<()> {
        let mut at = from;
        while at < to {
            let recs = read(b, TOPIC, self.p, at, SCAN_BYTES, 0).await?;
            let Some(last) = recs.last() else { bail!("{TOPIC}-{}: no records at {at} below {to}", self.p) };
            at = last.offset + 1;
            for r in recs.iter().filter(|r| r.offset < to) {
                if let Ok((due, _)) = parse(r)
                    && due >= min_due
                    && (due, r.offset) > self.k
                {
                    self.index(due, r.offset);
                }
            }
        }
        Ok(())
    }

    /// Read newly produced schedule records (long-polling up to `wait_ms`).
    async fn scan(&mut self, b: &Broker, wait_ms: i32) -> Result<()> {
        for r in read(b, TOPIC, self.p, self.s, SCAN_BYTES, wait_ms).await? {
            self.s = r.offset + 1;
            match parse(&r) {
                Ok((due, _)) if (due, r.offset) <= self.k => self.late.push(r),
                Ok((due, _)) => self.index(due, r.offset),
                // Validated on produce, so only records written by an older broker get here.
                Err(e) => tracing::warn!("{TOPIC}-{}: skipping invalid record at {}: {e}", self.p, r.offset),
            }
        }
        Ok(())
    }

    /// Records at `offsets` (any order), in that order.
    async fn fetch(&self, b: &Broker, offsets: &[i64]) -> Result<Vec<Record>> {
        let want: HashSet<i64> = offsets.iter().copied().collect();
        let mut sorted = offsets.to_vec();
        sorted.sort_unstable();
        let mut got = HashMap::new();
        for off in sorted {
            if !got.contains_key(&off) {
                // Limit: one read of the containing batch per due record; cache payloads of near-due entries if this dominates
                for r in read(b, TOPIC, self.p, off, 1, 0).await? {
                    if want.contains(&r.offset) {
                        got.insert(r.offset, r);
                    }
                }
            }
        }
        offsets
            .iter()
            .map(|o| got.remove(o).with_context(|| format!("{TOPIC}-{}: scheduled record {o} missing", self.p)))
            .collect()
    }

    /// Write the intent for everything due at `now` (plus late records). Returns what to deliver.
    async fn plan(&mut self, b: &Arc<Broker>, now: i64) -> Result<Vec<(Group, Vec<Record>)>> {
        if self.far_from.is_some() && now.saturating_add(LOOKAHEAD_MS) >= self.horizon {
            let old = self.horizon;
            let from = self.far_from.take().expect("invariant: checked is_some above");
            self.horizon = i64::MAX;
            self.scan_range(b, from, self.s, old).await?;
        }
        // Never move k over records dropped from the index.
        let limit = if self.far_from.is_some() { now.min(self.horizon - 1) } else { now };
        let mut taken = vec![];
        while taken.len() < MAX_BATCH
            && let Some(&Reverse(e)) = self.heap.peek()
            && e.0 <= limit
        {
            self.heap.pop();
            taken.push(e);
        }
        if taken.is_empty() && self.late.is_empty() {
            return Ok(vec![]);
        }
        let offsets: Vec<i64> = taken.iter().map(|e| e.1).collect();
        let mut recs = self.fetch(b, &offsets).await?;
        // Bound the payload per round; the rest goes back to the index for the next one.
        let mut bytes = self.late.iter().map(rec_size).sum::<usize>();
        let keep = recs.iter().take_while(|r| {
            bytes += rec_size(r);
            bytes <= MAX_BATCH_BYTES
        });
        let keep = keep.count().max(usize::from(self.late.is_empty()));
        for e in taken.drain(keep..) {
            self.heap.push(Reverse(e));
        }
        recs.truncate(keep);
        let full = taken.len() < offsets.len() || taken.len() == MAX_BATCH;
        let k = if full { *taken.last().unwrap_or(&self.k) } else { (limit, i64::MAX) }.max(self.k);

        let mut groups: Vec<(Group, Vec<Record>, usize)> = vec![];
        for r in std::mem::take(&mut self.late).into_iter().chain(recs) {
            let Ok((_, target)) = parse(&r) else { continue };
            let Some(t) = b.store.topic(&target) else {
                tracing::error!(
                    "{TOPIC}-{}: dropping scheduled record {}: target topic {target} no longer exists",
                    self.p,
                    r.offset
                );
                continue;
            };
            let part = match &r.key {
                Some(key) => (crate::cli::murmur2(key) & 0x7fff_ffff) % t.partitions,
                None => (r.offset % t.partitions as i64) as i32,
            };
            // Latest batch for this partition; a full one is followed by the next sequence range.
            let size = rec_size(&r) + RECORD_OVERHEAD;
            let last = groups.iter().rposition(|(g, ..)| g.topic == target && g.part == part);
            let i = match last {
                Some(i) if groups[i].2 + size <= DELIVERY_BYTES => i,
                _ => {
                    let seq = match last {
                        Some(i) => next_seq(groups[i].0.seq, groups[i].1.len()),
                        None => *self.seqs.get(&(t.id, part)).unwrap_or(&0),
                    };
                    groups.push((Group { topic: target, part, seq, offsets: vec![] }, vec![], 0));
                    groups.len() - 1
                }
            };
            groups[i].0.offsets.push(r.offset);
            groups[i].1.push(r);
            groups[i].2 += size;
        }
        let groups: Vec<(Group, Vec<Record>)> = groups.into_iter().map(|(g, r, _)| (g, r)).collect();
        let st = State { k, s: self.s, pid: self.pid, groups: groups.iter().map(|g| g.0.clone()).collect() };
        let batch = client::encode_batch([(None, Some(Bytes::from(encode_state(&st))))], now)?;
        let code = append(b, STATE_TOPIC, self.p, batch).await;
        if code != 0 {
            bail!("{TOPIC}-{}: writing scheduler state: error {code}", self.p);
        }
        self.k = k;
        self.intent_min = st.groups.iter().flat_map(|g| g.offsets.iter().copied()).min().unwrap_or(i64::MAX);
        Ok(groups)
    }

    async fn deliver(&mut self, b: &Arc<Broker>, groups: Vec<(Group, Vec<Record>)>, now: i64) -> Result<usize> {
        let mut n = 0;
        for (g, recs) in groups {
            let code = append(b, &g.topic, g.part, encode_delivery(&recs, self.pid, g.seq, now)?).await;
            if code != 0 {
                // Restart from the durable intent: the replay re-sends this batch once more.
                bail!("{TOPIC}-{}: delivering to {}-{}: error {code}", self.p, g.topic, g.part);
            }
            if let Some(t) = b.store.topic(&g.topic) {
                self.seqs.insert((t.id, g.part), next_seq(g.seq, recs.len()));
            }
            n += recs.len();
        }
        self.delivered += n as u64;
        DELIVERED.fetch_add(n as u64, std::sync::atomic::Ordering::Relaxed);
        Ok(n)
    }

    async fn step(&mut self, b: &Arc<Broker>, now: i64) -> Result<usize> {
        let groups = self.plan(b, now).await?;
        self.deliver(b, groups, now).await
    }

    /// Offsets below this are delivered and not needed for replay.
    fn low_watermark(&self) -> i64 {
        let heap_min = self.heap.iter().map(|e| e.0.1).min().unwrap_or(i64::MAX);
        heap_min.min(self.far_from.unwrap_or(i64::MAX)).min(self.intent_min).min(self.s)
    }
}

fn rec_size(r: &Record) -> usize {
    r.key.as_ref().map_or(0, Bytes::len)
        + r.value.as_ref().map_or(0, Bytes::len)
        + r.headers.iter().map(|(k, v)| k.len() + v.as_ref().map_or(0, Bytes::len)).sum::<usize>()
}

async fn run(b: Arc<Broker>, p: i32) -> Result<()> {
    let mut s = Sched::recover(&b, p, INDEX_CAP).await?;
    let (mut last_gc, mut reported, mut last_pending) = (Instant::now(), 0, String::new());
    let mut last_upcoming = Instant::now();
    loop {
        let wait = s.heap.peek().map_or(TICK_MS, |e| e.0.0.saturating_sub(now_ms()).clamp(0, TICK_MS));
        s.scan(&b, wait as i32).await?;
        s.step(&b, now_ms()).await?;
        STATS.lock().unwrap().insert(p, (s.heap.len(), s.far_from.is_some(), s.heap.peek().map(|e| e.0.0)));
        if last_upcoming.elapsed() >= Duration::from_secs(1) {
            last_upcoming = Instant::now();
            // Limit: O(indexed pending) scan once a second; a sorted side index if millions pending makes it costly
            let mut top = BinaryHeap::with_capacity(UPCOMING_MAX + 1);
            for e in s.heap.iter() {
                top.push(e.0.0);
                if top.len() > UPCOMING_MAX {
                    top.pop();
                }
            }
            UPCOMING.lock().unwrap().insert(p, top.into_sorted_vec());
        }
        if last_gc.elapsed() >= GC_EVERY {
            last_gc = Instant::now();
            let deleted = b.store.delete_before(TOPIC, p, s.low_watermark())?;
            let pending = s.pending();
            if s.delivered > reported || deleted > 0 || pending != last_pending {
                tracing::info!(
                    "{TOPIC}-{p}: delivered {} (total {}), {pending} pending, {deleted} old segments deleted",
                    s.delivered - reported,
                    s.delivered
                );
                (reported, last_pending) = (s.delivered, pending);
            }
        }
    }
}

/// Creates the topics (enforcing retention that can't lose schedules); returns the partition count.
fn ensure_topics(b: &Broker) -> Result<i32> {
    if b.store.topic(TOPIC).is_none() {
        b.store.create_topic_with_configs(TOPIC, b.default_partitions, &[("retention.ms".into(), "-1".into())])?;
        tracing::info!("created {TOPIC} with {} partitions", b.default_partitions);
    }
    let configs = b.store.topic_configs(TOPIC).unwrap_or_default();
    let unsafe_cfg =
        configs.iter().any(|(k, v, _)| matches!(k.as_str(), "retention.ms" | "retention.bytes") && v != "-1");
    if unsafe_cfg {
        tracing::warn!(
            "{TOPIC}: retention would delete pending schedules; resetting retention.ms/retention.bytes to -1"
        );
        b.store.set_topic_configs(
            TOPIC,
            &[("retention.ms".into(), Some("-1".into())), ("retention.bytes".into(), Some("-1".into()))],
        )?;
    }
    let n = b.store.topic(TOPIC).context("schedule topic vanished")?.partitions;
    match b.store.topic(STATE_TOPIC) {
        None => {
            // Keeps the newest ~1 MiB: the last record is the state, older ones are history.
            let cfg = [("retention.ms", "-1"), ("retention.bytes", "1048576"), ("segment.bytes", "1048576")];
            b.store.create_topic_with_configs(STATE_TOPIC, n, &cfg.map(|(k, v)| (k.to_string(), v.to_string())))?;
        }
        Some(t) if t.partitions < n => b.store.add_partitions(STATE_TOPIC, n)?,
        _ => {}
    }
    Ok(n)
}

/// Starts the scheduler: one task per `vayu.schedule` partition, restarted from its durable
/// state on any error (crash-only). New partitions are picked up within a second.
pub fn spawn(b: Arc<Broker>) -> Result<()> {
    ensure_topics(&b)?;
    tokio::spawn(async move {
        let mut running = 0;
        loop {
            match ensure_topics(&b) {
                Ok(n) => {
                    for p in running..n {
                        let b = b.clone();
                        tokio::spawn(async move {
                            loop {
                                if let Err(e) = run(b.clone(), p).await {
                                    tracing::error!("{TOPIC}-{p}: {e:#}; restarting from durable state");
                                }
                                tokio::time::sleep(Duration::from_secs(1)).await;
                            }
                        });
                    }
                    running = running.max(n);
                }
                Err(e) => tracing::warn!("{TOPIC}: {e:#}"),
            }
            tokio::time::sleep(Duration::from_secs(1)).await;
        }
    });
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::path::PathBuf;

    fn tmpdir(name: &str) -> PathBuf {
        let d = std::env::temp_dir().join(format!("vayumq-sched-{name}-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&d);
        d
    }

    fn broker(dir: &std::path::Path) -> Arc<Broker> {
        // Deliveries carry simulated timestamps far in the past: keep their producer ids across
        // restarts (no test here relies on the default expiry).
        data::PRODUCER_ID_EXPIRATION_MS.store(i64::MAX, std::sync::atomic::Ordering::Relaxed);
        let b = Arc::new(Broker {
            store: data::Store::open(dir).unwrap(),
            groups: crate::group::Coordinator::open(dir).unwrap(),
            txn: crate::txn::Coordinator::open(dir).unwrap(),
            node_id: 0,
            host: "localhost".into(),
            port: 0,
            default_partitions: 1,
            cluster: None,
        });
        if b.store.topic("t").is_none() {
            b.store.create_topic("t", 3).unwrap();
        }
        ensure_topics(&b).unwrap();
        b
    }

    fn rec(key: Option<&str>, value: &str, ts: i64, headers: &[(&str, &str)]) -> Record {
        Record {
            transactional: false,
            control: false,
            delete_horizon: false,
            partition_leader_epoch: -1,
            producer_id: -1,
            producer_epoch: -1,
            timestamp_type: TimestampType::Creation,
            offset: 0,
            sequence: -1,
            timestamp: ts,
            key: key.map(|k| Bytes::from(k.to_string())),
            value: Some(Bytes::from(value.to_string())),
            headers: headers
                .iter()
                .map(|(k, v)| (StrBytes::from_string(k.to_string()), Some(Bytes::from(v.to_string()))))
                .collect(),
        }
    }

    /// Produce one record to vayu.schedule through the real produce hook. Err = (code, message).
    async fn schedule(b: &Arc<Broker>, r: Record) -> Result<(), (i16, String)> {
        let mut buf = BytesMut::new();
        RecordBatchEncoder::encode(&mut buf, &[r], &RecordEncodeOptions { version: 2, compression: Compression::None })
            .unwrap();
        let mut req = client::produce_request(TOPIC, vec![(0, buf.freeze())], -1);
        let rejected = reject_invalid(b, &mut req);
        let resp = add_rejected(data::produce(b, req, 9).await, rejected);
        let p = &resp.responses[0].partition_responses[0];
        if p.error_code == 0 {
            Ok(())
        } else {
            Err((p.error_code, p.error_message.as_deref().unwrap_or("").to_string()))
        }
    }

    async fn at(b: &Arc<Broker>, value: &str, due: i64) {
        schedule(b, rec(Some("k"), value, 1, &[(H_TARGET, "t"), (H_AT, &due.to_string())])).await.unwrap();
    }

    /// Every record in the target topic, as values.
    async fn target(b: &Broker) -> Vec<String> {
        let mut out = vec![];
        for p in 0..3 {
            let (mut at, hw) = bounds(b, "t", p).await.unwrap();
            while at < hw {
                let recs = read(b, "t", p, at, 1 << 20, 0).await.unwrap();
                at = recs.last().unwrap().offset + 1;
                out.extend(recs.into_iter().map(|r| String::from_utf8(r.value.unwrap().to_vec()).unwrap()));
            }
        }
        out
    }

    async fn tick(s: &mut Sched, b: &Arc<Broker>, now: i64) -> usize {
        s.scan(b, 0).await.unwrap();
        s.step(b, now).await.unwrap()
    }

    #[test]
    fn iso_times() {
        assert_eq!(parse_iso("1970-01-01T00:00:00Z"), Some(0));
        assert_eq!(parse_iso("2026-11-27T10:00:00.5Z"), Some(1_795_773_600_500));
        assert_eq!(parse_iso("2026-11-27T15:30:00+05:30"), Some(1_795_773_600_000));
        assert_eq!(parse_iso("2000-02-29T00:00:00Z"), Some(951_782_400_000));
        for bad in [
            "2026-11-27",
            "2026-13-01T00:00:00Z",
            "2026-11-27T10:00:00",
            "2026-11-27T10:00:00.Z",
            "x026-11-27T10:00:00Z",
        ] {
            assert_eq!(parse_iso(bad), None, "{bad}");
        }
    }

    #[test]
    fn state_roundtrip() {
        let st = State {
            k: (5, -1),
            s: 9,
            pid: 3,
            groups: vec![Group { topic: "t".into(), part: 2, seq: 7, offsets: vec![1, 4] }],
        };
        assert_eq!(decode_state(&encode_state(&st)), Some(st));
        assert_eq!(decode_state(&[1, 2, 3]), None);
    }

    #[tokio::test]
    async fn invalid_requests_are_rejected() {
        let dir = tmpdir("invalid");
        let b = broker(&dir);
        let cases: &[(&[(&str, &str)], &str)] = &[
            (&[(H_AT, "1")], "missing header vayu-target"),
            (&[(H_TARGET, "t")], "missing header vayu-deliver-at or vayu-deliver-after"),
            (&[(H_TARGET, "nope"), (H_AT, "1")], "unknown vayu-target topic \"nope\""),
            (&[(H_TARGET, TOPIC), (H_AT, "1")], "cannot be the internal topic"),
            (&[(H_TARGET, "t"), (H_AT, "soon")], "vayu-deliver-at must be"),
            (&[(H_TARGET, "t"), (H_AFTER, "-5")], "vayu-deliver-after must be"),
            (&[(H_TARGET, "t"), (H_AT, "1"), (H_AFTER, "1")], "only one of"),
        ];
        for (headers, msg) in cases {
            let (code, m) = schedule(&b, rec(None, "v", 1, headers)).await.unwrap_err();
            assert_eq!(code, INVALID_RECORD);
            assert!(m.contains(msg), "{m:?} lacks {msg:?}");
        }
        let mut req = client::produce_request(
            STATE_TOPIC,
            vec![(0, client::encode_batch([(None, Some(Bytes::from("x")))], 1).unwrap())],
            -1,
        );
        assert_eq!(reject_invalid(&b, &mut req)[0].1.error_code, INVALID_TOPIC_EXCEPTION);
        // Nothing was appended, and a valid one still goes through.
        assert_eq!(bounds(&b, TOPIC, 0).await.unwrap().1, 0);
        schedule(&b, rec(None, "v", 1, &[(H_TARGET, "t"), (H_AFTER, "10")])).await.unwrap();
        assert_eq!(parse(&read(&b, TOPIC, 0, 0, 1 << 20, 0).await.unwrap()[0]), Ok((11, "t".into())));
        drop(b);
        std::fs::remove_dir_all(&dir).unwrap();
    }

    /// Clients compress by default (librdkafka lz4, Java often zstd/gzip): a compressed batch to
    /// vayu.schedule must be validated and delivered like an uncompressed one, not refused as corrupt.
    #[tokio::test]
    async fn compressed_batches_are_scheduled() {
        use bytes::BufMut;
        use std::io::Write;
        let dir = tmpdir("compressed");
        let b = broker(&dir);
        let mut s = Sched::recover(&b, 0, INDEX_CAP).await.unwrap();
        for (c, name) in [(Compression::Lz4, "lz4"), (Compression::Gzip, "gzip"), (Compression::Zstd, "zstd")] {
            let r = rec(Some("k"), name, 1, &[(H_TARGET, "t"), (H_AT, "100")]);
            let mut buf = BytesMut::new();
            let opts = RecordEncodeOptions { version: 2, compression: c };
            RecordBatchEncoder::encode_with_custom_compression(
                &mut buf,
                &[r],
                &opts,
                Some(|raw: &mut BytesMut, out: &mut BytesMut, c: Compression| -> Result<()> {
                    let packed = match c {
                        Compression::Lz4 => {
                            let mut e = lz4_flex::frame::FrameEncoder::new(vec![]);
                            e.write_all(raw)?;
                            e.finish()?
                        }
                        Compression::Gzip => {
                            let mut e = flate2::write::GzEncoder::new(vec![], flate2::Compression::fast());
                            e.write_all(raw)?;
                            e.finish()?
                        }
                        _ => zstd::encode_all(&raw[..], 1)?,
                    };
                    out.put_slice(&packed);
                    Ok(())
                }),
            )
            .unwrap();
            let mut req = client::produce_request(TOPIC, vec![(0, buf.freeze())], -1);
            let rejected = reject_invalid(&b, &mut req);
            assert!(rejected.is_empty(), "{name} batch refused: {:?}", rejected[0].1.error_message);
            let resp = add_rejected(data::produce(&b, req, 9).await, rejected);
            assert_eq!(resp.responses[0].partition_responses[0].error_code, 0, "{name}");
        }
        assert_eq!(tick(&mut s, &b, 200).await, 3);
        assert_eq!(target(&b).await, ["lz4", "gzip", "zstd"]);
        drop((s, b));
        std::fs::remove_dir_all(&dir).unwrap();
    }

    #[tokio::test]
    async fn due_order_past_due_and_headers() {
        let dir = tmpdir("order");
        let b = broker(&dir);
        let mut s = Sched::recover(&b, 0, INDEX_CAP).await.unwrap();
        at(&b, "c", 3000).await;
        at(&b, "a", 1000).await;
        at(&b, "b", 2000).await;
        assert_eq!(tick(&mut s, &b, 999).await, 0);
        assert_eq!(tick(&mut s, &b, 1500).await, 1);
        assert_eq!(target(&b).await, ["a"]);
        assert_eq!(tick(&mut s, &b, 5000).await, 2);
        assert_eq!(target(&b).await, ["a", "b", "c"], "same key, one partition, due order");
        // Past due (behind the cursor already): delivered on the next round.
        at(&b, "late", 10).await;
        assert_eq!(tick(&mut s, &b, 5001).await, 1);
        // Headers: control headers stripped, others kept; partition by key like Kafka.
        schedule(&b, rec(Some("key9"), "h", 1, &[(H_TARGET, "t"), (H_AFTER, "0"), ("trace", "x")])).await.unwrap();
        assert_eq!(tick(&mut s, &b, 5002).await, 1);
        let p = (crate::cli::murmur2(b"key9") & 0x7fff_ffff) % 3;
        let got = read(&b, "t", p, 0, 1 << 20, 0).await.unwrap();
        let r = got.iter().find(|r| r.value.as_deref() == Some(b"h")).unwrap();
        assert_eq!(r.headers.len(), 1);
        assert_eq!(header(r, "trace"), Some(&b"x"[..]));
        assert_eq!(r.producer_id, s.pid);
        drop((s, b));
        std::fs::remove_dir_all(&dir).unwrap();
    }

    #[tokio::test]
    async fn restart_and_crash_never_lose_or_duplicate() {
        let dir = tmpdir("crash");
        let b = broker(&dir);
        let mut s = Sched::recover(&b, 0, INDEX_CAP).await.unwrap();
        for i in 0..6 {
            at(&b, &format!("m{i}"), 1000 * (i + 1)).await;
        }
        assert_eq!(tick(&mut s, &b, 2000).await, 2); // m0, m1 delivered
        // Crash after the intent is durable but before delivering m2.
        s.scan(&b, 0).await.unwrap();
        let groups = s.plan(&b, 3000).await.unwrap();
        assert_eq!(groups.len(), 1);
        drop((s, groups, b));

        // Restart (store reopened from disk): the intent is replayed, m2 delivered once.
        let b = broker(&dir);
        let mut s = Sched::recover(&b, 0, INDEX_CAP).await.unwrap();
        assert_eq!(target(&b).await, ["m0", "m1", "m2"]);
        assert_eq!(s.heap.len(), 3);
        // Crash after delivering m3, before any further state write.
        assert_eq!(tick(&mut s, &b, 4000).await, 1);
        drop((s, b));
        let b = broker(&dir);
        let mut s = Sched::recover(&b, 0, INDEX_CAP).await.unwrap();
        assert_eq!(target(&b).await, ["m0", "m1", "m2", "m3"], "replayed intent deduplicated");
        // Due while "down": delivered right after restart, still once.
        assert_eq!(tick(&mut s, &b, 99_000).await, 2);
        assert_eq!(target(&b).await, ["m0", "m1", "m2", "m3", "m4", "m5"]);
        drop((s, b));
        let b = broker(&dir);
        let mut s = Sched::recover(&b, 0, INDEX_CAP).await.unwrap();
        assert_eq!(tick(&mut s, &b, 99_000).await, 0);
        assert_eq!(target(&b).await.len(), 6);
        drop((s, b));
        std::fs::remove_dir_all(&dir).unwrap();
    }

    #[tokio::test]
    async fn big_rounds_split_into_batches_and_survive_a_crash_mid_delivery() {
        let dir = tmpdir("split");
        let b = broker(&dir);
        let mut s = Sched::recover(&b, 0, INDEX_CAP).await.unwrap();
        let big = "x".repeat(300_000);
        for i in 0..3 {
            at(&b, &big, 1000 + i).await;
        }
        s.scan(&b, 0).await.unwrap();
        let mut groups = s.plan(&b, 2000).await.unwrap();
        let seqs: Vec<i32> = groups.iter().map(|g| g.0.seq).collect();
        assert_eq!(seqs, [0, 1, 2], "one record per batch for one partition, consecutive sequences");
        groups.truncate(1);
        s.deliver(&b, groups, 2000).await.unwrap(); // crash after the first of three batches
        drop((s, b));
        let b = broker(&dir);
        let _s = Sched::recover(&b, 0, INDEX_CAP).await.unwrap();
        assert_eq!(target(&b).await.len(), 3);
        drop((_s, b));
        std::fs::remove_dir_all(&dir).unwrap();
    }

    #[tokio::test]
    async fn delivered_segments_are_deleted() {
        let dir = tmpdir("gc");
        let b = broker(&dir);
        b.store.set_topic_configs(TOPIC, &[("segment.bytes".into(), Some("1048576".into()))]).unwrap();
        let mut s = Sched::recover(&b, 0, INDEX_CAP).await.unwrap();
        let big = "x".repeat(300_000);
        for i in 0..8 {
            at(&b, &big, 1000 + i).await;
        }
        at(&b, "far", 1_000_000).await;
        let mut n = 0;
        for _ in 0..5 {
            n += tick(&mut s, &b, 2000).await; // a scan reads one segment
        }
        assert_eq!(n, 8);
        let lw = s.low_watermark();
        assert!(lw == s.intent_min && lw < 8, "pinned by the last intent, not the far record at 8");
        assert!(b.store.delete_before(TOPIC, 0, lw).unwrap() > 0);
        let (start, _) = bounds(&b, TOPIC, 0).await.unwrap();
        assert!(start > 0 && start <= lw);
        // Still recoverable and the pending one still delivered once.
        drop((s, b));
        let b = broker(&dir);
        let mut s = Sched::recover(&b, 0, INDEX_CAP).await.unwrap();
        assert_eq!(tick(&mut s, &b, 2_000_000).await, 1);
        assert_eq!(target(&b).await.len(), 9);
        drop((s, b));
        std::fs::remove_dir_all(&dir).unwrap();
    }

    #[tokio::test]
    async fn bounded_index_rereads_far_future_from_log() {
        let dir = tmpdir("cap");
        let b = broker(&dir);
        let mut s = Sched::recover(&b, 0, 4).await.unwrap();
        let dues = [9, 3, 7, 1, 8, 2, 10, 6, 4, 5];
        for d in dues {
            at(&b, &d.to_string(), d * 10_000).await;
        }
        s.scan(&b, 0).await.unwrap();
        assert!(s.heap.len() <= 4 && s.far_from.is_some());
        let mut delivered = 0;
        for now in (0..=12).map(|i| i * 10_000) {
            delivered += s.step(&b, now).await.unwrap();
            assert!(s.heap.len() <= 4);
        }
        assert_eq!(delivered, 10);
        let want: Vec<String> = (1..=10).map(|d| d.to_string()).collect();
        assert_eq!(target(&b).await, want, "due order across horizon reloads");
        drop((s, b));
        std::fs::remove_dir_all(&dir).unwrap();
    }

    /// Instant.parse rules the ISO form must follow: no day past the month's end, leap years,
    /// offsets; epoch ms at both ends of i64 (Pulsar's deliverAt accepts any long).
    #[test]
    fn due_time_edge_cases() {
        for bad in [
            "2026-02-29T00:00:00Z",
            "2026-04-31T00:00:00Z",
            "2100-02-29T00:00:00Z",
            "2026-01-00T00:00:00Z",
            "2026-01-01T24:00:00Z",
            "2026-01-01T00:00:00+0530",
        ] {
            assert_eq!(parse_iso(bad), None, "{bad}");
        }
        assert_eq!(parse_iso("2024-02-29T00:00:00Z"), Some(1_709_164_800_000));
        assert_eq!(parse_iso("2000-02-29T23:59:59.999-00:30"), Some(951_870_599_999));
        let due = |v: &str| parse(&rec(None, "v", 5, &[(H_TARGET, "t"), (H_AT, v)])).map(|d| d.0);
        assert_eq!(due("-1"), Ok(-1));
        assert_eq!(due(&i64::MAX.to_string()), Ok(i64::MAX));
        assert!(due("9223372036854775808").is_err());
        assert_eq!(due("  42 "), Ok(42));
        let after = |v: &str, ts: i64| parse(&rec(None, "v", ts, &[(H_TARGET, "t"), (H_AFTER, v)])).map(|d| d.0);
        assert_eq!(after(&i64::MAX.to_string(), 5), Ok(i64::MAX)); // saturates, no overflow
        assert!(after("1", -1).is_err()); // no record timestamp
        let mut r = rec(None, "v", 5, &[(H_AT, "1")]);
        r.headers.insert(StrBytes::from_static_str(H_TARGET), Some(Bytes::from_static(b"\xff\xfe")));
        assert!(parse(&r).unwrap_err().contains("not UTF-8"));
        let mut r = rec(None, "v", 5, &[(H_AT, "1")]);
        r.headers.insert(StrBytes::from_static_str(H_TARGET), None); // null header value
        assert!(parse(&r).unwrap_err().contains("empty"));
    }

    /// Far-future records are never delivered early and don't overflow the cursor; a clock that
    /// jumps back (NTP step, paused VM) never re-delivers what was sent.
    #[tokio::test]
    async fn far_future_and_clock_jumps() {
        let dir = tmpdir("clock");
        let b = broker(&dir);
        let mut s = Sched::recover(&b, 0, INDEX_CAP).await.unwrap();
        at(&b, "never", i64::MAX).await;
        at(&b, "soon", 2000).await;
        assert_eq!(tick(&mut s, &b, 5000).await, 1);
        assert_eq!(tick(&mut s, &b, 1000).await, 0, "clock went back: nothing again");
        at(&b, "mid", 3000).await; // due before the cursor already passed: delivered once
        assert_eq!(tick(&mut s, &b, 1000).await, 1);
        assert_eq!(tick(&mut s, &b, now_ms()).await, 0);
        // Due at i64::MAX is an ordinary pending record, not "beyond the index horizon".
        assert_eq!((s.heap.len(), s.far_from), (1, None));
        drop(s);
        let mut s = Sched::recover(&b, 0, INDEX_CAP).await.unwrap();
        assert_eq!(tick(&mut s, &b, now_ms()).await, 0, "restart: nothing re-sent");
        assert_eq!(s.heap.len(), 1);
        let mut got = target(&b).await;
        got.sort();
        assert_eq!(got, ["mid", "soon"]);
        drop((s, b));
        std::fs::remove_dir_all(&dir).unwrap();
    }

    /// The target topic is deleted before the record is due: the record is dropped (logged), the
    /// scheduler keeps going. Recreated under the same name, deliveries start over at sequence 0
    /// for the new topic instead of failing as out of order (and then being skipped as "already
    /// delivered" on the replay).
    #[tokio::test]
    async fn target_deleted_or_recreated() {
        let dir = tmpdir("target");
        let b = broker(&dir);
        let mut s = Sched::recover(&b, 0, INDEX_CAP).await.unwrap();
        at(&b, "first", 1000).await;
        assert_eq!(tick(&mut s, &b, 1000).await, 1);
        at(&b, "gone", 2000).await;
        b.store.delete_topic("t").unwrap();
        assert_eq!(tick(&mut s, &b, 2000).await, 0);
        b.store.create_topic("t", 3).unwrap();
        at(&b, "again", 3000).await;
        assert_eq!(tick(&mut s, &b, 3000).await, 1);
        assert_eq!(target(&b).await, ["again"]);
        drop((s, b));
        std::fs::remove_dir_all(&dir).unwrap();
    }
}
