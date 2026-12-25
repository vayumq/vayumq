// SPDX-License-Identifier: AGPL-3.0-only
// Copyright (c) 2026 Cubiconix Technologies Private Limited

//! Scheduled topics (delayed delivery). Any Kafka client schedules a record by producing it to
//! `vayu.schedule` with headers `vayu-target` (topic) and `vayu-deliver-at` (epoch ms or
//! ISO-8601 UTC/offset) or `vayu-deliver-after` (ms after the record timestamp, i.e. the
//! producer's clock, as Pulsar's `deliverAfter` = client now + delay, TypedMessageBuilderImpl.java).
//! At its due time the record is appended to the target with its key, value and other headers
//! (the three `vayu-*` headers are stripped, the timestamp is the delivery time); keyed records go
//! to murmur2(key) % partitions like Kafka's default partitioner, so they share a partition with
//! the key's unscheduled records; null keys go to schedule offset % partitions.
//!
//! Storage (Kafka's internal-topic pattern, replicated in cluster mode):
//!   `vayu.schedule`          the pending records themselves, retention off; whole segments below
//!                            the lowest offset needed for delivery or replay are deleted.
//!   `__vayu_schedule_state`  one partition per schedule partition; retention keeps the latest
//!                            committed state even while its successor is being replicated.
//!
//! Progress is a time cursor, not a set of acked offsets: records are delivered in (due, offset)
//! order, so with state (K, S) the delivered records are exactly those with offset < S and
//! (due, offset) <= K. A record that arrives already past K ("late", e.g. a past due time) is
//! delivered by the next state write, which also advances S over it.
//!
//! Exactly once: every state record is made durable (acks=all) *before* delivery and lists it as
//! an intent with target partitions, producer sequences and schedule offsets. Recovery replays
//! the last intent with the original producer id and sequences. Kafka's idempotent-producer check
//! deduplicates recorded batches. Cluster intents each use a fresh producer id and sequences
//! starting at zero, so a later sequence also proves that an older batch of the intent landed.
//!
//! In a cluster, each schedule partition leader runs a scheduler. Destination leaders check the
//! source and destination epochs against the metadata quorum before admitting a write. On takeover
//! the scheduler compare-and-appends the last committed state at its expected log end before
//! replaying it. A delivery already admitted before fencing is covered by the same replay and
//! deduplication. Planned deliveries name the target topic id so they cannot cross a recreation.
//! A destination leader change interrupts RPCs to the old destination so recovery can follow
//! the new leader while the old broker is still paused.
//! Garbage collection advances the replicated log start only below pending and replay offsets.
//!
//! Index: per partition a binary heap of (due ms, offset), 16 bytes per pending record; payloads
//! stay in the log and are read back when due. That is the in-memory part of Pulsar's
//! delayed-delivery trackers (InMemoryDelayedDeliveryTracker / the TripleLongPriorityQueue of
//! (timestamp, ledgerId, entryId) in BucketDelayedDeliveryTracker): one heap, one wakeup for the
//! earliest entry, never one timer per message. Memory is capped like a timing wheel's overflow
//! (Kafka TimingWheel.java): past `INDEX_CAP` entries the latest-due half is dropped and a horizon
//! H remembered; records due >= H are re-read from the log (from the lowest dropped offset) when H
//! comes near. The cap is soft when many records share a due millisecond (see `evict`).
// Limit: no on-disk index snapshot, restart re-reads the pending part of the log; Pulsar-style
// bucket snapshots (bucket/ImmutableBucket.java) if startup with 100M+ pending is too slow.
// Limit: a delivery replayed after a restart is deduplicated by producer state, which expires after
// producer.id.expiration.ms (default 1 day): a broker down longer than that may deliver it twice

use std::cmp::Reverse;
use std::collections::{BinaryHeap, HashMap, HashSet};
use std::io;
use std::sync::Arc;
use std::time::{Duration, Instant};

use anyhow::{Context, Result, bail};
use bytes::{Buf, Bytes, BytesMut};
use kafka_protocol::indexmap::IndexMap;
use kafka_protocol::messages::fetch_request::{FetchPartition, FetchTopic};
use kafka_protocol::messages::list_offsets_request::{ListOffsetsPartition, ListOffsetsTopic};
use kafka_protocol::messages::produce_response::{BatchIndexAndErrorMessage, PartitionProduceResponse};
use kafka_protocol::messages::*;
use kafka_protocol::protocol::StrBytes;
use kafka_protocol::records::{Compression, Record, RecordBatchEncoder, RecordEncodeOptions, TimestampType};
use serde::{Deserialize, Serialize};
use uuid::Uuid;

use crate::client::{self, topic_name};
use crate::cluster::{Cluster, Cmd, rpc};
use crate::data::{self, Role};
use crate::server::Broker;

pub const TOPIC: &str = "vayu.schedule";
pub const STATE_TOPIC: &str = "__vayu_schedule_state";
pub const H_TARGET: &str = "vayu-target";
pub const H_AT: &str = "vayu-deliver-at";
pub const H_AFTER: &str = "vayu-deliver-after";

pub fn internal_topic(name: &str) -> bool {
    matches!(name, TOPIC | STATE_TOPIC)
}

const CORRUPT_MESSAGE: i16 = 2;
const INVALID_TOPIC_EXCEPTION: i16 = 17;
const TOPIC_ALREADY_EXISTS: i16 = 36;
const INVALID_PARTITIONS: i16 = 37;
const OUT_OF_ORDER_SEQUENCE_NUMBER: i16 = 45;
const FENCED_LEADER_EPOCH: i16 = 74;
const REQUEST_TIMED_OUT: i16 = 7;
const INVALID_RECORD: i16 = 87;
const MESSAGE_TOO_LARGE: i16 = 10;
const RECORD_LIST_TOO_LARGE: i16 = 18;
const INVALID_TIMESTAMP: i16 = 32;

/// Longest idle wait between scans; also bounds how late a newly produced due record is noticed.
const TICK_MS: i64 = 100;
/// Bytes of new schedule records read per scan.
const SCAN_BYTES: i32 = 1 << 20;
/// Most records / payload bytes delivered per state write (one batch per target partition).
const MAX_BATCH: usize = 2000;
const MAX_BATCH_BYTES: usize = 4 << 20;
/// Delivery batches stay under the default max.message.bytes (1 MiB) of target topics, and under
/// the target's own if it is lower.
const DELIVERY_BYTES: usize = 512 << 10;
/// Upper bound of a record's framing (varints, header counts) on top of key/value/header bytes.
const RECORD_OVERHEAD: usize = 32;
/// In-memory index entries per schedule partition before far-future entries are dropped.
const INDEX_CAP: usize = 1 << 20;
/// Re-read dropped entries this long before the horizon is reached.
const LOOKAHEAD_MS: i64 = 1000;
const GC_EVERY: Duration = Duration::from_secs(10);
const WRITE_TIMEOUT: Duration = Duration::from_secs(10);
pub const FENCE_TIMEOUT: Duration = Duration::from_secs(2);
const LEADERSHIP_TICK: Duration = Duration::from_millis(250);
const STATE_CONFIGS: [(&str, &str); 3] =
    [("retention.ms", "-1"), ("retention.bytes", "1048576"), ("segment.bytes", "1048576")];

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
/// Scheduled records skipped because their target refused them, all partitions.
pub static UNDELIVERABLE: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);
/// The broker's audit stream, if one is configured (set at startup).
pub static AUDIT: std::sync::OnceLock<Arc<crate::audit::Audit>> = std::sync::OnceLock::new();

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
            let (hours, minutes) = (num(at + 1, 2)?, num(at + 4, 2)?);
            if minutes > 59 || hours > 18 || (hours == 18 && minutes != 0) {
                return None;
            }
            let m = hours * 60 + minutes;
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
        let internal =
            *t.name.0 == *STATE_TOPIC || b.store.is_audit_topic(&t.name) || crate::server::old_cdc_topic(&t.name);
        if !internal && *t.name.0 != *TOPIC {
            continue;
        }
        t.partition_data.retain(|p| {
            let err = if internal {
                Some((INVALID_TOPIC_EXCEPTION, None, format!("Cannot append to internal topic {}", t.name.as_str())))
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
        if internal_topic(&target) || b.store.is_audit_topic(&target) || crate::server::old_cdc_topic(&target) {
            return Err(bad(format!("{H_TARGET} cannot be the internal topic {target}")));
        }
        if target_info(b, &target).is_none() {
            return Err(bad(format!("unknown {H_TARGET} topic {target:?} (create it first)")));
        }
        if let Some(code) = refused(b, &target, r) {
            let msg = format!("{TOPIC}: record {i}: the target topic {target} refuses it as delivered: error {code}");
            return Err((code, Some(i as i32), msg));
        }
    }
    Ok(())
}

/// The error the target gives this record as it would be delivered (alone), if any.
fn refused(b: &Broker, target: &str, r: &Record) -> Option<i16> {
    let batch = encode_delivery(std::slice::from_ref(r), -1, -1, now_ms()).ok()?;
    b.store.check_append(target, &batch).err()
}

/// Errors after which a delivery can never succeed, whatever is retried (the target's record
/// validation); others (not leader, timeouts) are retried.
fn permanent(code: i16) -> bool {
    matches!(code, CORRUPT_MESSAGE | MESSAGE_TOO_LARGE | INVALID_TOPIC_EXCEPTION | RECORD_LIST_TOO_LARGE)
        || matches!(code, INVALID_TIMESTAMP | INVALID_RECORD)
}

/// A scheduled record its target refuses for good: skipped, so the partition keeps delivering.
fn undeliverable(p: i32, offset: i64, target: &str, code: i16) {
    tracing::error!("{TOPIC}-{p}@{offset}: target {target} refuses the scheduled record (error {code}); skipping it");
    crate::metrics::add(&UNDELIVERABLE, 1);
    if let Some(audit) = AUDIT.get() {
        let resource = format!("{TOPIC}-{p}@{offset} -> {target} (error {code})");
        audit.emit("vayu-scheduler", "", "schedule_deliver", &resource, "failure", "target refused the record");
    }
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
// Broker-internal client helpers: the same log validation, durability and dedup as clients.

pub(crate) fn target_info(b: &Broker, topic: &str) -> Option<(Uuid, i32)> {
    match &b.cluster {
        Some(c) => c.topic_info(topic),
        None => b.store.topic(topic).map(|t| (t.id, t.partitions)),
    }
}

#[derive(Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub(crate) struct Owner {
    id: Uuid,
    p: i32,
    node: i32,
    epoch: i32,
}

impl Owner {
    fn matches(self, leader: Option<(Uuid, i32, i32)>) -> bool {
        leader == Some((self.id, self.node, self.epoch))
    }
}

/// `None` means a single-node store. Cluster routes use the metadata epoch even for local calls.
fn route(b: &Broker, topic: &str, p: i32) -> Result<Option<(Owner, Option<String>)>> {
    let Some(c) = &b.cluster else { return Ok(None) };
    let (id, node, epoch) = c.partition_leader(topic, p).with_context(|| format!("no leader for {topic}-{p}"))?;
    let addr = if node == b.node_id {
        None
    } else {
        Some(c.addr_of(node).with_context(|| format!("no internal address for node {node} leading {topic}-{p}"))?)
    };
    Ok(Some((Owner { id, p, node, epoch }, addr)))
}

/// `rpc::SCHEDULE`: u32 JSON header length, header, then the raw batch for Append.
#[derive(Serialize, Deserialize)]
struct Rpc<'a> {
    topic: &'a str,
    dest: Owner,
    op: Op,
}

#[derive(Serialize, Deserialize)]
enum Op {
    Append { owner: Option<Owner>, expect_next: Option<i64>, due: Option<i64>, replay: bool },
    Read { at: i64, max_bytes: i32 },
    Bounds,
}

async fn call(b: &Broker, addr: String, req: Rpc<'_>, batch: &[u8]) -> Result<Vec<u8>> {
    let Rpc { topic, dest, .. } = &req;
    let Owner { id, p, node, epoch } = *dest;
    let c = b.cluster.as_ref().context("scheduler RPC requires cluster mode")?;
    let head = serde_json::to_vec(&req)?;
    let mut body = Vec::with_capacity(4 + head.len() + batch.len());
    body.extend((head.len() as u32).to_be_bytes());
    body.extend(head);
    body.extend_from_slice(batch);
    // Limit: fresh internal connection per call, as for transaction markers.
    let mut conn = rpc::Conn::new(addr);
    tokio::select! {
        biased;
        _ = c.wait_for_leader_change(topic, p, (id, node, epoch)) => {
            bail!("scheduler RPC to {topic}-{p} interrupted: node {node} lost leadership in epoch {epoch}");
        }
        reply = conn.call(rpc::SCHEDULE, &body, WRITE_TIMEOUT + Duration::from_secs(5)) => {
            reply.with_context(|| format!("scheduler RPC to {topic}-{p} on node {node} in epoch {epoch}"))
        }
    }
}

/// Serves an internal request directly on the partition leader, like `rpc::TXN`.
pub async fn serve_rpc(b: &Broker, mut body: &[u8]) -> io::Result<Vec<u8>> {
    let size = body.try_get_u32().map_err(io::Error::other)? as usize;
    let (head, batch) = body.split_at_checked(size).ok_or_else(|| io::Error::other("short scheduler header"))?;
    let req = serde_json::from_slice(head).map_err(io::Error::other)?;
    serve_local(b, req, batch, 0).await.map_err(io::Error::other)
}

fn local_owner(b: &Broker, topic: &str, dest: Owner) -> bool {
    dest.node == b.node_id
        && b.store.topic(topic).is_some_and(|t| t.id == dest.id)
        && b.store.replica_role(topic, dest.p) == Some((Role::Leader, dest.epoch))
}

async fn serve_local(b: &Broker, req: Rpc<'_>, batch: &[u8], wait_ms: i32) -> Result<Vec<u8>> {
    let Rpc { topic, dest, op } = req;
    let p = dest.p;
    if let Op::Append { owner, expect_next, due, replay } = op {
        let c = b.cluster.as_ref().context("scheduler RPC requires cluster mode")?;
        let started = Instant::now();
        // Registry writes have a single owner (the destination). Scheduler writes also
        // fence the source, which can be led by a different broker.
        if owner.is_none()
            && (topic != crate::registry::TOPIC || p != 0 || expect_next.is_none() || replay || due.is_some())
        {
            bail!("invalid internal compare-and-append");
        }
        let meta = c
            .schedule_metadata(owner.map_or(p, |o| o.p), &[(topic, p)])
            .await
            .with_context(|| format!("checking ownership of {topic}-{p}"))?;
        let code = if owner.is_none_or(|o| o.matches(meta.owner))
            && dest.matches(meta.destinations.first().and_then(|d| d.leader))
        {
            b.store
                .append_scheduled(
                    (topic, dest.id, p),
                    batch,
                    expect_next,
                    replay,
                    |epoch| {
                        if started.elapsed() >= FENCE_TIMEOUT
                            || owner.is_some_and(|o| !o.matches(c.partition_leader(TOPIC, o.p)))
                            || !dest.matches(c.partition_leader(topic, p))
                            || epoch != Some(dest.epoch)
                            || dest.node != b.node_id
                        {
                            return Err(FENCED_LEADER_EPOCH);
                        }
                        if due.is_some_and(|ms| now_ms() < ms) {
                            return Err(REQUEST_TIMED_OUT);
                        }
                        Ok(())
                    },
                    WRITE_TIMEOUT,
                )
                .await
        } else {
            FENCED_LEADER_EPOCH
        };
        return Ok(code.to_be_bytes().to_vec());
    }

    if !local_owner(b, topic, dest) {
        bail!("{topic}-{p}: no longer local leader in epoch {}", dest.epoch);
    }
    let reply = match op {
        Op::Read { at, max_bytes } => read_local(b, topic, p, at, max_bytes, wait_ms, dest.epoch).await?.to_vec(),
        Op::Bounds => serde_json::to_vec(&bounds_local(b, topic, p, dest.epoch).await?)?,
        Op::Append { .. } => unreachable!(),
    };
    if !local_owner(b, topic, dest) {
        bail!("{topic}-{p}: leadership changed during read in epoch {}", dest.epoch);
    }
    Ok(reply)
}

pub(crate) async fn read(
    b: &Broker,
    topic: &str,
    p: i32,
    at: i64,
    max_bytes: i32,
    wait_ms: i32,
) -> Result<Vec<Record>> {
    let records = read_batches(b, topic, p, at, max_bytes, wait_ms).await?;
    Ok(client::decode(records)?.into_iter().filter(|r| r.offset >= at).collect())
}

pub(crate) async fn read_batches(
    b: &Broker,
    topic: &str,
    p: i32,
    at: i64,
    max_bytes: i32,
    wait_ms: i32,
) -> Result<Bytes> {
    let records = match route(b, topic, p)? {
        None => read_local(b, topic, p, at, max_bytes, wait_ms, -1).await?,
        Some((dest, addr)) => {
            let req = Rpc { topic, dest, op: Op::Read { at, max_bytes } };
            match addr {
                None => serve_local(b, req, &[], wait_ms).await?,
                Some(addr) => call(b, addr, req, &[]).await?,
            }
            .into()
        }
    };
    Ok(records)
}

async fn read_local(
    b: &Broker,
    topic: &str,
    p: i32,
    at: i64,
    max_bytes: i32,
    wait_ms: i32,
    epoch: i32,
) -> Result<Bytes> {
    let req = FetchRequest::default()
        .with_replica_id(BrokerId(-1))
        .with_max_wait_ms(wait_ms)
        .with_min_bytes(1)
        .with_max_bytes(max_bytes)
        .with_topics(vec![FetchTopic::default().with_topic(topic_name(topic)).with_partitions(vec![
            FetchPartition::default().with_partition(p).with_fetch_offset(at)
                .with_current_leader_epoch(epoch).with_partition_max_bytes(max_bytes),
        ])]);
    let resp = data::fetch(b, req, 12).await;
    let r = &resp.responses[0].partitions[0];
    if r.error_code != 0 {
        bail!("read {topic}-{p} at {at}: error {}", r.error_code);
    }
    Ok(r.records.clone().unwrap_or_default())
}

/// (log start, high watermark).
pub(crate) async fn bounds(b: &Broker, topic: &str, p: i32) -> Result<(i64, i64)> {
    let Some((dest, addr)) = route(b, topic, p)? else { return bounds_local(b, topic, p, -1).await };
    let req = Rpc { topic, dest, op: Op::Bounds };
    let reply = match addr {
        None => serve_local(b, req, &[], 0).await?,
        Some(addr) => call(b, addr, req, &[]).await?,
    };
    Ok(serde_json::from_slice(&reply)?)
}

async fn bounds_local(b: &Broker, topic: &str, p: i32, epoch: i32) -> Result<(i64, i64)> {
    let mut out = [0; 2];
    for (i, ts) in [-2, -1].into_iter().enumerate() {
        let req = ListOffsetsRequest::default().with_replica_id(BrokerId(-1)).with_topics(vec![
            ListOffsetsTopic::default().with_name(topic_name(topic)).with_partitions(vec![
                ListOffsetsPartition::default()
                    .with_partition_index(p)
                    .with_current_leader_epoch(epoch)
                    .with_timestamp(ts),
            ]),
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

async fn append_cluster(b: &Broker, (topic, p, id): (&str, i32, Option<Uuid>), op: Op, batch: &[u8]) -> Result<i16> {
    let Some((dest, addr)) = route(b, topic, p)? else { bail!("{topic}-{p}: scheduler route requires cluster mode") };
    if id.is_some_and(|id| dest.id != id) {
        bail!("{topic}-{p}: target incarnation changed");
    }
    let req = Rpc { topic, dest, op };
    let reply = match addr {
        None => serve_local(b, req, batch, 0).await?,
        Some(addr) => call(b, addr, req, batch).await?,
    };
    let code = reply.try_into().ok().context("invalid scheduler append reply")?;
    Ok(i16::from_be_bytes(code))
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

fn local_leader(b: &Broker, p: i32) -> Option<Owner> {
    let (id, node, epoch) = b.cluster.as_ref()?.partition_leader(TOPIC, p)?;
    let owner = Owner { id, p, node, epoch };
    local_owner(b, TOPIC, owner).then_some(owner)
}

fn check_owner(b: &Broker, owner: Option<Owner>) -> Result<()> {
    if let Some(owner) = owner
        && local_leader(b, owner.p) != Some(owner)
    {
        bail!("{TOPIC}-{}: scheduler lost leadership in epoch {}", owner.p, owner.epoch);
    }
    Ok(())
}

/// Append one batch only if the durable prefix used to plan it is still the entire
/// log. The partition checks expect_next under its append lock, before waiting for all ISR.
pub(crate) async fn compare_append(
    b: &Broker,
    target: (&str, i32, Option<Uuid>),
    end: i64,
    batch: &[u8],
    owner: Option<Owner>,
) -> Result<i16> {
    let (topic, p, _) = target;
    if b.cluster.is_none() {
        if let Some(id) = target.2 {
            return Ok(b
                .store
                .append_scheduled((topic, id, p), batch, Some(end), false, |_| Ok(()), WRITE_TIMEOUT)
                .await);
        }
        return Ok(b.store.append_replicated_at(topic, p, batch, Some(end), WRITE_TIMEOUT).await);
    }
    append_cluster(b, target, Op::Append { owner, expect_next: Some(end), due: None, replay: false }, batch).await
}

async fn write_state(b: &Arc<Broker>, p: i32, end: i64, value: Bytes, now: i64, owner: Option<Owner>) -> Result<()> {
    let batch = client::encode_batch([(None, Some(value))], now)?;
    check_owner(b, owner)?;
    let code = compare_append(b, (STATE_TOPIC, p, None), end, &batch, owner).await?;
    if code != 0 {
        bail!("{TOPIC}-{p}: writing scheduler state at {STATE_TOPIC}-{p}@{end}: error {code}");
    }
    Ok(())
}

// ---------------------------------------------------------------------------
// Scheduler state record (value of the last record in __vayu_schedule_state-<p>):
// version u8 (1 or 2) | K due i64 | K offset i64 | S i64 | producer id i64 | groups u32,
// per group: topic (u16 len + utf8) | topic UUID (v2) | partition i32 | first seq i32
//            | n u32 | n x schedule offset i64.

#[derive(Clone, Debug, PartialEq)]
struct Group {
    topic: String,
    id: Option<Uuid>,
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
    let version = if st.groups.iter().any(|g| g.id.is_some()) { 2 } else { 1 };
    let mut v = vec![version];
    for x in [st.k.0, st.k.1, st.s, st.pid] {
        v.extend(x.to_be_bytes());
    }
    v.extend((st.groups.len() as u32).to_be_bytes());
    for g in &st.groups {
        v.extend((g.topic.len() as u16).to_be_bytes());
        v.extend(g.topic.as_bytes());
        if version == 2 {
            v.extend(g.id.unwrap_or_default().as_bytes());
        }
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
    let version = *take(1)?.first()?;
    if !matches!(version, 1 | 2) {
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
        let id = if version == 2 {
            let id = Uuid::from_slice(take(16)?).ok()?;
            (!id.is_nil()).then_some(id)
        } else {
            None
        };
        let part = i32::from_be_bytes(take(4)?.try_into().ok()?);
        let seq = i32::from_be_bytes(take(4)?.try_into().ok()?);
        let count = u32::from_be_bytes(take(4)?.try_into().ok()?);
        let offsets = (0..count).map(|_| Some(i64::from_be_bytes(take(8)?.try_into().ok()?))).collect::<Option<_>>()?;
        groups.push(Group { topic, id, part, seq, offsets });
    }
    if !b.is_empty() {
        return None;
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

/// Producer sequences while an intent is delivered: a group's planned sequence, or less by the
/// records skipped before it in the same target partition (sequences must stay contiguous).
/// Replay makes the same skips, so it uses the same sequences.
#[derive(Default)]
struct Seqs(HashMap<(String, Option<Uuid>, i32), i32>);

impl Seqs {
    fn next(&self, g: &Group) -> i32 {
        self.0.get(&(g.topic.clone(), g.id, g.part)).copied().unwrap_or(g.seq)
    }

    fn sent(&mut self, g: &Group, seq: i32, n: usize) {
        self.0.insert((g.topic.clone(), g.id, g.part), next_seq(seq, n));
    }
}

/// Kafka sequences wrap to 0 after i32::MAX (data.rs `Header::last_seq`).
fn next_seq(seq: i32, n: usize) -> i32 {
    ((seq as i64 + n as i64) % (i32::MAX as i64 + 1)) as i32
}

// ---------------------------------------------------------------------------
// Per-partition scheduler

struct Sched {
    p: i32,
    owner: Option<Owner>,
    /// Expected log end of the state partition, including the takeover write.
    state_end: i64,
    /// Delivered = offset < s && (due, offset) <= k (see module docs). Durable as of the last state write.
    k: (i64, i64),
    s: i64,
    pid: i64,
    /// Next sequence per target partition, keyed by topic id: a target deleted and recreated
    /// under the same name has no state for our producer id and must start again at 0.
    seqs: HashMap<(Uuid, i32), i32>,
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
    async fn recover(b: &Arc<Broker>, p: i32, cap: usize, owner: Option<Owner>) -> Result<Sched> {
        check_owner(b, owner)?;
        let (start, hw) = bounds(b, TOPIC, p).await?;
        let (_, end) = bounds(b, STATE_TOPIC, p).await?;
        let mut st = State { k: (i64::MIN, i64::MIN), s: start, pid: -1, groups: vec![] };
        let mut value = if end > 0 {
            let last = read(b, STATE_TOPIC, p, end - 1, 1, 0).await?.into_iter().find(|r| r.offset == end - 1);
            let value = last
                .and_then(|r| r.value)
                .with_context(|| format!("scheduler state record missing at {STATE_TOPIC}-{p}@{}", end - 1))?;
            // Refuse to run rather than guess: a fresh state would deliver everything again.
            st = decode_state(&value)
                .with_context(|| format!("corrupt scheduler state at {STATE_TOPIC}-{p}@{}", end - 1))?;
            value
        } else {
            encode_state(&st).into()
        };
        if st.s > hw {
            if owner.is_some() {
                bail!("{TOPIC}-{p}: state is ahead of the high watermark ({} > {hw})", st.s);
            }
            tracing::warn!(
                "{TOPIC}-{p}: state is ahead of the log ({} > {hw}); topic was recreated, starting fresh",
                st.s
            );
            st = State { k: (i64::MIN, i64::MIN), s: start, pid: -1, groups: vec![] };
            value = encode_state(&st).into();
        }
        // Compare against the log end, not just the high watermark used for the read. If a
        // concurrent or still-uncommitted write follows the state we read, retry recovery.
        write_state(b, p, end, value, now_ms(), owner).await?;
        let mut s = Sched {
            p,
            owner,
            state_end: end + 1,
            k: st.k,
            s: st.s.max(start),
            pid: if owner.is_none() { new_pid(b).await? } else { -1 },
            seqs: HashMap::new(),
            heap: BinaryHeap::new(),
            horizon: i64::MAX,
            far_from: None,
            cap,
            late: vec![],
            intent_min: st.groups.iter().flat_map(|g| g.offsets.iter().copied()).min().unwrap_or(i64::MAX),
            delivered: 0,
        };
        let mut seqs = Seqs::default();
        for g in &st.groups {
            let recs = s.fetch(b, &g.offsets).await?;
            let seq = seqs.next(g);
            let sent = s.send(b, g, &recs, st.pid, seq, now_ms(), true).await?;
            seqs.sent(g, seq, sent);
            if sent > 0 {
                tracing::info!(
                    "{TOPIC}-{p}: replayed intent of {} records starting at offset {} to {}-{}",
                    recs.len(),
                    g.offsets[0],
                    g.topic,
                    g.part
                );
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
    /// Returns true when a clock rollback leaves an already-passed cursor ahead of a new record.
    async fn scan(&mut self, b: &Broker, wait_ms: i32, now: i64) -> Result<bool> {
        check_owner(b, self.owner)?;
        if self.late.iter().any(|r| parse(r).is_ok_and(|(due, _)| due > now)) {
            return Ok(true);
        }
        let mut late_bytes = self.late.iter().map(rec_size).sum::<usize>();
        for r in read(b, TOPIC, self.p, self.s, SCAN_BYTES, wait_ms).await? {
            let next = r.offset + 1;
            match parse(&r) {
                Ok((due, _)) if (due, r.offset) <= self.k => {
                    if due > now {
                        // Advancing S would mark this offset delivered on recovery. Leave it
                        // unread until the wall clock catches up and it can enter an intent.
                        return Ok(true);
                    }
                    late_bytes += rec_size(&r);
                    if self.late.len() == MAX_BATCH || (!self.late.is_empty() && late_bytes > MAX_BATCH_BYTES) {
                        break;
                    }
                    self.late.push(r);
                }
                Ok((due, _)) => self.index(due, r.offset),
                // Validated on produce, so only records written by an older broker get here.
                Err(e) => tracing::warn!("{TOPIC}-{}: skipping invalid record at {}: {e}", self.p, r.offset),
            }
            self.s = next;
        }
        Ok(false)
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
        if self.late.iter().any(|r| parse(r).is_ok_and(|(due, _)| due > now)) {
            return Ok(vec![]);
        }
        if self.far_from.is_some() && now.saturating_add(LOOKAHEAD_MS) >= self.horizon {
            let old = self.horizon;
            let from = self.far_from.take().expect("invariant: checked is_some above");
            self.horizon = i64::MAX;
            self.scan_range(b, from, self.s, old).await?;
        }
        // Never move k over records dropped from the index.
        let limit = if self.far_from.is_some() { now.min(self.horizon - 1) } else { now };
        let cap = MAX_BATCH - self.late.len();
        let mut taken = vec![];
        while taken.len() < cap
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
        let full = taken.len() < offsets.len() || taken.len() == cap;
        let k = if full { *taken.last().unwrap_or(&self.k) } else { (limit, i64::MAX) }.max(self.k);

        // Cluster replay can prove an evicted batch was applied using a later sequence of the
        // same intent. A fresh producer per intent keeps this range starting at 0 and non-wrapping.
        if self.owner.is_some() {
            self.pid = new_pid(b).await?;
        }
        let due: Vec<_> = std::mem::take(&mut self.late)
            .into_iter()
            .chain(recs)
            .filter_map(|r| parse(&r).ok().map(|(_, topic)| (r, topic)))
            .collect();
        let mut targets = HashMap::new();
        if let (Some(c), Some(owner)) = (&b.cluster, self.owner) {
            let names: HashSet<_> = due.iter().map(|(_, topic)| (topic.as_str(), -1)).collect();
            let names: Vec<_> = names.into_iter().collect();
            let meta = c.schedule_metadata(self.p, &names).await.with_context(|| {
                format!("{TOPIC}-{}: resolving targets for state offset {}", self.p, self.state_end)
            })?;
            if !owner.matches(meta.owner) {
                bail!("{TOPIC}-{}: scheduler fenced in epoch {}", self.p, owner.epoch);
            }
            anyhow::ensure!(names.len() == meta.destinations.len(), "incomplete scheduler target lookup");
            targets.extend(
                names.into_iter().zip(meta.destinations).map(|((topic, _), dest)| (topic.to_string(), dest.topic)),
            );
        }
        let mut groups: Vec<(Group, Vec<Record>, usize)> = vec![];
        for (r, target) in due {
            let info = match self.owner {
                Some(_) => targets.get(&target).copied().flatten(),
                None => target_info(b, &target),
            };
            let Some((id, partitions)) = info else {
                tracing::error!(
                    "{TOPIC}-{}: dropping scheduled record {}: target topic {target} no longer exists",
                    self.p,
                    r.offset
                );
                continue;
            };
            if let Some(code) = refused(b, &target, &r) {
                undeliverable(self.p, r.offset, &target, code);
                continue;
            }
            let part = match &r.key {
                Some(key) => (crate::cli::murmur2(key) & 0x7fff_ffff) % partitions,
                None => (r.offset % partitions as i64) as i32,
            };
            // Latest batch for this partition; a full one is followed by the next sequence range.
            let size = rec_size(&r) + RECORD_OVERHEAD;
            let last = groups
                .iter()
                .rposition(|(g, ..)| g.topic == target && g.id == self.owner.map(|_| id) && g.part == part);
            // Within the target's max.message.bytes too (61: the batch header).
            let max = b.store.max_message_bytes(&target).map_or(DELIVERY_BYTES, |m| (m as usize).saturating_sub(61));
            let i = match last {
                Some(i) if groups[i].2 + size <= DELIVERY_BYTES.min(max) => i,
                _ => {
                    let seq = match last {
                        Some(i) => next_seq(groups[i].0.seq, groups[i].1.len()),
                        None => *self.seqs.get(&(id, part)).unwrap_or(&0),
                    };
                    groups.push((
                        Group { topic: target, id: self.owner.map(|_| id), part, seq, offsets: vec![] },
                        vec![],
                        0,
                    ));
                    groups.len() - 1
                }
            };
            groups[i].0.offsets.push(r.offset);
            groups[i].1.push(r);
            groups[i].2 += size;
        }
        let groups: Vec<(Group, Vec<Record>)> = groups.into_iter().map(|(g, r, _)| (g, r)).collect();
        let st = State { k, s: self.s, pid: self.pid, groups: groups.iter().map(|g| g.0.clone()).collect() };
        write_state(b, self.p, self.state_end, encode_state(&st).into(), now, self.owner).await?;
        self.state_end += 1;
        self.k = k;
        self.intent_min = st.groups.iter().flat_map(|g| g.offsets.iter().copied()).min().unwrap_or(i64::MAX);
        Ok(groups)
    }

    /// Delivers one intent group at producer sequence `seq` (the group's, unless records before
    /// it in the intent were skipped). Returns how many records were appended, i.e. how many
    /// sequence numbers it used. A group refused with a permanent error is sent again one record
    /// per batch, so only a record its target refuses on its own is skipped; on replay the same
    /// happens when the group's sequence shows that part of it landed.
    #[allow(clippy::too_many_arguments)]
    async fn send(
        &self,
        b: &Arc<Broker>,
        g: &Group,
        recs: &[Record],
        pid: i64,
        seq: i32,
        now: i64,
        replay: bool,
    ) -> Result<usize> {
        let target = || format!("{}-{}", g.topic, g.part);
        let landed = |code| code == 0 || (replay && self.owner.is_none() && code == OUT_OF_ORDER_SEQUENCE_NUMBER);
        let Some(code) = self.try_send(b, g, recs, pid, seq, now, replay).await? else { return Ok(0) };
        let split = recs.len() > 1 && (permanent(code) || (replay && code == OUT_OF_ORDER_SEQUENCE_NUMBER));
        if !split && landed(code) {
            return Ok(recs.len());
        }
        if split {
            let mut n = 0;
            for (r, &offset) in recs.iter().zip(&g.offsets) {
                let one = Group { offsets: vec![offset], ..g.clone() };
                let Some(code) =
                    self.try_send(b, &one, std::slice::from_ref(r), pid, next_seq(seq, n), now, replay).await?
                else {
                    return Ok(n);
                };
                if landed(code) {
                    n += 1;
                } else if permanent(code) {
                    undeliverable(self.p, offset, &target(), code);
                } else {
                    let action = if replay { "replaying intent" } else { "delivering" };
                    bail!("{TOPIC}-{}@{offset}: {action} to {} one by one: error {code}", self.p, target());
                }
            }
            return Ok(n);
        }
        if permanent(code) {
            undeliverable(self.p, g.offsets[0], &target(), code);
            return Ok(0);
        }
        let action = if replay { "replaying intent" } else { "delivering" };
        bail!("{TOPIC}-{}@{}: {action} to {}: error {code}", self.p, g.offsets[0], target());
    }

    /// One append of `recs` as a batch at `seq`: the target's error code, None if the target
    /// was deleted (the records are dropped).
    #[allow(clippy::too_many_arguments)]
    async fn try_send(
        &self,
        b: &Arc<Broker>,
        g: &Group,
        recs: &[Record],
        pid: i64,
        seq: i32,
        now: i64,
        replay: bool,
    ) -> Result<Option<i16>> {
        check_owner(b, self.owner)?;
        let Some(first) = g.offsets.first() else { bail!("{TOPIC}-{}: empty scheduler intent", self.p) };
        let target = || format!("{}-{}", g.topic, g.part);
        let due = recs
            .iter()
            .try_fold(i64::MIN, |latest, r| parse(r).map(|(due, _)| latest.max(due)))
            .map_err(anyhow::Error::msg)?;
        let code = match self.owner {
            Some(owner) => {
                let c = b.cluster.as_ref().context("scheduler owner requires cluster mode")?;
                if g.id.is_some_and(|id| c.topic_deleted(id)) {
                    tracing::error!(
                        "{TOPIC}-{}@{first}: dropping {} scheduled records for deleted target {} ({:?})",
                        self.p,
                        recs.len(),
                        target(),
                        g.id
                    );
                    return Ok(None);
                }
                let batch = encode_delivery(recs, pid, seq, now_ms().max(due))?;
                append_cluster(
                    b,
                    (&g.topic, g.part, g.id),
                    Op::Append {
                        owner: Some(owner),
                        expect_next: None,
                        due: Some(due),
                        replay: replay && g.id.is_some(),
                    },
                    &batch,
                )
                .await
                .with_context(|| format!("{TOPIC}-{}@{first}: appending to {}", self.p, target()))?
            }
            None => {
                if replay && target_info(b, &g.topic).is_none() {
                    tracing::error!("{TOPIC}-{}@{first}: dropping intent for deleted target {}", self.p, target());
                    return Ok(None);
                }
                if now_ms() < due {
                    bail!("{TOPIC}-{}@{first}: delivery to {} is due at {due}", self.p, target());
                }
                let batch = encode_delivery(recs, pid, seq, now.max(due))?;
                let resp = data::produce(b, client::produce_request(&g.topic, vec![(g.part, batch)], -1), 9).await;
                resp.responses[0].partition_responses[0].error_code
            }
        };
        Ok(Some(code))
    }

    async fn deliver(&mut self, b: &Arc<Broker>, groups: Vec<(Group, Vec<Record>)>, now: i64) -> Result<usize> {
        let mut n = 0;
        let mut seqs = Seqs::default();
        for (g, recs) in groups {
            let seq = seqs.next(&g);
            let sent = self.send(b, &g, &recs, self.pid, seq, now, false).await?;
            seqs.sent(&g, seq, sent);
            if sent > 0 {
                if self.owner.is_none()
                    && let Some((id, _)) = target_info(b, &g.topic)
                {
                    self.seqs.insert((id, g.part), next_seq(seq, sent));
                }
                n += sent;
            }
        }
        self.delivered += n as u64;
        crate::metrics::add(&DELIVERED, n as u64);
        Ok(n)
    }

    async fn step(&mut self, b: &Arc<Broker>, now: i64) -> Result<usize> {
        let groups = self.plan(b, now).await?;
        self.deliver(b, groups, now).await
    }

    /// Offsets below this are delivered and not needed for replay.
    fn low_watermark(&self) -> i64 {
        let heap_min = self.heap.iter().map(|e| e.0.1).min().unwrap_or(i64::MAX);
        // Late records are past S but in no intent yet (plan waits while the clock is behind them).
        let late_min = self.late.first().map_or(i64::MAX, |r| r.offset);
        heap_min.min(self.far_from.unwrap_or(i64::MAX)).min(self.intent_min).min(late_min).min(self.s)
    }
}

fn rec_size(r: &Record) -> usize {
    r.key.as_ref().map_or(0, Bytes::len)
        + r.value.as_ref().map_or(0, Bytes::len)
        + r.headers.iter().map(|(k, v)| k.len() + v.as_ref().map_or(0, Bytes::len)).sum::<usize>()
}

fn clear_stats(p: i32) {
    STATS.lock().unwrap().remove(&p);
    UPCOMING.lock().unwrap().remove(&p);
}

async fn run(b: Arc<Broker>, p: i32, owner: Option<Owner>) -> Result<()> {
    let mut s = Sched::recover(&b, p, INDEX_CAP, owner).await?;
    let (mut last_gc, mut reported, mut last_pending) = (Instant::now(), 0, String::new());
    let mut last_upcoming = Instant::now();
    loop {
        let wait = s.heap.peek().map_or(TICK_MS, |e| e.0.0.saturating_sub(now_ms()).clamp(0, TICK_MS));
        let blocked = s.scan(&b, wait as i32, now_ms()).await?;
        s.step(&b, now_ms()).await?;
        if blocked {
            tokio::time::sleep(Duration::from_millis(TICK_MS as u64)).await;
        }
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
            let low = s.low_watermark();
            let deleted = if let Some(owner) = owner {
                check_owner(&b, Some(owner))?;
                let (replicated, code) = b
                    .store
                    .delete_scheduled_records(TOPIC, owner.id, p, owner.epoch, low, Duration::from_secs(1))
                    .await;
                if code != 0 {
                    tracing::warn!("{TOPIC}-{p}: GC below offset {low}: replica log start {replicated}, error {code}");
                }
                0
            } else {
                b.store.delete_before(TOPIC, p, low)?
            };
            if deleted > 0 {
                tracing::info!("{TOPIC}-{p}: {deleted} old segments deleted");
            }
            let pending = s.pending();
            if s.delivered > reported || deleted > 0 || pending != last_pending {
                tracing::info!(
                    "{TOPIC}-{p}: delivered {} (total {}), {pending} pending",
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
            let cfg = STATE_CONFIGS.map(|(k, v)| (k.to_string(), v.to_string()));
            b.store.create_topic_with_configs(STATE_TOPIC, n, &cfg)?;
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
                                if let Err(e) = run(b.clone(), p, None).await {
                                    clear_stats(p);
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

async fn create_topic(c: &Cluster, topic: &str, n: i32, configs: &[(&str, &str)]) -> Result<()> {
    // Cluster::create_topic would clamp the default RF if brokers are still registering.
    if c.default_rf_available()
        && let Err((code, msg)) =
            c.create_topic(topic, n, -1, configs.iter().map(|&(k, v)| (k.into(), v.into())).collect()).await
        && code != TOPIC_ALREADY_EXISTS
    {
        bail!("creating {topic}: {msg} ({code})");
    }
    Ok(())
}

async fn ensure_cluster_topics(c: &Cluster, default_partitions: i32) -> Result<()> {
    let Some((_, n)) = c.topic_info(TOPIC) else {
        return create_topic(c, TOPIC, default_partitions, &[("retention.ms", "-1")]).await;
    };
    if let Some(mut configs) = c.topic_overrides(TOPIC)
        && (configs.get("retention.ms").is_none_or(|v| v != "-1")
            || configs.get("retention.bytes").is_some_and(|v| v != "-1")
            || configs.get("cleanup.policy").is_some_and(|v| v != "delete"))
    {
        tracing::warn!(
            "{TOPIC}: retention would delete pending schedules; resetting retention.ms/retention.bytes to -1"
        );
        configs.extend([
            ("retention.ms".into(), "-1".into()),
            ("retention.bytes".into(), "-1".into()),
            ("cleanup.policy".into(), "delete".into()),
        ]);
        if let Err((code, msg)) = c.propose(Cmd::SetConfigs { name: TOPIC.into(), configs }).await {
            bail!("setting {TOPIC} retention: {msg} ({code})");
        }
    }
    match c.topic_info(STATE_TOPIC) {
        None => create_topic(c, STATE_TOPIC, n, &STATE_CONFIGS).await?,
        Some((_, have)) if have < n => {
            let cmd = Cmd::AddPartitions { name: STATE_TOPIC.into(), total: n, assignment: vec![] };
            // INVALID_PARTITIONS: a concurrent proposal already grew the topic to this size.
            if let Err((code, msg)) = c.propose(cmd).await
                && code != INVALID_PARTITIONS
            {
                bail!("growing {STATE_TOPIC}: {msg} ({code})");
            }
        }
        _ => {}
    }
    Ok(())
}

/// Runs one task for each schedule partition led here, like txn::spawn follows its state topic.
pub fn spawn_cluster(b: Arc<Broker>) {
    let c = b.cluster.clone().expect("invariant: cluster scheduler needs a cluster");
    let topics = c.clone();
    let default_partitions = b.default_partitions;
    // Controller requests may take seconds; keep the leadership checks independent.
    tokio::spawn(async move {
        loop {
            if topics.caught_up()
                && let Err(e) = ensure_cluster_topics(&topics, default_partitions).await
            {
                tracing::warn!("{TOPIC}: {e:#}");
            }
            tokio::time::sleep(Duration::from_secs(1)).await;
        }
    });
    tokio::spawn(async move {
        let mut running: HashMap<i32, (Owner, tokio::task::JoinHandle<()>)> = HashMap::new();
        loop {
            let count = c.topic_info(TOPIC).map_or(0, |(_, n)| n);
            for (p, (_, task)) in running
                .extract_if(|&p, (owner, task)| p >= count || local_leader(&b, p) != Some(*owner) || task.is_finished())
            {
                task.abort();
                // An aborted worker can still publish a final sample before its next await.
                let _ = task.await;
                clear_stats(p);
            }
            let count = count.min(c.topic_info(STATE_TOPIC).map_or(0, |(_, n)| n));
            for p in 0..count {
                if let Some(owner) = local_leader(&b, p) {
                    running.entry(p).or_insert_with(|| {
                        let b = b.clone();
                        let task = tokio::spawn(async move {
                            let mut backoff = Duration::from_millis(250);
                            loop {
                                let started = Instant::now();
                                if let Err(e) = run(b.clone(), p, Some(owner)).await {
                                    clear_stats(p);
                                    if started.elapsed() >= Duration::from_secs(30) {
                                        backoff = LEADERSHIP_TICK;
                                    }
                                    tracing::warn!("{TOPIC}-{p}: {e:#}; retrying from durable state in {backoff:?}");
                                }
                                tokio::time::sleep(backoff).await;
                                backoff = (backoff * 2).min(Duration::from_secs(5));
                            }
                        });
                        (owner, task)
                    });
                }
            }
            tokio::time::sleep(LEADERSHIP_TICK).await;
        }
    });
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::path::PathBuf;

    #[test]
    fn failed_worker_drops_pending_until_recovery() {
        STATS.lock().unwrap().insert(42, (5, true, Some(10)));
        UPCOMING.lock().unwrap().insert(42, vec![10]);
        clear_stats(42);
        assert!(!STATS.lock().unwrap().contains_key(&42));
        assert!(!UPCOMING.lock().unwrap().contains_key(&42));
    }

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
            listeners: vec![],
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
        s.scan(b, 0, now).await.unwrap();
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
        let mut st = State {
            k: (5, -1),
            s: 9,
            pid: 3,
            groups: vec![Group { topic: "t".into(), id: None, part: 2, seq: 7, offsets: vec![1, 4] }],
        };
        assert_eq!(decode_state(&encode_state(&st)).as_ref(), Some(&st));
        st.groups[0].id = Some(Uuid::new_v4());
        let mut v2 = encode_state(&st);
        assert_eq!(v2[0], 2);
        assert_eq!(decode_state(&v2), Some(st));
        assert_eq!(decode_state(&v2[..v2.len() - 1]), None);
        v2.push(0);
        assert_eq!(decode_state(&v2), None);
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
        let mut s = Sched::recover(&b, 0, INDEX_CAP, None).await.unwrap();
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
        let mut s = Sched::recover(&b, 0, INDEX_CAP, None).await.unwrap();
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
        let mut s = Sched::recover(&b, 0, INDEX_CAP, None).await.unwrap();
        for i in 0..6 {
            at(&b, &format!("m{i}"), 1000 * (i + 1)).await;
        }
        assert_eq!(tick(&mut s, &b, 2000).await, 2); // m0, m1 delivered
        // Crash after the intent is durable but before delivering m2.
        s.scan(&b, 0, now_ms()).await.unwrap();
        let groups = s.plan(&b, 3000).await.unwrap();
        assert_eq!(groups.len(), 1);
        drop((s, groups, b));

        // Restart (store reopened from disk): the intent is replayed, m2 delivered once.
        let b = broker(&dir);
        let mut s = Sched::recover(&b, 0, INDEX_CAP, None).await.unwrap();
        assert_eq!(target(&b).await, ["m0", "m1", "m2"]);
        assert_eq!(s.heap.len(), 3);
        // Crash after delivering m3, before any further state write.
        assert_eq!(tick(&mut s, &b, 4000).await, 1);
        drop((s, b));
        let b = broker(&dir);
        let mut s = Sched::recover(&b, 0, INDEX_CAP, None).await.unwrap();
        assert_eq!(target(&b).await, ["m0", "m1", "m2", "m3"], "replayed intent deduplicated");
        // Due while "down": delivered right after restart, still once.
        assert_eq!(tick(&mut s, &b, 99_000).await, 2);
        assert_eq!(target(&b).await, ["m0", "m1", "m2", "m3", "m4", "m5"]);
        drop((s, b));
        let b = broker(&dir);
        let mut s = Sched::recover(&b, 0, INDEX_CAP, None).await.unwrap();
        assert_eq!(tick(&mut s, &b, 99_000).await, 0);
        assert_eq!(target(&b).await.len(), 6);
        drop((s, b));
        std::fs::remove_dir_all(&dir).unwrap();
    }

    #[tokio::test]
    async fn recovery_fences_the_previous_scheduler_before_replaying() {
        let dir = tmpdir("fence");
        let b = broker(&dir);
        let mut old = Sched::recover(&b, 0, INDEX_CAP, None).await.unwrap();
        at(&b, "first", 1000).await;
        at(&b, "second", 2000).await;
        old.scan(&b, 0, now_ms()).await.unwrap();
        old.plan(&b, 1000).await.unwrap(); // durable intent, with delivery still pending

        let mut new = Sched::recover(&b, 0, INDEX_CAP, None).await.unwrap();
        assert_eq!(new.state_end, old.state_end + 1);
        assert_eq!(target(&b).await, ["first"]);
        assert!(old.plan(&b, 2000).await.unwrap_err().to_string().contains("error 74"));
        assert_eq!(tick(&mut new, &b, 2000).await, 1);
        assert_eq!(target(&b).await, ["first", "second"]);
        drop(b);
        std::fs::remove_dir_all(&dir).unwrap();
    }

    /// A record the target refuses is refused when it is scheduled, with the code a direct
    /// produce to the target gets (Kafka's LogValidator: a key on compacted topics,
    /// max.message.bytes). Before, it was accepted and then blocked its schedule partition.
    #[tokio::test]
    async fn records_the_target_refuses_are_rejected_when_scheduled() {
        let dir = tmpdir("target-refuses");
        let b = broker(&dir);
        b.store.create_topic_with_configs("c", 1, &[("cleanup.policy".into(), "compact".into())]).unwrap();
        b.store.create_topic_with_configs("small", 1, &[("max.message.bytes".into(), "200".into())]).unwrap();
        let (code, m) = schedule(&b, rec(None, "v", 1, &[(H_TARGET, "c"), (H_AT, "1")])).await.unwrap_err();
        assert_eq!(code, INVALID_RECORD);
        assert!(m.contains("c refuses"), "{m}");
        let big = "x".repeat(300);
        let (code, _) = schedule(&b, rec(None, &big, 1, &[(H_TARGET, "small"), (H_AT, "1")])).await.unwrap_err();
        assert_eq!(code, MESSAGE_TOO_LARGE);
        schedule(&b, rec(Some("k"), "v", 1, &[(H_TARGET, "c"), (H_AT, "1")])).await.unwrap();
        schedule(&b, rec(None, "v", 1, &[(H_TARGET, "small"), (H_AT, "1")])).await.unwrap();
        drop(b);
        std::fs::remove_dir_all(&dir).unwrap();
    }

    /// A group refused as a whole (the target's max.message.bytes lowered after planning) is
    /// sent again one record per batch: only a record too large on its own is skipped, the rest
    /// are delivered with contiguous sequences, on delivery and on replay alike.
    #[tokio::test]
    async fn a_refused_group_is_split_and_only_refused_records_are_skipped() {
        let dir = tmpdir("split-refused");
        let b = broker(&dir);
        let mut s = Sched::recover(&b, 0, INDEX_CAP, None).await.unwrap();
        let skipped = || UNDELIVERABLE.load(std::sync::atomic::Ordering::Relaxed);
        let limit = |v: Option<&str>| {
            b.store.set_topic_configs("t", &[("max.message.bytes".into(), v.map(str::to_string))]).unwrap()
        };
        let (a, big) = ("a".repeat(100), "b".repeat(300));
        let round = |due: i64, vals: Vec<String>| {
            let b = b.clone();
            async move {
                for v in vals {
                    at(&b, &v, due).await;
                }
            }
        };
        // Delivery: the three fit alone, not together.
        round(1000, vec![a.clone(), a.clone(), a.clone()]).await;
        s.scan(&b, 0, now_ms()).await.unwrap();
        let groups = s.plan(&b, 1000).await.unwrap();
        assert_eq!(groups.len(), 1, "one group of three");
        limit(Some("250"));
        assert_eq!(s.deliver(&b, groups, 1000).await.unwrap(), 3, "all three delivered");
        // Delivery: the middle one is too large on its own.
        limit(None);
        round(2000, vec!["c1".into(), big.clone(), "c3".into()]).await;
        s.scan(&b, 0, now_ms()).await.unwrap();
        let groups = s.plan(&b, 2000).await.unwrap();
        limit(Some("250"));
        assert_eq!(s.deliver(&b, groups, 2000).await.unwrap(), 2);
        // The next delivery to the same partition still lines up with the producer's sequence.
        at(&b, "after", 3000).await;
        assert_eq!(tick(&mut s, &b, 3000).await, 1);
        // Replay: an intent planned before the limit dropped, replayed after it.
        limit(None);
        round(4000, vec!["r1".into(), big.clone(), "r3".into()]).await;
        s.scan(&b, 0, now_ms()).await.unwrap();
        s.plan(&b, 4000).await.unwrap();
        limit(Some("250"));
        let before = skipped();
        Sched::recover(&b, 0, INDEX_CAP, None).await.unwrap();
        assert!(skipped() > before);
        let mut s = Sched::recover(&b, 0, INDEX_CAP, None).await.unwrap(); // again: no duplicates
        at(&b, "last", 5000).await;
        assert_eq!(tick(&mut s, &b, 5000).await, 1);
        let mut got = target(&b).await;
        got.sort();
        let mut want = vec![a.clone(), a.clone(), a, "c1".into(), "c3".into(), "after".into()];
        want.extend(["r1".into(), "r3".into(), "last".into()]);
        want.sort();
        assert_eq!(got, want);
        drop(b);
        std::fs::remove_dir_all(&dir).unwrap();
    }

    /// The target's config can change after a record was scheduled. A record it then refuses is
    /// skipped (logged, counted, audited) and the records behind it are delivered; before, every
    /// replay failed the same way and the schedule partition stopped delivering for ever.
    #[tokio::test]
    async fn a_record_the_target_now_refuses_is_skipped() {
        let dir = tmpdir("target-now-refuses");
        let b = broker(&dir);
        let mut s = Sched::recover(&b, 0, INDEX_CAP, None).await.unwrap();
        let skipped = || UNDELIVERABLE.load(std::sync::atomic::Ordering::Relaxed);
        let before = skipped();
        schedule(&b, rec(None, "keyless", 1, &[(H_TARGET, "t"), (H_AT, "1000")])).await.unwrap();
        at(&b, "keyed", 1000).await;
        b.store.set_topic_configs("t", &[("cleanup.policy".into(), Some("compact".into()))]).unwrap();
        assert_eq!(tick(&mut s, &b, 1000).await, 1);
        assert_eq!(target(&b).await, ["keyed"]);
        assert!(skipped() > before);
        b.store.set_topic_configs("t", &[("cleanup.policy".into(), None)]).unwrap();

        // Refused when an intent is replayed: the intent's batch is skipped, recovery goes on.
        let value = "x".repeat(1000);
        at(&b, &value, 2000).await;
        s.scan(&b, 0, now_ms()).await.unwrap();
        s.plan(&b, 2000).await.unwrap();
        let before = skipped();
        b.store.set_topic_configs("t", &[("max.message.bytes".into(), Some("100".into()))]).unwrap();
        Sched::recover(&b, 0, INDEX_CAP, None).await.unwrap();
        assert_eq!(target(&b).await, ["keyed"]);
        assert!(skipped() > before);
        drop(b);
        std::fs::remove_dir_all(&dir).unwrap();
    }

    #[tokio::test]
    async fn big_rounds_split_into_batches_and_survive_a_crash_mid_delivery() {
        let dir = tmpdir("split");
        let b = broker(&dir);
        let mut s = Sched::recover(&b, 0, INDEX_CAP, None).await.unwrap();
        let big = "x".repeat(300_000);
        for i in 0..3 {
            at(&b, &big, 1000 + i).await;
        }
        s.scan(&b, 0, now_ms()).await.unwrap();
        let mut groups = s.plan(&b, 2000).await.unwrap();
        let seqs: Vec<i32> = groups.iter().map(|g| g.0.seq).collect();
        assert_eq!(seqs, [0, 1, 2], "one record per batch for one partition, consecutive sequences");
        groups.truncate(1);
        s.deliver(&b, groups, 2000).await.unwrap(); // crash after the first of three batches
        drop((s, b));
        let b = broker(&dir);
        let _s = Sched::recover(&b, 0, INDEX_CAP, None).await.unwrap();
        assert_eq!(target(&b).await.len(), 3);
        drop((_s, b));
        std::fs::remove_dir_all(&dir).unwrap();
    }

    #[tokio::test]
    async fn delivered_segments_are_deleted() {
        let dir = tmpdir("gc");
        let b = broker(&dir);
        b.store.set_topic_configs(TOPIC, &[("segment.bytes".into(), Some("1048576".into()))]).unwrap();
        let mut s = Sched::recover(&b, 0, INDEX_CAP, None).await.unwrap();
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
        let mut s = Sched::recover(&b, 0, INDEX_CAP, None).await.unwrap();
        assert_eq!(tick(&mut s, &b, 2_000_000).await, 1);
        assert_eq!(target(&b).await.len(), 9);
        drop((s, b));
        std::fs::remove_dir_all(&dir).unwrap();
    }

    #[tokio::test]
    async fn bounded_index_rereads_far_future_from_log() {
        let dir = tmpdir("cap");
        let b = broker(&dir);
        let mut s = Sched::recover(&b, 0, 4, None).await.unwrap();
        let dues = [9, 3, 7, 1, 8, 2, 10, 6, 4, 5];
        for d in dues {
            at(&b, &d.to_string(), d * 10_000).await;
        }
        s.scan(&b, 0, now_ms()).await.unwrap();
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
            "2026-01-01T00:00:00+05:60",
            "2026-01-01T00:00:00-18:01",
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
        let mut s = Sched::recover(&b, 0, INDEX_CAP, None).await.unwrap();
        at(&b, "never", i64::MAX).await;
        at(&b, "soon", 2000).await;
        assert_eq!(tick(&mut s, &b, 5000).await, 1);
        assert_eq!(tick(&mut s, &b, 1000).await, 0, "clock went back: nothing again");
        at(&b, "mid", 3000).await; // due before the cursor already passed: delivered once
        assert_eq!(tick(&mut s, &b, 1000).await, 0);
        assert!(!s.scan(&b, 0, 3000).await.unwrap());
        assert!(s.scan(&b, 0, 2999).await.unwrap(), "rollback with a buffered late record");
        assert_eq!(s.step(&b, 2999).await.unwrap(), 0);
        assert_eq!(s.step(&b, 3000).await.unwrap(), 1);
        assert_eq!(tick(&mut s, &b, now_ms()).await, 0);
        // Due at i64::MAX is an ordinary pending record, not "beyond the index horizon".
        assert_eq!((s.heap.len(), s.far_from), (1, None));
        drop(s);
        let mut s = Sched::recover(&b, 0, INDEX_CAP, None).await.unwrap();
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
        let mut s = Sched::recover(&b, 0, INDEX_CAP, None).await.unwrap();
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

    /// A late record buffered while the clock is behind it (plan waits) is not delivered yet, so
    /// GC must keep it even when nothing else pins the log (an intent left empty by a deleted
    /// target, no pending records).
    #[tokio::test]
    async fn gc_keeps_late_records() {
        let dir = tmpdir("gc-late");
        let b = broker(&dir);
        let mut s = Sched::recover(&b, 0, INDEX_CAP, None).await.unwrap();
        at(&b, "gone", 1000).await;
        b.store.delete_topic("t").unwrap();
        assert_eq!(tick(&mut s, &b, 5000).await, 0);
        assert_eq!(s.intent_min, i64::MAX);
        b.store.create_topic("t", 3).unwrap();
        at(&b, "late", 3000).await; // offset 1, behind the cursor
        assert!(!s.scan(&b, 0, 3000).await.unwrap());
        assert_eq!(s.late.len(), 1);
        assert_eq!(s.step(&b, 2999).await.unwrap(), 0, "clock stepped back: plan waits");
        assert!(s.low_watermark() <= 1, "GC would delete the late record: low {}", s.low_watermark());
        assert_eq!(s.step(&b, 3000).await.unwrap(), 1);
        drop((s, b));
        std::fs::remove_dir_all(&dir).unwrap();
    }
}
