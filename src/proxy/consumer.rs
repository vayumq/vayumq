// SPDX-License-Identifier: AGPL-3.0-only
// Copyright (c) 2026 Cubiconix Technologies Private Limited

//! Consumer instances, as in Karapace kafka_rest_apis/consumer_manager.py. A subscribed instance
//! is a member of its group through ConsumerGroupHeartbeat (KIP-848): the coordinator assigns the
//! partitions, a background task keeps the membership alive, and offsets commit to the group
//! like any Kafka consumer's. An instance unused for 5 minutes leaves its group and is deleted
//! (Confluent's consumer.instance.timeout.ms).

use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use base64::Engine;
use kafka_protocol::messages::*;
use kafka_protocol::protocol::StrBytes;
use serde_json::{Value, json};
use uuid::Uuid;

use super::{Caller, Error, Format, Kafka, Proxy, Result};
use crate::client;

const IDLE: Duration = Duration::from_secs(300);
const MAX_WAIT: Duration = Duration::from_secs(30);
/// Consumer instances per user and per proxy. Each subscribed one is a group member with its own
/// heartbeat task, so without a cap one client could grow the broker and its groups without bound.
const MAX_PER_PRINCIPAL: usize = 1_000;
const MAX_INSTANCES: usize = 10_000;

type Tp = (String, i32);

#[derive(Default)]
/// Instances by (principal, group, name): names are per user, so another user's instance
/// neither blocks a name nor shows that it exists.
pub(super) struct Consumers(Mutex<HashMap<Key, Arc<Consumer>>>);

type Key = (String, String, String);

pub(super) struct Consumer {
    group: String,
    member_id: String,
    format: Format,
    auto_commit: bool,
    earliest: bool,
    timeout_ms: u64,
    kafka: Arc<Kafka>,
    st: tokio::sync::Mutex<State>,
    used: Mutex<Instant>,
    member: Mutex<Option<tokio::task::JoinHandle<()>>>,
}

#[derive(Default)]
struct State {
    topics: Vec<String>,
    pattern: Option<String>,
    manual: bool,
    assigned: BTreeSet<Tp>,
    positions: BTreeMap<Tp, i64>,
    /// Member epoch; 0 = (re)joining.
    epoch: i32,
    coordinator: Option<i32>,
    ids: HashMap<Uuid, String>,
    /// Last heartbeat error, reported by the next records request.
    error: Option<i16>,
}

impl State {
    fn subscribed(&self) -> bool {
        !self.topics.is_empty() || self.pattern.is_some()
    }
}

fn tps(body: &Value, key: &str) -> Result<Vec<(Tp, Option<i64>)>> {
    let list =
        body.get(key).and_then(Value::as_array).ok_or_else(|| Error::internal(format!("{key} missing from {body}")))?;
    list.iter()
        .map(|e| {
            let int = |k: &str| e.get(k).and_then(|v| v.as_i64().or_else(|| v.as_str().and_then(|s| s.parse().ok())));
            let topic = e
                .get("topic")
                .and_then(Value::as_str)
                .ok_or_else(|| Error::internal(format!("topic missing from {e}")))?;
            let p = int("partition")
                .and_then(|p| i32::try_from(p).ok())
                .ok_or_else(|| Error::internal(format!("partition missing from {e}")))?;
            Ok(((topic.to_string(), p), int("offset")))
        })
        .collect()
}

fn group_id(g: &str) -> GroupId {
    GroupId(StrBytes::from_string(g.to_string()))
}

impl Consumer {
    fn touch(&self) {
        *self.used.lock().unwrap() = Instant::now();
    }

    async fn coordinator(&self, st: &mut State) -> anyhow::Result<i32> {
        if let Some(c) = st.coordinator {
            return Ok(c);
        }
        let g = StrBytes::from_string(self.group.clone());
        let r = self
            .kafka
            .call_v(self.kafka.me(), |v| {
                let req = FindCoordinatorRequest::default().with_key_type(0);
                if v >= 4 { req.with_coordinator_keys(vec![g]) } else { req.with_key(g) }
            })
            .await?;
        let (code, node) = match r.coordinators.first() {
            Some(c) => (c.error_code, c.node_id.0),
            None => (r.error_code, r.node_id.0),
        };
        client::check(code, &format!("find coordinator of {}", self.group))?;
        st.coordinator = Some(node);
        Ok(node)
    }

    /// Topic ids of the topics in `names` (and every id the metadata reports).
    async fn learn_ids(&self, st: &mut State) -> anyhow::Result<()> {
        let md = self.kafka.metadata(None).await?;
        for t in md.topics {
            if let Some(n) = t.name {
                st.ids.insert(t.topic_id, n.to_string());
            }
        }
        Ok(())
    }

    fn id_of(st: &State, topic: &str) -> Uuid {
        st.ids.iter().find(|(_, n)| n.as_str() == topic).map_or(Uuid::nil(), |(id, _)| *id)
    }

    /// One ConsumerGroupHeartbeat (epoch -1 = leave); returns the wait before the next one.
    async fn heartbeat(&self, st: &mut State, leave: bool) -> anyhow::Result<Duration> {
        let coord = self.coordinator(st).await?;
        let mut owned: BTreeMap<Uuid, Vec<i32>> = BTreeMap::new();
        for (t, p) in &st.assigned {
            owned.entry(Self::id_of(st, t)).or_default().push(*p);
        }
        let owned = owned
            .into_iter()
            .map(|(id, ps)| {
                consumer_group_heartbeat_request::TopicPartitions::default().with_topic_id(id).with_partitions(ps)
            })
            .collect();
        let req = ConsumerGroupHeartbeatRequest::default()
            .with_group_id(group_id(&self.group))
            .with_member_id(StrBytes::from_string(self.member_id.clone()))
            .with_member_epoch(if leave { -1 } else { st.epoch })
            .with_rebalance_timeout_ms(60_000)
            .with_subscribed_topic_names(
                st.pattern.is_none().then(|| st.topics.iter().map(|t| client::topic_name(t)).collect()),
            )
            .with_subscribed_topic_regex(st.pattern.clone().map(StrBytes::from_string))
            .with_topic_partitions(Some(if st.epoch == 0 { vec![] } else { owned }));
        let r = self.kafka.call(coord, req).await?;
        match r.error_code {
            0 => {}
            14..=16 => {
                st.coordinator = None;
                return Ok(Duration::from_millis(200));
            }
            25 | 110 => {
                // UNKNOWN_MEMBER_ID, FENCED_MEMBER_EPOCH: the partitions are gone; join again.
                st.epoch = 0;
                st.assigned.clear();
                st.positions.clear();
                return Ok(Duration::from_millis(100));
            }
            code => {
                st.error = Some(code);
                let msg = r.error_message.as_deref().unwrap_or("").to_string();
                anyhow::bail!("heartbeat for {}: error {code} {msg}", self.group);
            }
        }
        st.error = None;
        if leave {
            return Ok(Duration::ZERO);
        }
        st.epoch = r.member_epoch;
        if let Some(a) = r.assignment {
            if a.topic_partitions.iter().any(|t| !st.ids.contains_key(&t.topic_id)) {
                self.learn_ids(st).await?;
            }
            let new: BTreeSet<Tp> = a
                .topic_partitions
                .iter()
                .filter_map(|t| st.ids.get(&t.topic_id).map(|n| (n, &t.partitions)))
                .flat_map(|(n, ps)| ps.iter().map(|p| (n.clone(), *p)))
                .collect();
            let revoked: Vec<_> =
                st.assigned.difference(&new).filter_map(|tp| st.positions.get(tp).map(|o| (tp.clone(), *o))).collect();
            if self.auto_commit
                && !revoked.is_empty()
                && let Err(e) = self.commit(st, revoked).await
            {
                tracing::debug!("http proxy: committing revoked partitions of {}: {e:?}", self.group);
            }
            st.positions.retain(|tp, _| new.contains(tp));
            st.assigned = new;
        }
        Ok(Duration::from_millis(r.heartbeat_interval_ms.clamp(100, 10_000) as u64))
    }

    /// Commit (topic, partition, next offset) to the group.
    async fn commit(&self, st: &mut State, offsets: Vec<(Tp, i64)>) -> Result<()> {
        if offsets.is_empty() {
            return Ok(());
        }
        let coord = self.coordinator(st).await?;
        let mut by_topic: BTreeMap<String, Vec<offset_commit_request::OffsetCommitRequestPartition>> = BTreeMap::new();
        for ((t, p), o) in offsets {
            by_topic.entry(t).or_default().push(
                offset_commit_request::OffsetCommitRequestPartition::default()
                    .with_partition_index(p)
                    .with_committed_offset(o)
                    .with_committed_leader_epoch(-1)
                    .with_committed_metadata(Some(StrBytes::from_static_str(""))),
            );
        }
        if by_topic.keys().any(|t| Self::id_of(st, t).is_nil()) {
            self.learn_ids(st).await?;
        }
        let member = !st.manual && st.epoch > 0;
        let ids: BTreeMap<String, Uuid> = by_topic.keys().map(|t| (t.clone(), Self::id_of(st, t))).collect();
        let (epoch, member_id) =
            (if member { st.epoch } else { -1 }, if member { self.member_id.clone() } else { String::new() });
        let group = self.group.clone();
        let r = self
            .kafka
            .call_v(coord, |v| {
                let topics = by_topic
                    .into_iter()
                    .map(|(t, ps)| {
                        let topic = offset_commit_request::OffsetCommitRequestTopic::default().with_partitions(ps);
                        if v >= 10 { topic.with_topic_id(ids[&t]) } else { topic.with_name(client::topic_name(&t)) }
                    })
                    .collect();
                let req = OffsetCommitRequest::default()
                    .with_group_id(group_id(&group))
                    .with_generation_id_or_member_epoch(epoch)
                    .with_member_id(StrBytes::from_string(member_id))
                    .with_topics(topics);
                if (2..=4).contains(&v) { req.with_retention_time_ms(-1) } else { req }
            })
            .await?;
        for t in &r.topics {
            for p in &t.partitions {
                match p.error_code {
                    0 => {}
                    14..=16 => {
                        st.coordinator = None;
                        client::check(p.error_code, "commit")?;
                    }
                    30 => return Err(Error::forbidden()),
                    code => client::check(code, &format!("commit offsets of {}", self.group))?,
                }
            }
        }
        Ok(())
    }

    /// Committed offsets (next offset to read); partitions without one are left out.
    async fn committed(&self, st: &mut State, tps: &[Tp]) -> Result<BTreeMap<Tp, i64>> {
        let coord = self.coordinator(st).await?;
        if tps.iter().any(|(t, _)| Self::id_of(st, t).is_nil()) {
            self.learn_ids(st).await?;
        }
        let mut by_topic: BTreeMap<&str, Vec<i32>> = BTreeMap::new();
        for (t, p) in tps {
            by_topic.entry(t).or_default().push(*p);
        }
        let ids: BTreeMap<&str, Uuid> = by_topic.keys().map(|t| (*t, Self::id_of(st, t))).collect();
        let group = self.group.clone();
        let mk = move |v: i16| {
            if v < 8 {
                let topics = by_topic
                    .iter()
                    .map(|(t, ps)| {
                        offset_fetch_request::OffsetFetchRequestTopic::default()
                            .with_name(client::topic_name(t))
                            .with_partition_indexes(ps.clone())
                    })
                    .collect();
                return OffsetFetchRequest::default().with_group_id(group_id(&group)).with_topics(Some(topics));
            }
            let topics = by_topic
                .iter()
                .map(|(t, ps)| {
                    let topic =
                        offset_fetch_request::OffsetFetchRequestTopics::default().with_partition_indexes(ps.clone());
                    if v >= 10 { topic.with_topic_id(ids[t]) } else { topic.with_name(client::topic_name(t)) }
                })
                .collect();
            OffsetFetchRequest::default().with_groups(vec![
                offset_fetch_request::OffsetFetchRequestGroup::default()
                    .with_group_id(group_id(&group))
                    .with_member_epoch(-1)
                    .with_topics(Some(topics)),
            ])
        };
        let r = self.kafka.call_v(coord, mk).await?;
        let mut out = BTreeMap::new();
        let mut code = r.error_code;
        if let Some(g) = r.groups.first() {
            code = g.error_code;
            for t in &g.topics {
                let name = if t.name.is_empty() { st.ids.get(&t.topic_id).cloned() } else { Some(t.name.to_string()) };
                for p in t.partitions.iter().filter(|p| p.error_code == 0 && p.committed_offset >= 0) {
                    out.insert((name.clone().unwrap_or_default(), p.partition_index), p.committed_offset);
                }
            }
        }
        for t in &r.topics {
            for p in t.partitions.iter().filter(|p| p.error_code == 0 && p.committed_offset >= 0) {
                out.insert((t.name.to_string(), p.partition_index), p.committed_offset);
            }
        }
        match code {
            0 => Ok(out),
            30 => Err(Error::forbidden()),
            14..=16 => {
                st.coordinator = None;
                Err(Error::internal("the group coordinator moved; retry"))
            }
            c => Err(client::check(c, "fetch committed offsets").map_err(Error::from).unwrap_err()),
        }
    }

    /// Partition leaders of `topics`.
    async fn leaders(&self, topics: &BTreeSet<&str>) -> Result<HashMap<Tp, i32>> {
        let names: Vec<&str> = topics.iter().copied().collect();
        let md = self.kafka.metadata(Some(&names)).await?;
        let mut out = HashMap::new();
        for t in md.topics {
            match t.error_code {
                0 => {}
                29 => return Err(Error::forbidden()),
                _ => continue,
            }
            let name = t.name.map(|n| n.to_string()).unwrap_or_default();
            for p in t.partitions {
                out.insert((name.clone(), p.partition_index), p.leader_id.0);
            }
        }
        Ok(out)
    }

    /// The reset position (earliest or latest) of each partition.
    async fn reset(&self, tps: &[Tp], earliest: bool) -> Result<BTreeMap<Tp, i64>> {
        let topics = tps.iter().map(|(t, _)| t.as_str()).collect();
        let leaders = self.leaders(&topics).await?;
        let mut out = BTreeMap::new();
        for tp in tps {
            let leader = *leaders.get(tp).ok_or_else(|| Error::not_found(40403, "Unknown topic or partition"))?;
            out.insert(tp.clone(), self.kafka.list_offset(leader, &tp.0, tp.1, if earliest { -2 } else { -1 }).await?);
        }
        Ok(out)
    }

    /// GET .../records
    async fn records(&self, timeout: Duration, max_bytes: usize, format: Format) -> Result<Value> {
        let deadline = Instant::now() + timeout.min(MAX_WAIT);
        let mut st = self.st.lock().await;
        // A new member gets its partitions from the heartbeat task; wait for them. A heartbeat
        // error that keeps it from getting any (a bad topic_pattern) is reported, not [].
        while st.subscribed() && st.assigned.is_empty() && Instant::now() < deadline {
            match st.error {
                Some(30) => return Err(Error::forbidden()),
                Some(code) => {
                    return Err(Error::new(
                        500,
                        50002,
                        format!("Consumer group heartbeat failed with Kafka error {code}"),
                    ));
                }
                None => {}
            }
            drop(st);
            tokio::time::sleep(Duration::from_millis(50)).await;
            st = self.st.lock().await;
        }
        if st.error == Some(30) {
            return Err(Error::forbidden());
        }
        let missing: Vec<Tp> = st.assigned.iter().filter(|tp| !st.positions.contains_key(*tp)).cloned().collect();
        if !missing.is_empty() {
            let committed = self.committed(&mut st, &missing).await?;
            let unset: Vec<Tp> = missing.iter().filter(|tp| !committed.contains_key(*tp)).cloned().collect();
            let reset = self.reset(&unset, self.earliest).await?;
            let keep: Vec<_> = committed.into_iter().filter(|(tp, _)| st.assigned.contains(tp)).collect();
            st.positions.extend(keep);
            st.positions.extend(reset);
        }
        let topics: BTreeSet<&str> = st.assigned.iter().map(|(t, _)| t.as_str()).collect();
        let leaders = self.leaders(&topics).await?;
        let mut groups: BTreeMap<(i32, String), Vec<(i32, i64)>> = BTreeMap::new();
        for (tp, off) in &st.positions {
            if let Some(l) = leaders.get(tp).filter(|l| **l >= 0) {
                groups.entry((*l, tp.0.clone())).or_default().push((tp.1, *off));
            }
        }
        let mut out = Vec::new();
        let mut bytes = 0usize;
        let mut next: BTreeMap<Tp, i64> = BTreeMap::new();
        let mut out_of_range = Vec::new();
        'poll: loop {
            for ((leader, topic), at) in &groups {
                let left = deadline.saturating_duration_since(Instant::now());
                let wait = left.min(Duration::from_millis(200)).as_millis() as i32;
                let at: Vec<(i32, i64)> =
                    at.iter().map(|(p, o)| (*p, next.get(&(topic.clone(), *p)).copied().unwrap_or(*o))).collect();
                let parts = match self.kafka.fetch(*leader, topic, &at, wait).await {
                    Ok(v) => v,
                    Err(e) if client::error_code(&e) == Some(1) => {
                        out_of_range.extend(at.iter().map(|(p, _)| (topic.clone(), *p)));
                        break 'poll;
                    }
                    Err(e) if matches!(client::error_code(&e), Some(29 | 30)) => return Err(Error::forbidden()),
                    Err(e) if matches!(client::error_code(&e), Some(6 | 3)) => continue,
                    Err(e) => return Err(e.into()),
                };
                for client::Fetched { partition: p, records: recs, next: end, .. } in parts {
                    for r in recs {
                        next.insert((topic.clone(), p), r.offset + 1);
                        bytes += r.key.as_ref().map_or(0, |b| b.len()) + r.value.as_ref().map_or(0, |b| b.len());
                        let headers: Vec<Value> = r
                            .headers
                            .iter()
                            .map(|(k, v)| json!({"name": k.to_string(), "value": v.as_ref().map(|v| super::B64.encode(v))}))
                            .collect();
                        let mut rec = json!({
                            "topic": topic,
                            "partition": p,
                            "offset": r.offset,
                            "timestamp": r.timestamp,
                            "key": format.decode(r.key.as_ref(), true).await?,
                            "value": format.decode(r.value.as_ref(), false).await?,
                        });
                        if !headers.is_empty() {
                            rec["headers"] = json!(headers);
                        }
                        out.push(rec);
                        if bytes >= max_bytes {
                            break 'poll;
                        }
                    }
                    // Every record came back: move past the whole batches too, so a control batch
                    // or one emptied by compaction is not fetched again (Kafka CompletedFetch).
                    if let Some(end) = end {
                        let at = next.entry((topic.clone(), p)).or_insert(end);
                        *at = (*at).max(end);
                    }
                }
            }
            if !out.is_empty() || Instant::now() >= deadline || groups.is_empty() {
                break;
            }
        }
        if !out_of_range.is_empty() {
            let reset = self.reset(&out_of_range, self.earliest).await?;
            st.positions.extend(reset);
        }
        let moved: Vec<(Tp, i64)> = next.into_iter().filter(|(tp, _)| st.assigned.contains(tp)).collect();
        st.positions.extend(moved.iter().cloned());
        if self.auto_commit
            && let Err(e) = self.commit(&mut st, moved).await
        {
            tracing::debug!("http proxy: auto-commit for {}: {}", self.group, e.message);
        }
        super::metrics::add(&super::metrics::PROXY_RECORDS_OUT, out.len() as u64);
        Ok(Value::Array(out))
    }

    /// Stop the heartbeat task and leave the group.
    async fn leave(&self, st: &mut State) {
        if let Some(t) = self.member.lock().unwrap().take() {
            t.abort();
        }
        if st.subscribed() && st.epoch > 0 {
            if self.auto_commit {
                let pos: Vec<_> = st.positions.iter().map(|(tp, o)| (tp.clone(), *o)).collect();
                let _ = self.commit(st, pos).await;
            }
            let _ = self.heartbeat(st, true).await;
        }
        st.epoch = 0;
        st.assigned.clear();
        st.positions.clear();
    }
}

/// The membership loop of a subscribed instance.
async fn member(c: Arc<Consumer>) {
    loop {
        let wait = {
            let mut st = c.st.lock().await;
            match c.heartbeat(&mut st, false).await {
                Ok(d) => d,
                Err(e) => {
                    tracing::debug!("http proxy: {e:#}");
                    st.coordinator = None;
                    Duration::from_secs(1)
                }
            }
        };
        tokio::time::sleep(wait).await;
    }
}

/// Deletes instances unused for `IDLE`.
pub(super) async fn expire(p: Arc<Proxy>) {
    loop {
        tokio::time::sleep(Duration::from_secs(10)).await;
        let idle: Vec<_> = {
            let mut m = p.consumers.0.lock().unwrap();
            let keys: Vec<_> =
                m.iter().filter(|(_, c)| c.used.lock().unwrap().elapsed() > IDLE).map(|(k, _)| k.clone()).collect();
            keys.into_iter().filter_map(|k| m.remove(&k)).collect()
        };
        for c in idle {
            tracing::info!("http proxy: consumer {} in group {} expired after 5 minutes unused", c.member_id, c.group);
            c.leave(&mut *c.st.lock().await).await;
        }
    }
}

fn flag(body: &Value, key: &str) -> Option<bool> {
    match body.get(key)? {
        Value::Bool(b) => Some(*b),
        Value::String(s) => Some(s.eq_ignore_ascii_case("true")),
        _ => None,
    }
}

impl Proxy {
    /// /consumers/...: `p` is the path after "consumers".
    pub(super) async fn consumers(
        &self,
        caller: &Caller,
        method: &hyper::Method,
        p: &[&str],
        body: &Value,
        accept: Option<Format>,
        query: &HashMap<String, String>,
    ) -> Result<(u16, Value)> {
        use hyper::Method as M;
        let ok = |v: Value| Ok((200, v));
        let empty = || Ok((204, Value::Null));
        let (group, name, rest) = match p {
            [group] if method == M::POST => return self.create(caller, group, body),
            [group, "instances", name, rest @ ..] => (*group, *name, rest),
            _ => return Err(Error::not_found(404, "HTTP 404 Not Found")),
        };
        let key = (caller.kafka.principal.clone(), group.to_string(), name.to_string());
        let c = self
            .consumers
            .0
            .lock()
            .unwrap()
            .get(&key)
            .cloned()
            .ok_or_else(|| Error::not_found(40403, format!("Consumer {name} not found in group {group}")))?;
        c.touch();
        let body = if body.is_null() { &json!({}) } else { body };
        match (method, rest) {
            (&M::DELETE, []) => {
                self.consumers.0.lock().unwrap().remove(&key);
                c.leave(&mut *c.st.lock().await).await;
                empty()
            }
            (&M::POST, ["subscription"]) => {
                let topics: Vec<String> = match body.get("topics") {
                    None | Some(Value::Null) => vec![],
                    Some(Value::Array(a)) => a
                        .iter()
                        .map(|t| t.as_str().map(str::to_owned))
                        .collect::<Option<_>>()
                        .ok_or_else(|| Error::unprocessable("Topics is expected to be list of strings"))?,
                    Some(_) => return Err(Error::unprocessable("Topics is expected to be list of strings")),
                };
                let pattern = match body.get("topic_pattern") {
                    None | Some(Value::Null) => None,
                    Some(Value::String(s)) => Some(s.clone()),
                    Some(_) => return Err(Error::unprocessable("Topic patterns is expected to be a string")),
                };
                if topics.is_empty() && pattern.is_none() {
                    return Err(Error::conflict("Neither topic_pattern nor topics are present in request"));
                }
                if !topics.is_empty() && pattern.is_some() {
                    return Err(Error::conflict(
                        "IllegalStateError: You must choose only one way to configure your consumer: (1) subscribe to specific topics by name, (2) subscribe to topics matching a regex pattern, (3) assign itself specific topic-partitions.",
                    ));
                }
                let mut st = self.lock(&key, &c).await?;
                if st.manual {
                    return Err(Error::conflict(
                        "Subscription to topics, partitions and pattern are mutually exclusive",
                    ));
                }
                st.topics = topics;
                st.pattern = pattern;
                // Under `st`, so DELETE's leave either aborts this task or ran before the check.
                let mut task = c.member.lock().unwrap();
                if task.is_none() {
                    *task = Some(tokio::spawn(member(c.clone())));
                }
                empty()
            }
            (&M::GET, ["subscription"]) => {
                let st = self.lock(&key, &c).await?;
                let mut topics: BTreeSet<&str> = st.topics.iter().map(String::as_str).collect();
                if st.pattern.is_some() {
                    topics.extend(st.assigned.iter().map(|(t, _)| t.as_str()));
                }
                ok(json!({"topics": topics}))
            }
            (&M::DELETE, ["subscription"]) => {
                let mut st = self.lock(&key, &c).await?;
                c.leave(&mut st).await;
                st.topics.clear();
                st.pattern = None;
                empty()
            }
            (&M::POST, ["assignments"]) => {
                let parts = tps(body, "partitions")?;
                let mut st = self.lock(&key, &c).await?;
                if st.subscribed() {
                    return Err(Error::conflict(
                        "Subscription to topics, partitions and pattern are mutually exclusive",
                    ));
                }
                st.manual = true;
                st.assigned = parts.into_iter().map(|(tp, _)| tp).collect();
                let assigned = st.assigned.clone();
                st.positions.retain(|tp, _| assigned.contains(tp));
                empty()
            }
            (&M::GET, ["assignments"]) => {
                let st = self.lock(&key, &c).await?;
                let parts: Vec<Value> = st.assigned.iter().map(|(t, p)| json!({"topic": t, "partition": p})).collect();
                ok(json!({"partitions": parts}))
            }
            (&M::POST, ["positions"]) => {
                let seeks = tps(body, "offsets")?;
                let mut st = self.lock(&key, &c).await?;
                for (tp, off) in seeks {
                    let off =
                        off.filter(|o| *o >= 0).ok_or_else(|| Error::internal("offset must be a positive number"))?;
                    if !st.assigned.contains(&tp) {
                        return Err(Error::conflict(format!("Partition {}-{} is unassigned", tp.0, tp.1)));
                    }
                    st.positions.insert(tp, off);
                }
                empty()
            }
            (&M::POST, ["positions", end @ ("beginning" | "end")]) => {
                let parts: Vec<Tp> = tps(body, "partitions")?.into_iter().map(|(tp, _)| tp).collect();
                let mut st = self.lock(&key, &c).await?;
                if let Some(tp) = parts.iter().find(|tp| !st.assigned.contains(*tp)) {
                    return Err(Error::conflict(format!(
                        "Trying to reset unassigned partitions to {end}: {}-{}",
                        tp.0, tp.1
                    )));
                }
                let reset = c.reset(&parts, *end == "beginning").await?;
                st.positions.extend(reset);
                empty()
            }
            (&M::POST, ["offsets"]) => {
                let mut st = self.lock(&key, &c).await?;
                let offsets: Vec<(Tp, i64)> = if body.get("offsets").is_some() {
                    tps(body, "offsets")?
                        .into_iter()
                        .map(|(tp, o)| Ok((tp, o.ok_or_else(|| Error::internal("offset missing"))? + 1)))
                        .collect::<Result<_>>()?
                } else {
                    st.positions.iter().map(|(tp, o)| (tp.clone(), *o)).collect()
                };
                c.commit(&mut st, offsets).await?;
                empty()
            }
            (&M::GET, ["offsets"]) => {
                let parts: Vec<Tp> = tps(body, "partitions")?.into_iter().map(|(tp, _)| tp).collect();
                let mut st = self.lock(&key, &c).await?;
                let got = c.committed(&mut st, &parts).await?;
                let offsets: Vec<Value> = got
                    .into_iter()
                    .map(|((t, p), o)| json!({"topic": t, "partition": p, "offset": o, "metadata": ""}))
                    .collect();
                ok(json!({"offsets": offsets}))
            }
            (&M::GET, ["records"]) => {
                let format = accept.unwrap_or(c.format);
                if format != c.format {
                    return Err(Error::new(
                        406,
                        40601,
                        format!("Consumer format {:?} does not match the embedded format {format:?}", c.format),
                    ));
                }
                let num =
                    |k: &str| query.get(k).map(|v| v.parse::<u64>().ok().filter(|n| *n > 0).ok_or(())).transpose();
                let timeout = num("timeout")
                    .map_err(|_| Error::internal(format!("Invalid request parameters: {query:?}")))?
                    .unwrap_or(c.timeout_ms);
                let max_bytes = num("max_bytes")
                    .map_err(|_| Error::internal(format!("Invalid request parameters: {query:?}")))?
                    .unwrap_or(64 << 20);
                ok(c.records(Duration::from_millis(timeout), max_bytes as usize, format).await?)
            }
            _ => Err(Error::not_found(404, "HTTP 404 Not Found")),
        }
    }

    /// Locks an instance. DELETE or expiry may have removed it while this request waited:
    /// then it is gone (as Karapace, which looks it up again under the instance lock).
    async fn lock<'c>(&self, key: &Key, c: &'c Arc<Consumer>) -> Result<tokio::sync::MutexGuard<'c, State>> {
        let st = c.st.lock().await;
        if !self.consumers.0.lock().unwrap().get(key).is_some_and(|x| Arc::ptr_eq(x, c)) {
            return Err(Error::not_found(40403, format!("Consumer {} not found in group {}", key.2, key.1)));
        }
        Ok(st)
    }

    /// POST /consumers/{group}
    fn create(&self, caller: &Caller, group: &str, body: &Value) -> Result<(u16, Value)> {
        let body = if body.is_null() { &json!({}) } else { body };
        let invalid = |m: &str| Error::new(422, 42204, m);
        let format = match body.get("format") {
            None | Some(Value::Null) => Format::Binary,
            Some(f) => f.as_str().and_then(Format::parse).ok_or_else(|| invalid("Invalid format type"))?,
        };
        let earliest = match body.get("auto.offset.reset").and_then(Value::as_str).map(str::to_ascii_lowercase) {
            None => true,
            Some(r) if r == "earliest" => true,
            Some(r) if r == "latest" => false,
            Some(r) => {
                return Err(invalid(&format!(
                    "Invalid value {r} for configuration auto.offset.reset: String must be one of: latest, earliest"
                )));
            }
        };
        let timeout_ms = body
            .get("consumer.request.timeout.ms")
            .and_then(|v| v.as_u64().or_else(|| v.as_str().and_then(|s| s.parse().ok())))
            .unwrap_or(1000);
        let name = body.get("name").and_then(Value::as_str).map_or_else(|| Uuid::new_v4().to_string(), str::to_owned);
        let key = (caller.kafka.principal.clone(), group.to_string(), name.clone());
        let mut m = self.consumers.0.lock().unwrap();
        if m.contains_key(&key) {
            return Err(Error::new(409, 40902, format!("Consumer {name} already exists")));
        }
        let principal = &caller.kafka.principal;
        let full = if m.len() >= MAX_INSTANCES {
            Some(format!("this proxy has {MAX_INSTANCES} consumer instances"))
        } else if m.values().filter(|c| &c.kafka.principal == principal).count() >= MAX_PER_PRINCIPAL {
            Some(format!("{principal} has {MAX_PER_PRINCIPAL} consumer instances"))
        } else {
            None
        };
        if let Some(why) = full {
            return Err(Error::new(
                429,
                42901,
                format!("Too many consumer instances: {why}. Delete unused ones first"),
            ));
        }
        m.insert(
            key,
            Arc::new(Consumer {
                group: group.to_string(),
                member_id: Uuid::new_v4().to_string(),
                format,
                auto_commit: flag(body, "auto.commit.enable").unwrap_or(true),
                earliest,
                timeout_ms,
                kafka: caller.kafka.clone(),
                st: Default::default(),
                used: Mutex::new(Instant::now()),
                member: Mutex::new(None),
            }),
        );
        let base_uri = format!("{}/consumers/{group}/instances/{name}", caller.host);
        Ok((200, json!({"instance_id": name, "base_uri": base_uri})))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{auth::Security, data, group, server::Broker};

    fn proxy(name: &str) -> (Arc<Proxy>, Caller, std::path::PathBuf) {
        let dir = std::env::temp_dir().join(format!("vayumq-proxy-{name}-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        let broker = Arc::new(Broker {
            store: data::Store::open(&dir).unwrap(),
            groups: group::Coordinator::open(&dir).unwrap(),
            txn: crate::txn::Coordinator::open(&dir).unwrap(),
            node_id: 0,
            host: "localhost".into(),
            port: 0,
            listeners: vec![],
            default_partitions: 1,
            cluster: None,
        });
        let security = Arc::new(Security::disabled());
        let kafka = Arc::new(Kafka {
            b: broker.clone(),
            sec: security.clone(),
            principal: "User:ANONYMOUS".into(),
            ip: std::net::Ipv4Addr::LOCALHOST.into(),
            slots: Default::default(),
        });
        let p = Proxy {
            broker,
            security,
            public: false,
            tls: false,
            clients: Default::default(),
            consumers: Default::default(),
        };
        (Arc::new(p), Caller { kafka, host: "http://localhost".into() }, dir)
    }

    // DELETE and expiry remove the instance, then leave under its lock. A subscribe that
    // already holds the instance and gets the lock after that must not start a member.
    #[tokio::test]
    async fn subscribe_after_delete_starts_no_member() {
        let (p, caller, dir) = proxy("closed");
        let body = json!({"name": "c1", "format": "binary"});
        p.consumers(&caller, &hyper::Method::POST, &["g"], &body, None, &HashMap::new()).await.unwrap();
        let key = (caller.kafka.principal.clone(), "g".to_string(), "c1".to_string());
        let c = p.consumers.0.lock().unwrap()[&key].clone();
        let mut st = c.st.lock().await;
        let subscribe = {
            let p = p.clone();
            tokio::spawn(async move {
                let path = ["g", "instances", "c1", "subscription"];
                let body = json!({"topics": ["t"]});
                p.consumers(&caller, &hyper::Method::POST, &path, &body, None, &HashMap::new()).await.map(|r| r.0)
            })
        };
        tokio::time::sleep(Duration::from_millis(50)).await;
        // The body of DELETE, run while the subscribe waits for the lock.
        p.consumers.0.lock().unwrap().remove(&key);
        c.leave(&mut st).await;
        drop(st);
        let subscribed = subscribe.await.unwrap();
        let task = c.member.lock().unwrap().take();
        if let Some(t) = &task {
            t.abort();
        }
        assert!(task.is_none(), "a member task runs for a deleted instance");
        assert_eq!(subscribed.unwrap_err().status, 404);
        let _ = std::fs::remove_dir_all(dir);
    }

    // A position on a control batch moves past it, also when the next batch is too big to
    // come back in the same fetch (Kafka CompletedFetch moves to the batch's next offset).
    #[tokio::test]
    async fn records_move_past_a_marker() {
        let (p, caller, dir) = proxy("marker");
        let big = [("max.message.bytes".to_string(), (5 << 20).to_string())];
        p.broker.store.create_topic_with_configs("t", 1, &big).unwrap();
        assert_eq!(p.broker.store.write_marker("t", 0, 7, 0, 0, true, false, Duration::from_secs(5)).await, 0);
        let value = bytes::Bytes::from(vec![b'x'; 2 << 20]);
        let batch = client::encode_records([(None, Some(value), Default::default())], 0).unwrap();
        let r = caller.kafka.call(0, client::produce_request("t", vec![(0, batch)], -1)).await.unwrap();
        assert_eq!(r.responses[0].partition_responses[0].error_code, 0);
        let q = HashMap::new();
        let run = async |method: hyper::Method, path: &[&str], body: Value| {
            p.consumers(&caller, &method, path, &body, None, &q).await
        };
        run(hyper::Method::POST, &["g"], json!({"name": "c1"})).await.unwrap();
        let assign = json!({"partitions": [{"topic": "t", "partition": 0}]});
        run(hyper::Method::POST, &["g", "instances", "c1", "assignments"], assign).await.unwrap();
        let mut got = Value::Null;
        for _ in 0..3 {
            got = run(hyper::Method::GET, &["g", "instances", "c1", "records"], Value::Null).await.unwrap().1;
            if got.as_array().is_some_and(|a| !a.is_empty()) {
                break;
            }
        }
        assert_eq!(got[0]["offset"], 1, "{got:.200}");
        let _ = std::fs::remove_dir_all(dir);
    }

    // A request bigger than max.message.bytes for one partition is sent in several batches.
    #[tokio::test]
    async fn publish_splits_large_requests() {
        let (p, caller, dir) = proxy("split");
        p.broker.store.create_topic("events", 1).unwrap();
        let small = [("max.message.bytes".to_string(), (64 << 10).to_string())];
        p.broker.store.create_topic_with_configs("small", 1, &small).unwrap();
        let value = super::super::B64.encode([b'x'; 500]);
        let records: Vec<Value> = (0..3000).map(|_| json!({"value": value})).collect();
        let body = json!({"records": records});
        for topic in ["events", "small"] {
            let (status, out) = super::super::publish(&caller.kafka, topic, None, Format::Binary, &body).await.unwrap();
            assert_eq!(status, 200, "{topic}: {:.300}", out["offsets"][0]);
            assert_eq!(out["offsets"][2999]["offset"], 2999);
        }
        let _ = std::fs::remove_dir_all(dir);
    }

    // PC4: a persistent heartbeat error (a bad topic_pattern: INVALID_REGULAR_EXPRESSION) is
    // reported by records instead of an empty answer after every timeout.
    #[tokio::test]
    async fn records_report_a_heartbeat_error() {
        let (p, caller, dir) = proxy("hb-error");
        p.create(&caller, "g", &json!({"name": "c1"})).unwrap();
        let c = p.consumers.0.lock().unwrap().values().next().unwrap().clone();
        {
            let mut st = c.st.lock().await;
            st.pattern = Some("(".into());
            st.error = Some(128);
        }
        let r = c.records(Duration::from_millis(100), 1 << 20, Format::Binary).await;
        assert_eq!(r.map_err(|e| (e.status, e.code)), Err((500, 50002)));
        let _ = std::fs::remove_dir_all(dir);
    }

    // PC5: instance names are per user: another user's instance of the same name neither
    // blocks a create (409) nor tells that it exists.
    #[tokio::test]
    async fn instance_names_are_per_user() {
        let (p, caller, dir) = proxy("names");
        let other = Caller {
            kafka: Arc::new(Kafka {
                b: caller.kafka.b.clone(),
                sec: caller.kafka.sec.clone(),
                principal: "User:b".into(),
                ip: caller.kafka.ip,
                slots: Default::default(),
            }),
            host: caller.host.clone(),
        };
        let create = |c: &Caller| p.create(c, "g", &json!({"name": "x"})).map(|r| r.0).map_err(|e| e.status);
        assert_eq!(create(&other), Ok(200));
        assert_eq!(create(&caller), Ok(200));
        assert_eq!(create(&caller), Err(409));
        let _ = std::fs::remove_dir_all(dir);
    }

    // Instances are capped per user and per proxy; the next create gets 429 until one goes.
    #[tokio::test]
    async fn instance_limits() {
        let (p, caller, dir) = proxy("limits");
        let user = |i: usize| Caller {
            kafka: Arc::new(Kafka {
                b: caller.kafka.b.clone(),
                sec: caller.kafka.sec.clone(),
                principal: format!("User:u{i}"),
                ip: caller.kafka.ip,
                slots: Default::default(),
            }),
            host: caller.host.clone(),
        };
        let create = |c: &Caller| p.create(c, "g", &json!({})).map(|r| r.0).map_err(|e| e.status);
        for _ in 0..MAX_PER_PRINCIPAL {
            create(&caller).unwrap();
        }
        assert_eq!(create(&caller), Err(429));
        for i in 1..MAX_INSTANCES / MAX_PER_PRINCIPAL {
            let u = user(i);
            for _ in 0..MAX_PER_PRINCIPAL {
                create(&u).unwrap();
            }
        }
        let late = user(0);
        assert_eq!(create(&late), Err(429), "the proxy is full");
        let mut m = p.consumers.0.lock().unwrap();
        let key = m.iter().find(|(_, c)| c.kafka.principal == caller.kafka.principal).unwrap().0.clone();
        m.remove(&key);
        drop(m);
        assert_eq!(create(&late), Ok(200));
        let _ = std::fs::remove_dir_all(dir);
    }
}
