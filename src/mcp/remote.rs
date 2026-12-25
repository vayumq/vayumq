// SPDX-License-Identifier: AGPL-3.0-only
// Copyright (c) 2026 Cubiconix Technologies Private Limited

//! The cluster `vayu mcp` reaches over the Kafka protocol only: Apache Kafka, Redpanda, VayuMQ
//! or anything else that speaks Kafka.
//! Uses our own client (crates/vayumq-client, TLS + SASL) with one connection per broker, requests routed
//! to partition leaders and group coordinators as Kafka's AdminClient does
//! (reference/kafka/clients/.../admin/KafkaAdminClient.java: ListOffsets to leaders, group APIs
//! to the coordinator found with FindCoordinator, ListGroups to every broker).

use std::collections::{BTreeMap, HashMap};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use anyhow::{Context, Result, anyhow, bail};
use kafka_protocol::messages::*;
use kafka_protocol::protocol::{Request, StrBytes};
use kafka_protocol::records::Record;
use serde_json::{Value, json};

use super::ops::{self, ScanOpts};
use super::settings::{ClusterCfg, Masker};
use crate::client::{self, Conn};

const CONNECT_TIMEOUT: Duration = Duration::from_secs(8);
const CALL_TIMEOUT: Duration = Duration::from_secs(15);
const META_TTL: Duration = Duration::from_secs(3);
const MAX_LISTED: usize = 1000;
const BOOTSTRAP: i32 = i32::MIN;

pub struct BrokerMeta {
    pub id: i32,
    pub host: String,
    pub port: i32,
}

pub struct PartMeta {
    pub p: i32,
    pub leader: i32,
    pub replicas: Vec<i32>,
    pub isr: Vec<i32>,
}

pub struct TopicMeta {
    pub name: String,
    pub id: String,
    pub internal: bool,
    pub parts: Vec<PartMeta>,
}

pub struct Meta {
    pub controller: i32,
    pub brokers: Vec<BrokerMeta>,
    pub topics: Vec<TopicMeta>,
}

impl Meta {
    pub(crate) fn topic(&self, name: &str) -> Option<&TopicMeta> {
        self.topics.iter().find(|t| t.name == name)
    }
}

type Slot = Arc<tokio::sync::Mutex<Option<Conn>>>;

pub struct Remote {
    pub cfg: ClusterCfg,
    sec: client::Security,
    slots: Mutex<HashMap<i32, Slot>>,
    addrs: Mutex<HashMap<i32, String>>,
    meta: Mutex<Option<(Instant, Arc<Meta>)>>,
    coords: Mutex<HashMap<String, i32>>,
    /// API keys the bootstrap broker offers (for the feature checks and the cluster card).
    apis: Mutex<Vec<i16>>,
}

impl Remote {
    /// With connection security given directly (`vayu mcp` passes its own TLS/SASL settings).
    pub fn with_security(cfg: ClusterCfg, sec: client::Security) -> Arc<Remote> {
        Arc::new(Remote {
            cfg,
            sec,
            slots: Mutex::default(),
            addrs: Mutex::default(),
            meta: Mutex::default(),
            coords: Mutex::default(),
            apis: Mutex::default(),
        })
    }

    // -----------------------------------------------------------------------
    // Connections

    fn slot(&self, node: i32) -> Slot {
        self.slots.lock().unwrap().entry(node).or_default().clone()
    }

    async fn connect(&self, node: i32) -> Result<Conn> {
        let targets: Vec<String> = match node {
            BOOTSTRAP => {
                self.cfg.bootstrap.split(',').map(|s| s.trim().to_string()).filter(|s| !s.is_empty()).collect()
            }
            n => vec![
                self.addrs
                    .lock()
                    .unwrap()
                    .get(&n)
                    .cloned()
                    .with_context(|| format!("broker {n} is not in the cluster metadata"))?,
            ],
        };
        let mut last = anyhow!("no bootstrap servers");
        for addr in targets {
            match tokio::time::timeout(CONNECT_TIMEOUT, Conn::connect_with(&addr, &self.sec)).await {
                Ok(Ok(c)) => {
                    if node == BOOTSTRAP {
                        *self.apis.lock().unwrap() = c.api_keys();
                    }
                    return Ok(c);
                }
                Ok(Err(e)) => last = e,
                Err(_) => last = anyhow!("connect to {addr}: no answer within {} s", CONNECT_TIMEOUT.as_secs()),
            }
        }
        Err(last)
    }

    /// The connection to `node` (BOOTSTRAP = any broker), held for one request at a time.
    async fn conn(&self, node: i32) -> Result<tokio::sync::OwnedMutexGuard<Option<Conn>>> {
        let mut g = self.slot(node).lock_owned().await;
        if g.is_none() {
            *g = Some(self.connect(node).await?);
        }
        Ok(g)
    }

    /// A failed or timed-out call drops the connection, so the next one reconnects.
    fn finish<T>(g: &mut Option<Conn>, r: Result<Result<T>, tokio::time::error::Elapsed>) -> Result<T> {
        match r {
            Ok(Ok(v)) => Ok(v),
            Ok(Err(e)) => {
                *g = None;
                Err(e)
            }
            Err(_) => {
                *g = None;
                bail!("the broker did not answer within {} s", CALL_TIMEOUT.as_secs())
            }
        }
    }

    async fn call<R: Request + Send>(&self, node: i32, req: R) -> Result<R::Response> {
        let mut g = self.conn(node).await?;
        let r = tokio::time::timeout(CALL_TIMEOUT, g.as_mut().unwrap().call(req)).await;
        Self::finish(&mut g, r)
    }

    /// Build the request for the version the broker speaks (None = it doesn't offer the API).
    async fn call_v<R: Request + Send>(&self, node: i32, mk: impl FnOnce(i16) -> R) -> Result<R::Response> {
        let mut g = self.conn(node).await?;
        let v = g
            .as_ref()
            .unwrap()
            .version::<R>()
            .ok_or_else(|| anyhow!("this cluster does not support {:?}", ApiKey::try_from(R::KEY).ok()))?;
        let r = tokio::time::timeout(CALL_TIMEOUT, g.as_mut().unwrap().call(mk(v))).await;
        Self::finish(&mut g, r)
    }

    // -----------------------------------------------------------------------
    // Metadata

    pub async fn meta(&self) -> Result<Arc<Meta>> {
        if let Some((at, m)) = &*self.meta.lock().unwrap()
            && at.elapsed() < META_TTL
        {
            return Ok(m.clone());
        }
        self.meta_fresh().await
    }

    async fn meta_fresh(&self) -> Result<Arc<Meta>> {
        let r = self
            .call(BOOTSTRAP, MetadataRequest::default().with_topics(None).with_allow_auto_topic_creation(false))
            .await?;
        let m = Arc::new(Meta {
            controller: r.controller_id.0,
            brokers: r
                .brokers
                .iter()
                .map(|b| BrokerMeta { id: b.node_id.0, host: b.host.to_string(), port: b.port })
                .collect(),
            topics: r
                .topics
                .iter()
                .filter(|t| t.error_code == 0)
                .filter_map(|t| {
                    let mut parts: Vec<PartMeta> = t
                        .partitions
                        .iter()
                        .map(|p| PartMeta {
                            p: p.partition_index,
                            leader: p.leader_id.0,
                            replicas: p.replica_nodes.iter().map(|b| b.0).collect(),
                            isr: p.isr_nodes.iter().map(|b| b.0).collect(),
                        })
                        .collect();
                    parts.sort_by_key(|p| p.p);
                    Some(TopicMeta {
                        name: t.name.as_ref()?.0.to_string(),
                        id: t.topic_id.to_string(),
                        internal: t.is_internal,
                        parts,
                    })
                })
                .collect(),
        });
        {
            let mut a = self.addrs.lock().unwrap();
            for b in &m.brokers {
                let addr = format!("{}:{}", b.host, b.port);
                if a.get(&b.id) != Some(&addr) {
                    a.insert(b.id, addr);
                    self.slots.lock().unwrap().remove(&b.id);
                }
            }
        }
        *self.meta.lock().unwrap() = Some((Instant::now(), m.clone()));
        Ok(m)
    }

    /// Offsets of many partitions at once, one ListOffsets per leader. ts: -2 earliest, -1 latest.
    /// ListOffsets(`ts`: -2 earliest, -1 latest, else a timestamp) from each partition's leader;
    /// partitions without a leader or with an error are missing from the result.
    /// A leader that answers LEADER_NOT_AVAILABLE (5) or NOT_LEADER_OR_FOLLOWER (6) is asked again
    /// for up to 2 s, as Kafka clients retry: a broker that has just registered leads before its
    /// first lease grant. A broker that doesn't answer is not retried.
    pub(crate) async fn offsets(&self, m: &Meta, tps: &[(String, i32)], ts: i64) -> HashMap<(String, i32), i64> {
        let mut out = HashMap::new();
        let mut todo = tps.to_vec();
        for attempt in 0..10 {
            if attempt > 0 {
                tokio::time::sleep(Duration::from_millis(200)).await;
            }
            todo = self.offsets_once(m, &todo, ts, &mut out).await;
            if todo.is_empty() {
                break;
            }
        }
        out
    }

    /// One round of `offsets`; returns the partitions whose leader asked for a retry.
    async fn offsets_once(
        &self,
        m: &Meta,
        tps: &[(String, i32)],
        ts: i64,
        out: &mut HashMap<(String, i32), i64>,
    ) -> Vec<(String, i32)> {
        use list_offsets_request::{ListOffsetsPartition, ListOffsetsTopic};
        let mut by: HashMap<i32, BTreeMap<&str, Vec<i32>>> = HashMap::new();
        for (t, p) in tps {
            let leader = m.topic(t).and_then(|tm| tm.parts.iter().find(|x| x.p == *p)).map_or(-1, |x| x.leader);
            if leader >= 0 {
                by.entry(leader).or_default().entry(t.as_str()).or_default().push(*p);
            }
        }
        let mut retry = vec![];
        // Limit: one leader at a time; join the requests if clusters with many brokers feel slow.
        for (leader, topics) in by {
            let req = ListOffsetsRequest::default().with_replica_id(BrokerId(-1)).with_topics(
                topics
                    .into_iter()
                    .map(|(t, ps)| {
                        ListOffsetsTopic::default().with_name(client::topic_name(t)).with_partitions(
                            ps.into_iter()
                                .map(|p| ListOffsetsPartition::default().with_partition_index(p).with_timestamp(ts))
                                .collect(),
                        )
                    })
                    .collect(),
            );
            let Ok(r) = self.call(leader, req).await else { continue };
            for t in r.topics {
                for p in t.partitions {
                    let key = (t.name.0.to_string(), p.partition_index);
                    match p.error_code {
                        0 => {
                            out.insert(key, p.offset);
                        }
                        5 | 6 => retry.push(key),
                        _ => {}
                    }
                }
            }
        }
        retry
    }

    // -----------------------------------------------------------------------
    // Topics and records

    /// All configs of a topic (2) or broker (4), with source and documentation.
    pub async fn describe_configs(&self, resource_type: i8, name: &str, node: i32) -> Result<Vec<Value>> {
        let r = self
            .call_v(node, |v| {
                DescribeConfigsRequest::default().with_include_documentation(v >= 3).with_resources(vec![
                    describe_configs_request::DescribeConfigsResource::default()
                        .with_resource_type(resource_type)
                        .with_resource_name(StrBytes::from_string(name.to_string()))
                        .with_configuration_keys(None),
                ])
            })
            .await?;
        let x = r.results.into_iter().next().context("empty DescribeConfigs response")?;
        if x.error_code != 0 {
            bail!("{}", x.error_message.as_deref().map(str::to_string).unwrap_or_else(|| ops::err_name(x.error_code)));
        }
        Ok(x.configs.into_iter().map(ops::config_row).collect())
    }

    /// All configs of a topic (DescribeConfigs rows: name, value, source, ...).
    pub async fn topic_configs(&self, topic: &str) -> Result<Vec<Value>> {
        self.describe_configs(2, topic, BOOTSTRAP).await
    }

    /// A topic's effective value of one config (None when not reported).
    pub async fn topic_config(&self, topic: &str, key: &str) -> Result<Option<String>> {
        let rows = self.topic_configs(topic).await?;
        Ok(rows.into_iter().find(|r| r["name"] == key).and_then(|r| r["value"].as_str().map(str::to_string)))
    }

    /// Fetch one partition from its leader, starting at `at`.
    pub(crate) async fn read(&self, m: &Meta, topic: &str, p: i32, at: i64) -> Result<Vec<Record>> {
        let leader = m
            .topic(topic)
            .and_then(|t| t.parts.iter().find(|x| x.p == p))
            .map(|x| x.leader)
            .filter(|l| *l >= 0)
            .context("partition has no leader")?;
        let mut g = self.conn(leader).await?;
        let r = tokio::time::timeout(CALL_TIMEOUT, g.as_mut().unwrap().fetch(topic, &[(p, at)], 0)).await;
        Ok(Self::finish(&mut g, r)?.pop().map(|x| x.records).unwrap_or_default())
    }

    async fn positions(
        &self,
        m: &Meta,
        topic: &str,
        q: &HashMap<String, String>,
        o: &ScanOpts,
    ) -> Result<Vec<(i32, i64, i64)>> {
        let t = m.topic(topic).with_context(|| format!("no topic {topic}"))?;
        let parts: Vec<i32> = match q.get("partition").filter(|s| !s.is_empty()) {
            Some(p) => {
                let p: i32 = p.parse().context("partition must be a number")?;
                if !t.parts.iter().any(|x| x.p == p) {
                    bail!("partition {p} does not exist ({topic} has {})", t.parts.len());
                }
                vec![p]
            }
            None => t.parts.iter().map(|x| x.p).take(MAX_LISTED).collect(),
        };
        let tps: Vec<(String, i32)> = parts.iter().map(|p| (topic.to_string(), *p)).collect();
        let (starts, ends) = (self.offsets(m, &tps, -2).await, self.offsets(m, &tps, -1).await);
        let at = q
            .get("at")
            .filter(|s| !s.is_empty())
            .map(|s| s.parse::<i64>())
            .transpose()
            .context("at must be a number")?;
        let from = q.get("from").map_or("latest", String::as_str);
        let by_time = match (from, at) {
            ("time", Some(ts)) => self.offsets(m, &tps, ts).await,
            _ => HashMap::new(),
        };
        parts
            .iter()
            .map(|p| {
                let k = (topic.to_string(), *p);
                let (s, e) = (starts.get(&k).copied().unwrap_or(0), ends.get(&k).copied().unwrap_or(0));
                let pos = match (from, at) {
                    ("earliest", _) => s,
                    ("offset", Some(o)) => o.clamp(s, e),
                    ("time", Some(_)) => by_time.get(&k).copied().filter(|o| *o >= 0).unwrap_or(e).clamp(s, e),
                    ("latest", _) => o.latest_start(s, e, parts.len()),
                    _ => bail!("from must be latest, earliest, offset (with at) or time (with at)"),
                };
                Ok((*p, pos, e))
            })
            .collect()
    }

    pub async fn messages(&self, topic: &str, q: &HashMap<String, String>, mask: &Masker) -> Result<Value> {
        let m = self.meta().await?;
        let o = ScanOpts::from_query(q)?;
        let starts = self.positions(&m, topic, q, &o).await?;
        ops::scan(topic, starts, &o, mask, |p, at| Box::pin(self.read(&m, topic, p, at))).await
    }

    pub async fn produce(&self, topic: &str, v: &Value) -> Result<Value> {
        let m = self.meta().await?;
        let t = m.topic(topic).with_context(|| format!("no topic {topic}"))?;
        let (key, value, headers) = ops::produce_parts(v)?;
        let n = t.parts.len() as i32;
        let p = ops::pick_partition(v, key.as_ref(), n)?;
        let leader = t
            .parts
            .iter()
            .find(|x| x.p == p)
            .map(|x| x.leader)
            .filter(|l| *l >= 0)
            .context("partition has no leader")?;
        let batch = client::encode_records([(key, value, headers)], client::now_ms())?;
        let mut g = self.conn(leader).await?;
        let r = tokio::time::timeout(CALL_TIMEOUT, g.as_mut().unwrap().produce(topic, p, batch, -1)).await;
        let offset = Self::finish(&mut g, r)?;
        Ok(json!({"topic": topic, "partition": p, "offset": offset, "scheduled": false}))
    }

    pub async fn create_topic(&self, v: &Value) -> Result<Value> {
        use create_topics_request::{CreatableTopic, CreatableTopicConfig};
        let name = v["name"].as_str().map(str::trim).filter(|s| !s.is_empty()).context("name is required")?.to_string();
        let parts = v["partitions"].as_i64().unwrap_or(-1) as i32;
        let rf = v["replication_factor"].as_i64().unwrap_or(-1) as i16;
        let mut configs = vec![];
        for (k, val) in v["configs"].as_object().into_iter().flatten() {
            let val = val.as_str().map(str::to_string).unwrap_or_else(|| val.to_string());
            ops::validate_config(k, &val).map_err(|e| anyhow!(e))?;
            configs.push(
                CreatableTopicConfig::default()
                    .with_name(StrBytes::from_string(k.clone()))
                    .with_value(Some(StrBytes::from_string(val))),
            );
        }
        let req = CreateTopicsRequest::default().with_timeout_ms(30_000).with_topics(vec![
            CreatableTopic::default()
                .with_name(client::topic_name(&name))
                .with_num_partitions(parts)
                .with_replication_factor(rf)
                .with_configs(configs),
        ]);
        let r = self.call(BOOTSTRAP, req).await?;
        let x = r.topics.first().context("empty CreateTopics response")?;
        if x.error_code != 0 {
            bail!("{}", x.error_message.as_deref().map(str::to_string).unwrap_or_else(|| ops::err_name(x.error_code)));
        }
        self.meta_fresh().await.ok();
        Ok(json!({"created": name, "partitions": x.num_partitions}))
    }

    pub async fn delete_topic(&self, name: &str) -> Result<Value> {
        {
            let mut g = self.conn(BOOTSTRAP).await?;
            let r = tokio::time::timeout(CALL_TIMEOUT, g.as_mut().unwrap().delete_topic(name)).await;
            Self::finish(&mut g, r)?;
        } // release the connection before meta_fresh() needs it again (it would wait on itself)
        self.meta_fresh().await.ok();
        Ok(json!({"deleted": name}))
    }

    // -----------------------------------------------------------------------
    // Consumer groups

    async fn coordinator(&self, group: &str) -> Result<i32> {
        if let Some(n) = self.coords.lock().unwrap().get(group) {
            return Ok(*n);
        }
        let r = self
            .call_v(BOOTSTRAP, |v| {
                let req = FindCoordinatorRequest::default().with_key_type(0);
                if v >= 4 {
                    req.with_coordinator_keys(vec![StrBytes::from_string(group.to_string())])
                } else {
                    req.with_key(StrBytes::from_string(group.to_string()))
                }
            })
            .await?;
        let (code, node, host, port) = match r.coordinators.first() {
            Some(c) => (c.error_code, c.node_id.0, c.host.to_string(), c.port),
            None => (r.error_code, r.node_id.0, r.host.to_string(), r.port),
        };
        client::check(code, &format!("find the coordinator of group {group}"))?;
        self.addrs.lock().unwrap().entry(node).or_insert(format!("{host}:{port}"));
        self.coords.lock().unwrap().insert(group.to_string(), node);
        Ok(node)
    }

    async fn group_call<R: Request + Clone + Send>(&self, group: &str, req: R) -> Result<R::Response> {
        let node = self.coordinator(group).await?;
        match self.call(node, req.clone()).await {
            Ok(r) => Ok(r),
            Err(_) => {
                // The coordinator moved (or the connection broke): look it up again once.
                self.coords.lock().unwrap().remove(group);
                let node = self.coordinator(group).await?;
                self.call(node, req).await
            }
        }
    }

    async fn list_groups(&self, m: &Meta) -> Vec<String> {
        let mut out: Vec<String> = vec![];
        for b in &m.brokers {
            if let Ok(r) = self.call(b.id, ListGroupsRequest::default()).await {
                out.extend(r.groups.into_iter().map(|g| g.group_id.0.to_string()));
            }
        }
        out.sort();
        out.dedup();
        out
    }

    async fn describe_group(&self, g: &str) -> Result<describe_groups_response::DescribedGroup> {
        let r = self
            .group_call(
                g,
                DescribeGroupsRequest::default().with_groups(vec![GroupId(StrBytes::from_string(g.to_string()))]),
            )
            .await?;
        let d = r.groups.into_iter().next().context("empty DescribeGroups response")?;
        client::check(d.error_code, &format!("describe group {g}"))?;
        Ok(d)
    }

    async fn committed(&self, g: &str) -> Result<Vec<(String, i32, i64)>> {
        let r = self
            .group_call(
                g,
                OffsetFetchRequest::default()
                    .with_group_id(GroupId(StrBytes::from_string(g.to_string())))
                    .with_topics(None),
            )
            .await?;
        client::check(r.error_code, &format!("fetch offsets of group {g}"))?;
        let mut v: Vec<_> = r
            .topics
            .into_iter()
            .flat_map(|t| {
                let name = t.name.0.to_string();
                t.partitions
                    .into_iter()
                    .filter(|p| p.error_code == 0 && p.committed_offset >= 0)
                    .map(move |p| (name.clone(), p.partition_index, p.committed_offset))
            })
            .collect();
        v.sort();
        Ok(v)
    }

    pub async fn groups(&self) -> Result<Value> {
        let m = self.meta().await?;
        let ids = self.list_groups(&m).await;
        let mut rows = vec![];
        let mut all = vec![];
        for g in ids.iter().take(MAX_LISTED) {
            let Ok(d) = self.describe_group(g).await else { continue };
            let committed = self.committed(g).await.unwrap_or_default();
            all.extend(committed.iter().map(|c| (c.0.clone(), c.1)));
            rows.push((d, committed));
        }
        all.sort();
        all.dedup();
        let ends = self.offsets(&m, &all, -1).await;
        let out: Vec<Value> = rows
            .into_iter()
            .map(|(d, committed)| {
                let mut topics: Vec<&str> = committed.iter().map(|c| c.0.as_str()).collect();
                topics.dedup();
                let lag: i64 = committed.iter().map(|(t, p, o)| ends.get(&(t.clone(), *p)).map_or(0, |e| (e - o).max(0))).sum();
                json!({"group": d.group_id.0.to_string(), "state": d.group_state.to_string(), "protocol_type": d.protocol_type.to_string(),
                       "members": d.members.len(), "topics": topics, "lag": lag, "committed": committed.iter().map(|c| c.2.max(0)).sum::<i64>()})
            })
            .collect();
        Ok(json!({"groups": out, "total": ids.len()}))
    }

    pub async fn group(&self, g: &str) -> Result<Option<Value>> {
        let m = self.meta().await?;
        let d = match self.describe_group(g).await {
            Ok(d) => d,
            Err(e) if e.to_string().contains("GROUP_ID_NOT_FOUND") => return Ok(None),
            Err(e) => return Err(e),
        };
        let committed = self.committed(g).await?;
        if d.group_state.as_str() == "Dead" && committed.is_empty() {
            return Ok(None);
        }
        let mut owner: HashMap<(String, i32), String> = HashMap::new();
        let members: Vec<Value> = d
            .members
            .iter()
            .take(MAX_LISTED)
            .map(|mm| {
                let a = ops::assignment(&mm.member_assignment);
                for (t, ps) in &a {
                    for p in ps {
                        owner.insert((t.clone(), *p), mm.member_id.to_string());
                    }
                }
                json!({"member_id": mm.member_id.to_string(), "instance_id": mm.group_instance_id.as_ref().map(|s| s.to_string()),
                       "client_id": mm.client_id.to_string(), "host": mm.client_host.to_string(),
                       "assigned": a.iter().map(|(t, ps)| json!({"topic": t, "partitions": ps})).collect::<Vec<_>>()})
            })
            .collect();
        let tps: Vec<(String, i32)> = committed.iter().map(|c| (c.0.clone(), c.1)).collect();
        let ends = self.offsets(&m, &tps, -1).await;
        let mut total = 0;
        let offsets: Vec<Value> = committed
            .into_iter()
            .take(MAX_LISTED)
            .map(|(t, p, o)| {
                let end = ends.get(&(t.clone(), p)).copied();
                let lag = end.map_or(0, |e| (e - o).max(0));
                total += lag;
                json!({"topic": t, "partition": p, "committed": o, "end": end, "lag": lag, "member": owner.get(&(t.clone(), p))})
            })
            .collect();
        Ok(Some(json!({"group": g, "state": d.group_state.to_string(), "protocol_type": d.protocol_type.to_string(),
                        "protocol": d.protocol_data.to_string(), "members": members, "offsets": offsets, "lag": total})))
    }

    /// Plan (and with `execute: true`, apply) an offset reset. See ops::reset_target.
    pub async fn reset(&self, g: &str, v: &Value, execute: bool) -> Result<Value> {
        let m = self.meta().await?;
        let to = ops::ResetTo::parse(v)?;
        let state = match self.describe_group(g).await {
            Ok(d) => d.group_state.to_string(),
            Err(e) if e.to_string().contains("GROUP_ID_NOT_FOUND") => String::new(),
            Err(e) => return Err(e),
        };
        let committed = self.committed(g).await?;
        let tps = ops::reset_scope(v, &committed, |t| m.topic(t).map(|t| t.parts.iter().map(|p| p.p).collect()))?;
        let (starts, ends) = (self.offsets(&m, &tps, -2).await, self.offsets(&m, &tps, -1).await);
        let by_time = match to {
            ops::ResetTo::Time(ts) => self.offsets(&m, &tps, ts).await,
            _ => HashMap::new(),
        };
        let plan = ops::reset_plan(&to, &tps, &committed, &starts, &ends, &by_time)?;
        if execute {
            ops::check_resettable(g, &state)?;
            let r = self.group_call(g, ops::commit_request(g, &plan.1)).await?;
            ops::commit_result(&r)?;
            tracing::info!("mcp: reset offsets of group {g} on {} ({} partitions)", self.cfg.name, plan.1.len());
        }
        Ok(
            json!({"group": g, "state": state, "resettable": ops::check_resettable(g, &state).is_ok(), "executed": execute, "rows": plan.0}),
        )
    }
}
