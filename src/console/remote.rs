// SPDX-License-Identifier: AGPL-3.0-only
// Copyright (c) 2026 Cubiconix Technologies Private Limited

//! A cluster the console reaches over the Kafka protocol only (`vayu console`, or extra clusters
//! next to the built-in one): Apache Kafka, Redpanda, VayuMQ or anything else that speaks Kafka.
//! Uses our own client (client.rs, TLS + SASL) with one connection per broker, requests routed
//! to partition leaders and group coordinators as Kafka's AdminClient does
//! (reference/kafka/clients/.../admin/KafkaAdminClient.java: ListOffsets to leaders, group APIs
//! to the coordinator found with FindCoordinator, ListGroups to every broker).
//!
//! Throughput has no broker counters here: it is the change of each partition's end offset
//! (messages in) and of the groups' committed offsets (messages consumed) between samples.

use std::collections::{BTreeMap, HashMap, VecDeque};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use anyhow::{Context, Result, anyhow, bail};
use bytes::Bytes;
use kafka_protocol::messages::*;
use kafka_protocol::protocol::{Request, StrBytes};
use kafka_protocol::records::Record;
use serde_json::{Value, json};
use tokio::sync::watch;

use super::ops::{self, ScanOpts};
use super::settings::{ClusterCfg, Masker};
use crate::client::{self, Conn};

const CONNECT_TIMEOUT: Duration = Duration::from_secs(8);
const CALL_TIMEOUT: Duration = Duration::from_secs(15);
const META_TTL: Duration = Duration::from_secs(3);
const SIZES_TTL: Duration = Duration::from_secs(15);
const SAMPLE_EVERY: Duration = Duration::from_secs(3);
const HISTORY: usize = 200;
/// Groups whose committed offsets the sampler follows (busiest clusters: the first ones).
const SAMPLE_GROUPS: usize = 50;
const MAX_LISTED: usize = 1000;
const BOOTSTRAP: i32 = i32::MIN;

pub struct BrokerMeta {
    pub id: i32,
    pub host: String,
    pub port: i32,
    pub rack: Option<String>,
}

pub struct PartMeta {
    pub p: i32,
    pub leader: i32,
    pub replicas: Vec<i32>,
    pub isr: Vec<i32>,
    pub offline: Vec<i32>,
}

pub struct TopicMeta {
    pub name: String,
    pub id: String,
    pub internal: bool,
    pub parts: Vec<PartMeta>,
}

pub struct Meta {
    pub cluster_id: Option<String>,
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
    /// The built-in console on a cluster node: reach each node over the internal port as this
    /// principal (cluster::forward_conn) instead of over client listeners.
    via: Option<(Arc<crate::cluster::Cluster>, String)>,
    slots: Mutex<HashMap<i32, Slot>>,
    addrs: Mutex<HashMap<i32, String>>,
    meta: Mutex<Option<(Instant, Arc<Meta>)>>,
    sizes: Mutex<Option<(Instant, Arc<HashMap<(String, i32), i64>>)>>,
    coords: Mutex<HashMap<String, i32>>,
    /// API keys the bootstrap broker offers (for the feature checks and the cluster card).
    apis: Mutex<Vec<i16>>,
    // Live throughput, sampled only while a browser watches.
    tx: watch::Sender<Arc<str>>,
    history: Mutex<VecDeque<Value>>,
    running: AtomicBool,
}

impl Remote {
    pub fn new(cfg: ClusterCfg) -> Result<Arc<Remote>> {
        let sec = cfg.security()?;
        Ok(Self::with_security(cfg, sec))
    }

    /// With connection security given directly (`vayu mcp` passes its own TLS/SASL settings).
    pub fn with_security(cfg: ClusterCfg, sec: client::Security) -> Arc<Remote> {
        Self::build(cfg, sec, None)
    }

    /// The cluster this node belongs to, every request run as `principal` (see `via`).
    pub fn forwarded(cfg: ClusterCfg, c: Arc<crate::cluster::Cluster>, principal: String) -> Arc<Remote> {
        Self::build(cfg, client::Security::default(), Some((c, principal)))
    }

    fn build(
        cfg: ClusterCfg,
        sec: client::Security,
        via: Option<(Arc<crate::cluster::Cluster>, String)>,
    ) -> Arc<Remote> {
        let (tx, _) = watch::channel(Arc::<str>::from("{}"));
        Arc::new(Remote {
            cfg,
            sec,
            via,
            slots: Mutex::default(),
            addrs: Mutex::default(),
            meta: Mutex::default(),
            sizes: Mutex::default(),
            coords: Mutex::default(),
            apis: Mutex::default(),
            tx,
            history: Mutex::default(),
            running: AtomicBool::new(false),
        })
    }

    // -----------------------------------------------------------------------
    // Connections

    fn slot(&self, node: i32) -> Slot {
        self.slots.lock().unwrap().entry(node).or_default().clone()
    }

    async fn connect(&self, node: i32) -> Result<Conn> {
        if let Some((c, principal)) = &self.via {
            let id = if node == BOOTSTRAP { c.me } else { node };
            let conn = tokio::time::timeout(CONNECT_TIMEOUT, crate::cluster::forward_conn(c, id, principal, None))
                .await
                .map_err(|_| anyhow!("node {id}: no answer within {} s", CONNECT_TIMEOUT.as_secs()))??;
            if node == BOOTSTRAP {
                *self.apis.lock().unwrap() = conn.api_keys();
            }
            return Ok(conn);
        }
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

    pub fn supports(&self, key: ApiKey) -> bool {
        self.apis.lock().unwrap().contains(&(key as i16))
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
            cluster_id: r.cluster_id.map(|s| s.to_string()),
            controller: r.controller_id.0,
            brokers: r
                .brokers
                .iter()
                .map(|b| BrokerMeta {
                    id: b.node_id.0,
                    host: b.host.to_string(),
                    port: b.port,
                    rack: b.rack.as_ref().map(|r| r.to_string()),
                })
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
                            offline: p.offline_replicas.iter().map(|b| b.0).collect(),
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

    fn kind(&self, m: &Meta) -> &'static str {
        ops::detect_kind(m.cluster_id.as_deref())
    }

    /// Offsets of many partitions at once, one ListOffsets per leader. ts: -2 earliest, -1 latest.
    /// ListOffsets(`ts`: -2 earliest, -1 latest, else a timestamp) from each partition's leader;
    /// partitions without a leader or with an error are missing from the result.
    pub(crate) async fn offsets(&self, m: &Meta, tps: &[(String, i32)], ts: i64) -> HashMap<(String, i32), i64> {
        use list_offsets_request::{ListOffsetsPartition, ListOffsetsTopic};
        let mut by: HashMap<i32, BTreeMap<&str, Vec<i32>>> = HashMap::new();
        for (t, p) in tps {
            let leader = m.topic(t).and_then(|tm| tm.parts.iter().find(|x| x.p == *p)).map_or(-1, |x| x.leader);
            if leader >= 0 {
                by.entry(leader).or_default().entry(t.as_str()).or_default().push(*p);
            }
        }
        let mut out = HashMap::new();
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
                for p in t.partitions.into_iter().filter(|p| p.error_code == 0) {
                    out.insert((t.name.0.to_string(), p.partition_index), p.offset);
                }
            }
        }
        out
    }

    fn all_tps(m: &Meta, limit: usize) -> Vec<(String, i32)> {
        m.topics.iter().flat_map(|t| t.parts.iter().map(move |p| (t.name.clone(), p.p))).take(limit).collect()
    }

    /// Bytes per partition from DescribeLogDirs (leader replica), if the cluster offers it.
    async fn sizes(&self, m: &Meta) -> Option<Arc<HashMap<(String, i32), i64>>> {
        if let Some((at, s)) = &*self.sizes.lock().unwrap()
            && at.elapsed() < SIZES_TTL
        {
            return Some(s.clone());
        }
        if !self.supports(ApiKey::DescribeLogDirs) {
            return None;
        }
        let leaders: HashMap<(&str, i32), i32> =
            m.topics.iter().flat_map(|t| t.parts.iter().map(move |p| ((t.name.as_str(), p.p), p.leader))).collect();
        let mut out = HashMap::new();
        for b in &m.brokers {
            let Ok(r) = self.call(b.id, DescribeLogDirsRequest::default().with_topics(None)).await else { continue };
            for d in r.results.iter().filter(|d| d.error_code == 0) {
                for t in &d.topics {
                    for p in &t.partitions {
                        if !p.is_future_key && leaders.get(&(t.name.0.as_str(), p.partition_index)) == Some(&b.id) {
                            out.insert((t.name.0.to_string(), p.partition_index), p.partition_size);
                        }
                    }
                }
            }
        }
        let out = Arc::new(out);
        *self.sizes.lock().unwrap() = Some((Instant::now(), out.clone()));
        Some(out)
    }

    // -----------------------------------------------------------------------
    // Screens

    /// Connect and describe the cluster (Settings → Test connection).
    pub async fn probe(&self) -> Result<Value> {
        let t0 = Instant::now();
        let m = self.meta_fresh().await?;
        let kind = self.kind(&m);
        Ok(
            json!({"ok": true, "kind": kind, "kind_label": ops::kind_label(kind), "cluster_id": m.cluster_id, "brokers": m.brokers.len(),
                  "topics": m.topics.len(), "ms": t0.elapsed().as_millis() as u64, "apis": self.apis.lock().unwrap().len()}),
        )
    }

    pub async fn overview(&self) -> Result<Value> {
        let m = self.meta().await?;
        let kind = self.kind(&m);
        let parts: usize = m.topics.iter().map(|t| t.parts.len()).sum();
        let under: usize = m.topics.iter().flat_map(|t| &t.parts).filter(|p| p.isr.len() < p.replicas.len()).count();
        let offline: usize = m.topics.iter().flat_map(|t| &t.parts).filter(|p| p.leader < 0).count();
        let sizes = self.sizes(&m).await;
        Ok(json!({
            "kind": kind, "kind_label": ops::kind_label(kind), "cluster_id": m.cluster_id, "name": self.cfg.name,
            "internals": false, "bootstrap": self.cfg.bootstrap, "writes": self.cfg.writes,
            "brokers": m.brokers.len(), "controller": m.controller, "topics": m.topics.len(), "partitions": parts,
            "under_replicated": under, "offline": offline, "data_bytes": sizes.map(|s| s.values().sum::<i64>()),
            "tls": self.cfg.tls, "sasl": self.cfg.sasl_mechanism, "user": self.cfg.username,
        }))
    }

    pub async fn topics(&self) -> Result<Value> {
        let m = self.meta().await?;
        let tps = Self::all_tps(&m, 20_000);
        let (starts, ends) = (self.offsets(&m, &tps, -2).await, self.offsets(&m, &tps, -1).await);
        let sizes = self.sizes(&m).await;
        let cfgs = self
            .configs_of(
                2,
                &m.topics.iter().take(MAX_LISTED).map(|t| t.name.as_str()).collect::<Vec<_>>(),
                &["retention.ms", "retention.bytes", "cleanup.policy"],
            )
            .await;
        let list: Vec<Value> = m
            .topics
            .iter()
            .take(MAX_LISTED)
            .map(|t| {
                let k = |p: i32| (t.name.clone(), p);
                let msgs: i64 = t.parts.iter().map(|p| ends.get(&k(p.p)).unwrap_or(&0) - starts.get(&k(p.p)).unwrap_or(&0)).sum();
                let c = cfgs.get(&t.name);
                let get = |n: &str| c.and_then(|c| c.get(n)).cloned();
                json!({"name": t.name, "partitions": t.parts.len(), "messages": msgs.max(0),
                       "bytes": sizes.as_ref().map(|s| t.parts.iter().map(|p| s.get(&k(p.p)).copied().unwrap_or(0)).sum::<i64>()),
                       "retention_ms": get("retention.ms"), "retention_bytes": get("retention.bytes"), "cleanup_policy": get("cleanup.policy"),
                       "internal": t.internal || t.name.starts_with("__") || t.name.starts_with('_'),
                       "replication": t.parts.first().map_or(0, |p| p.replicas.len()),
                       "under_replicated": t.parts.iter().filter(|p| p.isr.len() < p.replicas.len()).count()})
            })
            .collect();
        Ok(json!({"topics": list, "total": m.topics.len()}))
    }

    /// A few configs of many resources in one DescribeConfigs.
    async fn configs_of(
        &self,
        resource_type: i8,
        names: &[&str],
        keys: &[&str],
    ) -> HashMap<String, HashMap<String, String>> {
        if names.is_empty() {
            return HashMap::new();
        }
        let req = DescribeConfigsRequest::default().with_resources(
            names
                .iter()
                .map(|t| {
                    describe_configs_request::DescribeConfigsResource::default()
                        .with_resource_type(resource_type)
                        .with_resource_name(StrBytes::from_string(t.to_string()))
                        .with_configuration_keys(Some(
                            keys.iter().map(|k| StrBytes::from_string(k.to_string())).collect(),
                        ))
                })
                .collect(),
        );
        let Ok(r) = self.call(BOOTSTRAP, req).await else { return HashMap::new() };
        r.results
            .into_iter()
            .filter(|x| x.error_code == 0)
            .map(|x| {
                (
                    x.resource_name.to_string(),
                    x.configs
                        .into_iter()
                        .map(|c| (c.name.to_string(), c.value.map(|v| v.to_string()).unwrap_or_default()))
                        .collect(),
                )
            })
            .collect()
    }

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

    pub async fn topic(&self, name: &str) -> Result<Option<Value>> {
        let m = self.meta().await?;
        let Some(t) = m.topic(name) else { return Ok(None) };
        let tps: Vec<(String, i32)> = t.parts.iter().map(|p| (name.to_string(), p.p)).collect();
        let (starts, ends) = (self.offsets(&m, &tps, -2).await, self.offsets(&m, &tps, -1).await);
        let sizes = self.sizes(&m).await;
        let configs = self.describe_configs(2, name, BOOTSTRAP).await.unwrap_or_default();
        let cfg =
            |n: &str| configs.iter().find(|c| c["name"] == n).and_then(|c| c["value"].as_str().map(str::to_string));
        let parts: Vec<Value> = t
            .parts
            .iter()
            .take(MAX_LISTED)
            .map(|p| {
                let k = (name.to_string(), p.p);
                json!({"partition": p.p, "start": starts.get(&k).copied().unwrap_or(0), "end": ends.get(&k).copied().unwrap_or(0),
                       "bytes": sizes.as_ref().and_then(|s| s.get(&k).copied()), "segments": null, "rates": null,
                       "segment_bases": [], "cleaned_to": null,
                       "leader": p.leader, "replicas": p.replicas, "isr": p.isr, "offline": p.offline})
            })
            .collect();
        let msgs: i64 = parts.iter().map(|p| p["end"].as_i64().unwrap_or(0) - p["start"].as_i64().unwrap_or(0)).sum();
        Ok(Some(json!({
            "name": name, "id": t.id, "partitions": t.parts.len(), "messages": msgs.max(0),
            "bytes": sizes.as_ref().map(|_| parts.iter().map(|p| p["bytes"].as_i64().unwrap_or(0)).sum::<i64>()),
            "retention_ms": cfg("retention.ms"), "retention_bytes": cfg("retention.bytes"), "cleanup_policy": cfg("cleanup.policy"),
            "internal": t.internal || name.starts_with("__"), "replication": t.parts.first().map_or(0, |p| p.replicas.len()),
            "partition_list": parts, "configs": configs,
        })))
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
        Ok(Self::finish(&mut g, r)?.pop().map(|x| x.2).unwrap_or_default())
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

    /// Live tail: new records from now on, pushed as they arrive.
    pub async fn tail(
        self: Arc<Self>,
        topic: String,
        q: HashMap<String, String>,
        mask: Masker,
        tx: &mut http_body_util::channel::Sender<Bytes, std::convert::Infallible>,
    ) -> Result<()> {
        let m = self.meta().await?;
        let mut q2 = q.clone();
        q2.insert("from".into(), "latest".into());
        q2.insert("limit".into(), "1".into());
        let o = ScanOpts::from_query(&q2)?;
        let pos: Vec<(i32, i64)> =
            self.positions(&m, &topic, &q2, &o).await?.into_iter().map(|(p, _, e)| (p, e)).collect();
        let f = ops::Filter::from_query(&q)?;
        let (me, t) = (self.clone(), topic.clone());
        ops::tail(&topic, pos, &f, &mask, ops::value_bytes(&q), tx, move |p, at| {
            let (me, t) = (me.clone(), t.clone());
            Box::pin(async move {
                let m = me.meta().await?;
                me.read(&m, &t, p, at).await
            })
        })
        .await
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

    pub async fn alter_configs(&self, resource_type: i8, name: &str, v: &Value) -> Result<Value> {
        let req = ops::alter_configs_request(resource_type, name, v)?;
        let node = if resource_type == 4 { name.parse().unwrap_or(BOOTSTRAP) } else { BOOTSTRAP };
        ops::alter_configs_result(self.call(node, req).await?)
    }

    pub async fn add_partitions(&self, topic: &str, count: i64) -> Result<Value> {
        let r =
            ops::create_partitions_result(self.call(BOOTSTRAP, ops::create_partitions_request(topic, count)?).await?);
        self.meta_fresh().await.ok();
        r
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
            tracing::info!("console: reset offsets of group {g} on {} ({} partitions)", self.cfg.name, plan.1.len());
        }
        Ok(
            json!({"group": g, "state": state, "resettable": ops::check_resettable(g, &state).is_ok(), "executed": execute, "rows": plan.0}),
        )
    }

    pub async fn delete_group(&self, g: &str) -> Result<Value> {
        let r = self
            .group_call(
                g,
                DeleteGroupsRequest::default().with_groups_names(vec![GroupId(StrBytes::from_string(g.to_string()))]),
            )
            .await?;
        self.coords.lock().unwrap().remove(g);
        ops::delete_group_result(&r)
    }

    pub async fn delete_offsets(&self, g: &str, v: &Value) -> Result<Value> {
        let topic = v["topic"].as_str().context("send the topic")?;
        let parts: Vec<i32> = self.committed(g).await?.into_iter().filter(|x| x.0 == topic).map(|x| x.1).collect();
        if parts.is_empty() {
            bail!("group {g} has no committed offsets on {topic}");
        }
        let r = self.group_call(g, ops::offset_delete_request(g, topic, &parts)).await?;
        let out = ops::offset_delete_result(&r, topic)?;
        tracing::info!("console: deleted offsets of group {g} on {topic} on {}", self.cfg.name);
        Ok(out)
    }

    /// DeleteRecords goes to each partition's leader.
    pub async fn delete_records(&self, topic: &str, v: &Value) -> Result<Value> {
        let m = self.meta_fresh().await?;
        let t = m.topic(topic).with_context(|| format!("no topic {topic}"))?;
        let spec = ops::delete_records_spec(v, &t.parts.iter().map(|p| p.p).collect::<Vec<_>>())?;
        let mut by_leader: BTreeMap<i32, Vec<(i32, i64)>> = BTreeMap::new();
        for (p, o) in spec {
            let leader = t.parts.iter().find(|x| x.p == p).map_or(-1, |x| x.leader);
            if leader < 0 {
                bail!("partition {p} has no leader");
            }
            by_leader.entry(leader).or_default().push((p, o));
        }
        let mut all = DeleteRecordsResponse::default();
        for (leader, spec) in by_leader {
            let r = self.call(leader, ops::delete_records_request(topic, &spec)).await?;
            all.topics.extend(r.topics);
        }
        let out = ops::delete_records_result(&all)?;
        tracing::info!("console: deleted records of {topic} on {}", self.cfg.name);
        Ok(out)
    }

    /// Any broker forwards reassignments to the controller (KRaft).
    pub async fn reassign(&self, topic: &str, v: &Value) -> Result<Value> {
        let r = self.call(BOOTSTRAP, ops::reassign_request(topic, v)?).await?;
        let out = ops::reassign_result(&r)?;
        tracing::info!("console: reassigned {topic}-{} to {} on {}", v["partition"], v["replicas"], self.cfg.name);
        Ok(out)
    }

    pub async fn reassignments(&self) -> Result<Value> {
        if !self.supports(ApiKey::ListPartitionReassignments) {
            return Ok(json!({"moves": [], "unsupported": true}));
        }
        ops::reassignments(&self.call(BOOTSTRAP, ListPartitionReassignmentsRequest::default().with_topics(None)).await?)
    }

    // -----------------------------------------------------------------------
    // Brokers and security

    pub async fn brokers(&self) -> Result<Value> {
        let m = self.meta_fresh().await?;
        let mut fenced: HashMap<i32, bool> = HashMap::new();
        if self.supports(ApiKey::DescribeCluster)
            && let Ok(r) = self.call(BOOTSTRAP, DescribeClusterRequest::default()).await
        {
            fenced = r.brokers.iter().map(|b| (b.broker_id.0, b.is_fenced)).collect();
        }
        let mut disk: HashMap<i32, (i64, i64, i64)> = HashMap::new();
        if self.supports(ApiKey::DescribeLogDirs) {
            for b in &m.brokers {
                if let Ok(r) = self.call(b.id, DescribeLogDirsRequest::default().with_topics(None)).await {
                    let e = disk.entry(b.id).or_default();
                    for d in r.results.iter().filter(|d| d.error_code == 0) {
                        e.0 += d.topics.iter().flat_map(|t| &t.partitions).map(|p| p.partition_size).sum::<i64>();
                        e.1 += d.total_bytes.max(0);
                        e.2 += d.usable_bytes.max(0);
                    }
                }
            }
        }
        let parts: Vec<&PartMeta> = m.topics.iter().flat_map(|t| &t.parts).collect();
        let maintenance = if self.kind(&m) == "vayumq" {
            let ids: Vec<_> = m.brokers.iter().map(|b| b.id.to_string()).collect();
            self.configs_of(
                4,
                &ids.iter().map(String::as_str).collect::<Vec<_>>(),
                &[crate::cluster::meta::MAINTENANCE],
            )
            .await
        } else {
            HashMap::new()
        };
        let brokers: Vec<Value> = m
            .brokers
            .iter()
            .map(|b| {
                let d = disk.get(&b.id);
                json!({"id": b.id, "host": b.host, "port": b.port, "rack": b.rack, "controller": b.id == m.controller,
                       "leaders": parts.iter().filter(|p| p.leader == b.id).count(), "replicas": parts.iter().filter(|p| p.replicas.contains(&b.id)).count(),
                       "bytes": d.map(|d| d.0), "disk_total": d.map(|d| d.1).filter(|x| *x > 0), "disk_usable": d.map(|d| d.2).filter(|x| *x > 0),
                       "maintenance": maintenance.get(&b.id.to_string()).and_then(|c| c.get(crate::cluster::meta::MAINTENANCE)).map(|v| v == "true"),
                       "fenced": fenced.get(&b.id)})
            })
            .collect();
        let kind = self.kind(&m);
        Ok(
            json!({"cluster_id": m.cluster_id, "controller": m.controller, "kind": kind, "kind_label": ops::kind_label(kind), "brokers": brokers,
                  "partitions": parts.len(), "under_replicated": parts.iter().filter(|p| p.isr.len() < p.replicas.len()).count(),
                  "offline": parts.iter().filter(|p| p.leader < 0).count()}),
        )
    }

    pub async fn broker_configs(&self, id: i32) -> Result<Value> {
        self.meta().await?;
        Ok(json!({"configs": self.describe_configs(4, &id.to_string(), id).await?}))
    }

    pub async fn security(&self) -> Result<Value> {
        let r = self.call(BOOTSTRAP, ops::describe_acls_request()).await?;
        let (authorizer, acls, note) = match r.error_code {
            0 => (true, ops::acl_rows(&r), None),
            54 => (false, vec![], None),
            c => (
                false,
                vec![],
                Some(r.error_message.as_deref().map(str::to_string).unwrap_or_else(|| ops::err_name(c))),
            ),
        };
        let mut users = vec![];
        if self.supports(ApiKey::DescribeUserScramCredentials)
            && let Ok(u) = self.call(BOOTSTRAP, DescribeUserScramCredentialsRequest::default().with_users(None)).await
            && u.error_code == 0
        {
            users = u
                .results
                .iter()
                .filter(|x| x.error_code == 0)
                .map(|x| {
                    json!({"name": x.user.to_string(), "mechanisms": x.credential_infos.iter().map(|c| json!({"mechanism": if c.mechanism == 1 { "SCRAM-SHA-256" } else { "SCRAM-SHA-512" }, "iterations": c.iterations})).collect::<Vec<_>>()})
                })
                .collect();
        }
        Ok(
            json!({"remote": true, "authorizer": authorizer, "acl_error": note, "super_users": [], "allow_if_no_acl": null,
                  "mechanisms": self.cfg.sasl_mechanism.iter().collect::<Vec<_>>(), "users": users,
                  "acl_total": acls.len(), "acls": acls.into_iter().take(MAX_LISTED).collect::<Vec<_>>(),
                  "connected_as": self.cfg.username, "tls": self.cfg.tls}),
        )
    }

    pub async fn create_acl(&self, v: &Value) -> Result<Value> {
        ops::create_acls_result(self.call(BOOTSTRAP, ops::create_acls_request(&ops::acl_spec(v)?)).await?)
    }

    pub async fn delete_acl(&self, v: &Value) -> Result<Value> {
        ops::delete_acls_result(self.call(BOOTSTRAP, ops::delete_acls_request(&ops::acl_spec(v)?)).await?)
    }

    // -----------------------------------------------------------------------
    // Live samples (offset deltas)

    /// Subscribe to live samples; starts the sampler if nobody was watching.
    pub fn watch(self: &Arc<Self>) -> (Vec<Value>, watch::Receiver<Arc<str>>) {
        let rx = self.tx.subscribe();
        if !self.running.swap(true, Ordering::SeqCst) {
            tokio::spawn(self.clone().sampler());
        }
        (self.history.lock().unwrap().iter().cloned().collect(), rx)
    }

    async fn sampler(self: Arc<Self>) {
        let mut prev: Option<(Instant, HashMap<String, i64>)> = None;
        // Consumers commit every few seconds (auto.commit.interval.ms is 5 s by default), so the
        // consumed rate is measured over the last ~15 s instead of one 3 s step, or it flickers to 0.
        let mut outs_hist: std::collections::VecDeque<(Instant, HashMap<String, i64>)> = Default::default();
        let mut idle_since: Option<Instant> = None;
        let mut tick = tokio::time::interval(SAMPLE_EVERY);
        tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
        loop {
            tick.tick().await;
            // Nobody watching for a while: stop polling the cluster.
            if self.tx.receiver_count() == 0 {
                let since = *idle_since.get_or_insert_with(Instant::now);
                if since.elapsed() > Duration::from_secs(30) {
                    break;
                }
                continue;
            }
            idle_since = None;
            let Ok(m) = self.meta().await else { continue };
            let tps = Self::all_tps(&m, 20_000);
            let ends = self.offsets(&m, &tps, -1).await;
            let mut ins: HashMap<String, i64> = HashMap::new();
            for ((t, _), e) in &ends {
                // Internal topics (__consumer_offsets, ...) would top "busiest topics" with offset commits.
                if t.starts_with("__") {
                    continue;
                }
                *ins.entry(t.clone()).or_default() += e;
            }
            let mut outs: HashMap<String, i64> = HashMap::new();
            for g in self.list_groups(&m).await.iter().take(SAMPLE_GROUPS) {
                for (t, _, o) in self.committed(g).await.unwrap_or_default() {
                    *outs.entry(t).or_default() += o;
                }
            }
            let now = Instant::now();
            if let (Some((t0, pin)), Some((t1, pout))) = (&prev, outs_hist.front()) {
                let secs = now.duration_since(*t0).as_secs_f64().max(1e-3);
                let osecs = now.duration_since(*t1).as_secs_f64().max(1e-3);
                let rate = |a: i64, b: Option<&i64>| b.map_or(0.0, |b| ((a - b).max(0) as f64 / secs).round());
                let orate = |a: i64, b: Option<&i64>| b.map_or(0.0, |b| ((a - b).max(0) as f64 / osecs).round());
                let mut topics: Vec<(String, [Value; 4])> = ins
                    .iter()
                    .map(|(t, e)| {
                        let o = outs.get(t).map_or(0.0, |x| orate(*x, pout.get(t)));
                        (t.clone(), [json!(rate(*e, pin.get(t))), Value::Null, json!(o), Value::Null])
                    })
                    .filter(|(_, r)| r[0].as_f64() > Some(0.0) || r[2].as_f64() > Some(0.0))
                    .collect();
                topics.sort_by(|a, b| {
                    (b.1[0].as_f64().unwrap_or(0.0) + b.1[2].as_f64().unwrap_or(0.0))
                        .total_cmp(&(a.1[0].as_f64().unwrap_or(0.0) + a.1[2].as_f64().unwrap_or(0.0)))
                });
                topics.truncate(200);
                let sum = |i: usize| topics.iter().map(|t| t.1[i].as_f64().unwrap_or(0.0)).sum::<f64>();
                let sample = json!({"t": client::now_ms(), "in": [sum(0), null], "out": [sum(2), null], "p50": null, "p99": null, "conns": null,
                                    "topics": topics.into_iter().map(|(t, r)| (t, json!(r))).collect::<serde_json::Map<_, _>>(), "every": SAMPLE_EVERY.as_millis() as u64});
                {
                    let mut h = self.history.lock().unwrap();
                    if h.len() >= HISTORY {
                        h.pop_front();
                    }
                    h.push_back(sample.clone());
                }
                let _ = self.tx.send(Arc::from(sample.to_string()));
            }
            if outs_hist.len() >= 5 {
                outs_hist.pop_front();
            }
            outs_hist.push_back((now, outs));
            prev = Some((now, ins));
        }
        self.running.store(false, Ordering::SeqCst);
    }
}
