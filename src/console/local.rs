// SPDX-License-Identifier: AGPL-3.0-only
// Copyright (c) 2026 VayuMQ authors

//! The built-in cluster (`vayu start --console`): reads go straight to the Store / Coordinator /
//! scheduler (no Kafka-client loopback); live traffic is a 1 s sample of the lock-free counters
//! in `metrics.rs`. Admin writes call the same handlers as the Kafka listener, behind the same
//! per-API authorization (auth/apis.rs), as the logged-in principal.

use std::collections::{HashMap, VecDeque};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use anyhow::{Context, Result};
use bytes::Bytes;
use kafka_protocol::messages::*;
use kafka_protocol::protocol::StrBytes;
use serde_json::{Value, json};
use tokio::sync::watch;

use super::ops::{self, ScanOpts};
use super::settings::Masker;
use crate::auth::{Authz, Security, acl, apis};
use crate::server::Broker;
use crate::{admin, client, data, group, metrics, schedule};

const MAX_LISTED: usize = 1000;
/// Samples kept for charts on page load (1/s).
const HISTORY: usize = 300;
/// Of those, the newest ones keep their per-topic rates.
const HISTORY_TOPICS: usize = 60;
/// Topics per sample (busiest first).
const SAMPLE_TOPICS: usize = 200;

pub struct Local {
    pub b: Arc<Broker>,
    pub allow_writes: bool,
    pub mcp: Option<String>,
    pub sec: Arc<Security>,
    started: Instant,
    started_ms: i64,
    latest: watch::Receiver<Arc<str>>,
    history: Mutex<VecDeque<Value>>,
    /// Data dir size in bytes, refreshed by the sampler.
    disk: Mutex<u64>,
    /// Cluster mode: the views of the whole cluster, one per principal (see `cluster_view`).
    views: Mutex<HashMap<String, Arc<super::remote::Remote>>>,
}

impl Local {
    pub fn start(b: Arc<Broker>, allow_writes: bool, mcp: Option<String>, sec: Arc<Security>) -> Arc<Local> {
        let (tx, rx) = watch::channel(Arc::<str>::from("{}"));
        let l = Arc::new(Local {
            b,
            allow_writes,
            mcp,
            sec,
            started: Instant::now(),
            started_ms: client::now_ms(),
            latest: rx,
            history: Mutex::new(VecDeque::new()),
            disk: Mutex::new(0),
            views: Mutex::default(),
        });
        tokio::spawn(sampler(l.clone(), tx));
        l
    }

    pub fn watch(&self) -> (Vec<Value>, watch::Receiver<Arc<str>>) {
        (self.history.lock().unwrap().iter().cloned().collect(), self.latest.clone())
    }

    /// Who the admin calls run as: the logged-in user, or (no login) the first super user.
    // Limit: no-login mode with --authorizer and no --super-users runs admin calls as ANONYMOUS
    // (denied by ACLs); list a super user, or log in, to edit from the console then.
    pub fn az(&self, who: Option<&Authz>) -> Authz {
        who.cloned().unwrap_or_else(|| Authz {
            sec: self.sec.clone(),
            principal: self.sec.cfg.super_users.first().cloned().unwrap_or_else(|| "User:ANONYMOUS".into()).into(),
            host: "127.0.0.1".into(),
        })
    }

    /// On a cluster, data lives on whichever node leads a partition or coordinates a group: topics,
    /// messages, groups and changes go through the Kafka protocol to the right node (over the
    /// internal port, as `az`'s principal, so the brokers apply its ACLs). None on a single node.
    pub fn cluster_view(&self, az: &Authz) -> Option<Arc<super::remote::Remote>> {
        let c = self.b.cluster.clone()?;
        let p = az.principal.to_string();
        let mut views = self.views.lock().unwrap();
        let r = views.entry(p.clone()).or_insert_with(|| {
            let cfg = super::settings::ClusterCfg {
                id: "local".into(),
                name: "This cluster".into(),
                bootstrap: format!("{}:{}", self.b.host, self.b.port),
                writes: self.allow_writes,
                ..Default::default()
            };
            super::remote::Remote::forwarded(cfg, c, p)
        });
        Some(r.clone())
    }

    /// Cluster mode: (brokers, under-replicated partitions, offline partitions) from metadata.
    fn replication_counts(&self) -> (usize, usize, usize) {
        let Some(c) = &self.b.cluster else { return (1, 0, 0) };
        let m = c.meta();
        let parts = || m.topics.values().flat_map(|t| &t.parts);
        let under = parts().filter(|p| p.isr.len() < p.replicas.len()).count();
        let offline = parts().filter(|p| p.leader == crate::cluster::NO_LEADER).count();
        (m.live().len(), under, offline)
    }

    pub fn overview(&self) -> Value {
        let topics = self.b.store.topics();
        let (brokers, under, offline) = self.replication_counts();
        json!({
            "kind": "vayumq", "kind_label": "VayuMQ", "internals": true, "cluster_id": "vayumq", "name": "This broker",
            "version": env!("CARGO_PKG_VERSION"),
            "uptime_s": self.started.elapsed().as_secs(),
            "started_ms": self.started_ms,
            "data_dir": self.b.store.dir().display().to_string(),
            "data_bytes": *self.disk.lock().unwrap(),
            "topics": topics.len(),
            "partitions": topics.iter().map(|t| t.partitions as i64).sum::<i64>(),
            "brokers": brokers, "controller": self.b.controller_id(), "under_replicated": under, "offline": offline,
            // data.rs: every produce fdatasyncs before it is acknowledged, whatever acks says.
            "fsync_before_ack": true,
            "writes": self.allow_writes,
            "bootstrap": format!("{}:{}", self.b.host, self.b.port),
            "mcp": self.mcp,
            "schedule_topic": schedule::TOPIC,
            "node_id": self.b.node_id,
        })
    }

    fn topic_summary(&self, t: &data::TopicInfo) -> Value {
        let parts = self.b.store.partition_stats(&t.name).unwrap_or_default();
        let cfg = self.b.store.topic_configs(&t.name).unwrap_or_default();
        let get = |k: &str| cfg.iter().find(|c| c.0 == k).map(|c| c.1.clone());
        json!({
            "name": t.name,
            "partitions": t.partitions,
            "messages": parts.iter().map(|p| p.end - p.start).sum::<i64>(),
            "bytes": parts.iter().map(|p| p.bytes).sum::<u64>(),
            "retention_ms": get("retention.ms"),
            "retention_bytes": get("retention.bytes"),
            "cleanup_policy": get("cleanup.policy"),
            "internal": t.name.starts_with("__") || t.name == schedule::TOPIC,
            "replication": self.replicas(&t.name).first().map_or(1, |p| p.1.len()),
            "under_replicated": self.replicas(&t.name).iter().filter(|p| p.2.len() < p.1.len()).count(),
        })
    }

    /// Per partition (leader, replicas, isr, offline replicas): from cluster metadata, or this node.
    fn replicas(&self, topic: &str) -> Vec<(i32, Vec<i32>, Vec<i32>, Vec<i32>)> {
        let Some(c) = &self.b.cluster else {
            let n = self.b.node_id;
            let parts = self.b.store.topic(topic).map_or(0, |t| t.partitions);
            return (0..parts).map(|_| (n, vec![n], vec![n], vec![])).collect();
        };
        let m = c.meta();
        let Some(t) = m.topics.get(topic) else { return vec![] };
        t.parts
            .iter()
            .map(|p| {
                let off = p.replicas.iter().copied().filter(|r| m.brokers.get(r).is_none_or(|b| b.fenced)).collect();
                (p.leader, p.replicas.clone(), p.isr.clone(), off)
            })
            .collect()
    }

    pub fn topics(&self, may: &dyn Fn(i8, i8, &str) -> bool) -> Value {
        let mut all = self.b.store.topics();
        all.retain(|t| may(acl::DESCRIBE, acl::TOPIC, &t.name));
        let list: Vec<Value> = all.iter().take(MAX_LISTED).map(|t| self.topic_summary(t)).collect();
        json!({ "topics": list, "total": all.len() })
    }

    pub async fn topic(&self, name: &str) -> Option<Value> {
        let t = self.b.store.topic(name)?;
        let parts = self.b.store.partition_stats(name)?;
        let mut v = self.topic_summary(&t);
        v["id"] = json!(t.id.to_string());
        let layout = self.b.store.partition_layout(name).unwrap_or_default();
        let reps = self.replicas(name);
        v["partition_list"] = parts
            .iter()
            .enumerate()
            .take(MAX_LISTED)
            .map(|(i, p)| {
                let (bases, cleaned) = layout.get(i).cloned().unwrap_or_default();
                let (leader, replicas, isr, offline) = reps.get(i).cloned().unwrap_or_default();
                json!({"partition": i, "start": p.start, "end": p.end, "bytes": p.bytes, "segments": p.segments, "rates": p.rates,
                       "segment_bases": bases, "cleaned_to": cleaned, "leader": leader, "replicas": replicas, "isr": isr, "offline": offline})
            })
            .collect();
        v["configs"] = json!(self.describe_configs(2, name).await.ok()?);
        Some(v)
    }

    async fn describe_configs(&self, resource_type: i8, name: &str) -> Result<Vec<Value>> {
        let req = DescribeConfigsRequest::default().with_include_documentation(true).with_resources(vec![
            describe_configs_request::DescribeConfigsResource::default()
                .with_resource_type(resource_type)
                .with_resource_name(StrBytes::from_string(name.to_string()))
                .with_configuration_keys(None),
        ]);
        let r = admin::describe_configs(&self.b, req, 4).await;
        let x = r.results.into_iter().next().context("empty DescribeConfigs response")?;
        if x.error_code != 0 {
            anyhow::bail!(
                "{}",
                x.error_message.as_deref().map(str::to_string).unwrap_or_else(|| ops::err_name(x.error_code))
            );
        }
        Ok(x.configs.into_iter().map(ops::config_row).collect())
    }

    fn positions(
        &self,
        topic: &str,
        q: &HashMap<String, String>,
        o: &ScanOpts,
    ) -> Result<Vec<(i32, i64, i64, Option<i64>)>> {
        let t = self.b.store.topic(topic).with_context(|| format!("no topic {topic}"))?;
        let parts: Vec<i32> = match q.get("partition").filter(|s| !s.is_empty()) {
            Some(p) => {
                let p: i64 = p.parse().context("partition must be a number")?;
                if p < 0 || p >= t.partitions as i64 {
                    anyhow::bail!("partition {p} does not exist ({topic} has {})", t.partitions);
                }
                vec![p as i32]
            }
            None => (0..t.partitions).take(MAX_LISTED).collect(),
        };
        let stats = self.b.store.partition_stats(topic).context("topic vanished")?;
        let at = q
            .get("at")
            .filter(|s| !s.is_empty())
            .map(|s| s.parse::<i64>())
            .transpose()
            .context("at must be a number")?;
        let from = q.get("from").map_or("latest", String::as_str);
        parts
            .iter()
            .filter_map(|&p| stats.get(p as usize).map(|s| (p, s)))
            .map(|(p, s)| {
                Ok(match (from, at) {
                    ("earliest", _) => (p, s.start, s.end, None),
                    ("offset", Some(o)) => (p, o.clamp(s.start, s.end), s.end, None),
                    ("time", Some(ts)) => (p, s.start, s.end, Some(ts)),
                    ("latest", _) => (p, o.latest_start(s.start, s.end, parts.len()), s.end, None),
                    _ => anyhow::bail!("from must be latest, earliest, offset (with at) or time (with at)"),
                })
            })
            .collect()
    }

    /// Records of one or all partitions, filtered on the server; capped like the MCP `consume` tool.
    /// Query: partition, from = latest|earliest|offset|time, at, limit, value_bytes, plus filters.
    pub async fn messages(&self, topic: &str, q: &HashMap<String, String>, mask: &Masker) -> Result<Value> {
        let o = ScanOpts::from_query(q)?;
        let mut starts = vec![];
        for (p, pos, end, ts) in self.positions(topic, q, &o)? {
            let pos = match ts {
                Some(ts) => self.offset_for_time(topic, p, ts).await.unwrap_or(end),
                None => pos,
            };
            starts.push((p, pos, end));
        }
        ops::scan(topic, starts, &o, mask, |p, at| {
            Box::pin(schedule::read(&self.b, topic, p, at, ops::MAX_BYTES as i32, 0))
        })
        .await
    }

    pub async fn tail(
        self: Arc<Self>,
        topic: String,
        q: HashMap<String, String>,
        mask: Masker,
        tx: &mut http_body_util::channel::Sender<Bytes, std::convert::Infallible>,
    ) -> Result<()> {
        let stats = self.b.store.partition_stats(&topic).with_context(|| format!("no topic {topic}"))?;
        let want = q.get("partition").and_then(|p| p.parse::<usize>().ok());
        let pos: Vec<(i32, i64)> = stats
            .iter()
            .enumerate()
            .filter(|(i, _)| want.is_none_or(|w| w == *i))
            .map(|(i, s)| (i as i32, s.end))
            .take(MAX_LISTED)
            .collect();
        let f = ops::Filter::from_query(&q)?;
        let (b, t) = (self.b.clone(), topic.clone());
        ops::tail(&topic, pos, &f, &mask, ops::value_bytes(&q), tx, move |p, at| {
            let (b, t) = (b.clone(), t.clone());
            Box::pin(async move { schedule::read(&b, &t, p, at, 1 << 20, 0).await })
        })
        .await
    }

    async fn offset_for_time(&self, topic: &str, p: i32, ts: i64) -> Option<i64> {
        Some(self.offsets(&[(topic.to_string(), p)], ts).await.into_values().next()?).filter(|o| *o >= 0)
    }

    async fn offsets(&self, tps: &[(String, i32)], ts: i64) -> HashMap<(String, i32), i64> {
        use list_offsets_request::{ListOffsetsPartition, ListOffsetsTopic};
        let mut by: std::collections::BTreeMap<&str, Vec<i32>> = Default::default();
        for (t, p) in tps {
            by.entry(t.as_str()).or_default().push(*p);
        }
        let req = ListOffsetsRequest::default().with_replica_id(BrokerId(-1)).with_topics(
            by.into_iter()
                .map(|(t, ps)| {
                    ListOffsetsTopic::default().with_name(client::topic_name(t)).with_partitions(
                        ps.into_iter()
                            .map(|p| ListOffsetsPartition::default().with_partition_index(p).with_timestamp(ts))
                            .collect(),
                    )
                })
                .collect(),
        );
        let r = data::list_offsets(&self.b, req, 8).await;
        r.topics
            .into_iter()
            .flat_map(|t| {
                t.partitions
                    .into_iter()
                    .filter(|p| p.error_code == 0)
                    .map(move |p| ((t.name.0.to_string(), p.partition_index), p.offset))
            })
            .collect()
    }

    /// (topic, partition) -> committed offset of every group with offsets.
    async fn committed(&self, g: &str) -> Vec<(String, i32, i64)> {
        let r = OffsetFetchRequest::default()
            .with_group_id(GroupId(StrBytes::from_string(g.to_string())))
            .with_topics(None);
        let resp = group::offset_fetch(&self.b, r, 7).await;
        let mut v: Vec<_> = resp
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
        v
    }

    fn end_offset(&self, cache: &mut HashMap<String, Vec<i64>>, topic: &str, p: i32) -> Option<i64> {
        let ends = cache.entry(topic.to_string()).or_insert_with(|| {
            self.b.store.partition_stats(topic).map(|s| s.iter().map(|p| p.end).collect()).unwrap_or_default()
        });
        ends.get(p as usize).copied()
    }

    pub async fn groups(&self, may: &(dyn Fn(&str) -> bool + Sync)) -> Value {
        let mut list = group::list_groups(&self.b, ListGroupsRequest::default(), 4).await;
        list.groups.retain(|g| may(&g.group_id));
        let ids: Vec<GroupId> = list.groups.iter().take(MAX_LISTED).map(|g| g.group_id.clone()).collect();
        let desc = group::describe_groups(&self.b, DescribeGroupsRequest::default().with_groups(ids), 5).await;
        let mut ends = HashMap::new();
        let mut out = vec![];
        for d in desc.groups {
            let id = d.group_id.0.to_string();
            let committed = self.committed(&id).await;
            let mut topics: Vec<&str> = committed.iter().map(|c| c.0.as_str()).collect();
            topics.dedup();
            let lag: i64 =
                committed.iter().map(|(t, p, o)| self.end_offset(&mut ends, t, *p).map_or(0, |e| (e - o).max(0))).sum();
            // Sum of committed offsets: its rate of change is how fast the group consumes.
            let consumed: i64 = committed.iter().map(|c| c.2.max(0)).sum();
            out.push(
                json!({"group": id, "state": d.group_state.to_string(), "protocol_type": d.protocol_type.to_string(),
                            "members": d.members.len(), "topics": topics, "lag": lag, "committed": consumed}),
            );
        }
        json!({"groups": out, "total": list.groups.len()})
    }

    async fn describe(&self, g: &str) -> Option<describe_groups_response::DescribedGroup> {
        let gid = GroupId(StrBytes::from_string(g.to_string()));
        group::describe_groups(&self.b, DescribeGroupsRequest::default().with_groups(vec![gid]), 5)
            .await
            .groups
            .into_iter()
            .next()
    }

    pub async fn group(&self, g: &str) -> Option<Value> {
        let d = self.describe(g).await?;
        if d.group_state.as_str() == "Dead" {
            return None;
        }
        // Which member owns each partition, from the consumer-protocol assignment (Stable groups only).
        let mut owner: HashMap<(String, i32), String> = HashMap::new();
        let members: Vec<Value> = d
            .members
            .iter()
            .take(MAX_LISTED)
            .map(|m| {
                let a = ops::assignment(&m.member_assignment);
                for (t, ps) in &a {
                    for p in ps {
                        owner.insert((t.clone(), *p), m.member_id.to_string());
                    }
                }
                json!({"member_id": m.member_id.to_string(), "instance_id": m.group_instance_id.as_ref().map(|s| s.to_string()),
                       "client_id": m.client_id.to_string(), "host": m.client_host.to_string(),
                       "assigned": a.iter().map(|(t, ps)| json!({"topic": t, "partitions": ps})).collect::<Vec<_>>()})
            })
            .collect();
        let mut ends = HashMap::new();
        let mut total = 0;
        let offsets: Vec<Value> = self
            .committed(g)
            .await
            .into_iter()
            .take(MAX_LISTED)
            .map(|(t, p, o)| {
                let end = self.end_offset(&mut ends, &t, p);
                let lag = end.map_or(0, |e| (e - o).max(0));
                total += lag;
                json!({"topic": t, "partition": p, "committed": o, "end": end, "lag": lag, "member": owner.get(&(t.clone(), p))})
            })
            .collect();
        Some(json!({"group": g, "state": d.group_state.to_string(), "protocol_type": d.protocol_type.to_string(),
                    "protocol": d.protocol_data.to_string(), "members": members, "offsets": offsets, "lag": total}))
    }

    /// Plan (and with `execute: true`, apply) an offset reset. See ops::reset_target.
    pub async fn reset(&self, g: &str, v: &Value, execute: bool, az: &Authz) -> Result<Value> {
        let to = ops::ResetTo::parse(v)?;
        let state =
            self.describe(g).await.map(|d| d.group_state.to_string()).filter(|s| s != "Dead").unwrap_or_default();
        let committed = self.committed(g).await;
        let tps = ops::reset_scope(v, &committed, |t| self.b.store.topic(t).map(|t| (0..t.partitions).collect()))?;
        let (starts, ends) = (self.offsets(&tps, -2).await, self.offsets(&tps, -1).await);
        let by_time = match to {
            ops::ResetTo::Time(ts) => self.offsets(&tps, ts).await,
            _ => HashMap::new(),
        };
        let plan = ops::reset_plan(&to, &tps, &committed, &starts, &ends, &by_time)?;
        if execute {
            ops::check_resettable(g, &state)?;
            let mut r = ops::commit_request(g, &plan.1);
            let denied = apis::offset_commit(az, &mut r);
            let mut resp = group::offset_commit(&self.b, r, 8).await;
            resp.topics.extend(denied);
            ops::commit_result(&resp)?;
            tracing::info!("console: reset offsets of group {g} ({} partitions)", plan.1.len());
        }
        Ok(
            json!({"group": g, "state": state, "resettable": ops::check_resettable(g, &state).is_ok(), "executed": execute, "rows": plan.0}),
        )
    }

    pub async fn delete_group(&self, g: &str, az: &Authz) -> Result<Value> {
        let mut r =
            DeleteGroupsRequest::default().with_groups_names(vec![GroupId(StrBytes::from_string(g.to_string()))]);
        let denied = apis::delete_groups(az, &mut r);
        let mut resp = group::delete_groups(&self.b, r, 2).await;
        resp.results.extend(denied);
        ops::delete_group_result(&resp)
    }

    /// Delete a group's committed offsets for one topic (Kafka OffsetDelete).
    pub async fn delete_offsets(&self, g: &str, v: &Value, az: &Authz) -> Result<Value> {
        let topic = v["topic"].as_str().context("send the topic")?;
        let parts: Vec<i32> = self.committed(g).await.into_iter().filter(|x| x.0 == topic).map(|x| x.1).collect();
        if parts.is_empty() {
            anyhow::bail!("group {g} has no committed offsets on {topic}");
        }
        let mut r = ops::offset_delete_request(g, topic, &parts);
        let resp = match apis::offset_delete(az, &mut r) {
            Err(code) => OffsetDeleteResponse::default().with_error_code(code),
            Ok(denied) => {
                let mut resp = group::offset_delete(&self.b, r, 0).await;
                resp.topics.extend(denied);
                resp
            }
        };
        let out = ops::offset_delete_result(&resp, topic)?;
        tracing::info!("console: deleted offsets of group {g} on {topic}");
        Ok(out)
    }

    /// Delete records below an offset (Kafka DeleteRecords); see ops::delete_records_spec.
    pub async fn delete_records(&self, topic: &str, v: &Value, az: &Authz) -> Result<Value> {
        let n = self.b.store.topic(topic).with_context(|| format!("no topic {topic}"))?.partitions;
        let spec = ops::delete_records_spec(v, &(0..n).collect::<Vec<_>>())?;
        let mut r = ops::delete_records_request(topic, &spec);
        let denied = apis::delete_records(az, &mut r);
        let mut resp = admin::delete_records(&self.b, r, 2).await;
        resp.topics.extend(denied);
        let out = ops::delete_records_result(&resp)?;
        tracing::info!("console: deleted records of {topic} ({} partitions)", spec.len());
        Ok(out)
    }

    pub async fn reassign(&self, topic: &str, v: &Value, az: &Authz) -> Result<Value> {
        let out = ops::reassign_result(
            &crate::cluster::apis::alter_reassignments(&self.b, az, ops::reassign_request(topic, v)?).await,
        )?;
        tracing::info!("console: reassigned {topic}-{} to {}", v["partition"], v["replicas"]);
        Ok(out)
    }

    pub fn reassignments(&self, az: &Authz) -> Result<Value> {
        let r = ListPartitionReassignmentsRequest::default().with_topics(None);
        ops::reassignments(&crate::cluster::apis::list_reassignments(&self.b, az, r))
    }

    pub async fn alter_configs(&self, resource_type: i8, name: &str, v: &Value, az: &Authz) -> Result<Value> {
        let mut r = ops::alter_configs_request(resource_type, name, v)?;
        let denied = apis::incremental_alter_configs(az, &mut r);
        let mut resp = admin::incremental_alter_configs(&self.b, r, 1).await;
        resp.responses.extend(denied);
        let out = ops::alter_configs_result(resp)?;
        tracing::info!("console: altered configs of {name}");
        Ok(out)
    }

    pub async fn add_partitions(&self, topic: &str, count: i64, az: &Authz) -> Result<Value> {
        let mut r = ops::create_partitions_request(topic, count)?;
        let denied = apis::create_partitions(az, &mut r);
        let mut resp = admin::create_partitions(&self.b, r, 3).await;
        resp.results.extend(denied);
        ops::create_partitions_result(resp)
    }

    pub async fn create_acl(&self, v: &Value, az: &Authz) -> Result<Value> {
        ops::create_acls_result(apis::create_acls(az, ops::create_acls_request(&ops::acl_spec(v)?)).await)
    }

    pub async fn delete_acl(&self, v: &Value, az: &Authz) -> Result<Value> {
        ops::delete_acls_result(apis::delete_acls(az, ops::delete_acls_request(&ops::acl_spec(v)?)).await)
    }

    pub fn brokers(&self) -> Value {
        if let Some(c) = &self.b.cluster {
            let m = c.meta();
            let ctl = c.controller().unwrap_or(-1);
            let (_, under, offline) = self.replication_counts();
            let parts = || m.topics.values().flat_map(|t| &t.parts);
            let brokers: Vec<Value> = m
                .brokers
                .iter()
                .map(|(id, b)| {
                    // Disk use is only known for this node.
                    let bytes = (*id == self.b.node_id).then(|| *self.disk.lock().unwrap());
                    json!({"id": id, "host": b.host, "port": b.port, "rack": null, "controller": *id == ctl,
                           "leaders": parts().filter(|p| p.leader == *id).count(),
                           "replicas": parts().filter(|p| p.replicas.contains(id)).count(),
                           "bytes": bytes, "disk_total": null, "disk_usable": null, "fenced": b.fenced})
                })
                .collect();
            return json!({"cluster_id": "vayumq", "controller": ctl, "kind": "vayumq", "kind_label": "VayuMQ",
                          "partitions": parts().count(), "under_replicated": under, "offline": offline, "brokers": brokers});
        }
        let parts: i64 = self.b.store.topics().iter().map(|t| t.partitions as i64).sum();
        let n = self.b.node_id;
        json!({"cluster_id": "vayumq", "controller": n, "kind": "vayumq", "kind_label": "VayuMQ", "partitions": parts, "under_replicated": 0, "offline": 0,
               "brokers": [{"id": n, "host": self.b.host, "port": self.b.port, "rack": null, "controller": true, "leaders": parts, "replicas": parts,
                            "bytes": *self.disk.lock().unwrap(), "disk_total": null, "disk_usable": null, "fenced": false}]})
    }

    pub async fn broker_configs(&self, id: i32) -> Result<Value> {
        Ok(json!({"configs": self.describe_configs(4, &id.to_string()).await?}))
    }

    pub fn schedule(&self) -> Value {
        let stats = schedule::STATS.lock().unwrap().clone();
        let parts = self.b.store.partition_stats(schedule::TOPIC).unwrap_or_default();
        let list: Vec<Value> = stats
            .iter()
            .map(|(p, (pending, more, next))| {
                let s = parts.get(*p as usize);
                json!({"partition": p, "pending": pending, "more_beyond_index": more, "next_due": next,
                       "log_bytes": s.map(|s| s.bytes), "end": s.map(|s| s.end)})
            })
            .collect();
        let mut upcoming: Vec<i64> = schedule::UPCOMING.lock().unwrap().values().flatten().copied().collect();
        upcoming.sort_unstable();
        upcoming.truncate(schedule::UPCOMING_MAX);
        json!({"topic": schedule::TOPIC, "partitions": list, "upcoming": upcoming,
               "delivered_total": schedule::DELIVERED.load(std::sync::atomic::Ordering::Relaxed),
               "headers": {"target": schedule::H_TARGET, "at": schedule::H_AT, "after": schedule::H_AFTER}})
    }

    /// Security view: users with their SCRAM mechanisms (DescribeUserScramCredentials) and ACL
    /// bindings (DescribeAcls). Both need DESCRIBE on the cluster in Kafka, as this route does;
    /// secrets (salt, keys) never leave the broker.
    pub fn security(&self, who: Option<&Authz>, login_required: bool) -> Value {
        let sec = &self.sec;
        let users: Vec<Value> = sec
            .users()
            .iter()
            .take(MAX_LISTED)
            .map(|(u, c)| json!({"name": u, "mechanisms": c.iter().map(|(m, c)| json!({"mechanism": m.name(), "iterations": c.iterations})).collect::<Vec<_>>()}))
            .collect();
        let all = if sec.cfg.authorizer { sec.acls() } else { vec![] };
        json!({
            "login_required": login_required,
            "user": who.map(|w| w.principal.to_string()),
            "authorizer": sec.cfg.authorizer,
            "super_users": sec.cfg.super_users,
            "allow_if_no_acl": sec.cfg.allow_if_no_acl,
            "mechanisms": sec.cfg.mechanisms,
            "users": users,
            "acls": all.iter().take(MAX_LISTED).collect::<Vec<_>>(),
            "acl_total": all.len(),
        })
    }

    pub fn prometheus(&self) -> String {
        use std::fmt::Write;
        let mut s = String::new();
        let mut family = |name: &str, kind: &str, help: &str, rows: Vec<(String, String)>| {
            let _ = writeln!(s, "# HELP {name} {help}\n# TYPE {name} {kind}");
            for (labels, v) in rows {
                let _ = writeln!(s, "{name}{labels} {v}");
            }
        };
        let t = metrics::TOTAL.get();
        let ld = std::sync::atomic::Ordering::Relaxed;
        family(
            "vayu_up",
            "gauge",
            "1 while the broker runs.",
            vec![(format!("{{version=\"{}\"}}", env!("CARGO_PKG_VERSION")), "1".into())],
        );
        family(
            "vayu_uptime_seconds",
            "gauge",
            "Seconds since the broker started.",
            vec![(String::new(), self.started.elapsed().as_secs().to_string())],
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
            family(name, "counter", help, vec![(String::new(), t[i].to_string())]);
        }
        let mut traffic = self.b.store.traffic();
        traffic.sort();
        for (i, (name, help)) in [
            ("vayu_topic_messages_in_total", "Records appended, per topic (resets when a topic is recreated)."),
            ("vayu_topic_bytes_in_total", "Bytes appended, per topic."),
            ("vayu_topic_messages_out_total", "Records fetched by clients, per topic."),
            ("vayu_topic_bytes_out_total", "Bytes fetched by clients, per topic."),
        ]
        .into_iter()
        .enumerate()
        {
            family(
                name,
                "counter",
                help,
                traffic.iter().map(|(t, r)| (format!("{{topic=\"{t}\"}}"), r[i].to_string())).collect(),
            );
        }
        let topics = self.b.store.topics();
        let sizes = topics.iter().map(|t| {
            let st = self.b.store.partition_stats(&t.name).unwrap_or_default();
            (t.name.clone(), st.iter().map(|p| p.bytes).sum::<u64>(), st.iter().map(|p| p.end - p.start).sum::<i64>())
        });
        let sizes: Vec<_> = sizes.collect();
        family(
            "vayu_topic_partitions",
            "gauge",
            "Partitions per topic.",
            topics.iter().map(|t| (format!("{{topic=\"{}\"}}", t.name), t.partitions.to_string())).collect(),
        );
        family(
            "vayu_topic_log_bytes",
            "gauge",
            "Log segment bytes per topic.",
            sizes.iter().map(|(t, b, _)| (format!("{{topic=\"{t}\"}}"), b.to_string())).collect(),
        );
        family(
            "vayu_topic_messages",
            "gauge",
            "Retained records per topic (high watermark - log start).",
            sizes.iter().map(|(t, _, m)| (format!("{{topic=\"{t}\"}}"), m.to_string())).collect(),
        );
        family(
            "vayu_connections",
            "gauge",
            "Open Kafka client connections.",
            vec![(String::new(), metrics::CONNECTIONS.load(ld).to_string())],
        );
        family(
            "vayu_connections_total",
            "counter",
            "Kafka client connections accepted.",
            vec![(String::new(), metrics::CONNECTIONS_TOTAL.load(ld).to_string())],
        );
        let (c, sum) = metrics::PRODUCE_LATENCY.snapshot();
        let mut rows = vec![];
        let mut cum = 0;
        for (i, k) in c.iter().enumerate() {
            cum += k;
            // Report every power of two (each 4th fine bucket ends on one).
            if i % 4 == 3 && i < metrics::BUCKETS - 1 {
                rows.push((format!("_bucket{{le=\"{}\"}}", metrics::upper(i) as f64 / 1e6), cum.to_string()));
            }
        }
        rows.push(("_bucket{le=\"+Inf\"}".into(), cum.to_string()));
        rows.push(("_sum".into(), (sum as f64 / 1e6).to_string()));
        rows.push(("_count".into(), cum.to_string()));
        family(
            "vayu_produce_latency_seconds",
            "histogram",
            "Produce request time from decode to durable (fsynced) response.",
            rows,
        );
        let pending: usize = schedule::STATS.lock().unwrap().values().map(|s| s.0).sum();
        family(
            "vayu_schedule_pending",
            "gauge",
            "Scheduled records waiting in the in-memory index.",
            vec![(String::new(), pending.to_string())],
        );
        family(
            "vayu_schedule_delivered_total",
            "counter",
            "Scheduled records delivered to their target topic.",
            vec![(String::new(), schedule::DELIVERED.load(ld).to_string())],
        );
        family(
            "vayu_data_dir_bytes",
            "gauge",
            "Bytes under the data directory (refreshed every 10 s).",
            vec![(String::new(), self.disk.lock().unwrap().to_string())],
        );
        s
    }

    pub async fn create(&self, v: Value) -> Result<Value> {
        let name = v["name"].as_str().context("name is required")?.to_string();
        let parts = v["partitions"].as_i64().unwrap_or(self.b.default_partitions as i64);
        let parts = i32::try_from(parts).ok().filter(|p| *p >= 1).context("partitions must be at least 1")?;
        let configs: Vec<(String, String)> = v["configs"]
            .as_object()
            .into_iter()
            .flatten()
            .map(|(k, x)| (k.clone(), x.as_str().map_or_else(|| x.to_string(), String::from)))
            .collect();
        for (k, x) in &configs {
            ops::validate_config(k, x).map_err(|e| anyhow::anyhow!(e))?;
        }
        let b = self.b.clone();
        let n = name.clone();
        match &self.b.cluster {
            Some(c) => c
                .create_topic(&name, parts, -1, Default::default())
                .await
                .map_err(|(code, msg)| anyhow::anyhow!("create {name}: error {code}: {msg}"))?,
            None => tokio::task::spawn_blocking(move || b.store.create_topic(&n, parts)).await?.map(drop)?,
        }
        if !configs.is_empty() {
            let set: serde_json::Map<String, Value> = configs.into_iter().map(|(k, x)| (k, json!(x))).collect();
            let req = ops::alter_configs_request(2, &name, &json!({"set": set}))?;
            ops::alter_configs_result(admin::incremental_alter_configs(&self.b, req, 1).await)?;
        }
        tracing::info!("console: created topic {name} ({parts} partitions)");
        Ok(json!({"created": name, "partitions": parts}))
    }

    pub async fn delete(&self, name: String) -> Result<Value> {
        if name == schedule::TOPIC || name == schedule::STATE_TOPIC {
            anyhow::bail!("{name} holds scheduled messages; the console won't delete it");
        }
        admin::delete_topic(&self.b, &name).await?; // also drops the topic's committed offsets
        tracing::info!("console: deleted topic {name}");
        Ok(json!({"deleted": name}))
    }

    /// One record; with `deliver_at` (epoch ms or ISO-8601) or `deliver_after_ms` it goes to
    /// `vayu.schedule` with the target header instead (scheduled delivery).
    pub async fn produce(&self, topic: &str, v: Value) -> Result<Value> {
        let t = self.b.store.topic(topic).with_context(|| format!("no topic {topic}"))?;
        let (key, value, mut headers) = ops::produce_parts(&v)?;
        let when = match (&v["deliver_at"], &v["deliver_after_ms"]) {
            (Value::Null, Value::Null) => None,
            (at, Value::Null) => Some((schedule::H_AT, at.as_str().map_or_else(|| at.to_string(), String::from))),
            (Value::Null, after) => {
                Some((schedule::H_AFTER, after.as_str().map_or_else(|| after.to_string(), String::from)))
            }
            _ => anyhow::bail!("give only one of deliver_at and deliver_after_ms"),
        };
        let (dest, n) = match &when {
            Some((h, val)) => {
                headers.insert(StrBytes::from_static_str(schedule::H_TARGET), Some(Bytes::from(topic.to_string())));
                headers.insert(StrBytes::from_static_str(h), Some(Bytes::from(val.clone())));
                let st = self.b.store.topic(schedule::TOPIC).context("scheduler not running")?;
                (schedule::TOPIC, st.partitions)
            }
            None => (topic, t.partitions),
        };
        let mut pv = v.clone();
        if when.is_some() {
            pv["partition"] = Value::Null;
        }
        let p = ops::pick_partition(&pv, key.as_ref(), n)?;
        let batch = client::encode_records([(key, value, headers)], client::now_ms())?;
        let mut req = client::produce_request(dest, vec![(p, batch)], -1);
        if let Some((_, r)) = schedule::reject_invalid(&self.b, &mut req).into_iter().next() {
            anyhow::bail!(
                "{}",
                r.error_message.map(|m| m.to_string()).unwrap_or_else(|| format!("error {}", r.error_code))
            );
        }
        let resp = data::produce(&self.b, req, 9).await;
        let r = &resp.responses[0].partition_responses[0];
        client::check(r.error_code, &format!("produce to {dest}-{p}"))?;
        Ok(json!({"topic": dest, "partition": p, "offset": r.base_offset, "scheduled": when.is_some()}))
    }
}

// ---------------------------------------------------------------------------
// Live traffic sampler

async fn sampler(c: Arc<Local>, tx: watch::Sender<Arc<str>>) {
    let mut tick = tokio::time::interval(Duration::from_secs(1));
    tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
    let mut prev = (Instant::now(), metrics::TOTAL.get(), metrics::PRODUCE_LATENCY.snapshot().0, HashMap::new(), 0u64);
    let mut n = 0u64;
    loop {
        tick.tick().await;
        if n.is_multiple_of(10) {
            let dir = c.b.store.dir().to_path_buf();
            if let Ok(size) = tokio::task::spawn_blocking(move || dir_size(&dir)).await {
                *c.disk.lock().unwrap() = size;
            }
        }
        n += 1;
        let now = Instant::now();
        let secs = now.duration_since(prev.0).as_secs_f64().max(1e-3);
        let rate = |a: u64, b: u64| a.saturating_sub(b) as f64 / secs;
        let total = metrics::TOTAL.get();
        let (lat, _) = metrics::PRODUCE_LATENCY.snapshot();
        let window: [u64; metrics::BUCKETS] = std::array::from_fn(|i| lat[i].saturating_sub(prev.2[i]));
        let ms = |q| metrics::quantile(&window, q).map(|us| (us / 10.0).round() / 100.0);
        let traffic: HashMap<String, [u64; 4]> = c.b.store.traffic().into_iter().collect();
        let mut topics: Vec<(&String, [f64; 4])> = traffic
            .iter()
            .map(|(t, r)| {
                let p = prev.3.get(t).copied().unwrap_or(*r);
                (t, std::array::from_fn(|i| rate(r[i], p[i]).round()))
            })
            .filter(|(_, r)| r.iter().any(|x| *x > 0.0))
            .collect();
        topics.sort_by(|a, b| (b.1[1] + b.1[3]).total_cmp(&(a.1[1] + a.1[3])));
        topics.truncate(SAMPLE_TOPICS);
        let delivered = schedule::DELIVERED.load(std::sync::atomic::Ordering::Relaxed);
        let pending: usize = schedule::STATS.lock().unwrap().values().map(|s| s.0).sum();
        let sample = json!({
            "t": client::now_ms(),
            "in": [rate(total[0], prev.1[0]).round(), rate(total[1], prev.1[1]).round()],
            "out": [rate(total[2], prev.1[2]).round(), rate(total[3], prev.1[3]).round()],
            "p50": ms(0.5), "p99": ms(0.99),
            "conns": metrics::CONNECTIONS.load(std::sync::atomic::Ordering::Relaxed),
            "topics": topics.iter().map(|(t, r)| ((*t).clone(), json!(r))).collect::<serde_json::Map<_, _>>(),
            "sched": {"pending": pending, "delivered": rate(delivered, prev.4).round()},
        });
        {
            let mut h = c.history.lock().unwrap();
            if h.len() >= HISTORY {
                h.pop_front();
            }
            h.push_back(sample.clone());
            let len = h.len();
            if len > HISTORY_TOPICS {
                h[len - HISTORY_TOPICS - 1].as_object_mut().unwrap().remove("topics");
            }
        }
        let _ = tx.send(Arc::from(sample.to_string()));
        prev = (now, total, lat, traffic, delivered);
    }
}

fn dir_size(dir: &std::path::Path) -> u64 {
    let Ok(rd) = std::fs::read_dir(dir) else { return 0 };
    rd.flatten()
        .map(|e| match e.metadata() {
            Ok(m) if m.is_dir() => dir_size(&e.path()),
            Ok(m) => m.len(),
            Err(_) => 0,
        })
        .sum()
}
