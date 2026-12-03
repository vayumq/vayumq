// SPDX-License-Identifier: AGPL-3.0-only
// Copyright (c) 2026 VayuMQ authors

//! Multi-node mode: `vayu start --node-id N --peers 1@h1:9193,2@h2:9193,3@h3:9193`. Every node
//! runs the same binary and the same roles; there is no separate controller service.
//!
//! - Metadata quorum: every node is a Raft voter (openraft, `cluster/raft.rs`) replicating
//!   `cluster/meta.rs` (brokers, topics, partition replicas, leaders, leader epochs, ISRs). The
//!   Raft leader is the controller (Kafka KRaft's active controller).
//! - Liveness: each broker heartbeats the controller every `HEARTBEAT_EVERY`; one silent for
//!   `SESSION_TIMEOUT` is fenced, which moves its partition leaderships to other ISR members
//!   (Kafka's BrokerHeartbeatManager + ReplicationControlManager.handleBrokerFenced).
//! - Data: each node reconciles its local partitions with the metadata (`reconcile`, Kafka's
//!   ReplicaManager.applyDelta): leader, follower or nothing; a follower runs a fetcher task
//!   (`follow`, Kafka's ReplicaFetcherThread) that pulls from the leader over the internal port.
//!   The log-level rules (high watermark, ISR, truncation) live in `data/replica.rs`.
//!
//! See docs/replication.md for the design, the guarantees and what is not done yet.

pub mod meta;
mod raft;
pub mod rpc;

use std::collections::{BTreeMap, HashMap, HashSet};
use std::io;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use anyhow::{Context, Result};
use openraft::BasicNode;
use openraft::async_runtime::WatchReceiver;
use tokio::sync::watch;
use uuid::Uuid;

use crate::data::{ReplicaFetch, ReplicaFetched, ReplicaState, Role};
use crate::server::Broker;
pub use meta::{Cmd, Meta, NO_LEADER, Reply};

/// Brokers heartbeat the controller this often (Kafka broker.heartbeat.interval.ms = 2 s).
const HEARTBEAT_EVERY: Duration = Duration::from_millis(500);
/// A broker silent this long is fenced (Kafka broker.session.timeout.ms = 9 s).
// Limit: fixed; shorter means faster failover but more false fencing on a loaded machine
pub const SESSION_TIMEOUT: Duration = Duration::from_secs(5);
/// Long-poll of a follower fetch, and its size cap (Kafka replica.fetch.wait.max.ms = 500 ms).
const FETCH_WAIT: Duration = Duration::from_millis(500);
const FETCH_MAX_BYTES: usize = 8 << 20;
/// How long a metadata change may wait for a controller.
const PROPOSE_TIMEOUT: Duration = Duration::from_secs(15);
const REQUEST_TIMED_OUT: i16 = 7;

/// The internal topic whose partition-0 leader coordinates consumer groups.
pub const OFFSETS_TOPIC: &str = "__consumer_offsets";

pub struct Cluster {
    pub me: i32,
    /// Internal (Raft + replication) address of every node.
    pub peers: BTreeMap<i32, String>,
    /// Replication factor for topics created without one.
    pub default_rf: i32,
    raft: raft::Raft,
    meta: Arc<Mutex<Meta>>,
    changed: watch::Receiver<u64>,
    /// Controller only: when each broker last heartbeated.
    seen: Mutex<HashMap<i32, Instant>>,
    /// Brokers with a BrokerUp/Fence proposal in flight (so heartbeats don't pile them up).
    inflight: Mutex<HashSet<i32>>,
    /// This node has applied the metadata log up to what the cluster has committed, at least once
    /// since it started. Until then it neither heartbeats nor serves partitions: after a restart
    /// its metadata is stale and could still name it leader (Kafka: a broker catches up with the
    /// metadata log before it is unfenced).
    ready: std::sync::atomic::AtomicBool,
}

/// `--peers 1@host:port,2@host:port`.
pub fn parse_peers(s: &str) -> Result<BTreeMap<i32, String>> {
    let mut out = BTreeMap::new();
    for p in s.split(',').map(str::trim).filter(|p| !p.is_empty()) {
        let (id, addr) = p.split_once('@').with_context(|| format!("peer {p:?} must look like 1@host:9193"))?;
        let id: i32 = id.trim().parse().with_context(|| format!("peer {p:?}: node id must be a number"))?;
        anyhow::ensure!(id >= 0, "peer {p:?}: node id must be >= 0");
        anyhow::ensure!(
            addr.rsplit_once(':').is_some_and(|(_, port)| port.parse::<u16>().is_ok()),
            "peer {p:?}: address needs host:port"
        );
        anyhow::ensure!(out.insert(id, addr.trim().to_string()).is_none(), "node id {id} appears twice in --peers");
    }
    Ok(out)
}

impl Cluster {
    /// Opens the Raft log under `<data_dir>/raft`, binds the internal port and joins the quorum
    /// (the first start of each node proposes the same initial membership; Raft picks a leader).
    pub async fn open(
        me: i32,
        peers: BTreeMap<i32, String>,
        data_dir: &std::path::Path,
        default_rf: i32,
    ) -> Result<(Arc<Cluster>, tokio::net::TcpListener)> {
        let addr = peers.get(&me).with_context(|| format!("--node-id {me} is not in --peers"))?.clone();
        let listener = tokio::net::TcpListener::bind(&addr)
            .await
            .with_context(|| format!("cannot listen on {addr} for cluster traffic (node {me} in --peers)"))?;
        let dir = data_dir.join("raft");
        let log = raft::LogStore::open(&dir)?;
        let (sm, changed) = raft::StateMachine::open(&dir)?;
        let meta = sm.meta.clone();
        let config = openraft::Config {
            cluster_name: "vayumq".into(),
            heartbeat_interval: 250,
            election_timeout_min: 1000,
            election_timeout_max: 2000,
            ..Default::default()
        };
        let raft = raft::Raft::new(me as u64, Arc::new(config.validate()?), raft::Net, log, sm).await?;
        let members: BTreeMap<u64, BasicNode> =
            peers.iter().map(|(id, a)| (*id as u64, BasicNode { addr: a.clone() })).collect();
        match raft.initialize(members).await {
            Ok(()) => tracing::info!("cluster: initialized Raft membership {:?}", peers.keys().collect::<Vec<_>>()),
            Err(e) => tracing::debug!("cluster: already initialized ({e})"),
        }
        let c = Arc::new(Cluster {
            me,
            peers,
            default_rf,
            raft,
            meta,
            changed,
            seen: Mutex::new(HashMap::new()),
            inflight: Mutex::new(HashSet::new()),
            ready: std::sync::atomic::AtomicBool::new(false),
        });
        Ok((c, listener))
    }

    /// See `ready`; latches once true.
    pub fn caught_up(&self) -> bool {
        use std::sync::atomic::Ordering::SeqCst;
        if self.ready.load(SeqCst) {
            return true;
        }
        let m = self.raft.metrics().borrow_watched().clone();
        let ok = m.current_leader.is_some()
            && m.cluster_committed
                .as_ref()
                .is_some_and(|c| m.last_applied.as_ref().is_some_and(|a| a.index >= c.index));
        if ok {
            tracing::info!("cluster: metadata caught up (applied {:?}); serving", m.last_applied.map(|l| l.index));
            self.ready.store(true, SeqCst);
        }
        ok
    }

    /// A copy of the current metadata as this node has applied it.
    pub fn meta(&self) -> Meta {
        self.meta.lock().unwrap().clone()
    }

    /// The controller (Raft leader), if one is known.
    pub fn controller(&self) -> Option<i32> {
        self.raft.metrics().borrow_watched().current_leader.map(|l| l as i32)
    }

    /// The node coordinating consumer groups: the leader of `__consumer_offsets` partition 0.
    pub fn coordinator(&self) -> Option<(i32, String, i32)> {
        let m = self.meta.lock().unwrap();
        let leader = m.topics.get(OFFSETS_TOPIC)?.parts.first()?.leader;
        let b = m.brokers.get(&leader).filter(|b| !b.fenced)?;
        Some((leader, b.host.clone(), b.port))
    }

    /// Commits a metadata change through the controller, forwarding to it when it is another
    /// node. Callers that read their own write use `wait_for`.
    pub async fn propose(&self, cmd: Cmd) -> Reply {
        let deadline = Instant::now() + PROPOSE_TIMEOUT;
        let mut conns: HashMap<i32, rpc::Conn> = HashMap::new();
        let body = serde_json::to_vec(&cmd).expect("invariant: Cmd serializes");

        loop {
            if Instant::now() > deadline {
                break Err((REQUEST_TIMED_OUT, "no controller reachable".to_string()));
            }
            let reply: Option<Reply> = match self.controller() {
                Some(l) if l == self.me => self.raft.client_write(cmd.clone()).await.ok().map(|r| r.data),
                Some(l) => {
                    let conn = conns.entry(l).or_insert_with(|| rpc::Conn::new(self.peers[&l].clone()));
                    match conn.call(rpc::PROPOSE, &body, Duration::from_secs(5)).await {
                        Ok(out) => serde_json::from_slice::<Result<Reply, String>>(&out).ok().and_then(Result::ok),
                        Err(_) => None,
                    }
                }
                None => None,
            };
            match reply {
                Some(r) => break r,
                None => tokio::time::sleep(Duration::from_millis(100)).await,
            }
        }
    }

    /// Creates a topic through the controller. `rf` -1 = the cluster default; RF >= 2 topics get
    /// min.insync.replicas=2 unless set, so acks=all survives one lost replica, never two.
    pub async fn create_topic(
        &self,
        name: &str,
        partitions: i32,
        rf: i32,
        mut configs: BTreeMap<String, String>,
    ) -> Reply {
        let rf = if rf < 0 { self.default_rf.min(self.meta.lock().unwrap().live().len().max(1) as i32) } else { rf };
        if rf >= 2 {
            configs.entry("min.insync.replicas".into()).or_insert_with(|| "2".into());
        }
        let r = self
            .propose(Cmd::CreateTopic {
                name: name.into(),
                id: Uuid::new_v4(),
                partitions,
                replication_factor: rf,
                configs,
            })
            .await;
        if r.is_ok() {
            self.wait_for(|m| m.topics.contains_key(name)).await;
        }
        r
    }

    /// Waits up to 5 s until this node's metadata satisfies `f`.
    pub async fn wait_for(&self, f: impl Fn(&Meta) -> bool) {
        let mut rx = self.changed.clone();
        let _ = tokio::time::timeout(Duration::from_secs(5), async {
            loop {
                if f(&self.meta.lock().unwrap()) {
                    return;
                }
                if rx.changed().await.is_err() {
                    return;
                }
            }
        })
        .await;
    }

    /// Controller side of a heartbeat: note the time; (re)register the broker if needed.
    fn on_heartbeat(self: &Arc<Self>, node: i32, host: String, port: i32) -> bool {
        if self.controller() != Some(self.me) {
            return false;
        }
        self.seen.lock().unwrap().insert(node, Instant::now());
        let needs_up = match self.meta.lock().unwrap().brokers.get(&node) {
            None => true,
            Some(b) => b.fenced || b.host != host || b.port != port,
        };
        if needs_up {
            self.spawn_broker_cmd(node, Cmd::BrokerUp { node, host, port });
        }
        true
    }

    fn spawn_broker_cmd(self: &Arc<Self>, node: i32, cmd: Cmd) {
        if !self.inflight.lock().unwrap().insert(node) {
            return;
        }
        let c = self.clone();
        tokio::spawn(async move {
            tracing::info!("controller: {cmd}");
            if let Err((code, msg)) = c.propose(cmd).await {
                tracing::warn!("controller: broker {node} change failed: {code} {msg}");
            }
            c.inflight.lock().unwrap().remove(&node);
        });
    }

    /// Controller duty, every tick: fence brokers whose session expired.
    fn check_sessions(self: &Arc<Self>, was_controller: &mut bool) {
        let now = Instant::now();
        if self.controller() != Some(self.me) {
            *was_controller = false;
            return;
        }
        let brokers: Vec<i32> =
            self.meta.lock().unwrap().brokers.iter().filter(|(_, b)| !b.fenced).map(|(id, _)| *id).collect();
        let mut seen = self.seen.lock().unwrap();
        if !*was_controller {
            // A new controller gives every broker a full session before judging it.
            *was_controller = true;
            for id in &brokers {
                seen.insert(*id, now);
            }
        }
        let expired: Vec<i32> =
            brokers.into_iter().filter(|id| seen.get(id).is_none_or(|t| now - *t > SESSION_TIMEOUT)).collect();
        drop(seen);
        for node in expired {
            tracing::warn!("controller: broker {node} missed heartbeats for {SESSION_TIMEOUT:?}; fencing it");
            self.spawn_broker_cmd(node, Cmd::Fence { node });
        }
    }
}

/// Starts the internal listener and the background tasks: heartbeats, the controller's session
/// checks, metadata reconciliation (with one fetcher per followed partition) and ISR updates.
pub fn run(b: Arc<Broker>, listener: tokio::net::TcpListener, sec: Arc<crate::auth::Security>) {
    let c = b.cluster.clone().expect("invariant: run is only called in cluster mode");

    // Users and ACLs: merge this node's pre-cluster files once, then follow the metadata.
    sec.attach(c.clone());
    let c2 = c.clone();
    tokio::spawn(async move {
        let mut rx = c2.changed.clone();
        loop {
            if c2.caught_up() {
                if !c2.meta().imported.contains(&c2.me) {
                    let cmd = Cmd::ImportSecurity { node: c2.me, users: sec.users(), acls: sec.acls() };
                    match c2.propose(cmd).await {
                        Ok(()) => c2.wait_for(|m| m.imported.contains(&c2.me)).await,
                        Err((code, msg)) => {
                            tracing::warn!("cluster: importing local users/ACLs: {msg} ({code}); retrying")
                        }
                    }
                }
                if let Err(e) = sec.sync(c2.me, &c2.meta()) {
                    tracing::error!("cluster: saving users/ACLs locally: {e:#}");
                }
            }
            // Woken by every metadata change; the timeout covers catching up (not signalled).
            if let Ok(Err(_)) = tokio::time::timeout(Duration::from_secs(1), rx.changed()).await {
                tokio::time::sleep(Duration::from_secs(1)).await;
            }
        }
    });
    let (b2, c2) = (b.clone(), c.clone());
    tokio::spawn(async move {
        let res = rpc::serve(listener, move |kind, body| {
            let (b, c) = (b2.clone(), c2.clone());
            async move { handle(&b, &c, kind, body).await }
        })
        .await;
        if let Err(e) = res {
            tracing::error!("cluster listener stopped: {e}");
        }
    });

    // Heartbeats to the controller.
    let (host, port, c2) = (b.host.clone(), b.port, c.clone());
    tokio::spawn(async move {
        let mut conns: HashMap<i32, rpc::Conn> = HashMap::new();
        let body = serde_json::to_vec(&(c2.me, &host, port)).expect("invariant: serializes");
        loop {
            match c2.controller().filter(|_| c2.caught_up()) {
                Some(l) if l == c2.me => {
                    c2.on_heartbeat(c2.me, host.clone(), port);
                }
                Some(l) => {
                    let conn = conns.entry(l).or_insert_with(|| rpc::Conn::new(c2.peers[&l].clone()));
                    let _ = conn.call(rpc::HEARTBEAT, &body, HEARTBEAT_EVERY * 2).await;
                }
                None => {}
            }
            tokio::time::sleep(HEARTBEAT_EVERY).await;
        }
    });

    // Controller: session expiry.
    let c2 = c.clone();
    tokio::spawn(async move {
        let mut was_controller = false;
        loop {
            c2.check_sessions(&mut was_controller);
            tokio::time::sleep(Duration::from_millis(250)).await;
        }
    });

    // Metadata -> local partitions, and fetchers for followed partitions.
    let (b2, c2) = (b.clone(), c.clone());
    tokio::spawn(async move {
        let mut rx = c2.changed.clone();
        let mut fetchers: HashMap<(String, i32), tokio::task::JoinHandle<()>> = HashMap::new();
        loop {
            if let Err(e) = reconcile(&b2, &c2, &mut fetchers) {
                tracing::error!("cluster: applying metadata: {e:#}");
            }
            let _ = tokio::time::timeout(Duration::from_secs(1), rx.changed()).await;
        }
    });

    // Consumer groups: records go to __consumer_offsets-0; its leader loads them and coordinates.
    let weak = Arc::downgrade(&b);
    b.groups.set_sink(Arc::new(move |frames: Vec<u8>| {
        let weak = weak.clone();
        Box::pin(async move {
            let b = weak.upgrade().ok_or_else(|| io::Error::other("shutting down"))?;
            let batch =
                crate::client::encode_batch([(None, Some(bytes::Bytes::from(frames)))], crate::client::now_ms())
                    .map_err(io::Error::other)?;
            match b.store.append_replicated(OFFSETS_TOPIC, 0, &batch, Duration::from_secs(10)).await {
                0 => Ok(()),
                code => Err(io::Error::other(format!("{OFFSETS_TOPIC} write failed with error {code}"))),
            }
        })
    }));
    let b2 = b.clone();
    tokio::spawn(async move {
        loop {
            match b2.store.replica_role(OFFSETS_TOPIC, 0) {
                Some((Role::Leader, e)) if b2.groups.loaded_epoch() != Some(e) => match load_groups(&b2) {
                    Ok(frames) => b2.groups.load(&frames, e),
                    Err(code) => tracing::warn!("loading consumer groups: error {code}"),
                },
                Some((Role::Leader, _)) => {}
                _ => b2.groups.unload(),
            }
            tokio::time::sleep(Duration::from_millis(250)).await;
        }
    });

    // Leaders: propose ISR changes; everyone: save high watermarks.
    let (b2, c2) = (b.clone(), c.clone());
    tokio::spawn(async move {
        let mut last_save = Instant::now();
        loop {
            for (topic, partition, leader_epoch, epoch, isr) in b2.store.isr_proposals() {
                let c = c2.clone();
                let cmd = Cmd::AlterIsr { topic, partition, leader: c.me, leader_epoch, epoch, isr };
                tokio::spawn(async move {
                    tracing::info!("ISR change: {cmd}");
                    if let Err((code, msg)) = c.propose(cmd).await {
                        tracing::info!("ISR change refused: {code} {msg}");
                    }
                });
            }
            if last_save.elapsed() > Duration::from_secs(2) {
                last_save = Instant::now();
                let store = b2.clone();
                let _ = tokio::task::spawn_blocking(move || {
                    if let Err(e) = store.store.save_hws() {
                        tracing::error!("saving high watermarks: {e}");
                    }
                })
                .await;
            }
            tokio::time::sleep(Duration::from_millis(250)).await;
        }
    });
}

/// Internal RPC dispatch.
async fn handle(b: &Arc<Broker>, c: &Arc<Cluster>, kind: u8, body: Vec<u8>) -> io::Result<Vec<u8>> {
    Ok(match kind {
        rpc::RAFT_APPEND => {
            let req = serde_json::from_slice(&body).map_err(io::Error::other)?;
            json(&c.raft.append_entries(req).await.map(raft::AppendReply::from))
        }
        rpc::RAFT_VOTE => json(&c.raft.vote(serde_json::from_slice(&body).map_err(io::Error::other)?).await),
        rpc::RAFT_PRE_VOTE => json(&c.raft.pre_vote(serde_json::from_slice(&body).map_err(io::Error::other)?).await),
        rpc::RAFT_SNAPSHOT => {
            let (vote, meta, data): (raft::Vote, raft::SnapshotMeta, Vec<u8>) =
                serde_json::from_slice(&body).map_err(io::Error::other)?;
            let snap = raft::Snapshot { meta, snapshot: std::io::Cursor::new(data) };
            json(
                &c.raft
                    .install_full_snapshot(vote, snap)
                    .await
                    .map_err(openraft::errors::RaftError::<raft::TypeConfig>::Fatal),
            )
        }
        rpc::PROPOSE => {
            let cmd: Cmd = serde_json::from_slice(&body).map_err(io::Error::other)?;
            let r: Result<Reply, String> = if c.controller() == Some(c.me) {
                c.raft.client_write(cmd).await.map(|r| r.data).map_err(|e| e.to_string())
            } else {
                Err("not the controller".into())
            };
            json(&r)
        }
        rpc::HEARTBEAT => {
            let (node, host, port): (i32, String, i32) = serde_json::from_slice(&body).map_err(io::Error::other)?;
            json(&c.on_heartbeat(node, host, port))
        }
        rpc::FETCH => {
            let f: ReplicaFetch = serde_json::from_slice(&body).map_err(io::Error::other)?;
            let r = b.store.serve_replica_fetch(&f, FETCH_WAIT).await;
            let head = serde_json::to_vec(&r).map_err(io::Error::other)?;
            let mut out = Vec::with_capacity(4 + head.len() + r.records.len());
            out.extend((head.len() as u32).to_be_bytes());
            out.extend(head);
            out.extend_from_slice(&r.records);
            out
        }
        k => return Err(io::Error::other(format!("unknown internal request kind {k}"))),
    })
}

fn json<T: serde::Serialize>(v: &T) -> Vec<u8> {
    serde_json::to_vec(v).expect("invariant: replies serialize")
}

/// Makes local partitions match the metadata: creates, grows, reconfigures and deletes topics,
/// sets each partition's role, and starts a fetcher for every partition this node follows.
fn reconcile(
    b: &Arc<Broker>,
    c: &Arc<Cluster>,
    fetchers: &mut HashMap<(String, i32), tokio::task::JoinHandle<()>>,
) -> Result<()> {
    if !c.caught_up() {
        return Ok(());
    }
    let m = c.meta();
    for (name, t) in &m.topics {
        match b.store.topic(name) {
            Some(local) if local.id == t.id => {
                if local.partitions < t.parts.len() as i32 {
                    b.store.add_partitions(name, t.parts.len() as i32)?;
                }
                let have = b.store.topic_overrides(name).unwrap_or_default();
                if have != t.configs {
                    let keys: HashSet<&String> = have.keys().chain(t.configs.keys()).collect();
                    let changes: Vec<(String, Option<String>)> =
                        keys.into_iter().map(|k| (k.clone(), t.configs.get(k).cloned())).collect();
                    b.store.set_topic_configs(name, &changes)?;
                }
            }
            Some(local) if m.deleted.contains(&local.id) => {
                tracing::info!("cluster: replacing local {name} (deleted id {})", local.id);
                b.store.delete_topic(name)?;
                continue; // created on the next pass
            }
            // A local topic the metadata does not know (yet): leave it alone, serve nothing.
            Some(_) => continue,
            None => {
                let configs: Vec<(String, String)> = t.configs.iter().map(|(k, v)| (k.clone(), v.clone())).collect();
                b.store.create_topic_with_id(name, t.id, t.parts.len() as i32, &configs)?;
            }
        }
        for (i, p) in t.parts.iter().enumerate() {
            let role = if p.leader == c.me {
                Role::Leader
            } else if p.replicas.contains(&c.me) && p.leader != NO_LEADER {
                Role::Follower(p.leader)
            } else {
                Role::Offline
            };
            let st = ReplicaState {
                role,
                leader_epoch: p.leader_epoch,
                partition_epoch: p.epoch,
                replicas: p.replicas.clone(),
                isr: p.isr.clone(),
            };
            b.store.set_replica_state(name, i as i32, c.me, &st)?;
            let key = (name.clone(), i as i32);
            if matches!(role, Role::Follower(_)) && fetchers.get(&key).is_none_or(|h| h.is_finished()) {
                fetchers.insert(key.clone(), tokio::spawn(follow(b.clone(), c.clone(), key.0, key.1)));
            }
        }
    }
    for local in b.store.topics() {
        if !m.topics.contains_key(&local.name) && m.deleted.contains(&local.id) {
            tracing::info!("cluster: deleting local {} (deleted from the cluster)", local.name);
            b.store.delete_topic(&local.name)?;
        }
    }
    fetchers.retain(|_, h| !h.is_finished());
    Ok(())
}

/// Follower loop for one partition (ReplicaFetcherThread): fetch from the leader at our log
/// end, truncate when told the logs diverge, append + fsync, take the leader's high watermark.
/// Ends when this node stops following the partition.
async fn follow(b: Arc<Broker>, c: Arc<Cluster>, topic: String, p: i32) {
    let mut conns: HashMap<i32, rpc::Conn> = HashMap::new();
    let pause = || tokio::time::sleep(Duration::from_millis(200));
    loop {
        let Some((Role::Follower(leader), leader_epoch)) = b.store.replica_role(&topic, p) else { return };
        let Some((offset, last_epoch, _)) = b.store.follower_position(&topic, p) else { return };
        let Some(addr) = c.peers.get(&leader) else { return };
        let req = ReplicaFetch {
            topic: topic.clone(),
            partition: p,
            replica: c.me,
            leader_epoch,
            offset,
            last_epoch,
            max_bytes: FETCH_MAX_BYTES,
        };
        let body = serde_json::to_vec(&req).expect("invariant: serializes");
        let conn = conns.entry(leader).or_insert_with(|| rpc::Conn::new(addr.clone()));
        let out = match conn.call(rpc::FETCH, &body, FETCH_WAIT + Duration::from_secs(5)).await {
            Ok(o) => o,
            Err(_) => {
                pause().await;
                continue;
            }
        };
        let Some(f) = decode_fetched(&out) else {
            pause().await;
            continue;
        };
        let res = match f.error {
            0 if f.diverging.is_some() => b.store.follower_truncate(&topic, p, &f).map(drop),
            0 => b.store.follower_append(&topic, p, &f).await,
            1 => match b.store.follower_truncate(&topic, p, &f) {
                Ok(Some(_)) => Ok(()),
                other => {
                    pause().await;
                    other.map(drop)
                }
            },
            _ => {
                pause().await; // not leader / epoch mismatch: wait for metadata to catch up
                Ok(())
            }
        };
        if let Err(e) = res {
            tracing::warn!("{topic}-{p}: replicating from {leader}: {e}");
            tokio::time::sleep(Duration::from_secs(1)).await;
        }
    }
}

/// The offsets-log frames stored in `__consumer_offsets-0`, in order.
fn load_groups(b: &Broker) -> Result<Vec<u8>, i16> {
    let mut frames = vec![];
    for batch in b.store.read_all(OFFSETS_TOPIC, 0)? {
        for r in crate::client::decode(batch).map_err(|_| 2i16)? {
            frames.extend_from_slice(r.value.as_deref().unwrap_or_default());
        }
    }
    Ok(frames)
}

fn decode_fetched(out: &[u8]) -> Option<ReplicaFetched> {
    let n = u32::from_be_bytes(out.get(..4)?.try_into().ok()?) as usize;
    let mut f: ReplicaFetched = serde_json::from_slice(out.get(4..4 + n)?).ok()?;
    f.records = bytes::Bytes::copy_from_slice(&out[4 + n..]);
    Some(f)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn peers_flag() {
        let p = parse_peers("1@h1:9193, 2@h2:9193,3@10.0.0.3:9193").unwrap();
        assert_eq!(p.len(), 3);
        assert_eq!(p[&3], "10.0.0.3:9193");
        for bad in ["1@h1", "x@h:1", "1@h:1,1@h:2", "h:1", "-1@h:1", "1@h:99999"] {
            assert!(parse_peers(bad).is_err(), "{bad}");
        }
    }
}
