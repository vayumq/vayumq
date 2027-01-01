// SPDX-License-Identifier: AGPL-3.0-only
// Copyright (c) 2026 The VayuMQ Authors

//! Multi-node mode: `vayu start --node-id N --peers 1@h1:9193,2@h2:9193,3@h3:9193`. Every node
//! runs the same binary and the same roles; there is no separate controller service.
//!
//! - Metadata quorum: every node is a Raft voter (openraft, `cluster/raft.rs`) replicating
//!   `cluster/meta.rs` (brokers, topics, partition replicas, leaders, leader epochs, ISRs), except
//!   broker-only nodes: openraft learners that never vote (Kafka's observers, `add_node`). The
//!   Raft leader is the controller (Kafka KRaft's active controller).
//! - Membership (KIP-853's AddRaftVoter / RemoveRaftVoter): a node started with `--join` waits to
//!   be added; the controller checks it, adds it as a learner, waits until it caught up, then
//!   makes it a voter (`add_node`). Removing one (`remove_node`) needs it to hold no replica (drain
//!   first: `vayu cluster remove-node` reassigns them) and a live majority to remain. One change
//!   at a time; openraft does each as a joint-consensus change, so a controller failover in the
//!   middle leaves either the old or the new membership.
//! - Partition reassignment (`meta.rs` `Cmd::Reassign`), preferred-leader rebalancing
//!   (`rebalance`) and the replication throttle (`Throttle`, Kafka's ReplicationQuotaManager).
//! - Liveness: each broker heartbeats the controller every `HEARTBEAT_EVERY`; one silent for
//!   `SESSION_TIMEOUT` is fenced, which moves its partition leaderships to other ISR members
//!   (Kafka's BrokerHeartbeatManager + ReplicationControlManager.handleBrokerFenced).
//!   From metadata level 4 client operations need a shorter heartbeat lease (lease.rs). The controller serializes
//!   grants with fencing and requires acknowledged resignation for live transfers.
//! - Data: each node reconciles its local partitions with the metadata (`reconcile`, Kafka's
//!   ReplicaManager.applyDelta): leader, follower or nothing; a follower runs a fetcher task
//!   (`follow`, Kafka's ReplicaFetcherThread) that pulls from the leader over the internal port.
//!   A leader change interrupts the outstanding fetch before the follower fetches from its
//!   new leader.
//!   The log-level rules (high watermark, ISR, truncation) live in `data/replica.rs`.
//! - Scheduled delivery uses the same replica leaders for state and target writes. A ReadIndex
//!   against the metadata quorum fences deposed schedulers before writes are admitted.
//!
//! See docs/replication.md for the design, the guarantees and what is not done yet.

pub mod apis;
pub mod cli;
mod lease;
pub mod meta;
mod raft;
pub mod rpc;

use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet};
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
pub use meta::{COORDINATOR_PARTITIONS, Cmd, Election, LEVEL, Meta, NO_LEADER, Reply};

/// Brokers heartbeat the controller this often (Kafka broker.heartbeat.interval.ms = 2 s).
const HEARTBEAT_EVERY: Duration = Duration::from_millis(500);
/// A broker silent this long is fenced (Kafka broker.session.timeout.ms = 9 s).
// Limit: fixed; shorter means faster failover but more false fencing on a loaded machine
pub const SESSION_TIMEOUT: Duration = Duration::from_secs(5);
/// Long-poll of a follower fetch, and its size cap (Kafka replica.fetch.wait.max.ms = 500 ms).
const FETCH_WAIT: Duration = Duration::from_millis(500);
const FETCH_MAX_BYTES: usize = 8 << 20;
/// Partitions followed from one leader from which they are fetched together (`Fetcher`). Below it
/// each partition keeps its own request, which answers a write sooner (about 0.5 ms less p99 at
/// 100 partitions); above it one request per partition costs more than it saves (at 10,000
/// partitions ~40,000 idle requests a second).
// ponytail: fixed threshold; a per-broker setting if someone needs to tune it.
const FETCH_MANY_MIN: usize = 500;
/// How long a metadata change may wait for a controller.
const PROPOSE_TIMEOUT: Duration = Duration::from_secs(15);
/// How long a stopping broker waits to be fenced (Kafka's controlled.shutdown.max.retries x
/// retry.backoff.ms is about 15 s).
const SHUTDOWN_TIMEOUT: Duration = Duration::from_secs(10);
const REQUEST_TIMED_OUT: i16 = 7;
const UNSUPPORTED_VERSION: i16 = 35;
const INVALID_REQUEST: i16 = 42;
/// This node stopped being the controller mid-change; `change` retries on the new one.
const NOT_CONTROLLER: i16 = 41;
const DUPLICATE_VOTER: i16 = 126;
/// How long a node being added may take to catch up with the metadata log.
const CATCH_UP_TIMEOUT: Duration = Duration::from_secs(60);
/// Dynamic broker configs (Kafka QuotaConfig): replication throttle rates, bytes/s.
pub const LEADER_RATE: &str = "leader.replication.throttled.rate";
pub const FOLLOWER_RATE: &str = "follower.replication.throttled.rate";
/// Topic configs naming the throttled replicas: "*" or "partition:broker,...".
pub const LEADER_REPLICAS: &str = "leader.replication.throttled.replicas";
pub const FOLLOWER_REPLICAS: &str = "follower.replication.throttled.replicas";

/// Preferred-leader rebalancing (Kafka auto.leader.rebalance.enable,
/// leader.imbalance.check.interval.seconds and leader.imbalance.per.broker.percentage).
#[derive(Clone, Copy, Debug)]
pub struct Rebalance {
    pub enable: bool,
    pub interval: Duration,
    /// A broker whose preferred partitions are led elsewhere above this share gets them back.
    pub imbalance_pct: u32,
    /// `--auto-repair-after-secs`: replace a broker that has been down this long in every
    /// partition it holds (`Cluster::repair`). None: off.
    pub repair_after: Option<Duration>,
}

/// Auto-repair moves at most this many partitions at a time.
const MAX_REPAIRS: usize = 16;

/// A membership change, run by the controller.
#[derive(Clone, Debug, serde::Serialize, serde::Deserialize)]
pub enum Change {
    Add {
        node: i32,
        addr: String,
        /// Level 9: keep (or make) the node a broker-only Raft learner instead of a voter.
        #[serde(default, skip_serializing_if = "std::ops::Not::not")]
        broker_only: bool,
    },
    Remove {
        node: i32,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        token: Option<Uuid>,
    },
    /// `vayu cluster recover` (level 7).
    Recover {
        dead: Vec<i32>,
    },
    Drain {
        node: i32,
        drain: Option<meta::Drain>,
    },
}

/// The controller's view of the metadata quorum (DescribeQuorum).
#[derive(Clone, Debug, Default, serde::Serialize, serde::Deserialize)]
pub struct Quorum {
    pub leader: i32,
    pub term: u64,
    pub committed: i64,
    /// (node, internal address, last log index the controller knows it has, -1 unknown).
    pub voters: Vec<(i32, String, i64)>,
    pub learners: Vec<(i32, String, i64)>,
}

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
    /// Bumped by applied `Cmd::S3` (data/s3.rs), which don't bump `changed`.
    s3_changed: watch::Receiver<u64>,
    /// Reuse the immutable copy reconcile already takes. A scrape must never scan partitions
    /// or build labels under the metadata mutex used by Kafka requests and Raft.
    metrics_image: Mutex<Option<(u64, Arc<Meta>)>>,
    /// Controller only: when each broker last heartbeated.
    sessions: Mutex<lease::Sessions>,
    grants: Arc<tokio::sync::RwLock<()>>,
    lease: Mutex<lease::Lease>,
    /// Brokers with a BrokerUp/Fence proposal in flight (so heartbeats don't pile them up).
    inflight: Mutex<HashSet<i32>>,
    /// One membership change at a time through this controller.
    changing: tokio::sync::Mutex<()>,
    throttle: Mutex<Throttle>,
    /// The fetcher of each leader this node follows partitions of (`Fetcher`).
    fetchers: Mutex<HashMap<i32, Arc<Fetcher>>>,
    /// How many partitions this node follows from each leader, as of the last reconcile.
    followed: Mutex<HashMap<i32, usize>>,
    rebalance: Rebalance,
    /// Controller only: when it first saw each broker fenced (auto-repair counts from there; a new
    /// controller starts counting again).
    down_since: Mutex<HashMap<i32, Instant>>,
    /// Controller only, while the metadata `is_new`: the members it asked and the lowest
    /// metadata level their binaries support, 0 if one did not answer (`found`).
    founding: Mutex<Option<(BTreeSet<i32>, u32)>>,
    /// This node has applied the metadata log up to what the cluster has committed, at least once
    /// since it started. Until then it neither heartbeats nor serves partitions: after a restart
    /// its metadata is stale and could still name it leader (Kafka: a broker catches up with the
    /// metadata log before it is unfenced).
    ready: std::sync::atomic::AtomicBool,
    /// May take part in Raft: false for a node with an empty data dir that joins an existing
    /// cluster, until the controller has made sure it is not counted as a voter and admits it
    /// (`add_node`, rpc::ADMIT). Until then Raft RPCs to it fail, so it neither votes nor acks
    /// entries, never learns a leader, and so neither heartbeats nor serves clients.
    admitted: std::sync::atomic::AtomicBool,
    /// Set by `controlled_shutdown`: no more heartbeats, so no new lease and no unfencing.
    stopping: std::sync::atomic::AtomicBool,
    /// `--broker-rack`, recorded in the metadata once caught up (`meta::RACK`).
    pub rack: std::sync::OnceLock<String>,
}

/// A node's NODE_INFO answer.
struct NodeInfo {
    id: i32,
    level: u32,
    /// No Raft state yet.
    fresh: bool,
    /// Its metadata has the asking node as a broker (registered or removed): it took part
    /// before. False from a node older than this check.
    knows_asker: bool,
}

/// NODE_INFO of the node at `addr`, asking as `asker`. The reply is `[id, level, fresh]`, plus
/// `knows_asker` from nodes that read the asker (older ones ignore the body).
async fn node_info(addr: &str, asker: Option<i32>) -> Result<NodeInfo, String> {
    let mut conn = rpc::Conn::new(addr.to_string());
    let body = asker.map_or(vec![], |a| json(&a));
    let out = conn.call(rpc::NODE_INFO, &body, Duration::from_secs(5)).await.map_err(|e| e.to_string())?;
    let v: Vec<serde_json::Value> = serde_json::from_slice(&out).map_err(|e| e.to_string())?;
    let bad = || format!("bad NODE_INFO reply from {addr}");
    Ok(NodeInfo {
        id: v.first().and_then(|x| x.as_i64()).ok_or_else(bad)? as i32,
        level: v.get(1).and_then(|x| x.as_u64()).ok_or_else(bad)? as u32,
        fresh: v.get(2).and_then(|x| x.as_bool()).ok_or_else(bad)?,
        knows_asker: v.get(3).and_then(|x| x.as_bool()).unwrap_or(false),
    })
}

/// Topic id, live leader and leader epoch.
type PartitionLeader = (Uuid, i32, i32);

#[derive(serde::Serialize, serde::Deserialize)]
pub struct ScheduleMetadata {
    pub owner: Option<PartitionLeader>,
    pub destinations: Vec<ScheduleDestination>,
}

#[derive(serde::Serialize, serde::Deserialize)]
pub struct ScheduleDestination {
    pub leader: Option<PartitionLeader>,
    pub topic: Option<(Uuid, i32)>,
}

pub(crate) fn partition_leader(m: &Meta, topic: &str, p: i32) -> Option<PartitionLeader> {
    let t = m.topics.get(topic)?;
    let part = t.parts.get(usize::try_from(p).ok()?)?;
    m.brokers.get(&part.leader).filter(|b| !b.fenced)?;
    Some((t.id, part.leader, part.leader_epoch))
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
        listen: Option<String>,
        data_dir: &std::path::Path,
        default_rf: i32,
        join: bool,
        rebalance: Rebalance,
    ) -> Result<(Arc<Cluster>, tokio::net::TcpListener)> {
        let addr = peers.get(&me).with_context(|| format!("--node-id {me} is not in --peers"))?.clone();
        let bind = listen.unwrap_or(addr);
        let listener = tokio::net::TcpListener::bind(&bind)
            .await
            .with_context(|| format!("cannot listen on {bind} for cluster traffic (node {me})"))?;
        let c = Self::open_raft(me, peers, data_dir, default_rf, join, rebalance).await?;
        Ok((c, listener))
    }

    async fn open_raft(
        me: i32,
        peers: BTreeMap<i32, String>,
        data_dir: &std::path::Path,
        default_rf: i32,
        join: bool,
        rebalance: Rebalance,
    ) -> Result<Arc<Cluster>> {
        let dir = data_dir.join("raft");
        let log = raft::LogStore::open(&dir)?;
        // From the files, not the Raft metrics: those are not filled in right after Raft::new.
        let fresh = log.is_fresh().await;
        let (sm, changed) = raft::StateMachine::open(&dir)?;
        let meta = sm.meta.clone();
        let s3_changed = sm.s3_changed.subscribe();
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
        let others: Vec<(i32, String)> =
            peers.iter().filter(|(id, _)| **id != me).map(|(i, a)| (*i, a.clone())).collect();
        // A fresh node that is not (yet) known to be founding a new cluster takes no part in Raft
        // until the controller admits it (`admitted`); a lone founder initializes right away.
        let admitted = !fresh || (!join && others.is_empty());
        if join {
            // Never bootstrap a membership of our own next to a running cluster: two logs would
            // share index 0 with different contents.
            if fresh {
                let addr = &peers[&me]; // checked before binding the listener
                tracing::info!("cluster: --join: waiting to be added (`vayu cluster add-node {me} {addr}`)");
            }
        } else if admitted {
            match raft.initialize(members.clone()).await {
                Ok(()) => tracing::info!("cluster: initialized Raft membership {:?}", peers.keys().collect::<Vec<_>>()),
                Err(e) => tracing::debug!("cluster: already initialized ({e})"),
            }
        }
        let c = Arc::new(Cluster {
            me,
            peers,
            default_rf,
            raft,
            meta,
            changed,
            s3_changed,
            metrics_image: Mutex::new(None),
            sessions: Mutex::new(lease::Sessions::default()),
            grants: Arc::default(),
            lease: Mutex::new(lease::Lease::new(SESSION_TIMEOUT)),
            inflight: Mutex::new(HashSet::new()),
            changing: tokio::sync::Mutex::new(()),
            throttle: Mutex::new(Throttle::default()),
            fetchers: Mutex::default(),
            followed: Mutex::default(),
            rebalance,
            down_since: Mutex::new(HashMap::new()),
            founding: Mutex::new(None),
            ready: std::sync::atomic::AtomicBool::new(false),
            admitted: std::sync::atomic::AtomicBool::new(admitted),
            stopping: std::sync::atomic::AtomicBool::new(false),
            rack: std::sync::OnceLock::new(),
        });
        if fresh && !join && !admitted {
            // An empty data dir without --join: the first start of a new cluster, or a node that
            // lost its disk. Ask the peers (once our internal port serves, so two new nodes can
            // answer each other) before bootstrapping anything.
            let c2 = c.clone();
            tokio::spawn(async move { c2.bootstrap_or_wait(others, members).await });
        }
        Ok(c)
    }

    /// A fresh node started without --join: the first start of a new cluster, or a node that lost
    /// its disk. Once a peer answers: if the cluster's metadata already has this node as a broker,
    /// it took part before and lost its Raft state. It must not vote or count toward commits with
    /// an empty log (Raft assumes both survive a restart; Kafka's KIP-853 tells voters apart by
    /// directory id for the same reason), so it waits to be re-added with `add-node`. Otherwise
    /// it bootstraps the same initial membership as every other founding node.
    async fn bootstrap_or_wait(self: Arc<Self>, others: Vec<(i32, String)>, members: BTreeMap<u64, BasicNode>) {
        let me = self.me;
        let mut said = false;
        loop {
            let mut answered = false;
            for (id, addr) in &others {
                let Ok(info) = node_info(addr, Some(me)).await else { continue };
                answered = true;
                if info.knows_asker {
                    let addr = members.get(&(me as u64)).map_or("", |n| n.addr.as_str());
                    tracing::warn!(
                        "cluster: node {id} knows this node from before, but its data dir is empty (a new disk?): \
                         it takes no part until re-added: `vayu cluster add-node {me} {addr}`"
                    );
                    return;
                }
            }
            if answered {
                let ids: Vec<u64> = members.keys().copied().collect();
                match self.raft.initialize(members).await {
                    Ok(()) => tracing::info!("cluster: initialized Raft membership {ids:?}"),
                    Err(e) => tracing::debug!("cluster: already initialized ({e})"),
                }
                self.admitted.store(true, std::sync::atomic::Ordering::SeqCst);
                return;
            }
            if !said {
                tracing::info!("cluster: empty data dir: waiting for another node of --peers to answer");
                said = true;
            }
            tokio::time::sleep(Duration::from_millis(500)).await;
        }
    }

    /// Clients may connect: caught up, and this broker registered. Kafka's BrokerServer opens
    /// its listeners only after the controller accepted its registration and unfenced it
    /// (BrokerServer.startup: initialCatchUpFuture, setReadyToUnfence, then
    /// enableRequestProcessing). Fenced is enough here, so a restart serves as soon as it has
    /// caught up, as before. A node that lost its disk never gets here until add-node.
    pub fn serves_clients(&self) -> bool {
        self.caught_up() && self.meta.lock().unwrap().brokers.contains_key(&self.me)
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

    /// Unlike the startup latch, a scrape needs a current controller and applied metadata
    /// even after a node has served traffic (e.g. following a leadership change).
    pub fn metrics_image(&self) -> Option<(i32, Arc<Meta>)> {
        use openraft::Instant as _;
        let metrics = self.raft.metrics();
        let m = metrics.borrow_watched();
        let leader = m.current_leader? as i32;
        let contact = if leader == self.me { &m.last_quorum_acked } else { &m.last_leader_contact };
        // A lone voter has no follower to acknowledge a heartbeat.
        let age = if leader == self.me && m.membership_config.voter_ids().eq([self.me as u64]) {
            Duration::ZERO
        } else {
            contact.as_ref()?.elapsed()
        };
        let applied = m.last_applied.as_ref()?.index;
        let committed = m.cluster_committed.as_ref()?.index;
        drop(m);
        let (revision, image) = self.metrics_image.lock().unwrap().clone()?;
        metrics_current(age, applied, committed, revision, *self.changed.borrow()).then_some((leader, image))
    }

    /// A copy of the current metadata as this node has applied it.
    pub fn meta(&self) -> Meta {
        self.meta.lock().unwrap().clone()
    }

    /// `f` of the metadata as this node has applied it, without copying it.
    pub fn with_meta<R>(&self, f: impl FnOnce(&Meta) -> R) -> R {
        f(&self.meta.lock().unwrap())
    }

    /// Changes when a `Cmd::S3` is applied here (S3 topics' index).
    pub fn s3_changed(&self) -> watch::Receiver<u64> {
        self.s3_changed.clone()
    }

    /// The delegation tokens, without copying the rest of the metadata.
    pub fn tokens(&self) -> crate::auth::token::Tokens {
        self.meta.lock().unwrap().tokens.clone()
    }

    pub fn meta_allows_tokens(&self) -> bool {
        self.meta.lock().unwrap().tokens_allowed()
    }

    pub fn streams_groups(&self) -> bool {
        self.meta.lock().unwrap().streams_groups()
    }

    /// `Meta::endpoints`, without copying the metadata.
    pub fn endpoints(&self, name: &str) -> Vec<(i32, String, i32)> {
        self.meta.lock().unwrap().endpoints(name)
    }

    /// Each broker's recorded rack, without copying the metadata.
    pub fn racks(&self) -> HashMap<i32, String> {
        let m = self.meta.lock().unwrap();
        m.broker_configs.iter().filter_map(|(id, cfg)| Some((*id, cfg.get(meta::RACK)?.clone()))).collect()
    }

    /// A topic's id and partition count, without copying the metadata.
    pub fn topic_info(&self, name: &str) -> Option<(Uuid, i32)> {
        self.meta.lock().unwrap().topics.get(name).map(|t| (t.id, t.parts.len() as i32))
    }

    pub fn topic_overrides(&self, name: &str) -> Option<BTreeMap<String, String>> {
        self.meta.lock().unwrap().topics.get(name).map(|t| t.configs.clone())
    }

    /// Can an internal topic be created at the configured default replication factor yet?
    pub fn default_rf_available(&self) -> bool {
        self.meta.lock().unwrap().eligible().len() >= self.default_rf as usize
    }

    /// A tombstone distinguishes deletion from a topic whose creation has not reached this node.
    pub fn topic_deleted(&self, id: Uuid) -> bool {
        self.meta.lock().unwrap().deleted.contains(&id)
    }

    /// Topic incarnation and current leader, without copying metadata.
    pub fn partition_leader(&self, topic: &str, p: i32) -> Option<PartitionLeader> {
        partition_leader(&self.meta.lock().unwrap(), topic, p)
    }

    /// Read committed metadata at the controller, even when a broker has just resumed and
    /// still has its old metadata. Kafka's ReplicationControlManager fences brokers, and
    /// openraft's ReadIndex makes this check independent of the receiver's metadata lag.
    pub async fn schedule_metadata(&self, p: i32, dests: &[(&str, i32)]) -> Result<ScheduleMetadata> {
        let leader = self.controller().context("no controller for scheduler fence")?;
        if leader == self.me {
            return self.read_schedule_metadata(p, dests).await;
        }
        let addr = self.addr_of(leader).context("no internal address for controller")?;
        let req = serde_json::to_vec(&(p, dests))?;
        let reply = rpc::Conn::new(addr).call(rpc::SCHEDULE_METADATA, &req, crate::schedule::FENCE_TIMEOUT).await?;
        Ok(serde_json::from_slice(&reply)?)
    }

    async fn read_schedule_metadata(&self, p: i32, dests: &[(&str, i32)]) -> Result<ScheduleMetadata> {
        tokio::time::timeout(
            crate::schedule::FENCE_TIMEOUT,
            self.raft.ensure_linearizable(openraft::ReadPolicy::ReadIndex),
        )
        .await??;
        let m = self.meta.lock().unwrap();
        Ok(ScheduleMetadata {
            owner: partition_leader(&m, crate::schedule::TOPIC, p),
            destinations: dests
                .iter()
                .map(|&(topic, partition)| ScheduleDestination {
                    leader: partition_leader(&m, topic, partition),
                    topic: m.topics.get(topic).map(|t| (t.id, t.parts.len() as i32)),
                })
                .collect(),
        })
    }

    /// Internal address of node `id`: from the Raft membership (so nodes added later are found),
    /// else from --peers.
    pub fn addr_of(&self, id: i32) -> Option<String> {
        let m = self.raft.metrics().borrow_watched().membership_config.clone();
        m.get_node(&(id as u64)).map(|n| n.addr.clone()).or_else(|| self.peers.get(&id).cloned())
    }

    /// (voters, learners) of the Raft membership this node knows.
    pub fn members(&self) -> (BTreeSet<i32>, BTreeSet<i32>) {
        let m = self.raft.metrics().borrow_watched().membership_config.clone();
        let voters: BTreeSet<i32> = m.voter_ids().map(|v| v as i32).collect();
        let learners = m.membership().non_write_voter_ids().map(|v| v as i32).collect();
        (voters, learners)
    }

    /// --auto-repair-after-secs; 0: off.
    pub fn repair_after_secs(&self) -> u64 {
        self.rebalance.repair_after.map_or(0, |d| d.as_secs())
    }

    /// The controller (Raft leader), if one is known.
    pub fn controller(&self) -> Option<i32> {
        self.raft.metrics().borrow_watched().current_leader.map(|l| l as i32)
    }

    /// The node coordinating `key` (a group in `__consumer_offsets`, a transactional id in
    /// `__transaction_state`): the live leader of its partition. None: no leader yet, or the
    /// topic does not exist yet (`group::ensure_topic` creates it).
    pub fn coordinator(&self, topic: &str, key: &str) -> Option<(i32, String, i32)> {
        let (_, n) = self.topic_info(topic)?;
        self.leader_node(topic, partition_for(key, n))
    }

    /// The live leader of a partition: (node, client host, client port).
    pub fn leader_node(&self, topic: &str, p: i32) -> Option<(i32, String, i32)> {
        let m = self.meta.lock().unwrap();
        let leader = m.topics.get(topic)?.parts.get(usize::try_from(p).ok()?)?.leader;
        let b = m.brokers.get(&leader).filter(|b| !b.fenced)?;
        Some((leader, b.host.clone(), b.port))
    }

    /// Commits a metadata change through the controller, forwarding to it when it is another
    /// node. Callers that read their own write use `wait_for`.
    pub async fn propose(&self, cmd: Cmd) -> Reply {
        self.check_level(&cmd)?;
        let deadline = Instant::now() + PROPOSE_TIMEOUT;
        let mut conns: HashMap<i32, rpc::Conn> = HashMap::new();
        let body = serde_json::to_vec(&cmd).expect("invariant: Cmd serializes");

        loop {
            if Instant::now() > deadline {
                break Err((REQUEST_TIMED_OUT, "no controller reachable".to_string()));
            }
            let reply: Option<Reply> = match self.controller() {
                Some(l) if l == self.me => self.controller_write(cmd.clone()).await.ok(),
                Some(l) => {
                    let Some(addr) = self.addr_of(l) else {
                        tokio::time::sleep(Duration::from_millis(100)).await;
                        continue;
                    };
                    let conn = conns.entry(l).or_insert_with(|| rpc::Conn::new(addr));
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

    /// A command above the finalized metadata level never enters the log: nodes still on an
    /// older binary could not read it.
    fn check_level(&self, cmd: &Cmd) -> Reply {
        let m = self.meta.lock().unwrap();
        if cmd.level() > m.version {
            return Err(m.level_error(cmd));
        }
        Ok(())
    }

    /// Creates a topic through the controller. `rf` -1 = the cluster default. Unless set, RF >= 2
    /// topics run with min.insync.replicas=2 (`data::default_min_isr`), not stored as an override.
    pub async fn create_topic(&self, name: &str, partitions: i32, rf: i32, configs: BTreeMap<String, String>) -> Reply {
        self.create_topic_with(name, partitions, rf, configs, vec![]).await
    }

    /// `create_topic`, or with each partition's replicas chosen by the client when `assignment` is
    /// not empty (then `partitions` and `rf` follow from it).
    pub async fn create_topic_with(
        &self,
        name: &str,
        partitions: i32,
        rf: i32,
        configs: BTreeMap<String, String>,
        assignment: Vec<Vec<i32>>,
    ) -> Reply {
        let rf = match assignment.first() {
            Some(replicas) => replicas.len() as i32,
            None if rf < 0 => self.default_rf.min(self.meta.lock().unwrap().eligible().len().max(1) as i32),
            None => rf,
        };
        let r = self
            .propose(Cmd::CreateTopic {
                name: name.into(),
                id: Uuid::new_v4(),
                partitions: if assignment.is_empty() { partitions } else { assignment.len() as i32 },
                replication_factor: rf,
                configs,
                assignment,
            })
            .await;
        if r.is_ok() {
            self.wait_for(|m| m.topics.contains_key(name)).await;
        }
        r
    }

    /// Waits up to 5 s until this node's metadata satisfies `f`.
    pub async fn wait_for(&self, f: impl Fn(&Meta) -> bool) {
        let _ = tokio::time::timeout(Duration::from_secs(5), self.wait_for_metadata(f)).await;
    }

    /// Signals work routed to a specific topic incarnation, leader and epoch to retry.
    pub(crate) async fn wait_for_leader_change(&self, topic: &str, p: i32, leader: (Uuid, i32, i32)) {
        self.wait_for_metadata(|m| partition_leader(m, topic, p) != Some(leader)).await;
    }

    async fn wait_for_metadata(&self, f: impl Fn(&Meta) -> bool) {
        let mut rx = self.changed.clone();
        loop {
            if f(&self.meta.lock().unwrap()) {
                return;
            }
            if rx.changed().await.is_err() {
                return;
            }
        }
    }

    /// Controller side of a heartbeat: note the time; (re)register the broker if needed.
    async fn on_heartbeat(self: &Arc<Self>, node: i32, host: String, port: i32, level: u32) -> Option<u64> {
        // A new cluster's founders register as soon as its level is written (`found`), not a
        // heartbeat later. Wait before taking the grant: `found` writes under the write side.
        let until = Instant::now() + HEARTBEAT_EVERY;
        while self.founding_pending() && Instant::now() < until {
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        let _grant = self.grants.read().await;
        let read =
            tokio::time::timeout(HEARTBEAT_EVERY, self.raft.ensure_linearizable(openraft::ReadPolicy::ReadIndex))
                .await
                .ok()?
                .ok()?;
        let (voters, learners) = self.members();
        if !voters.contains(&node) && !learners.contains(&node) {
            return None;
        }
        // A new cluster registers no broker until its starting level is in the log (`found`).
        if self.founding_pending() {
            return None;
        }
        let needs_up = {
            let m = self.meta.lock().unwrap();
            // ClusterControlManager.processRegistrationFeature: an incompatible broker
            // may neither register nor keep its previous session alive.
            if m.leases_enabled() && level < m.version {
                tracing::warn!(
                    "controller: refusing broker {node}: supports metadata level {level}, finalized level {} requires leader leases",
                    m.version
                );
                return None;
            }
            if m.removed.contains(&node) {
                return None;
            }
            m.brokers.get(&node).is_none_or(|b| b.fenced || b.host != host || b.port != port)
        };
        {
            let mut sessions = self.sessions.lock().unwrap();
            sessions.enter(read.committed_leader_id().term);
            sessions.seen.insert(node, Instant::now());
            // Wait for a grant after registration before switching on lease checks.
            if needs_up {
                sessions.levels.remove(&node);
            } else {
                sessions.levels.insert(node, level);
            }
        }
        if needs_up {
            self.spawn_broker_cmd(node, Cmd::BrokerUp { node, host, port });
            return None;
        }
        Some(read.index())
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
    async fn check_sessions(self: &Arc<Self>) {
        let metrics = self.raft.metrics().borrow_watched().clone();
        if metrics.current_leader != Some(self.me as u64) {
            *self.founding.lock().unwrap() = None;
            return;
        }
        // openraft keeps a leader that a retained RemoveVoters demoted leading as a learner.
        // Kafka's resigns once the committed voter set lacks it (RemoveVoterHandler.java:232).
        if !metrics.membership_config.membership().voter_ids().any(|v| v == self.me as u64) {
            self.hand_over_controller().await;
            return;
        }
        if self.meta.lock().unwrap().is_new() {
            self.found().await;
        }
        let brokers: Vec<i32> =
            self.meta.lock().unwrap().brokers.iter().filter(|(_, b)| !b.fenced).map(|(id, _)| *id).collect();
        let expired: Vec<_> = {
            let mut sessions = self.sessions.lock().unwrap();
            sessions.enter(metrics.current_term);
            let now = Instant::now();
            brokers.into_iter().filter(|id| sessions.expired(*id, now)).collect()
        };
        for node in expired {
            tracing::warn!("controller: broker {node} missed heartbeats for {SESSION_TIMEOUT:?}; fencing it");
            self.spawn_broker_cmd(node, Cmd::Fence { node });
        }
        // Only this controller knows which brokers have heartbeated in this term.
        // Never forward a queued upgrade to a legacy controller after an election.
        if self.can_finalize(LEVEL, metrics.current_term)
            && let Err(e) = self.controller_write(Cmd::SetVersion { level: LEVEL }).await
        {
            tracing::debug!("controller: metadata upgrade deferred: {e}");
        }
    }

    /// A new cluster starts at the lowest level its members' binaries support, so its first
    /// served metadata already has it. Kafka writes the metadata.version chosen at format time
    /// as the first records of an empty log (ActivationRecordsGenerator.recordsForEmptyLog);
    /// here every member is asked over NODE_INFO instead, so a founding node on an older
    /// binary holds the level down. If one does not answer, the level rises the usual way once
    /// every node has registered (`can_finalize`).
    async fn found(&self) {
        let members = self.member_set();
        let known = self.founding.lock().unwrap().clone().filter(|(m, _)| *m == members);
        let level = match known {
            Some((_, level)) => level,
            None => {
                let level = self.lowest_level(&members).await;
                *self.founding.lock().unwrap() = Some((members, level));
                level
            }
        };
        if level == 0 {
            return;
        }
        match self.controller_write(Cmd::SetVersion { level }).await {
            Ok(Ok(())) => tracing::info!("controller: new cluster starts at metadata level {level}"),
            Ok(Err((_, e))) => tracing::debug!("controller: new cluster level deferred: {e}"),
            Err(e) => tracing::debug!("controller: new cluster level deferred: {e}"),
        }
    }

    /// The lowest LEVEL of this binary and every other member, asking for up to 3 s (they may
    /// still be starting); 0 if one does not answer.
    async fn lowest_level(&self, members: &BTreeSet<i32>) -> u32 {
        let deadline = Instant::now() + Duration::from_secs(3);
        let mut level = LEVEL;
        for &id in members.iter().filter(|&&id| id != self.me) {
            loop {
                let info = match self.addr_of(id) {
                    Some(addr) => tokio::time::timeout(Duration::from_secs(1), node_info(&addr, None)).await.ok(),
                    None => None,
                };
                match info {
                    Some(Ok(info)) if info.id == id => {
                        level = level.min(info.level);
                        break;
                    }
                    _ if Instant::now() >= deadline => {
                        tracing::info!(
                            "controller: node {id} did not answer: the new cluster's metadata level rises once every node registers"
                        );
                        return 0;
                    }
                    _ => tokio::time::sleep(Duration::from_millis(200)).await,
                }
            }
        }
        level
    }

    /// Voters and learners.
    fn member_set(&self) -> BTreeSet<i32> {
        let (voters, learners) = self.members();
        voters.into_iter().chain(learners).collect()
    }

    /// The metadata `is_new` and this controller has not yet either written its starting level
    /// or given up on it.
    fn founding_pending(&self) -> bool {
        self.meta.lock().unwrap().is_new()
            && !matches!(&*self.founding.lock().unwrap(), Some((m, 0)) if *m == self.member_set())
    }

    /// `found` may write `SetVersion { level }`: the metadata is still new and every current
    /// member reported at least `level`.
    fn founding_allows(&self, level: u32) -> bool {
        self.meta.lock().unwrap().is_new()
            && matches!(&*self.founding.lock().unwrap(), Some((m, l)) if *l >= level && *m == self.member_set())
    }

    /// QuorumController.updateFeatures / FeatureControlManager.reasonNotSupported.
    /// Include learners and fenced registrations. Missing reports block an upgrade.
    fn can_finalize(&self, level: u32, term: u64) -> bool {
        let (voters, learners) = self.members();
        let m = self.meta.lock().unwrap();
        let sessions = self.sessions.lock().unwrap();
        let now = Instant::now();
        m.version < level
            && voters.iter().chain(&learners).chain(m.brokers.keys()).all(|n| sessions.supports(term, n, level, now))
    }

    /// Serialize the drain marker with membership changes, then catch this broker up
    /// before the client lists moves. A stale empty list could miss an entire drain.
    pub async fn set_drain(self: &Arc<Self>, node: i32, drain: Option<meta::Drain>, validate_only: bool) -> Reply {
        let cmd = Cmd::SetDrain { node, drain: drain.clone() };
        self.check_level(&cmd)?;
        if validate_only {
            return self.meta().apply(&cmd);
        }
        self.change(Change::Drain { node, drain }).await
    }

    /// Adds or removes a node through the controller (forwarding to it when it is another node).
    pub async fn change(self: &Arc<Self>, ch: Change) -> Reply {
        // Checked here too: a controller older than level 9 ignores `broker_only` and would
        // make the node a voter. Levels never go down, so a stale local view only refuses.
        if matches!(ch, Change::Add { broker_only: true, .. }) {
            self.broker_only_allowed()?;
        }
        let deadline = Instant::now() + CATCH_UP_TIMEOUT + PROPOSE_TIMEOUT;
        let body = serde_json::to_vec(&ch).expect("invariant: Change serializes");
        loop {
            match self.controller() {
                Some(l) if l == self.me => match self.run_change(ch.clone()).await {
                    Err((NOT_CONTROLLER, _)) if Instant::now() < deadline => {}
                    r => return r,
                },
                Some(l) => {
                    if let Some(addr) = self.addr_of(l) {
                        let mut conn = rpc::Conn::new(addr);
                        let left = deadline.saturating_duration_since(Instant::now());
                        if let Ok(out) = conn.call(rpc::MEMBERSHIP, &body, left).await {
                            if matches!(ch, Change::Drain { .. }) {
                                let index = serde_json::from_slice::<Result<u64, (i16, String)>>(&out)
                                    .map_err(|e| (REQUEST_TIMED_OUT, e.to_string()))??;
                                return self
                                    .raft
                                    .wait(Some(PROPOSE_TIMEOUT))
                                    .applied_index_at_least(Some(index), "drain marker")
                                    .await
                                    .map(drop)
                                    .map_err(|e| (REQUEST_TIMED_OUT, e.to_string()));
                            }
                            match serde_json::from_slice::<Result<Reply, String>>(&out) {
                                Ok(Ok(Err((NOT_CONTROLLER, _)))) if Instant::now() < deadline => {}
                                Ok(Ok(reply)) => return reply,
                                _ => {}
                            }
                        }
                    }
                }
                None => {}
            }
            if Instant::now() > deadline {
                return Err((REQUEST_TIMED_OUT, "no controller reachable".into()));
            }
            tokio::time::sleep(Duration::from_millis(200)).await;
        }
    }

    async fn run_change(self: &Arc<Self>, ch: Change) -> Reply {
        let _one = self.changing.lock().await;
        tracing::info!("controller: membership change {ch:?}");
        self.raft
            .ensure_linearizable(openraft::ReadPolicy::ReadIndex)
            .await
            .map_err(|e| (REQUEST_TIMED_OUT, e.to_string()))?;
        let r = match ch {
            Change::Add { node, addr, broker_only } => self.add_node(node, addr, broker_only).await,
            Change::Remove { node, token } => self.remove_node(node, token).await,
            Change::Recover { dead } => self.recover(dead).await,
            Change::Drain { node, drain } => {
                // Serialize cancellation with the final RemoveRaftVoter. Never clear a
                // tombstone for an id that has already left the quorum (voters and broker-only).
                if !self.member_set().contains(&node) {
                    return Err((
                        INVALID_REQUEST,
                        format!(
                            "node {node} is no longer in the quorum; start with --join and an empty data dir, then run vayu cluster add-node {node} HOST:PORT"
                        ),
                    ));
                }
                let cmd = Cmd::SetDrain { node, drain };
                self.check_level(&cmd)?;
                self.controller_write(cmd).await.unwrap_or_else(|e| Err((REQUEST_TIMED_OUT, e.to_string())))
            }
        };
        if let Err((code, msg)) = &r {
            tracing::warn!("controller: membership change failed: {code} {msg}");
        }
        r
    }

    /// AddRaftVoter: check the node (reachable, the id it claims, no Raft state of another
    /// cluster, a binary that reads the cluster's metadata level), add it as a learner, wait
    /// until it has caught up, then make it a voter. With `broker_only` (level 9) it stays a
    /// learner: a broker that replicates the metadata, registers and holds replicas but never
    /// votes or becomes controller (Kafka's observer, `process.roles=broker`). `broker_only` on a
    /// voter demotes it, add-node without it promotes a broker-only node (Kafka: RemoveRaftVoter
    /// leaves an observer, AddRaftVoter of a caught-up observer). Safe to repeat.
    async fn add_node(self: &Arc<Self>, node: i32, addr: String, broker_only: bool) -> Reply {
        if broker_only {
            self.broker_only_allowed()?;
        }
        let (voters, learners) = self.members();
        if voters.contains(&node) {
            match self.addr_of(node) {
                Some(a) if a == addr => {}
                a => return Err((DUPLICATE_VOTER, format!("node {node} is already a voter at {a:?}"))),
            }
            // A voter that came back with an empty data dir (a replaced disk): take it out of the
            // voters and out of every ISR first, then add it back like a new node. Its replica
            // assignments stay; it fetches them again and rejoins each ISR once caught up.
            match node_info(&addr, None).await {
                Ok(i) if i.id == node && i.fresh => self.replace_voter(node).await?,
                _ if broker_only => return self.demote(node).await,
                _ => return Ok(()),
            }
        } else if learners.contains(&node) && node_info(&addr, None).await.is_ok_and(|i| i.id == node && i.fresh) {
            // A broker-only node that lost its disk: not a voter, so the quorum is safe, but its
            // empty logs must leave every ISR, as in `replace_voter`.
            tracing::info!("controller: broker-only node {node} lost its data; fencing it");
            self.fence_if_unfenced(node).await?;
        }
        let (_, learners) = self.members();
        if !learners.contains(&node) {
            let info = node_info(&addr, None).await.map_err(|e| {
                (INVALID_REQUEST, format!("node {node} at {addr} did not answer ({e}); is it running with --join (and this version or newer)?"))
            })?;
            let (id, level, fresh) = (info.id, info.level, info.fresh);
            if id != node {
                return Err((INVALID_REQUEST, format!("{addr} is node {id}, not {node}")));
            }
            if !fresh {
                return Err((
                    INVALID_REQUEST,
                    format!("node {node} already has Raft state: start it with an empty --data-dir and --join"),
                ));
            }
            let version = self.meta.lock().unwrap().version;
            if level < version {
                return Err((
                    UNSUPPORTED_VERSION,
                    format!("node {node} supports metadata level {level}, the cluster is at {version}: upgrade it"),
                ));
            }
        }
        if self.meta.lock().unwrap().removed.contains(&node) {
            self.propose(Cmd::AdmitBroker { node }).await?;
        }
        // Let a fresh node take part in Raft (it refuses until now). An older node has no ADMIT
        // and takes part anyway; a lost reply shows as a learner that doesn't catch up (rerun).
        let _ = rpc::Conn::new(addr.clone()).call(rpc::ADMIT, b"", Duration::from_secs(5)).await;
        let learner = self.raft.add_learner(node as u64, BasicNode { addr: addr.clone() }, true);
        match tokio::time::timeout(CATCH_UP_TIMEOUT, learner).await {
            Ok(Ok(_)) => {}
            Ok(Err(e)) => return Err((lost_leadership(&e), format!("adding node {node} as a learner: {e}"))),
            Err(_) => {
                return Err((
                    REQUEST_TIMED_OUT,
                    format!(
                        "node {node} did not catch up within {CATCH_UP_TIMEOUT:?}; it stays a learner, run add-node again"
                    ),
                ));
            }
        }
        if broker_only {
            return Ok(());
        }
        self.membership(openraft::ChangeMembers::AddVoterIds([node as u64].into()), false).await
    }

    fn broker_only_allowed(&self) -> Reply {
        let version = self.meta.lock().unwrap().version;
        if version < meta::LEVEL_9 {
            return Err((
                UNSUPPORTED_VERSION,
                format!(
                    "broker-only nodes need metadata level {} (every node on 0.7); the cluster is at {version}",
                    meta::LEVEL_9
                ),
            ));
        }
        Ok(())
    }

    /// add-node --broker-only on a voter: it leaves the voters and stays a learner (openraft
    /// `retain`), refused without a live majority of the voters left. A controller that demotes
    /// itself then hands leadership to a voter (`check_sessions` retries it every tick).
    async fn demote(&self, node: i32) -> Reply {
        tracing::info!("controller: node {node} becomes broker-only");
        self.check_majority_without(&[node]).await?;
        self.membership(openraft::ChangeMembers::RemoveVoters(BTreeSet::from([node as u64])), true).await?;
        if node == self.me {
            self.hand_over_controller().await;
        }
        Ok(())
    }

    /// Kafka's controlled shutdown (a heartbeat with wantShutDown; the controller's
    /// handleBrokerInControlledShutdown moves leaderships and shrinks ISRs before the broker
    /// stops). This broker stops heartbeating, resigns its lease (it stops answering as leader at
    /// once), and asks the controller to fence it, which moves its leaderships to other ISR
    /// members and takes it out of every ISR. Returns once its own metadata shows it fenced, or
    /// after `SHUTDOWN_TIMEOUT` (then the session timeout fences it, as after a crash). A restart
    /// unfences it with its first heartbeat.
    /// A stopping controller then hands Raft leadership over (`hand_over_controller`).
    pub async fn controlled_shutdown(&self) {
        self.stopping.store(true, std::sync::atomic::Ordering::SeqCst);
        self.resign();
        let fenced = || self.meta.lock().unwrap().brokers.get(&self.me).is_none_or(|b| b.fenced);
        let body = serde_json::to_vec(&self.me).expect("invariant: serializes");
        let deadline = Instant::now() + SHUTDOWN_TIMEOUT;
        while !fenced() && Instant::now() < deadline {
            let asked = match self.controller() {
                Some(l) if l == self.me => self.fence_stopping(self.me).await.is_ok_and(|r| r.is_ok()),
                Some(l) => match self.addr_of(l) {
                    Some(addr) => rpc::Conn::new(addr)
                        .call(rpc::SHUTDOWN, &body, Duration::from_secs(2))
                        .await
                        .ok()
                        .and_then(|out| serde_json::from_slice::<Result<Reply, String>>(&out).ok())
                        .is_some_and(|r| matches!(r, Ok(Ok(())))),
                    None => false,
                },
                None => false,
            };
            if !asked {
                tokio::time::sleep(Duration::from_millis(100)).await;
            }
            for _ in 0..20 {
                if fenced() {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(50)).await;
            }
        }
        match fenced() {
            true => tracing::info!("cluster: controlled shutdown: leaderships moved, out of every ISR"),
            false => tracing::warn!("cluster: controlled shutdown timed out; the session timeout will fence this node"),
        }
        self.hand_over_controller().await;
    }

    /// Kafka registers a broker back from an unclean shutdown with
    /// ReplicationControlManager.handleBrokerShutdown(isCleanShutdown=false): before its first
    /// heartbeat (so before it is unfenced and can lead) this node leaves every ISR and ELR, as
    /// its logs may have lost records acknowledged before fsync. Only with eligible leader
    /// replicas on (level 9, else the ISR keeps its last member as before); retried until done.
    async fn report_unclean_shutdown(&self) {
        loop {
            if self.stopping.load(std::sync::atomic::Ordering::SeqCst) {
                return;
            }
            if self.controller().is_some() && self.caught_up() {
                let me = self.me;
                let listed = {
                    let m = self.meta.lock().unwrap();
                    m.elr_enabled()
                        && m.topics
                            .values()
                            .filter(|t| m.unclean_shutdown_matters(t))
                            .flat_map(|t| &t.parts)
                            .any(|p| p.isr.contains(&me) || p.elr.contains(&me))
                };
                if !listed {
                    return;
                }
                match self.propose(Cmd::UncleanShutdown { node: me }).await {
                    Ok(()) => {
                        tracing::warn!(
                            "cluster: last run did not shut down cleanly; left the ISR and ELR of topics that ack before fsync"
                        );
                        return;
                    }
                    Err((code, msg)) => tracing::warn!("cluster: reporting the unclean shutdown failed: {code} {msg}"),
                }
            }
            tokio::time::sleep(Duration::from_millis(500)).await;
        }
    }

    /// A stopping controller hands Raft leadership to the most caught-up other voter, which takes
    /// over at once instead of after an election (Kafka: a resigning KRaft leader). Leases need
    /// a controller to renew them, so this keeps them from lapsing on the other brokers.
    async fn hand_over_controller(&self) {
        if self.controller() != Some(self.me) {
            return;
        }
        let m = self.raft.metrics().borrow_watched().clone();
        let voters: BTreeSet<u64> = m.membership_config.membership().voter_ids().collect();
        let to = m
            .replication
            .iter()
            .flatten()
            .filter(|(id, _)| **id != self.me as u64 && voters.contains(*id))
            .max_by_key(|(_, matched)| matched.as_ref().map(|l| l.index()))
            .map(|(id, _)| *id);
        let Some(to) = to else { return };
        if self.raft.trigger().transfer_leader(to).await.is_err() {
            return;
        }
        for _ in 0..40 {
            if self.controller().is_some_and(|l| l != self.me) {
                tracing::info!("cluster: handed the controller over to node {to}");
                return;
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
        tracing::warn!("cluster: node {to} didn't take over the controller; the others will elect one");
    }

    /// add-node for a voter whose node lost its data: remove it from the voters (refused without
    /// a live majority of the rest) and fence its broker, which takes it out of every ISR and
    /// moves its leaderships, so its empty logs are never elected. Kafka: RemoveRaftVoter of the
    /// old directory id, and the broker re-registering after an unclean shutdown.
    async fn replace_voter(self: &Arc<Self>, node: i32) -> Reply {
        tracing::info!("controller: node {node} lost its data; replacing it in the quorum");
        self.check_majority_without(&[node]).await?;
        self.membership(openraft::ChangeMembers::RemoveVoters(BTreeSet::from([node as u64])), false).await?;
        self.fence_if_unfenced(node).await
    }

    async fn fence_if_unfenced(&self, node: i32) -> Reply {
        let unfenced = self.meta.lock().unwrap().brokers.get(&node).is_some_and(|b| !b.fenced);
        if unfenced {
            self.propose(Cmd::Fence { node }).await?;
        }
        Ok(())
    }

    /// Err unless a majority of the voters other than `nodes` have heartbeated within a session.
    /// A controller that just took over starts with no sessions (`Sessions::enter`), so it looks
    /// again for up to a session before refusing; a dead majority is refused after that.
    async fn check_majority_without(&self, nodes: &[i32]) -> Reply {
        let until = tokio::time::Instant::now() + SESSION_TIMEOUT;
        loop {
            let r = self.majority_without(nodes);
            if r.is_ok() || tokio::time::Instant::now() >= until {
                return r;
            }
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
    }

    fn majority_without(&self, nodes: &[i32]) -> Reply {
        let (voters, _) = self.members();
        let rest: Vec<i32> = voters.iter().copied().filter(|v| !nodes.contains(v)).collect();
        let now = Instant::now();
        let seen = self.sessions.lock().unwrap().seen.clone();
        let alive =
            rest.iter().filter(|v| **v == self.me || seen.get(v).is_some_and(|t| now - *t < SESSION_TIMEOUT)).count();
        if rest.is_empty() {
            return Err((INVALID_REQUEST, "cannot remove the last voter".into()));
        }
        if alive * 2 <= rest.len() {
            return Err((
                INVALID_REQUEST,
                format!(
                    "only {alive} of the {} voters that would remain are alive: removing node(s) {nodes:?} would leave no majority",
                    rest.len()
                ),
            ));
        }
        Ok(())
    }

    /// RemoveRaftVoter + broker decommission: refused while the node holds any replica (the
    /// registration goes first, so nothing is placed on it meanwhile) or when the voters left
    /// would not have a live majority. Removing the controller itself works: openraft hands
    /// leadership to the most up-to-date voter once the change commits. Safe to repeat.
    async fn remove_node(self: &Arc<Self>, node: i32, token: Option<Uuid>) -> Reply {
        if let Some(token) = token
            && self.meta.lock().unwrap().drains.get(&node).map(|d| d.token) != Some(token)
        {
            return Err((INVALID_REQUEST, format!("drain of node {node} cancelled or superseded")));
        }
        let (voters, learners) = self.members();
        if voters.contains(&node) {
            self.check_majority_without(&[node]).await?;
        }
        let registered = {
            let m = self.meta.lock().unwrap();
            m.brokers.contains_key(&node) || !m.removed.contains(&node)
        };
        if registered || token.is_some() {
            // Don't forward a stale removal to a new controller after losing the lock.
            let cmd = Cmd::RemoveBroker { node };
            self.check_level(&cmd)?;
            self.controller_write(cmd).await.map_err(|e| (REQUEST_TIMED_OUT, e.to_string()))??;
        }
        let id = BTreeSet::from([node as u64]);
        if voters.contains(&node) {
            self.membership(openraft::ChangeMembers::RemoveVoters(id), false).await?;
        } else if learners.contains(&node) {
            self.membership(openraft::ChangeMembers::RemoveNodes(id), false).await?;
        }
        self.sessions.lock().unwrap().levels.remove(&node);
        Ok(())
    }

    /// `vayu cluster recover`: brokers lost for good. Each must be fenced (it missed its heartbeats
    /// for a whole session) and unheard of in this term; the voters left need a live majority
    /// (for openraft's joint consensus the old configuration needs one too, which the same
    /// count gives). Then `Cmd::Recover` replaces their replicas and removes them, and they
    /// leave the quorum. Like Redpanda's `rpk cluster partitions unsafe-recover`, losing
    /// acknowledged records is possible and is the operator's decision. Safe to repeat.
    async fn recover(self: &Arc<Self>, dead: Vec<i32>) -> Reply {
        let cmd = Cmd::Recover { dead: dead.clone() };
        self.check_level(&cmd)?;
        if dead.contains(&self.me) {
            return Err((INVALID_REQUEST, format!("node {} is the controller, so it is alive", self.me)));
        }
        let now = Instant::now();
        let heard = self.sessions.lock().unwrap().seen.clone();
        if let Some(d) = dead.iter().find(|d| heard.get(d).is_some_and(|t| now - *t < SESSION_TIMEOUT)) {
            return Err((
                INVALID_REQUEST,
                format!("node {d} sent a heartbeat within {SESSION_TIMEOUT:?}: it is alive"),
            ));
        }
        let (voters, learners) = self.members();
        let ids = |set: &BTreeSet<i32>| -> BTreeSet<u64> {
            dead.iter().filter(|d| set.contains(d)).map(|d| *d as u64).collect()
        };
        let (leaving, watching) = (ids(&voters), ids(&learners));
        if !leaving.is_empty() {
            self.check_majority_without(&dead).await?;
        }
        let removed = {
            let m = self.meta.lock().unwrap();
            dead.iter().all(|d| m.removed.contains(d) && !m.brokers.contains_key(d))
        };
        if !removed {
            self.controller_write(cmd).await.map_err(|e| (REQUEST_TIMED_OUT, e.to_string()))??;
        }
        if !leaving.is_empty() {
            self.membership(openraft::ChangeMembers::RemoveVoters(leaving), false).await?;
        }
        if !watching.is_empty() {
            self.membership(openraft::ChangeMembers::RemoveNodes(watching), false).await?;
        }
        let mut sessions = self.sessions.lock().unwrap();
        for d in &dead {
            sessions.levels.remove(d);
        }
        Ok(())
    }

    /// One openraft membership change, retried while an earlier one is still committing.
    /// `retain`: voters removed stay as learners.
    async fn membership(&self, edit: openraft::ChangeMembers<u64, BasicNode>, retain: bool) -> Reply {
        use openraft::errors::{ChangeMembershipError as E, ClientWriteError, RaftError};
        let deadline = Instant::now() + PROPOSE_TIMEOUT;
        loop {
            match self.raft.change_membership(edit.clone(), retain).await {
                Ok(_) => return Ok(()),
                Err(RaftError::APIError(ClientWriteError::ChangeMembershipError(
                    E::InProgress(_) | E::UncommittedLeaderLog(_),
                ))) if Instant::now() < deadline => tokio::time::sleep(Duration::from_millis(200)).await,
                Err(e) => return Err((lost_leadership(&e), format!("membership change: {e}"))),
            }
        }
    }

    /// DescribeQuorum as this node sees it; only the controller knows the voters' log ends.
    pub fn quorum(&self) -> Quorum {
        let m = self.raft.metrics().borrow_watched().clone();
        let matched = |id: i32| -> i64 {
            if id == self.me {
                return m.last_log_index.map_or(-1, |i| i as i64);
            }
            m.replication.as_ref().and_then(|r| r.get(&(id as u64)).cloned().flatten()).map_or(-1, |l| l.index as i64)
        };
        let (voters, learners) = self.members();
        let list = |ids: BTreeSet<i32>| -> Vec<(i32, String, i64)> {
            ids.into_iter().map(|id| (id, self.addr_of(id).unwrap_or_default(), matched(id))).collect()
        };
        Quorum {
            leader: m.current_leader.map_or(-1, |l| l as i32),
            term: m.current_term,
            committed: m.cluster_committed.map_or(-1, |c| c.index as i64),
            voters: list(voters),
            learners: list(learners),
        }
    }

    /// The controller's quorum view (asked over the internal port when it is another node).
    pub async fn controller_quorum(&self) -> Quorum {
        if let Some(l) = self.controller().filter(|l| *l != self.me)
            && let Some(addr) = self.addr_of(l)
            && let Ok(out) = rpc::Conn::new(addr).call(rpc::QUORUM, b"", Duration::from_secs(5)).await
            && let Ok(q) = serde_json::from_slice(&out)
        {
            return q;
        }
        self.quorum()
    }

    /// Controller duty: give partitions back to their preferred leader (Kafka's auto leader
    /// rebalance). As the ZooKeeper-era controller, only for brokers whose share of preferred
    /// partitions led elsewhere is above leader.imbalance.per.broker.percentage (KRaft dropped
    /// the threshold and moves every one). Skips partitions being reassigned.
    // Limit: counts partitions, not bytes or load; weigh by traffic if leaders of hot partitions pile up.
    async fn rebalance_leaders(&self) {
        let m = self.meta();
        if m.version < 1 {
            return;
        }
        let live: BTreeSet<i32> = m.eligible().into_iter().collect();
        let mut per_broker: BTreeMap<i32, (usize, Vec<(String, i32)>)> = BTreeMap::new();
        for (name, t) in &m.topics {
            for (i, p) in t.parts.iter().enumerate() {
                let Some(&pref) = p.replicas.first() else { continue }; // an S3 topic
                let e = per_broker.entry(pref).or_default();
                e.0 += 1;
                if p.leader != pref && !p.reassigning() && p.isr.contains(&pref) && live.contains(&pref) {
                    e.1.push((name.clone(), i as i32));
                }
            }
        }
        for (broker, (total, moves)) in per_broker {
            if moves.is_empty() || moves.len() * 100 <= total * self.rebalance.imbalance_pct as usize {
                continue;
            }
            tracing::info!(
                "controller: broker {broker} leads {} of its {total} preferred partitions less; rebalancing",
                moves.len()
            );
            for (topic, partition) in moves {
                if let Err((code, msg)) =
                    self.propose(Cmd::Elect { topic, partition, election: Election::Preferred }).await
                {
                    tracing::debug!("preferred leader election: {code} {msg}");
                }
            }
        }
    }
}

impl Cluster {
    /// Controller duty with an extension that orders replicas (ext.rs `leader_order`, e.g.
    /// leaders kept in chosen racks): each partition of a topic with extension configs gets its
    /// replicas in that order through a reassignment that moves no data, then its first replica
    /// as leader. Leader balancing and failover then follow the new order.
    async fn order_leaders(&self) {
        let Some(e) = crate::ext::get() else { return };
        let m = self.meta();
        if m.version < 1 {
            return;
        }
        let racks = self.racks();
        let rack = |b: i32| racks.get(&b).cloned();
        for (name, t) in &m.topics {
            let Some(configs) = crate::ext::configs_of(&t.configs) else { continue };
            for (i, p) in t.parts.iter().enumerate() {
                let Some(order) = e.leader_order(&configs, &p.replicas, &rack) else { continue };
                let mut same = order.clone();
                same.sort();
                let mut had = p.replicas.clone();
                had.sort();
                if p.reassigning() || same != had {
                    continue; // only ever a new order of the same replicas
                }
                let (topic, partition) = (name.clone(), i as i32);
                if order != p.replicas {
                    let cmd = Cmd::Reassign {
                        topic: topic.clone(),
                        partition,
                        target: Some(order.clone()),
                        allow_rf_change: false,
                        drain: None,
                    };
                    if let Err((code, msg)) = self.propose(cmd).await {
                        tracing::debug!("leader order of {topic}-{partition}: {code} {msg}");
                        continue;
                    }
                }
                if p.leader != order[0]
                    && p.isr.contains(&order[0])
                    && let Err((code, msg)) =
                        self.propose(Cmd::Elect { topic, partition, election: Election::Preferred }).await
                {
                    tracing::debug!("preferred leader election: {code} {msg}");
                }
            }
        }
    }

    /// Controller duty, `--auto-repair-after-secs` (Redpanda's partition_autobalancing_mode
    /// continuous with partition_autobalancing_node_availability_timeout_sec; Kafka needs Cruise
    /// Control): a broker fenced for that long is replaced in every partition it holds, through
    /// an ordinary reassignment, so each partition gets back to its replication factor. The
    /// replacement is a live broker the partition doesn't use, preferring one in a rack the other
    /// replicas don't cover, then the one holding the fewest replicas. Skips partitions without
    /// a leader (nothing to copy from) or already moving, and starts at most `MAX_REPAIRS` moves
    /// at a time.
    async fn repair(&self, after: Duration) {
        let m = self.meta();
        if m.version < 1 {
            return;
        }
        let now = Instant::now();
        let dead: Vec<i32> = {
            let mut since = self.down_since.lock().unwrap();
            since.retain(|b, _| m.maintenance != Some(*b) && m.brokers.get(b).is_some_and(|x| x.fenced));
            for (b, x) in &m.brokers {
                if x.fenced && m.maintenance != Some(*b) {
                    since.entry(*b).or_insert(now);
                }
            }
            since.iter().filter(|(_, t)| now.duration_since(**t) >= after).map(|(b, _)| *b).collect()
        };
        if dead.is_empty() {
            return;
        }
        let live = m.eligible();
        let mut load: BTreeMap<i32, usize> = live.iter().map(|b| (*b, 0)).collect();
        let mut moving = 0;
        for t in m.topics.values() {
            for p in &t.parts {
                moving += usize::from(p.reassigning());
                for r in &p.replicas {
                    *load.entry(*r).or_default() += 1;
                }
            }
        }
        for (name, t) in &m.topics {
            for (i, p) in t.parts.iter().enumerate() {
                if moving >= MAX_REPAIRS {
                    return;
                }
                let Some(at) = p.replicas.iter().position(|r| dead.contains(r)) else { continue };
                if p.reassigning() || p.leader == meta::NO_LEADER {
                    continue;
                }
                let racks: BTreeSet<Option<&str>> =
                    p.replicas.iter().filter(|r| !dead.contains(r)).map(|r| m.rack(*r)).collect();
                let Some(&to) = live
                    .iter()
                    .filter(|b| !p.replicas.contains(b))
                    .min_by_key(|b| (racks.contains(&m.rack(**b)), load[*b], **b))
                else {
                    continue; // no spare broker: nothing to do until one joins
                };
                let mut target = p.replicas.clone();
                target[at] = to;
                tracing::info!(
                    "controller: broker {} down for {after:?}; moving {name}-{i} from {:?} to {target:?}",
                    p.replicas[at],
                    p.replicas
                );
                let cmd = Cmd::Reassign {
                    topic: name.clone(),
                    partition: i as i32,
                    target: Some(target),
                    allow_rf_change: false,
                    drain: None,
                };
                match self.propose(cmd).await {
                    Ok(()) => {
                        moving += 1;
                        *load.entry(to).or_default() += 1;
                    }
                    Err((code, msg)) => tracing::warn!("auto-repair of {name}-{i}: {msg} ({code})"),
                }
            }
        }
    }
}

/// ReplicationQuotaManager as a token bucket: the rate in bytes/s, with up to one second of it
/// spent ahead. Only replicas outside the ISR are throttled (`shouldLeaderThrottle` /
/// `shouldFollowerThrottle`), so acks=all traffic never waits on it.
#[derive(Default)]
struct Throttle {
    /// Partitions throttled on this node, from the topic configs: as leader, as follower.
    leader: HashSet<(String, i32)>,
    follower: HashSet<(String, i32)>,
    leader_bucket: Bucket,
    follower_bucket: Bucket,
    // Separate from operator-managed Kafka quotas. Only fetching a new replica
    // of a partition moving off this node spends the drain's budget.
    drains: HashMap<i32, [Bucket; 2]>,
}

#[derive(Default)]
struct Bucket {
    /// Bytes/s; 0 = unlimited.
    rate: u64,
    tokens: f64,
    at: Option<Instant>,
}

impl Bucket {
    /// How long to wait before the next fetch (0 when under the rate).
    fn delay(&mut self, now: Instant) -> Duration {
        if self.rate == 0 {
            return Duration::ZERO;
        }
        let rate = self.rate as f64;
        let elapsed = self.at.map_or(1.0, |t| (now - t).as_secs_f64());
        self.tokens = (self.tokens + elapsed * rate).min(rate);
        self.at = Some(now);
        if self.tokens >= 0.0 { Duration::ZERO } else { Duration::from_secs_f64(-self.tokens / rate) }
    }

    fn record(&mut self, bytes: usize) {
        if self.rate > 0 {
            self.tokens -= bytes as f64;
        }
    }

    fn set_rate(&mut self, rate: u64) {
        if rate != self.rate {
            *self = Bucket { rate, tokens: rate as f64, at: None };
        }
    }
}

/// Partitions of `topic` a throttled-replicas config names for broker `me`: "*" is all of them.
fn throttled_parts(value: &str, me: i32, partitions: usize) -> Vec<i32> {
    if value.trim() == "*" {
        return (0..partitions as i32).collect();
    }
    value
        .split(',')
        .filter_map(|e| {
            let (p, b) = e.trim().split_once(':')?;
            (b.trim().parse::<i32>().ok()? == me).then_some(p.trim().parse().ok()?)
        })
        .collect()
}

impl Cluster {
    /// Refreshes the throttle settings from metadata (`reconcile` calls it).
    fn update_throttle(&self, m: &Meta) {
        let rate = |k: &str| m.broker_config(self.me, k).and_then(|v| v.trim().parse::<u64>().ok()).unwrap_or(0);
        let listed = |key: &str| -> HashSet<(String, i32)> {
            let mut out = HashSet::new();
            for (name, topic) in &m.topics {
                if let Some(v) = topic.configs.get(key) {
                    out.extend(throttled_parts(v, self.me, topic.parts.len()).into_iter().map(|p| (name.clone(), p)));
                }
            }
            out
        };
        let (leader, follower) = (listed(LEADER_REPLICAS), listed(FOLLOWER_REPLICAS));
        let mut t = self.throttle.lock().unwrap();
        t.drains.retain(|id, _| m.drains.contains_key(id));
        for (&node, d) in &m.drains {
            for bucket in t.drains.entry(node).or_default() {
                bucket.set_rate(d.rate);
            }
        }
        t.leader_bucket.set_rate(rate(LEADER_RATE));
        t.follower_bucket.set_rate(rate(FOLLOWER_RATE));
        (t.leader, t.follower) = (leader, follower);
    }

    /// ReplicationQuotaManager.shouldLeaderThrottle / shouldFollowerThrottle:
    /// never delay an ISR member. Charge the same buckets when the fetch completes.
    fn throttle(&self, leader_side: bool, topic: &str, p: i32, replica: i32) -> Option<(Duration, usize, Option<i32>)> {
        let drain = {
            let m = self.meta.lock().unwrap();
            let part = m.topics.get(topic)?.parts.get(p as usize)?;
            if part.isr.contains(&replica) {
                return None;
            }
            part.removing.iter().copied().find(|id| m.drains.contains_key(id))
        };
        let mut t = self.throttle.lock().unwrap();
        let key = (topic.to_string(), p);
        let listed = if leader_side { t.leader.contains(&key) } else { t.follower.contains(&key) };
        let mut delay = Duration::ZERO;
        let mut cap = FETCH_MAX_BYTES;
        let mut active = false;
        let mut apply = |bucket: &mut Bucket| {
            if bucket.rate > 0 {
                active = true;
                delay = delay.max(bucket.delay(Instant::now()));
                cap = cap.min((bucket.rate as usize).max(64 << 10));
            }
        };
        if listed {
            apply(if leader_side { &mut t.leader_bucket } else { &mut t.follower_bucket });
        }
        if let Some(buckets) = drain.and_then(|id| t.drains.get_mut(&id)) {
            apply(&mut buckets[usize::from(leader_side)]);
        }
        active.then_some((delay, cap, drain))
    }

    fn throttled_bytes(&self, leader_side: bool, topic: &str, p: i32, drain: Option<i32>, bytes: usize) {
        let mut t = self.throttle.lock().unwrap();
        let key = (topic.to_string(), p);
        if leader_side && t.leader.contains(&key) {
            t.leader_bucket.record(bytes);
        }
        if !leader_side && t.follower.contains(&key) {
            t.follower_bucket.record(bytes);
        }
        if let Some(buckets) = drain.and_then(|id| t.drains.get_mut(&id)) {
            buckets[usize::from(leader_side)].record(bytes);
        }
    }
}

/// Starts the internal listener and the background tasks: heartbeats, the controller's session
/// checks, metadata reconciliation (with one fetcher per followed partition) and ISR updates.
/// `clean`: the last run of this node shut down cleanly (`data::take_clean_shutdown`).
pub fn run(b: Arc<Broker>, listener: tokio::net::TcpListener, sec: Arc<crate::auth::Security>, clean: bool) {
    let c = b.cluster.clone().expect("invariant: run is only called in cluster mode");

    // This node's rack (or none) and client endpoints into the metadata, as Kafka's broker
    // registration carries them.
    // ponytail: replaces the node's whole dynamic config map, so a throttle changed in the same
    // second can be lost; it runs once per start.
    let (c2, b2) = (c.clone(), b.clone());
    tokio::spawn(async move {
        let endpoints = Some(b2.advertised_listeners());
        loop {
            // SetBrokerConfigs needs level 1, finalized soon after a new cluster forms.
            if c2.caught_up() && c2.meta().version >= 1 {
                let m = c2.meta();
                let mut configs = m.broker_configs.get(&c2.me).cloned().unwrap_or_default();
                let want = [(meta::RACK, c2.rack.get().cloned()), (meta::ADVERTISED_LISTENERS, endpoints.clone())];
                if want.iter().all(|(k, v)| configs.get(*k) == v.as_ref()) {
                    return;
                }
                for (k, v) in &want {
                    match v {
                        Some(v) => drop(configs.insert(k.to_string(), v.clone())),
                        None => drop(configs.remove(*k)),
                    }
                }
                match c2.propose(Cmd::SetBrokerConfigs { broker: c2.me, configs }).await {
                    Ok(()) => tracing::info!(
                        "cluster: broker rack {}, endpoints {}",
                        want[0].1.as_deref().unwrap_or("(none)"),
                        want[1].1.as_deref().unwrap_or("(none)")
                    ),
                    Err((code, msg)) => {
                        tracing::warn!("cluster: recording the broker rack and endpoints: {msg} ({code}); retrying")
                    }
                }
            }
            tokio::time::sleep(Duration::from_secs(1)).await;
        }
    });

    // Users and ACLs: merge this node's pre-cluster files once, then follow the metadata.
    sec.attach(c.clone());
    let (c2, sec_fwd) = (c.clone(), sec.clone());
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
    let (b2, c2, sec2) = (b.clone(), c.clone(), sec_fwd);
    tokio::spawn(async move {
        let res = rpc::serve(listener, move |kind, body| {
            let (b, c, sec) = (b2.clone(), c2.clone(), sec2.clone());
            async move {
                match kind {
                    rpc::FORWARD => forwarded(&b, sec, body).await,
                    _ => handle(&b, &c, kind, body).await,
                }
            }
        })
        .await;
        if let Err(e) = res {
            tracing::error!("cluster listener stopped: {e}");
        }
    });

    // Heartbeats to the controller. After an unclean shutdown, only once it is reported; until
    // then this node proposes no ISR change either (Kafka: no AlterPartition before registering).
    let reported = Arc::new(std::sync::atomic::AtomicBool::new(clean));
    let (host, port, c2, reported2) = (b.host.clone(), b.port, c.clone(), reported.clone());
    tokio::spawn(async move {
        let mut conns: HashMap<i32, rpc::Conn> = HashMap::new();
        let body = serde_json::to_vec(&(c2.me, &host, port, LEVEL)).expect("invariant: serializes");
        let legacy = serde_json::to_vec(&(c2.me, &host, port)).expect("invariant: serializes");
        if !clean {
            c2.report_unclean_shutdown().await;
            reported2.store(true, std::sync::atomic::Ordering::SeqCst);
        }
        loop {
            if c2.stopping.load(std::sync::atomic::Ordering::SeqCst) {
                return;
            }
            let generation = c2.lease_generation();
            let sent = tokio::time::Instant::now();
            let ack = match c2.controller().filter(|_| c2.caught_up()) {
                Some(l) if l == c2.me => c2.on_heartbeat(c2.me, host.clone(), port, LEVEL).await,
                Some(l) => match c2.addr_of(l) {
                    Some(addr) => {
                        let conn = conns.entry(l).or_insert_with(|| rpc::Conn::new(addr));
                        match conn.call(rpc::LEASE_HEARTBEAT, &body, HEARTBEAT_EVERY * 2).await {
                            Ok(out) => serde_json::from_slice(&out).ok().flatten(),
                            Err(_) if !c2.meta.lock().unwrap().leases_enabled() => {
                                // Legacy controllers can track liveness but cannot grant a safe lease.
                                if conn.call(rpc::HEARTBEAT_LEVEL, &body, HEARTBEAT_EVERY * 2).await.is_err() {
                                    let _ = conn.call(rpc::HEARTBEAT, &legacy, HEARTBEAT_EVERY * 2).await;
                                }
                                None
                            }
                            Err(_) => None,
                        }
                    }
                    None => None,
                },
                None => None,
            };
            c2.renew(generation, sent, ack);
            tokio::time::sleep(HEARTBEAT_EVERY).await;
        }
    });

    // Controller: session expiry.
    let c2 = c.clone();
    tokio::spawn(async move {
        loop {
            c2.check_sessions().await;
            tokio::time::sleep(Duration::from_millis(250)).await;
        }
    });

    // Controller: auto-repair of partitions on a broker that stays down.
    if let Some(after) = c.rebalance.repair_after {
        let c2 = c.clone();
        tokio::spawn(async move {
            loop {
                tokio::time::sleep(Duration::from_secs(5)).await;
                if c2.controller() == Some(c2.me) {
                    c2.repair(after).await;
                } else {
                    c2.down_since.lock().unwrap().clear();
                }
            }
        });
    }

    // Controller: replica order an extension asks for (ext.rs).
    if crate::ext::get().is_some() {
        let c2 = c.clone();
        tokio::spawn(async move {
            loop {
                tokio::time::sleep(Duration::from_secs(10)).await;
                if c2.controller() == Some(c2.me) {
                    c2.order_leaders().await;
                }
            }
        });
    }

    // Controller: preferred-leader rebalancing.
    let c2 = c.clone();
    if c.rebalance.enable {
        tokio::spawn(async move {
            loop {
                tokio::time::sleep(c2.rebalance.interval).await;
                if c2.controller() == Some(c2.me) {
                    c2.rebalance_leaders().await;
                }
            }
        });
    }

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

    // Replicas on a failed or missing data dir go offline in the metadata, so leadership moves.
    let (b2, c2) = (b.clone(), c.clone());
    tokio::spawn(async move {
        let mut warned = HashSet::new();
        loop {
            report_replica_dirs(&b2, &c2, &mut warned).await;
            let _ = tokio::time::timeout(Duration::from_secs(1), crate::data::disk::DIR_FAILED.notified()).await;
        }
    });

    // Consumer groups: a group's records go to its partition of __consumer_offsets; the leader of
    // each partition loads it and coordinates its groups.
    b.groups.set_sink(sink(&b, OFFSETS_TOPIC));
    let (b2, c2) = (b.clone(), c.clone());
    tokio::spawn(async move {
        // The topics (name -> id) whose offsets the loaded partitions were last cleaned against.
        let mut cleaned: Option<HashMap<String, Uuid>> = None;
        loop {
            let n = c2.topic_info(OFFSETS_TOPIC).map_or(0, |(_, n)| n);
            b2.groups.set_partitions(n);
            for p in 0..n {
                match b2.store.replica_role(OFFSETS_TOPIC, p) {
                    Some((Role::Leader, e)) if b2.groups.loaded_epoch(p) != Some(e) => {
                        match load_frames(&b2, OFFSETS_TOPIC, p) {
                            Ok(frames) => {
                                b2.groups.load(p, &frames, e);
                                cleaned = None;
                            }
                            Err(code) => {
                                tracing::warn!(
                                    "loading groups from {OFFSETS_TOPIC}-{p} in epoch {e} failed: error {code}"
                                )
                            }
                        }
                    }
                    Some((Role::Leader, _)) => {}
                    _ => b2.groups.unload(p),
                }
            }
            // Deleted topics: their committed offsets go too (admin::delete_topic on one node).
            let live: HashMap<String, Uuid> = c2.meta().topics.iter().map(|(n, t)| (n.clone(), t.id)).collect();
            // An image that hasn't caught up would make every topic look deleted.
            if c2.caught_up() && cleaned.as_ref() != Some(&live) {
                match b2.groups.drop_deleted_topics(&live).await {
                    Ok(()) => cleaned = Some(live),
                    Err(e) => tracing::warn!("dropping offsets of deleted topics: {e}; retrying"),
                }
            }
            tokio::time::sleep(Duration::from_millis(250)).await;
        }
    });

    // Leaders: propose ISR changes; everyone: save high watermarks.
    let (b2, c2) = (b.clone(), c.clone());
    tokio::spawn(async move {
        let mut last_save = Instant::now();
        // Like Kafka's AlterPartitionManager: at most one ISR change in flight per partition, so a
        // slow controller (thousands of partitions changing at once) never gets the same change
        // again every ALTER_RETRY while the first one is still queued.
        let in_flight: Arc<Mutex<HashSet<(String, i32)>>> = Arc::default();
        loop {
            let proposals =
                if reported.load(std::sync::atomic::Ordering::SeqCst) { b2.store.isr_proposals() } else { vec![] };
            let proposals: Vec<_> = {
                let mut in_flight = in_flight.lock().unwrap();
                proposals.into_iter().filter(|(t, p, ..)| in_flight.insert((t.clone(), *p))).collect()
            };
            // Level 14: every change of this tick in one command (Kafka's AlterPartitionManager
            // sends a broker's pending changes in one request), not one controller write each.
            if !proposals.is_empty() && c2.meta.lock().unwrap().fetch_many() {
                let (b, c, in_flight) = (b2.clone(), c2.clone(), in_flight.clone());
                tokio::spawn(async move {
                    let items: Vec<meta::IsrChange> = proposals
                        .iter()
                        .map(|(topic, partition, leader_epoch, epoch, isr)| meta::IsrChange {
                            topic: topic.clone(),
                            partition: *partition,
                            leader_epoch: *leader_epoch,
                            epoch: *epoch,
                            isr: isr.clone(),
                        })
                        .collect();
                    tracing::info!("ISR changes: {} partitions, first {:?}", items.len(), items.first());
                    let result = c.propose(Cmd::AlterIsrMany { leader: c.me, items }).await;
                    {
                        let mut in_flight = in_flight.lock().unwrap();
                        for (t, p, ..) in &proposals {
                            in_flight.remove(&(t.clone(), *p));
                        }
                    }
                    let refused: Vec<(usize, i16)> = match result {
                        Ok(()) => vec![],
                        Err((meta::ISR_REFUSED, list)) => serde_json::from_str(&list).unwrap_or_default(),
                        Err((code, _)) => (0..proposals.len()).map(|i| (i, code)).collect(),
                    };
                    if !refused.is_empty() {
                        tracing::info!("ISR changes refused: {} of {}", refused.len(), proposals.len());
                    }
                    for (i, code) in refused {
                        if let Some((topic, partition, leader_epoch, epoch, isr)) = proposals.get(i) {
                            b.store.isr_refused(topic, *partition, *leader_epoch, *epoch, isr, code);
                        }
                    }
                });
                continue;
            }
            for (topic, partition, leader_epoch, epoch, isr) in proposals {
                let (b, c, in_flight) = (b2.clone(), c2.clone(), in_flight.clone());
                let cmd = Cmd::AlterIsr {
                    topic: topic.clone(),
                    partition,
                    leader: c.me,
                    leader_epoch,
                    epoch,
                    isr: isr.clone(),
                };
                tokio::spawn(async move {
                    tracing::info!("ISR change: {cmd}");
                    let result = c.propose(cmd).await;
                    in_flight.lock().unwrap().remove(&(topic.clone(), partition));
                    if let Err((code, msg)) = result {
                        tracing::info!("ISR change refused: {code} {msg}");
                        b.store.isr_refused(&topic, partition, leader_epoch, epoch, &isr, code);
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

impl Cluster {
    /// A vote request or append from a node this cluster removed and no longer counts as a
    /// member: an old voter restarted with its data after `recover` or `force-quorum`. Its
    /// term may be high, so without this it could depose the controller; it can't be elected
    /// or append either way. During remove-node the node stays a member until the membership
    /// change commits, so its messages are still taken.
    fn sent_by_removed(&self, body: &[u8]) -> bool {
        #[derive(serde::Deserialize)]
        struct Req {
            vote: Vote,
        }
        #[derive(serde::Deserialize)]
        struct Vote {
            leader_id: Leader,
        }
        #[derive(serde::Deserialize)]
        struct Leader {
            node_id: u64,
        }
        let Ok(r) = serde_json::from_slice::<Req>(body) else { return false };
        let node = r.vote.leader_id.node_id as i32;
        let (voters, learners) = self.members();
        !voters.contains(&node) && !learners.contains(&node) && self.meta.lock().unwrap().removed.contains(&node)
    }
}

/// Internal RPC dispatch.
async fn handle(b: &Arc<Broker>, c: &Arc<Cluster>, kind: u8, body: Vec<u8>) -> io::Result<Vec<u8>> {
    Ok(match kind {
        rpc::RAFT_APPEND | rpc::RAFT_VOTE | rpc::RAFT_PRE_VOTE | rpc::RAFT_SNAPSHOT | rpc::RAFT_TRANSFER
            if !c.admitted.load(std::sync::atomic::Ordering::SeqCst) =>
        {
            return Err(io::Error::other("not admitted to the quorum yet"));
        }
        rpc::RAFT_APPEND | rpc::RAFT_VOTE | rpc::RAFT_PRE_VOTE if c.sent_by_removed(&body) => {
            return Err(io::Error::other(
                "this node was removed from the cluster (vayu cluster recover or remove-node): \
                 stop it, empty its data dir and add it again with --join and vayu cluster add-node",
            ));
        }
        rpc::RAFT_APPEND => {
            let req = serde_json::from_slice(&body).map_err(io::Error::other)?;
            json(&c.raft.append_entries(req).await.map(raft::AppendReply::from))
        }
        rpc::RAFT_VOTE => json(&c.raft.vote(serde_json::from_slice(&body).map_err(io::Error::other)?).await),
        rpc::RAFT_PRE_VOTE => json(&c.raft.pre_vote(serde_json::from_slice(&body).map_err(io::Error::other)?).await),
        rpc::RAFT_TRANSFER => json(
            &c.raft
                .handle_transfer_leader(serde_json::from_slice(&body).map_err(io::Error::other)?)
                .await
                .map_err(openraft::errors::RaftError::<raft::TypeConfig>::Fatal),
        ),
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
            let r: Result<Reply, String> = if let Err(e) = c.check_level(&cmd) {
                Ok(Err(e))
            } else if c.controller() == Some(c.me) {
                c.controller_write(cmd).await.map_err(|e| e.to_string())
            } else {
                Err("not the controller".into())
            };
            json(&r)
        }
        rpc::HEARTBEAT => {
            let (node, host, port): (i32, String, i32) = serde_json::from_slice(&body).map_err(io::Error::other)?;
            json(&c.on_heartbeat(node, host, port, 0).await.is_some())
        }
        rpc::TXN => crate::txn::handle_rpc(b, &body).await?,
        rpc::RESIGN => {
            c.resign();
            json(&c.me)
        }
        rpc::LEASE_HEARTBEAT | rpc::HEARTBEAT_LEVEL => {
            let (node, host, port, level): (i32, String, i32, u32) =
                serde_json::from_slice(&body).map_err(io::Error::other)?;
            // Only the lease RPC can carry a grant back to this broker.
            let level = if kind == rpc::LEASE_HEARTBEAT { level } else { level.min(meta::LEASE_LEVEL - 1) };
            let ack = c.on_heartbeat(node, host, port, level).await;
            if kind == rpc::LEASE_HEARTBEAT { json(&ack) } else { json(&ack.is_some()) }
        }
        rpc::NODE_INFO => {
            let m = c.raft.metrics().borrow_watched().clone();
            let fresh = m.last_log_index.is_none() && m.current_leader.is_none();
            let knows = serde_json::from_slice::<i32>(&body).is_ok_and(|a| {
                let meta = c.meta.lock().unwrap();
                meta.brokers.contains_key(&a) || meta.removed.contains(&a)
            });
            json(&(c.me, LEVEL, fresh, knows))
        }
        rpc::SHUTDOWN => {
            let node: i32 = serde_json::from_slice(&body).map_err(io::Error::other)?;
            let r: Result<Reply, String> = if c.controller() == Some(c.me) {
                c.fence_stopping(node).await.map_err(|e| e.to_string())
            } else {
                Err("not the controller".into())
            };
            json(&r)
        }
        rpc::ADMIT => {
            c.admitted.store(true, std::sync::atomic::Ordering::SeqCst);
            tracing::info!("cluster: admitted by the controller; joining the quorum");
            json(&true)
        }
        rpc::MEMBERSHIP => {
            let ch: Change = serde_json::from_slice(&body).map_err(io::Error::other)?;
            if matches!(ch, Change::Drain { .. }) {
                // A follower must see the marker and all moves preceding it before
                // answering ListPartitionReassignments on the same Kafka connection.
                let result = match c.run_change(ch).await {
                    Ok(()) => c
                        .raft
                        .ensure_linearizable(openraft::ReadPolicy::ReadIndex)
                        .await
                        .map(|read| read.index())
                        .map_err(|e| (REQUEST_TIMED_OUT, e.to_string())),
                    Err(e) => Err(e),
                };
                return Ok(json(&result));
            }
            let r: Result<Reply, String> = if c.controller() == Some(c.me) {
                Ok(c.run_change(ch).await)
            } else {
                Err("not the controller".into())
            };
            json(&r)
        }
        rpc::QUORUM => json(&c.quorum()),
        rpc::FETCH => {
            let mut f: ReplicaFetch = serde_json::from_slice(&body).map_err(io::Error::other)?;
            let throttled = c.throttle(true, &f.topic, f.partition, f.replica);
            if let Some((delay, cap, _)) = throttled {
                tokio::time::sleep(delay.min(FETCH_WAIT * 4)).await;
                f.max_bytes = f.max_bytes.min(cap);
            }
            let r = b.store.serve_replica_fetch(&f, FETCH_WAIT).await;
            if let Some((_, _, drain)) = throttled {
                c.throttled_bytes(true, &f.topic, f.partition, drain, r.records.len());
            }
            let head = serde_json::to_vec(&r).map_err(io::Error::other)?;
            let mut out = Vec::with_capacity(4 + head.len() + r.records.len());
            out.extend((head.len() as u32).to_be_bytes());
            out.extend(head);
            out.extend_from_slice(&r.records);
            out
        }
        rpc::FETCH_MANY => {
            let fs: Vec<ReplicaFetch> = serde_json::from_slice(&body).map_err(io::Error::other)?;
            // A throttled replica's partition sends nothing until its bucket allows (`throttle`).
            let throttled: Vec<_> = fs.iter().map(|f| c.throttle(true, &f.topic, f.partition, f.replica)).collect();
            let caps: Vec<usize> = throttled
                .iter()
                .map(|t| t.map_or(FETCH_MAX_BYTES, |(delay, cap, _)| if delay.is_zero() { cap } else { 0 }))
                .collect();
            let rs = b.store.serve_replica_fetches(&fs, &caps, FETCH_WAIT, FETCH_MAX_BYTES).await;
            for ((f, t), r) in fs.iter().zip(&throttled).zip(&rs) {
                if let Some((_, _, drain)) = t {
                    c.throttled_bytes(true, &f.topic, f.partition, *drain, r.records.len());
                }
            }
            let head = serde_json::to_vec(&rs.iter().map(|r| (r, r.records.len())).collect::<Vec<_>>())
                .map_err(io::Error::other)?;
            let mut out = Vec::with_capacity(4 + head.len() + rs.iter().map(|r| r.records.len()).sum::<usize>());
            out.extend((head.len() as u32).to_be_bytes());
            out.extend(head);
            for r in &rs {
                out.extend_from_slice(&r.records);
            }
            out
        }
        rpc::AUDIT => {
            crate::audit::receive(b, body).await.map_err(io::Error::other)?;
            Vec::new()
        }
        rpc::SHARE => crate::share::serve_rpc(b, &body).await?,
        rpc::SCHEDULE => crate::schedule::serve_rpc(b, &body).await?,
        rpc::SCHEDULE_METADATA => {
            let (p, dests): (i32, Vec<(&str, i32)>) = serde_json::from_slice(&body).map_err(io::Error::other)?;
            json(&c.read_schedule_metadata(p, &dests).await.map_err(io::Error::other)?)
        }
        rpc::LAG_ENDS => {
            let b = b.clone();
            tokio::task::spawn_blocking(move || crate::metrics::serve_lag_ends(&b, &body)).await??
        }
        k => return Err(io::Error::other(format!("unknown internal request kind {k}"))),
    })
}

#[derive(serde::Serialize, serde::Deserialize)]
pub struct ForwardHeader {
    pub principal: String,
    /// The client's address, for host-based ACLs (EnvelopeRequest.client_host_address). Absent
    /// from 0.4 nodes and the console: 127.0.0.1, as before.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub host: Option<std::net::IpAddr>,
}

/// rpc::FORWARD: run one Kafka request as `principal`, as the client listener would.
async fn forwarded(b: &Arc<Broker>, sec: Arc<crate::auth::Security>, body: Vec<u8>) -> io::Result<Vec<u8>> {
    let n = body.get(..4).map_or(usize::MAX, |h| u32::from_be_bytes([h[0], h[1], h[2], h[3]]) as usize);
    let head = body.get(4..4usize.saturating_add(n)).ok_or_else(|| io::Error::other("short forward header"))?;
    let h: ForwardHeader = serde_json::from_slice(head).map_err(io::Error::other)?;
    let frame = bytes::Bytes::from(body).slice(4 + n..);
    let host = h.host.unwrap_or(std::net::Ipv4Addr::LOCALHOST.into());
    let sess = crate::auth::Session::new(sec, h.principal, host, 0, false);
    let reply = crate::server::handle(b, &sess, crate::share::next_conn_id(), frame).await.map_err(io::Error::other)?;
    reply.await.and_then(|frame| frame.forwarded(b)).map_err(io::Error::other)
}

/// A Kafka-protocol connection to node `id` that runs every request there as `principal`, over
/// the internal port (rpc::FORWARD): what `client::Conn` speaks, without a client listener or
/// credentials. One request at a time, like the console's use of a connection. `host`: the
/// client's address, which host-based ACLs see there.
pub async fn forward_conn(
    c: &Cluster,
    id: i32,
    principal: &str,
    host: Option<std::net::IpAddr>,
) -> anyhow::Result<crate::client::Conn> {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    let addr = c.addr_of(id).ok_or_else(|| anyhow::anyhow!("no internal address for node {id}"))?;
    let head = serde_json::to_vec(&ForwardHeader { principal: principal.to_string(), host })?;
    let (ours, theirs) = tokio::io::duplex(1 << 16);
    let (mut rd, mut wr) = tokio::io::split(ours);
    tokio::spawn(async move {
        let mut conn = rpc::Conn::new(addr);
        loop {
            let Ok(len) = rd.read_u32().await else { return }; // the client side was dropped
            let mut body = Vec::with_capacity(4 + head.len() + len as usize);
            body.extend((head.len() as u32).to_be_bytes());
            body.extend(&head);
            body.resize(body.len() + len as usize, 0);
            let at = body.len() - len as usize;
            if rd.read_exact(&mut body[at..]).await.is_err() {
                return;
            }
            // An error ends the stream: the client sees EOF, drops the connection and reconnects.
            let Ok(reply) = conn.call(rpc::FORWARD, &body, Duration::from_secs(40)).await else { return };
            if wr.write_all(&reply).await.is_err() || wr.flush().await.is_err() {
                return;
            }
        }
    });
    let (crd, cwr) = tokio::io::split(theirs);
    crate::client::Conn::over(Box::new(crd), Box::new(cwr), &crate::client::Security::default(), &format!("node {id}"))
        .await
}

fn json<T: serde::Serialize>(v: &T) -> Vec<u8> {
    serde_json::to_vec(v).expect("invariant: replies serialize")
}

fn metrics_current(age: Duration, applied: u64, committed: u64, revision: u64, current: u64) -> bool {
    age < SESSION_TIMEOUT && applied >= committed && revision == current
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
    let revision = *c.changed.borrow();
    let m = Arc::new(c.meta());
    *c.metrics_image.lock().unwrap() = Some((revision, m.clone()));
    c.update_throttle(&m);
    b.store.set_ineligible_replicas(m.brokers.iter().filter(|(_, b)| b.fenced).map(|(id, _)| *id).collect());
    let mut followed: HashMap<i32, usize> = HashMap::new();
    for p in m.topics.values().flat_map(|t| &t.parts) {
        if p.leader != c.me && p.leader != meta::NO_LEADER && p.replicas.contains(&c.me) {
            *followed.entry(p.leader).or_default() += 1;
        }
    }
    *c.followed.lock().unwrap() = followed;
    for (name, t) in &m.topics {
        // One topic failing (a disk error, a bad config) must not keep every topic after it
        // from being followed: report it and go on (retried on the next pass).
        if let Err(e) = reconcile_topic(b, c, &m, name, t, fetchers) {
            tracing::error!("cluster: applying metadata for {name}: {e:#}");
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

fn reconcile_topic(
    b: &Arc<Broker>,
    c: &Arc<Cluster>,
    m: &Meta,
    name: &String,
    t: &meta::Topic,
    fetchers: &mut HashMap<(String, i32), tokio::task::JoinHandle<()>>,
) -> Result<()> {
    {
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
                return Ok(()); // created on the next pass
            }
            // A local topic the metadata does not know (yet): leave it alone, serve nothing.
            Some(_) => return Ok(()),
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
                adding: p.adding.len(),
            };
            // Remote segments before the role: a new leader's tiering pass then sees every
            // segment committed before its election (remote.rs).
            b.store.set_remote_log(name, i as i32, &p.remote);
            b.store.set_replica_state(name, i as i32, c.me, &st)?;
            // A reassignment moved this replica away: its data goes (Kafka's StopReplica with
            // delete), so a later reassignment back starts clean.
            if !p.replicas.contains(&c.me) && b.store.drop_replica_data(name, i as i32)? {
                tracing::info!("cluster: {name}-{i}: no longer a replica here; local data removed");
            }
            let key = (name.clone(), i as i32);
            if matches!(role, Role::Follower(_)) && fetchers.get(&key).is_none_or(|h| h.is_finished()) {
                fetchers.insert(key.clone(), tokio::spawn(follow(b.clone(), c.clone(), key.0, key.1, t.id)));
            }
        }
    }
    Ok(())
}

/// This node's replicas whose log is on a failed or missing data dir are reported offline, and
/// back once the log serves again (Kafka: OfflineLogDirs in the broker heartbeat,
/// ReplicationControlManager.handleDirectoriesOffline; AssignReplicasToDirs when it is back). A log
/// lost with its dir is recreated empty only while no dir is offline (LogManager.createLog) and
/// another replica holds the data: this node is out of the ISR and the partition has a leader.
/// As the last ISR member it stays offline: its data may come back with the disk.
async fn report_replica_dirs(b: &Arc<Broker>, c: &Arc<Cluster>, warned: &mut HashSet<(String, i32)>) {
    // A stopping node takes its logs offline itself (Store::shutdown_cleanly): that is no
    // failed dir to report.
    if !c.caught_up() || c.stopping.load(std::sync::atomic::Ordering::SeqCst) {
        return;
    }
    let m = c.meta();
    let (mut offline, mut online) = (vec![], vec![]);
    let cmd_level = Cmd::ReplicaDirs { node: c.me, offline: vec![], online: vec![] }.level();
    let local: HashMap<(String, i32), bool> =
        b.store.offline_partitions().into_iter().map(|(t, p, missing)| ((t, p), missing)).collect();
    for (name, t) in &m.topics {
        if b.store.topic(name).is_none_or(|l| l.id != t.id) {
            continue;
        }
        for (i, p) in t.parts.iter().enumerate() {
            let key = (name.clone(), i as i32);
            let bad = local.get(&key).copied();
            let safe = !p.isr.contains(&c.me) && p.leader != NO_LEADER && p.offline.contains(&c.me);
            if bad == Some(true) && !b.store.dir_offline() && (!p.replicas.contains(&c.me) || safe) {
                match b.store.recreate(name, i as i32) {
                    Ok(_) => continue,
                    Err(e) => tracing::error!("cluster: {name}-{i}: recreating its log: {e}"),
                }
            }
            if !p.replicas.contains(&c.me) || m.version < cmd_level {
                continue;
            }
            match (bad, p.offline.contains(&c.me)) {
                (Some(_), false) => offline.push(key),
                (None, true) => online.push(key),
                (Some(true), true) if p.isr == [c.me] && warned.insert(key.clone()) => tracing::error!(
                    "cluster: {name}-{i}: its log is on no online data dir and this node is its last in-sync replica: it stays offline until the disk is back (or elect another replica: kafka-leader-election.sh --election-type unclean)"
                ),
                _ => {}
            }
        }
    }
    if offline.is_empty() && online.is_empty() {
        return;
    }
    tracing::warn!("cluster: replicas on an offline data dir: {offline:?}; back: {online:?}");
    if let Err((code, msg)) = c.propose(Cmd::ReplicaDirs { node: c.me, offline, online }).await {
        tracing::warn!("cluster: reporting data dir state: {msg} ({code}); retrying");
    }
}

/// Follower loop for one partition (ReplicaFetcherThread): fetch from the leader at our log
/// end, truncate when told the logs diverge, append + fsync, take the leader's high watermark.
/// Ends when this node stops following the partition.
async fn follow(b: Arc<Broker>, c: Arc<Cluster>, topic: String, p: i32, id: Uuid) {
    let mut conns: HashMap<i32, rpc::Conn> = HashMap::new();
    let pause = || tokio::time::sleep(Duration::from_millis(200));
    let mut alone = false; // fetch on our own once: the shared fetcher handed back an error
    loop {
        let Some((Role::Follower(leader), leader_epoch)) = b.store.replica_role(&topic, p) else { return };
        let Some((offset, last_epoch, log_start)) = b.store.follower_position(&topic, p) else { return };
        let Some(addr) = c.addr_of(leader) else { return };
        if b.store.disk_full(&topic, p) {
            pause().await; // never fill the disk mid-segment; fall behind instead
            continue;
        }
        let throttled = c.throttle(false, &topic, p, c.me);
        if throttled.is_none()
            && !std::mem::take(&mut alone)
            && c.followed.lock().unwrap().get(&leader).is_some_and(|n| *n >= FETCH_MANY_MIN)
            && c.meta.lock().unwrap().fetch_many()
        {
            conns.clear(); // its own connection is idle from now on
            alone = fetch_together(&b, &c, leader, (&topic, p, id, leader_epoch)).await;
            continue;
        }
        if let Some((delay, _, _)) = throttled {
            // Recheck long debts so cancelling a slow drain promptly releases the fetcher.
            if delay > FETCH_WAIT {
                tokio::time::sleep(FETCH_WAIT).await;
                continue;
            }
            tokio::time::sleep(delay).await;
        }
        let req = ReplicaFetch {
            topic: topic.clone(),
            partition: p,
            replica: c.me,
            leader_epoch,
            offset,
            last_epoch,
            max_bytes: throttled.map_or(FETCH_MAX_BYTES, |t| t.1),
            log_start,
        };
        let body = serde_json::to_vec(&req).expect("invariant: serializes");
        let conn = conns.entry(leader).or_insert_with(|| rpc::Conn::new(addr));
        // Like Kafka's ReplicaFetcherManager, stop fetching from the old leader when the
        // metadata changes. An outstanding fetch to a paused broker can otherwise delay ISR
        // replication on its replacement. Drop the interrupted connection with its unread reply.
        let result = tokio::select! {
            biased;
            _ = c.wait_for_leader_change(&topic, p, (id, leader, leader_epoch)) => {
                conns.remove(&leader);
                tracing::debug!("{topic}-{p}@{offset}: stopped fetch from node {leader} in epoch {leader_epoch}: leadership changed");
                if c.topic_info(&topic).is_none_or(|(current, _)| current != id) {
                    return;
                }
                pause().await; // let reconcile apply the new role locally
                continue;
            }
            result = conn.call(rpc::FETCH, &body, FETCH_WAIT + Duration::from_secs(5)) => result,
        };
        let out = match result {
            Ok(o) => o,
            Err(_) => {
                pause().await;
                continue;
            }
        };
        let Some(f) = decode_fetched(out) else {
            pause().await;
            continue;
        };
        if let Some((_, _, drain)) = throttled {
            c.throttled_bytes(false, &topic, p, drain, f.records.len());
        }
        let res = match f.error {
            0 if f.diverging.is_some() => b.store.follower_truncate(&topic, p, leader_epoch, &f).map(drop),
            0 => b.store.follower_append(&topic, p, &f).await,
            1 => match b.store.follower_truncate(&topic, p, leader_epoch, &f) {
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

/// The partitions this node follows from one leader, fetched together in one request per round
/// (rpc::FETCH_MANY): Kafka's replica fetcher thread (AbstractFetcherThread, one per leader with
/// num.replica.fetchers=1), instead of a request, a connection and a long-poll per partition. Only
/// the common case runs here: a partition whose answer is an error or a divergence goes back to its
/// own `follow` loop, which handles it alone as before and then rejoins. A partition that stops
/// following this leader in its epoch is handed back at once, while the request for the others
/// stays in flight (Kafka's removeFetcherForPartitions; its answer is then ignored).
#[derive(Default)]
struct Fetcher {
    /// Waiting for the next round; partitions that join meanwhile go in the next one, as in Kafka.
    members: Mutex<Vec<Member>>,
}

struct Member {
    topic: String,
    p: i32,
    id: Uuid,
    epoch: i32,
    /// Hands the partition back to its `follow` loop; true: to fetch on its own once.
    back: tokio::sync::oneshot::Sender<bool>,
}

impl Member {
    fn led(&self, leader: i32) -> PartitionLeader {
        (self.id, leader, self.epoch)
    }
}

/// `follow`'s partition fetches with the others from `leader` until it is handed back. Returns
/// whether to fetch on its own once.
async fn fetch_together(
    b: &Arc<Broker>,
    c: &Arc<Cluster>,
    leader: i32,
    (topic, p, id, epoch): (&str, i32, Uuid, i32),
) -> bool {
    let (back, handed_back) = tokio::sync::oneshot::channel();
    {
        let mut fetchers = c.fetchers.lock().unwrap();
        let f = fetchers.entry(leader).or_insert_with(|| {
            let f = Arc::new(Fetcher::default());
            tokio::spawn(run_fetcher(b.clone(), c.clone(), leader, f.clone()));
            f
        });
        f.members.lock().unwrap().push(Member { topic: topic.to_string(), p, id, epoch, back });
    }
    handed_back.await.unwrap_or(true)
}

/// The fetch for a member this round, or None when it must go back to its own loop: no longer
/// following `leader` in its epoch, offline, on a full disk, or throttled.
fn member_fetch(b: &Broker, c: &Cluster, leader: i32, m: &Member) -> Option<ReplicaFetch> {
    if b.store.replica_role(&m.topic, m.p) != Some((Role::Follower(leader), m.epoch)) {
        return None;
    }
    let (offset, last_epoch, log_start) = b.store.follower_position(&m.topic, m.p)?;
    if b.store.disk_full(&m.topic, m.p) || c.throttle(false, &m.topic, m.p, c.me).is_some() {
        return None;
    }
    Some(ReplicaFetch {
        topic: m.topic.clone(),
        partition: m.p,
        replica: c.me,
        leader_epoch: m.epoch,
        offset,
        last_epoch,
        max_bytes: FETCH_MAX_BYTES,
        log_start,
    })
}

async fn run_fetcher(b: Arc<Broker>, c: Arc<Cluster>, leader: i32, f: Arc<Fetcher>) {
    tracing::info!("cluster: fetching the partitions led by node {leader} together");
    let mut conn: Option<rpc::Conn> = None;
    let mut turn = 0;
    let mut warned = false;
    loop {
        let (mut members, mut reqs) = (vec![], vec![]);
        for m in std::mem::take(&mut *f.members.lock().unwrap()) {
            if m.back.is_closed() {
                continue; // its `follow` loop is gone
            }
            match member_fetch(&b, &c, leader, &m) {
                Some(req) => {
                    members.push(m);
                    reqs.push(req);
                }
                None => {
                    let _ = m.back.send(false);
                }
            }
        }
        if members.is_empty() {
            let mut fetchers = c.fetchers.lock().unwrap();
            if f.members.lock().unwrap().is_empty() {
                fetchers.remove(&leader); // under the map lock: nobody can join a fetcher that ends
                return;
            }
            continue;
        }
        // Take turns at the front: the reply's byte budget goes to the partitions in order.
        turn = (turn + 1) % members.len();
        members.rotate_left(turn);
        reqs.rotate_left(turn);
        let Some(addr) = c.addr_of(leader) else {
            members.into_iter().for_each(|m| {
                let _ = m.back.send(false);
            });
            tokio::time::sleep(Duration::from_millis(200)).await;
            continue;
        };
        let body = serde_json::to_vec(&reqs).expect("invariant: serializes");
        let mut members: Vec<Option<Member>> = members.into_iter().map(Some).collect();
        let out = {
            let call = conn.get_or_insert_with(|| rpc::Conn::new(addr)).call(
                rpc::FETCH_MANY,
                &body,
                FETCH_WAIT + Duration::from_secs(5),
            );
            tokio::pin!(call);
            loop {
                let led: Vec<_> = members.iter().flatten().map(|m| (m.topic.clone(), m.p, m.led(leader))).collect();
                if led.is_empty() {
                    break None; // every partition moved: the unread reply goes with the connection
                }
                let moved =
                    c.wait_for_metadata(|meta| led.iter().any(|(t, p, l)| partition_leader(meta, t, *p) != Some(*l)));
                tokio::select! {
                    biased;
                    _ = moved => {
                        let meta = c.meta.lock().unwrap();
                        for slot in &mut members {
                            if slot.as_ref().is_some_and(|m| partition_leader(&meta, &m.topic, m.p) != Some(m.led(leader))) {
                                let _ = slot.take().expect("invariant: checked").back.send(false);
                            }
                        }
                    }
                    out = &mut call => break Some(out),
                }
            }
        };
        let fetched = match out {
            None => None,
            Some(Err(e)) => {
                if !std::mem::replace(&mut warned, true) {
                    tracing::warn!("cluster: fetch from node {leader}: {e}; each partition retries on its own");
                }
                None
            }
            Some(Ok(o)) => {
                let d = decode_fetched_many(o, reqs.len());
                if d.is_none() && !std::mem::replace(&mut warned, true) {
                    tracing::warn!("cluster: fetch from node {leader}: reply does not decode");
                }
                d
            }
        };
        let Some(fetched) = fetched else {
            conn = None;
            // Each partition retries on its own, with its own back-off, then rejoins.
            members.into_iter().flatten().for_each(|m| {
                let _ = m.back.send(true);
            });
            continue;
        };
        let mut done = vec![];
        for (m, r) in members.into_iter().zip(fetched) {
            let Some(m) = m else { continue }; // handed back meanwhile: its answer is stale
            if r.error != 0 || r.diverging.is_some() {
                let _ = m.back.send(true);
            } else {
                done.push((m, r));
            }
        }
        // Appends now, fsyncs queued as each is appended and awaited together.
        let appended =
            futures_util::future::join_all(done.iter().map(|(m, r)| b.store.follower_append(&m.topic, m.p, r))).await;
        let mut members = f.members.lock().unwrap();
        for ((m, _), res) in done.into_iter().zip(appended) {
            match res {
                Ok(()) => members.push(m),
                Err(_) => {
                    let _ = m.back.send(true); // its own loop reports it and backs off
                }
            }
        }
    }
}

/// A FETCH_MANY reply: one answer per partition asked, in order.
fn decode_fetched_many(out: Vec<u8>, n: usize) -> Option<Vec<ReplicaFetched>> {
    let len = u32::from_be_bytes(out.get(..4)?.try_into().ok()?) as usize;
    let head: Vec<(ReplicaFetched, usize)> = serde_json::from_slice(out.get(4..4 + len)?).ok()?;
    let out = bytes::Bytes::from(out);
    let mut at = 4 + len;
    let mut fetched = Vec::with_capacity(n);
    for (mut r, len) in head {
        r.records = out.get(at..at + len).map(|_| out.slice(at..at + len))?;
        at += len;
        fetched.push(r);
    }
    (fetched.len() == n).then_some(fetched)
}

/// What a coordinator (groups, transactions) writes to its replicated partition.
pub enum Records {
    /// Frames to append, in one batch.
    Append(Vec<u8>),
    /// The coordinator's whole state as frames: appended, then the log start moves to its first
    /// batch, so older records are deleted (compaction).
    Snapshot(Vec<u8>),
}

/// Cluster mode: where a coordinator's records go instead of its local file: (partition, leader
/// epoch it was loaded in, records). Resolves once they are durable on the in-sync replicas;
/// refused if the partition's leader epoch is no longer that one.
pub type Sink =
    Arc<dyn Fn(i32, i32, Records) -> std::pin::Pin<Box<dyn Future<Output = io::Result<()>> + Send>> + Send + Sync>;

/// The coordinator partition of a group or transactional id among `n`: Kafka's
/// `Utils.abs(key.hashCode()) % n` (GroupCoordinatorService.partitionFor,
/// TransactionStateManager.partitionFor), with Java's String.hashCode over UTF-16 units.
pub fn partition_for(key: &str, n: i32) -> i32 {
    let h = key.encode_utf16().fold(0i32, |h, c| h.wrapping_mul(31).wrapping_add(c as i32));
    // Utils.abs: Integer.MIN_VALUE maps to 0.
    (if h == i32::MIN { 0 } else { h.abs() }) % n.max(1)
}

/// Snapshot batches stay well under the default max.message.bytes (1 MiB).
const SNAPSHOT_BATCH: usize = 512 << 10;

// ponytail: a snapshot is written while the coordinator holds its log, so commits wait for it
// (about one replicated write per 512 KiB of live state); write it in the background if that shows.
/// Writes a coordinator's records to a partition of `topic` with acks=all. A snapshot goes in batches of
/// whole frames, each appended right where the previous one ended: if anything else lands in
/// between (another leader), the rest is refused and the log start stays. Replaying a partial
/// snapshot restates state already in the log, so it changes nothing.
pub(crate) fn sink(b: &Arc<Broker>, topic: &'static str) -> Sink {
    let weak = Arc::downgrade(b);
    Arc::new(move |p, epoch, records| {
        let weak = weak.clone();
        Box::pin(async move {
            let b = weak.upgrade().ok_or_else(|| io::Error::other("shutting down"))?;
            let failed = |code| io::Error::other(format!("{topic}-{p} write failed with error {code}"));
            let timeout = Duration::from_secs(10);
            let (frames, snapshot) = match records {
                Records::Append(f) => (f, false),
                Records::Snapshot(f) => (f, true),
            };
            // An empty snapshot (no state left) is one empty batch, so the log start still moves.
            let mut chunks = if snapshot { frame_chunks(&frames, SNAPSHOT_BATCH) } else { vec![] };
            if chunks.is_empty() {
                chunks.push(&frames[..]);
            }
            let (mut first, mut next) = (None, None);
            for chunk in chunks {
                let batch = crate::client::encode_batch(
                    [(None, Some(bytes::Bytes::copy_from_slice(chunk)))],
                    crate::client::now_ms(),
                )
                .map_err(io::Error::other)?;
                let (base, end, epoch) =
                    b.store.append_internal(topic, p, &batch, next, Some(epoch), timeout).await.map_err(failed)?;
                first.get_or_insert((base, epoch));
                next = Some(end);
            }
            if let (true, Some((base, Some(epoch)))) = (snapshot, first) {
                // No wait for followers (the caller holds its log): the leader's start moves now,
                // each follower's when it next fetches.
                match b.store.delete_records_in(topic, p, epoch, base, Duration::ZERO).await {
                    (_, 0 | REQUEST_TIMED_OUT) => tracing::info!("{topic}-{p}: compacted, log starts at {base}"),
                    (_, code) => return Err(failed(code)),
                }
            }
            Ok(())
        })
    })
}

/// Splits `len u32 | crc u32 | payload` frames into runs of whole frames of at most `max`
/// bytes (a larger frame alone).
fn frame_chunks(frames: &[u8], max: usize) -> Vec<&[u8]> {
    let (mut out, mut start, mut at) = (vec![], 0, 0);
    while let Some(h) = frames.get(at..at + 4) {
        let end = (at + 8 + u32::from_be_bytes([h[0], h[1], h[2], h[3]]) as usize).min(frames.len());
        if end - start > max && at > start {
            out.push(&frames[start..at]);
            start = at;
        }
        at = end;
    }
    if at > start {
        out.push(&frames[start..at]);
    }
    out
}

/// The records of a coordinator partition (`__consumer_offsets`, `__transaction_state`), log
/// start to log end: the frames they hold, in order.
pub(crate) fn load_frames(b: &Broker, topic: &str, p: i32) -> Result<Vec<u8>, i16> {
    let mut frames = vec![];
    for batch in b.store.read_all(topic, p)? {
        for r in crate::client::decode(batch).map_err(|_| 2i16)? {
            frames.extend_from_slice(r.value.as_deref().unwrap_or_default());
        }
    }
    Ok(frames)
}

fn decode_fetched(out: Vec<u8>) -> Option<ReplicaFetched> {
    let n = u32::from_be_bytes(out.get(..4)?.try_into().ok()?) as usize;
    let mut f: ReplicaFetched = serde_json::from_slice(out.get(4..4 + n)?).ok()?;
    f.records = bytes::Bytes::from(out).slice(4 + n..); // the batches, not copied
    Some(f)
}

/// NOT_CONTROLLER when Raft refused because this node is no longer the leader (an election or
/// hand-over during the change), so `Cluster::change` retries on the new controller.
fn lost_leadership(
    e: &openraft::errors::RaftError<raft::TypeConfig, openraft::errors::ClientWriteError<raft::TypeConfig>>,
) -> i16 {
    use openraft::errors::{ClientWriteError, RaftError};
    match e {
        RaftError::APIError(ClientWriteError::ForwardToLeader(_)) => NOT_CONTROLLER,
        _ => INVALID_REQUEST,
    }
}

#[cfg(test)]
pub(crate) mod tests {
    use super::*;

    fn broker(dir: &std::path::Path) -> Broker {
        let store = crate::data::Store::open(dir).unwrap();
        store.enter_cluster_mode(2).unwrap();
        Broker {
            store,
            groups: crate::group::Coordinator::open(dir).unwrap(),
            txn: crate::txn::Coordinator::open(dir).unwrap(),
            node_id: 2,
            host: "h".into(),
            port: 9002,
            listeners: vec![],
            default_partitions: 1,
            cluster: None,
        }
    }

    async fn single_voter(dir: &std::path::Path) -> Arc<Cluster> {
        let peers = BTreeMap::from([(2, "localhost:0".into())]);
        let rebalance = Rebalance { enable: false, interval: Duration::ZERO, imbalance_pct: 0, repair_after: None };
        let c = Cluster::open_raft(2, peers, dir, 1, false, rebalance).await.unwrap();
        c.raft.wait(None).current_leader(2, "single voter").await.unwrap();
        c
    }

    /// Exercise both ends of a 0.2 heartbeat without TCP. No lease grant reaches the leader.
    pub(crate) async fn mixed_broker(dir: &std::path::Path) -> Arc<Broker> {
        let c = single_voter(dir).await;
        let b = Arc::new(Broker { cluster: Some(c.clone()), ..broker(dir) });
        c.propose(Cmd::BrokerUp { node: 2, host: "h".into(), port: 9002 }).await.unwrap();
        let legacy = json(&(2, "h", 9002, 2));
        assert_eq!(handle(&b, &c, rpc::HEARTBEAT_LEVEL, legacy).await.unwrap(), b"true");
        c.propose(Cmd::SetVersion { level: 2 }).await.unwrap();
        c.create_topic("t", 1, 1, BTreeMap::new()).await.unwrap();
        c.check_sessions().await;
        assert_eq!(c.meta().version, 2);
        reconcile(&b, &c, &mut HashMap::new()).unwrap();
        b
    }

    pub(crate) async fn leased_broker(dir: &std::path::Path) -> Arc<Broker> {
        let b = mixed_broker(dir).await;
        let c = b.cluster.as_ref().unwrap();
        let sent = tokio::time::Instant::now();
        let ack = c.on_heartbeat(2, "h".into(), 9002, LEVEL).await;
        c.renew(0, sent, ack);
        c.check_sessions().await;
        assert!(c.meta().leases_enabled());
        assert!(c.valid_lease(0));
        b
    }

    /// add-node --broker-only needs level 9: an older controller would ignore the flag and make
    /// the node a voter. Refused before anything else below it; checked first at level 9 too.
    #[tokio::test]
    async fn broker_only_needs_level_9() {
        let dir = std::env::temp_dir().join(format!("vayu-observer-{}", Uuid::new_v4()));
        let b = mixed_broker(&dir).await;
        let c = b.cluster.as_ref().unwrap();
        let add = |broker_only| Change::Add { node: 3, addr: "127.0.0.1:1".into(), broker_only };
        assert_eq!(c.change(add(true)).await.unwrap_err().0, UNSUPPORTED_VERSION);
        // Without the flag the old path runs: the node does not answer.
        assert_eq!(c.change(add(false)).await.unwrap_err().0, INVALID_REQUEST);
        c.raft.shutdown().await.unwrap();
        std::fs::remove_dir_all(&dir).unwrap();

        let c = single_voter(&dir).await;
        c.check_sessions().await;
        assert_eq!(c.meta().version, LEVEL);
        let (code, msg) = c.change(add(true)).await.unwrap_err();
        assert_eq!(code, INVALID_REQUEST, "{msg}");
        assert!(msg.contains("did not answer"), "{msg}");
        // The flag is left out on the wire when off, so older nodes read the same JSON.
        assert_eq!(serde_json::to_string(&add(false)).unwrap(), r#"{"Add":{"node":3,"addr":"127.0.0.1:1"}}"#);
        c.raft.shutdown().await.unwrap();
        std::fs::remove_dir_all(dir).unwrap();
    }

    /// A new cluster's first metadata command is its starting level: no broker registers
    /// before it, so nothing is ever served at level 0.
    #[tokio::test]
    async fn new_cluster_starts_at_level() {
        let dir = std::env::temp_dir().join(format!("vayu-found-{}", Uuid::new_v4()));
        let c = single_voter(&dir).await;
        assert!(c.meta().is_new());
        assert!(c.on_heartbeat(2, "h".into(), 9002, LEVEL).await.is_none());
        assert!(c.meta().brokers.is_empty());
        c.check_sessions().await;
        assert_eq!(c.meta().version, LEVEL);
        assert!(c.meta().brokers.is_empty());
        c.on_heartbeat(2, "h".into(), 9002, LEVEL).await;
        c.wait_for(|m| m.brokers.contains_key(&2)).await;
        assert!(c.meta().brokers.contains_key(&2));
        c.raft.shutdown().await.unwrap();
        std::fs::remove_dir_all(dir).unwrap();
    }

    /// An existing cluster below LEVEL (registered brokers) is not bootstrapped: it moves up only
    /// once every registered broker has reported LEVEL.
    #[tokio::test]
    async fn existing_cluster_upgrades_only_after_every_node_registers() {
        let dir = std::env::temp_dir().join(format!("vayu-old-{}", Uuid::new_v4()));
        let c = single_voter(&dir).await;
        c.propose(Cmd::BrokerUp { node: 2, host: "h".into(), port: 9002 }).await.unwrap();
        c.propose(Cmd::BrokerUp { node: 3, host: "h".into(), port: 9003 }).await.unwrap();
        c.check_sessions().await;
        assert_eq!(c.meta().version, 0);
        c.on_heartbeat(2, "h".into(), 9002, LEVEL).await.unwrap();
        c.check_sessions().await;
        assert_eq!(c.meta().version, 0, "broker 3 has not reported a level");
        c.sessions.lock().unwrap().levels.insert(3, LEVEL);
        c.sessions.lock().unwrap().seen.insert(3, Instant::now());
        c.check_sessions().await;
        assert_eq!(c.meta().version, LEVEL);
        c.raft.shutdown().await.unwrap();
        std::fs::remove_dir_all(dir).unwrap();
    }

    /// FeatureControlManagerTest.testUpdateFeaturesErrorCases: even a registration
    /// outside the current voter set must support the level before it can be committed.
    #[tokio::test(start_paused = true)]
    async fn missing_broker_blocks_leases_but_not_legacy_handoffs() {
        let dir = std::env::temp_dir().join(format!("vayu-mixed-{}", Uuid::new_v4()));
        let b = mixed_broker(&dir).await;
        let c = b.cluster.as_ref().unwrap();
        c.propose(Cmd::BrokerUp { node: 3, host: "h".into(), port: 9003 }).await.unwrap();
        c.on_heartbeat(2, "h".into(), 9002, LEVEL).await.unwrap();
        c.check_sessions().await;
        assert_eq!(c.propose(Cmd::SetVersion { level: LEVEL }).await.unwrap_err().0, UNSUPPORTED_VERSION);
        assert!(!c.meta().leases_enabled());
        c.create_topic("legacy", 2, 1, BTreeMap::new()).await.unwrap();
        // One partition is on broker 3, which has no RESIGN endpoint.
        c.propose(Cmd::DeleteTopic { name: "legacy".into() }).await.unwrap();
        c.raft.shutdown().await.unwrap();
        std::fs::remove_dir_all(dir).unwrap();
    }

    /// force-quorum on the survivor of a 3-voter cluster whose other two voters are gone: it
    /// refuses while the data dir is in use, then the survivor alone elects itself, keeps every
    /// entry it had and serves metadata again. Broker-only node 4 stays a learner.
    #[tokio::test]
    async fn force_quorum_gives_a_survivor_back_a_quorum() {
        use openraft::entry::RaftEntry;
        let dir = std::env::temp_dir().join(format!("vayu-force-{}", Uuid::new_v4()));
        let raft_dir = dir.join("raft");
        std::fs::create_dir_all(&raft_dir).unwrap();
        let peers: BTreeMap<i32, String> = (1..=4).map(|i| (i, format!("127.0.0.1:{}", 1 + i))).collect();
        let nodes: BTreeMap<u64, BasicNode> =
            peers.iter().map(|(i, a)| (*i as u64, BasicNode { addr: a.clone() })).collect();
        let ids = BTreeSet::from([1, 2, 3]);
        let lid = |term, node| openraft::vote::leader_id_adv::LeaderId { term, node_id: node };
        type C = raft::TypeConfig;
        let entries = [
            openraft::alias::EntryOf::<C>::new_membership(
                openraft::alias::LogIdOf::<C>::new(lid(0, 1), 0),
                openraft::Membership::new(vec![ids], nodes).unwrap(),
            ),
            openraft::alias::EntryOf::<C>::new_normal(
                openraft::alias::LogIdOf::<C>::new(lid(3, 2), 1),
                Cmd::BrokerUp { node: 1, host: "h".into(), port: 9001 },
            ),
        ];
        let mut log = vec![];
        for e in &entries {
            log.extend(raft::frame(e).unwrap());
        }
        std::fs::write(raft_dir.join("log"), log).unwrap();
        std::fs::write(raft_dir.join("vote"), r#"{"leader_id":{"term":3,"node_id":2},"committed":true}"#).unwrap();

        let held = raft::LogStore::open(&raft_dir).unwrap();
        assert!(raft::force_quorum(&raft_dir, 1, &[1]).is_err(), "data dir in use");
        drop(held);
        assert!(raft::force_quorum(&raft_dir, 1, &[2]).is_err(), "must include this node");
        assert!(raft::force_quorum(&raft_dir, 1, &[1, 9]).is_err(), "unknown voter");
        let plan = raft::force_quorum_plan(&raft_dir, 1, &[1]).unwrap();
        assert!(plan.contains("[{1, 2, 3}] -> [{1}]") && plan.contains("broker-only nodes kept: [4]"), "{plan}");
        raft::force_quorum(&raft_dir, 1, &[1]).unwrap();

        let rebalance = Rebalance { enable: false, interval: Duration::ZERO, imbalance_pct: 0, repair_after: None };
        let c = Cluster::open_raft(1, peers, &dir, 1, false, rebalance).await.unwrap();
        c.raft.wait(Some(Duration::from_secs(10))).current_leader(1, "forced survivor").await.unwrap();
        assert_eq!(c.members(), (BTreeSet::from([1]), BTreeSet::from([4])));
        c.wait_for(|m| m.brokers.contains_key(&1)).await;
        c.raft.shutdown().await.unwrap();
        std::fs::remove_dir_all(dir).unwrap();
    }

    /// FeatureControlManagerTest.testApplyMetadataVersionChangeRecord and
    /// ClusterControlManagerTest.testRegistrationWithUnsupportedMetadataVersion.
    #[tokio::test(start_paused = true)]
    async fn leases_finalize_once_and_reject_legacy_brokers_after_restart() {
        use openraft::storage::{RaftLogStorage, RaftStateMachine};
        use openraft::{RaftLogReader, RaftSnapshotBuilder};

        let dir = std::env::temp_dir().join(format!("vayu-upgrade-{}", Uuid::new_v4()));
        let b = leased_broker(&dir).await;
        let c = b.cluster.as_ref().unwrap();
        let committed = c.quorum().committed;
        c.check_sessions().await;
        assert_eq!(c.quorum().committed, committed);
        c.raft.shutdown().await.unwrap();

        // Apply the controller's actual log to two followers, then reopen their snapshots.
        let mut log = raft::LogStore::open(&dir.join("raft")).unwrap();
        let entries = log.get_log_reader().await.try_get_log_entries(..).await.unwrap();
        for id in [1, 3] {
            let path = dir.join(format!("follower-{id}"));
            std::fs::create_dir(&path).unwrap();
            let (mut sm, _) = raft::StateMachine::open(&path).unwrap();
            sm.apply(futures_util::stream::iter(entries.iter().cloned().map(|e| Ok((e, None))))).await.unwrap();
            sm.build_snapshot().await.unwrap();
            let (restored, _) = raft::StateMachine::open(&path).unwrap();
            assert_eq!(*restored.meta.lock().unwrap(), c.meta());
        }
        drop(log); // releases the data dir lock, as the process exiting would

        let restarted = single_voter(&dir).await;
        restarted.wait_for(Meta::leases_enabled).await;
        assert!(restarted.meta().leases_enabled());
        assert!(!restarted.valid_lease(0));
        for (kind, body) in
            [(rpc::HEARTBEAT, json(&(2, "old", 9002))), (rpc::HEARTBEAT_LEVEL, json(&(2, "old", 9002, 2)))]
        {
            assert_eq!(handle(&b, &restarted, kind, body).await.unwrap(), b"false");
        }
        assert!(restarted.sessions.lock().unwrap().seen.is_empty());
        assert_eq!(restarted.meta().brokers[&2].host, "h");
        assert!(restarted.meta().leases_enabled());
        restarted.raft.shutdown().await.unwrap();
        std::fs::remove_dir_all(dir).unwrap();
    }

    /// ReplicationControlManagerTest.testReassignPartitions: the final ISR join
    /// moves leadership. Deliberately leave the old log unreconciled through renewal.
    #[tokio::test(start_paused = true)]
    async fn lease_handoff_invalidates_pending_grant_and_stale_replica() {
        use kafka_protocol::messages::{ListOffsetsRequest, list_offsets_request::*};
        let dir = std::env::temp_dir().join(format!("vayu-handoff-{}", Uuid::new_v4()));
        let b = leased_broker(&dir).await;
        let c = b.cluster.as_ref().unwrap();
        c.propose(Cmd::BrokerUp { node: 3, host: "h".into(), port: 9003 }).await.unwrap();
        c.propose(Cmd::Reassign {
            topic: "t".into(),
            partition: 0,
            target: Some(vec![3]),
            allow_rf_change: false,
            drain: None,
        })
        .await
        .unwrap();
        let sent = tokio::time::Instant::now();
        let ack = c.on_heartbeat(2, "h".into(), 9002, LEVEL).await;
        let p = c.meta().topics["t"].parts[0].clone();
        c.propose(Cmd::AlterIsr {
            topic: "t".into(),
            partition: 0,
            leader: 2,
            leader_epoch: p.leader_epoch,
            epoch: p.epoch,
            isr: vec![2, 3],
        })
        .await
        .unwrap();
        assert_eq!(c.partition_leader("t", 0).unwrap().1, 3);
        c.renew(0, sent, ack);
        assert!(!c.valid_lease(c.lease_generation()));
        let sent = tokio::time::Instant::now();
        let ack = c.on_heartbeat(2, "h".into(), 9002, LEVEL).await;
        c.renew(1, sent, Some(u64::MAX));
        assert!(!c.valid_lease(1));
        c.renew(1, sent, ack);
        assert!(c.valid_lease(1));
        assert_eq!(b.store.replica_role("t", 0), Some((Role::Leader, p.leader_epoch)));
        let part = ListOffsetsPartition::default().with_partition_index(0).with_timestamp(-1);
        let topic = ListOffsetsTopic::default().with_name(crate::client::topic_name("t")).with_partitions(vec![part]);
        let req = ListOffsetsRequest::default().with_topics(vec![topic]);
        let reply = crate::data::list_offsets(&b, req, 1).await;
        assert_eq!(reply.topics[0].partitions[0].error_code, crate::data::NOT_LEADER_OR_FOLLOWER);
        c.raft.shutdown().await.unwrap();
        std::fs::remove_dir_all(dir).unwrap();
    }

    /// KafkaApisTest.testFindCoordinatorNotEnoughBrokersForOffsetTopic and
    /// testFindCoordinatorNotEnoughBrokersForTxnTopic, followed by a coordinator kill.
    #[tokio::test(start_paused = true)]
    async fn coordinator_topics_wait_for_the_configured_replication_factor() {
        use kafka_protocol::messages::FindCoordinatorRequest;
        use kafka_protocol::protocol::StrBytes;

        // One Raft voter, no sockets. Register the brokers in the order seen in tests/metrics.sh.
        let dir = std::env::temp_dir().join(format!("vayu-coordinator-{}", Uuid::new_v4()));
        let peers = BTreeMap::from([(2, "localhost:0".into())]);
        let rebalance = Rebalance { enable: false, interval: Duration::ZERO, imbalance_pct: 0, repair_after: None };
        let c = Cluster::open_raft(2, peers, &dir, 3, false, rebalance).await.unwrap();
        c.raft.wait(None).current_leader(2, "single voter").await.unwrap();
        let b = Broker { cluster: Some(c.clone()), ..broker(&dir) };
        let find = |kind| crate::group::find_coordinator(&b, FindCoordinatorRequest::default().with_key_type(kind), 1);
        let up = |node| Cmd::BrokerUp { node, host: "h".into(), port: 9000 + node };
        assert_eq!(find(-1).await.error_code, INVALID_REQUEST);
        // An early lookup used to leave a permanent RF=1 or RF=2 assignment.
        for (node, kind, name) in [(2, 1, crate::txn::TXN_TOPIC), (3, 0, OFFSETS_TOPIC)] {
            c.propose(up(node)).await.unwrap();
            let r = find(kind).await;
            assert_eq!((r.error_code, r.node_id.0), (15, -1)); // COORDINATOR_NOT_AVAILABLE
            c.wait_for(|m| m.topics.contains_key(name)).await;
        }
        assert!(c.meta().topics.is_empty(), "premature assignments: {:?}", c.meta().topics);
        c.propose(up(1)).await.unwrap();
        // Below metadata level 5 a 0.3 node may route every group to partition 0: one partition,
        // after a wait (a fresh cluster reaches level 5 first). At level 5: COORDINATOR_PARTITIONS.
        for (kind, name, n) in [(0, OFFSETS_TOPIC, 1), (1, crate::txn::TXN_TOPIC, COORDINATOR_PARTITIONS)] {
            if n > 1 {
                // Every broker reports level 5 in this controller term (heartbeats need sockets).
                c.check_sessions().await;
                for node in 1..=3 {
                    let mut sessions = c.sessions.lock().unwrap();
                    sessions.levels.insert(node, LEVEL);
                    sessions.seen.insert(node, Instant::now());
                }
                c.check_sessions().await;
                assert!(c.meta().partitioned_coordinators());
            }
            assert_eq!(find(kind).await.error_code, 15);
            assert_eq!(find(kind).await.error_code, 15); // creation still in flight
            if n == 1 {
                tokio::time::sleep(Duration::from_secs(29)).await;
                assert!(c.meta().topics.is_empty() || name != OFFSETS_TOPIC, "created before the wait");
                tokio::time::sleep(Duration::from_secs(2)).await;
            }
            c.wait_for(|m| m.topics.contains_key(name)).await;
            let m = c.meta();
            let t = &m.topics[name];
            assert_eq!(t.parts.len() as i32, n);
            assert_eq!(t.parts[0].replicas.len(), 3);
            assert!(!t.configs.contains_key("min.insync.replicas")); // a default (default_min_isr), not an override
            assert_eq!(t.configs["retention.ms"], "-1");
            let r = find(kind).await;
            assert_eq!((r.error_code, r.node_id.0), (0, t.parts[0].leader));
        }
        // FindCoordinator v4: each key goes to the leader of its own partition.
        let keys: Vec<StrBytes> =
            ["hello", "Hello World", "polygenelubricants", "g-7"].map(StrBytes::from_static_str).into();
        let r = crate::group::find_coordinator(
            &b,
            FindCoordinatorRequest::default().with_key_type(1).with_coordinator_keys(keys.clone()),
            4,
        )
        .await;
        let m = c.meta();
        for (key, found) in keys.iter().zip(&r.coordinators) {
            let p = partition_for(key, COORDINATOR_PARTITIONS) as usize;
            assert_eq!((&found.key, found.error_code), (key, 0));
            assert_eq!(found.node_id.0, m.topics[crate::txn::TXN_TOPIC].parts[p].leader);
        }
        let leader = find(0).await.node_id.0;
        assert!(c.propose(Cmd::Fence { node: leader }).await.is_err());
        c.sessions.lock().unwrap().seen.insert(leader, Instant::now() - SESSION_TIMEOUT);
        c.propose(Cmd::Fence { node: leader }).await.unwrap();
        let next = find(0).await;
        let m = c.meta();
        let p = &m.topics[OFFSETS_TOPIC].parts[0];
        assert_eq!((next.error_code, next.node_id.0), (0, p.leader));
        assert_ne!(p.leader, leader);
        assert_eq!(p.isr.len(), 2);
        assert!(!p.isr.contains(&leader));
        c.raft.shutdown().await.unwrap();
        std::fs::remove_dir_all(dir).unwrap();
    }

    /// GroupMetadataManager.loadGroupsAndOffsets and PartitionTest.testHighWatermarkNotAdvancedUnderMinIsr.
    /// A restarted follower may be elected before it receives the fetch reply carrying the HW.
    #[tokio::test]
    async fn coordinator_replay_precedes_high_watermark_recovery() {
        use crate::group::offsets::{Committed, Offsets};

        let dir = std::env::temp_dir().join(format!("vayu-replay-{}", Uuid::new_v4()));
        let b = broker(&dir);
        let topic =
            b.store.create_topic_with_configs(OFFSETS_TOPIC, 1, &[("min.insync.replicas".into(), "2".into())]).unwrap();
        let mut state = ReplicaState {
            adding: 0,
            role: Role::Follower(3),
            leader_epoch: 0,
            partition_epoch: 0,
            replicas: vec![3, 2, 1],
            isr: vec![3, 2, 1],
        };
        b.store.set_replica_state(OFFSETS_TOPIC, 0, 2, &state).unwrap();
        let old = dir.join("old");
        let value = Committed { offset: 1, leader_epoch: -1, metadata: String::new(), topic_id: Some(Uuid::new_v4()) };
        Offsets::open(&old)
            .unwrap()
            .commit("metrics-group", vec![("metrics-rf3".into(), 2, value.clone())])
            .await
            .unwrap();
        let frames = std::fs::read(old.join("consumer_offsets.log")).unwrap();
        let records = crate::client::encode_batch([(None, Some(frames.into()))], 0).unwrap();
        let fetch = ReplicaFetched { records, hw: 0, leo: 1, ..Default::default() };
        b.store.follower_append(OFFSETS_TOPIC, 0, &fetch).await.unwrap();
        drop(b); // SIGKILL before a high watermark checkpoint

        let b = broker(&dir);
        state.role = Role::Leader;
        state.leader_epoch = 1;
        state.partition_epoch = 1;
        state.isr = vec![2];
        b.store.set_replica_state(OFFSETS_TOPIC, 0, 2, &state).unwrap();
        b.groups.set_sink(sink(&Arc::new(broker(&dir.join("unused"))), OFFSETS_TOPIC));
        b.groups.load(0, &load_frames(&b, OFFSETS_TOPIC, 0).unwrap(), 1);
        assert_eq!(b.groups.offsets().get("metrics-group", "metrics-rf3", 2), Some(value));
        let end = || b.store.lag_end(OFFSETS_TOPIC, 0, topic.id, Some(1));
        assert_eq!(end(), None);
        // One other live replica can confirm the end. Until it is in the ISR, even
        // a fetch at the end of the log cannot advance the high watermark.
        let request = ReplicaFetch {
            topic: OFFSETS_TOPIC.into(),
            partition: 0,
            replica: 1,
            leader_epoch: 1,
            offset: 1,
            last_epoch: -1,
            max_bytes: FETCH_MAX_BYTES,
            log_start: 0,
        };
        let reply = b.store.serve_replica_fetch(&request, Duration::ZERO).await;
        assert_eq!((reply.error, reply.hw), (0, 0));
        assert_eq!(end(), None);
        state.isr.push(1);
        state.partition_epoch += 1;
        b.store.set_replica_state(OFFSETS_TOPIC, 0, 2, &state).unwrap();
        assert_eq!(end(), Some(1));
        std::fs::remove_dir_all(dir).unwrap();
    }

    /// Kafka's Utils.abs(key.hashCode()) % n, with known Java String.hashCode values.
    #[test]
    fn coordinator_partition_matches_kafka() {
        assert_eq!(partition_for("hello", 16), 99162322 % 16); // "hello".hashCode() = 99162322
        assert_eq!(partition_for("Hello World", 16), 862545276 % 16); // -862545276
        assert_eq!(partition_for("polygenelubricants", 50), 0); // Integer.MIN_VALUE: Utils.abs gives 0
        assert_eq!(partition_for("", 50), 0);
        assert_eq!(partition_for("\u{1F600}", 50), ((0xD83Di32 * 31 + 0xDE00) % 50)); // UTF-16 units
        assert_eq!(partition_for("anything", 1), 0);
        assert_eq!(partition_for("anything", 0), 0);
    }

    #[test]
    fn snapshot_batches_hold_whole_frames() {
        let mut frames = vec![];
        for len in [10usize, 10, 30, 5] {
            frames.extend((len as u32).to_be_bytes());
            frames.extend([0; 4]);
            frames.extend(vec![7; len]);
        }
        let sizes = |max| frame_chunks(&frames, max).iter().map(|c| c.len()).collect::<Vec<_>>();
        assert_eq!(sizes(36), [36, 38, 13]); // two frames fit; the 38-byte frame goes alone
        assert_eq!(sizes(1000), [frames.len()]);
        assert_eq!(sizes(1), [18, 18, 38, 13]);
        assert!(frame_chunks(&[], 10).is_empty());
    }

    /// The offsets partition is compacted by its leader: a snapshot is appended and the log start
    /// moves to it, and a new coordinator loading the trimmed log sees the same state.
    #[tokio::test]
    async fn coordinator_log_is_compacted() {
        use crate::group::offsets::Committed;

        let dir = std::env::temp_dir().join(format!("vayu-compact-{}", Uuid::new_v4()));
        let b = Arc::new(broker(&dir));
        b.store.create_topic_with_configs(OFFSETS_TOPIC, 1, &[("retention.ms".into(), "-1".into())]).unwrap();
        let state = ReplicaState {
            adding: 0,
            role: Role::Leader,
            leader_epoch: 3,
            partition_epoch: 3,
            replicas: vec![2],
            isr: vec![2],
        };
        b.store.set_replica_state(OFFSETS_TOPIC, 0, 2, &state).unwrap();
        b.groups.set_sink(sink(&b, OFFSETS_TOPIC));
        b.groups.load(0, &[], 3);
        let o = b.groups.offsets();
        o.compaction_min(3000);
        let c = |offset| Committed { offset, leader_epoch: -1, metadata: String::new(), topic_id: None };
        o.commit("gone", vec![("t".into(), 0, c(1))]).await.unwrap();
        o.delete_group("gone").await.unwrap();
        for i in 0..300 {
            o.commit("g", vec![("t".into(), 0, c(i)), ("t".into(), 1, c(i * 2))]).await.unwrap();
        }
        let start = b.store.share_log_start(OFFSETS_TOPIC, 0).unwrap();
        assert!(start > 250, "log start {start}");
        b.groups.unload(0);
        b.groups.load(0, &load_frames(&b, OFFSETS_TOPIC, 0).unwrap(), 3);
        let o = b.groups.offsets();
        assert_eq!(o.all("g"), [("t".into(), 0, c(299)), ("t".into(), 1, c(598))]);
        assert!(o.groups(0).iter().all(|(g, _)| g == "g"));

        // Every group deleted: the snapshot is empty and the log start still moves.
        let before = b.store.share_log_start(OFFSETS_TOPIC, 0).unwrap();
        o.compaction_min(10);
        o.delete_group("g").await.unwrap();
        assert!(b.store.share_log_start(OFFSETS_TOPIC, 0).unwrap() > before);
        b.groups.unload(0);
        b.groups.load(0, &load_frames(&b, OFFSETS_TOPIC, 0).unwrap(), 3);
        assert!(b.groups.offsets().groups(0).is_empty());
        std::fs::remove_dir_all(dir).unwrap();
    }

    /// ReplicaManager.applyDelta: withhold stale leadership after replay, a new
    /// metadata batch awaiting reconciliation, or a controller losing quorum contact.
    #[test]
    fn stale_metrics_images_are_withheld() {
        assert!(metrics_current(Duration::ZERO, 5, 5, 2, 2));
        assert!(!metrics_current(Duration::ZERO, 4, 5, 2, 2));
        assert!(!metrics_current(Duration::ZERO, 5, 5, 1, 2));
        assert!(!metrics_current(SESSION_TIMEOUT, 5, 5, 2, 2));
    }

    /// QuotaConfigs.ThrottledReplicaListValidator values, as one broker reads them.
    /// A forwarded cancellation must fence a queued RemoveRaftVoter, even
    /// after the marker is cleared and the operator's rate remains in effect.
    #[tokio::test(start_paused = true)]
    async fn cancel_releases_only_the_drain_quota() {
        let dir = std::env::temp_dir().join(format!("vayu-throttle-{}", Uuid::new_v4()));
        let b = leased_broker(&dir).await;
        let c = b.cluster.as_ref().unwrap();
        let drain = meta::Drain { token: Uuid::new_v4(), rate: 1024 };
        c.propose(Cmd::BrokerUp { node: 3, host: "h".into(), port: 9003 }).await.unwrap();
        c.propose(Cmd::SetBrokerConfigs { broker: -1, configs: [(LEADER_RATE.into(), "1000000".into())].into() })
            .await
            .unwrap();
        c.propose(Cmd::SetConfigs { name: "t".into(), configs: [(LEADER_REPLICAS.into(), "*".into())].into() })
            .await
            .unwrap();
        c.set_drain(2, Some(drain.clone()), false).await.unwrap();
        c.propose(Cmd::Reassign {
            topic: "t".into(),
            partition: 0,
            target: Some(vec![3]),
            allow_rf_change: false,
            drain: Some((2, Some(drain.token))),
        })
        .await
        .unwrap();
        c.update_throttle(&c.meta());
        for leader in [false, true] {
            assert!(c.throttle(leader, "t", 0, 2).is_none());
            let (_, cap, id) = c.throttle(leader, "t", 0, 3).unwrap();
            assert_eq!((cap, id), (65536, Some(2)));
            c.throttled_bytes(leader, "t", 0, id, cap);
            assert!(c.throttle(leader, "t", 0, 3).unwrap().0 > Duration::from_secs(1));
        }
        let change = Change::Drain { node: 2, drain: None };
        let reply = handle(&b, c, rpc::MEMBERSHIP, json(&change)).await.unwrap();
        let index = serde_json::from_slice::<Result<u64, (i16, String)>>(&reply).unwrap().unwrap();
        assert!(index > 0);
        c.update_throttle(&c.meta());
        assert!(c.throttle(false, "t", 0, 3).is_none());
        assert_eq!(c.throttle(true, "t", 0, 3), Some((Duration::ZERO, 1000000, None)));
        let err = c.change(Change::Remove { node: 2, token: Some(drain.token) }).await.unwrap_err();
        assert!(err.1.contains("cancelled"));
        assert!(c.meta().brokers.contains_key(&2));
        c.raft.shutdown().await.unwrap();
        std::fs::remove_dir_all(dir).unwrap();
    }

    #[test]
    fn throttled_replicas_config() {
        assert_eq!(throttled_parts("*", 2, 3), [0, 1, 2]);
        assert_eq!(throttled_parts("0:1, 1:2,2:2,5:3", 2, 6), [1, 2]);
        assert!(throttled_parts("", 2, 3).is_empty());
        assert!(throttled_parts("x:2,0:y", 2, 3).is_empty());
    }

    /// ReplicationQuotaManager semantics: a second of the rate up front, then fetches wait until
    /// the bytes already sent are paid for; no rate means no throttle.
    #[test]
    fn token_bucket() {
        let t0 = Instant::now();
        let mut b = Bucket::default();
        assert_eq!(b.delay(t0), Duration::ZERO);
        b.set_rate(1000);
        assert_eq!(b.delay(t0), Duration::ZERO);
        b.record(3000); // 1000 of credit, 2000 owed
        assert_eq!(b.delay(t0), Duration::from_secs(2));
        assert_eq!(b.delay(t0 + Duration::from_secs(1)), Duration::from_secs(1));
        assert_eq!(b.delay(t0 + Duration::from_secs(2)), Duration::ZERO);
        // Idle time refills at most one second's worth.
        assert_eq!(b.delay(t0 + Duration::from_secs(60)), Duration::ZERO);
        b.record(1500);
        assert_eq!(b.delay(t0 + Duration::from_secs(60)), Duration::from_millis(500));
        b.set_rate(1000); // unchanged rate keeps the debt
        assert_eq!(b.delay(t0 + Duration::from_secs(60)), Duration::from_millis(500));
    }

    #[test]
    fn peers_flag() {
        let p = parse_peers("1@h1:9193, 2@h2:9193,3@10.0.0.3:9193").unwrap();
        assert_eq!(p.len(), 3);
        assert_eq!(p[&3], "10.0.0.3:9193");
        for bad in ["1@h1", "x@h:1", "1@h:1,1@h:2", "h:1", "-1@h:1", "1@h:99999"] {
            assert!(parse_peers(bad).is_err(), "{bad}");
        }
    }

    /// Kafka's EnvelopeRequest carries client_host_address, and the forwarded request is
    /// authorized with it. Before, a request the HTTP proxy forwarded to another node was checked
    /// as host 127.0.0.1: an ACL allowing only 127.0.0.1 let any client through.
    #[tokio::test]
    async fn forwarded_requests_keep_the_client_address() {
        use crate::auth::acl;
        use bytes::BufMut;
        use kafka_protocol::messages::*;
        use kafka_protocol::protocol::{Decodable, Encodable, StrBytes};
        let dir = std::env::temp_dir().join(format!("vayu-forward-host-{}", uuid::Uuid::new_v4()));
        let b = Arc::new(Broker { cluster: None, ..broker(&dir) });
        b.store.create_topic("t", 1).unwrap();
        let only_local = acl::Acl {
            resource_type: acl::TOPIC,
            name: "t".into(),
            pattern: acl::LITERAL,
            principal: "User:alice".into(),
            host: "127.0.0.1".into(),
            operation: acl::DESCRIBE,
            permission: acl::ALLOW,
        };
        std::fs::write(dir.join(crate::auth::ACLS_FILE), serde_json::to_vec(&[only_local]).unwrap()).unwrap();
        let cfg = crate::auth::Config { authorizer: true, ..Default::default() };
        let sec = Arc::new(crate::auth::Security::open(&dir, cfg).unwrap());
        let topic_error = |host: &'static str| {
            let (b, sec) = (b.clone(), sec.clone());
            async move {
                let mut f = bytes::BytesMut::new();
                RequestHeader::default()
                    .with_request_api_key(ApiKey::Metadata as i16)
                    .with_request_api_version(12)
                    .with_correlation_id(1)
                    .encode(&mut f, 2)
                    .unwrap();
                let topic = metadata_request::MetadataRequestTopic::default()
                    .with_name(Some(StrBytes::from_static_str("t").into()));
                MetadataRequest::default().with_topics(Some(vec![topic])).encode(&mut f, 12).unwrap();
                let head = format!(r#"{{"principal":"User:alice","host":"{host}"}}"#);
                let mut body = bytes::BytesMut::new();
                body.put_u32(head.len() as u32);
                body.put_slice(head.as_bytes());
                body.put_slice(&f);
                let reply = forwarded(&b, sec, body.to_vec()).await.unwrap();
                let mut r = bytes::Bytes::from(reply).slice(4..);
                ResponseHeader::decode(&mut r, 1).unwrap();
                MetadataResponse::decode(&mut r, 12).unwrap().topics[0].error_code
            }
        };
        assert_eq!(topic_error("127.0.0.1").await, 0);
        assert_eq!(topic_error("10.1.2.3").await, 29, "TOPIC_AUTHORIZATION_FAILED from another host");
        let _ = std::fs::remove_dir_all(&dir);
    }

    /// Kafka's CoordinatorRuntime fences a write by the epoch the coordinator was loaded in. A
    /// commit that passed the check under the state loaded in epoch 3 must not be appended (and
    /// acknowledged, and applied to that discarded state) once the leader is in epoch 4: the
    /// state loaded in epoch 4 never sees it and its next snapshot drops it from the log.
    #[tokio::test]
    async fn coordinator_writes_are_fenced_by_the_loaded_epoch() {
        use crate::group::offsets::Committed;
        let dir = std::env::temp_dir().join(format!("vayu-coord-fence-{}", Uuid::new_v4()));
        let b = Arc::new(broker(&dir));
        b.store.create_topic(OFFSETS_TOPIC, 1).unwrap();
        let mut state = ReplicaState {
            adding: 0,
            role: Role::Leader,
            leader_epoch: 3,
            partition_epoch: 3,
            replicas: vec![2],
            isr: vec![2],
        };
        b.store.set_replica_state(OFFSETS_TOPIC, 0, 2, &state).unwrap();
        b.groups.set_sink(sink(&b, OFFSETS_TOPIC));
        b.groups.load(0, &[], 3);
        let c = |offset| Committed { offset, leader_epoch: -1, metadata: String::new(), topic_id: None };
        b.groups.offsets().commit("g", vec![("t".into(), 0, c(1))]).await.unwrap();
        // Leadership moved away and back: epoch 4, not loaded yet.
        state.leader_epoch = 4;
        state.partition_epoch = 4;
        b.store.set_replica_state(OFFSETS_TOPIC, 0, 2, &state).unwrap();
        let end = || b.store.follower_position(OFFSETS_TOPIC, 0).unwrap().0;
        let before = end();
        assert!(b.groups.offsets().commit("g", vec![("t".into(), 0, c(2))]).await.is_err(), "stale commit fenced");
        assert_eq!(end(), before, "nothing appended");
        b.groups.load(0, &load_frames(&b, OFFSETS_TOPIC, 0).unwrap(), 4);
        b.groups.offsets().commit("g", vec![("t".into(), 0, c(3))]).await.unwrap();
        assert_eq!(b.groups.offsets().get("g", "t", 0), Some(c(3)));
        std::fs::remove_dir_all(dir).unwrap();
    }
}
