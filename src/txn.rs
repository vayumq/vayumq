// SPDX-License-Identifier: AGPL-3.0-only
// Copyright (c) 2026 Cubiconix Technologies Private Limited

//! Transaction coordinator (exactly-once): InitProducerId with a transactional id,
//! AddPartitionsToTxn (v4+: the batched broker form, verify only or add), AddOffsetsToTxn, EndTxn,
//! DescribeTransactions, ListTransactions; the transaction markers it writes on every partition of
//! a transaction; and the partition leader's side of KIP-890 (a transactional produce is verified
//! with, or under transactions V2 added to, the coordinator before it is appended).
//!
//! Kafka equivalents: `TransactionCoordinator` (request handling, the timed-out transaction abort),
//! `TransactionStateManager` (the state cache, the transaction log, loading it on failover,
//! transactional id expiration), `TransactionMarkerChannelManager` +
//! `TransactionMarkerRequestCompletionHandler` (sending markers, retrying, then writing the
//! completion), `AddPartitionsToTxnManager` + `ReplicaManager.appendRecords` (produce verification
//! and its error mapping). The state machine is `txn/state.rs`.
//!
//! Durability mirrors the group coordinator: one record per change, `len u32 | crc32c u32 | JSON`
//! with JSON `[transactional_id, metadata or null]` (latest wins on replay, null removes). A single
//! node appends them to `transaction_state.log` in the data dir (fsynced); a
//! cluster writes them to the replicated `__transaction_state` partition 0, and its leader is the
//! coordinator: it loads every record when it becomes leader, with that leader epoch as its
//! coordinator epoch (which markers carry, so a deposed coordinator's markers are refused), and
//! resumes the transactions it finds half-way (PrepareCommit / PrepareAbort). Either log is compacted
//! by rewriting it as a snapshot of the live ids (`Compaction`, offsets.rs).
//!
//! A reply to EndTxn goes out once PrepareCommit / PrepareAbort is durable (the decision); the
//! markers follow, retried until every partition has one, then CompleteCommit / CompleteAbort is
//! written. Until then the client's next request for the id gets CONCURRENT_TRANSACTIONS.

mod state;

use std::collections::{BTreeMap, HashMap, HashSet};
use std::fs;
use std::io;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicI16, AtomicI32, AtomicU64, Ordering};
use std::sync::{Arc, Mutex, OnceLock};
use std::time::Duration;

use kafka_protocol::messages::add_partitions_to_txn_response::{
    AddPartitionsToTxnPartitionResult, AddPartitionsToTxnResult, AddPartitionsToTxnTopicResult,
};
use kafka_protocol::messages::describe_transactions_response::{TopicData, TransactionState as DescribedTxn};
use kafka_protocol::messages::list_transactions_response::TransactionState as ListedTxn;
use kafka_protocol::messages::*;
use kafka_protocol::protocol::StrBytes;
use serde::{Deserialize, Serialize};

use crate::auth::{self, Authz, acl};
use crate::cluster::{OFFSETS_TOPIC, Sink, rpc};
use crate::coord_log::{self, Log};
use crate::data::{Role, TxnChecks};
use crate::server::Broker;
use state::*;
pub use state::{State, TxnMeta};

/// The internal topic whose partition-0 leader coordinates transactions (cluster mode).
pub const TXN_TOPIC: &str = "__transaction_state";
const FILE: &str = "transaction_state.log";

/// APIs this module answers, with advertised version ranges.
pub const SUPPORTED: &[(ApiKey, i16, i16)] = &[
    (ApiKey::AddPartitionsToTxn, 0, 5),
    (ApiKey::AddOffsetsToTxn, 0, 4),
    (ApiKey::EndTxn, 0, 5),
    (ApiKey::DescribeTransactions, 0, 0),
    // Limit: no v2 (transactional id regex filter)
    (ApiKey::ListTransactions, 0, 1),
    (ApiKey::DescribeProducers, 0, 0),
];

const UNKNOWN_TOPIC_OR_PARTITION: i16 = 3;
const NOT_LEADER_OR_FOLLOWER: i16 = 6;
const NETWORK_EXCEPTION: i16 = 13;
const COORDINATOR_LOAD_IN_PROGRESS: i16 = 14;
const COORDINATOR_NOT_AVAILABLE: i16 = 15;
const NOT_ENOUGH_REPLICAS: i16 = 19;
const INVALID_REQUEST: i16 = 42;
const INVALID_TRANSACTION_TIMEOUT: i16 = 50;
const TRANSACTION_COORDINATOR_FENCED: i16 = 52;
const OPERATION_NOT_ATTEMPTED: i16 = 55;
const TRANSACTIONAL_ID_NOT_FOUND: i16 = 105;

// Kafka's defaults (TransactionStateManagerConfig, TransactionLogConfig).
/// transaction.max.timeout.ms
pub const MAX_TIMEOUT_MS: i32 = 900_000;
/// transactional.id.expiration.ms: an idle transactional id is forgotten after this.
pub const ID_EXPIRATION_MS: i64 = 7 * 24 * 3600 * 1000;
/// How often timed-out transactions are aborted and idle ids expired
/// (transaction.abort.timed.out.transaction.cleanup.interval.ms is 10 s).
const TICK: Duration = Duration::from_secs(1);
/// How long a marker write or a transaction-log write may take.
const WRITE_TIMEOUT: Duration = Duration::from_secs(10);

/// The finalized `transaction.version` feature this broker advertises in ApiVersions: 2 lets
/// clients use transactions V2 (KIP-890), 0 keeps them on V1. Set once at startup.
// Limit: process-wide (one broker per process), like rpc::TLS
pub static TRANSACTION_VERSION: AtomicI16 = AtomicI16::new(2);

pub struct Coordinator {
    txns: Mutex<HashMap<String, TxnMeta>>,
    /// Ids with a change being written: other requests for them get CONCURRENT_TRANSACTIONS
    /// (TransactionMetadata.pendingState).
    pending: Mutex<HashSet<String>>,
    /// Cluster mode: the partitions of `__transaction_state` whose records are loaded here, with
    /// the leader epoch they were loaded in (their coordinator epoch).
    loaded: Mutex<HashMap<i32, i32>>,
    /// The log of each partition loaded here (partition 0 alone, a file, on a single node).
    logs: Mutex<HashMap<i32, Arc<tokio::sync::Mutex<Log>>>>,
    /// Partitions of `__transaction_state` (1 on a single node).
    count: AtomicI32,
    sink: OnceLock<Sink>,
    dir: PathBuf,
    compact_min: AtomicU64,
}

fn frame(out: &mut Vec<u8>, id: &str, m: Option<&TxnMeta>) {
    let p = serde_json::to_vec(&(id, m)).expect("invariant: metadata serializes");
    out.extend((p.len() as u32).to_be_bytes());
    out.extend(crc32c::crc32c(&p).to_be_bytes());
    out.extend(p);
}

/// Every live record of `map` that `keep` selects: replayed alone, they rebuild it.
fn snapshot(map: &HashMap<String, TxnMeta>, keep: impl Fn(&str) -> bool) -> Vec<u8> {
    let mut buf = vec![];
    for (id, m) in map.iter().filter(|(id, _)| keep(id)) {
        frame(&mut buf, id, Some(m));
    }
    buf
}

/// Replays frames into `map`; returns (bytes of whole valid frames, frame count).
fn replay(data: &[u8], map: &mut HashMap<String, TxnMeta>) -> (usize, usize) {
    let (mut at, mut n) = (0, 0);
    while let Some(h) = data.get(at..at + 8) {
        let len = u32::from_be_bytes([h[0], h[1], h[2], h[3]]) as usize;
        let crc = u32::from_be_bytes([h[4], h[5], h[6], h[7]]);
        let Some(p) = data.get(at + 8..at + 8 + len) else { break };
        let Some((id, m)) =
            (crc32c::crc32c(p) == crc).then(|| serde_json::from_slice::<(String, Option<TxnMeta>)>(p).ok()).flatten()
        else {
            break;
        };
        match m {
            Some(m) => map.insert(id, m),
            None => map.remove(&id),
        };
        (at, n) = (at + 8 + len, n + 1);
    }
    (at, n)
}

fn now_ms() -> i64 {
    crate::client::now_ms()
}

fn s(v: impl Into<String>) -> StrBytes {
    StrBytes::from_string(v.into())
}

impl Coordinator {
    /// Loads `transaction_state.log` (compacting it when it holds stale records).
    pub fn open(dir: &Path) -> io::Result<Coordinator> {
        fs::create_dir_all(dir)?;
        let path = dir.join(FILE);
        let data = match fs::read(&path) {
            Ok(d) => d,
            Err(e) if e.kind() == io::ErrorKind::NotFound => vec![],
            Err(e) => return Err(e),
        };
        let mut map = HashMap::new();
        let (at, n) = replay(&data, &mut map);
        if at < data.len() {
            tracing::warn!("{}: dropping {} bytes of torn/corrupt tail", path.display(), data.len() - at);
        }
        let rewrite = (at < data.len() || n != map.len()).then(|| snapshot(&map, |_| true));
        let log = coord_log::open_file(dir, FILE, at, rewrite)?;
        if !map.is_empty() {
            tracing::info!("loaded {} transactional ids", map.len());
        }
        Ok(Coordinator {
            txns: Mutex::new(map),
            pending: Mutex::new(HashSet::new()),
            loaded: Mutex::new(HashMap::new()),
            logs: Mutex::new(HashMap::from([(0, Arc::new(tokio::sync::Mutex::new(log)))])),
            count: AtomicI32::new(1),
            sink: OnceLock::new(),
            dir: dir.to_path_buf(),
            compact_min: AtomicU64::new(coord_log::compact_min()),
        })
    }

    /// Cluster mode: records go to `__transaction_state`; nothing is served until loaded.
    pub fn set_sink(&self, sink: Sink) {
        let _ = self.sink.set(sink);
        self.txns.lock().unwrap().clear();
        self.logs.lock().unwrap().clear();
    }

    /// The coordinator partition of a transactional id.
    pub fn partition(&self, id: &str) -> i32 {
        crate::cluster::partition_for(id, self.count.load(Ordering::Relaxed))
    }

    /// Cluster mode: became coordinator of partition `p` (its leader in `epoch`).
    pub fn load(&self, p: i32, frames: &[u8], epoch: i32) {
        let mut map = HashMap::new();
        replay(frames, &mut map);
        tracing::info!(
            "transaction coordinator: loaded {} transactional ids from {TXN_TOPIC}-{p} (epoch {epoch})",
            map.len()
        );
        {
            let mut txns = self.txns.lock().unwrap();
            txns.retain(|id, _| self.partition(id) != p);
            txns.extend(map.into_iter().filter(|(id, _)| self.partition(id) == p));
        }
        let log = Arc::new(tokio::sync::Mutex::new(Log::replicated(frames.len(), epoch)));
        self.logs.lock().unwrap().insert(p, log);
        self.loaded.lock().unwrap().insert(p, epoch);
    }

    pub fn unload(&self, p: i32) {
        if self.loaded.lock().unwrap().remove(&p).is_some() {
            self.txns.lock().unwrap().retain(|id, _| self.partition(id) != p);
            self.logs.lock().unwrap().remove(&p);
            tracing::info!("transaction coordinator: {TXN_TOPIC}-{p} moved to another node");
        }
    }

    fn loaded_epoch(&self, p: i32) -> Option<i32> {
        self.loaded.lock().unwrap().get(&p).copied()
    }

    /// Cluster mode: this node leads a partition it has not loaded yet.
    fn loading(&self, b: &Broker) -> bool {
        let Some(c) = &b.cluster else { return false };
        let n = c.topic_info(TXN_TOPIC).map_or(0, |(_, n)| n);
        (0..n).any(|p| matches!(b.store.replica_role(TXN_TOPIC, p), Some((Role::Leader, e)) if self.loaded_epoch(p) != Some(e)))
    }

    /// The coordinator epoch when this node serves transactional id `id` now, else the error to
    /// answer.
    fn epoch(&self, b: &Broker, id: &str) -> Result<i32, i16> {
        if b.cluster.is_none() {
            return Ok(0);
        }
        let p = self.partition(id);
        match b.store.replica_role(TXN_TOPIC, p) {
            Some((Role::Leader, e)) if self.loaded_epoch(p) == Some(e) => Ok(e),
            Some((Role::Leader, _)) => Err(COORDINATOR_LOAD_IN_PROGRESS),
            _ => Err(NOT_COORDINATOR),
        }
    }

    pub fn get(&self, id: &str) -> Option<TxnMeta> {
        self.txns.lock().unwrap().get(id).cloned()
    }

    /// Writes `m` (None: the id is removed) durably, then runs `apply` before the next write can
    /// start, so memory changes in log order and a compaction snapshot sees every write.
    async fn persist<T>(&self, id: &str, m: Option<&TxnMeta>, apply: impl FnOnce() -> T) -> io::Result<T> {
        let p = self.partition(id);
        let log = self.logs.lock().unwrap().get(&p).cloned();
        let log = log.ok_or_else(|| io::Error::other(format!("{TXN_TOPIC}-{p} is not loaded here")))?;
        let mut log = log.lock().await;
        let mut buf = vec![];
        frame(&mut buf, id, m);
        log.append(self.sink.get(), p, buf, "the transaction log").await?;
        let out = apply();
        let min = self.compact_min.load(Ordering::Relaxed);
        let snapshot = || snapshot(&self.txns.lock().unwrap(), |id| self.partition(id) == p);
        log.compact_if_due(self.sink.get(), p, min, (&self.dir, FILE), snapshot).await;
        Ok(out)
    }

    /// Decide under the lock (`f` sees the current metadata, None for an unknown id, and returns
    /// what to write, if anything), then write it durably and apply it
    /// (TransactionStateManager.appendTransactionToLog). One change per id at a time.
    async fn transit<T>(
        &self,
        b: &Broker,
        id: &str,
        f: impl FnOnce(Option<&TxnMeta>) -> Result<(Option<TxnMeta>, T), i16>,
    ) -> Result<T, i16> {
        let epoch = self.epoch(b, id)?;
        let (new, out) = {
            let txns = self.txns.lock().unwrap();
            let mut pending = self.pending.lock().unwrap();
            if pending.contains(id) {
                return Err(CONCURRENT_TRANSACTIONS);
            }
            let (new, out) = f(txns.get(id))?;
            if new.is_some() {
                pending.insert(id.to_string());
            }
            (new, out)
        };
        let Some(new) = new else { return Ok(out) };
        let res = self
            .persist(id, Some(&new), || {
                let mut txns = self.txns.lock().unwrap();
                self.pending.lock().unwrap().remove(id);
                if self.epoch(b, id) != Ok(epoch) {
                    return Err(NOT_COORDINATOR);
                }
                txns.insert(id.to_string(), new.clone());
                Ok(out)
            })
            .await;
        match res {
            Ok(res) => res,
            Err(e) => {
                self.pending.lock().unwrap().remove(id);
                tracing::warn!("transactional id {id}: writing the transaction log failed: {e}");
                Err(COORDINATOR_NOT_AVAILABLE)
            }
        }
    }
}

// ---------------------------------------------------------------------------
// Background work: timeouts, expiry, completing transactions, failover

/// Starts the timer (timed-out transactions, idle id expiry) and resumes half-done transactions;
/// in cluster mode also follows the leadership of each `__transaction_state` partition (load /
/// unload).
pub fn spawn(b: Arc<Broker>) {
    if b.cluster.is_some() {
        b.txn.set_sink(crate::cluster::sink(&b, TXN_TOPIC));
    } else {
        resume(&b, 0, 0);
    }
    tokio::spawn(async move {
        loop {
            tokio::time::sleep(if b.cluster.is_some() { Duration::from_millis(250) } else { TICK }).await;
            if let Some(c) = &b.cluster {
                let n = c.topic_info(TXN_TOPIC).map_or(0, |(_, n)| n);
                b.txn.count.store(n.max(1), Ordering::Relaxed);
                for p in 0..n {
                    match b.store.replica_role(TXN_TOPIC, p) {
                        Some((Role::Leader, e)) if b.txn.loaded_epoch(p) != Some(e) => {
                            match crate::cluster::load_frames(&b, TXN_TOPIC, p) {
                                Ok(frames) => {
                                    b.txn.load(p, &frames, e);
                                    resume(&b, p, e);
                                }
                                Err(code) => tracing::warn!("loading transactions from {TXN_TOPIC}-{p}: error {code}"),
                            }
                        }
                        Some((Role::Leader, _)) => {}
                        _ => b.txn.unload(p),
                    }
                }
            }
            tick(&b).await;
        }
    });
}

/// A new coordinator of partition `p` finishes what its predecessor decided
/// (TransactionStateManager.loadTransactionsForTxnTopicPartition).
fn resume(b: &Arc<Broker>, p: i32, epoch: i32) {
    let ids: Vec<String> = b
        .txn
        .txns
        .lock()
        .unwrap()
        .iter()
        .filter(|(id, m)| b.txn.partition(id) == p && matches!(m.state, State::PrepareCommit | State::PrepareAbort))
        .map(|(id, _)| id.clone())
        .collect();
    for id in ids {
        tokio::spawn(complete_txn(b.clone(), id, epoch));
    }
}

/// abortTimedOutTransactions and removeExpiredTransactionalIds.
async fn tick(b: &Arc<Broker>) {
    let now = now_ms();
    let (timed_out, expired): (Vec<String>, Vec<String>) = {
        let txns = b.txn.txns.lock().unwrap();
        let t = txns
            .iter()
            .filter(|(_, m)| m.state == State::Ongoing && m.start_ms + m.timeout_ms as i64 <= now)
            .map(|(id, _)| id.clone())
            .collect();
        let e = txns
            .iter()
            .filter(|(_, m)| m.state.idle() && m.update_ms + ID_EXPIRATION_MS <= now)
            .map(|(id, _)| id.clone())
            .collect();
        (t, e)
    };
    for id in timed_out {
        let Ok(epoch) = b.txn.epoch(b, &id) else { continue };
        let res = b
            .txn
            .transit(b, &id, |m| match m {
                Some(m) if m.state == State::Ongoing && m.start_ms + m.timeout_ms as i64 <= now => {
                    Ok((Some(fence_abort(m, now)), true))
                }
                _ => Ok((None, false)),
            })
            .await;
        if res == Ok(true) {
            tracing::info!("transactional id {id}: transaction timed out; aborting it and fencing its producer");
            tokio::spawn(complete_txn(b.clone(), id, epoch));
        }
    }
    for id in expired {
        let Ok(epoch) = b.txn.epoch(b, &id) else { continue };
        let claimed = {
            let txns = b.txn.txns.lock().unwrap();
            let mut pending = b.txn.pending.lock().unwrap();
            let idle = txns.get(&id).is_some_and(|m| m.state.idle() && m.update_ms + ID_EXPIRATION_MS <= now);
            idle && pending.insert(id.clone())
        };
        if !claimed {
            continue;
        }
        let _ = b
            .txn
            .persist(&id, None, || {
                if b.txn.epoch(b, &id) == Ok(epoch) {
                    b.txn.txns.lock().unwrap().remove(&id);
                    tracing::info!("transactional id {id}: expired after {ID_EXPIRATION_MS} ms idle");
                }
            })
            .await;
        b.txn.pending.lock().unwrap().remove(&id);
    }
}

/// Sends the markers of a PrepareCommit / PrepareAbort transaction until every partition has
/// one, then writes its completion (TransactionMarkerChannelManager). Stops when this node is no
/// longer the coordinator of `epoch`: the next one resumes it.
async fn complete_txn(b: Arc<Broker>, id: String, epoch: i32) {
    let Some(m) = b.txn.get(&id).filter(|m| matches!(m.state, State::PrepareCommit | State::PrepareAbort)) else {
        return;
    };
    let commit = m.state == State::PrepareCommit;
    let mut left: Vec<(String, i32)> = m.partitions.iter().cloned().collect();
    let mut delay = Duration::from_millis(50);
    while !left.is_empty() {
        if b.txn.epoch(&b, &id) != Ok(epoch) {
            return;
        }
        let codes = send_markers(&b, m.pid, m.epoch, epoch, commit, m.tv2, &left).await;
        let mut retry = vec![];
        for (p, code) in left.into_iter().zip(codes) {
            match code {
                0 => {}
                // TransactionMarkerRequestCompletionHandler: a newer producer epoch or coordinator
                // means this transaction is settled elsewhere.
                INVALID_PRODUCER_EPOCH => {
                    tracing::warn!("{id}: marker for {}-{} refused: newer producer epoch", p.0, p.1)
                }
                TRANSACTION_COORDINATOR_FENCED => {
                    tracing::warn!("{id}: marker for {}-{} refused: a newer coordinator", p.0, p.1);
                    return;
                }
                UNKNOWN_TOPIC_OR_PARTITION if !topic_exists(&b, &p.0) => {} // deleted since
                _ => retry.push(p),
            }
        }
        left = retry;
        if !left.is_empty() {
            tokio::time::sleep(delay).await;
            delay = (delay * 2).min(Duration::from_secs(2));
        }
    }
    loop {
        let res = b
            .txn
            .transit(&b, &id, |cur| match cur {
                Some(cur) if *cur == m => Ok((Some(complete(cur, now_ms())), ())),
                _ => Err(INVALID_TXN_STATE),
            })
            .await;
        match res {
            Err(CONCURRENT_TRANSACTIONS) | Err(COORDINATOR_NOT_AVAILABLE) => {
                tokio::time::sleep(Duration::from_millis(100)).await
            }
            _ => return,
        }
    }
}

fn topic_exists(b: &Broker, topic: &str) -> bool {
    topic == OFFSETS_TOPIC
        || match &b.cluster {
            Some(c) => c.meta().topics.contains_key(topic),
            None => b.store.topic(topic).is_some(),
        }
}

/// Internal requests between brokers (`rpc::TXN`).
#[derive(Serialize, Deserialize)]
enum Rpc {
    /// To the coordinator: AddPartitionsToTxn v4+ for one transaction (verify only, or add).
    Verify { id: String, pid: i64, epoch: i16, parts: Vec<(String, i32)>, add: bool },
    /// To a partition leader: WriteTxnMarkers for one producer.
    Markers { pid: i64, epoch: i16, coord_epoch: i32, commit: bool, tv2: bool, parts: Vec<(String, i32)> },
}

/// Serves `rpc::TXN`: the reply is the per-partition error codes, in request order.
pub async fn handle_rpc(b: &Arc<Broker>, body: &[u8]) -> io::Result<Vec<u8>> {
    let codes = match serde_json::from_slice(body).map_err(io::Error::other)? {
        Rpc::Verify { id, pid, epoch, parts, add } => verify_local(b, &id, pid, epoch, &parts, add).await,
        Rpc::Markers { pid, epoch, coord_epoch, commit, tv2, parts } => {
            write_markers(b, pid, epoch, coord_epoch, commit, tv2, &parts).await
        }
    };
    serde_json::to_vec(&codes).map_err(io::Error::other)
}

async fn call(b: &Broker, node: i32, req: &Rpc, n: usize) -> Vec<i16> {
    let Some(addr) = b.cluster.as_ref().and_then(|c| c.peers.get(&node)) else { return vec![NETWORK_EXCEPTION; n] };
    // Limit: a fresh internal connection per call; pool them if transaction rates make that show
    let mut conn = rpc::Conn::new(addr.clone());
    let body = serde_json::to_vec(req).expect("invariant: serializes");
    match conn.call(rpc::TXN, &body, WRITE_TIMEOUT + Duration::from_secs(5)).await {
        Ok(out) => serde_json::from_slice::<Vec<i16>>(&out).ok().filter(|v| v.len() == n),
        Err(_) => None,
    }
    .unwrap_or_else(|| vec![NETWORK_EXCEPTION; n])
}

/// The node leading `topic`-`p` (cluster mode), None when it has no leader.
fn leader(b: &Broker, topic: &str, p: i32) -> Option<i32> {
    let c = b.cluster.as_ref()?;
    c.leader_node(topic, p).map(|l| l.0)
}

/// Markers for every partition in `parts`, sent to their leaders in parallel. Returns the error
/// code of each.
async fn send_markers(
    b: &Arc<Broker>,
    pid: i64,
    epoch: i16,
    coord_epoch: i32,
    commit: bool,
    tv2: bool,
    parts: &[(String, i32)],
) -> Vec<i16> {
    let mut by_node: BTreeMap<i32, Vec<usize>> = BTreeMap::new();
    let mut codes = vec![NOT_LEADER_OR_FOLLOWER; parts.len()];
    for (i, (t, p)) in parts.iter().enumerate() {
        let node = if b.cluster.is_some() { leader(b, t, *p) } else { Some(b.node_id) };
        match node {
            Some(n) => by_node.entry(n).or_default().push(i),
            None if !topic_exists(b, t) => codes[i] = UNKNOWN_TOPIC_OR_PARTITION,
            None => {}
        }
    }
    let calls = by_node.into_iter().map(|(node, idx)| {
        let mine: Vec<(String, i32)> = idx.iter().map(|&i| parts[i].clone()).collect();
        async move {
            let out = if node == b.node_id {
                write_markers(b, pid, epoch, coord_epoch, commit, tv2, &mine).await
            } else {
                let req = Rpc::Markers { pid, epoch, coord_epoch, commit, tv2, parts: mine };
                call(b, node, &req, idx.len()).await
            };
            (idx, out)
        }
    });
    for (idx, out) in futures_util::future::join_all(calls).await {
        for (i, code) in idx.into_iter().zip(out) {
            codes[i] = code;
        }
    }
    codes
}

/// Partition leader side of WriteTxnMarkers (KafkaApis.handleWriteTxnMarkersRequest): a control
/// batch on each data partition; on the offsets partition the group coordinator applies or drops
/// the producer's pending transactional commits.
async fn write_markers(
    b: &Arc<Broker>,
    pid: i64,
    epoch: i16,
    coord_epoch: i32,
    commit: bool,
    tv2: bool,
    parts: &[(String, i32)],
) -> Vec<i16> {
    let writes = parts.iter().map(|(t, p)| async move {
        if t == OFFSETS_TOPIC {
            return b.groups.complete_txn(b, pid, epoch, tv2, commit, *p).await.err().unwrap_or(0);
        }
        b.store.write_marker(t, *p, pid, epoch, coord_epoch, commit, tv2, WRITE_TIMEOUT).await
    });
    futures_util::future::join_all(writes).await
}

// ---------------------------------------------------------------------------
// Partition leader side of KIP-890

/// Verifies with the transaction coordinator that `parts` are in the open transaction of
/// `id` / `pid` / `epoch`, or (`add`, transactions V2) adds them. Per partition: 0 or the error.
pub async fn verify(
    b: &Arc<Broker>,
    id: &str,
    pid: i64,
    epoch: i16,
    parts: Vec<(String, i32)>,
    add: bool,
) -> HashMap<(String, i32), i16> {
    let node = match &b.cluster {
        None => Some(b.node_id),
        Some(c) => c.coordinator(TXN_TOPIC, id).map(|l| l.0),
    };
    let codes = match node {
        None => vec![COORDINATOR_NOT_AVAILABLE; parts.len()],
        Some(n) if n == b.node_id => verify_local(b, id, pid, epoch, &parts, add).await,
        Some(n) => {
            let req = Rpc::Verify { id: id.to_string(), pid, epoch, parts: parts.clone(), add };
            call(b, n, &req, parts.len()).await
        }
    };
    parts.into_iter().zip(codes).collect()
}

async fn verify_local(b: &Arc<Broker>, id: &str, pid: i64, epoch: i16, parts: &[(String, i32)], add: bool) -> Vec<i16> {
    if add {
        let res = b
            .txn
            .transit(b, id, |m| {
                let m = m.ok_or(INVALID_PRODUCER_ID_MAPPING)?;
                Ok((add_partitions(m, pid, epoch, parts, true, now_ms())?, ()))
            })
            .await;
        return vec![res.err().unwrap_or(0); parts.len()];
    }
    if let Err(code) = b.txn.epoch(b, id) {
        return vec![code; parts.len()];
    }
    if b.txn.pending.lock().unwrap().contains(id) {
        return vec![CONCURRENT_TRANSACTIONS; parts.len()];
    }
    match b.txn.get(id) {
        None => vec![INVALID_PRODUCER_ID_MAPPING; parts.len()],
        Some(m) => state::verify(&m, pid, epoch, parts),
    }
}

/// The error a producer sees when verification failed (AddPartitionsToTxnManager and
/// ReplicaManager.appendRecords): coordinator trouble is retriable as NOT_ENOUGH_REPLICAS, a
/// fenced producer gets INVALID_PRODUCER_EPOCH, and clients that predate TRANSACTION_ABORTABLE
/// (`generic` false) get INVALID_TXN_STATE.
fn client_error(code: i16, generic: bool) -> i16 {
    match code {
        NETWORK_EXCEPTION
        | COORDINATOR_LOAD_IN_PROGRESS
        | COORDINATOR_NOT_AVAILABLE
        | NOT_COORDINATOR
        | CONCURRENT_TRANSACTIONS => NOT_ENOUGH_REPLICAS,
        PRODUCER_FENCED => INVALID_PRODUCER_EPOCH,
        TRANSACTION_ABORTABLE if !generic => INVALID_TXN_STATE,
        c => c,
    }
}

/// `verify`, retrying while the previous transaction is still completing when adding (TV2: the
/// client may produce for its next transaction before the markers of the last one are out), and
/// with the errors mapped for the client. `generic`: the client understands TRANSACTION_ABORTABLE.
pub async fn verify_for_client(
    b: &Arc<Broker>,
    id: &str,
    pid: i64,
    epoch: i16,
    parts: Vec<(String, i32)>,
    add: bool,
    generic: bool,
) -> HashMap<(String, i32), i16> {
    let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
    loop {
        let out = verify(b, id, pid, epoch, parts.clone(), add).await;
        let busy = out.values().any(|c| *c == CONCURRENT_TRANSACTIONS);
        if !(add && busy && tokio::time::Instant::now() < deadline) {
            return out.into_iter().map(|(p, c)| (p, client_error(c, generic))).collect();
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
}

/// Before a transactional produce is appended: per partition, nothing to check (the transaction
/// is already open there), the guard to append with once the coordinator confirmed the
/// partition (Produce v12+: added it), or the error to answer.
pub async fn verify_produce(b: &Arc<Broker>, r: &ProduceRequest, version: i16) -> TxnChecks {
    let mut out = TxnChecks::new();
    let Some(id) = r.transactional_id.as_deref() else { return out };
    // ReplicaManager.handleProduceAppend: the transactional batches of every partition must
    // belong to one (producer id, epoch), or the request is refused (InvalidPidMappingException).
    let mut producers = std::collections::HashSet::new();
    for t in &r.topic_data {
        for p in &t.partition_data {
            let mut b = p.records.as_deref().unwrap_or_default();
            while b.len() >= 61 {
                if i16::from_be_bytes([b[21], b[22]]) & 0x10 != 0 {
                    producers.insert(b[43..53].to_vec());
                }
                let next = 12 + i32::from_be_bytes([b[8], b[9], b[10], b[11]]).max(0) as usize;
                b = b.get(next..).unwrap_or_default();
            }
        }
    }
    if producers.len() > 1 {
        for t in &r.topic_data {
            for p in &t.partition_data {
                out.insert((t.name.to_string(), p.index), Err(INVALID_PRODUCER_ID_MAPPING));
            }
        }
        return out;
    }
    let mut wanted = vec![];
    let mut producer = None;
    for t in &r.topic_data {
        for p in &t.partition_data {
            let records = p.records.as_deref().unwrap_or_default();
            if records.len() < 61 {
                continue; // validation answers it
            }
            let (pid, epoch) = (
                i64::from_be_bytes(records[43..51].try_into().expect("invariant: 8 bytes")),
                i16::from_be_bytes([records[51], records[52]]),
            );
            let key = (t.name.to_string(), p.index);
            match b.store.start_verification(&key.0, key.1, pid, epoch) {
                Ok(Some(guard)) => {
                    producer = Some((pid, epoch));
                    wanted.push((key.clone(), guard));
                }
                Ok(None) => {}
                Err(code) => {
                    out.insert(key, Err(code));
                }
            }
        }
    }
    let Some((pid, epoch)) = producer else { return out };
    let parts: Vec<(String, i32)> = wanted.iter().map(|w| w.0.clone()).collect();
    let codes = verify_for_client(b, id, pid, epoch, parts, version >= 12, version >= 11).await;
    for (key, guard) in wanted {
        let code = codes.get(&key).copied().unwrap_or(NOT_ENOUGH_REPLICAS);
        out.insert(key, if code == 0 { Ok(Some(guard)) } else { Err(code) });
    }
    out
}

// ---------------------------------------------------------------------------
// API handlers

/// Older clients know INVALID_PRODUCER_EPOCH, not PRODUCER_FENCED (KafkaApis).
fn fenced_for(code: i16, version: i16, since: i16) -> i16 {
    if code == PRODUCER_FENCED && version < since { INVALID_PRODUCER_EPOCH } else { code }
}

/// InitProducerId with a transactional id (TransactionCoordinator.handleInitProducerId).
pub async fn init_producer_id(b: &Arc<Broker>, r: InitProducerIdRequest, v: i16, az: &Authz) -> InitProducerIdResponse {
    let resp = InitProducerIdResponse::default().with_producer_id((-1).into()).with_producer_epoch(-1);
    let id = r.transactional_id.as_ref().map_or(String::new(), |t| t.to_string());
    if !az.ok(acl::WRITE, acl::TRANSACTIONAL_ID, &id) {
        return resp.with_error_code(auth::TRANSACTIONAL_ID_AUTHORIZATION_FAILED);
    }
    if id.is_empty() {
        return resp.with_error_code(INVALID_REQUEST);
    }
    if r.transaction_timeout_ms <= 0 || r.transaction_timeout_ms > MAX_TIMEOUT_MS {
        return resp.with_error_code(INVALID_TRANSACTION_TIMEOUT);
    }
    let expected = (r.producer_id.0 >= 0).then_some((r.producer_id.0, r.producer_epoch));
    let now = now_ms();
    let alloc = || {
        b.store.alloc_producer_id().map_err(|e| {
            tracing::error!("persist producer id: {e}");
            COORDINATOR_NOT_AVAILABLE
        })
    };
    let res = b
        .txn
        .transit(b, &id, |m| {
            let fresh;
            let m = match m {
                Some(m) => m,
                None => {
                    fresh = TxnMeta::new(alloc()?, now);
                    &fresh
                }
            };
            match init(m, expected, r.transaction_timeout_ms, now, alloc)? {
                Init::Ready(n) => {
                    let out = Ok((n.pid, n.epoch));
                    Ok((Some(n), out))
                }
                Init::Fence(n) => Ok((Some(n), Err(CONCURRENT_TRANSACTIONS))),
            }
        })
        .await;
    match res {
        Ok(Ok((pid, epoch))) => resp.with_producer_id(pid.into()).with_producer_epoch(epoch),
        Ok(Err(code)) => {
            // The open transaction is being aborted: the client retries after it completed.
            if let Ok(e) = b.txn.epoch(b, &id) {
                tokio::spawn(complete_txn(b.clone(), id, e));
            }
            resp.with_error_code(code)
        }
        Err(code) => resp.with_error_code(fenced_for(code, v, 4)),
    }
}

/// Adds partitions to the open transaction (or opens it). Returns the error code.
async fn add(b: &Arc<Broker>, id: &str, pid: i64, epoch: i16, parts: &[(String, i32)]) -> i16 {
    b.txn
        .transit(b, id, |m| {
            let m = m.ok_or(INVALID_PRODUCER_ID_MAPPING)?;
            Ok((add_partitions(m, pid, epoch, parts, false, now_ms())?, ()))
        })
        .await
        .err()
        .unwrap_or(0)
}

fn topic_results(
    topics: &[kafka_protocol::messages::add_partitions_to_txn_request::AddPartitionsToTxnTopic],
    code: impl Fn(&str, i32) -> i16,
) -> Vec<AddPartitionsToTxnTopicResult> {
    topics
        .iter()
        .map(|t| {
            let parts = t
                .partitions
                .iter()
                .map(|&p| {
                    AddPartitionsToTxnPartitionResult::default()
                        .with_partition_index(p)
                        .with_partition_error_code(code(t.name.as_str(), p))
                })
                .collect();
            AddPartitionsToTxnTopicResult::default().with_name(t.name.clone()).with_results_by_partition(parts)
        })
        .collect()
}

pub async fn add_partitions_to_txn(
    b: &Arc<Broker>,
    r: AddPartitionsToTxnRequest,
    v: i16,
    az: &Authz,
) -> AddPartitionsToTxnResponse {
    if v >= 4 {
        // Broker-to-broker (KIP-890): CLUSTER_ACTION, a batch of transactions, verify only or add.
        if !az.cluster(acl::CLUSTER_ACTION) {
            return AddPartitionsToTxnResponse::default().with_error_code(auth::CLUSTER_AUTHORIZATION_FAILED);
        }
        let mut results = vec![];
        for t in r.transactions {
            let parts: Vec<(String, i32)> =
                t.topics.iter().flat_map(|tp| tp.partitions.iter().map(|p| (tp.name.to_string(), *p))).collect();
            let codes = verify(b, &t.transactional_id, t.producer_id.0, t.producer_epoch, parts, !t.verify_only).await;
            let topics = topic_results(&t.topics, |name, p| codes.get(&(name.to_string(), p)).copied().unwrap_or(0));
            results.push(
                AddPartitionsToTxnResult::default()
                    .with_transactional_id(t.transactional_id)
                    .with_topic_results(topics),
            );
        }
        return AddPartitionsToTxnResponse::default().with_results_by_transaction(results);
    }
    let id = r.v3_and_below_transactional_id.to_string();
    let topics = &r.v3_and_below_topics;
    // KafkaApis.handleAddPartitionsToTxnRequest: any failed check fails the whole request, the
    // other partitions get OPERATION_NOT_ATTEMPTED.
    let code = if !az.ok(acl::WRITE, acl::TRANSACTIONAL_ID, &id) {
        auth::TRANSACTIONAL_ID_AUTHORIZATION_FAILED
    } else {
        let bad = |t: &str, p: i32| {
            if !az.topic(acl::WRITE, t) {
                auth::TOPIC_AUTHORIZATION_FAILED
            } else if b.store.topic(t).is_none_or(|i| !(0..i.partitions).contains(&p)) && !topic_exists(b, t) {
                UNKNOWN_TOPIC_OR_PARTITION
            } else {
                0
            }
        };
        if topics.iter().any(|t| t.partitions.iter().any(|&p| bad(t.name.as_str(), p) != 0)) {
            let res = topic_results(topics, |t, p| match bad(t, p) {
                0 => OPERATION_NOT_ATTEMPTED,
                c => c,
            });
            return AddPartitionsToTxnResponse::default().with_results_by_topic_v3_and_below(res);
        }
        let parts: Vec<(String, i32)> =
            topics.iter().flat_map(|t| t.partitions.iter().map(|p| (t.name.to_string(), *p))).collect();
        add(b, &id, r.v3_and_below_producer_id.0, r.v3_and_below_producer_epoch, &parts).await
    };
    let code = fenced_for(code, v, 2);
    AddPartitionsToTxnResponse::default().with_results_by_topic_v3_and_below(topic_results(topics, |_, _| code))
}

pub async fn add_offsets_to_txn(
    b: &Arc<Broker>,
    r: AddOffsetsToTxnRequest,
    v: i16,
    az: &Authz,
) -> AddOffsetsToTxnResponse {
    let id = r.transactional_id.to_string();
    let code = if !az.ok(acl::WRITE, acl::TRANSACTIONAL_ID, &id) {
        auth::TRANSACTIONAL_ID_AUTHORIZATION_FAILED
    } else if !az.group(acl::READ, &r.group_id) {
        auth::GROUP_AUTHORIZATION_FAILED
    } else {
        // The group's partition of __consumer_offsets joins the transaction.
        match crate::group::offsets_partition(b, &r.group_id) {
            Some(p) => add(b, &id, r.producer_id.0, r.producer_epoch, &[(OFFSETS_TOPIC.to_string(), p)]).await,
            None => COORDINATOR_NOT_AVAILABLE,
        }
    };
    AddOffsetsToTxnResponse::default().with_error_code(fenced_for(code, v, 2))
}

pub async fn end_txn(b: &Arc<Broker>, r: EndTxnRequest, v: i16, az: &Authz) -> EndTxnResponse {
    let resp = EndTxnResponse::default().with_producer_id((-1).into()).with_producer_epoch(-1);
    let id = r.transactional_id.to_string();
    if !az.ok(acl::WRITE, acl::TRANSACTIONAL_ID, &id) {
        return resp.with_error_code(auth::TRANSACTIONAL_ID_AUTHORIZATION_FAILED);
    }
    if id.is_empty() {
        return resp.with_error_code(INVALID_REQUEST);
    }
    let tv2 = v > 4;
    let (pid, epoch, commit) = (r.producer_id.0, r.producer_epoch, r.committed);
    let alloc = || b.store.alloc_producer_id().map_err(|_| COORDINATOR_NOT_AVAILABLE);
    let res = b
        .txn
        .transit(b, &id, |m| {
            let m = m.ok_or(INVALID_PRODUCER_ID_MAPPING)?;
            Ok(match end(m, pid, epoch, commit, tv2, now_ms(), alloc)? {
                End::Done(p, e) => (None, (p, e, false)),
                End::Prepare(n) => {
                    let (p, e) = end_reply(&n);
                    (Some(n), (p, e, true))
                }
            })
        })
        .await;
    match res {
        Ok((p, e, wrote)) => {
            if wrote && let Ok(ce) = b.txn.epoch(b, &id) {
                tokio::spawn(complete_txn(b.clone(), id, ce));
            }
            if tv2 { resp.with_producer_id(p.into()).with_producer_epoch(e) } else { resp }
        }
        Err(code) => resp.with_error_code(fenced_for(code, v, 2)),
    }
}

pub async fn describe_transactions(
    b: &Arc<Broker>,
    r: DescribeTransactionsRequest,
    _v: i16,
    az: &Authz,
) -> DescribeTransactionsResponse {
    let states = r
        .transactional_ids
        .into_iter()
        .map(|id| {
            let d = DescribedTxn::default()
                .with_transactional_id(id.clone())
                .with_transaction_state(s(""))
                .with_transaction_start_time_ms(-1)
                .with_producer_id((-1).into())
                .with_producer_epoch(-1);
            if !az.ok(acl::DESCRIBE, acl::TRANSACTIONAL_ID, &id) {
                return d.with_error_code(auth::TRANSACTIONAL_ID_AUTHORIZATION_FAILED);
            }
            if let Err(code) = b.txn.epoch(b, &id) {
                return d.with_error_code(code);
            }
            let Some(m) = b.txn.get(&id) else { return d.with_error_code(TRANSACTIONAL_ID_NOT_FOUND) };
            let mut topics: BTreeMap<&str, Vec<i32>> = BTreeMap::new();
            for (t, p) in &m.partitions {
                // KafkaApis drops the topics the caller may not describe.
                if az.topic(acl::DESCRIBE, t) {
                    topics.entry(t).or_default().push(*p);
                }
            }
            let topics = topics
                .into_iter()
                .map(|(t, ps)| TopicData::default().with_topic(TopicName(s(t))).with_partitions(ps))
                .collect();
            d.with_transaction_state(s(m.state.name()))
                .with_transaction_timeout_ms(m.timeout_ms)
                .with_transaction_start_time_ms(m.start_ms)
                .with_producer_id(m.pid.into())
                .with_producer_epoch(m.epoch)
                .with_topics(topics)
        })
        .collect();
    DescribeTransactionsResponse::default().with_transaction_states(states)
}

pub async fn list_transactions(
    b: &Arc<Broker>,
    r: ListTransactionsRequest,
    _v: i16,
    az: &Authz,
) -> ListTransactionsResponse {
    let resp = ListTransactionsResponse::default();
    let unknown: Vec<StrBytes> =
        r.state_filters.iter().filter(|f| !State::ALL.iter().any(|s| s.name() == f.as_str())).cloned().collect();
    // Lists the ids of the partitions loaded here (TransactionStateManager.listTransactionStates).
    if b.txn.loading(b) {
        return resp.with_error_code(COORDINATOR_LOAD_IN_PROGRESS);
    }
    let now = now_ms();
    let txns = b.txn.txns.lock().unwrap();
    let mut listed: Vec<ListedTxn> = txns
        .iter()
        .filter(|(_, m)| r.state_filters.is_empty() || r.state_filters.iter().any(|f| f.as_str() == m.state.name()))
        .filter(|(_, m)| r.producer_id_filters.is_empty() || r.producer_id_filters.iter().any(|p| p.0 == m.pid))
        // v1: only transactions running longer than duration_filter ms.
        .filter(|(_, m)| r.duration_filter < 0 || (m.start_ms >= 0 && now - m.start_ms >= r.duration_filter))
        .filter(|(id, _)| az.ok(acl::DESCRIBE, acl::TRANSACTIONAL_ID, id))
        .map(|(id, m)| {
            ListedTxn::default()
                .with_transactional_id(TransactionalId(s(id.as_str())))
                .with_producer_id(m.pid.into())
                .with_transaction_state(s(m.state.name()))
        })
        .collect();
    listed.sort_by(|a, b| a.transactional_id.as_str().cmp(b.transactional_id.as_str()));
    resp.with_unknown_state_filters(unknown).with_transaction_states(listed)
}

/// DescribeProducers: READ on each topic (KafkaApis.handleDescribeProducersRequest).
pub async fn describe_producers(
    b: &Arc<Broker>,
    mut r: DescribeProducersRequest,
    v: i16,
    az: &Authz,
) -> DescribeProducersResponse {
    use kafka_protocol::messages::describe_producers_response::{PartitionResponse, TopicResponse};
    let mut denied = vec![];
    r.topics.retain(|t| {
        let ok = az.topic(acl::READ, &t.name);
        if !ok {
            let parts = t
                .partition_indexes
                .iter()
                .map(|&p| {
                    PartitionResponse::default()
                        .with_partition_index(p)
                        .with_error_code(auth::TOPIC_AUTHORIZATION_FAILED)
                })
                .collect();
            denied.push(TopicResponse::default().with_name(t.name.clone()).with_partitions(parts));
        }
        ok
    });
    let mut resp = crate::data::describe_producers(b, r, v).await;
    resp.topics.extend(denied);
    resp
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Records replay latest-wins, a null removes, and open compacts the log to live ids.
    #[test]
    fn log_replay_and_compaction() {
        let dir = std::env::temp_dir().join(format!("vayumq-txnlog-{}", std::process::id()));
        let _ = fs::remove_dir_all(&dir);
        fs::create_dir_all(&dir).unwrap();
        let mut buf = vec![];
        let m = TxnMeta::new(5, 1);
        frame(&mut buf, "a", Some(&m));
        frame(&mut buf, "a", Some(&TxnMeta { epoch: 3, ..m.clone() }));
        frame(&mut buf, "b", Some(&m));
        frame(&mut buf, "b", None);
        buf.extend([0, 0, 0, 9, 1]); // torn tail
        fs::write(dir.join(FILE), &buf).unwrap();
        let c = Coordinator::open(&dir).unwrap();
        assert_eq!(c.get("a").map(|m| m.epoch), Some(3));
        assert!(c.get("b").is_none());
        drop(c);
        let mut map = HashMap::new();
        assert_eq!(replay(&fs::read(dir.join(FILE)).unwrap(), &mut map).1, 1, "compacted to one record");
        fs::remove_dir_all(&dir).unwrap();
    }

    /// A long-running coordinator compacts its log while running, not only on open; writes after
    /// a compaction go to the new file and survive a restart.
    #[tokio::test]
    async fn log_compacts_while_running() {
        let dir = std::env::temp_dir().join(format!("vayumq-txnlog-run-{}", std::process::id()));
        let _ = fs::remove_dir_all(&dir);
        let c = Coordinator::open(&dir).unwrap();
        c.compact_min.store(2000, Ordering::Relaxed);
        let m = TxnMeta::new(5, 1);
        for epoch in 0..500 {
            let m = TxnMeta { epoch, ..m.clone() };
            c.persist("a", Some(&m), || c.txns.lock().unwrap().insert("a".into(), m.clone())).await.unwrap();
        }
        c.persist("b", Some(&m), || c.txns.lock().unwrap().insert("b".into(), m.clone())).await.unwrap();
        c.persist("gone", Some(&m), || ()).await.unwrap();
        c.persist("gone", None, || ()).await.unwrap();
        assert!(fs::metadata(dir.join(FILE)).unwrap().len() < 4000, "log compacted while running");
        drop(c);
        let c = Coordinator::open(&dir).unwrap();
        assert_eq!(c.get("a").map(|m| m.epoch), Some(499));
        assert!(c.get("b").is_some() && c.get("gone").is_none());
        fs::remove_dir_all(&dir).unwrap();
    }

    /// TransactionStateManager.appendTransactionToLog fences a write by the coordinator epoch
    /// (the leader epoch the partition was loaded in). A write prepared under the state loaded in
    /// epoch 3 must not land in the log once the leader is in epoch 4.
    #[tokio::test]
    async fn transaction_log_writes_are_fenced_by_the_loaded_epoch() {
        use crate::data::{ReplicaState, Role};
        let dir = std::env::temp_dir().join(format!("vayumq-txn-fence-{}", uuid::Uuid::new_v4()));
        let store = crate::data::Store::open(&dir).unwrap();
        store.enter_cluster_mode(2).unwrap();
        let b = Arc::new(Broker {
            store,
            groups: crate::group::Coordinator::open(&dir).unwrap(),
            txn: Coordinator::open(&dir).unwrap(),
            node_id: 2,
            host: "h".into(),
            port: 9002,
            listeners: vec![],
            default_partitions: 1,
            cluster: None,
        });
        b.store.create_topic(TXN_TOPIC, 1).unwrap();
        let mut state = ReplicaState {
            adding: 0,
            role: Role::Leader,
            leader_epoch: 3,
            partition_epoch: 3,
            replicas: vec![2],
            isr: vec![2],
        };
        b.store.set_replica_state(TXN_TOPIC, 0, 2, &state).unwrap();
        b.txn.set_sink(crate::cluster::sink(&b, TXN_TOPIC));
        b.txn.load(0, &[], 3);
        let m = TxnMeta::new(5, 1);
        b.txn.persist("a", Some(&m), || ()).await.unwrap();
        state.leader_epoch = 4;
        state.partition_epoch = 4;
        b.store.set_replica_state(TXN_TOPIC, 0, 2, &state).unwrap();
        let end = || b.store.follower_position(TXN_TOPIC, 0).unwrap().0;
        let before = end();
        assert!(b.txn.persist("a", Some(&m), || ()).await.is_err(), "stale write fenced");
        assert_eq!(end(), before, "nothing appended");
        fs::remove_dir_all(&dir).unwrap();
    }
}
