// SPDX-License-Identifier: AGPL-3.0-only
// Copyright (c) 2026 Cubiconix Technologies Private Limited

//! A transactional producer (KIP-98), following Kafka's `TransactionManager`
//! (clients/.../producer/internals/TransactionManager.java) with transactions V1: FindCoordinator
//! (TRANSACTION), InitProducerId with the transactional.id (which fences older producers with the
//! same id), AddPartitionsToTxn before the first batch to a partition, transactional batches with
//! per-partition sequences, AddOffsetsToTxn + TxnOffsetCommit, and EndTxn.
//!
//! The producer id and epoch stay the same across transactions and sequences continue, as in
//! Kafka. Requests to a coordinator are retried on a lost connection, COORDINATOR_LOAD_IN_PROGRESS,
//! COORDINATOR_NOT_AVAILABLE / NOT_COORDINATOR (after finding the coordinator again) and
//! CONCURRENT_TRANSACTIONS, for up to a minute (Kafka's max.block.ms). Fencing
//! (PRODUCER_FENCED, or INVALID_PRODUCER_EPOCH from older coordinators and partition leaders)
//! leaves the producer unusable and every later call fails with PRODUCER_FENCED (90).
//!
//! Limits: one request in flight; offsets are committed without consumer group metadata
//! (generation -1, no member id), as a producer outside a group does; no transactions V2 (EndTxn
//! v5 epoch bumps). Callers pick the partition.

use std::collections::{HashMap, HashSet};
use std::time::{Duration, Instant};

use anyhow::{Result, anyhow};
use bytes::Bytes;
use kafka_protocol::messages::*;
use kafka_protocol::protocol::{Request, StrBytes};

use super::{
    BrokerError, Conn, Headers, Security, base_offset, check, encode_with_producer, now_ms, produce_request, topic_name,
};

const COORDINATOR_LOAD_IN_PROGRESS: i16 = 14;
const COORDINATOR_NOT_AVAILABLE: i16 = 15;
const NOT_COORDINATOR: i16 = 16;
const DUPLICATE_SEQUENCE_NUMBER: i16 = 46;
const INVALID_PRODUCER_EPOCH: i16 = 47;
const INVALID_TXN_STATE: i16 = 48;
const INVALID_PRODUCER_ID_MAPPING: i16 = 49;
const CONCURRENT_TRANSACTIONS: i16 = 51;
const TRANSACTIONAL_ID_AUTHORIZATION_FAILED: i16 = 53;
const OPERATION_NOT_ATTEMPTED: i16 = 55;
const PRODUCER_FENCED: i16 = 90;

/// How long a request keeps being retried (Kafka max.block.ms / delivery.timeout.ms scale).
const RETRY_FOR: Duration = Duration::from_secs(60);
/// One request's wait for its response (Kafka request.timeout.ms).
const REQUEST_TIMEOUT: Duration = Duration::from_secs(30);
/// Kafka retry.backoff.ms; CONCURRENT_TRANSACTIONS retries faster (ADD_PARTITIONS_RETRY_BACKOFF_MS).
const BACKOFF: Duration = Duration::from_millis(100);
const CONCURRENT_BACKOFF: Duration = Duration::from_millis(20);

/// The bootstrap broker's key in the connection map (real node ids are >= 0).
const BOOTSTRAP: i32 = -1;

/// Kafka TransactionManager.State, without its transient states: an async call is the
/// INITIALIZING / COMMITTING / ABORTING step and returns to one of these.
#[derive(Clone, Debug, PartialEq)]
enum State {
    Ready,
    InTxn,
    /// A send or offset commit failed: only `abort` may follow (ABORTABLE_ERROR).
    Abortable(i16, String),
    /// Fenced or another unrecoverable error: the producer is unusable (FATAL_ERROR).
    Fatal(i16, String),
}

#[derive(Clone, Copy, Debug)]
enum Op {
    Begin,
    Send,
    Commit,
    Abort,
}

impl State {
    /// Whether `op` may run now (TransactionManager.maybeFailWithError and transitionTo checks).
    fn allows(&self, op: Op) -> Result<()> {
        let refuse = |code: i16, msg: String| Err(BrokerError { code, msg }.into());
        match (self, op) {
            (State::Fatal(code, msg), _) => refuse(*code, msg.clone()),
            (State::Ready, Op::Begin) | (State::InTxn, Op::Send | Op::Commit | Op::Abort) => Ok(()),
            (State::Abortable(_, _), Op::Abort) => Ok(()),
            (State::Abortable(code, msg), _) => refuse(*code, format!("the transaction must be aborted: {msg}")),
            (State::InTxn, Op::Begin) => Err(anyhow!("a transaction is already open")),
            (State::Ready, _) => Err(anyhow!("no open transaction: call begin first")),
        }
    }

    /// The state after `e` failed a step of the open transaction (the handlers' error branches).
    fn after(self, id: &str, e: &anyhow::Error) -> State {
        match super::error_code(e) {
            Some(INVALID_PRODUCER_EPOCH | PRODUCER_FENCED) => State::Fatal(
                PRODUCER_FENCED,
                format!(
                    "transactional.id {id}: producer fenced (PRODUCER_FENCED): another producer with \
                     this transactional.id has initialized; close this one"
                ),
            ),
            Some(c @ (INVALID_TXN_STATE | INVALID_PRODUCER_ID_MAPPING | TRANSACTIONAL_ID_AUTHORIZATION_FAILED)) => {
                State::Fatal(c, format!("{e:#}"))
            }
            c => match self {
                State::InTxn => State::Abortable(c.unwrap_or(-1), format!("{e:#}")),
                s => s,
            },
        }
    }
}

/// A transactional producer for one transactional.id. Not for concurrent use: `&mut self` calls.
pub struct TxnProducer {
    id: String,
    timeout_ms: i32,
    sec: Security,
    /// host:port by node id (BOOTSTRAP for the bootstrap broker), from Metadata and FindCoordinator.
    addrs: HashMap<i32, String>,
    conns: HashMap<i32, Conn>,
    /// Coordinator node by (key type, key): 0 a group, 1 a transactional id.
    coordinators: HashMap<(i8, String), i32>,
    leaders: HashMap<(String, i32), i32>,
    pid: i64,
    epoch: i16,
    /// Next sequence per partition; kept across transactions of the same epoch.
    seqs: HashMap<(String, i32), i32>,
    /// Partitions added to the open transaction.
    partitions: HashSet<(String, i32)>,
    /// Offsets were added to the open transaction (AddOffsetsToTxn).
    offsets: bool,
    /// A batch's outcome is unknown, so sequences may be out of step: bump the epoch after the
    /// abort (KIP-360, Kafka's clientSideEpochBumpRequired).
    bump: bool,
    state: State,
}

impl TxnProducer {
    /// Find the transaction coordinator of `transactional_id` and get its producer id
    /// (InitProducerId). This fences any older producer with the same id and completes or aborts
    /// its open transaction. `transaction_timeout_ms` is Kafka's transaction.timeout.ms.
    pub async fn init(
        bootstrap: &str,
        sec: &Security,
        transactional_id: &str,
        transaction_timeout_ms: i32,
    ) -> Result<TxnProducer> {
        let mut p = TxnProducer {
            id: transactional_id.to_string(),
            timeout_ms: transaction_timeout_ms,
            sec: sec.clone(),
            addrs: HashMap::from([(BOOTSTRAP, bootstrap.to_string())]),
            conns: HashMap::new(),
            coordinators: HashMap::new(),
            leaders: HashMap::new(),
            pid: -1,
            epoch: -1,
            seqs: HashMap::new(),
            partitions: HashSet::new(),
            offsets: false,
            bump: false,
            state: State::Ready,
        };
        p.init_producer_id(false).await?;
        Ok(p)
    }

    /// The producer id and epoch the coordinator gave this producer.
    pub fn producer(&self) -> (i64, i16) {
        (self.pid, self.epoch)
    }

    /// Start a transaction (local only, as in Kafka: the coordinator learns of it with the first
    /// AddPartitionsToTxn or AddOffsetsToTxn).
    pub fn begin(&mut self) -> Result<()> {
        self.state.allows(Op::Begin)?;
        self.state = State::InTxn;
        Ok(())
    }

    /// Write one batch to `topic`-`partition` in the open transaction, adding the partition to it
    /// first. Returns the batch's base offset.
    pub async fn send(
        &mut self,
        topic: &str,
        partition: i32,
        records: impl IntoIterator<Item = (Option<Bytes>, Option<Bytes>, Headers)>,
    ) -> Result<i64> {
        self.state.allows(Op::Send)?;
        let records: Vec<_> = records.into_iter().collect();
        anyhow::ensure!(!records.is_empty(), "no records to send");
        let r = self.send_in_txn(topic, partition, records).await;
        self.fail_on(r)
    }

    /// Commit `offsets` (topic, partition, next offset to read) for `group` as part of the open
    /// transaction: they become the group's committed offsets only if the transaction commits.
    pub async fn send_offsets(&mut self, group: &str, offsets: &[(&str, i32, i64)]) -> Result<()> {
        self.state.allows(Op::Send)?;
        let r = self.offsets_in_txn(group, offsets).await;
        self.fail_on(r)
    }

    /// Commit the open transaction (EndTxn). On an error other than fencing the transaction stays
    /// open: retry `commit` or `abort`.
    pub async fn commit(&mut self) -> Result<()> {
        self.state.allows(Op::Commit)?;
        self.end(true).await
    }

    /// Abort the open transaction (EndTxn), also after a failed send.
    pub async fn abort(&mut self) -> Result<()> {
        self.state.allows(Op::Abort)?;
        self.end(false).await
    }

    fn fail_on<T>(&mut self, r: Result<T>) -> Result<T> {
        if let Err(e) = &r {
            self.state = std::mem::replace(&mut self.state, State::Ready).after(&self.id, e);
            if let State::Fatal(code, msg) = &self.state {
                return Err(BrokerError { code: *code, msg: msg.clone() }.into());
            }
        }
        r
    }

    async fn end(&mut self, commit: bool) -> Result<()> {
        // Nothing reached the coordinator: there is nothing to end (Kafka's transactionStarted).
        if self.partitions.is_empty() && !self.offsets {
            return self.finish_end().await;
        }
        let req = EndTxnRequest::default()
            .with_transactional_id(self.txn_id())
            .with_producer_id(self.pid.into())
            .with_producer_epoch(self.epoch)
            .with_committed(commit);
        let what = if commit { "commit" } else { "abort" };
        match self.txn_call(what, req, |r| r.error_code).await {
            Ok(_) => self.finish_end().await,
            // Only fencing and the like change the state here; anything else can be retried.
            Err(e) if matches!(self.state.clone().after(&self.id, &e), State::Fatal(..)) => self.fail_on(Err(e)),
            Err(e) => Err(e),
        }
    }

    async fn finish_end(&mut self) -> Result<()> {
        self.partitions.clear();
        self.offsets = false;
        self.state = State::Ready;
        if self.bump {
            self.init_producer_id(true).await?;
        }
        Ok(())
    }

    /// InitProducerId; `bump` sends the current id and epoch for an epoch bump (KIP-360).
    async fn init_producer_id(&mut self, bump: bool) -> Result<()> {
        let (pid, epoch) = if bump { (self.pid, self.epoch) } else { (-1, -1) };
        let req = InitProducerIdRequest::default()
            .with_transactional_id(Some(self.txn_id()))
            .with_transaction_timeout_ms(self.timeout_ms)
            .with_producer_id(pid.into())
            .with_producer_epoch(epoch);
        let r = self.txn_call("init producer id", req, |r| r.error_code).await;
        let r = self.fail_on(r)?;
        self.pid = r.producer_id.0;
        self.epoch = r.producer_epoch;
        self.seqs.clear();
        self.bump = false;
        Ok(())
    }

    async fn send_in_txn(
        &mut self,
        topic: &str,
        partition: i32,
        records: Vec<(Option<Bytes>, Option<Bytes>, Headers)>,
    ) -> Result<i64> {
        let tp = (topic.to_string(), partition);
        if !self.partitions.contains(&tp) {
            let req = AddPartitionsToTxnRequest::default()
                .with_v3_and_below_transactional_id(self.txn_id())
                .with_v3_and_below_producer_id(self.pid.into())
                .with_v3_and_below_producer_epoch(self.epoch)
                .with_v3_and_below_topics(vec![
                    add_partitions_to_txn_request::AddPartitionsToTxnTopic::default()
                        .with_name(topic_name(topic))
                        .with_partitions(vec![partition]),
                ]);
            self.txn_call(&format!("add {topic}-{partition} to the transaction"), req, add_partitions_error).await?;
            self.partitions.insert(tp.clone());
        }
        let seq = self.seqs.get(&tp).copied().unwrap_or(0);
        let n = records.len() as i32;
        let batch = encode_with_producer(records, now_ms(), Some((self.pid, self.epoch, seq)), true)?;
        let start = Instant::now();
        loop {
            let r = self.produce_once(topic, partition, batch.clone()).await;
            let code = match &r {
                Ok(_) => 0,
                Err(e) => super::error_code(e).unwrap_or(-1),
            };
            match code {
                0 | DUPLICATE_SEQUENCE_NUMBER => {
                    self.seqs.insert(tp, seq.wrapping_add(n) & i32::MAX);
                    return Ok(r.unwrap_or(-1));
                }
                // Lost connection, leader moved or not yet known, timeouts: resend the same batch
                // (same sequence, so the leader drops a duplicate).
                -1 | 3 | 5 | 6 | 7 | 19 | 20 | 74 | 75 if start.elapsed() < RETRY_FOR => {
                    self.leaders.remove(&tp);
                    tokio::time::sleep(BACKOFF).await;
                }
                _ => {
                    // Written or not, sequences may be out of step now: restart them with a new
                    // epoch after the abort (simpler than telling the cases apart).
                    if !matches!(code, INVALID_PRODUCER_EPOCH | PRODUCER_FENCED) {
                        self.bump = true;
                    }
                    return r;
                }
            }
        }
    }

    async fn produce_once(&mut self, topic: &str, partition: i32, batch: Bytes) -> Result<i64> {
        let node = self.leader(topic, partition).await?;
        let req = produce_request(topic, vec![(partition, batch)], -1).with_transactional_id(Some(self.txn_id()));
        base_offset(&self.call(node, req).await?, topic, partition)
    }

    async fn offsets_in_txn(&mut self, group: &str, offsets: &[(&str, i32, i64)]) -> Result<()> {
        let req = AddOffsetsToTxnRequest::default()
            .with_transactional_id(self.txn_id())
            .with_producer_id(self.pid.into())
            .with_producer_epoch(self.epoch)
            .with_group_id(GroupId(StrBytes::from_string(group.to_string())));
        self.txn_call(&format!("add the offsets of group {group} to the transaction"), req, |r| r.error_code).await?;
        self.offsets = true;
        let mut topics: Vec<txn_offset_commit_request::TxnOffsetCommitRequestTopic> = vec![];
        for (t, p, off) in offsets {
            let part = txn_offset_commit_request::TxnOffsetCommitRequestPartition::default()
                .with_partition_index(*p)
                .with_committed_offset(*off)
                .with_committed_leader_epoch(-1);
            match topics.iter_mut().find(|x| x.name.0.as_str() == *t) {
                Some(x) => x.partitions.push(part),
                None => topics.push(
                    txn_offset_commit_request::TxnOffsetCommitRequestTopic::default()
                        .with_name(topic_name(t))
                        .with_partitions(vec![part]),
                ),
            }
        }
        let req = TxnOffsetCommitRequest::default()
            .with_transactional_id(self.txn_id())
            .with_group_id(GroupId(StrBytes::from_string(group.to_string())))
            .with_producer_id(self.pid.into())
            .with_producer_epoch(self.epoch)
            .with_generation_id(-1)
            .with_topics(topics);
        let what = format!("commit offsets of group {group} in the transaction");
        self.coordinator_call(0, group, &what, req, |r| {
            r.topics.iter().flat_map(|t| &t.partitions).map(|p| p.error_code).find(|c| *c != 0).unwrap_or(0)
        })
        .await?;
        Ok(())
    }

    async fn txn_call<R: Request + Clone>(
        &mut self,
        what: &str,
        req: R,
        code: fn(&R::Response) -> i16,
    ) -> Result<R::Response> {
        let (id, what) = (self.id.clone(), format!("transactional.id {}: {what}", self.id));
        self.coordinator_call(1, &id, &what, req, code).await
    }

    /// A request to the coordinator of `key` (`key_type` 0 group, 1 transaction), with Kafka's
    /// TxnRequestHandler retries: a lost connection or a retriable error is retried for
    /// RETRY_FOR, finding the coordinator again when it moved.
    async fn coordinator_call<R: Request + Clone>(
        &mut self,
        key_type: i8,
        key: &str,
        what: &str,
        req: R,
        code: fn(&R::Response) -> i16,
    ) -> Result<R::Response> {
        let start = Instant::now();
        loop {
            let r = self.coordinator_once(key_type, key, req.clone()).await;
            let c = match &r {
                Ok(resp) => code(resp),
                Err(e) => super::error_code(e).unwrap_or(-1), // -1: no response
            };
            if c == 0 {
                return r;
            }
            if matches!(c, -1 | 7 | COORDINATOR_NOT_AVAILABLE | NOT_COORDINATOR) {
                self.coordinators.remove(&(key_type, key.to_string()));
            }
            // 3 UNKNOWN_TOPIC_OR_PARTITION and 7 REQUEST_TIMED_OUT: retriable for TxnOffsetCommit.
            let retriable = matches!(
                c,
                -1 | 3
                    | 7
                    | COORDINATOR_LOAD_IN_PROGRESS
                    | COORDINATOR_NOT_AVAILABLE
                    | NOT_COORDINATOR
                    | CONCURRENT_TRANSACTIONS
            );
            if !retriable || start.elapsed() >= RETRY_FOR {
                return Err(match r {
                    Err(e) => e.context(what.to_string()),
                    Ok(_) => check(c, what).unwrap_err(),
                });
            }
            tokio::time::sleep(if c == CONCURRENT_TRANSACTIONS { CONCURRENT_BACKOFF } else { BACKOFF }).await;
        }
    }

    async fn coordinator_once<R: Request>(&mut self, key_type: i8, key: &str, req: R) -> Result<R::Response> {
        let node = match self.coordinators.get(&(key_type, key.to_string())) {
            Some(n) => *n,
            None => {
                let n = self.find_coordinator(key_type, key).await?;
                self.coordinators.insert((key_type, key.to_string()), n);
                n
            }
        };
        self.call(node, req).await
    }

    /// FindCoordinator through the bootstrap broker.
    async fn find_coordinator(&mut self, key_type: i8, key: &str) -> Result<i32> {
        let v4 = self.conn(BOOTSTRAP).await?.version::<FindCoordinatorRequest>().unwrap_or(0) >= 4;
        let k = StrBytes::from_string(key.to_string());
        let req = FindCoordinatorRequest::default().with_key_type(key_type);
        let req = if v4 { req.with_coordinator_keys(vec![k]) } else { req.with_key(k) };
        let r = self.call(BOOTSTRAP, req).await?;
        let (code, node, host, port) = match r.coordinators.first() {
            Some(c) => (c.error_code, c.node_id.0, c.host.to_string(), c.port),
            None => (r.error_code, r.node_id.0, r.host.to_string(), r.port),
        };
        check(code, &format!("find the coordinator of {key}"))?;
        self.set_addr(node, format!("{host}:{port}"));
        Ok(node)
    }

    async fn leader(&mut self, topic: &str, partition: i32) -> Result<i32> {
        if let Some(n) = self.leaders.get(&(topic.to_string(), partition)) {
            return Ok(*n);
        }
        let req = MetadataRequest::default().with_allow_auto_topic_creation(false).with_topics(Some(vec![
            metadata_request::MetadataRequestTopic::default().with_name(Some(topic_name(topic))),
        ]));
        let md = self.call(BOOTSTRAP, req).await?;
        for b in &md.brokers {
            self.set_addr(b.node_id.0, format!("{}:{}", b.host, b.port));
        }
        let t = md.topics.first().ok_or_else(|| anyhow!("no metadata for {topic}"))?;
        check(t.error_code, &format!("topic {topic}"))?;
        let p = t.partitions.iter().find(|p| p.partition_index == partition);
        let p = p.ok_or_else(|| BrokerError { code: 3, msg: format!("{topic}-{partition}: no such partition") })?;
        check(p.error_code, &format!("{topic}-{partition}"))?;
        self.leaders.insert((topic.to_string(), partition), p.leader_id.0);
        Ok(p.leader_id.0)
    }

    fn set_addr(&mut self, node: i32, addr: String) {
        if self.addrs.get(&node) != Some(&addr) {
            self.conns.remove(&node);
            self.addrs.insert(node, addr);
        }
    }

    async fn conn(&mut self, node: i32) -> Result<&mut Conn> {
        if !self.conns.contains_key(&node) {
            let addr = self.addrs.get(&node).ok_or_else(|| anyhow!("no address for node {node}"))?;
            let c = tokio::time::timeout(REQUEST_TIMEOUT, Conn::connect_with(addr, &self.sec))
                .await
                .map_err(|_| anyhow!("connect to {addr}: timed out"))??;
            self.conns.insert(node, c);
        }
        Ok(self.conns.get_mut(&node).expect("inserted above"))
    }

    /// One request to `node`; a transport error or timeout drops the connection.
    async fn call<R: Request>(&mut self, node: i32, req: R) -> Result<R::Response> {
        let c = self.conn(node).await?;
        match tokio::time::timeout(REQUEST_TIMEOUT, c.call(req)).await {
            Ok(Ok(r)) => Ok(r),
            Ok(Err(e)) => Err(self.drop_conn(node, e)),
            Err(_) => Err(self.drop_conn(node, anyhow!("no response from node {node}"))),
        }
    }

    fn drop_conn(&mut self, node: i32, e: anyhow::Error) -> anyhow::Error {
        self.conns.remove(&node);
        e
    }

    fn txn_id(&self) -> TransactionalId {
        TransactionalId(StrBytes::from_string(self.id.clone()))
    }
}

/// The first partition error of an AddPartitionsToTxn v3 response; OPERATION_NOT_ATTEMPTED only
/// marks partitions skipped because of another one's error.
fn add_partitions_error(r: &AddPartitionsToTxnResponse) -> i16 {
    let codes =
        || r.results_by_topic_v3_and_below.iter().flat_map(|t| &t.results_by_partition).map(|p| p.partition_error_code);
    codes().find(|c| *c != 0 && *c != OPERATION_NOT_ATTEMPTED).or_else(|| codes().find(|c| *c != 0)).unwrap_or(0)
}

#[cfg(test)]
mod tests {
    use super::*;
    use kafka_protocol::records::RecordBatchDecoder;

    fn code(r: Result<()>) -> Option<i16> {
        super::super::error_code(&r.unwrap_err())
    }

    /// Kafka TransactionManager: begin only when ready, send/commit only in a transaction, abort
    /// also after an abortable error, nothing after a fatal one.
    #[test]
    fn state_transitions() {
        let ready = State::Ready;
        ready.allows(Op::Begin).unwrap();
        for op in [Op::Send, Op::Commit, Op::Abort] {
            assert!(ready.allows(op).is_err());
        }
        let open = State::InTxn;
        assert!(open.allows(Op::Begin).is_err());
        for op in [Op::Send, Op::Commit, Op::Abort] {
            open.allows(op).unwrap();
        }

        // A rejected batch: abortable, keeps its code; only abort is allowed.
        let failed = State::InTxn.after("t", &check(10, "produce t-0").unwrap_err());
        assert!(matches!(failed, State::Abortable(10, _)));
        failed.allows(Op::Abort).unwrap();
        assert_eq!(code(failed.allows(Op::Commit)), Some(10));
        assert_eq!(code(failed.allows(Op::Send)), Some(10));
        assert!(failed.allows(Op::Begin).is_err());

        // Fencing, old or new code, from any state: fatal PRODUCER_FENCED for every call.
        for (c, from) in
            [(INVALID_PRODUCER_EPOCH, State::InTxn), (PRODUCER_FENCED, State::Ready), (PRODUCER_FENCED, failed)]
        {
            let fenced = from.after("t", &check(c, "produce t-0").unwrap_err());
            for op in [Op::Begin, Op::Send, Op::Commit, Op::Abort] {
                assert_eq!(code(fenced.allows(op)), Some(PRODUCER_FENCED));
            }
        }
        let bad = State::InTxn.after("t", &check(INVALID_TXN_STATE, "end").unwrap_err());
        assert_eq!(code(bad.allows(Op::Abort)), Some(INVALID_TXN_STATE));
        // A failure outside a transaction (InitProducerId) does not open one.
        assert_eq!(State::Ready.after("t", &anyhow!("connection reset")), State::Ready);
    }

    /// Transactional batches carry the transactional bit, producer id, epoch and sequence.
    #[test]
    fn transactional_batch() {
        let recs = vec![(None, Some(Bytes::from("a")), Headers::new()), (None, Some(Bytes::from("b")), Headers::new())];
        let b = encode_with_producer(recs, 5, Some((7, 2, 40)), true).unwrap();
        let info = &RecordBatchDecoder::decode_batch_info(&mut b.clone()).unwrap()[0];
        assert_eq!((info.producer_id, info.producer_epoch, info.base_sequence, info.record_count), (7, 2, 40, 2));
        assert!(info.transactional && !info.control);
        let plain = encode_with_producer([(None, Some(Bytes::from("a")), Headers::new())], 5, Some((7, 2, 0)), false);
        assert!(!RecordBatchDecoder::decode_batch_info(&mut plain.unwrap()).unwrap()[0].transactional);
    }

    #[test]
    fn add_partitions_errors() {
        use add_partitions_to_txn_response::*;
        let resp = |codes: &[i16]| {
            AddPartitionsToTxnResponse::default().with_results_by_topic_v3_and_below(vec![
                AddPartitionsToTxnTopicResult::default().with_results_by_partition(
                    codes
                        .iter()
                        .map(|c| AddPartitionsToTxnPartitionResult::default().with_partition_error_code(*c))
                        .collect(),
                ),
            ])
        };
        assert_eq!(add_partitions_error(&resp(&[0, 0])), 0);
        assert_eq!(add_partitions_error(&resp(&[OPERATION_NOT_ATTEMPTED, 29])), 29);
        assert_eq!(add_partitions_error(&resp(&[CONCURRENT_TRANSACTIONS])), CONCURRENT_TRANSACTIONS);
    }
}
