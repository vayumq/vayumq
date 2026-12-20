// SPDX-License-Identifier: AGPL-3.0-only
// Copyright (c) 2026 Cubiconix Technologies Private Limited

//! Cluster CDC ownership and replay. Like Kafka Connect's KafkaOffsetBackingStore, CDC progress
//! lives in a replicated internal topic. Its partition leader serializes compare-and-appends.
//! Before publishing a batch, the worker persists the encoded batch as an intent. Recovery
//! replays the same producer and sequence at the same log offset before resuming from Postgres.
//! Kafka's ProducerStateManager normally deduplicates retries. The log offset and producer
//! sequence also identify an already committed batch after the producer cache has expired.
// Limit: one state partition serializes all sources' progress. Partition it by source if CDC
// throughput is limited by state replication.
// Limit: each published batch is written twice, first as an intent and then to its destination.
// Atomically committing destination records with their CDC source offsets would remove the intent copy.

use std::collections::HashMap;
use std::io;
use std::sync::Arc;
use std::time::{Duration, Instant};

use anyhow::{Context, Result, bail, ensure};
use bytes::{Buf, Bytes};
use serde::{Deserialize, Serialize};
use tokio::sync::{Mutex, Notify};
use uuid::Uuid;

use crate::cluster::{Cluster, rpc};
use crate::data::{FENCED_LEADER_EPOCH, Role};

use super::{Broker, CONNECTORS, STATE, TOPIC_MAX_MESSAGE_BYTES, bounds_local, client, read_local};

pub const OWNER_TIMEOUT: Duration = Duration::from_secs(2);
const TICK: Duration = Duration::from_millis(250);
const WRITE_TIMEOUT: Duration = Duration::from_secs(10);
const INTENT_MAX_BYTES: usize = 16 << 20;
// The state record carries one encoded destination batch plus its intent header.
const STATE_MAX_MESSAGE_BYTES: &str = "17825792";
const TOPIC_ALREADY_EXISTS: i16 = 36;
const OWNER_KEY: &str = "owner:";

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
struct Leader {
    id: Uuid,
    node: i32,
    epoch: i32,
}

impl From<(Uuid, i32, i32)> for Leader {
    fn from((id, node, epoch): (Uuid, i32, i32)) -> Self {
        Self { id, node, epoch }
    }
}

impl Leader {
    fn local(self, b: &Broker, topic: &str) -> bool {
        self.node == b.node_id
            && b.store.topic(topic).is_some_and(|t| t.id == self.id)
            && b.store.replica_role(topic, 0) == Some((Role::Leader, self.epoch))
    }

    async fn check_owner(self, c: &Cluster) -> Result<()> {
        ensure!(
            c.confirm_cdc_leaders(STATE).await?.0.map(Self::from) == Some(self),
            "{STATE}-0: lost ownership in epoch {}",
            self.epoch
        );
        Ok(())
    }

    async fn append(
        self,
        b: &Broker,
        topic: &str,
        at: i64,
        batch: &[u8],
        replay: bool,
        fence: impl FnOnce() -> bool,
    ) -> Result<()> {
        let code = b
            .store
            .append_scheduled(
                (topic, self.id, 0),
                batch,
                Some(at),
                replay,
                |epoch| {
                    if epoch == Some(self.epoch) && fence() { Ok(()) } else { Err(FENCED_LEADER_EPOCH) }
                },
                WRITE_TIMEOUT,
            )
            .await;
        ensure!(code == 0, "{topic}-0: append at offset {at} in epoch {} failed with error {code}", self.epoch);
        Ok(())
    }
}

async fn fence<'a>(c: &'a Cluster, owner: Leader, topic: &'a str, dest: Leader) -> Result<impl FnOnce() -> bool + 'a> {
    let started = Instant::now();
    let matches = move |(state, target): (Option<_>, Option<_>)| {
        state.map(Leader::from) == Some(owner) && target.map(Leader::from) == Some(dest)
    };
    ensure!(
        matches(c.confirm_cdc_leaders(topic).await?),
        "{topic}-0: CDC owner or destination changed in epoch {}",
        dest.epoch
    );
    // As in the cluster scheduler, also check applied metadata under the append lock.
    Ok(move || started.elapsed() < OWNER_TIMEOUT && matches(c.cdc_leaders(topic)))
}

struct State {
    end: Option<i64>,
    values: HashMap<String, Option<Bytes>>,
}

pub(super) struct StateLog {
    leader: Leader,
    state: Mutex<State>,
    failed: Notify,
}

// An append continues to fsync if its worker is cancelled. Recover the cursor even when
// cancellation prevents the writer from seeing the result.
struct StateWrite<'a>(Option<&'a Notify>);

impl Drop for StateWrite<'_> {
    fn drop(&mut self) {
        if let Some(failed) = self.0 {
            failed.notify_one();
        }
    }
}

impl StateLog {
    async fn open(b: &Broker, leader: Leader) -> Result<Self> {
        let (start, end) = bounds_local(b, STATE, leader.epoch).await?;
        let values = super::latest(b, STATE, start, end).await?;
        let log = Self { leader, state: Mutex::new(State { end: Some(end), values }), failed: Notify::new() };
        // Fence any old writer before starting a source or replaying a pending batch.
        log.put(b, OWNER_KEY, None).await?;
        Ok(log)
    }

    pub(super) async fn get(&self, key: &str) -> Result<Option<Bytes>> {
        let state = self.state.lock().await;
        ensure!(state.end.is_some(), "{STATE}-0: state cursor needs recovery");
        Ok(state.values.get(key).cloned().flatten())
    }

    pub(super) async fn put(&self, b: &Broker, key: &str, value: Option<Bytes>) -> Result<()> {
        let mut state = self.state.lock().await;
        let c = b.cluster.as_ref().context("CDC state write requires cluster mode")?;
        let batch =
            client::encode_batch([(Some(Bytes::copy_from_slice(key.as_bytes())), value.clone())], client::now_ms())?;
        let fence = fence(c, self.leader, STATE, self.leader).await?;
        let end = state.end.take().context("CDC state cursor needs recovery")?;
        let mut pending = StateWrite(Some(&self.failed));
        self.leader.append(b, STATE, end, &batch, false, fence).await?;
        state.end = Some(end + 1);
        match value {
            Some(value) => state.values.insert(key.into(), Some(value)),
            None => state.values.remove(key),
        };
        pending.0 = None;
        Ok(())
    }

    pub(super) async fn replay(&self, b: &Broker, name: &str) -> Result<()> {
        let key = format!("intent:{name}");
        if let Some(bytes) = self.get(&key).await? {
            let (intent, batch): (Intent, _) = unpack(&bytes).context("corrupt CDC intent")?;
            self.deliver(b, &intent, batch).await?;
            self.put(b, &key, None).await?;
        }
        Ok(())
    }

    pub(super) async fn publish(
        &self,
        b: &Broker,
        name: &str,
        topic: &str,
        records: Vec<super::KeyValue>,
    ) -> Result<()> {
        let target = route(b, topic)?;
        let (_, at) = bounds_on(b, topic, target).await?;
        let pid = b.store.alloc_producer_id()?;
        let count = records.len() as i64;
        let batch = client::encode_idempotent_records(records, client::now_ms(), pid)?;
        ensure!(batch.len() <= INTENT_MAX_BYTES, "{topic}-0: CDC batch at offset {at} exceeds 16 MiB");
        let intent = Intent { topic: topic.into(), id: target.id, at, count, pid };
        let key = format!("intent:{name}");
        self.put(b, &key, Some(pack(&intent, &batch)?.into())).await?;
        self.deliver(b, &intent, &batch).await?;
        self.put(b, &key, None).await
    }

    async fn deliver(&self, b: &Broker, intent: &Intent, batch: &[u8]) -> Result<()> {
        let dest = route(b, &intent.topic)?;
        ensure!(dest.id == intent.id, "{}-0: topic was recreated before replay at offset {}", intent.topic, intent.at);
        call(b, &intent.topic, dest, Op::Deliver { owner: self.leader, intent: intent.clone() }, batch).await?;
        Ok(())
    }
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
struct Intent {
    topic: String,
    id: Uuid,
    at: i64,
    count: i64,
    pid: i64,
}

#[derive(Serialize, Deserialize)]
struct Request<'a> {
    topic: &'a str,
    dest: Leader,
    op: Op,
}

#[derive(Serialize, Deserialize)]
enum Op {
    Bounds,
    Read { at: i64 },
    Deliver { owner: Leader, intent: Intent },
}

fn pack(header: &impl Serialize, batch: &[u8]) -> Result<Vec<u8>> {
    let head = serde_json::to_vec(header)?;
    let mut out = Vec::with_capacity(4 + head.len() + batch.len());
    out.extend(u32::try_from(head.len())?.to_be_bytes());
    out.extend(head);
    out.extend_from_slice(batch);
    Ok(out)
}

fn unpack<'a, T: Deserialize<'a>>(mut bytes: &'a [u8]) -> Result<(T, &'a [u8])> {
    let len = bytes.try_get_u32()? as usize;
    let (head, batch) = bytes.split_at_checked(len).context("short CDC header")?;
    Ok((serde_json::from_slice(head)?, batch))
}

fn route(b: &Broker, topic: &str) -> Result<Leader> {
    b.cluster
        .as_ref()
        .and_then(|c| c.partition_leader(topic, 0))
        .map(Leader::from)
        .with_context(|| format!("{topic}-0: no leader"))
}

async fn call(b: &Broker, topic: &str, dest: Leader, op: Op, batch: &[u8]) -> Result<Bytes> {
    let c = b.cluster.as_ref().context("CDC routing requires cluster mode")?;
    if dest.node == b.node_id {
        return serve(b, topic, dest, op, batch).await;
    }
    let addr = c.addr_of(dest.node).with_context(|| format!("{topic}-0: no address for node {}", dest.node))?;
    let body = pack(&Request { topic, dest, op }, batch)?;
    let reply: Bytes = rpc::Conn::new(addr)
        .call(rpc::CDC, &body, WRITE_TIMEOUT + OWNER_TIMEOUT * 2)
        .await
        .with_context(|| format!("{topic}-0: CDC request to node {} in epoch {}", dest.node, dest.epoch))?
        .into();
    match reply.first() {
        Some(0) => Ok(reply.slice(1..)),
        Some(1) => bail!("{}", String::from_utf8_lossy(&reply[1..])),
        _ => bail!("{topic}-0: invalid CDC reply from node {}", dest.node),
    }
}

pub async fn serve_rpc(b: &Broker, body: &[u8]) -> io::Result<Vec<u8>> {
    let (req, batch): (Request<'_>, _) = unpack(body).map_err(io::Error::other)?;
    // Send application errors back as text. Transport errors here would only give EOF.
    let reply = match serve(b, req.topic, req.dest, req.op, batch).await {
        Ok(data) => {
            let mut out = Vec::with_capacity(1 + data.len());
            out.push(0);
            out.extend_from_slice(&data);
            out
        }
        Err(e) => {
            let mut out = vec![1];
            out.extend_from_slice(format!("{e:#}").as_bytes());
            out
        }
    };
    Ok(reply)
}

async fn serve(b: &Broker, topic: &str, dest: Leader, op: Op, batch: &[u8]) -> Result<Bytes> {
    ensure!(dest.local(b, topic), "{topic}-0: no longer leader in epoch {}", dest.epoch);
    let bytes = match op {
        Op::Bounds if batch.is_empty() => serde_json::to_vec(&bounds_local(b, topic, dest.epoch).await?)?.into(),
        Op::Read { at } if at >= 0 && batch.is_empty() => read_local(b, topic, at, dest.epoch).await?,
        Op::Deliver { owner, intent } if topic == intent.topic && dest.id == intent.id => {
            let c = b.cluster.as_ref().context("CDC delivery requires cluster mode")?;
            let fence = fence(c, owner, topic, dest).await?;
            replay_batch(b, dest, &intent, batch, fence).await?;
            Bytes::new()
        }
        _ => bail!("{topic}-0: invalid CDC request"),
    };
    ensure!(dest.local(b, topic), "{topic}-0: leadership changed in epoch {}", dest.epoch);
    Ok(bytes)
}

async fn replay_batch(b: &Broker, dest: Leader, i: &Intent, batch: &[u8], fence: impl FnOnce() -> bool) -> Result<()> {
    let label = || format!("{}-0: CDC batch at offset {}", i.topic, i.at);
    ensure!(
        i.at >= 0 && i.count > 0 && i.pid >= 0 && (61..=INTENT_MAX_BYTES).contains(&batch.len()),
        "{}: invalid intent",
        label()
    );
    // Kafka RecordBatch: lastOffsetDelta, producerId, producerEpoch and baseSequence.
    ensure!(
        i64::from(i32::from_be_bytes(batch[23..27].try_into()?)) == i.count - 1
            && i64::from_be_bytes(batch[43..51].try_into()?) == i.pid
            && batch[51..57] == [0; 6],
        "{}: invalid producer batch",
        label()
    );
    let last = i.at.checked_add(i.count - 1).context("CDC intent offset overflow")?;
    let (start, end) = bounds_local(b, &i.topic, dest.epoch).await?;
    if end == i.at {
        return dest.append(b, &i.topic, i.at, batch, true, fence).await;
    }
    ensure!(end > last && start <= last, "{}: cannot verify delivery at log bounds {start}..{end}", label());
    let records = client::decode(read_local(b, &i.topic, last, dest.epoch).await?)?;
    ensure!(
        records.iter().any(|r| r.offset == last
            && r.producer_id == i.pid
            && r.producer_epoch == 0
            && i64::from(r.sequence) == i.count - 1),
        "{}: destination offset belongs to a different batch",
        label()
    );
    Ok(())
}

async fn bounds_on(b: &Broker, topic: &str, dest: Leader) -> Result<(i64, i64)> {
    Ok(serde_json::from_slice(&call(b, topic, dest, Op::Bounds, &[]).await?)?)
}

pub(super) async fn bounds(b: &Broker, topic: &str) -> Result<(i64, i64)> {
    bounds_on(b, topic, route(b, topic)?).await
}

pub(super) async fn read(b: &Broker, topic: &str, at: i64) -> Result<Bytes> {
    call(b, topic, route(b, topic)?, Op::Read { at }, &[]).await
}

pub(super) async fn ensure_topic(c: &Cluster, topic: &str, configs: &[(&str, &str)]) -> Result<()> {
    if let Some((_, partitions)) = c.topic_info(topic) {
        ensure!(partitions == 1, "{topic}-0: CDC requires a one-partition topic");
        return Ok(());
    }
    let configs = configs.iter().map(|&(k, v)| (k.into(), v.into())).collect();
    if let Err((code, msg)) = c.create_topic(topic, 1, c.default_rf, configs).await
        && code != TOPIC_ALREADY_EXISTS
    {
        bail!("{topic}-0: creating topic failed with error {code}: {msg}");
    }
    Ok(())
}

pub(super) fn spawn(b: Arc<Broker>, c: Arc<Cluster>) {
    let topics = c.clone();
    let node = b.node_id;
    tokio::spawn(async move {
        let configs = [("cleanup.policy", "compact"), ("retention.ms", "-1")];
        let state_configs = [
            configs[0],
            configs[1],
            ("max.message.bytes", STATE_MAX_MESSAGE_BYTES),
            ("segment.bytes", STATE_MAX_MESSAGE_BYTES),
        ];
        loop {
            if topics.caught_up() && topics.controller() == Some(node) && topics.default_rf_available() {
                for (topic, configs) in [(CONNECTORS, configs.as_slice()), (STATE, state_configs.as_slice())] {
                    if let Err(e) = ensure_topic(&topics, topic, configs).await {
                        tracing::warn!("cdc: {e:#}");
                    }
                }
            }
            tokio::time::sleep(Duration::from_secs(1)).await;
        }
    });
    tokio::spawn(async move {
        loop {
            if c.caught_up()
                && let Ok(leader) = route(&b, STATE)
                && leader.local(&b, STATE)
            {
                let result = tokio::select! {
                    biased;
                    result = watch_owner(&b, &c, leader) => result,
                    result = run_owner(&b, leader) => result,
                };
                super::STATUS.lock().unwrap().clear();
                if let Err(e) = result {
                    tracing::warn!("cdc: stopped {STATE}-0 worker supervisor in epoch {}: {e:#}", leader.epoch);
                }
            }
            tokio::time::sleep(TICK).await;
        }
    });
}

async fn watch_owner(b: &Broker, c: &Cluster, leader: Leader) -> Result<()> {
    loop {
        ensure!(leader.local(b, STATE), "{STATE}-0: local leadership changed");
        leader.check_owner(c).await?;
        tokio::time::sleep(TICK).await;
    }
}

async fn run_owner(b: &Arc<Broker>, leader: Leader) -> Result<()> {
    let state = Arc::new(StateLog::open(b, leader).await?);
    tracing::info!("cdc: running {STATE}-0 worker supervisor on node {} in epoch {}", leader.node, leader.epoch);
    tokio::select! {
        _ = state.failed.notified() => bail!("{STATE}-0: state append failed, reloading committed state"),
        () = super::run_supervisor(b.clone(), Some(state.clone())) => Ok(()),
    }
}

pub(super) async fn ensure_output_topic(c: &Cluster, topic: &str) -> Result<()> {
    ensure_topic(c, topic, &[("max.message.bytes", TOPIC_MAX_MESSAGE_BYTES)]).await
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::data::{ReplicaState, Store};

    fn broker(dir: &std::path::Path, epoch: i32) -> (Broker, Leader) {
        let store = Store::open(dir).unwrap();
        store.enter_cluster_mode(1).unwrap();
        let id = store.topic("out").unwrap_or_else(|| store.create_topic("out", 1).unwrap()).id;
        store
            .set_replica_state(
                "out",
                0,
                1,
                &ReplicaState {
                    role: Role::Leader,
                    leader_epoch: epoch,
                    partition_epoch: epoch,
                    replicas: vec![1],
                    isr: vec![1],
                },
            )
            .unwrap();
        let b = Broker {
            store,
            groups: crate::group::Coordinator::open(dir).unwrap(),
            txn: crate::txn::Coordinator::open(dir).unwrap(),
            node_id: 1,
            host: "localhost".into(),
            port: 0,
            default_partitions: 1,
            cluster: None,
        };
        (b, Leader { id, node: 1, epoch })
    }

    #[tokio::test]
    async fn cancelled_state_write_requires_recovery() {
        let state = StateLog {
            leader: Leader { id: Uuid::nil(), node: 1, epoch: 1 },
            state: Mutex::new(State { end: Some(0), values: HashMap::new() }),
            failed: Notify::new(),
        };
        assert!(state.get("missing").await.unwrap().is_none());
        state.state.lock().await.end.take();
        drop(StateWrite(Some(&state.failed)));
        state.failed.notified().await;
        assert!(state.get("missing").await.is_err());
    }

    /// Kafka ProducerStateManagerTest: retry after leader change and log recovery. Exercise
    /// both sides of the crash window, before output and after output but before clearing intent.
    #[tokio::test]
    async fn replay_across_restart_uses_the_same_batch_and_offset() {
        let dir = std::env::temp_dir().join(format!("vayumq-cdc-replay-{}", Uuid::new_v4()));
        let (b, old) = broker(&dir, 1);
        // The batch is already old enough for the producer snapshot to expire on reopen.
        let now = client::now_ms() - 2 * 86_400_000;
        let batch = client::encode_idempotent_records(
            ["first", "second"]
                .into_iter()
                .map(|v| (Some(Bytes::from_static(b"k")), Some(Bytes::from_static(v.as_bytes())), Default::default())),
            now,
            123,
        )
        .unwrap();
        let intent = Intent { topic: "out".into(), id: old.id, at: 0, count: 2, pid: 123 };
        let frame = pack(&intent, &batch).unwrap();
        let (recovered, encoded): (Intent, _) = unpack(&frame).unwrap();
        assert_eq!(recovered, intent);
        assert_eq!(encoded, batch);
        drop(b); // crash after intent, before any data
        let (b, new) = broker(&dir, 2);
        assert!(!old.local(&b, "out"));
        assert!(new.local(&b, "out"));
        assert_eq!(bounds_local(&b, "out", 2).await.unwrap(), (0, 0));
        let error = replay_batch(&b, new, &intent, &batch, || false).await.unwrap_err();
        assert!(error.to_string().contains("error 74"));
        assert_eq!(bounds_local(&b, "out", 2).await.unwrap(), (0, 0));
        replay_batch(&b, new, &intent, &batch, || true).await.unwrap();
        b.store.save_hws().unwrap();
        drop(b); // crash before clearing the intent
        let (b, new) = broker(&dir, 3);
        replay_batch(&b, new, &intent, &batch, || true).await.unwrap();
        let recs = client::decode(read_local(&b, "out", 0, 3).await.unwrap()).unwrap();
        assert_eq!(
            recs.iter().map(|r| (r.offset, r.sequence, r.value.as_deref())).collect::<Vec<_>>(),
            [(0, 0, Some(b"first".as_slice())), (1, 1, Some(b"second".as_slice()))]
        );
        assert_eq!(bounds_local(&b, "out", 3).await.unwrap(), (0, 2));

        assert!(replay_batch(&b, new, &intent, &[], || true).await.unwrap_err().to_string().contains("invalid intent"));
        let oversized = vec![0; INTENT_MAX_BYTES + 1];
        assert!(
            replay_batch(&b, new, &intent, &oversized, || true)
                .await
                .unwrap_err()
                .to_string()
                .contains("invalid intent")
        );
        let wrong_count = Intent { count: 3, ..intent.clone() };
        assert!(
            replay_batch(&b, new, &wrong_count, &batch, || true)
                .await
                .unwrap_err()
                .to_string()
                .contains("invalid producer batch")
        );
        let gap = Intent { at: 3, ..intent.clone() };
        assert!(
            replay_batch(&b, new, &gap, &batch, || true)
                .await
                .unwrap_err()
                .to_string()
                .contains("cannot verify delivery")
        );
        let wrong_batch = client::encode_idempotent_records(
            (0..2).map(|_| (None, Some(Bytes::from_static(b"wrong producer")), Default::default())),
            now,
            124,
        )
        .unwrap();
        let different_producer = Intent { pid: 124, ..intent };
        assert!(
            replay_batch(&b, new, &different_producer, &wrong_batch, || true)
                .await
                .unwrap_err()
                .to_string()
                .contains("different batch")
        );
        drop(b);
        std::fs::remove_dir_all(dir).unwrap();
    }

    #[tokio::test]
    async fn rpc_checks_framing_and_leader_epoch() {
        let dir = std::env::temp_dir().join(format!("vayumq-cdc-rpc-{}", Uuid::new_v4()));
        let (b, dest) = broker(&dir, 1);
        assert!(serve_rpc(&b, &[]).await.is_err());
        assert!(serve_rpc(&b, &[0, 0, 0, 4, b'{']).await.is_err());
        assert!(serve_rpc(&b, &[0, 0, 0, 1, b'{']).await.is_err());
        let req = Request { topic: "out", dest, op: Op::Read { at: -1 } };
        let reply = serve_rpc(&b, &pack(&req, &[]).unwrap()).await.unwrap();
        assert_eq!(reply[0], 1);
        assert!(String::from_utf8_lossy(&reply[1..]).contains("invalid CDC request"));
        let req = Request { topic: "out", dest: Leader { epoch: 0, ..dest }, op: Op::Bounds };
        let reply = serve_rpc(&b, &pack(&req, &[]).unwrap()).await.unwrap();
        assert_eq!(reply[0], 1);
        assert!(String::from_utf8_lossy(&reply[1..]).contains("no longer leader"));
        let req = Request { topic: "out", dest, op: Op::Bounds };
        let reply = serve_rpc(&b, &pack(&req, &[]).unwrap()).await.unwrap();
        assert_eq!(reply[0], 0);
        assert_eq!(serde_json::from_slice::<(i64, i64)>(&reply[1..]).unwrap(), (0, 0));
        drop(b);
        std::fs::remove_dir_all(dir).unwrap();
    }
}
