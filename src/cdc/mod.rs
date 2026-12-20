// SPDX-License-Identifier: AGPL-3.0-only
// Copyright (c) 2026 Cubiconix Technologies Private Limited

//! Built-in change data capture: database changes stream into topics with no Kafka Connect or
//! Debezium cluster. `vayu cdc add shop postgres://cdc@db/app --tables public.orders` and the
//! broker snapshots the tables, then streams every committed change, as Debezium-compatible JSON
//! events (`before`/`after`/`source`/`op`), into `<prefix>.<schema>.<table>`.
//!
//! Files: `mod.rs` (config, supervisor, sink: everything that is not database specific, and the
//! `vayu cdc` CLI), `postgres.rs` (the Postgres source), `pg.rs` (wire protocol), `pgoutput.rs`
//! (replication stream decoding), `convert.rs` (values and the event envelope).
//!
//! Storage, like the scheduler (schedule.rs) and Kafka Connect (config/offset/status topics):
//!   `__vayu_cdc_connectors`  compacted, key = connector name, value = `Config` JSON. Written by
//!                            `vayu cdc add/remove` over the Kafka protocol; survives restarts.
//!   `__vayu_cdc_state`       compacted, key = name -> source state (snapshot progress),
//!                            key = "status:<name>" -> last `Status` (for `vayu cdc list`).
//! In a cluster the state partition leader runs the connectors. See cluster.rs for ownership,
//! compare-and-append and Kafka producer replay of durable batch intents.
//!
//! Exactly once into VayuMQ (no event missed, none duplicated, across broker and database
//! crashes): every record carries header `vayu-cdc-pos` = "<run> <lsn> <index>", the position of
//! the change in the database's commit order (index = record number inside the transaction).
//! A CDC topic has one partition written only by its connector, and appends are durable in
//! order, so the last record of a topic is the highest position it holds. After a restart the
//! source replays from the database's own durable position (Postgres: the slot's
//! confirmed_flush_lsn, which is only advanced after the records are fsynced here) and the sink
//! drops every record at or below the topic's last position. Debezium does the same skip with its
//! stored offsets (`WalPositionLocator`, `lsn_proc`/`lsn_commit` in PostgresOffsetContext) but
//! its offsets are committed separately from the data, so it is at-least-once; here the data is
//! the offset. `<run>` (one per slot incarnation) keeps a removed and re-added connector from
//! skipping against old records.
// Limit: one partition per CDC topic (total order per table); per-partition positions if a table outgrows one partition.

use std::collections::{BTreeMap, HashMap};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use anyhow::{Context, Result, bail};
use bytes::Bytes;
use clap::Subcommand;
use kafka_protocol::messages::fetch_request::{FetchPartition, FetchTopic};
use kafka_protocol::messages::list_offsets_request::{ListOffsetsPartition, ListOffsetsTopic};
use kafka_protocol::messages::*;
use kafka_protocol::protocol::StrBytes;
use kafka_protocol::records::Record;
use serde::{Deserialize, Serialize};

use crate::client::{self, Headers, topic_name};
use crate::data;
use crate::server::Broker;

mod cluster;
pub mod convert;
pub mod pg;
pub mod pgoutput;
pub mod postgres;

pub use cluster::{OWNER_TIMEOUT, serve_rpc};

pub const CONNECTORS: &str = "__vayu_cdc_connectors";
pub const STATE: &str = "__vayu_cdc_state";
pub const H_POS: &str = "vayu-cdc-pos";

/// Per-topic batch bound: under the default max.message.bytes (1 MiB) of a consumer's fetch.
const BATCH_BYTES: usize = 512 << 10;
/// Records held in memory before a flush is forced (all topics together).
const MAX_PENDING_RECORDS: usize = 5000;
const MAX_PENDING_BYTES: usize = 4 << 20;
/// CDC topics accept one row up to this size (a single huge row is its own batch).
const TOPIC_MAX_MESSAGE_BYTES: &str = "16777216";

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize, clap::ValueEnum)]
#[serde(rename_all = "lowercase")]
pub enum SnapshotMode {
    /// Copy the current rows first (op "r"), then stream changes (Debezium snapshot.mode=initial)
    Initial,
    /// Only stream changes made after the connector was added (Debezium no_data)
    Never,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct Config {
    pub name: String,
    /// postgres://user@host:port/db, never with a password.
    pub url: String,
    /// schema.table
    pub tables: Vec<String>,
    pub topic_prefix: String,
    pub snapshot: SnapshotMode,
    /// Environment variable of the broker process holding the password (default PGPASSWORD).
    #[serde(default)]
    pub password_env: Option<String>,
    /// File on the broker host holding the password (trailing newline ignored).
    #[serde(default)]
    pub password_file: Option<String>,
    /// Set by `vayu cdc remove`: stop and drop the replication slot and publication.
    #[serde(default)]
    pub removed: bool,
}

impl Config {
    /// The password, read when connecting; never stored in a topic and never logged.
    pub fn password(&self) -> Result<Option<String>> {
        if let Some(f) = &self.password_file {
            let s = std::fs::read_to_string(f).with_context(|| format!("read password file {f}"))?;
            return Ok(Some(s.trim_end_matches(['\n', '\r']).to_string()));
        }
        let var = self.password_env.as_deref().unwrap_or("PGPASSWORD");
        match std::env::var(var) {
            Ok(p) => Ok(Some(p)),
            Err(_) if self.password_env.is_some() => {
                bail!("environment variable {var} (--password-env) is not set in the broker")
            }
            Err(_) => Ok(None),
        }
    }
}

/// What the console and `vayu cdc list` show per connector.
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
pub struct Status {
    /// starting | snapshot | streaming | error
    pub state: String,
    pub error: Option<String>,
    pub snapshot_rows: u64,
    /// Change events (c/u/d) written since the broker started.
    pub events: u64,
    /// Commit time of the newest change written, Unix ms.
    pub last_event_ms: Option<i64>,
    /// Position the database may forget (Postgres: confirmed_flush_lsn we sent).
    pub confirmed: Option<String>,
    /// Newest position the database reported (Postgres: WAL end).
    pub server: Option<String>,
    /// server - confirmed, in bytes of WAL.
    pub lag_bytes: Option<u64>,
}

/// Live status per connector name, for the console (read-only).
// Limit: process-wide static like schedule::STATS (one broker per process)
pub static STATUS: Mutex<BTreeMap<String, Status>> = Mutex::new(BTreeMap::new());

/// A database change source. Postgres is the one here; MySQL (community) and Oracle / SQL
/// Server / Db2 (enterprise) implement the same two calls. Positions are (u64, u64) in the
/// database's commit order (Postgres: commit LSN, record index in the transaction).
pub trait Source: Send + Sync {
    /// Snapshot if needed, then stream changes into `sink`; returns only with an error, after
    /// which the supervisor calls it again (crash-only: all progress is durable).
    fn run(&self, sink: &mut Sink) -> impl Future<Output = Result<()>> + Send;
    /// After `vayu cdc remove`: drop what `run` created in the database (slot, publication).
    fn cleanup(&self, state: serde_json::Value) -> impl Future<Output = Result<()>> + Send;
}

// ---------------------------------------------------------------------------
// Sink: the database-independent half (topics, positions, durable state, status).

/// (key, value, headers) of one record.
type KeyValue = (Option<Bytes>, Option<Bytes>, Headers);

pub struct Sink {
    b: Arc<Broker>,
    state: Option<Arc<cluster::StateLog>>,
    pub name: String,
    /// Run id stamped into positions; set by the source from its state.
    pub run: String,
    pending: BTreeMap<String, Vec<KeyValue>>,
    count: usize,
    bytes: usize,
}

pub fn pos_header(run: &str, lsn: u64, idx: u64) -> (StrBytes, Option<Bytes>) {
    (StrBytes::from_static_str(H_POS), Some(Bytes::from(format!("{run} {lsn} {idx}"))))
}

/// (lsn, idx) of a record written by run `run`.
pub fn parse_pos(r: &Record, run: &str) -> Option<(u64, u64)> {
    let v = r.headers.iter().find(|(k, _)| **k == *H_POS)?.1.as_ref()?;
    let mut p = std::str::from_utf8(v).ok()?.split(' ');
    (p.next()? == run).then_some(())?;
    Some((p.next()?.parse().ok()?, p.next()?.parse().ok()?))
}

/// Topic for a table: `<prefix>.<schema>.<table>`, characters Kafka does not allow become `_`
/// (Debezium TopicSelector / SchemaNameAdjuster do the same).
pub fn topic_for(prefix: &str, schema: &str, table: &str) -> String {
    format!("{prefix}.{schema}.{table}")
        .chars()
        .map(|c| if c.is_ascii_alphanumeric() || matches!(c, '.' | '_' | '-') { c } else { '_' })
        .collect()
}

impl Sink {
    fn new(b: Arc<Broker>, name: &str, state: Option<Arc<cluster::StateLog>>) -> Sink {
        Sink { b, state, name: name.to_string(), run: String::new(), pending: BTreeMap::new(), count: 0, bytes: 0 }
    }

    pub fn status(&self, f: impl FnOnce(&mut Status)) {
        // A final update from an aborted stream must not recreate a cleared sample.
        if let Some(status) = STATUS.lock().unwrap().get_mut(&self.name) {
            f(status);
        }
    }

    pub async fn load_state(&self) -> Result<Option<serde_json::Value>> {
        let v = match &self.state {
            Some(s) => s.get(&self.name).await?,
            None => {
                let (start, end) = bounds(&self.b, STATE).await?;
                latest(&self.b, STATE, start, end).await?.remove(&self.name).flatten()
            }
        };
        v.map(|v| serde_json::from_slice(&v).context("corrupt CDC state")).transpose()
    }

    /// Durable (fsynced) before it returns.
    pub async fn save_state(&self, v: &serde_json::Value) -> Result<()> {
        write_state(&self.b, self.state.as_deref(), &self.name, Some(serde_json::to_vec(v)?.into())).await
    }

    pub async fn ensure_topic(&self, topic: &str) -> Result<()> {
        if let Some(c) = &self.b.cluster {
            return cluster::ensure_output_topic(c, topic).await;
        }
        if self.b.store.topic(topic).is_none() {
            self.b.store.create_topic_with_configs(
                topic,
                1,
                &[("max.message.bytes".into(), TOPIC_MAX_MESSAGE_BYTES.into())],
            )?;
            tracing::info!("cdc {}: created topic {topic}", self.name);
        }
        Ok(())
    }

    /// The last record of `topic` (partition 0), if any.
    pub async fn last(&self, topic: &str) -> Result<Option<Record>> {
        let (start, end) = bounds(&self.b, topic).await?;
        if end <= start {
            return Ok(None);
        }
        // The last batch may hold many records; read from the batch containing end - 1.
        read(&self.b, topic, end - 1)
            .await?
            .into_iter()
            .find(|r| r.offset == end - 1)
            .map(Some)
            .with_context(|| format!("{topic}-0: missing last record at offset {}", end - 1))
    }

    pub fn push(&mut self, topic: &str, key: Option<String>, value: Option<String>, headers: Headers) {
        let size = key.as_ref().map_or(0, String::len) + value.as_ref().map_or(0, String::len) + 64;
        self.count += 1;
        self.bytes += size;
        self.pending.entry(topic.to_string()).or_default().push((
            key.map(Bytes::from),
            value.map(Bytes::from),
            headers,
        ));
    }

    pub fn is_empty(&self) -> bool {
        self.count == 0
    }

    pub fn full(&self) -> bool {
        self.count >= MAX_PENDING_RECORDS || self.bytes >= MAX_PENDING_BYTES
    }

    /// Appends everything pushed; returns once it is durable. Batches go to all topics at
    /// once on a single broker. Cluster writes publish and clear one durable intent at a time.
    /// Each batch stays under BATCH_BYTES unless a single record is bigger.
    pub async fn flush(&mut self) -> Result<()> {
        let now = client::now_ms();
        let mut waits = vec![];
        for (topic, recs) in std::mem::take(&mut self.pending) {
            let mut batch = vec![];
            let mut size = 0;
            let mut it = recs.into_iter().peekable();
            while let Some(r) = it.next() {
                size += r.0.as_ref().map_or(0, Bytes::len) + r.1.as_ref().map_or(0, Bytes::len) + 64;
                batch.push(r);
                let next = it
                    .peek()
                    .map_or(0, |n| n.0.as_ref().map_or(0, Bytes::len) + n.1.as_ref().map_or(0, Bytes::len) + 64);
                if it.peek().is_none() || size + next > BATCH_BYTES {
                    let records = std::mem::take(&mut batch);
                    if let Some(state) = &self.state {
                        state.publish(&self.b, &self.name, &topic, records).await?;
                    } else {
                        let enc = client::encode_records(records, now)?;
                        waits.push((
                            topic.clone(),
                            data::produce(&self.b, client::produce_request(&topic, vec![(0, enc)], -1), 9),
                        ));
                    }
                    size = 0;
                }
            }
        }
        self.count = 0;
        self.bytes = 0;
        for (topic, w) in waits {
            let resp = w.await;
            let r = &resp.responses[0].partition_responses[0];
            if r.error_code != 0 {
                let msg = r.error_message.as_deref().unwrap_or_default();
                bail!("writing to {topic}-0: error {} {msg}", r.error_code);
            }
        }
        Ok(())
    }
}

// ---------------------------------------------------------------------------
// Broker-internal topic access (same Produce/Fetch/ListOffsets paths as clients, like schedule.rs).

async fn bounds(b: &Broker, topic: &str) -> Result<(i64, i64)> {
    if b.cluster.is_some() { cluster::bounds(b, topic).await } else { bounds_local(b, topic, -1).await }
}

async fn bounds_local(b: &Broker, topic: &str, epoch: i32) -> Result<(i64, i64)> {
    let mut out = [0; 2];
    for (i, ts) in [-2, -1].into_iter().enumerate() {
        let req = ListOffsetsRequest::default().with_replica_id(BrokerId(-1)).with_topics(vec![
            ListOffsetsTopic::default().with_name(topic_name(topic)).with_partitions(vec![
                ListOffsetsPartition::default()
                    .with_partition_index(0)
                    .with_timestamp(ts)
                    .with_current_leader_epoch(epoch),
            ]),
        ]);
        let resp = data::list_offsets(b, req, 8).await;
        let r = &resp.topics[0].partitions[0];
        if r.error_code != 0 {
            bail!("offsets of {topic}-0: error {}", r.error_code);
        }
        out[i] = r.offset;
    }
    Ok((out[0], out[1]))
}

async fn read(b: &Broker, topic: &str, at: i64) -> Result<Vec<Record>> {
    let records =
        if b.cluster.is_some() { cluster::read(b, topic, at).await? } else { read_local(b, topic, at, -1).await? };
    Ok(client::decode(records)?.into_iter().filter(|r| r.offset >= at).collect())
}

async fn read_local(b: &Broker, topic: &str, at: i64, epoch: i32) -> Result<Bytes> {
    let req = FetchRequest::default()
        .with_replica_id(BrokerId(-1))
        .with_max_wait_ms(0)
        .with_min_bytes(1)
        .with_max_bytes(4 << 20)
        .with_topics(vec![FetchTopic::default().with_topic(topic_name(topic)).with_partitions(vec![
            FetchPartition::default().with_partition(0).with_fetch_offset(at).with_partition_max_bytes(4 << 20)
                .with_current_leader_epoch(epoch),
        ])]);
    let resp = data::fetch(b, req, 12).await;
    let r = &resp.responses[0].partitions[0];
    if r.error_code != 0 {
        bail!("read {topic}-0 at offset {at}: error {}", r.error_code);
    }
    Ok(r.records.clone().unwrap_or_default())
}

/// Latest value per key of a compacted internal topic (None = tombstone).
async fn latest(b: &Broker, topic: &str, mut at: i64, end: i64) -> Result<HashMap<String, Option<Bytes>>> {
    let mut out = HashMap::new();
    while at < end {
        let recs = read(b, topic, at).await?;
        let Some(last) = recs.last() else { bail!("{topic}-0: no records at offset {at} below {end}") };
        at = last.offset + 1;
        for r in recs.into_iter().take_while(|r| r.offset < end) {
            if let Some(k) = r.key.as_ref().and_then(|k| std::str::from_utf8(k).ok()) {
                out.insert(k.to_string(), r.value);
            }
        }
    }
    Ok(out)
}

async fn write_state(
    b: &Arc<Broker>,
    state: Option<&cluster::StateLog>,
    key: &str,
    value: Option<Bytes>,
) -> Result<()> {
    if let Some(state) = state {
        return state.put(b, key, value).await;
    }
    let batch = client::encode_batch([(Some(Bytes::from(key.to_string())), value)], client::now_ms())?;
    let resp = data::produce(b, client::produce_request(STATE, vec![(0, batch)], -1), 9).await;
    let code = resp.responses[0].partition_responses[0].error_code;
    if code != 0 {
        bail!("writing {STATE}-0: error {code}");
    }
    Ok(())
}

// ---------------------------------------------------------------------------
// Supervisor: one task per connector, restarted with backoff on any error.

fn ensure_topics(b: &Broker) -> Result<()> {
    for t in [CONNECTORS, STATE] {
        if b.store.topic(t).is_none() {
            b.store.create_topic_with_configs(
                t,
                1,
                &[("cleanup.policy".into(), "compact".into()), ("retention.ms".into(), "-1".into())],
            )?;
        }
    }
    Ok(())
}

fn source(cfg: &Config) -> Result<postgres::PgSource> {
    check_url(&cfg.url)?;
    if cfg.url.starts_with("postgres://") || cfg.url.starts_with("postgresql://") {
        return postgres::PgSource::new(cfg.clone());
    }
    bail!("unsupported database URL scheme (expected postgres:// or postgresql://)")
}

async fn supervise(b: Arc<Broker>, cfg: Config, state: Option<Arc<cluster::StateLog>>) {
    let mut backoff = 1;
    loop {
        let started = std::time::Instant::now();
        let mut sink = Sink::new(b.clone(), &cfg.name, state.clone());
        {
            let mut statuses = STATUS.lock().unwrap();
            let s = statuses.entry(cfg.name.clone()).or_default();
            s.state = "starting".into();
            s.lag_bytes = None;
        }
        let result = async {
            let src = source(&cfg)?;
            if let Some(state) = &state {
                state.replay(&b, &cfg.name).await?;
            }
            src.run(&mut sink).await
        }
        .await;
        let err = result.err().unwrap_or_else(|| anyhow::anyhow!("source stopped"));
        let msg = format!("{err:#}");
        if started.elapsed() > Duration::from_secs(60) {
            backoff = 1; // it ran fine for a while: this is a new failure, retry fast
        }
        tracing::error!("cdc {}: {msg}; retrying in {backoff}s", cfg.name);
        sink.status(|s| {
            s.state = "error".into();
            s.error = Some(msg);
        });
        tokio::time::sleep(Duration::from_secs(backoff)).await;
        backoff = (backoff * 2).min(30);
    }
}

async fn cleanup(b: Arc<Broker>, cfg: Config, state: Option<Arc<cluster::StateLog>>) -> Result<()> {
    if let Some(state) = &state {
        state.replay(&b, &cfg.name).await?;
    }
    let sink = Sink::new(b.clone(), &cfg.name, state.clone());
    if let Some(value) = sink.load_state().await? {
        source(&cfg)?.cleanup(value).await?;
        write_state(&b, state.as_deref(), &cfg.name, None).await?;
        tracing::info!("cdc {}: removed from {STATE}-0 and dropped Postgres replication slot", cfg.name);
    }
    write_state(&b, state.as_deref(), &format!("status:{}", cfg.name), None).await
}

// Dropping the leadership session cancels every worker, including ones in startup or backoff.
struct Worker(tokio::task::JoinHandle<()>);

impl Drop for Worker {
    fn drop(&mut self) {
        self.0.abort();
    }
}

/// Starts the CDC supervisor: watches the config topic and runs one task per connector.
pub fn spawn(b: Arc<Broker>) -> Result<()> {
    if let Some(c) = b.cluster.clone() {
        cluster::spawn(b, c);
    } else {
        ensure_topics(&b)?;
        tokio::spawn(run_supervisor(b, None));
    }
    Ok(())
}

async fn run_supervisor(b: Arc<Broker>, state: Option<Arc<cluster::StateLog>>) {
    let mut running: HashMap<String, (Config, Worker)> = HashMap::new();
    // A connector removed and added again under the same name starts after its cleanup.
    let mut cleanups: HashMap<String, Worker> = HashMap::new();
    let mut at = 0;
    let mut saved: HashMap<String, Status> = HashMap::new();
    let mut tick = 0u64;
    loop {
        cleanups.retain(|_, h| !h.0.is_finished());
        match read_configs(&b, &mut at).await {
            Ok(changes) => {
                for (name, cfg) in changes {
                    if running.get(&name).is_some_and(|(c, _)| Some(c) == cfg.as_ref()) {
                        continue;
                    }
                    if let Some((_, mut h)) = running.remove(&name) {
                        h.0.abort();
                        let _ = (&mut h.0).await;
                    }
                    // Forget the last sample after the worker stops, even if cleanup needs retries.
                    STATUS.lock().unwrap().remove(&name);
                    saved.remove(&name);
                    let prev = cleanups.remove(&name);
                    let state = state.clone();
                    match cfg {
                        Some(c) if c.removed => {
                            let b = b.clone();
                            cleanups.insert(
                                name,
                                Worker(tokio::spawn(async move {
                                    if let Some(mut p) = prev {
                                        let _ = (&mut p.0).await;
                                    }
                                    loop {
                                        match cleanup(b.clone(), c.clone(), state.clone()).await {
                                            Ok(()) => break,
                                            Err(e) => {
                                                tracing::warn!("cdc {}: cleanup at {STATE}-0 failed: {e:#}", c.name)
                                            }
                                        }
                                        tokio::time::sleep(Duration::from_secs(1)).await;
                                    }
                                })),
                            );
                        }
                        Some(c) => {
                            tracing::info!("cdc {name}: starting from {STATE}-0, output prefix {}", c.topic_prefix);
                            let b = b.clone();
                            let c2 = c.clone();
                            let h = Worker(tokio::spawn(async move {
                                if let Some(mut p) = prev {
                                    let _ = (&mut p.0).await;
                                }
                                supervise(b, c2, state).await
                            }));
                            running.insert(name, (c, h));
                        }
                        None => {}
                    }
                }
            }
            Err(e) => tracing::warn!("cdc: reading {CONNECTORS}-0: {e:#}"),
        }
        tick += 1;
        {
            // Persist status for `vayu cdc list` (Kafka Connect's status topic): a new state or
            // error at once, counters every 10 s.
            let now: Vec<(String, Status)> = STATUS
                .lock()
                .unwrap()
                .iter()
                .filter(|(n, _)| running.contains_key(*n))
                .map(|(n, s)| (n.clone(), s.clone()))
                .collect();
            for (name, s) in now {
                let old = saved.get(&name);
                let urgent = old.is_none_or(|o| (&o.state, &o.error) != (&s.state, &s.error));
                if old != Some(&s) && (urgent || tick.is_multiple_of(10)) {
                    let mut v = serde_json::to_value(&s).unwrap_or_default();
                    v["updated_ms"] = client::now_ms().into();
                    match write_state(
                        &b,
                        state.as_deref(),
                        &format!("status:{name}"),
                        serde_json::to_vec(&v).ok().map(Bytes::from),
                    )
                    .await
                    {
                        Ok(()) => {
                            saved.insert(name, s);
                        }
                        Err(e) => tracing::warn!("cdc {name}: saving status in {STATE}-0: {e:#}"),
                    }
                }
            }
        }
        tokio::time::sleep(Duration::from_secs(1)).await;
    }
}

/// New connector records since `at` (name -> config, None for a tombstone), in order.
async fn read_configs(b: &Broker, at: &mut i64) -> Result<Vec<(String, Option<Config>)>> {
    let (start, end) = bounds(b, CONNECTORS).await?;
    let mut next = (*at).max(start);
    let mut out = vec![];
    while next < end {
        let recs = read(b, CONNECTORS, next).await?;
        let Some(last) = recs.last() else { bail!("{CONNECTORS}-0: no records at offset {next} below {end}") };
        next = last.offset + 1;
        for r in recs.into_iter().take_while(|r| r.offset < end) {
            let Some(name) = r.key.as_ref().and_then(|k| std::str::from_utf8(k).ok()).filter(|k| valid_name(k)) else {
                tracing::warn!("{CONNECTORS}-0: ignoring invalid connector key at offset {}", r.offset);
                continue;
            };
            let name = name.to_string();
            match r.value {
                None => out.push((name, None)),
                Some(v) => match parse_config(&name, &v) {
                    Some(c) => out.push((name, Some(c))),
                    None => tracing::warn!("{CONNECTORS}-0: ignoring invalid config for {name} at offset {}", r.offset),
                },
            }
        }
    }
    *at = end.max(*at);
    // Only the latest record per name matters (a remove followed by an add is just the add).
    let mut seen = std::collections::HashSet::new();
    out.reverse();
    out.retain(|(n, _)| seen.insert(n.clone()));
    out.reverse();
    Ok(out)
}

fn parse_config(name: &str, value: &[u8]) -> Option<Config> {
    let cfg: Config = serde_json::from_slice(value).ok()?;
    (cfg.name == name && !cfg.tables.is_empty() && check_url(&cfg.url).is_ok()).then_some(cfg)
}

// ---------------------------------------------------------------------------
// `vayu cdc`

#[derive(Subcommand)]
pub enum Cdc {
    /// Stream changes of database tables into topics `<prefix>.<schema>.<table>`
    Add {
        /// Connector name: lowercase letters, digits, underscore (also names the slot and publication `vayu_<name>`)
        name: String,
        /// Database URL without a password, e.g. postgres://cdc@db.internal:5432/app
        url: String,
        /// Tables, comma-separated: schema.table (schema defaults to public)
        #[arg(long, value_delimiter = ',', required = true)]
        tables: Vec<String>,
        /// Topic prefix (default: the connector name)
        #[arg(long)]
        topic_prefix: Option<String>,
        /// initial: copy existing rows first; never: only new changes
        #[arg(long, value_enum, default_value = "initial")]
        snapshot: SnapshotMode,
        /// Environment variable of the broker holding the password (default PGPASSWORD)
        #[arg(long, conflicts_with = "password_file")]
        password_env: Option<String>,
        /// File on the broker host holding the password
        #[arg(long)]
        password_file: Option<String>,
    },
    /// List connectors and their status
    List,
    /// Stop a connector and drop its replication slot and publication (topics are kept)
    Remove { name: String },
}

/// Strips a password from a URL; Err if there was one.
fn check_url(url: &str) -> Result<()> {
    let rest = url.split_once("://").map(|(_, r)| r).context("URL must look like postgres://user@host:5432/db")?;
    let auth = rest.split(['/', '?']).next().unwrap_or_default();
    if let Some((userinfo, _)) = auth.rsplit_once('@')
        && userinfo.contains(':')
    {
        bail!(
            "don't put the password in the URL: it would be stored in topic {CONNECTORS}. Give the broker the password with --password-env VAR (an environment variable of the broker) or --password-file PATH (a file on the broker host); without either the broker uses its PGPASSWORD"
        );
    }
    Ok(())
}

pub fn valid_name(n: &str) -> bool {
    !n.is_empty() && n.len() <= 50 && n.bytes().all(|c| c.is_ascii_lowercase() || c.is_ascii_digit() || c == b'_')
}

async fn all_configs(c: &mut client::Conn) -> Result<BTreeMap<String, Config>> {
    Ok(read_compacted(c, CONNECTORS, valid_name)
        .await?
        .into_iter()
        .filter_map(|(k, v)| {
            let cfg = parse_config(&k, &v?)?;
            (!cfg.removed).then_some((k, cfg))
        })
        .collect())
}

async fn read_compacted(
    c: &mut client::Conn,
    topic: &str,
    keep: impl Fn(&str) -> bool,
) -> Result<HashMap<String, Option<Bytes>>> {
    let end = c
        .list_offsets(topic, &[0], -1)
        .await
        .with_context(|| format!("{topic} not found: is this a VayuMQ broker with CDC?"))?[0];
    let mut at = c.list_offsets(topic, &[0], -2).await?[0];
    let mut out = HashMap::new();
    while at < end {
        let got = c.fetch(topic, &[(0, at)], 1000).await?;
        let recs = got.into_iter().flat_map(|(_, _, r)| r).collect::<Vec<_>>();
        let Some(last) = recs.last() else { break };
        at = last.offset + 1;
        for r in recs.into_iter().take_while(|r| r.offset < end) {
            if let Some(k) = r.key.as_ref().and_then(|k| std::str::from_utf8(k).ok()).filter(|k| keep(k)) {
                out.insert(k.to_string(), r.value);
            }
        }
    }
    Ok(out)
}

async fn put_config(c: &mut client::Conn, cfg: &Config) -> Result<()> {
    let batch = client::encode_batch(
        [(Some(Bytes::from(cfg.name.clone())), Some(Bytes::from(serde_json::to_vec(cfg)?)))],
        client::now_ms(),
    )?;
    c.produce(CONNECTORS, 0, batch, -1).await?;
    Ok(())
}

pub async fn cli(bootstrap: &str, cmd: Cdc) -> Result<()> {
    let mut route = crate::cli::Leaders::new(client::Conn::connect(bootstrap).await?, bootstrap, CONNECTORS).await?;
    let c = route.conn(0).await?;
    match cmd {
        Cdc::Add { name, url, tables, topic_prefix, snapshot, password_env, password_file } => {
            if !valid_name(&name) {
                bail!("connector name {name:?}: use lowercase letters, digits and _ (at most 50)");
            }
            check_url(&url)?;
            let tables: Vec<String> = tables
                .iter()
                .map(|t| t.trim())
                .filter(|t| !t.is_empty())
                .map(|t| if t.contains('.') { t.to_string() } else { format!("public.{t}") })
                .collect();
            if tables.is_empty() {
                bail!("--tables is empty");
            }
            if all_configs(c).await?.contains_key(&name) {
                bail!("connector {name} already exists (vayu cdc remove {name} first)");
            }
            let prefix = topic_prefix.unwrap_or_else(|| name.clone());
            let cfg = Config {
                name: name.clone(),
                url,
                tables: tables.clone(),
                topic_prefix: prefix.clone(),
                snapshot,
                password_env,
                password_file,
                removed: false,
            };
            source(&cfg)?; // validates the URL
            put_config(c, &cfg).await?;
            println!(
                "added {name}: {} -> topics {}",
                tables.join(", "),
                tables
                    .iter()
                    .map(|t| {
                        let (s, n) = t.split_once('.').unwrap_or(("public", t));
                        topic_for(&prefix, s, n)
                    })
                    .collect::<Vec<_>>()
                    .join(", ")
            );
            println!("watch it with: vayu cdc list");
        }
        Cdc::List => {
            let cfgs = all_configs(c).await?;
            let mut route = crate::cli::Leaders::new(client::Conn::connect(bootstrap).await?, bootstrap, STATE).await?;
            let status: HashMap<String, serde_json::Value> =
                read_compacted(route.conn(0).await?, STATE, |k| k.starts_with("status:"))
                    .await?
                    .into_iter()
                    .filter_map(|(k, v)| {
                        Some((k.strip_prefix("status:")?.to_string(), serde_json::from_slice(&v?).ok()?))
                    })
                    .collect();
            if cfgs.is_empty() {
                println!("no connectors (add one with: vayu cdc add NAME postgres://user@host/db --tables public.t)");
            }
            for (name, cfg) in cfgs {
                let s = status.get(&name);
                let get = |k: &str| {
                    s.and_then(|s| s.get(k))
                        .filter(|v| !v.is_null())
                        .map(|v| v.as_str().map_or(v.to_string(), str::to_string))
                };
                let snapshot = if cfg.snapshot == SnapshotMode::Initial { "initial" } else { "never" };
                println!(
                    "{name}  {}  tables={}  prefix={}  snapshot={snapshot}",
                    cfg.url,
                    cfg.tables.join(","),
                    cfg.topic_prefix
                );
                println!(
                    "  state={}  snapshot_rows={}  events={}  lag_bytes={}  confirmed={}  last_event_ms={}{}",
                    get("state").unwrap_or_else(|| "pending".into()),
                    get("snapshot_rows").unwrap_or_else(|| "0".into()),
                    get("events").unwrap_or_else(|| "0".into()),
                    get("lag_bytes").unwrap_or_else(|| "-".into()),
                    get("confirmed").unwrap_or_else(|| "-".into()),
                    get("last_event_ms").unwrap_or_else(|| "-".into()),
                    get("error").map(|e| format!("\n  error: {e}")).unwrap_or_default()
                );
            }
        }
        Cdc::Remove { name } => {
            let Some(mut cfg) = all_configs(c).await?.remove(&name) else { bail!("no connector {name}") };
            cfg.removed = true;
            put_config(c, &cfg).await?;
            println!("removed {name}; the broker drops its replication slot and publication (topics are kept)");
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn names_and_urls() {
        assert!(valid_name("shop_1") && !valid_name("Shop") && !valid_name("a-b") && !valid_name(""));
        assert!(valid_name(&"a".repeat(50)) && !valid_name(&"a".repeat(51)));
        assert!(check_url("postgres://cdc@db:5432/app").is_ok());
        assert!(check_url("postgres://cdc:secret@db/app").is_err());
        assert!(check_url("postgres://db/app?x=a:b@c").is_ok());
        assert_eq!(topic_for("shop", "public", "order items"), "shop.public.order_items");
    }

    #[test]
    fn stored_config_keeps_the_connector_key_and_rejects_empty_tables() {
        let mut cfg = serde_json::json!({
            "name": "shop",
            "url": "postgres://cdc@host/app",
            "tables": ["public.orders"],
            "topic_prefix": "shop",
            "snapshot": "never"
        });
        let parse = |k, v: &serde_json::Value| parse_config(k, v.to_string().as_bytes());
        assert!(!parse("shop", &cfg).unwrap().removed);
        assert!(parse("other", &cfg).is_none());
        assert!(parse_config("shop", b"not json").is_none());
        cfg["removed"] = true.into();
        assert!(parse("shop", &cfg).unwrap().removed);
        cfg["tables"] = serde_json::json!([]);
        assert!(parse("shop", &cfg).is_none());
        cfg["tables"] = serde_json::json!(["public.orders"]);
        cfg["url"] = "postgres://cdc:secret@host/app".into();
        assert!(parse("shop", &cfg).is_none());
    }

    #[test]
    fn positions() {
        let mut r = Record {
            transactional: false,
            control: false,
            delete_horizon: false,
            partition_leader_epoch: -1,
            producer_id: -1,
            producer_epoch: -1,
            timestamp_type: kafka_protocol::records::TimestampType::Creation,
            offset: 0,
            sequence: -1,
            timestamp: 0,
            key: None,
            value: None,
            headers: Default::default(),
        };
        let (k, v) = pos_header("run1", 22437920, 3);
        r.headers.insert(k, v);
        assert_eq!(parse_pos(&r, "run1"), Some((22437920, 3)));
        assert_eq!(parse_pos(&r, "run2"), None);
    }

    /// State persistence: save, reload, overwrite, and a removed connector's tombstone.
    #[tokio::test]
    async fn state_roundtrip_survives_reopen() {
        let dir = std::env::temp_dir().join(format!("vayumq-cdc-state-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        let open = || {
            Arc::new(Broker {
                store: data::Store::open(&dir).unwrap(),
                groups: crate::group::Coordinator::open(&dir).unwrap(),
                txn: crate::txn::Coordinator::open(&dir).unwrap(),
                node_id: 0,
                host: "localhost".into(),
                port: 0,
                default_partitions: 1,
                cluster: None,
            })
        };
        {
            let b = open();
            ensure_topics(&b).unwrap();
            let s = Sink::new(b.clone(), "shop", None);
            assert_eq!(s.load_state().await.unwrap(), None);
            s.save_state(&serde_json::json!({"run": "a", "tables_done": 1})).await.unwrap();
            s.save_state(&serde_json::json!({"run": "a", "tables_done": 2})).await.unwrap();
            Sink::new(b.clone(), "other", None).save_state(&serde_json::json!({"run": "b"})).await.unwrap();
        }
        let b = open(); // reopen: state comes back from the fsynced log
        ensure_topics(&b).unwrap();
        let s = Sink::new(b.clone(), "shop", None);
        assert_eq!(s.load_state().await.unwrap(), Some(serde_json::json!({"run": "a", "tables_done": 2})));
        write_state(&b, None, "shop", None).await.unwrap();
        assert_eq!(s.load_state().await.unwrap(), None);
        // sink writes and reads back the last position of a topic
        let mut s = Sink::new(b.clone(), "shop", None);
        s.ensure_topic("shop.public.t").await.unwrap();
        assert!(s.last("shop.public.t").await.unwrap().is_none());
        for i in 0..3u64 {
            s.push(
                "shop.public.t",
                Some(format!("{{\"id\":{i}}}")),
                Some("{}".into()),
                [pos_header("r", 100, i)].into_iter().collect(),
            );
        }
        s.flush().await.unwrap();
        let last = s.last("shop.public.t").await.unwrap().unwrap();
        assert_eq!(parse_pos(&last, "r"), Some((100, 2)));
        let _ = std::fs::remove_dir_all(&dir);
    }
}
