// SPDX-License-Identifier: AGPL-3.0-only
// Copyright (c) 2026 The VayuMQ Authors

//! Storage and the data-path APIs (Produce, Fetch, ListOffsets, InitProducerId for idempotent
//! producers, DescribeProducers) and the partition side of transactions (markers, verification).
//! This file holds the topic registry (`Store`, Kafka's `LogManager` role), background
//! maintenance and the API handlers (Kafka's `KafkaApis` / `ReplicaManager` data path); the log
//! itself lives in submodules:
//!   `partition.rs`       one partition: append, fsync + high watermark, read, retention, recovery (`UnifiedLog`, `LogLoader`)
//!   `segment.rs`         segment files, sparse indexes, the batch header (`LogSegment`, `OffsetIndex`, `TimeIndex`)
//!   `producer_state.rs`  producers, open/aborted transactions, the recovery checkpoint (`ProducerStateManager`)
//!   `config.rs`          topic configs and names (`LogConfig`, `Topic`)
//!   `validate.rs`        produce validation (`LogValidator`)
//!   `compact.rs`         log compaction (`LogCleaner`)
//!   `remote.rs`          tiered storage: copies, remote reads, remote retention (`RemoteLogManager`)
//!
//! On-disk layout under the data dir:
//!   `<topic>.topic`              "uuid\npartitions\n" then "key=value\n" config overrides, written atomically
//!   `<topic>-<p>/<base>.log`     RecordBatches (magic v2) as received, baseOffset rewritten (and the max
//!                                timestamp / timestamp type when Kafka's LogValidator would rewrite them);
//!                                `<base>` is the segment's first offset, 20 digits (Kafka naming)
//!   `<topic>-<p>/<base>.index`   sparse offset index, one entry per ~4 KiB: (batch base - segment base: u32,
//!                                file position: u32), big-endian like Kafka's .index (Kafka stores the
//!                                batch's last offset; we store its base, which lookups need anyway)
//!   `<topic>-<p>/<base>.timeindex` (max timestamp so far: i64, offset of that batch - base: u32)
//!   `<topic>-<p>/checkpoint`     recovery point + producer state at it (see `encode_checkpoint`)
//!   `<topic>-<p>/cleaner-checkpoint` first dirty offset of a compacted partition (see `compact.rs`)
//!   `<topic>-<p>/<base>.snapshot` tiered topics: producer state at a sealed segment's end (`remote.rs`)
//!   `<topic>-<p>/remote-log-segments` tiered topics on a single node: the remote segments (`remote.rs`)
//!   `producer_id`                next producer id to hand out
//!
//! Durability: every produce fdatasyncs the partitions it touched before
//! answering (whatever acks says), and consumers only ever see data up to the
//! last fsync (high watermark), so nothing a client saw can be lost on crash.
//!
//! Recovery: segments wholly before the checkpoint are trusted with their index
//! files; only bytes after the checkpoint position are CRC-checked and re-indexed
//! (Kafka's recovery point + producer snapshot, merged into one file). Checkpoints
//! are written on every segment roll and every `MAINTENANCE_EVERY`, so after a
//! crash at most the active segment is scanned. State-topic retention keeps the segment with the
//! last committed scheduler state, even if a new segment contains an uncommitted replacement.

use std::collections::{BTreeMap, HashMap, VecDeque};
use std::fs::{self, File, OpenOptions};
use std::io::{self, BufReader, Read, Seek, SeekFrom, Write};
use std::os::unix::fs::FileExt;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex, RwLock};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use bytes::Bytes;
use kafka_protocol::messages::describe_producers_response::{PartitionResponse, ProducerState, TopicResponse};
use kafka_protocol::messages::fetch_response::{AbortedTransaction, FetchableTopicResponse, PartitionData};
use kafka_protocol::messages::list_offsets_response::{ListOffsetsPartitionResponse, ListOffsetsTopicResponse};
use kafka_protocol::messages::produce_response::{PartitionProduceResponse, TopicProduceResponse};
use kafka_protocol::messages::*;
use tokio::sync::Notify;
use uuid::Uuid;

use crate::server::Broker;

mod compact;
mod config;
mod dirs;
pub mod disk;
mod journal;
mod partition;
mod producer_state;
pub mod remote;
mod replica;
pub mod s3;
mod segment;
pub mod session;
mod validate;

use config::*;
use disk::LogDir;
use journal::{Journal, JournalRef};
use partition::*;
use producer_state::*;
use remote::*;
use replica::*;
use segment::*;

pub(crate) use compact::recompress;
pub use producer_state::{PRODUCER_ID_EXPIRATION_CHECK_MS, PRODUCER_ID_EXPIRATION_MS};
pub use replica::{NOT_LEADER_OR_FOLLOWER, ReplicaFetch, ReplicaFetched, ReplicaState, Role};

/// Per partition of a transactional produce: the verification guard to append with, or the
/// error to answer (see `Store::start_verification`).
pub type TxnChecks = HashMap<(String, i32), Result<Option<u64>, i16>>;

/// Kafka's Topic.hasCollision over any list of names (cluster metadata, here: CreateTopics).
pub fn colliding_name<'a>(existing: impl Iterator<Item = &'a String>, name: &str) -> Option<String> {
    colliding(existing, name)
}

pub use config::{
    CLEANUP_POLICY_DOC, KAFKA_TOPIC_CONFIGS, MAX_PARTITIONS_PER_REQUEST, TOPIC_CONFIGS, check_new_topic_configs,
    config_note, default_min_isr, s3_topic, unsupported_config, validate_config, validate_topic_name,
};

const OFFSET_OUT_OF_RANGE: i16 = 1;
const POLICY_VIOLATION: i16 = 44;
const CORRUPT_MESSAGE: i16 = 2;
const UNKNOWN_TOPIC_OR_PARTITION: i16 = 3;
const INVALID_REQUIRED_ACKS: i16 = 21;
const UNSUPPORTED_FOR_MESSAGE_FORMAT: i16 = 43;
const OUT_OF_ORDER_SEQUENCE_NUMBER: i16 = 45;
const INVALID_PRODUCER_EPOCH: i16 = 47;
const KAFKA_STORAGE_ERROR: i16 = 56;
const LEADER_NOT_AVAILABLE: i16 = 5;
const OFFSET_NOT_AVAILABLE: i16 = 78;
const INVALID_RECORD: i16 = 87;
const INVALID_REQUEST: i16 = 42;

#[cfg(test)]
const SEGMENT: &str = "00000000000000000000.log";
/// How often retention runs and dirty partitions are checkpointed.
// Limit: fixed 10s (Kafka: retention 5 min, checkpoint 60s); make it a broker setting if it matters
const MAINTENANCE_EVERY: Duration = Duration::from_secs(10);
const CHECKPOINT: &str = "checkpoint";
/// Written by a clean shutdown, taken at start (Kafka's CleanShutdownFileHandler).
const CLEAN_SHUTDOWN: &str = ".vayu_cleanshutdown";

/// Removes the clean shutdown marker: true if the last run left it (it stopped cleanly). A run
/// that crashes leaves none, so its logs may have lost what was acknowledged before fsync.
pub fn take_clean_shutdown(dir: &Path) -> io::Result<bool> {
    match fs::remove_file(dir.join(CLEAN_SHUTDOWN)) {
        Ok(()) => File::open(dir)?.sync_all().map(|()| true),
        Err(e) if e.kind() == io::ErrorKind::NotFound => Ok(false),
        Err(e) => Err(e),
    }
}

/// A topic's identity as other modules see it.
#[derive(Clone)]
pub struct TopicInfo {
    pub name: String,
    pub id: Uuid,
    pub partitions: i32,
}

struct Topic {
    info: TopicInfo,
    /// Explicit config overrides, as persisted.
    configs: BTreeMap<String, String>,
    parts: Vec<Arc<Partition>>,
}

type Topics = RwLock<HashMap<String, Arc<Topic>>>;

/// Every topic and its partitions (Kafka's LogManager role), plus the producer id counter.
pub struct Store {
    /// Reserve __vayu_audit for internal writes only when topic auditing is enabled.
    pub audit_topic: bool,
    /// The first data dir: topic metadata, producer ids, Raft, coordinators (Kafka's metadata.log.dir).
    dir: PathBuf,
    /// Every data dir, the first included (`--data-dirs`, Kafka's log.dirs; dirs.rs).
    dirs: Vec<Arc<LogDir>>,
    /// A data dir this broker had before is not among `dirs` or was not usable at startup: a
    /// partition found nowhere may be there, so it is not recreated empty (dirs.rs).
    dir_missing: bool,
    /// Replicas moving between data dirs (AlterReplicaLogDirs).
    moves: dirs::Moves,
    topics: Arc<Topics>,
    /// (next producer id, end of the block reserved in the `producer_id` file).
    next_pid: Mutex<(i64, i64)>,
    /// Woken after any append becomes readable, for waiters that watch every partition (audit,
    /// share groups). Fetches wait on their partitions' `Partition::readable` instead.
    appended: Notify,
    /// High watermarks saved by a previous run (replicated partitions only).
    saved_hw: Mutex<HashMap<(String, i32), i64>>,
    /// Cluster mode: this node's id. Partitions then start Offline (serve nothing) until the
    /// cluster metadata gives them a role.
    cluster_node: Mutex<Option<i32>>,
    /// Fenced brokers, from the cluster metadata (`set_ineligible_replicas`).
    ineligible: Mutex<Vec<i32>>,
    /// `--durability-log journal`: the node journal (journal.rs).
    journal: Option<Arc<Journal>>,
    /// `--remote-storage-bucket`: the object store tiered topics copy segments to (remote.rs).
    pub remote: Option<Arc<Remote>>,
    /// S3 topics' writer and read cache, on a cluster broker with an object store (s3.rs).
    pub s3: std::sync::OnceLock<Arc<s3::S3>>,
}

impl Store {
    /// Loads every topic in `dir` (recovering each partition after a crash) and, inside a tokio
    /// runtime, starts the retention/checkpoint and compaction tasks.
    #[cfg(test)]
    pub fn open(dir: &Path) -> anyhow::Result<Store> {
        Store::open_with(&[dir.to_path_buf()], false)
    }

    /// `open` over every data dir (the first holds the metadata), with the node journal when
    /// `journal` (`--durability-log journal`). A journal left by an earlier run is replayed
    /// either way, before anything is served.
    pub fn open_with(paths: &[PathBuf], journal: bool) -> anyhow::Result<Store> {
        let (dirs, dir_missing) = dirs::open_dirs(paths)?;
        let dir = dirs[0].path.clone();
        let dir = &dir;
        let journal = journal.then(|| Arc::new(Journal::new(dir.join(journal::DIR))));
        let mut topics = HashMap::new();
        let mut max_pid = -1;
        for entry in fs::read_dir(dir)? {
            let path = entry?.path();
            let Some(name) = path.file_name().and_then(|n| n.to_str()).and_then(|n| n.strip_suffix(".topic")) else {
                continue;
            };
            let meta = fs::read_to_string(&path)?;
            let mut lines = meta.lines();
            let (Some(id), Some(n)) = (lines.next(), lines.next()) else {
                anyhow::bail!("bad topic metadata {}", path.display());
            };
            let configs: BTreeMap<_, _> =
                lines.filter_map(|l| l.split_once('=')).map(|(k, v)| (k.to_string(), v.to_string())).collect();
            let info = TopicInfo { name: name.to_string(), id: id.parse()?, partitions: n.parse()? };
            let cfg = LogConfig::new(&configs);
            let parts = (0..info.partitions)
                .map(|p| {
                    let mut part = dirs::open_partition(&dirs, &format!("{name}-{p}"), &cfg)?;
                    part.journal = journal_ref(&journal, info.id, p);
                    Ok(Arc::new(part))
                })
                .collect::<anyhow::Result<Vec<_>>>()?;
            topics.insert(info.name.clone(), Arc::new(Topic { info, configs, parts }));
        }
        let next_journal = journal::replay(&dir.join(journal::DIR), &topics)?;
        if let Some(j) = &journal {
            j.start(next_journal)?;
        }
        for p in topics.values().flat_map(|t| &t.parts) {
            max_pid = max_pid.max(p.log.lock().unwrap().producers.keys().copied().max().unwrap_or(-1));
        }
        let stored: i64 = match fs::read_to_string(dir.join("producer_id")) {
            Ok(s) => s.trim().parse()?,
            Err(e) if e.kind() == io::ErrorKind::NotFound => 0,
            Err(e) => return Err(e.into()),
        };
        tracing::info!("opened {} topics from {}", topics.len(), dir.display());
        let topics = Arc::new(RwLock::new(topics));
        if let Ok(rt) = tokio::runtime::Handle::try_current() {
            rt.spawn(maintenance(Arc::downgrade(&topics), journal.clone()));
            rt.spawn(dirs::watch_failures(Arc::downgrade(&topics)));
            rt.spawn(expire_producers(Arc::downgrade(&topics)));
            rt.spawn(compact::cleaner(Arc::downgrade(&topics)));
        }
        Ok(Store {
            audit_topic: false,
            dir: dir.to_path_buf(),
            dirs,
            dir_missing,
            moves: Default::default(),
            topics,
            next_pid: Mutex::new((stored.max(max_pid + 1), 0)),
            appended: Notify::new(),
            saved_hw: Mutex::new(load_hws(dir)),
            cluster_node: Mutex::new(None),
            ineligible: Mutex::new(vec![]),
            journal,
            remote: None,
            s3: Default::default(),
        })
    }

    /// The last step of stopping (Kafka LogManager.shutdown): no more appends, every partition's
    /// active segment fsynced (older ones were on roll), then the clean shutdown marker. A
    /// partition already offline after a write error leaves the shutdown unclean.
    pub fn shutdown_cleanly(&self) -> io::Result<()> {
        let parts: Vec<_> = self.topics.read().unwrap().values().flat_map(|t| t.parts.clone()).collect();
        let mut clean = true;
        for p in parts {
            let mut log = p.log.lock().unwrap();
            clean &= !log.offline;
            if !log.deleted && !log.offline {
                log.offline = true;
                log.active().log.sync_data()?;
            }
        }
        if clean { write_atomic(&self.dir, CLEAN_SHUTDOWN, b"") } else { Ok(()) }
    }

    pub fn is_audit_topic(&self, name: &str) -> bool {
        self.audit_topic && name == crate::audit::TOPIC
    }

    /// All topics, sorted by name.
    pub fn topics(&self) -> Vec<TopicInfo> {
        let mut v: Vec<_> = self.topics.read().unwrap().values().map(|t| t.info.clone()).collect();
        v.sort_by(|a, b| a.name.cmp(&b.name));
        v
    }

    /// The topic, if it exists.
    pub fn topic(&self, name: &str) -> Option<TopicInfo> {
        self.get(name).map(|t| t.info.clone())
    }

    /// An existing topic whose name differs from `name` only by '.' vs '_' (see `colliding`).
    pub fn colliding_topic(&self, name: &str) -> Option<String> {
        colliding(self.topics.read().unwrap().keys(), name)
    }

    fn get(&self, name: &str) -> Option<Arc<Topic>> {
        self.topics.read().unwrap().get(name).cloned()
    }

    fn partition(&self, topic: &str, p: i32) -> Option<Arc<Partition>> {
        self.get(topic)?.parts.get(usize::try_from(p).ok()?).cloned()
    }

    /// Something in `part` may have become readable: wake the fetches waiting on it and the
    /// store-wide waiters.
    fn wake(&self, part: &Partition) {
        part.readable.notify_waiters();
        self.appended.notify_waiters();
    }

    /// Creates the topic with default configs; errors if it already exists.
    pub fn create_topic(&self, name: &str, partitions: i32) -> anyhow::Result<TopicInfo> {
        self.create_topic_with_configs(name, partitions, &[])
    }

    /// Creates the topic with config overrides (validated); errors if it already exists.
    pub fn create_topic_with_configs(
        &self,
        name: &str,
        partitions: i32,
        configs: &[(String, String)],
    ) -> anyhow::Result<TopicInfo> {
        self.create_topic_with_id(name, Uuid::new_v4(), partitions, configs)
    }

    /// As `create_topic_with_configs`, with the topic id chosen by the caller (cluster metadata).
    pub fn create_topic_with_id(
        &self,
        name: &str,
        id: Uuid,
        partitions: i32,
        configs: &[(String, String)],
    ) -> anyhow::Result<TopicInfo> {
        validate_topic_name(name).map_err(anyhow::Error::msg)?;
        if partitions < 1 {
            anyhow::bail!("partitions must be >= 1");
        }
        if partitions > MAX_PARTITIONS_PER_REQUEST {
            anyhow::bail!("Too many partitions in request.");
        }
        for (k, v) in configs {
            validate_config(k, v).map_err(anyhow::Error::msg)?;
        }
        let configs: BTreeMap<_, _> = configs.iter().map(|(k, v)| (k.clone(), v.trim().to_string())).collect();
        validate_configs(&configs)?;
        let mut topics = self.topics.write().unwrap();
        if topics.contains_key(name) {
            anyhow::bail!("topic {name} already exists");
        }
        if let Some(other) = colliding(topics.keys(), name) {
            anyhow::bail!("Topic '{name}' collides with existing topic: {other}");
        }
        let info = TopicInfo { name: name.to_string(), id, partitions };
        // Partition dirs first, metadata file last: a crash in between leaves only ignored dirs.
        let parts = self.new_partitions(&topics, name, id, 0..partitions, &LogConfig::new(&configs))?;
        self.write_meta(&info, &configs)?;
        topics.insert(name.to_string(), Arc::new(Topic { info: info.clone(), configs, parts }));
        Ok(info)
    }

    /// Fresh partitions, each in the data dir with the fewest (LogManager.nextLogDirs); leftovers
    /// of a deleted topic with the same name (crash mid-delete) are wiped from every dir.
    fn new_partitions(
        &self,
        topics: &HashMap<String, Arc<Topic>>,
        name: &str,
        id: Uuid,
        range: std::ops::Range<i32>,
        cfg: &LogConfig,
    ) -> io::Result<Vec<Arc<Partition>>> {
        let mut counts = self.partition_counts(topics);
        range
            .map(|i| {
                let leaf = format!("{name}-{i}");
                for d in self.dirs.iter().filter(|d| !d.failed()) {
                    if d.path.join(&leaf).exists() {
                        fs::remove_dir_all(d.path.join(&leaf))?;
                    }
                }
                let at = dirs::least_used(&self.dirs, &counts)
                    .ok_or_else(|| io::Error::other("every data dir is offline"))?;
                counts[at] += 1;
                let mut p = Partition::open(&self.dirs[at].path.join(&leaf), cfg.clone())?;
                p.log_dir = self.dirs[at].clone();
                p.journal = journal_ref(&self.journal, id, i);
                if let Some(me) = *self.cluster_node.lock().unwrap() {
                    p.log.lock().unwrap().repl = Some(Repl::offline(me));
                }
                Ok(Arc::new(p))
            })
            .collect()
    }

    fn write_meta(&self, info: &TopicInfo, configs: &BTreeMap<String, String>) -> io::Result<()> {
        let mut s = format!("{}\n{}\n", info.id, info.partitions);
        for (k, v) in configs {
            s += &format!("{k}={v}\n");
        }
        write_atomic(&self.dir, &format!("{}.topic", info.name), s.as_bytes())
    }

    /// Deletes the topic and its data.
    pub fn delete_topic(&self, name: &str) -> anyhow::Result<()> {
        // Limit: data is removed while holding the topics lock (Kafka renames dirs and deletes later);
        // rename-then-delete-async if deleting huge topics stalls other requests
        let mut topics = self.topics.write().unwrap();
        let Some(t) = topics.get(name).cloned() else { anyhow::bail!("unknown topic {name}") };
        // Metadata first: after a crash past this point the topic is gone and its dirs are wiped on reuse.
        fs::remove_file(self.dir.join(format!("{name}.topic")))?;
        File::open(&self.dir)?.sync_all()?;
        topics.remove(name);
        if let (Some(remote), true) = (self.remote.clone(), LogConfig::new(&t.configs).remote)
            && let Ok(rt) = tokio::runtime::Handle::try_current()
        {
            // ponytail: best effort; objects of a delete cut short by a crash stay in the bucket
            let (name, id) = (name.to_string(), t.info.id);
            rt.spawn(async move {
                match remote.delete_topic(&name, id).await {
                    Ok(n) => tracing::info!("{name}: deleted {n} objects from remote storage"),
                    Err(e) => tracing::warn!("{name}: deleting its objects from remote storage: {e}"),
                }
            });
        }
        for p in t.parts.iter() {
            // Stop in-flight appends and checkpoints from writing into the dir (or a recreated one).
            let missing = {
                let mut log = p.log.lock().unwrap();
                log.deleted = true;
                log.missing
            };
            p.readable.notify_waiters(); // waiting fetches answer now, not at their deadline
            *p.ckpt.lock().unwrap() = (i64::MAX, i64::MAX, i64::MAX);
            // An offline dir keeps its copy; it is ignored without the topic file and wiped on reuse.
            match fs::remove_dir_all(&p.dir) {
                Err(e) if !missing && !p.log_dir.failed() && e.kind() != io::ErrorKind::NotFound => {
                    return Err(e.into());
                }
                _ => {}
            }
        }
        Ok(())
    }

    /// Grows the topic to `total` partitions (never shrinks).
    pub fn add_partitions(&self, name: &str, total: i32) -> anyhow::Result<()> {
        let mut topics = self.topics.write().unwrap();
        let Some(t) = topics.get(name).cloned() else { anyhow::bail!("unknown topic {name}") };
        if total <= t.info.partitions {
            anyhow::bail!("topic {name} has {} partitions; the new count must be higher", t.info.partitions);
        }
        if total - t.info.partitions > MAX_PARTITIONS_PER_REQUEST {
            anyhow::bail!("Too many partitions in request.");
        }
        let mut parts = t.parts.clone();
        parts.extend(self.new_partitions(
            &topics,
            name,
            t.info.id,
            t.info.partitions..total,
            &LogConfig::new(&t.configs),
        )?);
        let info = TopicInfo { partitions: total, ..t.info.clone() };
        self.write_meta(&info, &t.configs)?;
        topics.insert(name.to_string(), Arc::new(Topic { info, configs: t.configs.clone(), parts }));
        Ok(())
    }

    /// With the journal: hold its writer while this request appends to its partitions
    /// (`Journal::hold`).
    fn journal_hold(&self) -> Option<journal::Hold> {
        self.journal.as_ref().map(|j| j.hold())
    }

    /// Effective topic configs (explicit overrides + defaults), e.g. retention.ms,
    /// retention.bytes, segment.bytes, cleanup.policy. None if the topic doesn't exist.
    /// Each entry: (name, value, is_default).
    pub fn topic_configs(&self, name: &str) -> Option<Vec<(String, String, bool)>> {
        let t = self.get(name)?;
        let ext = crate::ext::get().map_or(&[][..], |e| e.topic_configs());
        Some(
            TOPIC_CONFIGS
                .iter()
                .chain(ext)
                .map(|(k, default)| match t.configs.get(*k) {
                    Some(v) => (k.to_string(), v.clone(), false),
                    None => (k.to_string(), default.to_string(), true),
                })
                .collect(),
        )
    }

    /// Sets (Some) or resets to default (None) topic config overrides, validated and
    /// persisted atomically with the topic metadata, then applied to its partitions.
    pub fn set_topic_configs(&self, name: &str, changes: &[(String, Option<String>)]) -> anyhow::Result<()> {
        let mut topics = self.topics.write().unwrap();
        let Some(t) = topics.get(name).cloned() else { anyhow::bail!("unknown topic {name}") };
        let configs = merge_configs(&t.configs, changes).map_err(anyhow::Error::msg)?;
        self.write_meta(&t.info, &configs)?;
        let cfg = LogConfig::new(&configs);
        for p in &t.parts {
            let mut log = p.log.lock().unwrap();
            // Into fsync before ack: what was acked before fsync must be durable before the journal
            // (which covers only what comes next) is trusted with the rest.
            if log.cfg.ack_before_fsync()
                && !cfg.ack_before_fsync()
                && p.journal.is_some()
                && let Err(e) = log.active().sync()
            {
                p.io_failed(&mut log, "fsync", &e);
            }
            log.cfg = cfg.clone();
        }
        topics.insert(name.to_string(), Arc::new(Topic { info: t.info.clone(), configs, parts: t.parts.clone() }));
        Ok(())
    }

    /// The topic's overrides with `changes` applied and validated (cluster mode proposes the result).
    pub fn merged_topic_configs(
        &self,
        name: &str,
        changes: &[(String, Option<String>)],
    ) -> Result<BTreeMap<String, String>, String> {
        let t = self.get(name).ok_or_else(|| format!("unknown topic {name}"))?;
        merge_configs(&t.configs, changes)
    }

    /// The topic's explicit config overrides.
    pub fn topic_overrides(&self, name: &str) -> Option<BTreeMap<String, String>> {
        self.get(name).map(|t| t.configs.clone())
    }

    /// Validates `changes` against the topic's current overrides, each and together, without
    /// applying them (IncrementalAlterConfigs validate_only). `Err` is the INVALID_CONFIG reason.
    pub fn check_topic_configs(&self, name: &str, changes: &[(String, Option<String>)]) -> Result<(), String> {
        let t = self.get(name).ok_or_else(|| format!("unknown topic {name}"))?;
        merge_configs(&t.configs, changes).map(drop)
    }

    /// Cluster mode: every partition starts Offline (see `cluster_node`), and producer ids are
    /// `node << 40 | n`, so brokers never hand out the same one.
    /// Only this node's own `producer_id` file counts (replicated logs hold other nodes' ids).
    pub fn enter_cluster_mode(&self, node: i32) -> anyhow::Result<()> {
        *self.cluster_node.lock().unwrap() = Some(node);
        for t in self.topics.read().unwrap().values() {
            for p in &t.parts {
                p.log.lock().unwrap().repl = Some(Repl::offline(node));
            }
        }
        let base = (node as i64) << 40;
        let stored: i64 = match fs::read_to_string(self.dir.join("producer_id")) {
            Ok(s) => s.trim().parse()?,
            Err(e) if e.kind() == io::ErrorKind::NotFound => 0,
            Err(e) => return Err(e.into()),
        };
        *self.next_pid.lock().unwrap() = (if stored >> 40 == node as i64 { stored } else { base }, 0);
        Ok(())
    }

    /// Hands out ids from blocks of 1000 reserved on disk first (Kafka's ProducerIdManager), so
    /// only one InitProducerId in 1000 waits for the file's fsyncs. A restart skips the rest of
    /// the block. The file still holds the next unused id, as before.
    pub fn alloc_producer_id(&self) -> io::Result<i64> {
        let mut g = self.next_pid.lock().unwrap();
        let (id, reserved) = *g;
        if id >= reserved {
            write_atomic(&self.dir, "producer_id", (id + PID_BLOCK).to_string().as_bytes())?;
            g.1 = id + PID_BLOCK;
        }
        g.0 = id + 1;
        Ok(id)
    }
}

const PID_BLOCK: i64 = 1000;

fn journal_ref(journal: &Option<Arc<Journal>>, topic: Uuid, index: i32) -> Option<JournalRef> {
    journal.as_ref().map(|j| JournalRef { journal: j.clone(), topic, index })
}

/// Background task: retention and recovery-point checkpoints, until the store is dropped. With
/// the journal, a pass without errors also deletes the journal files closed before it started:
/// their batches were in the segments by then, and the pass fsynced every segment.
async fn maintenance(topics: std::sync::Weak<Topics>, journal: Option<Arc<Journal>>) {
    let mut tick = tokio::time::interval(MAINTENANCE_EVERY);
    tick.tick().await; // the first tick is immediate
    loop {
        tick.tick().await;
        // Before the partitions are listed: every batch in these files is in one of them.
        let closed = journal.as_ref().map(|j| j.closed()).unwrap_or_default();
        let Some(topics) = topics.upgrade() else { return };
        let parts: Vec<_> = topics
            .read()
            .unwrap()
            .values()
            .flat_map(|t| {
                let keep_latest = t.info.name == crate::schedule::STATE_TOPIC;
                t.parts.iter().map(move |p| (p.clone(), keep_latest))
            })
            .collect();
        drop(topics);
        let _ = tokio::task::spawn_blocking(move || maintain(parts, &closed)).await;
    }
}

/// One maintenance pass over `parts` (partition, keep the latest committed segment). Deletes the
/// journal files in `closed` if every checkpoint succeeded.
fn maintain(parts: Vec<(Arc<Partition>, bool)>, closed: &[PathBuf]) {
    let mut synced = true;
    for (p, keep_latest) in parts {
        if p.log_dir.failed() || p.log.lock().unwrap().missing {
            // Its segments may lack what only the journal holds: keep the journal until restart.
            synced = false;
            continue;
        }
        if let Err(e) = p.retain(now_ms(), keep_latest) {
            tracing::error!("{}: retention: {e}", p.dir.display());
        }
        if let Err(e) = p.checkpoint() {
            tracing::error!("{}: checkpoint: {e}", p.dir.display());
            synced = false;
        }
    }
    for f in closed.iter().filter(|_| synced) {
        if let Err(e) = fs::remove_file(f) {
            tracing::error!("{}: {e}", f.display());
        }
    }
}

/// Background task: forget idle producers every producer.id.expiration.check.interval.ms
/// (UnifiedLog's PeriodicProducerExpirationCheck), until the store is dropped.
async fn expire_producers(topics: std::sync::Weak<Topics>) {
    use std::sync::atomic::Ordering::Relaxed;
    loop {
        let every = PRODUCER_ID_EXPIRATION_CHECK_MS.load(Relaxed).max(1) as u64;
        tokio::time::sleep(Duration::from_millis(every)).await;
        let Some(topics) = topics.upgrade() else { return };
        let parts: Vec<_> = topics.read().unwrap().values().flat_map(|t| t.parts.clone()).collect();
        drop(topics);
        let now = now_ms();
        for p in parts {
            let mut log = p.log.lock().unwrap();
            let ms = log.cfg.producer_expiration_ms;
            let n = log.remove_expired(now, ms);
            drop(log);
            if n > 0 {
                tracing::debug!("{}: expired {n} idle producer ids", p.dir.display());
            }
        }
    }
}

fn now_ms() -> i64 {
    SystemTime::now().duration_since(UNIX_EPOCH).map_or(0, |d| d.as_millis() as i64)
}

/// Write via temp file + rename + fsync of file and directory.
fn write_atomic(dir: &Path, name: &str, data: &[u8]) -> io::Result<()> {
    // "<name>.tmp" would pass the 255-byte file name limit for a 249-char topic's "<name>.topic".
    let tmp = dir.join(if name.len() > 240 {
        let mut h = std::hash::DefaultHasher::new();
        std::hash::Hash::hash(name, &mut h);
        format!("{}.{:016x}.tmp", &name[..200], std::hash::Hasher::finish(&h))
    } else {
        format!("{name}.tmp")
    });
    let mut f = File::create(&tmp)?;
    f.write_all(data)?;
    f.sync_all()?;
    fs::rename(&tmp, dir.join(name))?;
    File::open(dir)?.sync_all()
}

// ---------------------------------------------------------------------------
// APIs

/// A lease covers only leaderships in the applied metadata. A resumed broker can
/// have applied its fence and renewed already while reconcile still has the old log.
/// Check the topic incarnation too, in case its name was reused. Replica fetches use
/// Store::serve_replica_fetch and never pass through this client check.
fn client_partition(b: &Broker, name: &str, index: i32) -> Result<Arc<Partition>, i16> {
    let topic = b.store.get(name).ok_or(UNKNOWN_TOPIC_OR_PARTITION)?;
    let part = topic.parts.get(index as usize).ok_or(UNKNOWN_TOPIC_OR_PARTITION)?.clone();
    if let Some(c) = &b.cluster {
        let generation = c.lease_generation();
        let epoch = part.log.lock().unwrap().leader_check(false)?.ok_or(NOT_LEADER_OR_FOLLOWER)?;
        let leader = c.partition_leader(name, index);
        if !c.valid_lease(generation) {
            c.refused(name, index, epoch);
            return Err(NOT_LEADER_OR_FOLLOWER);
        }
        if leader != Some((topic.info.id, b.node_id, epoch)) {
            return Err(NOT_LEADER_OR_FOLLOWER);
        }
    }
    Ok(part)
}

/// Appends synchronously (so pipelined requests keep their order), then returns a
/// future that resolves once everything appended is fsynced.
pub fn produce(
    b: &Arc<Broker>,
    req: ProduceRequest,
    version: i16,
) -> impl Future<Output = ProduceResponse> + Send + 'static {
    produce_txn(b, req, version, None)
}

/// `produce`; `txn`: for a transactional produce, the outcome of verifying each partition with
/// the transaction coordinator (`crate::txn::verify_produce`).
pub fn produce_txn(
    b: &Arc<Broker>,
    req: ProduceRequest,
    version: i16,
    txn: Option<TxnChecks>,
) -> impl Future<Output = ProduceResponse> + Send + 'static {
    // What each appended partition waits for, in one future per request: no task per partition.
    // The fsync is queued as the batch is appended (`make_durable`), so if the client goes away
    // and the reply is dropped it still runs and advances the high watermark (Kafka's append
    // doesn't depend on the connection either).
    let mut pending = vec![];
    let mut s3_pending = vec![];
    let mut responses = vec![];
    let acks_all = req.acks == -1;
    let deadline = tokio::time::Instant::now() + Duration::from_millis(req.timeout_ms.max(0) as u64);
    let hold = b.store.journal_hold();
    for t in req.topic_data {
        let mut parts = vec![];
        for p in t.partition_data {
            let r = PartitionProduceResponse::default().with_index(p.index);
            let guard = match txn.as_ref().and_then(|c| c.get(&(t.name.to_string(), p.index))) {
                Some(Err(code)) => Err(*code),
                Some(Ok(g)) => Ok(*g),
                None => Ok(None),
            };
            let result = if !matches!(req.acks, -1..=1) {
                Err(INVALID_REQUIRED_ACKS)
            } else if let Err(code) = guard {
                Err(code)
            } else {
                match client_partition(b, &t.name, p.index) {
                    // S3 topics have no leader: any broker takes their produce.
                    Err(code) => match s3_partition(b, &t.name, p.index) {
                        Some((s3, id, part)) => {
                            let records = p.records.as_deref().unwrap_or_default();
                            produce_s3(&s3, (id, p.index), &part, records, version).map(|rx| {
                                s3_pending.push((responses.len(), parts.len(), rx));
                                (-1, -1)
                            })
                        }
                        None => Err(code),
                    },
                    // Retriable: the client backs off until space frees.
                    Ok(part) if part.log_dir.full() => Err(KAFKA_STORAGE_ERROR),
                    Ok(part) => {
                        let records = p.records.as_deref().unwrap_or_default();
                        validate::request(version, records)
                            .and_then(|_| part.append_as_leader(records, acks_all, guard.ok().flatten()))
                            .map(|(base, target, epoch)| {
                                part.readable.notify_waiters(); // followers fetch what is not durable yet
                                let start = part.log_start();
                                // One validated batch: its record count is at offset 57 (an idempotent retry counts again).
                                let n = i32_at(records, 57).max(0) as u64;
                                part.rates.add_in(n, records.len() as u64);
                                crate::metrics::TOTAL.add_in(n, records.len() as u64);
                                let durable = part.clone().make_durable(target);
                                let replicated = epoch.filter(|_| acks_all);
                                pending.push((responses.len(), parts.len(), part, target, replicated, durable));
                                (base, start)
                            })
                    }
                }
            };
            parts.push(match result {
                Ok((base, start)) => r.with_base_offset(base).with_log_start_offset(start),
                Err(code) => r.with_error_code(code).with_base_offset(-1).with_log_start_offset(-1),
            });
        }
        responses.push(TopicProduceResponse::default().with_name(own(&t.name)).with_partition_responses(parts));
    }
    let busy = hold.map(journal::Hold::queued); // every record of this request is queued
    let b = b.clone();
    if !pending.is_empty() {
        b.store.appended.notify_waiters();
    }
    async move {
        let durable = !pending.is_empty();
        // In order: a partition done meanwhile costs no wakeup, and the deadline is shared.
        for (t, p, part, target, replicated, durable) in pending {
            let code = match replicated {
                // The high watermark never passes what is durable here: no wait for the fsync alone.
                Some(e) => part.wait_replicated(target, e, deadline).await,
                None if durable.await => 0,
                None => KAFKA_STORAGE_ERROR,
            };
            if code != 0 {
                let r: &mut PartitionProduceResponse = &mut responses[t].partition_responses[p];
                (r.error_code, r.base_offset, r.log_start_offset) = (code, -1, -1);
            }
        }
        if durable {
            b.store.appended.notify_waiters();
        }
        // S3 topics: answered once the object is uploaded and its commit applied (s3.rs).
        for (t, p, rx) in s3_pending {
            let r: &mut PartitionProduceResponse = &mut responses[t].partition_responses[p];
            match rx.await {
                Ok(Ok((base, start))) => (r.base_offset, r.log_start_offset) = (base, start),
                Ok(Err(code)) => r.error_code = code,
                Err(_) => r.error_code = KAFKA_STORAGE_ERROR,
            }
        }
        drop(busy);
        ProduceResponse::default().with_responses(responses)
    }
}

/// The S3 writer, topic id and local stand-in partition for a partition of an S3 topic.
fn s3_partition(b: &Broker, name: &str, index: i32) -> Option<(Arc<s3::S3>, Uuid, Arc<Partition>)> {
    let t = b.store.get(name).filter(|t| s3_topic(&t.configs))?;
    let part = t.parts.get(usize::try_from(index).ok()?)?.clone();
    Some((b.store.s3.get()?.clone(), t.info.id, part))
}

/// The S3 topic partition's index as this node has applied it.
fn s3_log(b: &Broker, id: Uuid, index: i32) -> Result<Arc<s3::S3Log>, i16> {
    let c = b.cluster.as_ref().ok_or(UNKNOWN_TOPIC_OR_PARTITION)?;
    c.with_meta(|m| m.s3.log(id, index)).ok_or(UNKNOWN_TOPIC_OR_PARTITION)
}

/// Validates a produce batch for an S3 topic as the log would (`partition::prepare`) and queues
/// it for the next object. Transactions are refused: S3 topics don't support them yet.
fn produce_s3(
    s3: &s3::S3,
    (id, index): (Uuid, i32),
    part: &Partition,
    records: &[u8],
    version: i16,
) -> Result<s3::Pending, i16> {
    let b = validate::request(version, records)?;
    let cfg = part.log.lock().unwrap().cfg.clone();
    let buf = partition::prepare(b, &cfg)?;
    if i16_at(&buf, 21) & TRANSACTIONAL != 0 {
        return Err(INVALID_RECORD);
    }
    let n = i32_at(&buf, 57).max(0) as u64;
    part.rates.add_in(n, buf.len() as u64);
    crate::metrics::TOTAL.add_in(n, buf.len() as u64);
    s3.submit(id, index, buf)
}

/// A copy of a request's topic name: the request's own shares the request's bytes, which a
/// reply waiting on fsync or replication would otherwise keep (and its connection muted).
pub(crate) fn own(name: &TopicName) -> TopicName {
    TopicName(kafka_protocol::protocol::StrBytes::from_string(name.to_string()))
}

/// Fetch: whole batches from each partition up to the high watermark; long-polls up to
/// max_wait_ms until min_bytes are there (Kafka's DelayedFetch).
pub async fn fetch(b: &Broker, req: FetchRequest, _version: i16) -> FetchResponse {
    fetch_with(b, req, false).await.0
}

/// Batches a response sends straight from a segment file with sendfile (Kafka's FileRecords),
/// instead of copying them into the response.
#[derive(Clone)]
pub struct FileRange {
    pub(crate) file: Arc<File>,
    pub(crate) pos: u64,
    pub(crate) len: usize,
    /// Records in the batches (for the traffic counters).
    pub(crate) records: u64,
}

impl FileRange {
    /// The bytes, copied: for a connection that cannot use sendfile.
    pub(crate) fn read(&self) -> io::Result<Vec<u8>> {
        let mut buf = vec![0u8; self.len];
        self.file.read_exact_at(&mut buf, self.pos)?;
        Ok(buf)
    }
}

/// Stand-in record bytes for file ranges: range i of a response is `ZERO_COPY[i..i + len]`, so
/// the encoder can tell it from real records by address and write the range there instead
/// (server.rs). Never read or written, so its pages are never touched (a zero static would sit in
/// the binary's read-only data instead).
static ZERO_COPY: std::sync::LazyLock<&[u8]> = std::sync::LazyLock::new(|| vec![0; 64 << 20].leak());

/// The file range a records field stands for, by its index in the response's ranges.
pub fn zero_copy_slot(records: &[u8]) -> Option<usize> {
    let at = (records.as_ptr() as usize).wrapping_sub(ZERO_COPY.as_ptr() as usize);
    (!records.is_empty() && at < ZERO_COPY.len()).then_some(at)
}

/// `fetch`; with `zero_copy`, records are stand-ins for file ranges (`ZERO_COPY`), returned
/// alongside, that the connection sends with sendfile.
pub async fn fetch_with(b: &Broker, req: FetchRequest, zero_copy: bool) -> (FetchResponse, Vec<FileRange>) {
    let deadline = tokio::time::Instant::now() + Duration::from_millis(req.max_wait_ms.max(0) as u64);
    loop {
        // Wait only on the partitions read here. Register before reading so an append in between
        // isn't missed.
        let parts: Vec<_> = req
            .topics
            .iter()
            .flat_map(|t| t.partitions.iter().filter_map(|p| b.store.partition(&t.topic, p.partition)))
            .collect();
        let mut woken: Vec<_> = parts.iter().map(|p| Box::pin(p.readable.notified())).collect();
        for n in &mut woken {
            n.as_mut().enable();
        }
        let (resp, ranges, bytes, error) = fetch_once(b, &req, zero_copy).await;
        if error || bytes >= req.min_bytes.max(0) as usize || tokio::time::Instant::now() >= deadline {
            return (resp, ranges);
        }
        let any = std::future::poll_fn(|cx| match woken.iter_mut().any(|n| n.as_mut().poll(cx).is_ready()) {
            true => std::task::Poll::Ready(()),
            false => std::task::Poll::Pending,
        });
        let _ = tokio::time::timeout_at(deadline, any).await;
    }
}

/// `--replica-selector rack-aware` (Kafka's replica.selector.class RackAwareReplicaSelector):
/// consumers that name a rack (client.rack) read from a replica in it (KIP-392).
static FOLLOWER_FETCHING: std::sync::atomic::AtomicBool = std::sync::atomic::AtomicBool::new(false);

pub fn set_follower_fetching(on: bool) {
    FOLLOWER_FETCHING.store(on, std::sync::atomic::Ordering::Relaxed);
}

/// A partition this node follows, for a consumer that may read from followers (KIP-392).
fn follower_partition(b: &Broker, name: &str, index: i32) -> Result<Arc<Partition>, i16> {
    let topic = b.store.get(name).ok_or(UNKNOWN_TOPIC_OR_PARTITION)?;
    topic.parts.get(index as usize).cloned().ok_or(UNKNOWN_TOPIC_OR_PARTITION)
}

/// One partition's records for a fetch: from the remote segment holding `offset` when it is below
/// the local log (tiered storage), else with `zero_copy` a stand-in for a file range (pushed to
/// `ranges`), else the bytes.
#[allow(clippy::type_complexity, clippy::too_many_arguments)]
async fn fetch_part(
    b: &Broker,
    (topic, index): (&str, i32),
    part: &Partition,
    offset: i64,
    (limit, at_least_one, committed): (usize, bool, bool),
    zero_copy: bool,
    ranges: &mut Vec<FileRange>,
) -> Result<(i64, i64, Bytes, Vec<(i64, i64)>), i16> {
    if offset < part.local_start()
        && let Some(dir) = b.store.remote_dir(topic, index)
        && let Some(r) =
            part.fetch_remote(b.store.remote.as_deref(), &dir, offset, (limit, at_least_one, committed)).await
    {
        return r;
    }
    if !zero_copy {
        return part.fetch(offset, limit, at_least_one, committed);
    }
    let (hw, lso, range, aborted) = match part.fetch_range(offset, limit, at_least_one, committed) {
        Err(partition::SEALED_RANGE) => return part.fetch(offset, limit, at_least_one, committed),
        r => r?,
    };
    let Some(range) = range else { return Ok((hw, lso, Bytes::new(), aborted)) };
    let slot = ranges.len();
    let records = match ZERO_COPY.get(slot..slot + range.len) {
        Some(stand_in) => {
            ranges.push(range);
            Bytes::from_static(stand_in)
        }
        // Too large (or too many) for a stand-in: copy.
        None => Bytes::from(range.read().map_err(|e| {
            tracing::error!("read failed: {e}");
            KAFKA_STORAGE_ERROR
        })?),
    };
    Ok((hw, lso, records, aborted))
}

/// For an S3 topic's partition: a broker in the consumer's rack when this one is not in it (KIP-392).
fn s3_preferred(b: &Broker, (topic, p): (&str, i32), rack: &str) -> Option<i32> {
    let c = b.cluster.as_ref().filter(|_| !rack.is_empty())?;
    c.with_meta(|m| {
        let pick = m.s3_broker(topic, p, Some(rack));
        (m.rack(b.node_id) != Some(rack) && m.rack(pick) == Some(rack)).then_some(pick)
    })
}

async fn fetch_once(b: &Broker, req: &FetchRequest, zero_copy: bool) -> (FetchResponse, Vec<FileRange>, usize, bool) {
    let mut ranges = vec![];
    let mut total = 0usize;
    // An error or a redirect to another replica: answer at once, don't long-poll.
    let mut error = false;
    let mut responses = vec![];
    let rack = req.rack_id.as_str();
    let racks = match FOLLOWER_FETCHING.load(std::sync::atomic::Ordering::Relaxed) && !rack.is_empty() {
        true => b.racks(),
        false => HashMap::new(),
    };
    let in_rack = |id: i32| racks.get(&id).is_some_and(|r| r == rack);
    for t in &req.topics {
        let mut parts = vec![];
        for p in &t.partitions {
            let r = PartitionData::default().with_partition_index(p.partition);
            let remaining = (req.max_bytes.max(0) as usize).saturating_sub(total);
            let limit = remaining.min(p.partition_max_bytes.max(0) as usize);
            let committed = req.isolation_level == 1;
            let mut preferred = None;
            let topic: &str = &t.topic;
            let at = (topic, p.partition);
            let result = match client_partition(b, &t.topic, p.partition) {
                // S3 topics: any broker serves them; one in the consumer's rack if there is one.
                Err(_) if let Some((s3, id, _)) = s3_partition(b, &t.topic, p.partition) => {
                    preferred = s3_preferred(b, at, rack);
                    let how = if preferred.is_some() { (0, false) } else { (limit, total == 0) };
                    match s3_log(b, id, p.partition) {
                        Ok(log) => s3.fetch(&log, p.fetch_offset, how).await.map(|r| (r, log.start)),
                        Err(code) => Err(code),
                    }
                }
                Err(NOT_LEADER_OR_FOLLOWER) if !racks.is_empty() => {
                    match follower_partition(b, &t.topic, p.partition)
                        .and_then(|part| part.check_follower(p.current_leader_epoch).map(|_| part))
                    {
                        Ok(part) => {
                            let how = (limit, total == 0, committed);
                            let read = fetch_part(b, at, &part, p.fetch_offset, how, zero_copy, &mut ranges).await;
                            read.map(|r| (r, part.log_start()))
                        }
                        Err(code) => Err(code),
                    }
                }
                Err(code) => Err(code),
                Ok(part) => match part.check_leader(p.current_leader_epoch) {
                    Ok(()) => {
                        // A replica in the consumer's rack: send it there, with no records.
                        preferred =
                            (!racks.is_empty()).then(|| part.preferred_replica(p.fetch_offset, in_rack)).flatten();
                        let limit = if preferred.is_some() { 0 } else { limit };
                        let how = (limit, total == 0 && preferred.is_none(), committed);
                        let read = fetch_part(b, at, &part, p.fetch_offset, how, zero_copy, &mut ranges).await;
                        read.map(|r| (r, part.log_start()))
                    }
                    Err(code) => Err(code),
                },
            };
            if preferred.is_some() {
                error = true;
            }
            parts.push(match result {
                Ok(((hw, lso, records, aborted), start)) => {
                    total += records.len();
                    // read_committed gets a list (maybe empty), read_uncommitted none (KafkaApis).
                    let aborted = committed.then(|| {
                        aborted
                            .into_iter()
                            .map(|(pid, first)| {
                                AbortedTransaction::default().with_producer_id(pid.into()).with_first_offset(first)
                            })
                            .collect()
                    });
                    r.with_high_watermark(hw)
                        .with_last_stable_offset(lso)
                        .with_log_start_offset(start)
                        .with_aborted_transactions(aborted)
                        .with_records(Some(records))
                        .with_preferred_read_replica(preferred.map_or(BrokerId(-1), BrokerId))
                }
                Err(code) => {
                    error = true;
                    r.with_error_code(code).with_high_watermark(-1)
                }
            });
        }
        responses.push(FetchableTopicResponse::default().with_topic(t.topic.clone()).with_partitions(parts));
    }
    (FetchResponse::default().with_responses(responses), ranges, total, error)
}

/// ListOffsets: by timestamp, or the special values -1 latest, -2 earliest, -3 max timestamp,
/// -4 earliest local, -5 latest tiered, -6 earliest pending upload. Timestamps below the local
/// log are looked up in remote storage first (UnifiedLog.fetchOffsetByTimestamp).
pub async fn list_offsets(b: &Broker, req: ListOffsetsRequest, version: i16) -> ListOffsetsResponse {
    let committed = req.isolation_level == 1;
    let mut topics = vec![];
    for t in req.topics {
        let mut parts = vec![];
        for p in &t.partitions {
            let r = ListOffsetsPartitionResponse::default().with_partition_index(p.partition_index);
            let fail =
                |r: ListOffsetsPartitionResponse, code| r.with_error_code(code).with_timestamp(-1).with_offset(-1);
            let part = match client_partition(b, &t.name, p.partition_index) {
                Ok(part) => part,
                Err(_) if let Some((s3, id, _)) = s3_partition(b, &t.name, p.partition_index) => {
                    let found = match s3_log(b, id, p.partition_index) {
                        Ok(log) => s3.list_offset(&log, p.timestamp).await,
                        Err(code) => Err(code),
                    };
                    parts.push(match found {
                        Ok((ts, off)) => r.with_timestamp(ts).with_offset(off),
                        Err(code) => fail(r, code),
                    });
                    continue;
                }
                Err(code) => {
                    parts.push(fail(r, code));
                    continue;
                }
            };
            let mut remote = None;
            if p.timestamp >= 0
                && part.log.lock().unwrap().cfg.remote
                && let Some(dir) = b.store.remote_dir(&t.name, p.partition_index)
            {
                match part.remote_offset_for_time(b.store.remote.as_deref(), &dir, p.timestamp).await {
                    Ok(found) => remote = found,
                    Err(code) => {
                        parts.push(fail(r, code));
                        continue;
                    }
                }
            }
            // Take one snapshot: HW can catch up between choosing the bound and checking it.
            let log = part.log.lock().unwrap();
            if let Err(code) = log.check_leader(p.current_leader_epoch) {
                parts.push(fail(r, code));
                continue;
            }
            let bound = if committed { log.lso() } else { log.hw };
            let (ts, off) = match remote.filter(|f| f.1 < bound) {
                Some(found) => found,
                None => log.offset_for_isolation(p.timestamp, committed),
            };
            let past_bound = p.timestamp == -1 || ((p.timestamp >= 0 || p.timestamp == -3) && off < 0);
            parts.push(if past_bound && log.hw_behind_epoch_start() {
                // ReplicaManager: only ListOffsets v5 and newer know OFFSET_NOT_AVAILABLE.
                fail(r, if version >= 5 { OFFSET_NOT_AVAILABLE } else { LEADER_NOT_AVAILABLE })
            } else {
                r.with_timestamp(ts).with_offset(off)
            });
        }
        topics.push(ListOffsetsTopicResponse::default().with_name(t.name).with_partitions(parts));
    }
    ListOffsetsResponse::default().with_topics(topics)
}

/// InitProducerId for idempotent producers: a fresh, durably allocated producer id, epoch 0.
/// Transactional producers go to the transaction coordinator (`crate::txn`).
pub async fn init_producer_id(b: &Broker, _req: InitProducerIdRequest, _version: i16) -> InitProducerIdResponse {
    let resp = InitProducerIdResponse::default().with_producer_id((-1).into()).with_producer_epoch(-1);
    // Idempotent-only producers get a fresh id even when re-initializing with an old one, as in Kafka.
    match b.store.alloc_producer_id() {
        Ok(id) => resp.with_producer_id(id.into()).with_producer_epoch(0),
        Err(e) => {
            tracing::error!("persist producer id: {e}");
            resp.with_error_code(KAFKA_STORAGE_ERROR)
        }
    }
}

/// DescribeProducers: the active producers of each partition this node leads.
pub async fn describe_producers(b: &Broker, req: DescribeProducersRequest, _version: i16) -> DescribeProducersResponse {
    let topics = req
        .topics
        .into_iter()
        .map(|t| {
            let parts = t
                .partition_indexes
                .iter()
                .map(|&i| {
                    let r = PartitionResponse::default().with_partition_index(i);
                    match b.store.active_producers(&t.name, i) {
                        Ok(ps) => r.with_active_producers(ps),
                        Err(code) => r.with_error_code(code),
                    }
                })
                .collect();
            TopicResponse::default().with_name(t.name).with_partitions(parts)
        })
        .collect();
    DescribeProducersResponse::default().with_topics(topics)
}

impl Store {
    /// Leader, before a transactional append: `Ok(None)` when the producer's transaction is
    /// already open here (nothing to verify), else the guard to append with once the
    /// coordinator confirmed the partition is in the transaction.
    pub fn start_verification(&self, topic: &str, p: i32, pid: i64, epoch: i16) -> Result<Option<u64>, i16> {
        let part = self.partition(topic, p).ok_or(UNKNOWN_TOPIC_OR_PARTITION)?;
        let mut log = part.log.lock().unwrap();
        log.leader_check(false)?;
        log.start_verification(pid, epoch, now_ms())
    }

    /// Leader: writes a transaction marker and waits until it is durable and, when replicated,
    /// on the ISR (Kafka's WriteTxnMarkers append with acks=all). Returns the error code.
    #[allow(clippy::too_many_arguments)]
    pub async fn write_marker(
        &self,
        topic: &str,
        p: i32,
        pid: i64,
        epoch: i16,
        coord_epoch: i32,
        commit: bool,
        tv2: bool,
        timeout: Duration,
    ) -> i16 {
        let Some(part) = self.partition(topic, p) else { return UNKNOWN_TOPIC_OR_PARTITION };
        let (target, leader_epoch) = match part.append_marker(pid, epoch, coord_epoch, commit, tv2) {
            Ok(r) => r,
            Err(code) => return code,
        };
        self.wake(&part);
        if !part.clone().make_durable(target).await {
            return KAFKA_STORAGE_ERROR;
        }
        let code = match leader_epoch {
            Some(e) => part.wait_replicated(target, e, tokio::time::Instant::now() + timeout).await,
            None => 0,
        };
        self.wake(&part); // the last stable offset may have moved
        code
    }

    /// DescribeProducers for one partition (Partition.activeProducerState).
    pub fn active_producers(&self, topic: &str, p: i32) -> Result<Vec<ProducerState>, i16> {
        let part = self.partition(topic, p).ok_or(UNKNOWN_TOPIC_OR_PARTITION)?;
        let log = part.log.lock().unwrap();
        log.leader_check(false)?;
        let mut out: Vec<ProducerState> = log
            .producers
            .iter()
            .map(|(pid, pr)| {
                ProducerState::default()
                    .with_producer_id((*pid).into())
                    .with_producer_epoch(pr.epoch as i32)
                    .with_last_sequence(pr.recent.back().map_or(-1, |r| r.1))
                    .with_last_timestamp(pr.last_ts)
                    .with_coordinator_epoch(pr.coordinator_epoch)
                    .with_current_txn_start_offset(pr.txn_first.unwrap_or(-1))
            })
            .collect();
        out.sort_by_key(|p| p.producer_id.0);
        Ok(out)
    }
}

/// Per-partition view for the console: offsets, log size and traffic counters.
pub struct PartStats {
    pub start: i64,
    pub end: i64,
    pub bytes: u64,
    pub offline: bool,
    /// [in msgs, in bytes, out msgs, out bytes] since start.
    pub rates: [u64; 4],
}

impl Store {
    /// Offsets, size and traffic per partition of `topic` (console).
    pub fn partition_stats(&self, topic: &str) -> Option<Vec<PartStats>> {
        self.topic_stats(topic).map(|(_, stats)| stats)
    }

    /// Identity and counters from the same topic, even if deleted and recreated mid-scrape.
    pub fn topic_stats(&self, topic: &str) -> Option<(TopicInfo, Vec<PartStats>)> {
        let t = self.get(topic)?;
        Some((
            t.info.clone(),
            t.parts
                .iter()
                .map(|p| {
                    let log = p.log.lock().unwrap();
                    let bytes = log.segs.iter().map(|s| s.size).sum();
                    PartStats {
                        start: log.log_start(),
                        end: log.hw,
                        bytes,
                        offline: log.offline || log.deleted,
                        rates: p.rates.get(),
                    }
                })
                .collect(),
        ))
    }

    /// The consumer-visible end offset used by ListOffsets (latest, READ_UNCOMMITTED).
    /// In a cluster, a stale leader or a partition recreated with a new ID must not answer.
    pub fn lag_end(&self, topic: &str, partition: i32, id: Uuid, expected: Option<i32>) -> Option<i64> {
        let t = self.get(topic)?;
        let log = t.parts.get(usize::try_from(partition).ok()?)?.log.lock().unwrap();
        let epoch = log.leader_check(false).ok()?;
        (id == t.info.id && expected == epoch && !log.hw_behind_epoch_start()).then_some(log.hw)
    }

    /// Traffic counters of every topic (atomics only, no log locks), summed over partitions.
    pub fn traffic(&self) -> Vec<(String, [u64; 4])> {
        let topics: Vec<_> = self.topics.read().unwrap().values().cloned().collect();
        let sum =
            |t: &Topic| t.parts.iter().map(|p| p.rates.get()).fold([0; 4], |a, r| std::array::from_fn(|i| a[i] + r[i]));
        topics.iter().map(|t| (t.info.name.clone(), sum(t))).collect()
    }

    /// Counts a fetch response sent to a client (called by server.rs, so the scheduler's and
    /// console's own reads don't show up as consumer traffic).
    // Limit: counts whole batches, including records before the fetch offset in the first one
    pub fn count_fetch(&self, resp: &FetchResponse, ranges: &[FileRange]) {
        for t in &resp.responses {
            for p in &t.partitions {
                let Some(r) = p.records.as_deref().filter(|r| !r.is_empty()) else { continue };
                let (mut at, mut n) = (0, 0u64);
                if let Some(slot) = zero_copy_slot(r) {
                    n = ranges[slot].records;
                    at = r.len();
                }
                while at + HEADER <= r.len() {
                    n += i32_at(r, at + 57).max(0) as u64;
                    at += 12 + i32_at(r, at + 8).max(0) as usize;
                }
                crate::metrics::TOTAL.add_out(n, r.len() as u64);
                if let Some(part) = self.partition(&t.topic, p.partition_index) {
                    part.rates.add_out(n, r.len() as u64);
                }
            }
        }
    }

    /// The first data directory (the one holding the metadata).
    pub fn dir(&self) -> &Path {
        &self.dir
    }

    /// Every data directory, the first included.
    pub fn dirs(&self) -> Vec<Arc<LogDir>> {
        self.dirs.clone()
    }

    /// Deletes whole segments that end at or below `offset` (and the high watermark), never the
    /// active one: Kafka's log-start-offset breach deletion (UnifiedLog.deleteLogStartOffsetBreachedSegments)
    /// at segment granularity. The scheduler calls it with its lowest undelivered offset.
    pub fn delete_before(&self, topic: &str, p: i32, offset: i64) -> io::Result<usize> {
        let Some(part) = self.partition(topic, p) else { return Ok(0) };
        let doomed: Vec<Segment> = {
            let mut log = part.log.lock().unwrap();
            if log.deleted {
                return Ok(0);
            }
            let limit = offset.min(log.hw);
            let n = (1..log.segs.len()).take_while(|&i| log.segs[i].base <= limit).count();
            let doomed = log.segs.drain(..n).collect();
            log.start = log.start.max(log.segs[0].base);
            doomed
        };
        for s in &doomed {
            remove_segment(&part.dir, s.base)?;
        }
        Ok(doomed.len())
    }
}

#[cfg(test)]
mod tests;

/// Checks for the scheduler (schedule.rs), which appends to topics on behalf of clients.
impl Store {
    /// The error a produce of `batch` to `topic` gets from record validation (Kafka's
    /// LogValidator, under the topic's current config); Ok if the topic is not here.
    pub fn check_append(&self, topic: &str, batch: &[u8]) -> Result<(), i16> {
        let Some(p) = self.partition(topic, 0) else { return Ok(()) };
        let cfg = p.log.lock().unwrap().cfg.clone();
        validate::batch(batch, &cfg, now_ms()).map(|_| ())
    }

    /// The topic's max.message.bytes, if it is here.
    pub fn max_message_bytes(&self, topic: &str) -> Option<u64> {
        Some(self.partition(topic, 0)?.log.lock().unwrap().cfg.max_message_bytes)
    }
}

/// Reads for share groups (share.rs), which acquire records on the partition leader.
impl Store {
    /// This node's leader epoch for the partition (0 on a single node), or the error a client gets.
    pub fn share_leader(&self, topic: &str, p: i32) -> Result<i32, i16> {
        let part = self.partition(topic, p).ok_or(UNKNOWN_TOPIC_OR_PARTITION)?;
        part.check_leader(-1)?;
        Ok(self.replica_role(topic, p).map_or(0, |(_, e)| e))
    }

    /// Whole batches from `offset`, at least one: up to the high watermark, or with `committed`
    /// (read_committed) up to the last stable offset, with the aborted transactions overlapping
    /// the data as (producer id, first offset), as a consumer fetch gets them.
    pub fn share_read(
        &self,
        topic: &str,
        p: i32,
        offset: i64,
        limit: usize,
        committed: bool,
    ) -> Result<(Bytes, Vec<(i64, i64)>), i16> {
        let part = self.partition(topic, p).ok_or(UNKNOWN_TOPIC_OR_PARTITION)?;
        part.fetch(offset, limit, true, committed).map(|(_, _, b, aborted)| (b, aborted))
    }

    /// Share groups read the local log only (ponytail: not from remote storage).
    pub fn share_log_start(&self, topic: &str, p: i32) -> Option<i64> {
        Some(self.partition(topic, p)?.local_start())
    }

    /// ListOffsets' lookup (-1 latest, -2 earliest, else a timestamp); None if nothing is that late.
    pub fn share_offset_for(&self, topic: &str, p: i32, ts: i64) -> Option<i64> {
        Some(self.partition(topic, p)?.log.lock().unwrap().offset_for_isolation(ts, false).1).filter(|o| *o >= 0)
    }

    /// Woken after any append becomes readable.
    pub fn appended(&self) -> &Notify {
        &self.appended
    }
}
