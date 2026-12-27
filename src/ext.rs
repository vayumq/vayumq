// SPDX-License-Identifier: AGPL-3.0-only
// Copyright (c) 2026 Cubiconix Technologies Private Limited

//! Extension points. A build that adds features on top of the broker registers one `Extension`
//! with `register`, then calls `crate::main`. `vayu` registers none, and then nothing here runs:
//! every hook sits behind `get()`, and the ones on the produce and fetch paths also need a topic
//! with an extension config set, which only an extension accepts.
//!
//! Hooks and where they are called:
//! - topic configs: extra names (`topic_configs`, `validate_config`), stored and replicated like
//!   Kafka's; `check_topic_change` where a client creates a topic or changes its configs, never
//!   where a node applies metadata the cluster already decided.
//! - `check_produce`: before a produce request appends (server.rs), for topics with extension
//!   configs. Refused partitions get the code and message back, the others go on.
//! - `seal` / `open`: a batch rewritten before it is written to a segment (leader and follower
//!   appends) and given back on every read (fetch, followers, internal readers, time lookups,
//!   tiered reads). A sealed batch keeps its 61-byte header, with `SEALED` set in its attributes,
//!   its length and CRC fixed up, so recovery, indexes, replication truncation, retention and
//!   tiered upload work on it unchanged. Sealed batches never go out by sendfile.
//! - `leader_order`: the controller's preferred replica order for a partition (its first replica
//!   is the preferred leader, so leader balancing and failover follow it).
//! - `segment_rolled`: a segment was sealed (`SegmentRolled`), for writers that copy data
//!   elsewhere (e.g. table formats).
//! - `started`: once the broker serves, with a `Node` to ask about the cluster.

use std::collections::BTreeMap;
use std::future::Future;
use std::io;
use std::path::{Path, PathBuf};
use std::pin::Pin;
use std::sync::{Arc, OnceLock};

use kafka_protocol::messages::TopicName;
use kafka_protocol::messages::produce_request::ProduceRequest;
use kafka_protocol::messages::produce_response::PartitionProduceResponse;
use kafka_protocol::protocol::StrBytes;

use crate::server::Broker;

/// A topic's extension configs (only the names from `Extension::topic_configs`).
pub type Configs = BTreeMap<String, String>;

/// Batch attribute bit of a sealed batch (Kafka uses bits 0-6).
pub const SEALED: i16 = 0x4000;

/// A file in the first data dir: this data needs an extension (its edition is inside). `vayu`
/// without one refuses to start on it instead of serving sealed batches as records.
pub const NEEDS_EXTENSION: &str = "needs-extension";

pub type BoxFuture<'a, T> = Pin<Box<dyn Future<Output = T> + Send + 'a>>;

/// A segment that will get no more appends. Its offsets `base..end` may still be above the high
/// watermark on the leader; they are committed once the partition's high watermark reaches `end`.
/// Read them with a normal (read_committed) fetch, which also opens sealed batches.
pub struct SegmentRolled<'a> {
    pub topic: &'a str,
    pub partition: i32,
    pub dir: &'a Path,
    pub base: i64,
    pub end: i64,
}

pub trait Extension: Send + Sync + 'static {
    /// For the banner and `version`, e.g. "Enterprise".
    fn edition(&self) -> &'static str;

    /// Extra topic configs: (name, default).
    fn topic_configs(&self) -> &'static [(&'static str, &'static str)] {
        &[]
    }

    /// One value of an extra topic config; `Err` is the INVALID_CONFIG reason.
    fn validate_config(&self, _name: &str, _value: &str) -> Result<(), String> {
        Ok(())
    }

    /// A client creates a topic (`old` None) or changes its configs: all of the topic's overrides
    /// before and after. `Err` is the INVALID_CONFIG reason.
    fn check_topic_change(&self, _topic: &str, _old: Option<&Configs>, _new: &Configs) -> Result<(), String> {
        Ok(())
    }

    /// A produce to a topic with extension configs: `Err` is (Kafka error code, message).
    fn check_produce<'a>(
        &'a self,
        _topic: &'a str,
        _configs: &'a Configs,
        _batch: &'a [u8],
    ) -> BoxFuture<'a, Result<(), (i16, String)>> {
        Box::pin(async { Ok(()) })
    }

    /// The batch to write instead of `batch` (whole, base offset and leader epoch set), or None to
    /// write it as it is. A replacement has `SEALED` set and a valid header. An error refuses
    /// the append (KAFKA_STORAGE_ERROR), so nothing is written that could not be read back.
    fn seal(&self, _configs: Option<&Configs>, _batch: &[u8]) -> io::Result<Option<Vec<u8>>> {
        Ok(None)
    }

    /// The batch `seal` was given, from what it returned.
    fn open(&self, _batch: &[u8]) -> io::Result<Vec<u8>> {
        Err(io::Error::other("this extension does not seal batches"))
    }

    /// The replica order a partition should have (the first one is its preferred leader), or None
    /// to keep `replicas`. `rack` gives a broker's rack.
    fn leader_order(
        &self,
        _configs: &Configs,
        _replicas: &[i32],
        _rack: &dyn Fn(i32) -> Option<String>,
    ) -> Option<Vec<i32>> {
        None
    }

    /// The licence, in one line, for the banner and the admin API (`data_dir`: the first).
    fn licence_summary(&self, _data_dir: &Path) -> Option<String> {
        None
    }

    fn segment_rolled(&self, _event: &SegmentRolled) {}

    fn started(&self, _node: Node) {}
}

static EXT: OnceLock<&'static dyn Extension> = OnceLock::new();

/// Adds the extension (it lives as long as the process: `Box::leak` it); once, before `crate::main`.
pub fn register(e: &'static dyn Extension) -> Result<(), &'static str> {
    EXT.set(e).map_err(|_| "an extension is already registered")
}

pub(crate) fn get() -> Option<&'static dyn Extension> {
    EXT.get().copied()
}

/// "Community", or the extension's edition.
pub fn edition() -> &'static str {
    get().map_or("Community", |e| e.edition())
}

/// `Extension::licence_summary`; None in `vayu`.
pub(crate) fn licence_summary(data_dir: &Path) -> Option<String> {
    get()?.licence_summary(data_dir)
}

/// What an extension may ask about the running broker.
#[derive(Clone)]
pub struct Node(pub(crate) Arc<Broker>);

impl Node {
    pub fn id(&self) -> i32 {
        self.0.node_id
    }

    /// The first data dir (it holds the metadata).
    pub fn data_dir(&self) -> PathBuf {
        self.0.store.dir().to_path_buf()
    }

    /// Brokers in the cluster: the Raft members this node knows (1 on a single node).
    pub fn brokers(&self) -> usize {
        self.0.cluster.as_ref().map_or(1, |c| {
            let (voters, learners) = c.members();
            voters.union(&learners).count()
        })
    }

    /// A topic's id and the partitions this node leads now (all of them on a single node).
    pub fn leading(&self, topic: &str) -> Option<(String, Vec<i32>)> {
        let t = self.0.store.topic(topic)?;
        let parts = match &self.0.cluster {
            None => (0..t.partitions).collect(),
            Some(c) => {
                let m = c.meta();
                let parts = &m.topics.get(topic)?.parts;
                (0..parts.len() as i32).filter(|&i| parts[i as usize].leader == self.0.node_id).collect()
            }
        };
        Some((t.id.to_string(), parts))
    }

    /// A read_committed Fetch of this node's partitions, inside the process: no listener, no
    /// network and so no login (only code in this process can call it). Records come opened, with
    /// aborted transactions dropped, as `vayumq_client::Conn::fetch_committed` gives them; an
    /// error carries its Kafka code (`vayumq_client::error_code`).
    pub async fn fetch_committed(&self, topic: &str, at: &[(i32, i64)]) -> anyhow::Result<Vec<vayumq_client::Fetched>> {
        let resp = crate::data::fetch(&self.0, vayumq_client::fetch_request(topic, at, 0, true), 12).await;
        vayumq_client::fetched(topic, at, true, resp)
    }

    /// ListOffsets inside the process (`ts` -2: earliest, -1: latest), one offset per partition.
    pub async fn list_offsets(&self, topic: &str, parts: &[i32], ts: i64) -> anyhow::Result<Vec<i64>> {
        let resp =
            crate::data::list_offsets(&self.0, vayumq_client::list_offsets_request(topic, parts, ts, false), 7).await;
        vayumq_client::listed_offsets(topic, parts, resp)
    }

    /// Topics whose extension config `name` is set, with its value.
    pub fn topics_with(&self, name: &str) -> Vec<(String, String)> {
        let store = &self.0.store;
        store
            .topics()
            .into_iter()
            .filter_map(|t| Some((t.name.clone(), store.topic_overrides(&t.name)?.get(name)?.clone())))
            .collect()
    }
}

/// Whether schema `id` is in the Schema Registry of this node (`--schema-registry`), catching up
/// with `_schemas` first when it is not known yet. `Err` when the registry is off here.
pub async fn schema_exists(id: i32) -> Result<bool, String> {
    crate::registry::schema_exists(id).await
}

/// `name` is an extension's topic config.
pub(crate) fn is_config(name: &str) -> bool {
    get().is_some_and(|e| e.topic_configs().iter().any(|c| c.0 == name))
}

/// The extension configs among `all`, None when there are none.
pub(crate) fn configs_of(all: &BTreeMap<String, String>) -> Option<Configs> {
    let e = get()?;
    let c: Configs = all
        .iter()
        .filter(|(k, _)| e.topic_configs().iter().any(|c| c.0 == k.as_str()))
        .map(|(k, v)| (k.clone(), v.clone()))
        .collect();
    (!c.is_empty()).then_some(c)
}

/// `check_topic_change` for a request that sets `new` (all of a topic's overrides) over `old`.
pub(crate) fn check_topic_change(
    topic: &str,
    old: Option<&BTreeMap<String, String>>,
    new: &BTreeMap<String, String>,
) -> Result<(), String> {
    get().map_or(Ok(()), |e| e.check_topic_change(topic, old, new))
}

/// `Extension::check_produce` for each partition of `req` whose topic has extension configs:
/// refused partitions leave `req` and come back as responses (as `schedule::reject_invalid`).
pub(crate) async fn check_produce(b: &Broker, req: &mut ProduceRequest) -> Vec<(TopicName, PartitionProduceResponse)> {
    let mut out = vec![];
    let Some(e) = get() else { return out };
    for t in &mut req.topic_data {
        let Some(configs) = b.store.topic_overrides(&t.name).as_ref().and_then(configs_of) else { continue };
        let mut keep = vec![];
        for p in std::mem::take(&mut t.partition_data) {
            match e.check_produce(&t.name, &configs, p.records.as_deref().unwrap_or_default()).await {
                Ok(()) => keep.push(p),
                Err((code, msg)) => out.push((
                    t.name.clone(),
                    PartitionProduceResponse::default()
                        .with_index(p.index)
                        .with_error_code(code)
                        .with_base_offset(-1)
                        .with_log_start_offset(-1)
                        .with_error_message(Some(StrBytes::from_string(msg))),
                )),
            }
        }
        t.partition_data = keep;
    }
    out
}

/// The batch at `at` of `buf` is sealed (its header is there).
fn sealed_at(buf: &[u8], at: usize) -> bool {
    i16::from_be_bytes([buf[at + 21], buf[at + 22]]) & SEALED != 0
}

/// `buf` (whole batches) with every sealed batch opened. Without an extension, `buf` as it is:
/// `vayu` never starts on sealed data (`NEEDS_EXTENSION`).
pub(crate) fn open_all(buf: Vec<u8>) -> io::Result<Vec<u8>> {
    let Some(e) = get() else { return Ok(buf) };
    let mut batches = vec![];
    let mut at = 0;
    while at + 61 <= buf.len() {
        let end = at + 12 + i32::from_be_bytes([buf[at + 8], buf[at + 9], buf[at + 10], buf[at + 11]]).max(49) as usize;
        if end > buf.len() {
            break;
        }
        batches.push((at, end));
        at = end;
    }
    if !batches.iter().any(|&(at, _)| sealed_at(&buf, at)) {
        return Ok(buf);
    }
    let mut out = Vec::with_capacity(buf.len());
    for (at, end) in batches {
        match sealed_at(&buf, at) {
            true => out.extend(e.open(&buf[at..end])?),
            false => out.extend_from_slice(&buf[at..end]),
        }
    }
    Ok(out)
}

/// `Extension::segment_rolled` for the partition in `dir` (named `<topic>-<partition>`).
pub(crate) fn segment_rolled(dir: &Path, base: i64, end: i64) {
    let Some(e) = get() else { return };
    let name = dir.file_name().and_then(|n| n.to_str()).unwrap_or_default();
    if let Some((topic, p)) = name.rsplit_once('-')
        && let Ok(partition) = p.parse()
    {
        e.segment_rolled(&SegmentRolled { topic, partition, dir, base, end });
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn without_an_extension_nothing_changes() {
        assert!(get().is_none());
        let buf = vec![1u8; 100];
        assert_eq!(open_all(buf.clone()).unwrap(), buf);
        assert!(configs_of(&BTreeMap::from([("a".into(), "b".into())])).is_none());
        assert!(check_topic_change("t", None, &BTreeMap::new()).is_ok());
    }
}
