// SPDX-License-Identifier: AGPL-3.0-only
// Copyright (c) 2026 Cubiconix Technologies Private Limited

//! The metadata quorum on openraft (MIT OR Apache-2.0, `openraft` 0.10): the three pieces
//! openraft leaves to the application, kept as small as the examples in its repo
//! (examples/log-mem, examples/sm-mem, examples/network-v2-http):
//! - `LogStore`: the Raft log and vote on disk under `<data-dir>/raft/` (`log`: frames of
//!   `len u32 | crc32c u32 | JSON entry`, fsynced before openraft is told; `vote`, `purged`:
//!   JSON, written atomically). The metadata log is small (topic changes, ISR changes, broker
//!   fencing), so entries are also kept in memory and the file is rewritten on the rare
//!   truncate/purge.
//! - `StateMachine`: applies committed `Cmd`s to the shared `Meta`; snapshots are the JSON of
//!   `Meta`, persisted to `raft/snapshot` so a restart starts from the snapshot.
//! - `Net`: Raft RPCs as JSON over the internal `rpc` connection.
//!
//! Invariant: a vote or log entry is on disk before openraft is told it is. Rolling upgrades: a
//! checksummed log entry or snapshot this binary can't read, or metadata at a level above
//! `meta::LEVEL`, stops the node (Kafka refuses to start below the finalized metadata.version);
//! it is never truncated or half-applied.

use std::collections::BTreeMap;
use std::fmt;
use std::fs::{self, File, OpenOptions};
use std::io::{self, Cursor, Write};
use std::ops::RangeBounds;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use futures_util::{Stream, TryStreamExt};
use openraft::alias::{EntryOf, LogIdOf, SnapshotMetaOf, SnapshotOf, StoredMembershipOf, VoteOf};
use openraft::entry::RaftEntry;
use openraft::errors::{RPCError, RaftError, ReplicationClosed, StreamingError, Unreachable};
use openraft::network::{RPCOption, RaftNetworkFactory};
use openraft::raft::{
    AppendEntriesRequest, AppendError, AppendResult, ConflictHint, SnapshotResponse, TransferLeaderRequest,
    TransferLeaderResponse, VoteRequest, VoteResponse,
};
use openraft::storage::{EntryResponder, IOFlushed, RaftLogStorage, RaftStateMachine};
use openraft::{BasicNode, EntryPayload, LogState, OptionalSend, RaftLogReader, RaftNetworkV2, RaftSnapshotBuilder};
use serde::{Deserialize, Serialize};
use tokio::sync::watch;

use super::meta::{Cmd, LEVEL, Meta, Reply};
use super::rpc;

/// For logs. Security commands show names only: credentials (salted keys) never reach a log.
impl fmt::Display for Cmd {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Cmd::AlterUsers { ops } => {
                let names: Vec<_> =
                    ops.iter().map(|(n, m, c)| (n, m, if c.is_some() { "set" } else { "delete" })).collect();
                write!(f, "AlterUsers {names:?}")
            }
            Cmd::ImportSecurity { node, users, acls } => {
                write!(
                    f,
                    "ImportSecurity {{ node: {node}, users: {:?}, acls: {} }}",
                    users.keys().collect::<Vec<_>>(),
                    acls.len()
                )
            }
            _ => write!(f, "{self:?}"),
        }
    }
}

openraft::declare_raft_types!(
    pub TypeConfig:
        D = Cmd,
        R = Reply,
        NodeId = u64,
        Node = BasicNode,
);

pub type Raft = openraft::Raft<TypeConfig, StateMachine>;
type C = TypeConfig;
pub type Vote = VoteOf<C>;
pub type SnapshotMeta = SnapshotMetaOf<C>;
pub type Snapshot = SnapshotOf<C, Cursor<Vec<u8>>>;

fn write_atomic(dir: &Path, name: &str, data: &[u8]) -> io::Result<()> {
    let tmp = dir.join(format!("{name}.tmp"));
    let mut f = File::create(&tmp)?;
    f.write_all(data)?;
    f.sync_all()?;
    fs::rename(&tmp, dir.join(name))?;
    File::open(dir)?.sync_all()
}

fn read_json<T: for<'de> Deserialize<'de>>(path: &Path) -> io::Result<Option<T>> {
    match fs::read(path) {
        Ok(b) => serde_json::from_slice(&b).map(Some).map_err(io::Error::other),
        Err(e) if e.kind() == io::ErrorKind::NotFound => Ok(None),
        Err(e) => Err(e),
    }
}

pub(super) fn frame(e: &EntryOf<C>) -> io::Result<Vec<u8>> {
    let json = serde_json::to_vec(e).map_err(io::Error::other)?;
    let mut b = Vec::with_capacity(json.len() + 8);
    b.extend((json.len() as u32).to_be_bytes());
    b.extend(crc32c::crc32c(&json).to_be_bytes());
    b.extend(json);
    Ok(b)
}

/// Metadata finalized at a level this binary doesn't know can't be applied correctly.
fn check_level(m: &Meta) -> io::Result<()> {
    if m.version > LEVEL {
        return Err(io::Error::other(format!(
            "cluster metadata is at level {} but this binary supports up to {LEVEL}: run a newer VayuMQ",
            m.version
        )));
    }
    Ok(())
}

/// Exits rather than apply metadata this binary would get wrong (the state machine is shared by
/// every task; there is no partial way out).
fn stop(e: &io::Error) -> ! {
    crate::syscheck::record(&e.to_string());
    tracing::error!("{e}");
    eprintln!("vayu: {e}");
    std::process::exit(1)
}

// ---------------------------------------------------------------------------
// Log storage

#[derive(Clone)]
pub struct LogStore(Arc<tokio::sync::Mutex<LogInner>>);

struct LogInner {
    dir: PathBuf,
    file: File,
    entries: BTreeMap<u64, EntryOf<C>>,
    vote: Option<VoteOf<C>>,
    purged: Option<LogIdOf<C>>,
}

impl LogStore {
    /// Loads the log; a torn tail (crash mid-append, never acknowledged) is cut off.
    pub fn open(dir: &Path) -> io::Result<LogStore> {
        fs::create_dir_all(dir)?;
        let vote = read_json(&dir.join("vote"))?;
        let purged: Option<LogIdOf<C>> = read_json(&dir.join("purged"))?;
        let path = dir.join("log");
        let bytes = match fs::read(&path) {
            Ok(b) => b,
            Err(e) if e.kind() == io::ErrorKind::NotFound => vec![],
            Err(e) => return Err(e),
        };
        let mut entries = BTreeMap::new();
        let mut at = 0;
        while at + 8 <= bytes.len() {
            let len = u32::from_be_bytes(bytes[at..at + 4].try_into().expect("invariant: 4 bytes")) as usize;
            let crc = u32::from_be_bytes(bytes[at + 4..at + 8].try_into().expect("invariant: 4 bytes"));
            let Some(json) = bytes.get(at + 8..at + 8 + len) else { break };
            if crc32c::crc32c(json) != crc {
                break;
            }
            // A whole, checksummed entry this binary can't read was written by a newer version:
            // never cut it off as a torn tail (that would drop committed metadata).
            let e = serde_json::from_slice::<EntryOf<C>>(json).map_err(|e| {
                io::Error::other(format!(
                    "{}: entry at byte {at} was written by a newer VayuMQ version ({e}); run that version or newer",
                    path.display()
                ))
            })?;
            if purged.as_ref().is_none_or(|p: &LogIdOf<C>| e.index() > p.index()) {
                entries.insert(e.index(), e);
            }
            at += 8 + len;
        }
        let file = OpenOptions::new().create(true).append(true).open(&path)?;
        // One process per data dir: a second broker, or force-quorum next to a running one.
        file.try_lock()
            .map_err(|_| io::Error::other(format!("{} is in use by another vayu process", path.display())))?;
        if (at as u64) < file.metadata()?.len() {
            tracing::warn!("raft log: dropping {} bytes of torn tail", file.metadata()?.len() - at as u64);
            file.set_len(at as u64)?;
            file.sync_all()?;
        }
        Ok(LogStore(Arc::new(tokio::sync::Mutex::new(LogInner {
            dir: dir.to_path_buf(),
            file,
            entries,
            vote,
            purged,
        }))))
    }
}

impl LogInner {
    /// Rewrites the log file from memory (after a truncate or purge).
    fn rewrite(&mut self) -> io::Result<()> {
        let mut all = vec![];
        for e in self.entries.values() {
            all.extend(frame(e)?);
        }
        write_atomic(&self.dir, "log", &all)?;
        let file = OpenOptions::new().append(true).open(self.dir.join("log"))?;
        file.try_lock().map_err(|_| io::Error::other("raft log locked by another process"))?;
        self.file = file;
        Ok(())
    }
}

impl RaftLogReader<C> for LogStore {
    async fn try_get_log_entries<RB: RangeBounds<u64> + Clone + fmt::Debug + OptionalSend>(
        &mut self,
        range: RB,
    ) -> io::Result<Vec<EntryOf<C>>> {
        Ok(self.0.lock().await.entries.range(range).map(|(_, e)| e.clone()).collect())
    }

    async fn read_vote(&mut self) -> io::Result<Option<VoteOf<C>>> {
        Ok(self.0.lock().await.vote)
    }
}

impl LogStore {
    /// Nothing was ever written: no vote, no entry, nothing purged (a new or wiped data dir).
    pub async fn is_fresh(&self) -> bool {
        let g = self.0.lock().await;
        g.vote.is_none() && g.entries.is_empty() && g.purged.is_none()
    }
}

impl RaftLogStorage<C> for LogStore {
    type LogReader = Self;

    async fn get_log_state(&mut self) -> io::Result<LogState<C>> {
        let g = self.0.lock().await;
        let last = g.entries.values().next_back().map(|e| e.log_id()).or_else(|| g.purged);
        Ok(LogState { last_purged_log_id: g.purged, last_log_id: last })
    }

    async fn get_log_reader(&mut self) -> Self::LogReader {
        self.clone()
    }

    async fn save_vote(&mut self, vote: &VoteOf<C>) -> io::Result<()> {
        let mut g = self.0.lock().await;
        write_atomic(&g.dir, "vote", &serde_json::to_vec(vote).map_err(io::Error::other)?)?;
        g.vote = Some(*vote);
        Ok(())
    }

    async fn append<I>(&mut self, entries: I, callback: IOFlushed<C>) -> io::Result<()>
    where
        I: IntoIterator<Item = EntryOf<C>> + OptionalSend,
        I::IntoIter: OptionalSend,
    {
        let mut g = self.0.lock().await;
        let mut buf = vec![];
        for e in entries {
            buf.extend(frame(&e)?);
            g.entries.insert(e.index(), e);
        }
        let res = g.file.write_all(&buf).and_then(|_| g.file.sync_data());
        let ok = res.is_ok();
        callback.io_completed(res);
        if !ok {
            return Err(io::Error::other("raft log write failed"));
        }
        Ok(())
    }

    async fn truncate_after(&mut self, last: Option<LogIdOf<C>>) -> io::Result<()> {
        let mut g = self.0.lock().await;
        let from = last.map_or(0, |l| l.index() + 1);
        g.entries.retain(|i, _| *i < from);
        g.rewrite()
    }

    async fn purge(&mut self, log_id: LogIdOf<C>) -> io::Result<()> {
        let mut g = self.0.lock().await;
        // `purged` first: if we crash before the rewrite, load skips the purged entries anyway.
        write_atomic(&g.dir, "purged", &serde_json::to_vec(&log_id).map_err(io::Error::other)?)?;
        g.entries.retain(|i, _| *i > log_id.index());
        g.purged = Some(log_id);
        g.rewrite()
    }
}

// ---------------------------------------------------------------------------
// force-quorum

/// A stopped node's Raft state, locked (`LogStore::open`), and the new membership.
struct Forced {
    store: LogStore,
    last: Option<LogIdOf<C>>,
    vote: Option<VoteOf<C>>,
    old: openraft::alias::MembershipOf<C>,
    new: openraft::alias::MembershipOf<C>,
}

fn forced(dir: &Path, me: i32, voters: &[i32]) -> io::Result<Forced> {
    let bad = |m: String| io::Error::new(io::ErrorKind::InvalidInput, m);
    if !dir.join("log").exists() && !dir.join("snapshot").exists() {
        return Err(bad(format!("{} holds no Raft state: wrong --data-dir?", dir.display())));
    }
    if !voters.contains(&me) {
        return Err(bad(format!("--voters must include this node ({me})")));
    }
    let store = LogStore::open(dir)?;
    let g = store.0.try_lock().map_err(|_| io::Error::other("log store busy"))?;
    let last = g.entries.values().next_back().map(|e| e.log_id()).or(g.purged);
    let vote = g.vote;
    // The effective membership is the last one in the log, else the snapshot's.
    let in_log = g.entries.values().rev().find_map(|e| match &e.payload {
        EntryPayload::Membership(m) => Some(m.clone()),
        _ => None,
    });
    drop(g);
    let old = match in_log {
        Some(m) => m,
        None => read_json::<SnapshotFile>(&dir.join("snapshot"))?
            .map(|s| s.meta.last_membership.membership().clone())
            .ok_or_else(|| bad("no membership in the log or snapshot".into()))?,
    };
    let nodes: BTreeMap<u64, BasicNode> = old.nodes().map(|(id, n)| (*id, n.clone())).collect();
    let mut keep = BTreeMap::new();
    for v in voters {
        let n = nodes.get(&(*v as u64)).ok_or_else(|| bad(format!("node {v} is not in the stored membership")))?;
        keep.insert(*v as u64, n.clone());
    }
    let ids: std::collections::BTreeSet<u64> = keep.keys().copied().collect();
    // Broker-only nodes (learners) stay learners: they never counted toward the quorum, so
    // losing voters says nothing about them (Kafka: observers are outside the voter set).
    for id in old.non_write_voter_ids() {
        keep.entry(id).or_insert_with(|| nodes[&id].clone());
    }
    let new = openraft::Membership::new(vec![ids], keep).map_err(|e| bad(e.to_string()))?;
    Ok(Forced { store, last, vote, old, new })
}

/// What `vayu cluster force-quorum` would do, for the operator to check first.
pub fn force_quorum_plan(dir: &Path, me: i32, voters: &[i32]) -> io::Result<String> {
    let f = forced(dir, me, voters)?;
    let fmt = |m: &openraft::alias::MembershipOf<C>| format!("{:?}", m.get_joint_config());
    let kept: Vec<u64> = f.new.non_write_voter_ids().collect();
    Ok(format!(
        "node {me}: last log id {}, vote {}\nvoters {} -> {}\nbroker-only nodes kept: {kept:?}",
        f.last.map_or("none".into(), |l| l.to_string()),
        f.vote.map_or("none".into(), |v| v.to_string()),
        fmt(&f.old),
        fmt(&f.new)
    ))
}

/// Appends a membership entry with only `voters`, in a term above any this node has seen, and
/// votes for no one in that term. On start, the node's effective membership is that entry (the
/// last one in the log, committed or not), so the survivors elect a controller among
/// themselves, which commits it with everything before it. Nothing this node has is dropped;
/// entries only the lost voters had are gone, as in any Raft cluster that lost a majority.
// Limit: the lost voters' old data still holds a quorum of the old membership if enough of them
// come back together; `recover` removes them from the metadata and survivors refuse their Raft
// messages, but two of them alone can elect each other. They must never restart with old data.
pub fn force_quorum(dir: &Path, me: i32, voters: &[i32]) -> io::Result<()> {
    let f = forced(dir, me, voters)?;
    let term = f.last.map_or(0, |l| l.leader_id.term).max(f.vote.map_or(0, |v| v.leader_id().term)) + 1;
    let index = f.last.map_or(0, |l| l.index() + 1);
    let log_id = LogIdOf::<C>::new(openraft::vote::leader_id_adv::LeaderId { term, node_id: me as u64 }, index);
    let entry = EntryOf::<C>::new_membership(log_id, f.new);
    let mut g = f.store.0.try_lock().map_err(|_| io::Error::other("log store busy"))?;
    // The vote first: an entry from a term above the vote would be refused on start.
    write_atomic(&g.dir, "vote", &serde_json::to_vec(&VoteOf::<C>::new(term, me as u64)).map_err(io::Error::other)?)?;
    let bytes = frame(&entry)?;
    g.file.write_all(&bytes)?;
    g.file.sync_data()?;
    g.entries.insert(index, entry);
    Ok(())
}

// ---------------------------------------------------------------------------
// State machine

/// The applied metadata plus what openraft needs to know about it.
#[derive(Clone)]
pub struct StateMachine {
    dir: PathBuf,
    /// The cluster metadata everyone reads.
    pub meta: Arc<Mutex<Meta>>,
    /// Bumped after every applied batch, so the node reacts to metadata changes; not after a
    /// batch of only `Cmd::S3`, which the S3 topic code watches on `s3_changed` instead (several
    /// a second, and the index is read straight from `meta`, not reconciled).
    changed: Arc<watch::Sender<u64>>,
    pub s3_changed: Arc<watch::Sender<u64>>,
    inner: Arc<tokio::sync::Mutex<SmInner>>,
}

#[derive(Default)]
struct SmInner {
    applied: Option<LogIdOf<C>>,
    membership: StoredMembershipOf<C>,
    snapshot: Option<(SnapshotMetaOf<C>, Vec<u8>)>,
}

#[derive(Serialize, Deserialize)]
struct SnapshotFile {
    meta: SnapshotMetaOf<C>,
    data: Meta,
}

impl StateMachine {
    /// Starts from the last snapshot on disk, if any; openraft replays the log after it.
    pub fn open(dir: &Path) -> io::Result<(StateMachine, watch::Receiver<u64>)> {
        let (tx, rx) = watch::channel(0);
        let mut inner = SmInner::default();
        let mut meta = Meta::default();
        if let Some(s) = read_json::<SnapshotFile>(&dir.join("snapshot"))? {
            check_level(&s.data)?;
            inner.applied = s.meta.last_log_id;
            inner.membership = s.meta.last_membership.clone();
            inner.snapshot = Some((s.meta, serde_json::to_vec(&s.data).map_err(io::Error::other)?));
            meta = s.data;
        }
        let sm = StateMachine {
            dir: dir.to_path_buf(),
            meta: Arc::new(Mutex::new(meta)),
            changed: Arc::new(tx),
            s3_changed: Arc::new(watch::channel(0).0),
            inner: Arc::new(tokio::sync::Mutex::new(inner)),
        };
        Ok((sm, rx))
    }

    fn save_snapshot(&self, meta: &SnapshotMetaOf<C>, data: &Meta) -> io::Result<()> {
        let file = SnapshotFile { meta: meta.clone(), data: data.clone() };
        write_atomic(&self.dir, "snapshot", &serde_json::to_vec(&file).map_err(io::Error::other)?)
    }
}

impl RaftSnapshotBuilder<C> for StateMachine {
    type SnapshotData = Cursor<Vec<u8>>;

    async fn build_snapshot(&mut self) -> io::Result<SnapshotOf<C, Cursor<Vec<u8>>>> {
        let mut inner = self.inner.lock().await;
        let data = self.meta.lock().unwrap().clone();
        let meta = SnapshotMetaOf::<C> { last_log_id: inner.applied, last_membership: inner.membership.clone() };
        self.save_snapshot(&meta, &data)?;
        let bytes = serde_json::to_vec(&data).map_err(io::Error::other)?;
        inner.snapshot = Some((meta.clone(), bytes.clone()));
        Ok(SnapshotOf::<C, _> { meta, snapshot: Cursor::new(bytes) })
    }
}

impl RaftStateMachine<C> for StateMachine {
    type SnapshotData = Cursor<Vec<u8>>;
    type SnapshotBuilder = Self;

    async fn applied_state(&mut self) -> io::Result<(Option<LogIdOf<C>>, StoredMembershipOf<C>)> {
        let inner = self.inner.lock().await;
        Ok((inner.applied, inner.membership.clone()))
    }

    async fn apply<S>(&mut self, mut entries: S) -> io::Result<()>
    where
        S: Stream<Item = io::Result<EntryResponder<C>>> + Unpin + OptionalSend,
    {
        let mut inner = self.inner.lock().await;
        let (mut other, mut s3) = (false, false);
        while let Some((entry, responder)) = entries.try_next().await? {
            inner.applied = Some(entry.log_id);
            match &entry.payload {
                EntryPayload::Normal(Cmd::S3 { .. }) => s3 = true,
                _ => other = true,
            }
            let reply = match &entry.payload {
                EntryPayload::Blank => Ok(()),
                EntryPayload::Normal(cmd) => {
                    let r = self.meta.lock().unwrap().apply(cmd);
                    if let Err(e) = check_level(&self.meta.lock().unwrap()) {
                        stop(&e);
                    }
                    if let Err((code, msg)) = &r {
                        tracing::debug!("metadata {cmd} refused: {code} {msg}");
                    }
                    r
                }
                EntryPayload::Membership(m) => {
                    inner.membership = StoredMembershipOf::<C>::new(Some(entry.log_id), m.clone());
                    Ok(())
                }
            };
            if let Some(r) = responder {
                r.send(reply);
            }
        }
        if other || !s3 {
            self.changed.send_modify(|v| *v += 1);
        }
        if s3 {
            self.s3_changed.send_modify(|v| *v += 1);
        }
        Ok(())
    }

    async fn get_snapshot_builder(&mut self) -> Self::SnapshotBuilder {
        self.clone()
    }

    async fn install_snapshot(&mut self, meta: &SnapshotMetaOf<C>, snapshot: Cursor<Vec<u8>>) -> io::Result<()> {
        let data: Meta = serde_json::from_slice(snapshot.get_ref()).map_err(io::Error::other)?;
        if let Err(e) = check_level(&data) {
            stop(&e);
        }
        self.save_snapshot(meta, &data)?;
        let mut inner = self.inner.lock().await;
        inner.applied = meta.last_log_id;
        inner.membership = meta.last_membership.clone();
        inner.snapshot = Some((meta.clone(), snapshot.into_inner()));
        *self.meta.lock().unwrap() = data;
        self.changed.send_modify(|v| *v += 1);
        self.s3_changed.send_modify(|v| *v += 1);
        Ok(())
    }

    async fn get_current_snapshot(&mut self) -> io::Result<Option<SnapshotOf<C, Cursor<Vec<u8>>>>> {
        let inner = self.inner.lock().await;
        Ok(inner
            .snapshot
            .as_ref()
            .map(|(m, d)| SnapshotOf::<C, _> { meta: m.clone(), snapshot: Cursor::new(d.clone()) }))
    }
}

// ---------------------------------------------------------------------------
// Network

/// openraft's AppendResult has no serde; this wire form is adapted from openraft's
/// examples/utils/append_reply.rs (MIT OR Apache-2.0).
#[derive(Serialize, Deserialize)]
#[serde(bound = "")]
pub enum AppendReply {
    Accepted(Option<LogIdOf<C>>),
    Conflict { log_id: LogIdOf<C>, hint: Option<Vec<LogIdOf<C>>> },
    HigherVote(VoteOf<C>),
}

impl From<AppendResult<C>> for AppendReply {
    fn from(r: AppendResult<C>) -> Self {
        match r {
            Ok(id) => AppendReply::Accepted(id),
            Err(AppendError::Conflict { log_id, hint }) => {
                AppendReply::Conflict { log_id, hint: hint.map(|h| h.log_ids) }
            }
            Err(AppendError::HigherVote(v)) => AppendReply::HigherVote(v),
        }
    }
}

impl From<AppendReply> for AppendResult<C> {
    fn from(r: AppendReply) -> Self {
        match r {
            AppendReply::Accepted(id) => Ok(id),
            AppendReply::Conflict { log_id, hint } => {
                Err(AppendError::Conflict { log_id, hint: hint.map(ConflictHint::new) })
            }
            AppendReply::HigherVote(v) => Err(AppendError::HigherVote(v)),
        }
    }
}

pub struct Net;

impl RaftNetworkFactory<C> for Net {
    type Network = NetClient;

    async fn new_client(&mut self, _target: u64, node: &BasicNode) -> NetClient {
        NetClient(rpc::Conn::new(node.addr.clone()))
    }
}

pub struct NetClient(rpc::Conn);

impl NetClient {
    async fn request<Req: Serialize, Resp: for<'de> Deserialize<'de>>(
        &mut self,
        kind: u8,
        req: &Req,
        timeout: Duration,
    ) -> Result<Resp, RPCError<C>> {
        let body = serde_json::to_vec(req).map_err(|e| RPCError::Unreachable(Unreachable::new(&e)))?;
        let out = self.0.call(kind, &body, timeout).await.map_err(|e| RPCError::Unreachable(Unreachable::new(&e)))?;
        let res: Result<Resp, RaftError<C>> =
            serde_json::from_slice(&out).map_err(|e| RPCError::Unreachable(Unreachable::new(&e)))?;
        res.map_err(|e| RPCError::Unreachable(Unreachable::new(&e)))
    }
}

impl RaftNetworkV2<C> for NetClient {
    type SnapshotData = Cursor<Vec<u8>>;

    async fn append_entries(
        &mut self,
        req: AppendEntriesRequest<C>,
        option: RPCOption,
    ) -> Result<AppendResult<C>, RPCError<C>> {
        let r: AppendReply = self.request(rpc::RAFT_APPEND, &req, option.hard_ttl()).await?;
        Ok(r.into())
    }

    async fn vote(&mut self, req: VoteRequest<C>, option: RPCOption) -> Result<VoteResponse<C>, RPCError<C>> {
        self.request(rpc::RAFT_VOTE, &req, option.hard_ttl()).await
    }

    async fn pre_vote(&mut self, req: VoteRequest<C>, option: RPCOption) -> Result<VoteResponse<C>, RPCError<C>> {
        self.request(rpc::RAFT_PRE_VOTE, &req, option.hard_ttl()).await
    }

    /// A node that doesn't know the RPC (older binary) errors: the transfer just doesn't happen
    /// and the others elect a controller after the leader lease, as before.
    async fn transfer_leader(
        &mut self,
        req: TransferLeaderRequest<C>,
        option: RPCOption,
    ) -> Result<TransferLeaderResponse<C>, RPCError<C>> {
        self.request(rpc::RAFT_TRANSFER, &req, option.hard_ttl()).await
    }

    async fn full_snapshot(
        &mut self,
        vote: VoteOf<C>,
        snapshot: SnapshotOf<C, Cursor<Vec<u8>>>,
        cancel: impl Future<Output = ReplicationClosed> + OptionalSend + 'static,
        option: RPCOption,
    ) -> Result<SnapshotResponse<C>, StreamingError<C>> {
        let req = (vote, snapshot.meta, snapshot.snapshot.into_inner());
        tokio::pin!(cancel);
        tokio::select! {
            closed = &mut cancel => Err(StreamingError::Closed(closed)),
            res = self.request(rpc::RAFT_SNAPSHOT, &req, option.hard_ttl().max(Duration::from_secs(30))) => Ok(res?),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn raw_frame(json: &[u8], crc: u32) -> Vec<u8> {
        [&(json.len() as u32).to_be_bytes()[..], &crc.to_be_bytes(), json].concat()
    }

    /// A torn tail (bad checksum: a crash mid-append) is cut off, but a whole, checksummed entry
    /// this binary can't parse (a newer version wrote it) stops the node and stays on disk.
    #[test]
    fn unreadable_entries_are_kept_torn_tails_are_cut() {
        let dir = std::env::temp_dir().join(format!("vayu-raftlog-{}", std::process::id()));
        let _ = fs::remove_dir_all(&dir);
        fs::create_dir_all(&dir).unwrap();
        let newer =
            br#"{"log_id":{"leader_id":{"term":1,"node_id":1},"index":1},"payload":{"Normal":{"FutureCmd":{}}}}"#;
        fs::write(dir.join("log"), raw_frame(newer, crc32c::crc32c(newer))).unwrap();
        let err = LogStore::open(&dir).err().expect("must refuse").to_string();
        assert!(err.contains("newer VayuMQ version"), "{err}");
        assert_eq!(fs::metadata(dir.join("log")).unwrap().len(), 8 + newer.len() as u64, "nothing cut");

        fs::write(dir.join("log"), raw_frame(newer, 7)).unwrap();
        LogStore::open(&dir).unwrap();
        assert_eq!(fs::metadata(dir.join("log")).unwrap().len(), 0, "torn tail dropped");

        // A snapshot finalized above this binary's level is refused too.
        let m = Meta { version: LEVEL + 1, ..Default::default() };
        assert!(check_level(&m).is_err());
        assert!(check_level(&Meta::default()).is_ok());
        fs::remove_dir_all(&dir).unwrap();
    }
}
