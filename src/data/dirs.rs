// SPDX-License-Identifier: AGPL-3.0-only
// Copyright (c) 2026 Cubiconix Technologies Private Limited

//! Several data dirs per broker (`--data-dirs a,b,c`, Kafka's log.dirs with JBOD). The first one
//! also holds the metadata: topic files, producer ids, Raft, coordinators and the node journal
//! (Kafka's metadata.log.dir). Kafka equivalents: `LogManager` (createAndValidateLogDirs,
//! nextLogDirs, handleLogDirFailure), `ReplicaManager` (alterReplicaLogDirs, describeLogDirs,
//! handleLogDirFailure) and `ReplicaAlterLogDirsThread`.
//!
//! - Placement: a new partition goes to the online dir holding the fewest (nextLogDirs).
//! - Identity: each extra dir holds `vayu-log-dir` with its id, and the first dir lists every
//!   extra dir ever used in `log-dirs` (Kafka: meta.properties with directory.id). A dir listed
//!   there but absent or unreadable at startup is offline; an empty unlisted dir is adopted only
//!   while no listed dir is missing, so an empty mount point never stands in for a lost disk.
//! - Failure: an I/O error in an extra dir takes that dir offline (`LogDir::fail`); its partitions
//!   refuse work (KAFKA_STORAGE_ERROR) until restart and, in a cluster, are reported offline so
//!   their leadership moves (cluster.rs `report_replica_dirs`). An error in the first dir exits,
//!   as before (Kafka halts when the metadata dir fails).
//! - A partition found in no online dir is a stand-in (`Partition::missing`), never recreated
//!   empty while a dir is offline (LogManager.createLog refuses while any dir is offline).
//! - Moves (AlterReplicaLogDirs): the files are copied to `<dir>/<topic>-<p>.move` while the
//!   partition keeps serving, then the rest under the log lock, then swapped in: the old dir is
//!   renamed to `.delete`, the new one into place, the old one deleted. A crash before the second
//!   rename keeps the old copy (startup renames `.delete` back and drops `.move`).
//!
//! With one data dir none of these files is written: the layout is the same as before.

use std::collections::HashSet;
use std::sync::atomic::{AtomicBool, AtomicI64, Ordering::Relaxed};

use anyhow::Context;

use super::*;

/// In each extra data dir: its id.
const MARKER: &str = "vayu-log-dir";
/// In the first data dir: "<id> <path>" for every extra dir this broker has used.
const KNOWN: &str = "log-dirs";
const MOVING: &str = ".move";
const DELETING: &str = ".delete";
const INVALID_TOPIC_EXCEPTION: i16 = 17;
const LOG_DIR_NOT_FOUND: i16 = 57;
const REPLICA_NOT_AVAILABLE: i16 = 9;
/// Copy passes outside the log lock until one copies less than this; the rest is copied under it.
const LOCKED_COPY_MAX: u64 = 4 << 20;

/// A move in progress (Kafka's future log), for DescribeLogDirs.
pub(super) type Moves = Arc<Mutex<HashMap<(String, i32), Move>>>;

pub(super) struct Move {
    to: usize,
    cancel: Arc<AtomicBool>,
    /// Offsets below this are copied.
    copied: Arc<AtomicI64>,
}

/// One data dir for DescribeLogDirs: its partitions as (topic, partition, bytes, future, offset lag).
pub struct DirInfo {
    pub path: PathBuf,
    pub online: bool,
    pub parts: Vec<(String, i32, u64, bool, i64)>,
}

/// Why AlterReplicaLogDirs refused a partition: its Kafka error code.
pub type MoveError = i16;

/// Checks and prepares the data dirs (LogManager.createAndValidateLogDirs). Returns them, the
/// unusable ones marked failed, and whether a dir this broker had before is missing or offline.
pub(super) fn open_dirs(paths: &[PathBuf]) -> anyhow::Result<(Vec<Arc<LogDir>>, bool)> {
    let first = paths.first().context("no data dir")?;
    fs::create_dir_all(first).with_context(|| format!("creating data dir {}", first.display()))?;
    let dirs: Vec<Arc<LogDir>> = paths.iter().enumerate().map(|(i, p)| Arc::new(LogDir::new(p.clone(), i))).collect();
    if paths.len() == 1 {
        return Ok((dirs, false));
    }
    if first.join(MARKER).exists() {
        anyhow::bail!(
            "{} is an extra data dir: the first of --data-dirs must be the one holding the metadata",
            first.display()
        );
    }
    let mut seen = HashSet::new();
    for p in paths {
        if !seen.insert(fs::canonicalize(p).unwrap_or_else(|_| p.clone())) {
            anyhow::bail!("duplicate data dir {}", p.display()); // LogManager: "Duplicate log directory found"
        }
    }
    let text = match fs::read_to_string(first.join(KNOWN)) {
        Ok(t) => t,
        Err(e) if e.kind() == io::ErrorKind::NotFound => String::new(),
        Err(e) => return Err(e).context(format!("reading {}", first.join(KNOWN).display())),
    };
    let mut known: Vec<(Uuid, String)> = text
        .lines()
        .filter_map(|l| l.split_once(' ').and_then(|(id, p)| Some((id.parse().ok()?, p.to_string()))))
        .collect();
    let mut found = vec![];
    let mut unmarked = vec![];
    for d in &dirs[1..] {
        match fs::read_to_string(d.path.join(MARKER)) {
            Ok(s) => {
                let id: Uuid = s.trim().parse().with_context(|| format!("bad {}", d.path.join(MARKER).display()))?;
                if !known.iter().any(|k| k.0 == id) {
                    anyhow::bail!(
                        "data dir {} (id {id}) is not one of this broker's (see {})",
                        d.path.display(),
                        first.join(KNOWN).display()
                    );
                }
                match fs::read_dir(&d.path) {
                    Ok(_) => found.push(id),
                    Err(e) => offline_at_start(d, &e),
                }
            }
            Err(e) if e.kind() == io::ErrorKind::NotFound => unmarked.push(d.clone()),
            Err(e) => offline_at_start(d, &e),
        }
    }
    let missing: Vec<&(Uuid, String)> = known.iter().filter(|k| !found.contains(&k.0)).collect();
    let mut adopted = vec![];
    for d in unmarked {
        let empty = match fs::read_dir(&d.path) {
            Ok(mut it) => it.next().is_none(),
            Err(e) if e.kind() == io::ErrorKind::NotFound => true,
            Err(e) => {
                offline_at_start(&d, &e);
                continue;
            }
        };
        if !empty {
            anyhow::bail!(
                "data dir {} is not empty and has no {MARKER}: not a VayuMQ data dir, or the first of --data-dirs changed (it must be the one holding the metadata)",
                d.path.display()
            );
        }
        if let Some((id, path)) = missing.first() {
            tracing::error!(
                "data dir {} is empty while data dir {path} (id {id}) is missing: it stays offline so nothing that was on the missing one is recreated empty. If it is a new disk replacing that one, remove the line {id} from {} and restart",
                d.path.display(),
                first.join(KNOWN).display()
            );
            d.set_failed();
            continue;
        }
        fs::create_dir_all(&d.path).with_context(|| format!("creating data dir {}", d.path.display()))?;
        let id = Uuid::new_v4();
        write_atomic(&d.path, MARKER, id.to_string().as_bytes())?;
        adopted.push((id, d.path.display().to_string()));
        tracing::info!("data dir {}: new, id {id}", d.path.display());
    }
    let missing = !missing.is_empty();
    if !adopted.is_empty() {
        known.extend(adopted);
        let text: String = known.iter().map(|(id, p)| format!("{id} {p}\n")).collect();
        write_atomic(first, KNOWN, text.as_bytes())?;
    }
    let dir_missing = missing || dirs.iter().any(|d| d.failed());
    if dir_missing {
        tracing::warn!("a data dir is offline: partitions found in no online dir are not served");
    } else {
        recover_moves(&dirs)?;
    }
    Ok((dirs, dir_missing))
}

fn offline_at_start(d: &LogDir, e: &io::Error) {
    tracing::error!("data dir {}: {e}; it is offline", d.path.display());
    d.set_failed();
}

/// Finishes or rolls back moves cut short by a crash: a `.delete` copy whose partition is in
/// no dir is the only one (the new copy was not in place yet) and goes back; `.move` copies go.
fn recover_moves(dirs: &[Arc<LogDir>]) -> io::Result<()> {
    let leaves = |d: &LogDir| -> io::Result<Vec<String>> {
        fs::read_dir(&d.path)?.map(|e| Ok(e?.file_name().to_string_lossy().into_owned())).collect()
    };
    for d in dirs {
        for n in leaves(d)? {
            let Some(leaf) = n.strip_suffix(DELETING) else { continue };
            if dirs.iter().any(|o| o.path.join(leaf).is_dir()) {
                fs::remove_dir_all(d.path.join(&n))?;
            } else {
                tracing::warn!(
                    "{}: move to another data dir was interrupted; keeping this copy",
                    d.path.join(leaf).display()
                );
                fs::rename(d.path.join(&n), d.path.join(leaf))?;
                File::open(&d.path)?.sync_all()?;
            }
        }
    }
    for d in dirs {
        for n in leaves(d)?.into_iter().filter(|n| n.ends_with(MOVING)) {
            fs::remove_dir_all(d.path.join(n))?;
        }
    }
    Ok(())
}

/// Loads `leaf` (`<topic>-<p>`) from the online dir that has it. With one data dir a missing
/// partition is created, as before; with several it is a stand-in (`Partition::missing`).
pub(super) fn open_partition(dirs: &[Arc<LogDir>], leaf: &str, cfg: &LogConfig) -> anyhow::Result<Partition> {
    if dirs.len() == 1 {
        let mut p = Partition::open(&dirs[0].path.join(leaf), cfg.clone())?;
        p.log_dir = dirs[0].clone();
        return Ok(p);
    }
    let found: Vec<&Arc<LogDir>> = dirs.iter().filter(|d| !d.failed() && d.path.join(leaf).is_dir()).collect();
    match found[..] {
        [d] => match Partition::open(&d.path.join(leaf), cfg.clone()) {
            Ok(mut p) => {
                p.log_dir = d.clone();
                Ok(p)
            }
            Err(e) if d.fail("loading a partition", &e) => {
                Ok(Partition::missing(&d.path.join(leaf), cfg.clone(), d.clone())?)
            }
            Err(e) => Err(e.into()),
        },
        // LogManager.loadLogs: "Duplicate log directories for ... are found in both".
        [a, b, ..] => {
            anyhow::bail!("{leaf} is in both {} and {}: remove the stale copy", a.path.display(), b.path.display())
        }
        [] => {
            tracing::warn!("{leaf}: in no online data dir; not served until its dir is back");
            Ok(Partition::missing(&dirs[0].path.join(leaf), cfg.clone(), dirs[0].clone())?)
        }
    }
}

/// The online dir with the fewest partitions (LogManager.nextLogDirs), the first on a tie.
pub(super) fn least_used(dirs: &[Arc<LogDir>], counts: &[usize]) -> Option<usize> {
    dirs.iter().filter(|d| !d.failed()).min_by_key(|d| (counts[d.index], d.index)).map(|d| d.index)
}

/// Background task: once a dir fails, every partition in it refuses work at once (not only the
/// one that hit the error), as LogManager.handleLogDirFailure closes all its logs.
pub(super) async fn watch_failures(topics: std::sync::Weak<Topics>) {
    loop {
        let _ = tokio::time::timeout(Duration::from_secs(1), disk::DIR_FAILED.notified()).await;
        let Some(topics) = topics.upgrade() else { return };
        let parts: Vec<_> = topics.read().unwrap().values().flat_map(|t| t.parts.clone()).collect();
        drop(topics);
        for p in parts.iter().filter(|p| p.log_dir.failed()) {
            let mut log = p.log.lock().unwrap();
            if !log.offline {
                log.offline = true;
                drop(log);
                p.hw_changed();
            }
        }
    }
}

impl Store {
    /// Partitions per data dir, stand-ins not counted. Takes the topics map the caller holds
    /// locked.
    pub(super) fn partition_counts(&self, topics: &HashMap<String, Arc<Topic>>) -> Vec<usize> {
        let mut counts = vec![0; self.dirs.len()];
        for t in topics.values() {
            for p in t.parts.iter().filter(|p| !p.log.lock().unwrap().missing) {
                counts[p.log_dir.index] += 1;
            }
        }
        counts
    }

    /// True while the disk guard refuses writes to the partition's dir.
    pub fn disk_full(&self, topic: &str, p: i32) -> bool {
        self.partition(topic, p).is_some_and(|p| p.log_dir.full())
    }

    /// Every data dir with its partitions and moves in progress (DescribeLogDirs).
    pub fn describe_dirs(&self) -> Vec<DirInfo> {
        let mut out: Vec<DirInfo> =
            self.dirs.iter().map(|d| DirInfo { path: d.path.clone(), online: !d.failed(), parts: vec![] }).collect();
        let topics: Vec<_> = self.topics.read().unwrap().values().cloned().collect();
        for t in &topics {
            for (i, p) in t.parts.iter().enumerate() {
                let log = p.log.lock().unwrap();
                if !log.missing {
                    let bytes = log.segs.iter().map(|s| s.size).sum();
                    out[p.log_dir.index].parts.push((t.info.name.clone(), i as i32, bytes, false, 0));
                }
            }
        }
        for ((topic, i), m) in self.moves.lock().unwrap().iter() {
            let Some(p) = self.partition(topic, *i) else { continue };
            let next = p.log.lock().unwrap().next;
            let copied = m.copied.load(Relaxed).min(next);
            out[m.to].parts.push((topic.clone(), *i, 0, true, next - copied));
        }
        out
    }

    /// Partitions here that serve nothing because of storage: (topic, partition, no log at all).
    pub fn offline_partitions(&self) -> Vec<(String, i32, bool)> {
        let topics: Vec<_> = self.topics.read().unwrap().values().cloned().collect();
        let mut out = vec![];
        for t in topics {
            for (i, p) in t.parts.iter().enumerate() {
                let log = p.log.lock().unwrap();
                if (log.offline || log.missing) && !log.deleted {
                    out.push((t.info.name.clone(), i as i32, log.missing));
                }
            }
        }
        out
    }

    /// A data dir is offline, or one this broker had is gone: logs missing here may be there.
    pub fn dir_offline(&self) -> bool {
        self.dir_missing || self.dirs.iter().any(|d| d.failed())
    }

    /// Creates an empty log for a partition whose log is in no dir (`Partition::missing`), in the
    /// least used dir. The caller decides it is safe: no dir is offline (single node), or another
    /// replica holds the data (cluster). Returns false if the partition has a log.
    pub fn recreate(&self, topic: &str, p: i32) -> io::Result<bool> {
        let mut topics = self.topics.write().unwrap();
        let Some(t) = topics.get(topic).cloned() else { return Ok(false) };
        let Some(old) = t.parts.get(p as usize) else { return Ok(false) };
        if !old.log.lock().unwrap().missing {
            return Ok(false);
        }
        let new = self.new_partitions(&topics, topic, t.info.id, p..p + 1, &LogConfig::new(&t.configs))?;
        let mut parts = t.parts.clone();
        parts[p as usize] = new.into_iter().next().expect("invariant: one partition asked for");
        topics.insert(topic.to_string(), Arc::new(Topic { info: t.info.clone(), configs: t.configs.clone(), parts }));
        tracing::warn!("{topic}-{p}: its log was lost with its data dir; recreated empty");
        Ok(true)
    }

    /// Single node, every data dir online: partitions whose log is in no dir start empty again
    /// (LogManager.createLog when no dir is offline).
    pub fn recreate_lost(&self) -> io::Result<()> {
        if self.dir_offline() {
            return Ok(());
        }
        for (t, p, missing) in self.offline_partitions() {
            if missing {
                self.recreate(&t, p)?;
            }
        }
        Ok(())
    }

    /// AlterReplicaLogDirs for one partition (ReplicaManager.alterReplicaLogDirs): starts moving
    /// its log to the data dir at `path` (a no-op if it is there), replacing a move to another one.
    pub fn alter_replica_dir(&self, topic: &str, p: i32, path: &str) -> Result<(), MoveError> {
        let want = fs::canonicalize(path).unwrap_or_else(|_| PathBuf::from(path));
        let Some(to) =
            self.dirs.iter().find(|d| fs::canonicalize(&d.path).unwrap_or_else(|_| d.path.clone()) == want).cloned()
        else {
            return Err(LOG_DIR_NOT_FOUND);
        };
        if to.failed() {
            return Err(KAFKA_STORAGE_ERROR);
        }
        // KAFKA-4893: the future dir name must fit in a file name.
        if format!("{topic}-{p}{DELETING}").len() > 255 {
            return Err(INVALID_TOPIC_EXCEPTION);
        }
        let part = self.partition(topic, p).ok_or(REPLICA_NOT_AVAILABLE)?;
        if part.log.lock().unwrap().missing || part.log_dir.failed() {
            return Err(KAFKA_STORAGE_ERROR);
        }
        let key = (topic.to_string(), p);
        let mut moves = self.moves.lock().unwrap();
        if let Some(m) = moves.get(&key) {
            if m.to == to.index {
                return Ok(());
            }
            m.cancel.store(true, Relaxed); // ReplicaManager: a new destination replaces the future log
            moves.remove(&key);
        }
        if part.log_dir.index == to.index {
            return Ok(());
        }
        let m = Move { to: to.index, cancel: Arc::default(), copied: Arc::new(AtomicI64::new(0)) };
        let (cancel, copied) = (m.cancel.clone(), m.copied.clone());
        moves.insert(key.clone(), m);
        drop(moves);
        let (topics, moves) = (self.topics.clone(), self.moves.clone());
        tokio::task::spawn_blocking(move || {
            let res = move_log(&topics, &key.0, key.1, &to, &cancel, &copied);
            let mut moves = moves.lock().unwrap();
            if moves.get(&key).is_some_and(|m| Arc::ptr_eq(&m.cancel, &cancel)) {
                moves.remove(&key);
            }
            drop(moves);
            match res {
                Ok(true) => tracing::info!("{}-{}: moved to data dir {}", key.0, key.1, to.path.display()),
                Ok(false) => {}
                Err(e) => tracing::error!("{}-{}: moving to data dir {}: {e}", key.0, key.1, to.path.display()),
            }
        });
        Ok(())
    }
}

/// Copies the partition's log into `to` and swaps it in (ReplicaAlterLogDirsThread, then
/// LogManager.replaceCurrentWithFutureLog). Returns false if cancelled or the topic went.
fn move_log(
    topics: &Topics,
    topic: &str,
    p: i32,
    to: &Arc<LogDir>,
    cancel: &AtomicBool,
    copied: &AtomicI64,
) -> io::Result<bool> {
    let get = || topics.read().unwrap().get(topic).cloned();
    let id = get().map(|t| t.info.id);
    loop {
        let Some(old) = get().filter(|t| Some(t.info.id) == id).and_then(|t| t.parts.get(p as usize).cloned()) else {
            return Ok(false);
        };
        if old.log_dir.index == to.index {
            return Ok(true);
        }
        let leaf = old.dir.file_name().expect("invariant: a partition dir has a name").to_owned();
        let tmp = to.path.join(format!("{}{MOVING}", leaf.to_string_lossy()));
        if tmp.exists() {
            fs::remove_dir_all(&tmp)?;
        }
        fs::create_dir_all(&tmp)?;
        let gone = |tmp: &Path| {
            let _ = fs::remove_dir_all(tmp);
        };
        let truncations = {
            let log = old.log.lock().unwrap();
            if log.deleted || log.offline {
                gone(&tmp);
                return Err(io::Error::other("the partition is offline or deleted"));
            }
            old.moving.store(true, Relaxed); // under the lock: a compaction swap sees it or is done
            log.truncations
        };
        let done = (|| -> io::Result<Option<bool>> {
            loop {
                if cancel.load(Relaxed) {
                    return Ok(Some(false));
                }
                let segs = {
                    let log = old.log.lock().unwrap();
                    if log.truncations != truncations || log.deleted || log.offline {
                        return Ok(None);
                    }
                    log.segs.clone()
                };
                if copy_segments(&old.dir, &tmp, &segs, copied)? < LOCKED_COPY_MAX {
                    return Ok(Some(true));
                }
            }
        })();
        match done {
            Ok(Some(true)) => {}
            Ok(Some(false)) => {
                old.moving.store(false, Relaxed);
                gone(&tmp);
                return Ok(false);
            }
            Ok(None) => {
                old.moving.store(false, Relaxed);
                gone(&tmp);
                if old.log.lock().unwrap().deleted {
                    return Ok(false);
                }
                continue; // truncated meanwhile: start over
            }
            Err(e) => {
                old.moving.store(false, Relaxed);
                gone(&tmp);
                return Err(e);
            }
        }
        match swap_in(&old, to, &tmp, &leaf, truncations, cancel, copied) {
            Ok(Some(new)) => {
                let mut topics = topics.write().unwrap();
                if let Some(t) = topics.get(topic).filter(|t| Some(t.info.id) == id).cloned() {
                    let mut parts = t.parts.clone();
                    parts[p as usize] = new;
                    topics.insert(
                        topic.to_string(),
                        Arc::new(Topic { info: t.info.clone(), configs: t.configs.clone(), parts }),
                    );
                }
                drop(topics);
                old.hw_changed(); // waiters on the old log retry on the new one
                let del = old.dir.with_file_name(format!("{}{DELETING}", leaf.to_string_lossy()));
                if let Err(e) = fs::remove_dir_all(&del) {
                    tracing::warn!("{}: {e}", del.display());
                }
                return Ok(true);
            }
            Ok(None) => {
                old.moving.store(false, Relaxed);
                gone(&tmp);
                if cancel.load(Relaxed) || old.log.lock().unwrap().deleted {
                    return Ok(false);
                }
            }
            Err(e) => {
                old.moving.store(false, Relaxed);
                gone(&tmp);
                return Err(e);
            }
        }
    }
}

/// Under the old log's lock: copy the rest, write a checkpoint, rename the old dir to
/// `.delete` and the copy into place, open it and hand it the replication state. None if
/// the log changed meanwhile (truncation, deletion) or the move was cancelled.
fn swap_in(
    old: &Arc<Partition>,
    to: &Arc<LogDir>,
    tmp: &Path,
    leaf: &std::ffi::OsStr,
    truncations: u64,
    cancel: &AtomicBool,
    copied: &AtomicI64,
) -> io::Result<Option<Arc<Partition>>> {
    let mut log = old.log.lock().unwrap();
    if log.truncations != truncations || log.deleted || log.offline || cancel.load(Relaxed) {
        return Ok(None);
    }
    // ponytail: the last few MiB are copied and fsynced under the log lock, so appends to this
    // partition wait that long; copy in more rounds if that pause shows.
    copy_segments(&old.dir, tmp, &log.segs, copied)?;
    for e in fs::read_dir(&old.dir)? {
        let e = e?;
        let name = e.file_name().to_string_lossy().into_owned();
        let segment = ["log", "index", "timeindex"].iter().any(|x| name.ends_with(&format!(".{x}")));
        let temp = [".tmp", ".cleaned", ".swap", ".cut"].iter().any(|x| name.ends_with(x));
        if !segment && !temp && e.file_type()?.is_file() && name != CHECKPOINT {
            fs::copy(e.path(), tmp.join(&name))?;
            File::open(tmp.join(&name))?.sync_all()?;
        }
    }
    write_atomic(tmp, CHECKPOINT, &encode_checkpoint(&log))?;
    File::open(&to.path)?.sync_all()?;
    let del = old.dir.with_file_name(format!("{}{DELETING}", leaf.to_string_lossy()));
    let fin = to.path.join(leaf);
    fs::rename(&old.dir, &del)?;
    File::open(&old.log_dir.path)?.sync_all()?;
    let undo = |e: io::Error| {
        let _ = fs::rename(&del, &old.dir);
        let _ = File::open(&old.log_dir.path).and_then(|d| d.sync_all());
        e
    };
    fs::rename(tmp, &fin).map_err(undo)?;
    let opened = File::open(&to.path).and_then(|d| d.sync_all()).and_then(|_| Partition::open(&fin, log.cfg.clone()));
    let mut new = match opened {
        Ok(n) => n,
        Err(e) => {
            let _ = fs::rename(&fin, tmp);
            return Err(undo(e));
        }
    };
    new.log_dir = to.clone();
    new.journal =
        old.journal.as_ref().map(|j| JournalRef { journal: j.journal.clone(), topic: j.topic, index: j.index });
    new.uncleanable.store(old.uncleanable.load(Relaxed), Relaxed);
    {
        let mut n = new.log.lock().unwrap();
        n.repl = log.repl.take();
        n.remote = std::mem::take(&mut log.remote);
        // Everything copied is fsynced: on a single node it is all visible.
        n.hw = if n.repl.is_some() { log.hw.min(n.next) } else { n.next };
        n.verifying = std::mem::take(&mut log.verifying);
        n.zero_copy_to = 0;
    }
    log.deleted = true; // in-flight requests on the old log answer with a retriable error
    *old.ckpt.lock().unwrap() = (i64::MAX, i64::MAX, i64::MAX);
    Ok(Some(Arc::new(new)))
}

/// Copies what `segs` (a snapshot taken under the log lock) holds of each segment's files from
/// `src` to `dst`, appending to what an earlier pass copied, and fsyncs what it wrote; deletes
/// copies of segments no longer in `segs` (retention). Returns the bytes copied.
fn copy_segments(src: &Path, dst: &Path, segs: &[Segment], copied: &AtomicI64) -> io::Result<u64> {
    let mut total = 0;
    for s in segs {
        for (ext, len) in [("log", s.size), ("index", s.index_len), ("timeindex", s.timeindex_len)] {
            let to = seg_path(dst, s.base, ext);
            let have = fs::metadata(&to).ok().map(|m| m.len());
            if have == Some(len) {
                continue;
            }
            let have = have.unwrap_or(0);
            let from = match File::open(seg_path(src, s.base, ext)) {
                Ok(f) => f,
                Err(e) if e.kind() == io::ErrorKind::NotFound => break, // retention removed it
                Err(e) => return Err(e),
            };
            let out = OpenOptions::new().create(true).write(true).truncate(false).open(&to)?;
            // Segment files only grow while no truncation happened (checked by the caller).
            let at = if have > len {
                out.set_len(0)?;
                0
            } else {
                have
            };
            let mut pos = at;
            while pos < len {
                let n = (len - pos).min(1 << 20);
                let buf = super::partition::read_at(&from, n as usize, pos)?;
                out.write_all_at(&buf, pos)?;
                pos += n;
            }
            out.sync_data()?;
            total += len - at;
        }
    }
    let keep: HashSet<i64> = segs.iter().map(|s| s.base).collect();
    for e in fs::read_dir(dst)? {
        let path = e?.path();
        let base = path.file_stem().and_then(|s| s.to_str()).and_then(|s| s.parse::<i64>().ok());
        if base.is_some_and(|b| !keep.contains(&b)) {
            fs::remove_file(path)?;
        }
    }
    if let Some(last) = segs.last() {
        copied.store(last.base, Relaxed);
    }
    File::open(dst)?.sync_all()?;
    Ok(total)
}
