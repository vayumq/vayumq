// SPDX-License-Identifier: AGPL-3.0-only
// Copyright (c) 2026 Cubiconix Technologies Private Limited

//! The durable log of one coordinator partition (group offsets `group/offsets.rs`, transactions
//! `txn.rs`): an fsynced local file on a single node, the replicated partition in a cluster
//! (`cluster::sink`). Records carry no keys, so compaction rewrites the log as a snapshot of the
//! live state once more has been written since the last snapshot than both `compact_min()` bytes
//! and the snapshot's size: rewriting costs at most as much again as writing (Kafka's log
//! cleaner, min.cleanable.dirty.ratio 0.5).

use std::fs::{self, File, OpenOptions};
use std::io::{self, Write};
use std::os::unix::fs::FileExt;
use std::path::Path;
use std::sync::{Arc, OnceLock};

use crate::cluster::{Records, Sink};

const COMPACT_MIN: u64 = 64 << 20;

/// 64 MiB; the cluster tests set VAYU_TEST_COMPACT_BYTES to compact often under faults.
pub(crate) fn compact_min() -> u64 {
    static MIN: OnceLock<u64> = OnceLock::new();
    *MIN.get_or_init(|| {
        std::env::var("VAYU_TEST_COMPACT_BYTES").ok().and_then(|v| v.parse().ok()).unwrap_or(COMPACT_MIN)
    })
}

pub(crate) fn fatal(what: &str, e: io::Error) -> ! {
    tracing::error!("{what} failed: {e}; exiting to avoid data loss");
    std::process::exit(1);
}

/// Writes `data` as `dir/name` atomically (temp file, fsync, rename, directory fsync) and
/// returns the new file, open for appends at `data.len()`. Until the rename the old file stays.
pub(crate) fn replace_file(dir: &Path, name: &str, data: &[u8]) -> io::Result<File> {
    let tmp = dir.join(format!("{name}.tmp"));
    let mut f = OpenOptions::new().read(true).write(true).create(true).truncate(true).open(&tmp)?;
    f.write_all(data)?;
    f.sync_all()?;
    fs::rename(&tmp, dir.join(name))?;
    // The old file is gone from the directory: carrying on with it would lose later writes.
    if let Err(e) = File::open(dir).and_then(|d| d.sync_all()) {
        fatal("fsync the directory after replacing a log", e);
    }
    Ok(f)
}

/// Opens `dir/name` for appends after its `valid` bytes of whole records; with `rewrite`, first
/// replaces it with those records (compaction on open, or dropping a torn tail).
pub(crate) fn open_file(dir: &Path, name: &str, valid: usize, rewrite: Option<Vec<u8>>) -> io::Result<Log> {
    let (file, size) = match rewrite {
        Some(buf) => (replace_file(dir, name, &buf)?, buf.len()),
        None => {
            let file = OpenOptions::new().read(true).write(true).create(true).truncate(false).open(dir.join(name))?;
            if valid == 0 {
                File::open(dir)?.sync_all()?; // make a freshly created file's directory entry durable
            }
            (file, valid)
        }
    };
    Ok(Log { file: Some(Arc::new(file)), size: size as u64, written: 0, live: size as u64, epoch: -1 })
}

/// A coordinator partition's log. Writers hold it (in a tokio mutex) across write and apply, so
/// memory changes in log order and a snapshot taken under it holds every acknowledged write.
pub(crate) struct Log {
    /// The local file (single node); None: the replicated partition.
    file: Option<Arc<File>>,
    size: u64,
    /// Bytes written since the last snapshot, and that snapshot's size.
    written: u64,
    live: u64,
    /// The leader epoch the replicated partition was loaded in: its writes are refused in any
    /// other (CoordinatorRuntime's epoch fencing).
    epoch: i32,
}

impl Log {
    /// The replicated partition, loaded from `loaded` bytes of records in leader epoch `epoch`.
    pub(crate) fn replicated(loaded: usize, epoch: i32) -> Log {
        Log { file: None, size: 0, written: loaded as u64, live: 0, epoch }
    }

    /// Appends records durably: through `sink` to partition `p` in a cluster, else to the file
    /// (fsynced). `what` names the log in errors.
    pub(crate) async fn append(&mut self, sink: Option<&Sink>, p: i32, buf: Vec<u8>, what: &str) -> io::Result<()> {
        self.written += buf.len() as u64;
        let Some(file) = &self.file else {
            let sink = sink.ok_or_else(|| io::Error::other(format!("{what}: not loaded")))?;
            return sink(p, self.epoch, Records::Append(buf)).await;
        };
        if let Err(e) = file.write_all_at(&buf, self.size) {
            if let Err(e) = file.set_len(self.size) {
                fatal(&format!("truncate {what} after a failed append"), e);
            }
            return Err(e);
        }
        self.size += buf.len() as u64;
        let f = file.clone();
        // A panic in the blocking task is no more trustworthy than an fsync error.
        if let Err(e) =
            tokio::task::spawn_blocking(move || f.sync_data()).await.unwrap_or_else(|e| Err(io::Error::other(e)))
        {
            fatal(&format!("fsync {what}"), e);
        }
        Ok(())
    }

    /// After a write is applied: rewrites the log as `snapshot()` when due. A failure only leaves
    /// the log longer (and is retried after as much again is written).
    pub(crate) async fn compact_if_due(
        &mut self,
        sink: Option<&Sink>,
        p: i32,
        min: u64,
        (dir, name): (&Path, &str),
        snapshot: impl FnOnce() -> Vec<u8>,
    ) {
        if self.written <= min.max(self.live) {
            return;
        }
        self.written = 0;
        let buf = snapshot();
        let len = buf.len() as u64;
        let res = match (&self.file, sink) {
            (None, Some(sink)) => sink(p, self.epoch, Records::Snapshot(buf)).await,
            (None, None) => Ok(()),
            (Some(_), _) => {
                let dir = dir.to_path_buf();
                let name2 = name.to_string();
                match tokio::task::spawn_blocking(move || replace_file(&dir, &name2, &buf)).await {
                    Ok(Ok(file)) => {
                        (self.file, self.size) = (Some(Arc::new(file)), len);
                        Ok(())
                    }
                    Ok(Err(e)) => Err(e),
                    Err(e) => Err(io::Error::other(e)),
                }
            }
        };
        match res {
            Ok(()) => self.live = len,
            Err(e) => tracing::warn!("compacting {name} partition {p} failed, retrying later: {e}"),
        }
    }
}
