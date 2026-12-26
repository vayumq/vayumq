// SPDX-License-Identifier: AGPL-3.0-only
// Copyright (c) 2026 Cubiconix Technologies Private Limited

//! Disk-full guard: once a data dir's file system has less than `--min-free-disk-bytes` free,
//! produce to the partitions in that dir is refused with KAFKA_STORAGE_ERROR (retriable: clients back off and retry) and
//! followers stop fetching, so the broker never runs into ENOSPC in the middle of a segment.
//! Retention and compaction keep running; once space is back (10% above the threshold, at most
//! 256 MiB more, so it does not flap) writes are accepted again without a restart. Kafka has no such guard (a full
//! disk takes the log dir offline until restart, LogDirFailureChannel); a real ENOSPC here still
//! does that for the partition, and the failed write is cut back first (`Partition::append`), so
//! no segment is left with a partial batch.

use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering::Relaxed};
use std::time::Duration;

const CHECK_EVERY: Duration = Duration::from_secs(1);

/// Limit: process-wide (one broker per process), like cluster::rpc's TLS
static MIN_FREE: AtomicU64 = AtomicU64::new(0);

/// Woken when a log dir fails (`LogDir::fail`), for the store and the cluster to react at once.
pub static DIR_FAILED: tokio::sync::Notify = tokio::sync::Notify::const_new();

/// One data dir (Kafka's log dir): its disk guard state and whether it failed.
pub struct LogDir {
    pub path: PathBuf,
    /// Position in `--data-dirs`; 0 is the metadata dir (topic files, Raft, coordinators).
    pub index: usize,
    low: AtomicBool,
    failed: AtomicBool,
    /// Fsyncs the partitions in this dir.
    pub(crate) syncer: super::partition::Syncer,
}

impl LogDir {
    pub fn new(path: PathBuf, index: usize) -> LogDir {
        LogDir { path, index, low: AtomicBool::new(false), failed: AtomicBool::new(false), syncer: Default::default() }
    }

    /// True while free space is below the threshold.
    pub fn full(&self) -> bool {
        self.low.load(Relaxed)
    }

    /// The dir failed (I/O error) or was unusable at startup: nothing on it is served until restart.
    pub fn failed(&self) -> bool {
        self.failed.load(Relaxed)
    }

    /// Takes the dir offline (LogDirFailureChannel.maybeAddOfflineLogDir). Returns false for the
    /// metadata dir: the caller exits instead, as Kafka halts when its metadata log dir fails
    /// (ReplicaManager.handleLogDirFailure).
    pub fn fail(&self, what: &str, e: &std::io::Error) -> bool {
        if self.index == 0 {
            return false;
        }
        if !self.failed.swap(true, Relaxed) {
            crate::syscheck::record(&format!("{what} failed in {}: {e}", self.path.display()));
            tracing::error!(
                "{what} failed in data dir {}: {e}; the dir is offline until restart, its partitions are served elsewhere",
                self.path.display()
            );
        }
        DIR_FAILED.notify_waiters();
        true
    }

    /// Marks the dir unusable at startup.
    pub fn set_failed(&self) {
        self.failed.store(true, Relaxed);
    }
}

/// Starts checking every dir every second; `min_free` 0 disables the guard.
pub fn spawn(dirs: Vec<Arc<LogDir>>, min_free: u64) {
    MIN_FREE.store(min_free, Relaxed);
    if min_free == 0 {
        return;
    }
    tokio::spawn(async move {
        loop {
            for d in dirs.iter().filter(|d| !d.failed()) {
                let dir = &d.path;
                match free_bytes(dir) {
                    Ok(free) => {
                        let was = d.low.load(Relaxed);
                        let now = low(free, MIN_FREE.load(Relaxed), was);
                        if now != was {
                            if now {
                                tracing::error!(
                                    "disk almost full: {free} bytes free in {} (minimum {min_free}); refusing produce until space frees",
                                    dir.display()
                                );
                            } else {
                                tracing::warn!(
                                    "disk space back: {free} bytes free in {}; accepting produce",
                                    dir.display()
                                );
                            }
                            d.low.store(now, Relaxed);
                        }
                    }
                    Err(e) => tracing::warn!("disk guard: statvfs {}: {e}", dir.display()),
                }
            }
            tokio::time::sleep(CHECK_EVERY).await;
        }
    });
}

/// Low below `min`; once low, stays low until 10% (at most 256 MiB) above it.
fn low(free: u64, min: u64, was_low: bool) -> bool {
    if was_low { free < min + (min / 10).min(256 << 20) } else { free < min }
}

/// Bytes an unprivileged process may still write on `dir`'s file system.
fn free_bytes(dir: &Path) -> std::io::Result<u64> {
    Ok(space(dir)?.1)
}

/// `dir`'s file system size and the bytes an unprivileged process may still write (DescribeLogDirs).
pub fn space(dir: &Path) -> std::io::Result<(u64, u64)> {
    use std::os::unix::ffi::OsStrExt;
    let path = std::ffi::CString::new(dir.as_os_str().as_bytes()).map_err(std::io::Error::other)?;
    let mut st: libc::statvfs = unsafe { std::mem::zeroed() };
    // SAFETY: `path` is a valid NUL-terminated string and `st` a writable statvfs.
    if unsafe { libc::statvfs(path.as_ptr(), &mut st) } != 0 {
        return Err(std::io::Error::last_os_error());
    }
    #[allow(clippy::unnecessary_cast)] // the field types differ between platforms
    Ok((st.f_blocks as u64 * st.f_frsize as u64, st.f_bavail as u64 * st.f_frsize as u64))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn threshold_with_hysteresis() {
        assert!(!low(2000, 1000, false));
        assert!(low(999, 1000, false));
        assert!(low(1050, 1000, true), "stays low until 10% above");
        assert!(!low(1100, 1000, true));
        let tb = 1u64 << 40;
        assert!(low(tb + (255 << 20), tb, true) && !low(tb + (256 << 20), tb, true), "margin capped");
        assert!(free_bytes(Path::new("/")).unwrap() > 0);
        assert!(free_bytes(Path::new("/no/such/dir")).is_err());
    }
}
