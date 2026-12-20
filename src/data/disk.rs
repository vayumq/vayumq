// SPDX-License-Identifier: AGPL-3.0-only
// Copyright (c) 2026 Cubiconix Technologies Private Limited

//! Disk-full guard: once the data dir's file system has less than `--min-free-disk-bytes` free,
//! produce is refused with KAFKA_STORAGE_ERROR (retriable: clients back off and retry) and
//! followers stop fetching, so the broker never runs into ENOSPC in the middle of a segment.
//! Retention and compaction keep running; once space is back (10% above the threshold, at most
//! 256 MiB more, so it does not flap) writes are accepted again without a restart. Kafka has no such guard (a full
//! disk takes the log dir offline until restart, LogDirFailureChannel); a real ENOSPC here still
//! does that for the partition, and the failed write is cut back first (`Partition::append`), so
//! no segment is left with a partial batch.

use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering::Relaxed};
use std::time::Duration;

const CHECK_EVERY: Duration = Duration::from_secs(1);

/// Limit: process-wide (one broker per process), like cluster::rpc's TLS
static MIN_FREE: AtomicU64 = AtomicU64::new(0);
static LOW: AtomicBool = AtomicBool::new(false);

/// True while free space is below the threshold.
pub fn full() -> bool {
    LOW.load(Relaxed)
}

/// Starts checking `dir` every second; `min_free` 0 disables the guard.
pub fn spawn(dir: &Path, min_free: u64) {
    MIN_FREE.store(min_free, Relaxed);
    if min_free == 0 {
        return;
    }
    let dir: PathBuf = dir.to_path_buf();
    tokio::spawn(async move {
        loop {
            match free_bytes(&dir) {
                Ok(free) => {
                    let was = LOW.load(Relaxed);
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
                        LOW.store(now, Relaxed);
                    }
                }
                Err(e) => tracing::warn!("disk guard: statvfs {}: {e}", dir.display()),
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
