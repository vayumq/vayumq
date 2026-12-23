//! Startup checks and the crash record (Redpanda's `syschecks` and `crash_tracker` recorder,
//! made small). At startup: raise the open-file limit as far as allowed (every log segment holds
//! three files open), warn when memory looks too small for `--queued-max-request-bytes`, and
//! report how the previous run ended if it crashed. A panic or a fatal storage error appends one
//! line to `<data-dir>/crash.log` before the process dies.
//!
//! Skipped: Redpanda's crash-loop limit (refusing to start after 5 crashes in an hour). systemd
//! and Kubernetes already back restarts off, and a node that refuses to start is just as down.

use std::io::Write;
use std::path::{Path, PathBuf};
use std::sync::OnceLock;

/// Kafka's and Redpanda's recommended minimum for the open-file limit.
const NOFILE_MIN: u64 = 65536;
/// `crash.log` keeps this many lines.
const CRASH_LINES: usize = 20;
const CRASH_LOG: &str = "crash.log";

static CRASH_FILE: OnceLock<PathBuf> = OnceLock::new();

/// Runs once at startup, after logging is set up and before the data dir is opened.
pub fn startup(data_dir: &Path, queued_max_request_bytes: usize) {
    let path = data_dir.join(CRASH_LOG);
    report_previous_crash(&path);
    let _ = CRASH_FILE.set(path);
    let hook = std::panic::take_hook();
    std::panic::set_hook(Box::new(move |info| {
        let at = info.location().map(|l| format!(" at {}:{}", l.file(), l.line())).unwrap_or_default();
        let msg = info
            .payload()
            .downcast_ref::<&str>()
            .map(|s| s.to_string())
            .or_else(|| info.payload().downcast_ref::<String>().cloned())
            .unwrap_or_default();
        record(&format!("panic{at}: {msg}"));
        hook(info);
    }));
    raise_nofile();
    check_memory(queued_max_request_bytes);
}

/// Appends a crash line (time, version, reason), keeping the last `CRASH_LINES`.
pub fn record(what: &str) {
    let Some(path) = CRASH_FILE.get() else { return };
    let secs = std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH).map_or(0, |d| d.as_secs() as i64);
    let (y, m, d) = civil_from_days(secs.div_euclid(86_400));
    let t = secs.rem_euclid(86_400);
    let line = format!(
        "{y:04}-{m:02}-{d:02}T{:02}:{:02}:{:02}Z vayu {}: {}",
        t / 3600,
        t / 60 % 60,
        t % 60,
        env!("CARGO_PKG_VERSION"),
        what.replace('\n', " ")
    );
    let old = std::fs::read_to_string(path).unwrap_or_default();
    let mut lines: Vec<&str> = old.lines().collect();
    lines.push(&line);
    let keep = &lines[lines.len().saturating_sub(CRASH_LINES)..];
    if let Ok(mut f) = std::fs::File::create(path) {
        let _ = f.write_all((keep.join("\n") + "\n").as_bytes());
        let _ = f.sync_all();
    }
}

/// A crash line newer than the last start: say so once, then mark it as reported.
fn report_previous_crash(path: &Path) {
    let Ok(text) = std::fs::read_to_string(path) else { return };
    let Some(last) = text.lines().last() else { return };
    if last.starts_with("reported ") {
        return;
    }
    tracing::warn!("the previous run crashed: {last} (history in {})", path.display());
    let _ = std::fs::write(path, format!("{text}reported {last}\n"));
}

fn raise_nofile() {
    let mut l = libc::rlimit { rlim_cur: 0, rlim_max: 0 };
    // SAFETY: getrlimit/setrlimit write and read a plain struct we own.
    if unsafe { libc::getrlimit(libc::RLIMIT_NOFILE, &mut l) } != 0 {
        return;
    }
    if l.rlim_cur < l.rlim_max {
        let raised = libc::rlimit { rlim_cur: l.rlim_max, rlim_max: l.rlim_max };
        // SAFETY: as above.
        if unsafe { libc::setrlimit(libc::RLIMIT_NOFILE, &raised) } == 0 {
            l.rlim_cur = l.rlim_max;
        }
    }
    let n = l.rlim_cur;
    if n < NOFILE_MIN {
        tracing::warn!(
            "open-file limit is {n}; each log segment keeps 3 files open, so many partitions can fail with \
             \"Too many open files\". Raise it to at least {NOFILE_MIN} (systemd LimitNOFILE=, docker --ulimit \
             nofile=, or ulimit -n)"
        );
    } else {
        tracing::info!("open-file limit {n}");
    }
}

/// The memory this process may use: the cgroup limit (containers) if set, else physical memory.
fn memory_limit() -> Option<u64> {
    let cgroup: Option<u64> =
        std::fs::read_to_string("/sys/fs/cgroup/memory.max").ok().and_then(|s| s.trim().parse().ok());
    let total = std::fs::read_to_string("/proc/meminfo").ok().and_then(|m| {
        let kb: u64 = m.lines().find(|l| l.starts_with("MemTotal:"))?.split_whitespace().nth(1)?.parse().ok()?;
        Some(kb * 1024)
    });
    match (cgroup, total) {
        (Some(c), Some(t)) => Some(c.min(t)),
        (c, t) => c.or(t),
    }
}

fn check_memory(queued_max_request_bytes: usize) {
    let Some(limit) = memory_limit() else { return };
    let need = 2 * queued_max_request_bytes as u64;
    if limit < need {
        tracing::warn!(
            "only {} MiB of memory; --queued-max-request-bytes {} MiB lets requests alone take half of it. \
             Lower it, or give the broker at least {} MiB",
            limit >> 20,
            queued_max_request_bytes >> 20,
            need >> 20
        );
    }
}

/// Howard Hinnant's civil_from_days: (year, month, day) of a day count from 1970-01-01.
fn civil_from_days(z: i64) -> (i64, i64, i64) {
    let z = z + 719_468;
    let era = z.div_euclid(146_097);
    let doe = z - era * 146_097;
    let yoe = (doe - doe / 1460 + doe / 36524 - doe / 146_096) / 365;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let d = doy - (153 * mp + 2) / 5 + 1;
    let m = if mp < 10 { mp + 3 } else { mp - 9 };
    (yoe + era * 400 + i64::from(m <= 2), m, d)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn civil_dates() {
        assert_eq!(civil_from_days(0), (1970, 1, 1));
        assert_eq!(civil_from_days(-1), (1969, 12, 31));
        assert_eq!(civil_from_days(11_016), (2000, 2, 29));
    }

    /// The crash log keeps the newest lines, and a crash is reported once.
    #[test]
    fn crash_log_trims_and_reports_once() {
        let dir = std::env::temp_dir().join(format!("vayu-crashlog-{}", std::process::id()));
        std::fs::create_dir_all(&dir).unwrap();
        let path = dir.join(CRASH_LOG);
        let _ = CRASH_FILE.set(path.clone());
        let path = CRASH_FILE.get().unwrap().clone(); // another test may have set it first
        for i in 0..25 {
            record(&format!("boom {i}\nsecond line"));
        }
        let text = std::fs::read_to_string(&path).unwrap();
        assert_eq!(text.lines().count(), CRASH_LINES);
        assert!(text.lines().last().unwrap().ends_with("boom 24 second line"));
        report_previous_crash(&path);
        let after = std::fs::read_to_string(&path).unwrap();
        assert!(after.lines().last().unwrap().starts_with("reported "));
        report_previous_crash(&path);
        assert_eq!(std::fs::read_to_string(&path).unwrap(), after, "reported only once");
        let _ = std::fs::remove_dir_all(&dir);
    }
}
