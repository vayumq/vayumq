// SPDX-License-Identifier: AGPL-3.0-only
// Copyright (c) 2026 VayuMQ authors

//! Audit log for MCP tool calls: one JSON object per line, appended to a file (mode 0600),
//! written after every call, allowed or refused:
//!
//! {"ts_ms":..,"principal":"User:alice","transport":"http","tool":"delete_topic",
//!  "args":{"topic":"orders","confirm":"orders"},"ok":true,"ms":12,"result_bytes":21}
//!
//! Record contents never reach the log: `produce` keys, values and header values are replaced by
//! their sizes, so the log is safe to ship to a SIEM.

use std::fs::{File, OpenOptions};
use std::io::Write;
use std::path::{Path, PathBuf};
use std::sync::Mutex;

use anyhow::{Context, Result};
use serde_json::{Value, json};

pub struct Audit {
    path: PathBuf,
    // Limit: one write(2) per call under a mutex, no fsync; batch or fsync if a crash must never
    // lose the last entries.
    file: Mutex<File>,
}

impl Audit {
    pub fn open(path: &Path) -> Result<Audit> {
        let mut o = OpenOptions::new();
        o.create(true).append(true);
        #[cfg(unix)]
        std::os::unix::fs::OpenOptionsExt::mode(&mut o, 0o600);
        let file = o.open(path).with_context(|| format!("open MCP audit log {}", path.display()))?;
        Ok(Audit { path: path.to_path_buf(), file: Mutex::new(file) })
    }

    pub fn path(&self) -> &Path {
        &self.path
    }

    /// Append one entry. The line goes out in a single write, so concurrent calls never interleave.
    pub fn write(&self, entry: &Value) -> std::io::Result<()> {
        let mut line = entry.to_string();
        line.push('\n');
        self.file.lock().unwrap_or_else(|e| e.into_inner()).write_all(line.as_bytes())
    }
}

/// Tool arguments as logged: record data replaced by its size.
pub fn redact(tool: &str, mut args: Value) -> Value {
    if tool == "produce"
        && let Some(m) = args.as_object_mut()
    {
        for k in ["key", "value"] {
            if let Some(v) = m.get_mut(k)
                && let Some(s) = v.as_str()
            {
                *v = json!({"bytes": s.len()});
            }
        }
        if let Some(Value::Object(h)) = m.get_mut("headers") {
            for v in h.values_mut() {
                *v = json!({"bytes": v.as_str().map_or(0, str::len)});
            }
        }
    }
    args
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn produce_data_is_redacted() {
        let a =
            json!({"topic": "t", "key": "k1", "value": "secret card 4111", "headers": {"h": "abc"}, "partition": 0});
        let r = redact("produce", a);
        assert_eq!(
            r,
            json!({"topic": "t", "key": {"bytes": 2}, "value": {"bytes": 16}, "headers": {"h": {"bytes": 3}}, "partition": 0})
        );
        assert!(!r.to_string().contains("secret"));
        // Other tools are logged as given; a null value stays null.
        assert_eq!(redact("search_messages", json!({"text": "x"})), json!({"text": "x"}));
        assert_eq!(redact("produce", json!({"topic": "t", "value": null})), json!({"topic": "t", "value": null}));
    }

    #[test]
    fn lines_append_and_file_is_private() {
        let dir = std::env::temp_dir().join(format!("vayu-audit-{}", std::process::id()));
        std::fs::create_dir_all(&dir).unwrap();
        let p = dir.join("a.log");
        let _ = std::fs::remove_file(&p);
        let a = Audit::open(&p).unwrap();
        a.write(&json!({"n": 1})).unwrap();
        drop(a);
        Audit::open(&p).unwrap().write(&json!({"n": 2})).unwrap();
        assert_eq!(std::fs::read_to_string(&p).unwrap(), "{\"n\":1}\n{\"n\":2}\n");
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            assert_eq!(std::fs::metadata(&p).unwrap().permissions().mode() & 0o777, 0o600);
        }
        std::fs::remove_dir_all(&dir).unwrap();
    }
}
