// SPDX-License-Identifier: AGPL-3.0-only
// Copyright (c) 2026 Cubiconix Technologies Private Limited

//! Best-effort audit events. Like Kafka's StandardAuthorizerData audit log, reporting a
//! decision cannot change it. AuditSink is the enterprise seam. Community uses a file
//! or the internal topic. With neither configured there is no queue or worker.

use std::fs::{File, OpenOptions};
use std::io::Write;
use std::path::Path;
use std::sync::Arc;
use std::sync::atomic::{AtomicI64, Ordering::Relaxed};
use std::time::Duration;

use anyhow::{Context, Result, ensure};
use serde::Serialize;
use tokio::sync::mpsc;

use crate::cluster::rpc;
use crate::server::Broker;
use crate::{client, metrics};

pub const TOPIC: &str = "__vayu_audit";
const TIMEOUT: Duration = Duration::from_secs(10);
const CAPACITY: usize = 1024;
// Limit: one uncompressed record per event. Keep internal RPCs within a normal batch.
const MAX_TOPIC_EVENT: usize = 1 << 20;

#[derive(Serialize)]
pub struct AuditEvent {
    pub ts_ms: i64,
    pub principal: String,
    pub client_address: String,
    pub action: &'static str,
    pub resource: String,
    pub outcome: &'static str,
    pub reason: &'static str,
    #[serde(flatten)]
    mcp: Option<ToolCall>,
}

/// Keep the fields read by existing MCP audit consumers.
#[derive(Serialize)]
pub struct ToolCall {
    pub transport: &'static str,
    pub tool: &'static str,
    pub args: serde_json::Value,
    pub ok: bool,
    pub error: Option<String>,
    pub ms: u64,
    pub result_bytes: usize,
}

/// Called in order on a dedicated thread, never on a request task.
pub trait AuditSink: Send + 'static {
    fn write(&mut self, event: &AuditEvent) -> Result<()>;
}

pub struct Audit {
    tx: mpsc::Sender<AuditEvent>,
    worker: std::thread::JoinHandle<()>,
}

fn dropped(principal: &str, reason: &str) {
    static NEXT_LOG: AtomicI64 = AtomicI64::new(0);
    let count = metrics::AUDIT_EVENTS_DROPPED_TOTAL.fetch_add(1, Relaxed) + 1;
    let now = client::now_ms();
    if NEXT_LOG.try_update(Relaxed, Relaxed, |t| (now >= t).then_some(now + 60_000)).is_ok() {
        // stderr itself can stall. Keep the warning off the request task too.
        let (principal, reason) = (principal.to_owned(), reason.to_owned());
        let log = move || tracing::warn!(?principal, %reason, count, "dropped audit event");
        match tokio::runtime::Handle::try_current() {
            Ok(rt) => {
                rt.spawn_blocking(log);
            }
            Err(_) => log(), // already on the writer thread
        }
    }
}

impl Audit {
    pub fn start(mut sink: impl AuditSink, capacity: usize) -> Result<Self> {
        ensure!(capacity > 0 && capacity <= tokio::sync::Semaphore::MAX_PERMITS, "invalid audit queue capacity");
        let (tx, mut rx) = mpsc::channel::<AuditEvent>(capacity);
        let worker = std::thread::Builder::new().name("audit".into()).spawn(move || {
            while let Some(event) = rx.blocking_recv() {
                if let Err(e) = sink.write(&event) {
                    dropped(&event.principal, &format!("{e:#}"));
                }
            }
        })?;
        Ok(Self { tx, worker })
    }

    pub fn file(path: &Path) -> Result<Self> {
        let mut o = OpenOptions::new();
        o.create(true).append(true);
        #[cfg(unix)]
        std::os::unix::fs::OpenOptionsExt::mode(&mut o, 0o600);
        let file = o.open(path).with_context(|| format!("open audit log {}", path.display()))?;
        Self::start(file, CAPACITY)
    }

    pub fn topic(broker: Arc<Broker>) -> Result<Self> {
        Self::start(Topic { broker, runtime: tokio::runtime::Handle::current() }, CAPACITY)
    }

    /// Only for process shutdown (stdio) and tests. Dropping a request handle never joins.
    pub fn finish(self) {
        drop(self.tx);
        let _ = self.worker.join();
    }

    pub fn emit(
        &self,
        principal: &str,
        host: &str,
        action: &'static str,
        resource: &str,
        outcome: &'static str,
        reason: &'static str,
    ) {
        self.enqueue(principal, || AuditEvent {
            ts_ms: client::now_ms(),
            principal: principal.into(),
            client_address: host.into(),
            action,
            resource: resource.into(),
            outcome,
            reason,
            mcp: None,
        });
    }

    pub fn tool(&self, principal: &str, host: &str, call: ToolCall) {
        self.enqueue(principal, || AuditEvent {
            ts_ms: client::now_ms(),
            principal: principal.into(),
            client_address: host.into(),
            action: call.tool,
            resource: call.args["group"]
                .as_str()
                .or_else(|| call.args["topic"].as_str())
                .unwrap_or("kafka-cluster")
                .into(),
            outcome: if call.ok { "success" } else { "failure" },
            reason: "mcp",
            mcp: Some(call),
        });
    }

    fn enqueue(&self, principal: &str, event: impl FnOnce() -> AuditEvent) {
        match self.tx.try_reserve() {
            Ok(slot) => slot.send(event()),
            Err(e) => dropped(principal, &e.to_string()),
        }
    }
}

impl AuditSink for File {
    fn write(&mut self, event: &AuditEvent) -> Result<()> {
        // Limit: one append per line, no fsync. A crash can lose the tail and queued events.
        let mut line = serde_json::to_vec(event)?;
        line.push(b'\n');
        self.write_all(&line).context("append audit log")
    }
}

struct Topic {
    broker: Arc<Broker>,
    runtime: tokio::runtime::Handle,
}

impl AuditSink for Topic {
    fn write(&mut self, event: &AuditEvent) -> Result<()> {
        let value = serde_json::to_vec(event)?;
        ensure!(value.len() <= MAX_TOPIC_EVENT, "{TOPIC}-0 audit event exceeds 1 MiB");
        self.runtime.block_on(self.send(value)).with_context(|| format!("append {TOPIC}-0"))
    }
}

impl Topic {
    // Like Kafka's internal writers, go straight to the leader. A SASL client here
    // would audit its own logins. Resolve the leader anew after every failover.
    async fn send(&self, value: Vec<u8>) -> Result<()> {
        const TOPIC_ALREADY_EXISTS: i16 = 36;
        let b = &self.broker;
        if let Some(c) = &b.cluster {
            if c.topic_info(TOPIC).is_none() {
                match c.create_topic(TOPIC, 1, c.default_rf, Default::default()).await {
                    Ok(()) => {}
                    Err((TOPIC_ALREADY_EXISTS, _)) => c.wait_for(|m| m.topics.contains_key(TOPIC)).await,
                    Err((code, msg)) => anyhow::bail!("{msg} ({code})"),
                }
            }
            let (_, node, _) = c.partition_leader(TOPIC, 0).context("no leader")?;
            if node != b.node_id {
                let addr = c.addr_of(node).context("no address for leader")?;
                rpc::Conn::new(addr).call(rpc::AUDIT, &value, TIMEOUT).await?;
                return Ok(());
            }
        } else if b.store.topic(TOPIC).is_none() {
            b.store.create_topic(TOPIC, 1)?;
        }
        append(b, value).await
    }
}

/// A peer sends JSON, never a prebuilt RecordBatch or an arbitrary destination.
pub async fn receive(b: &Broker, value: Vec<u8>) -> Result<()> {
    ensure!(value.len() <= MAX_TOPIC_EVENT, "{TOPIC}-0 audit event exceeds 1 MiB");
    serde_json::from_slice::<serde_json::Map<String, serde_json::Value>>(&value).context("invalid audit event")?;
    append(b, value).await
}

pub async fn append(b: &Broker, value: Vec<u8>) -> Result<()> {
    ensure!(b.store.audit_topic, "{TOPIC} disabled");
    // Raft metadata precedes replica creation. Wait for reconcile's set_replica_state
    // notification on the writer only. Never retry an ambiguous append.
    tokio::time::timeout(Duration::from_secs(2), async {
        loop {
            let changed = b.store.appended().notified();
            if b.store.topic(TOPIC).is_some()
                && !matches!(b.store.replica_role(TOPIC, 0), Some((crate::data::Role::Offline, _)))
            {
                break;
            }
            changed.await;
        }
    })
    .await
    .context("waiting for __vayu_audit-0 replica")?;
    let batch = client::encode_batch([(None, Some(value.into()))], client::now_ms())?;
    let code = b.store.append_replicated(TOPIC, 0, &batch, TIMEOUT).await;
    ensure!(code == 0, "{TOPIC}-0 append error {code}");
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::mpsc::{Receiver, Sender, channel};

    fn emit(audit: &Audit, resource: &str) {
        audit.emit("User:alice", "::1", "create_topic", resource, "success", "applied");
    }

    #[test]
    fn audit_file_appends_after_restart() {
        let dir = std::env::temp_dir().join(format!("vayu-audit-{}", uuid::Uuid::new_v4()));
        let p = dir.join("a.log");
        assert!(Audit::file(&p).is_err());
        std::fs::create_dir(&dir).unwrap();
        Audit::file(&p).unwrap().finish();
        assert_eq!(std::fs::metadata(&p).unwrap().len(), 0);
        let names = ["one\ntwo", "three"];
        for name in names {
            let audit = Audit::file(&p).unwrap();
            emit(&audit, name);
            audit.finish();
        }
        let lines = std::fs::read_to_string(&p).unwrap();
        assert!(lines.ends_with('\n'));
        assert_eq!(lines.lines().count(), 2);
        for (line, name) in lines.lines().zip(names) {
            let event: serde_json::Value = serde_json::from_str(line).unwrap();
            assert_eq!(event["resource"], name);
            assert_eq!(event["client_address"], "::1");
            assert!(event.get("args").is_none());
        }
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            assert_eq!(std::fs::metadata(&p).unwrap().permissions().mode() & 0o777, 0o600);
        }
        std::fs::remove_dir_all(dir).unwrap();
    }

    #[test]
    fn audit_stalled_sink_drops_and_resumes_after_error() {
        struct Stalled(Sender<String>, Receiver<()>);
        impl AuditSink for Stalled {
            fn write(&mut self, event: &AuditEvent) -> Result<()> {
                self.0.send(event.resource.clone()).unwrap();
                if event.resource == "first" {
                    self.1.recv_timeout(Duration::from_secs(5)).unwrap();
                    anyhow::bail!("disk full");
                }
                Ok(())
            }
        }
        assert!(Audit::start(Stalled(channel().0, channel().1), 0).is_err());
        let (tx, rx) = channel();
        let (release, gate) = channel();
        let audit = Audit::start(Stalled(tx, gate), 1).unwrap();
        let before = metrics::AUDIT_EVENTS_DROPPED_TOTAL.load(Relaxed);
        emit(&audit, "first");
        assert_eq!(rx.recv_timeout(Duration::from_secs(2)).unwrap(), "first");
        emit(&audit, "queued");
        emit(&audit, "overflow");
        assert!(metrics::AUDIT_EVENTS_DROPPED_TOTAL.load(Relaxed) > before);
        release.send(()).unwrap();
        audit.finish();
        assert_eq!(rx.into_iter().collect::<Vec<_>>(), ["queued"]);
        assert!(metrics::AUDIT_EVENTS_DROPPED_TOTAL.load(Relaxed) >= before + 2);
    }
}
