// SPDX-License-Identifier: AGPL-3.0-only
// Copyright (c) 2026 Cubiconix Technologies Private Limited

//! Built-in Schema Registry for Avro, Protobuf and JSON Schema. REST follows the public Confluent reference
//! <https://docs.confluent.io/platform/current/schema-registry/develop/api.html>.
//! Record formats and semantics follow Karapace core/schema_reader.py, api/controller.py
//! and core/compatibility/schema_compatibility.py. Like Redpanda's pandaproxy/schema_registry/README.md,
//! each node lazily projects one compacted partition. Our serialization point is the
//! partition's append lock (schedule.rs), so losing proposals never enter the log.
//!
//! Every request reads the leader's committed end. An append must match that exact
//! offset and topic incarnation, pass the quorum epoch fence and reach acks=all.
// Limit: one request at a time per node after body collection. No disk snapshot.

mod api;
mod avro;
mod json;
mod protobuf;
mod store;
#[cfg(test)]
mod tests;
mod wire;

use std::convert::Infallible;
use std::net::IpAddr;
use std::sync::{Arc, OnceLock, atomic::Ordering::Relaxed};
use std::time::Duration;

use anyhow::Context;
use bytes::Bytes;
use http_body_util::{BodyExt, Full, Limited};
use hyper::{Request, Response, StatusCode, body::Incoming, header};
use hyper_util::rt::{TokioExecutor, TokioIo};
use hyper_util::server::conn::auto::Builder;
use serde_json::json;
use tokio::sync::Mutex;
use uuid::Uuid;

use crate::{auth::Security, client, console, metrics, schedule, server::Broker};

pub(crate) const TOPIC: &str = "_schemas";
const MAX_BODY: usize = 16 << 20;
const CONTENT_TYPE: &str = "application/vnd.schemaregistry.v1+json";
const ATTEMPTS: usize = 128;

#[derive(Debug)]
pub(crate) struct Error {
    pub code: u16,
    pub message: String,
}
type Result<T> = std::result::Result<T, Error>;

impl Error {
    fn new(code: u16, message: impl ToString) -> Self {
        Self { code, message: message.to_string() }
    }

    fn invalid(message: impl ToString) -> Self {
        Self::new(42201, message)
    }

    fn store(message: impl ToString) -> Self {
        Self::new(50001, message)
    }

    fn timeout() -> Self {
        Self::new(50002, "Timed out waiting for the _schemas partition leader")
    }

    fn response(self) -> Response<Full<Bytes>> {
        let status = if self.code >= 10000 { self.code / 100 } else { self.code };
        let mut response =
            Response::new(Full::new(json!({"error_code":self.code,"message":self.message}).to_string().into()));
        *response.status_mut() = StatusCode::from_u16(status).unwrap_or(StatusCode::INTERNAL_SERVER_ERROR);
        if status == 401 {
            response
                .headers_mut()
                .insert(header::WWW_AUTHENTICATE, header::HeaderValue::from_static("Basic realm=\"Schema Registry\""));
        }
        response
    }
}

#[derive(Default)]
struct Replica {
    id: Uuid,
    next: i64,
    db: store::Store,
}

impl Replica {
    fn metrics(&self) {
        metrics::REGISTRY_SCHEMAS.store(self.db.ids.len() as u64, Relaxed);
        metrics::REGISTRY_SUBJECTS.store(self.db.live_subjects() as u64, Relaxed);
    }

    async fn catch_up(&mut self, b: &Broker) -> Result<()> {
        let Some((id, 1)) = schedule::target_info(b, TOPIC) else {
            return Err(Error::store("_schemas requires one partition"));
        };
        let (start, end) = schedule::bounds(b, TOPIC, 0).await.map_err(Error::store)?;
        if self.id != id || self.next < start {
            *self = Self { id, next: start, ..Default::default() };
            self.metrics();
        }
        if end < self.next {
            return Err(Error::store("_schemas high watermark behind committed state"));
        }
        while self.next < end {
            let bytes = schedule::read_batches(b, TOPIC, 0, self.next, 4 << 20, 0).await.map_err(Error::store)?;
            // Compaction can keep an empty batch for producer state. Advance by
            // its last offset, never skip the rest of the partition on an empty decode.
            let (records, next) = client::decode_with_end(bytes).map_err(Error::store)?;
            for r in records {
                if r.offset >= self.next && r.offset < end {
                    self.db.replay(r.offset, r.key, r.value.as_deref());
                }
            }
            self.next = next.unwrap_or(end).min(end);
            self.metrics();
        }
        if schedule::target_info(b, TOPIC) != Some((id, 1)) {
            self.id = Uuid::nil();
            return Err(Error::store("_schemas changed during replay"));
        }
        Ok(())
    }

    async fn execute(&mut self, b: &Broker, request: &api::Request) -> Result<String> {
        for attempt in 0..ATTEMPTS {
            if attempt != 0 {
                tokio::time::sleep(Duration::from_millis(5 * attempt.min(20) as u64)).await;
            }
            if let Err(e) = self.catch_up(b).await {
                if b.cluster.is_none() {
                    return Err(e);
                }
                tracing::debug!("_schemas catch-up: {}", e.message);
                continue;
            }
            let plan = request.plan(&self.db)?;
            if plan.changes.is_empty() {
                return Ok(plan.body);
            }
            let records = plan.changes.iter().map(|r| (Some(r.key.clone()), r.value.clone()));
            let batch = client::encode_batch(records, client::now_ms()).map_err(Error::store)?;
            match schedule::compare_append(b, (TOPIC, 0, Some(self.id)), self.next, &batch, None).await {
                Ok(0) => {
                    for change in plan.changes {
                        self.db.apply(change.key, change.value.as_deref())?;
                        self.next += 1;
                    }
                    self.metrics();
                    return Ok(plan.body);
                }
                // Fenced/mismatched end, moving leader, request timeout or insufficient ISR.
                Ok(3 | 6 | 7 | 19 | 20 | 74 | 75) => continue,
                Ok(code) => return Err(Error::store(format!("_schemas append error {code}"))),
                Err(e) => tracing::debug!("_schemas append: {e:#}"),
            }
        }
        Err(Error::timeout())
    }
}

struct Registry {
    broker: Arc<Broker>,
    security: Arc<Security>,
    public: bool,
    replica: Mutex<Replica>,
}

impl Registry {
    async fn handle(&self, req: Request<Incoming>, ip: IpAddr) -> Result<String> {
        let (parts, body) = req.into_parts();
        let host = parts
            .headers
            .get(header::HOST)
            .and_then(|v| v.to_str().ok())
            .or_else(|| parts.uri.authority().map(|a| a.as_str()))
            .unwrap_or("");
        let origin = parts.headers.get(header::ORIGIN).map(|v| v.to_str().unwrap_or("invalid"));
        if (!self.public && !console::host_ok(host)) || !console::origin_ok(origin, host, self.public) {
            return Err(Error::new(403, "Host or origin not allowed"));
        }
        if (self.public || self.security.has_users())
            && console::basic_login(&parts.headers, ip, &self.security).await.is_none()
        {
            return Err(Error::new(401, "HTTP Basic login required"));
        }
        if parts
            .headers
            .get(header::CONTENT_LENGTH)
            .and_then(|v| v.to_str().ok())
            .and_then(|v| v.parse::<u64>().ok())
            .is_some_and(|len| len > MAX_BODY as u64)
        {
            return Err(Error::new(413, "Request exceeds 16 MiB"));
        }
        let bytes = Limited::new(body, MAX_BODY)
            .collect()
            .await
            .map_err(|_| Error::new(413, "Request exceeds 16 MiB"))?
            .to_bytes();
        let request = api::Request::new(parts.method, &parts.uri, &bytes)?;
        tokio::time::timeout(Duration::from_secs(30), async {
            self.replica.lock().await.execute(&self.broker, &request).await
        })
        .await
        .map_err(|_| Error::timeout())?
    }

    async fn respond(&self, req: Request<Incoming>, ip: IpAddr) -> Response<Full<Bytes>> {
        let mut response = match self.handle(req, ip).await {
            Ok(body) => Response::new(Full::new(body.into())),
            Err(error) => {
                metrics::add(&metrics::REGISTRY_ERRORS, 1);
                error.response()
            }
        };
        response.headers_mut().insert(header::CONTENT_TYPE, header::HeaderValue::from_static(CONTENT_TYPE));
        response
    }
}

/// The registry `serve` runs, for the HTTP proxy and the console (embedded formats).
static RUNNING: OnceLock<Arc<Registry>> = OnceLock::new();

fn running() -> Result<&'static Arc<Registry>> {
    RUNNING
        .get()
        .ok_or_else(|| Error::new(40801, "The Schema Registry is off: start the broker with --schema-registry"))
}

/// Registers `schema` (type AVRO, PROTOBUF or JSON) under `subject` like POST
/// /subjects/{subject}/versions, or finds it if it is there; returns its id.
pub(crate) async fn register(subject: &str, kind: &str, schema: &str) -> Result<i32> {
    let r = running()?;
    let uri: hyper::Uri = format!(
        "/subjects/{}/versions",
        percent_encoding::utf8_percent_encode(subject, percent_encoding::NON_ALPHANUMERIC)
    )
    .parse()
    .map_err(Error::invalid)?;
    let body = json!({"schema": schema, "schemaType": kind}).to_string();
    let request = api::Request::new(hyper::Method::POST, &uri, body.as_bytes())?;
    let reply = tokio::time::timeout(Duration::from_secs(30), async {
        r.replica.lock().await.execute(&r.broker, &request).await
    })
    .await
    .map_err(|_| Error::timeout())??;
    serde_json::from_str::<serde_json::Value>(&reply)
        .ok()
        .and_then(|v| v["id"].as_i64())
        .and_then(|id| i32::try_from(id).ok())
        .ok_or_else(|| Error::store("no id in the registry reply"))
}

/// Runs `f` on schema `id` (parsed, with a subject and version holding it and its type),
/// after catching up with _schemas.
async fn with_schema<T>(
    id: i32,
    f: impl FnOnce(&store::Parsed, &str, i32, &str) -> std::result::Result<T, String>,
) -> Result<T> {
    let r = running()?;
    let mut replica = r.replica.lock().await;
    if let Err(e) = replica.catch_up(&r.broker).await {
        tracing::debug!("_schemas catch-up: {}", e.message);
    }
    let db = &replica.db;
    let (subject, version) = db
        .ids
        .get(&id)
        .and_then(|s| s.iter().next())
        .ok_or_else(|| Error::new(40403, format!("Schema {id} not found")))?;
    let entry = &db.subjects[subject][version];
    f(entry.parsed(db)?, subject, *version, &entry.doc.kind).map_err(|e| Error::new(42205, e))
}

/// `value` as record bytes under schema `id` (Confluent wire format).
pub(crate) async fn encode(id: i32, value: &serde_json::Value) -> Result<Vec<u8>> {
    with_schema(id, |p, _, _, _| wire::encode(id, p, value)).await
}

/// A wire-format record as JSON (Avro, Protobuf or JSON Schema, by its schema id).
pub(crate) async fn decode(bytes: &[u8]) -> Result<serde_json::Value> {
    Ok(describe(bytes).await?.0)
}

/// `decode`, plus the schema it used: {"id", "subject", "version", "type"}.
pub(crate) async fn describe(bytes: &[u8]) -> Result<(serde_json::Value, serde_json::Value)> {
    let (id, payload) = wire::header(bytes).ok_or_else(|| Error::new(42205, "not in the schema wire format"))?;
    with_schema(id, |p, subject, version, kind| {
        let schema = json!({"id": id, "subject": subject, "version": version, "type": kind});
        wire::decode(p, payload).map(|v| (v, schema))
    })
    .await
}

/// The REST API for the console: the same routes, validation and writes as over HTTP. Returns
/// the HTTP status and the JSON body.
pub(crate) async fn call(method: hyper::Method, uri: &hyper::Uri, body: &[u8]) -> (u16, String) {
    let run = async {
        let r = running()?;
        let request = api::Request::new(method, uri, body)?;
        tokio::time::timeout(Duration::from_secs(30), async {
            r.replica.lock().await.execute(&r.broker, &request).await
        })
        .await
        .map_err(|_| Error::timeout())?
    };
    match run.await {
        Ok(body) => (200, body),
        Err(e) => {
            // 40801 here means no registry on this node.
            let status = match e.code {
                40801 => 404,
                c if c >= 10000 => c / 100,
                c => c,
            };
            (status, json!({"error_code": e.code, "message": e.message}).to_string())
        }
    }
}

async fn initialize(b: &Broker) -> anyhow::Result<Replica> {
    // Leave room for the key and envelope even at the REST body limit.
    let configs =
        [("cleanup.policy".to_string(), "compact".to_string()), ("max.message.bytes".into(), (32 << 20).to_string())];
    if let Some(c) = &b.cluster {
        while c.topic_info(TOPIC).is_none() {
            let (voters, learners) = c.members();
            let rf = (voters.len() + learners.len()).min(3);
            if rf > 0
                && c.meta().eligible().len() >= rf
                && let Err((code, message)) = c.create_topic(TOPIC, 1, rf as i32, configs.clone().into()).await
                && code != 36
            {
                tracing::debug!("creating _schemas: {message} ({code})");
            }
            tokio::time::sleep(Duration::from_millis(200)).await;
        }
        anyhow::ensure!(
            c.topic_overrides(TOPIC).and_then(|m| m.get("cleanup.policy").cloned()).as_deref() == Some("compact"),
            "_schemas needs cleanup.policy=compact"
        );
    } else if b.store.topic(TOPIC).is_none() {
        b.store.create_topic_with_configs(TOPIC, 1, &configs)?;
    } else {
        anyhow::ensure!(
            b.store
                .topic_configs(TOPIC)
                .unwrap_or_default()
                .iter()
                .any(|(k, v, _)| k == "cleanup.policy" && v == "compact"),
            "_schemas needs cleanup.policy=compact"
        );
    }
    anyhow::ensure!(matches!(schedule::target_info(b, TOPIC), Some((_, 1))), "_schemas requires one partition");
    let mut replica = Replica::default();
    if let Err(e) = replica.catch_up(b).await {
        tracing::warn!("_schemas initial replay: {}, retrying on request", e.message);
    }
    Ok(replica)
}

pub async fn serve(
    broker: Arc<Broker>,
    addr: &str,
    security: Arc<Security>,
    tls: Option<Arc<rustls::ServerConfig>>,
) -> anyhow::Result<()> {
    let listener =
        tokio::net::TcpListener::bind(addr).await.with_context(|| format!("schema registry listen on {addr}"))?;
    let public = !listener.local_addr()?.ip().is_loopback();
    anyhow::ensure!(!public || tls.is_some(), "a non-loopback schema registry needs --ssl-cert and --ssl-key");
    let acceptor = tls.map(tokio_rustls::TlsAcceptor::from);
    let replica = Mutex::new(initialize(&broker).await?);
    let registry = Arc::new(Registry { broker, security, public, replica });
    let _ = RUNNING.set(registry.clone());
    loop {
        let (socket, peer) = listener.accept().await?;
        let (registry, acceptor) = (registry.clone(), acceptor.clone());
        tokio::spawn(async move {
            let service = hyper::service::service_fn(move |req| {
                let registry = registry.clone();
                async move { Ok::<_, Infallible>(registry.respond(req, peer.ip()).await) }
            });
            let server = Builder::new(TokioExecutor::new());
            if let Some(acceptor) = acceptor {
                if let Ok(Ok(tls)) = tokio::time::timeout(Duration::from_secs(10), acceptor.accept(socket)).await {
                    let _ = server.serve_connection(TokioIo::new(tls), service).await;
                }
            } else {
                let _ = server.serve_connection(TokioIo::new(socket), service).await;
            }
        });
    }
}
