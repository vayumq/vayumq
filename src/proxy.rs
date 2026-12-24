// SPDX-License-Identifier: AGPL-3.0-only
// Copyright (c) 2026 Cubiconix Technologies Private Limited

//! Built-in HTTP Proxy: produce, consume and read metadata over HTTP with the REST Proxy v2 API
//! (routes, JSON bodies and error codes as in Karapace kafka_rest_apis/__init__.py and
//! consumer_manager.py, Apache-2.0). Each request runs on this node's own Kafka request handler as
//! the logged-in user (HTTP Basic, the SASL users), so ACLs, quotas and audit apply exactly as for
//! a Kafka client; other nodes are reached over the internal port like the console does.
//! Consumer instances are members of real consumer groups (the KIP-848 protocol, assignment
//! by the coordinator) and show up in `kafka-consumer-groups.sh` like any other consumer.
// Limit: one Kafka connection per user and node; requests from one user to one node queue on it.

mod consumer;

use std::collections::{BTreeMap, HashMap};
use std::convert::Infallible;
use std::net::IpAddr;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use anyhow::Context;
use base64::{Engine, engine::general_purpose::STANDARD as B64};
use bytes::Bytes;
use http_body_util::{BodyExt, Full, Limited};
use hyper::{Method, Request, Response, StatusCode, body::Incoming, header};
use hyper_util::rt::{TokioExecutor, TokioIo};
use hyper_util::server::conn::auto::Builder;
use kafka_protocol::messages::*;
use kafka_protocol::protocol::StrBytes;
use serde_json::{Value, json};
use tokio::io::{AsyncReadExt, AsyncWriteExt};

use crate::auth::Security;
use crate::client::{self, Conn, Headers};
use crate::{console, metrics, registry, server::Broker};

const MAX_BODY: usize = 16 << 20;
const CONTENT_TYPE: &str = "application/vnd.kafka.v2+json";
const CALL_TIMEOUT: Duration = Duration::from_secs(40);
/// Largest produce batch, well under the default max.message.bytes (1 MiB).
const BATCH: usize = 512 << 10;

/// An HTTP error: status, REST Proxy error code and message.
#[derive(Debug)]
pub(crate) struct Error {
    status: u16,
    code: i32,
    message: String,
}

type Result<T> = std::result::Result<T, Error>;

impl Error {
    fn new(status: u16, code: i32, message: impl ToString) -> Self {
        Self { status, code, message: message.to_string() }
    }
    fn not_found(code: i32, message: impl ToString) -> Self {
        Self::new(404, code, message)
    }
    fn unprocessable(message: impl ToString) -> Self {
        Self::new(422, 422, message)
    }
    fn conflict(message: impl ToString) -> Self {
        Self::new(409, 40903, message)
    }
    fn internal(message: impl ToString) -> Self {
        Self::new(500, 50001, message)
    }
    fn forbidden() -> Self {
        Self::new(403, 403, "Forbidden")
    }
    fn topic(t: &str) -> Self {
        Self::not_found(40401, format!("Topic {t} not found"))
    }
}

/// Broker errors: authorization becomes 403, the rest 500 with the broker's message.
impl From<anyhow::Error> for Error {
    fn from(e: anyhow::Error) -> Self {
        match client::error_code(&e) {
            Some(29 | 30) => Error::forbidden(),
            Some(3) => Error::not_found(40403, "Unknown topic or partition"),
            _ => Error::internal(format!("{e:#}")),
        }
    }
}

impl From<registry::Error> for Error {
    fn from(e: registry::Error) -> Self {
        let status = if e.code >= 10000 { e.code / 100 } else { e.code };
        let code = if e.code == 40403 { 40801 } else { i32::from(e.code) };
        Error::new(if status == 404 { 408 } else { status }, code, e.message)
    }
}

/// Embedded format of keys and values (the `vnd.kafka.<format>.v2+json` media type).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Format {
    Binary,
    Json,
    Avro,
    Protobuf,
    JsonSchema,
}

impl Format {
    fn parse(s: &str) -> Option<Self> {
        Some(match s {
            "binary" => Self::Binary,
            "json" => Self::Json,
            "avro" => Self::Avro,
            "protobuf" => Self::Protobuf,
            "jsonschema" => Self::JsonSchema,
            _ => return None,
        })
    }

    /// From a Content-Type or Accept value; Ok(None) = no embedded format named.
    fn from_media(v: &str) -> std::result::Result<Option<Self>, ()> {
        for t in v.split(',') {
            let t = t.split(';').next().unwrap_or("").trim().to_ascii_lowercase();
            if matches!(t.as_str(), "application/json" | "application/octet-stream" | "*/*" | "application/*") {
                return Ok(None);
            }
            if let Some(rest) = t.strip_prefix("application/vnd.kafka").and_then(|r| r.strip_suffix("+json")) {
                let rest = rest.strip_suffix(".v2").or_else(|| rest.strip_suffix(".v1")).unwrap_or(rest);
                match rest.strip_prefix('.') {
                    None if rest.is_empty() => return Ok(None),
                    Some(f) => match Self::parse(f) {
                        Some(f) => return Ok(Some(f)),
                        None => continue,
                    },
                    None => continue,
                }
            }
        }
        Err(())
    }

    /// The registry schema type; None for binary and json.
    fn schema_type(self) -> Option<&'static str> {
        match self {
            Self::Avro => Some("AVRO"),
            Self::Protobuf => Some("PROTOBUF"),
            Self::JsonSchema => Some("JSON"),
            _ => None,
        }
    }

    /// One key or value as record bytes; `schema_id` for the registry formats.
    async fn encode(self, v: &Value, schema_id: Option<i32>) -> Result<Option<Bytes>> {
        if v.is_null() {
            return Ok(None);
        }
        Ok(Some(match (self, schema_id) {
            (Self::Binary, _) => {
                let s = v.as_str().ok_or_else(|| Error::new(400, 400, format!("data={v} is not a base64 string.")))?;
                B64.decode(s).map_err(|_| Error::new(400, 400, format!("data={v} is not a base64 string.")))?.into()
            }
            (Self::Json, _) => v.to_string().into(),
            (_, Some(id)) => registry::encode(id, v).await?.into(),
            (_, None) => return Err(Error::internal("no schema id")),
        }))
    }

    /// Record bytes as JSON. A key that does not decode falls back to base64 (Karapace).
    async fn decode(self, b: Option<&Bytes>, key: bool) -> Result<Value> {
        let Some(b) = b.filter(|b| !b.is_empty()) else { return Ok(Value::Null) };
        let what = if key { "key" } else { "value" };
        let bad = |e: String| Error::unprocessable(format!("{what} deserialization error for format {self:?}: {e}"));
        match self {
            Self::Binary => Ok(json!(B64.encode(b))),
            Self::Json => serde_json::from_slice(b).map_err(|e| bad(e.to_string())),
            _ => match registry::decode(b).await {
                Ok(v) => Ok(v),
                Err(_) if key && self != Self::JsonSchema => Ok(json!(B64.encode(b))),
                Err(e) => Err(bad(e.message)),
            },
        }
    }
}

/// A Kafka client of this node's own request handler, as one principal.
pub(crate) struct Kafka {
    b: Arc<Broker>,
    sec: Arc<Security>,
    principal: String,
    ip: IpAddr,
    slots: Mutex<HashMap<i32, Arc<tokio::sync::Mutex<Option<Conn>>>>>,
}

impl Kafka {
    fn me(&self) -> i32 {
        self.b.cluster.as_ref().map_or(self.b.node_id, |c| c.me)
    }

    async fn connect(&self, node: i32) -> anyhow::Result<Conn> {
        if let Some(c) = &self.b.cluster
            && node != c.me
        {
            return crate::cluster::forward_conn(c, node, &self.principal, Some(self.ip)).await;
        }
        // This node: frames go straight to the request handler, no socket and no login.
        let (ours, theirs) = tokio::io::duplex(1 << 16);
        let (mut rd, mut wr) = tokio::io::split(ours);
        let b = self.b.clone();
        let sess = crate::auth::Session::new(self.sec.clone(), self.principal.clone(), self.ip, b.port, false);
        let id = crate::share::next_conn_id();
        tokio::spawn(async move {
            loop {
                let Ok(len) = rd.read_u32().await else { return };
                let mut frame = vec![0; len as usize];
                if rd.read_exact(&mut frame).await.is_err() {
                    return;
                }
                let Ok(reply) = crate::server::handle(&b, &sess, id, frame.into()).await else { return };
                let Ok(bytes) = reply.await.and_then(|f| f.forwarded(&b)) else { return };
                if wr.write_all(&bytes).await.is_err() || wr.flush().await.is_err() {
                    return;
                }
            }
        });
        let (crd, cwr) = tokio::io::split(theirs);
        Conn::over(Box::new(crd), Box::new(cwr), &client::Security::default(), "this node").await
    }

    /// One request to `node`.
    pub(crate) async fn call<R: kafka_protocol::protocol::Request + Send>(
        &self,
        node: i32,
        req: R,
    ) -> anyhow::Result<R::Response> {
        self.conn(node, async |c| c.call(req).await).await
    }

    /// One request built for the version `node` speaks (fields differ between versions).
    pub(crate) async fn call_v<R: kafka_protocol::protocol::Request + Send>(
        &self,
        node: i32,
        mk: impl FnOnce(i16) -> R + Send,
    ) -> anyhow::Result<R::Response> {
        self.conn(node, async |c| {
            let v = c.version::<R>().ok_or_else(|| anyhow::anyhow!("the broker does not support API {}", R::KEY))?;
            c.call(mk(v)).await
        })
        .await
    }

    /// Runs `f` on the connection to `node`; an error drops it so the next call reconnects.
    async fn conn<T>(&self, node: i32, f: impl AsyncFnOnce(&mut Conn) -> anyhow::Result<T>) -> anyhow::Result<T> {
        let slot = self.slots.lock().unwrap().entry(node).or_default().clone();
        let mut g = slot.lock().await;
        if g.is_none() {
            *g = Some(tokio::time::timeout(CALL_TIMEOUT, self.connect(node)).await.context("connect timed out")??);
        }
        let r = tokio::time::timeout(CALL_TIMEOUT, f(g.as_mut().expect("invariant: set above"))).await;
        match r {
            Ok(Ok(v)) => Ok(v),
            Ok(Err(e)) => {
                *g = None;
                Err(e)
            }
            Err(_) => {
                *g = None;
                anyhow::bail!("node {node} did not answer within {} s", CALL_TIMEOUT.as_secs())
            }
        }
    }

    /// Cluster metadata (all topics when `topics` is None).
    pub(crate) async fn metadata(&self, topics: Option<&[&str]>) -> anyhow::Result<MetadataResponse> {
        self.conn(self.me(), async |c| c.metadata(topics).await).await
    }

    /// The metadata of one topic; 404 if it does not exist or the user may not describe it.
    async fn topic(&self, t: &str) -> Result<metadata_response::MetadataResponseTopic> {
        let md = self.metadata(Some(&[t])).await?;
        md.topics
            .into_iter()
            .find(|x| x.error_code == 0 && x.name.as_ref().is_some_and(|n| &***n == t))
            .ok_or_else(|| Error::topic(t))
    }

    pub(crate) async fn fetch(
        &self,
        node: i32,
        topic: &str,
        at: &[(i32, i64)],
        wait_ms: i32,
    ) -> anyhow::Result<Vec<client::Fetched>> {
        self.conn(node, async |c| c.fetch(topic, at, wait_ms).await).await
    }

    /// `ts` -2 earliest, -1 latest.
    pub(crate) async fn list_offset(&self, node: i32, topic: &str, p: i32, ts: i64) -> anyhow::Result<i64> {
        let v = self.conn(node, async |c| c.list_offsets(topic, &[p], ts).await).await?;
        Ok(v[0])
    }
}

/// Leader of each partition of a topic.
fn leaders(t: &metadata_response::MetadataResponseTopic) -> BTreeMap<i32, i32> {
    t.partitions.iter().map(|p| (p.partition_index, p.leader_id.0)).collect()
}

fn partition_json(p: &metadata_response::MetadataResponsePartition) -> Value {
    let replicas: Vec<Value> = p
        .replica_nodes
        .iter()
        .map(|r| json!({"broker": r.0, "leader": *r == p.leader_id, "in_sync": p.isr_nodes.contains(r)}))
        .collect();
    json!({"partition": p.partition_index, "leader": p.leader_id.0, "replicas": replicas})
}

struct Proxy {
    broker: Arc<Broker>,
    security: Arc<Security>,
    public: bool,
    tls: bool,
    clients: Mutex<HashMap<(String, IpAddr), Arc<Kafka>>>,
    consumers: consumer::Consumers,
}

/// What one request needs to know about its caller.
struct Caller {
    kafka: Arc<Kafka>,
    host: String,
}

pub async fn serve(
    broker: Arc<Broker>,
    addr: &str,
    security: Arc<Security>,
    tls: Option<Arc<rustls::ServerConfig>>,
) -> anyhow::Result<()> {
    let listener = tokio::net::TcpListener::bind(addr).await.with_context(|| format!("HTTP proxy listen on {addr}"))?;
    let public = !listener.local_addr()?.ip().is_loopback();
    anyhow::ensure!(!public || tls.is_some(), "a non-loopback HTTP proxy needs --ssl-cert and --ssl-key");
    let proxy = Arc::new(Proxy {
        broker,
        security,
        public,
        tls: tls.is_some(),
        clients: Mutex::default(),
        consumers: consumer::Consumers::default(),
    });
    tokio::spawn(consumer::expire(proxy.clone()));
    let acceptor = tls.map(tokio_rustls::TlsAcceptor::from);
    loop {
        let (socket, peer) = listener.accept().await?;
        let (proxy, acceptor) = (proxy.clone(), acceptor.clone());
        tokio::spawn(async move {
            let service = hyper::service::service_fn(move |req| {
                let proxy = proxy.clone();
                async move { Ok::<_, Infallible>(proxy.respond(req, peer.ip()).await) }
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

impl Proxy {
    async fn respond(self: &Arc<Self>, req: Request<Incoming>, ip: IpAddr) -> Response<Full<Bytes>> {
        let (status, body) = match self.handle(req, ip).await {
            Ok((status, body)) => (status, body),
            Err(e) => {
                metrics::add(&metrics::PROXY_ERRORS, 1);
                (e.status, json!({"error_code": e.code, "message": e.message}))
            }
        };
        metrics::add(&metrics::PROXY_REQUESTS, 1);
        let body = if status == 204 { Bytes::new() } else { body.to_string().into() };
        let mut response = Response::new(Full::new(body));
        *response.status_mut() = StatusCode::from_u16(status).unwrap_or(StatusCode::INTERNAL_SERVER_ERROR);
        response.headers_mut().insert(header::CONTENT_TYPE, header::HeaderValue::from_static(CONTENT_TYPE));
        if status == 401 {
            response
                .headers_mut()
                .insert(header::WWW_AUTHENTICATE, header::HeaderValue::from_static("Basic realm=\"HTTP Proxy\""));
        }
        response
    }

    async fn handle(self: &Arc<Self>, req: Request<Incoming>, ip: IpAddr) -> Result<(u16, Value)> {
        let (parts, body) = req.into_parts();
        let host = parts
            .headers
            .get(header::HOST)
            .and_then(|v| v.to_str().ok())
            .or_else(|| parts.uri.authority().map(|a| a.as_str()))
            .unwrap_or("")
            .to_string();
        let origin = parts.headers.get(header::ORIGIN).map(|v| v.to_str().unwrap_or("invalid"));
        if (!self.public && !console::host_ok(&host)) || !console::origin_ok(origin, &host, self.public) {
            return Err(Error::new(403, 403, "Host or origin not allowed"));
        }
        let user = if self.public || self.security.has_users() {
            console::basic_login(&parts.headers, ip, &self.security)
                .await
                .ok_or_else(|| Error::new(401, 401, "HTTP Basic login required"))?
        } else {
            "ANONYMOUS".into()
        };
        let header = |h| parts.headers.get(h).and_then(|v: &header::HeaderValue| v.to_str().ok());
        let writes = matches!(parts.method, Method::POST | Method::PUT);
        let content = match header(header::CONTENT_TYPE) {
            Some(v) => Format::from_media(v),
            None => Ok(None),
        };
        let content = match content {
            Ok(f) => f,
            Err(()) if writes => return Err(Error::new(415, 415, "HTTP 415 Unsupported Media Type")),
            Err(()) => None,
        };
        let accept = Format::from_media(header(header::ACCEPT).unwrap_or("*/*"))
            .map_err(|_| Error::new(406, 406, "HTTP 406 Not Acceptable"))?;
        let bytes = Limited::new(body, MAX_BODY)
            .collect()
            .await
            .map_err(|_| Error::new(413, 413, "Request exceeds 16 MiB"))?
            .to_bytes();
        let body: Value = if bytes.is_empty() {
            Value::Null
        } else {
            serde_json::from_slice(&bytes).map_err(|e| Error::new(400, 400, format!("Invalid JSON: {e}")))?
        };
        let kafka = self
            .clients
            .lock()
            .unwrap()
            .entry((user.clone(), ip))
            .or_insert_with(|| {
                Arc::new(Kafka {
                    b: self.broker.clone(),
                    sec: self.security.clone(),
                    principal: format!("User:{user}"),
                    ip,
                    slots: Mutex::default(),
                })
            })
            .clone();
        let scheme = if self.tls { "https" } else { "http" };
        let caller = Caller { kafka, host: format!("{scheme}://{host}") };
        let path: Vec<String> = parts
            .uri
            .path()
            .trim_end_matches('/')
            .split('/')
            .skip(1)
            .map(|s| percent_encoding::percent_decode_str(s).decode_utf8_lossy().into_owned())
            .collect();
        let query: HashMap<String, String> = parts
            .uri
            .query()
            .unwrap_or("")
            .split('&')
            .filter_map(|kv| kv.split_once('='))
            .map(|(k, v)| (k.to_string(), percent_encoding::percent_decode_str(v).decode_utf8_lossy().into_owned()))
            .collect();
        let p: Vec<&str> = path.iter().map(String::as_str).collect();
        let k = &caller.kafka;
        let ok = |v: Value| Ok((200, v));
        match (&parts.method, p.as_slice()) {
            (&Method::GET, [""] | []) => ok(json!({})),
            (&Method::GET, ["brokers"]) => {
                let md = k.metadata(Some(&[])).await?;
                ok(json!({"brokers": md.brokers.iter().map(|b| b.node_id.0).collect::<Vec<_>>()}))
            }
            (&Method::GET, ["topics"]) => {
                let md = k.metadata(None).await?;
                ok(json!(md.topics.iter().filter_map(|t| t.name.as_deref().map(|n| n.to_string())).collect::<Vec<_>>()))
            }
            (&Method::GET, ["topics", t]) => {
                let md = k.topic(t).await?;
                let configs = k
                    .conn(k.me(), async |c| c.topic_configs(t).await)
                    .await
                    .ok()
                    .flatten()
                    .unwrap_or_default()
                    .into_iter()
                    .collect::<BTreeMap<_, _>>();
                let partitions: Vec<Value> = md.partitions.iter().map(partition_json).collect();
                ok(json!({"name": t, "configs": configs, "partitions": partitions}))
            }
            (&Method::GET, ["topics", t, "partitions"]) => {
                ok(json!(k.topic(t).await?.partitions.iter().map(partition_json).collect::<Vec<_>>()))
            }
            (&Method::GET, ["topics", t, "partitions", n]) => ok(partition_json(&partition(k, t, n).await?.1)),
            (&Method::GET, ["topics", t, "partitions", n, "offsets"]) => {
                let (p, md) = partition(k, t, n).await?;
                let first = k.list_offset(md.leader_id.0, t, p, -2).await?;
                let end = k.list_offset(md.leader_id.0, t, p, -1).await?;
                ok(json!({"beginning_offset": first, "end_offset": end}))
            }
            (&Method::POST, ["topics", t]) => publish(k, t, None, content.unwrap_or(Format::Binary), &body).await,
            (&Method::POST, ["topics", t, "partitions", n]) => {
                let p = partition(k, t, n).await?.0;
                publish(k, t, Some(p), content.unwrap_or(Format::Binary), &body).await
            }
            (_, ["consumers", ..]) => self.consumers(&caller, &parts.method, &p[1..], &body, accept, &query).await,
            _ => Err(Error::not_found(404, "HTTP 404 Not Found")),
        }
    }
}

async fn partition(k: &Kafka, t: &str, n: &str) -> Result<(i32, metadata_response::MetadataResponsePartition)> {
    let missing = || Error::not_found(40402, format!("Partition {n} not found"));
    let p: i32 = n.parse().map_err(|_| missing())?;
    let md = k.topic(t).await?;
    md.partitions.into_iter().find(|x| x.partition_index == p).map(|x| (p, x)).ok_or_else(missing)
}

/// POST /topics/{t}[/partitions/{p}]: Karapace UserRestProxy.publish.
async fn publish(k: &Kafka, topic: &str, fixed: Option<i32>, format: Format, body: &Value) -> Result<(u16, Value)> {
    let o = body.as_object().filter(|o| !o.is_empty()).ok_or_else(|| Error::unprocessable("Invalid request format"))?;
    const KEYS: [&str; 5] = ["records", "key_schema", "key_schema_id", "value_schema", "value_schema_id"];
    if o.keys().any(|k| !KEYS.contains(&k.as_str())) {
        return Err(Error::unprocessable("Invalid request format"));
    }
    let records = match o.get("records") {
        Some(Value::Array(r)) if !r.is_empty() => r,
        Some(Value::Array(_)) | None => return Err(Error::unprocessable("Invalid request format")),
        Some(_) => return Err(Error::new(400, 400, "'records' must be an array")),
    };
    for r in records {
        let r = r.as_object().ok_or_else(|| Error::new(400, 400, "Produce record must be an object"))?;
        if r.keys().any(|k| !matches!(k.as_str(), "key" | "value" | "partition" | "headers")) {
            return Err(Error::unprocessable("Invalid request format"));
        }
    }
    let md = k.topic(topic).await?;
    let leaders = leaders(&md);
    // Schema ids for the registry formats: given, or registered under {topic}-key / {topic}-value.
    let mut ids = [None, None];
    if let Some(kind) = format.schema_type() {
        for (i, (field, code)) in [("key", 42201), ("value", 42202)].into_iter().enumerate() {
            if records.iter().all(|r| r.get(field).is_none_or(Value::is_null)) {
                continue;
            }
            let id = match (o.get(&format!("{field}_schema_id")), o.get(&format!("{field}_schema"))) {
                (Some(id), _) if !id.is_null() => {
                    let id = id.as_i64().or_else(|| id.as_str().and_then(|s| s.parse().ok()));
                    id.and_then(|i| i32::try_from(i).ok())
                        .ok_or_else(|| Error::new(422, code, format!("{field}_schema_id must be an integer")))?
                }
                (_, Some(Value::String(schema))) => {
                    registry::register(&format!("{topic}-{field}"), kind, schema).await?
                }
                _ => {
                    return Err(Error::new(
                        422,
                        code,
                        format!(
                            "Request includes {field}s and uses a format that requires schemas but does not include the {field}_schema or {field}_schema_id fields"
                        ),
                    ));
                }
            };
            ids[i] = Some(id);
        }
    }
    // Encode every record before sending any, so a bad record rejects the whole request.
    let mut batches: BTreeMap<i32, Vec<(usize, Option<Bytes>, Option<Bytes>, Headers)>> = BTreeMap::new();
    let n = leaders.len() as i32;
    for (i, r) in records.iter().enumerate() {
        let key = format.encode(r.get("key").unwrap_or(&Value::Null), ids[0]).await?;
        let value = format.encode(r.get("value").unwrap_or(&Value::Null), ids[1]).await?;
        let mut headers = Headers::new();
        for h in r.get("headers").map(|h| h.as_array().ok_or(())).transpose().ok().flatten().into_iter().flatten() {
            let bad = || {
                Error::unprocessable(
                    "Each header must be an object with a string 'name' and an optional base64 string 'value'",
                )
            };
            let name = h.get("name").and_then(Value::as_str).ok_or_else(bad)?;
            let v = match h.get("value") {
                None | Some(Value::Null) => None,
                Some(Value::String(s)) => Some(Bytes::from(B64.decode(s).map_err(|_| bad())?)),
                _ => return Err(bad()),
            };
            headers.insert(StrBytes::from_string(name.to_string()), v);
        }
        if r.get("headers").is_some_and(|h| !h.is_array() && !h.is_null()) {
            return Err(Error::unprocessable("'headers' must be an array"));
        }
        let p = match r.get("partition") {
            Some(Value::Null) | None => match (fixed, &key) {
                (Some(p), _) => p,
                (None, Some(key)) => (crate::cli::murmur2(key) & 0x7fff_ffff) % n,
                (None, None) => keyless(i, rand_start(), n),
            },
            Some(p) => p
                .as_i64()
                .or_else(|| p.as_str().and_then(|s| s.parse().ok()))
                .and_then(|p| i32::try_from(p).ok())
                .filter(|p| leaders.contains_key(p))
                .ok_or_else(|| Error::not_found(40402, format!("Partition {p} not found")))?,
        };
        batches.entry(p).or_default().push((i, key, value, headers));
    }
    let mut offsets = vec![Value::Null; records.len()];
    let now = client::now_ms();
    // Partitions are sent in order, each in batches that fit the topic's max.message.bytes (61 is
    // the batch header), as a producer splits by batch.size. The local config is unknown when
    // another node has the topic: BATCH then. After a failed batch the rest of that partition is
    // not sent (keeps order).
    let limit = k.b.store.max_message_bytes(topic).map_or(BATCH, |m| (m.saturating_sub(61) as usize).min(BATCH));
    for (p, recs) in batches {
        let mut chunks: Vec<Vec<_>> = vec![Vec::new()];
        let mut size = 0;
        for r in recs {
            let len = 32
                + r.1.as_ref().map_or(0, |b| b.len())
                + r.2.as_ref().map_or(0, |b| b.len())
                + r.3.iter().map(|(n, v)| n.len() + v.as_ref().map_or(0, |v| v.len()) + 8).sum::<usize>();
            let last = chunks.last_mut().expect("invariant: never empty");
            if !last.is_empty() && size + len > limit {
                chunks.push(Vec::new());
                size = 0;
            }
            size += len;
            chunks.last_mut().expect("invariant: never empty").push(r);
        }
        let mut failed: Option<Value> = None;
        for recs in chunks {
            let idx: Vec<usize> = recs.iter().map(|r| r.0).collect();
            let result = match &failed {
                Some(e) => Err(e.clone()),
                None => match client::encode_records(recs.into_iter().map(|(_, k, v, h)| (k, v, h)), now) {
                    Ok(batch) => k.conn(leaders[&p], async |c| c.produce(topic, p, batch, -1).await).await,
                    Err(e) => Err(e),
                }
                .map_err(|e| {
                    let retriable = matches!(client::error_code(&e), Some(6 | 7 | 14 | 15 | 19 | 20 | 74 | 75));
                    json!({"partition": p, "offset": null, "error_code": if retriable { 2 } else { 1 }, "error": format!("{e:#}")})
                }),
            };
            if let Err(e) = &result {
                failed = Some(e.clone());
            }
            for (j, i) in idx.iter().enumerate() {
                offsets[*i] = match &result {
                    Ok(base) => json!({"partition": p, "offset": base + j as i64}),
                    Err(e) => e.clone(),
                };
            }
        }
    }
    let status = if offsets.iter().any(|o| o.get("error").is_some()) { 422 } else { 200 };
    metrics::add(&metrics::PROXY_RECORDS_IN, records.len() as u64);
    Ok((status, json!({"key_schema_id": ids[0], "value_schema_id": ids[1], "offsets": offsets})))
}

/// The partition of the `i`-th keyless record of a request starting at `start`.
fn keyless(i: usize, start: i32, n: i32) -> i32 {
    ((i as i64 + start as i64) % n as i64) as i32
}

/// Spreads keyless records of different requests over partitions.
fn rand_start() -> i32 {
    use std::sync::atomic::{AtomicI32, Ordering::Relaxed};
    static NEXT: AtomicI32 = AtomicI32::new(0);
    NEXT.fetch_add(1, Relaxed) & 0x7fff_ffff
}

#[cfg(test)]
mod tests {
    use super::Format;

    /// P3: the counter near i32::MAX plus the record index overflowed (a negative partition,
    /// then a panic on the leader lookup; debug builds panic on the add).
    #[test]
    fn keyless_partition_never_overflows() {
        for (i, start) in [(0, 0), (1, i32::MAX), (5, i32::MAX - 2), (10_000, i32::MAX)] {
            let p = super::keyless(i, start, 3);
            assert!((0..3).contains(&p), "{i} + {start} -> {p}");
        }
    }

    #[test]
    fn media_types() {
        assert_eq!(Format::from_media("application/vnd.kafka.avro.v2+json"), Ok(Some(Format::Avro)));
        assert_eq!(
            Format::from_media("application/vnd.kafka.jsonschema.v2+json; charset=utf-8"),
            Ok(Some(Format::JsonSchema))
        );
        assert_eq!(Format::from_media("application/vnd.kafka.binary.v1+json"), Ok(Some(Format::Binary)));
        assert_eq!(Format::from_media("application/vnd.kafka.v2+json"), Ok(None));
        assert_eq!(Format::from_media("application/json"), Ok(None));
        assert_eq!(Format::from_media("text/plain, application/vnd.kafka.json.v2+json"), Ok(Some(Format::Json)));
        assert_eq!(Format::from_media("text/plain"), Err(()));
        assert_eq!(Format::from_media("application/vnd.kafka.xml.v2+json"), Err(()));
    }
}
