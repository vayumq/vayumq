// SPDX-License-Identifier: AGPL-3.0-only
// Copyright (c) 2026 VayuMQ authors

//! `vayu mcp`: a Model Context Protocol server so AI agents (Claude Code, Claude
//! Desktop, Cursor, ...) can inspect and use topics. It is a Kafka client
//! (`client.rs`) against `--bootstrap`, so it works with VayuMQ and with any
//! Kafka-compatible broker. Transports: stdio (`vayu mcp`) and Streamable HTTP on
//! loopback (`vayu start --mcp`), both from the official `rmcp` SDK.
//!
//! Safe by default: write tools (create_topic, delete_topic, produce) are not even
//! listed unless `--allow-writes` is given, and every read result is capped in
//! records and bytes so a big topic never floods the model's context.

use std::collections::BTreeMap;
use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;
use std::time::Duration;

use anyhow::{Context, Result, anyhow};
use base64::Engine;
use bytes::Bytes;
use kafka_protocol::messages::*;
use kafka_protocol::protocol::StrBytes;
use rmcp::handler::server::{router::tool::ToolRouter, wrapper::Parameters};
use rmcp::model::{Implementation, ServerCapabilities, ServerConfig};
use rmcp::{ServerHandler, ServiceExt, schemars, tool, tool_handler, tool_router};
use serde::Deserialize;
use serde_json::{Map, Value, json};
use tokio::sync::Mutex;

use crate::client::{self, Conn, check};

const CALL_TIMEOUT: Duration = Duration::from_secs(30);
const MAX_RECORDS: usize = 500;
const DEFAULT_RECORDS: usize = 20;
const MAX_BYTES: usize = 1 << 20;
const DEFAULT_BYTES: usize = 32 << 10;
const DEFAULT_VALUE_BYTES: usize = 2 << 10;
const DEFAULT_LAST: i64 = 10;
const MAX_LISTED: usize = 500;

#[derive(clap::Args)]
pub struct Mcp {
    /// Enable the write tools: create_topic, delete_topic, produce
    #[arg(long)]
    allow_writes: bool,
}

/// stdio transport: the agent launches `vayu mcp` and talks JSON-RPC on stdin/stdout.
/// Nothing else may be written to stdout.
pub async fn run(bootstrap: &str, a: Mcp) -> Result<()> {
    let service = Vayu::new(bootstrap, a.allow_writes).serve(rmcp::transport::stdio()).await?;
    service.waiting().await?;
    Ok(())
}

/// Streamable HTTP transport at `http://<addr>/mcp`, for `vayu start --mcp`.
///
/// Once SASL users exist every request needs `Authorization: Basic` with a user's password
/// (checked against the broker's user store). Each user gets its own MCP service whose broker
/// connection logs in as that user (when `sasl`: the loopback listener is SASL_PLAINTEXT), so the
/// broker's ACLs apply to what the agent does; sessions of one user are invisible to another.
pub async fn serve_http(
    addr: &str,
    bootstrap: String,
    allow_writes: bool,
    sec: Arc<crate::auth::Security>,
    sasl: bool,
) -> Result<()> {
    use hyper_util::rt::{TokioExecutor, TokioIo};
    use hyper_util::server::conn::auto::Builder;
    use rmcp::transport::streamable_http_server::{
        StreamableHttpServerConfig, StreamableHttpService, session::local::LocalSessionManager,
    };

    let listener = tokio::net::TcpListener::bind(addr).await.with_context(|| format!("MCP listen on {addr}"))?;
    // Limit: loopback only (spec: transports/streamable-http "Security"), Basic auth once users
    // exist; add the spec's OAuth authorization (and TLS) before allowing other interfaces.
    if !listener.local_addr()?.ip().is_loopback() {
        anyhow::bail!("--mcp must bind a loopback address such as 127.0.0.1:9093, got {addr}");
    }
    // rmcp validates Host against loopback names by default (DNS rebinding); we also
    // validate Origin (spec MUST): only local pages, others get 403.
    let config = StreamableHttpServerConfig::default()
        .with_allowed_origins(["http://localhost:*", "http://127.0.0.1:*"])
        .enforce_origin_validation();
    type Svc = Arc<StreamableHttpService<Vayu, LocalSessionManager>>;
    let make = move |server: Vayu| -> Svc {
        Arc::new(StreamableHttpService::new(
            move || Ok(server.clone()),
            LocalSessionManager::default().into(),
            config.clone(),
        ))
    };
    let anon = make(Vayu::new(&bootstrap, allow_writes));
    // The broker-side mechanism for per-user connections: the strongest one enabled.
    let mech = ["SCRAM-SHA-512", "SCRAM-SHA-256", "PLAIN"]
        .into_iter()
        .find(|m| sec.cfg.mechanisms.iter().any(|e| e == m))
        .unwrap_or("PLAIN");
    // One MCP service per (user, password hash), so each user's calls run as that user.
    type PerUser = std::sync::Mutex<std::collections::HashMap<(String, Vec<u8>), Svc>>;
    let per_user: Arc<PerUser> = Arc::default();
    tracing::info!(
        "MCP (Streamable HTTP) on http://{addr}/mcp, writes {}",
        if allow_writes { "enabled" } else { "disabled" }
    );
    loop {
        // An accept error (out of fds, peer reset) must not end the MCP server (Kafka's Acceptor).
        let (sock, peer) = match listener.accept().await {
            Ok(c) => c,
            Err(e) => {
                tracing::warn!("MCP accept: {e}");
                tokio::time::sleep(std::time::Duration::from_millis(100)).await;
                continue;
            }
        };
        let (sec, anon, per_user, make, bootstrap) =
            (sec.clone(), anon.clone(), per_user.clone(), make.clone(), bootstrap.clone());
        let svc = hyper::service::service_fn(move |req: hyper::Request<hyper::body::Incoming>| {
            let (sec, anon, per_user, make, bootstrap) =
                (sec.clone(), anon.clone(), per_user.clone(), make.clone(), bootstrap.clone());
            async move {
                if !sec.has_users() {
                    return Ok::<_, std::convert::Infallible>(anon.handle(req).await);
                }
                let creds = req
                    .headers()
                    .get(hyper::header::AUTHORIZATION)
                    .and_then(|v| v.to_str().ok())
                    .and_then(|v| v.strip_prefix("Basic "))
                    .and_then(|b| base64::engine::general_purpose::STANDARD.decode(b.trim()).ok())
                    .and_then(|b| String::from_utf8(b).ok())
                    .and_then(|s| s.split_once(':').map(|(u, p)| (u.to_string(), p.to_string())));
                let Some((user, pass)) = creds else {
                    return Ok(unauthorized("send Authorization: Basic (a VayuMQ user)"));
                };
                if !sec.login(peer.ip(), &user, &pass).await {
                    return Ok(unauthorized("wrong user name or password"));
                }
                let key =
                    (user.clone(), ring::digest::digest(&ring::digest::SHA256, pass.as_bytes()).as_ref().to_vec());
                let svc = per_user
                    .lock()
                    .unwrap()
                    .entry(key)
                    .or_insert_with(|| {
                        let sasl = sasl.then(|| (mech.to_string(), user, pass));
                        make(Vayu::new(&bootstrap, allow_writes).with_security(client::Security { tls: None, sasl }))
                    })
                    .clone();
                Ok(svc.handle(req).await)
            }
        });
        tokio::spawn(async move {
            let _ = Builder::new(TokioExecutor::new()).serve_connection(TokioIo::new(sock), svc).await;
        });
    }
}

fn unauthorized(msg: &str) -> hyper::Response<http_body_util::combinators::BoxBody<Bytes, std::convert::Infallible>> {
    use http_body_util::BodyExt;
    hyper::Response::builder()
        .status(401)
        .header(hyper::header::CONTENT_TYPE, "application/json")
        .body(http_body_util::Full::new(Bytes::from(json!({ "error": msg }).to_string())).boxed())
        .expect("invariant: static status and header are valid")
}

#[derive(Clone)]
pub struct Vayu {
    bootstrap: Arc<str>,
    allow_writes: bool,
    // Limit: one shared broker connection, calls are serialized; pool if agents run many in parallel.
    conn: Arc<Mutex<Option<Conn>>>,
    /// None = the process-wide client settings (`vayu mcp --tls/--sasl-mechanism ...`).
    sec: Option<client::Security>,
    tool_router: ToolRouter<Vayu>,
}

type ConnFuture<'a> = Pin<Box<dyn Future<Output = Result<Value>> + Send + 'a>>;

impl Vayu {
    pub fn new(bootstrap: &str, allow_writes: bool) -> Vayu {
        let mut tool_router = Self::tool_router();
        if !allow_writes {
            for t in ["create_topic", "delete_topic", "produce"] {
                tool_router.remove_route(t);
            }
        }
        Vayu { bootstrap: bootstrap.into(), allow_writes, conn: Arc::new(Mutex::new(None)), sec: None, tool_router }
    }

    pub fn with_security(mut self, sec: client::Security) -> Vayu {
        self.sec = Some(sec);
        self
    }

    /// Run `f` on the (lazily connected) broker connection. Errors become tool errors
    /// (`isError: true`) the model can read and act on; the connection is dropped on
    /// any error or timeout so the next call starts clean.
    async fn run<F>(&self, f: F) -> Result<String, String>
    where
        F: for<'a> FnOnce(&'a mut Conn) -> ConnFuture<'a>,
    {
        let mut g = self.conn.lock().await;
        let res = tokio::time::timeout(CALL_TIMEOUT, async {
            if g.is_none() {
                *g = Some(match &self.sec {
                    Some(s) => Conn::connect_with(&self.bootstrap, s).await?,
                    None => Conn::connect(&self.bootstrap).await?,
                });
            }
            f(g.as_mut().expect("invariant: connected just above")).await
        })
        .await
        .unwrap_or_else(|_| Err(anyhow!("timed out after {CALL_TIMEOUT:?} talking to {}", self.bootstrap)));
        res.map(|v| v.to_string()).map_err(|e| {
            *g = None;
            format!("{e:#}")
        })
    }
}

#[derive(Deserialize, schemars::JsonSchema)]
pub struct ListTopicsArgs {
    /// Only topics whose name contains this text
    contains: Option<String>,
}

#[derive(Deserialize, schemars::JsonSchema)]
pub struct TopicArgs {
    /// Topic name
    topic: String,
}

#[derive(Deserialize, schemars::JsonSchema)]
pub struct CreateTopicArgs {
    /// Topic name: letters, digits, '.', '_' and '-', at most 249 characters
    topic: String,
    /// Partition count (default: broker default)
    partitions: Option<i32>,
    /// Replication factor (default: broker default)
    replication_factor: Option<i16>,
}

#[derive(Deserialize, schemars::JsonSchema)]
pub struct ProduceArgs {
    /// Topic to write to. For scheduled delivery on VayuMQ write to `vayu.schedule` and set
    /// headers `vayu-target` (destination topic) plus `vayu-deliver-at` or `vayu-deliver-after`
    topic: String,
    /// Record value as UTF-8 text; omit for a null value (tombstone)
    value: Option<String>,
    /// Record key; records with the same key go to the same partition
    key: Option<String>,
    /// Record headers (name -> UTF-8 value), passed through unchanged
    headers: Option<BTreeMap<String, String>>,
    /// Partition (default: hash of the key like Kafka's partitioner, or any partition without a key)
    partition: Option<i32>,
}

#[derive(Deserialize, schemars::JsonSchema, Default)]
pub struct ConsumeArgs {
    /// Topic to read
    topic: String,
    /// Only this partition (default: all partitions)
    partition: Option<i32>,
    /// Start at this offset (needs `partition`). Use the `next` offset of a previous result to page
    offset: Option<i64>,
    /// Start at the first record with timestamp >= this (Unix epoch milliseconds)
    timestamp_ms: Option<i64>,
    /// Start at the earliest retained record
    from_beginning: Option<bool>,
    /// Read the latest N records of each partition (default when no start is given: 10)
    last: Option<i64>,
    /// Maximum records to return (default 20, at most 500)
    max_records: Option<usize>,
    /// Maximum total size of returned records in bytes (default 32768, at most 1048576)
    max_bytes: Option<usize>,
    /// Longer keys, values and header values are cut to this many bytes (default 2048)
    max_value_bytes: Option<usize>,
}

#[derive(Deserialize, schemars::JsonSchema)]
pub struct GroupArgs {
    /// Consumer group id
    group: String,
}

#[tool_router]
impl Vayu {
    #[tool(
        description = "List topics with their partition counts.",
        annotations(read_only_hint = true, open_world_hint = false)
    )]
    async fn list_topics(&self, Parameters(a): Parameters<ListTopicsArgs>) -> Result<String, String> {
        self.run(move |c| Box::pin(list_topics(c, a))).await
    }

    #[tool(
        description = "Describe a topic: partitions with leader, replicas and earliest/latest offsets, message count, and non-default configs.",
        annotations(read_only_hint = true, open_world_hint = false)
    )]
    async fn describe_topic(&self, Parameters(a): Parameters<TopicArgs>) -> Result<String, String> {
        valid_topic(&a.topic)?;
        self.run(move |c| Box::pin(describe_topic(c, a.topic))).await
    }

    #[tool(
        description = "Read records from a topic without joining a consumer group (no offsets are committed). \
            Start with one of: offset (with partition), timestamp_ms, from_beginning, or last (default: last 10 per partition). \
            Reads up to the current end and stops; results are capped by max_records and max_bytes, and long keys/values are cut. \
            Values are UTF-8 text, or {\"base64\": ...} for binary; cut ones are {\"text\"|\"base64\": ..., \"truncated_from_bytes\": N}. \
            `next` gives the offset to continue from per partition.",
        annotations(read_only_hint = true, open_world_hint = false)
    )]
    async fn consume(&self, Parameters(a): Parameters<ConsumeArgs>) -> Result<String, String> {
        valid_topic(&a.topic)?;
        let plan = plan(&a)?;
        self.run(move |c| Box::pin(consume(c, a, plan))).await
    }

    #[tool(
        description = "List consumer groups with their state.",
        annotations(read_only_hint = true, open_world_hint = false)
    )]
    async fn list_groups(&self) -> Result<String, String> {
        self.run(|c| Box::pin(list_groups(c))).await
    }

    #[tool(
        description = "Describe a consumer group: state, members, and committed offset, end offset and lag per partition.",
        annotations(read_only_hint = true, open_world_hint = false)
    )]
    async fn describe_group(&self, Parameters(a): Parameters<GroupArgs>) -> Result<String, String> {
        if a.group.is_empty() {
            return Err("group must not be empty".into());
        }
        self.run(move |c| Box::pin(describe_group(c, a.group))).await
    }

    #[tool(
        description = "Create a topic.",
        annotations(
            read_only_hint = false,
            destructive_hint = false,
            idempotent_hint = false,
            open_world_hint = false
        )
    )]
    async fn create_topic(&self, Parameters(a): Parameters<CreateTopicArgs>) -> Result<String, String> {
        valid_topic(&a.topic)?;
        if a.partitions.is_some_and(|p| p < 1) || a.replication_factor.is_some_and(|r| r < 1) {
            return Err("partitions and replication_factor must be at least 1".into());
        }
        self.run(move |c| {
            Box::pin(async move {
                let code =
                    c.create_topic(&a.topic, a.partitions.unwrap_or(-1), a.replication_factor.unwrap_or(-1)).await?;
                check(code, &format!("create topic {}", a.topic))?;
                Ok(json!({"created": a.topic}))
            })
        })
        .await
    }

    #[tool(
        description = "Delete a topic and all its records. Cannot be undone.",
        annotations(read_only_hint = false, destructive_hint = true, idempotent_hint = true, open_world_hint = false)
    )]
    async fn delete_topic(&self, Parameters(a): Parameters<TopicArgs>) -> Result<String, String> {
        valid_topic(&a.topic)?;
        self.run(move |c| {
            Box::pin(async move {
                c.delete_topic(&a.topic).await?;
                Ok(json!({"deleted": a.topic}))
            })
        })
        .await
    }

    #[tool(
        description = "Write one record (key, value, headers) to a topic. Returns its partition and offset.",
        annotations(
            read_only_hint = false,
            destructive_hint = false,
            idempotent_hint = false,
            open_world_hint = false
        )
    )]
    async fn produce(&self, Parameters(a): Parameters<ProduceArgs>) -> Result<String, String> {
        valid_topic(&a.topic)?;
        self.run(move |c| Box::pin(produce(c, a))).await
    }
}

#[tool_handler(router = self.tool_router)]
impl ServerHandler for Vayu {
    fn get_info(&self) -> ServerConfig {
        let mode = if self.allow_writes {
            "Write tools are enabled."
        } else {
            "Read-only: create_topic, delete_topic and produce are disabled; the user can enable them with `vayu mcp --allow-writes` (or `vayu start --mcp-allow-writes`)."
        };
        ServerConfig::new(ServerCapabilities::builder().enable_tools().build())
            .with_server_info(Implementation::new("vayu", env!("CARGO_PKG_VERSION")))
            .with_instructions(format!(
                "Tools for the Kafka-compatible broker at {}. Consuming never commits offsets. {mode}",
                self.bootstrap
            ))
    }
}

/// Kafka's topic name rule (clients/.../common/internals/Topic.java).
fn valid_topic(t: &str) -> Result<(), String> {
    if t.is_empty()
        || t.len() > 249
        || t == "."
        || t == ".."
        || !t.bytes().all(|b| b.is_ascii_alphanumeric() || b"._-".contains(&b))
    {
        return Err(format!("invalid topic name {t:?}: use 1-249 of [a-zA-Z0-9._-], not '.' or '..'"));
    }
    Ok(())
}

#[derive(Debug, PartialEq)]
enum Start {
    Offset(i64),
    Timestamp(i64),
    Earliest,
    Last(i64),
}

#[derive(Debug, PartialEq)]
pub struct Plan {
    start: Start,
    max_records: usize,
    max_bytes: usize,
    max_value_bytes: usize,
}

/// Validate consume arguments and clamp the caps.
fn plan(a: &ConsumeArgs) -> Result<Plan, String> {
    let mut starts = Vec::new();
    if let Some(o) = a.offset {
        if a.partition.is_none() {
            return Err("offset needs partition (offsets are per partition)".into());
        }
        starts.push(Start::Offset(o));
    }
    if let Some(t) = a.timestamp_ms {
        starts.push(Start::Timestamp(t));
    }
    if a.from_beginning == Some(true) {
        starts.push(Start::Earliest);
    }
    if let Some(n) = a.last {
        starts.push(Start::Last(n));
    }
    if starts.len() > 1 {
        return Err("give only one of offset, timestamp_ms, from_beginning, last".into());
    }
    let start = starts.pop().unwrap_or(Start::Last(DEFAULT_LAST));
    if matches!(start, Start::Offset(n) | Start::Timestamp(n) if n < 0) || matches!(start, Start::Last(n) if n < 1) {
        return Err("offset and timestamp_ms must be >= 0, last >= 1".into());
    }
    if a.partition.is_some_and(|p| p < 0) {
        return Err("partition must be >= 0".into());
    }
    let max_records = a.max_records.unwrap_or(DEFAULT_RECORDS).clamp(1, MAX_RECORDS);
    let max_bytes = a.max_bytes.unwrap_or(DEFAULT_BYTES).clamp(256, MAX_BYTES);
    let max_value_bytes = a.max_value_bytes.unwrap_or(DEFAULT_VALUE_BYTES).clamp(16, max_bytes);
    Ok(Plan { start, max_records, max_bytes, max_value_bytes })
}

/// Bytes as JSON for the model: UTF-8 text as a string, otherwise {"base64": ...};
/// anything longer than `max` is cut and marked with its full size.
fn render(b: &[u8], max: usize) -> Value {
    let cut = &b[..b.len().min(max)];
    let (kind, s) = match std::str::from_utf8(cut) {
        Ok(s) => ("text", s.to_string()),
        // Cut in the middle of a multi-byte character: keep the valid prefix.
        Err(e) if e.error_len().is_none() && cut.len() < b.len() => (
            "text",
            std::str::from_utf8(&cut[..e.valid_up_to()]).expect("invariant: valid_up_to is a UTF-8 prefix").to_string(),
        ),
        Err(_) => ("base64", base64::engine::general_purpose::STANDARD.encode(cut)),
    };
    match (kind, cut.len() < b.len()) {
        ("text", false) => Value::String(s),
        (_, false) => json!({ kind: s }),
        (_, true) => json!({ kind: s, "truncated_from_bytes": b.len() }),
    }
}

fn opt(b: &Option<Bytes>, max: usize) -> Value {
    b.as_deref().map_or(Value::Null, |b| render(b, max))
}

async fn list_topics(c: &mut Conn, a: ListTopicsArgs) -> Result<Value> {
    let md = c.metadata(None).await?;
    let mut topics: Vec<(String, usize, bool)> = md
        .topics
        .into_iter()
        .filter_map(|t| Some((t.name?.0.to_string(), t.partitions.len(), t.is_internal)))
        .filter(|t| a.contains.as_deref().is_none_or(|s| t.0.contains(s)))
        .collect();
    topics.sort();
    let total = topics.len();
    let list: Vec<Value> = topics
        .into_iter()
        .take(MAX_LISTED)
        .map(|(n, p, internal)| {
            if internal {
                json!({"name": n, "partitions": p, "internal": true})
            } else {
                json!({"name": n, "partitions": p})
            }
        })
        .collect();
    Ok(capped("topics", list, total))
}

/// `{key: list, "total": n}` plus a marker when the list was cut at MAX_LISTED.
fn capped(key: &str, list: Vec<Value>, total: usize) -> Value {
    let mut m = Map::new();
    if total > list.len() {
        m.insert("truncated".into(), json!(format!("showing {} of {total}", list.len())));
    }
    m.insert(key.into(), Value::Array(list));
    m.insert("total".into(), json!(total));
    Value::Object(m)
}

async fn describe_topic(c: &mut Conn, topic: String) -> Result<Value> {
    let md = c.metadata(Some(&[&topic])).await?;
    let t = md.topics.into_iter().next().ok_or_else(|| anyhow!("no metadata for {topic}"))?;
    check(t.error_code, &format!("topic {topic}"))?;
    let mut parts = t.partitions;
    parts.sort_by_key(|p| p.partition_index);
    let ids: Vec<i32> = parts.iter().map(|p| p.partition_index).collect();
    let earliest = c.list_offsets(&topic, &ids, -2).await?;
    let latest = c.list_offsets(&topic, &ids, -1).await?;
    let ns = |v: &[BrokerId]| v.iter().map(|b| b.0).collect::<Vec<_>>();
    let list: Vec<Value> = parts
        .iter()
        .zip(earliest.iter().zip(&latest))
        .take(MAX_LISTED)
        .map(|(p, (e, l))| {
            json!({"partition": p.partition_index, "leader": p.leader_id.0, "replicas": ns(&p.replica_nodes),
                   "isr": ns(&p.isr_nodes), "earliest_offset": e, "latest_offset": l})
        })
        .collect();
    let mut out = capped("partitions", list, parts.len());
    let messages: i64 = latest.iter().zip(&earliest).map(|(l, e)| l - e).sum();
    let configs = c.topic_configs(&topic).await?.map(|cs| cs.into_iter().collect::<BTreeMap<_, _>>());
    let m = out.as_object_mut().expect("invariant: capped() returns an object");
    m.insert("topic".into(), json!(topic));
    m.insert("topic_id".into(), json!(t.topic_id.to_string()));
    m.insert("messages".into(), json!(messages));
    m.insert("configs".into(), configs.map_or(json!("DescribeConfigs not supported by this broker"), |c| json!(c)));
    Ok(out)
}

async fn produce(c: &mut Conn, a: ProduceArgs) -> Result<Value> {
    let n = c.partitions(&a.topic, false).await?;
    let key = a.key.map(Bytes::from);
    let p = match (a.partition, &key) {
        (Some(p), _) => p,
        (None, Some(k)) => (crate::cli::murmur2(k) & 0x7fff_ffff) % n,
        (None, None) => (client::now_ms() % n as i64) as i32,
    };
    if p < 0 || p >= n {
        anyhow::bail!("partition {p} does not exist ({} has {n})", a.topic);
    }
    let headers = a
        .headers
        .unwrap_or_default()
        .into_iter()
        .map(|(k, v)| (StrBytes::from_string(k), Some(Bytes::from(v))))
        .collect();
    let batch = client::encode_records([(key, a.value.map(Bytes::from), headers)], client::now_ms())?;
    let offset = c.produce(&a.topic, p, batch, -1).await?;
    Ok(json!({"topic": a.topic, "partition": p, "offset": offset}))
}

async fn consume(c: &mut Conn, a: ConsumeArgs, plan: Plan) -> Result<Value> {
    let n = c.partitions(&a.topic, false).await?;
    let parts: Vec<i32> = match a.partition {
        Some(p) if p >= n => anyhow::bail!("partition {p} does not exist ({} has {n})", a.topic),
        Some(p) => vec![p],
        None => (0..n).collect(),
    };
    let end = c.list_offsets(&a.topic, &parts, -1).await?;
    let from = match plan.start {
        Start::Offset(o) => vec![o],
        Start::Earliest => c.list_offsets(&a.topic, &parts, -2).await?,
        // -1 back from ListOffsets = no record at or after the timestamp: nothing to read.
        Start::Timestamp(t) => c
            .list_offsets(&a.topic, &parts, t)
            .await?
            .into_iter()
            .zip(&end)
            .map(|(o, e)| if o < 0 { *e } else { o })
            .collect(),
        Start::Last(k) => {
            let earliest = c.list_offsets(&a.topic, &parts, -2).await?;
            end.iter().zip(earliest).map(|(e, s)| (e - k).max(s)).collect()
        }
    };
    // Read up to the end offsets seen now, never wait for new records.
    let mut pos: Vec<(i32, i64, i64)> = parts.iter().zip(from).zip(&end).map(|((p, f), e)| (*p, f, *e)).collect();
    let (mut records, mut bytes, mut truncated) = (Vec::new(), 0usize, None);
    'outer: loop {
        let at: Vec<(i32, i64)> = pos.iter().filter(|(_, f, e)| f < e).map(|(p, f, _)| (*p, *f)).collect();
        if at.is_empty() {
            break;
        }
        let mut progress = false;
        for (p, _hw, recs) in c.fetch(&a.topic, &at, 100).await? {
            let Some(slot) = pos.iter_mut().find(|x| x.0 == p) else { continue }; // not asked for
            for r in recs.into_iter().filter(|r| r.offset < slot.2) {
                if records.len() >= plan.max_records {
                    truncated = Some("max_records");
                    break 'outer;
                }
                let mut rec = json!({"partition": p, "offset": r.offset, "timestamp": r.timestamp,
                                     "key": opt(&r.key, plan.max_value_bytes), "value": opt(&r.value, plan.max_value_bytes)});
                if !r.headers.is_empty() {
                    let h: Map<String, Value> =
                        r.headers.iter().map(|(k, v)| (k.to_string(), opt(v, plan.max_value_bytes))).collect();
                    rec["headers"] = Value::Object(h);
                }
                let size = rec.to_string().len();
                if bytes + size > plan.max_bytes {
                    truncated = Some("max_bytes");
                    break 'outer;
                }
                bytes += size;
                records.push(rec);
                slot.1 = r.offset + 1;
                progress = true;
            }
        }
        // Only control records / gaps left before the end (e.g. transaction markers).
        if !progress {
            break;
        }
    }
    let next: BTreeMap<String, i64> = pos.iter().map(|(p, f, _)| (p.to_string(), *f)).collect();
    let end: BTreeMap<String, i64> = pos.iter().map(|(p, _, e)| (p.to_string(), *e)).collect();
    let mut out = json!({"topic": a.topic, "count": records.len(), "records": records, "next": next, "end": end});
    if let Some(t) = truncated {
        out["truncated"] = json!(format!("stopped at {t}; continue from `next`"));
    }
    Ok(out)
}

async fn list_groups(c: &mut Conn) -> Result<Value> {
    let resp = c.call(ListGroupsRequest::default()).await?;
    check(resp.error_code, "list groups")?;
    let mut gs: Vec<(String, String, String)> = resp
        .groups
        .into_iter()
        .map(|g| (g.group_id.0.to_string(), g.group_state.to_string(), g.protocol_type.to_string()))
        .collect();
    gs.sort();
    let total = gs.len();
    let list =
        gs.into_iter().take(MAX_LISTED).map(|(g, s, t)| json!({"group": g, "state": s, "protocol_type": t})).collect();
    Ok(capped("groups", list, total))
}

async fn describe_group(c: &mut Conn, group: String) -> Result<Value> {
    let gid = GroupId(StrBytes::from_string(group.clone()));
    let d = c.call(DescribeGroupsRequest::default().with_groups(vec![gid.clone()])).await?;
    let g = d.groups.into_iter().next().ok_or_else(|| anyhow!("empty DescribeGroups response"))?;
    check(g.error_code, &format!("describe group {group}"))?;
    let members: Vec<Value> = g
        .members
        .iter()
        .take(MAX_LISTED)
        .map(|m| json!({"member_id": m.member_id.to_string(), "client_id": m.client_id.to_string(), "host": m.client_host.to_string()}))
        .collect();
    let o = c.call(OffsetFetchRequest::default().with_group_id(gid).with_topics(None)).await?;
    check(o.error_code, &format!("offsets of group {group}"))?;
    let mut offsets = Vec::new();
    let mut total_lag = 0;
    for t in o.topics {
        let name = t.name.0.to_string();
        let ps: Vec<_> = t.partitions.iter().filter(|p| p.error_code == 0 && p.committed_offset >= 0).collect();
        let ids: Vec<i32> = ps.iter().map(|p| p.partition_index).collect();
        if ids.is_empty() {
            continue;
        }
        let end = c.list_offsets(&name, &ids, -1).await?;
        for (p, e) in ps.iter().zip(end) {
            let lag = (e - p.committed_offset).max(0);
            total_lag += lag;
            offsets.push(json!({"topic": name, "partition": p.partition_index, "committed": p.committed_offset, "end": e, "lag": lag}));
        }
    }
    let n_offsets = offsets.len();
    offsets.truncate(MAX_LISTED);
    let mut out = capped("offsets", offsets, n_offsets);
    let m = out.as_object_mut().expect("invariant: capped() returns an object");
    m.remove("total");
    m.insert("group".into(), json!(group));
    m.insert("state".into(), json!(g.group_state.to_string()));
    m.insert("protocol_type".into(), json!(g.protocol_type.to_string()));
    m.insert("protocol".into(), json!(g.protocol_data.to_string()));
    m.insert("members".into(), json!(members));
    m.insert("member_count".into(), json!(g.members.len()));
    m.insert("total_lag".into(), json!(total_lag));
    Ok(out)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn args(f: impl FnOnce(&mut ConsumeArgs)) -> ConsumeArgs {
        let mut a = ConsumeArgs { topic: "t".into(), ..Default::default() };
        f(&mut a);
        a
    }

    #[test]
    fn consume_args() {
        let p = plan(&args(|_| {})).unwrap();
        assert_eq!(p, Plan { start: Start::Last(10), max_records: 20, max_bytes: 32 << 10, max_value_bytes: 2048 });
        assert!(plan(&args(|a| a.offset = Some(5))).unwrap_err().contains("needs partition"));
        assert_eq!(plan(&args(|a| (a.offset, a.partition) = (Some(5), Some(0)))).unwrap().start, Start::Offset(5));
        assert!(plan(&args(|a| (a.last, a.from_beginning) = (Some(3), Some(true)))).unwrap_err().contains("only one"));
        assert_eq!(plan(&args(|a| a.from_beginning = Some(false))).unwrap().start, Start::Last(10));
        assert!(plan(&args(|a| a.timestamp_ms = Some(-1))).is_err());
        assert!(plan(&args(|a| a.last = Some(0))).is_err());
        assert!(plan(&args(|a| a.partition = Some(-1))).is_err());
        // Caps are clamped, not trusted.
        let p = plan(&args(|a| {
            (a.max_records, a.max_bytes, a.max_value_bytes) = (Some(1_000_000), Some(usize::MAX), Some(usize::MAX))
        }))
        .unwrap();
        assert_eq!((p.max_records, p.max_bytes, p.max_value_bytes), (MAX_RECORDS, MAX_BYTES, MAX_BYTES));
        assert_eq!(plan(&args(|a| a.max_records = Some(0))).unwrap().max_records, 1);
    }

    #[test]
    fn topic_names() {
        assert!(valid_topic("orders.v1_x-y").is_ok());
        for bad in ["", ".", "..", "a b", "a/b", "é", &"x".repeat(250)] {
            assert!(valid_topic(bad).is_err(), "{bad:?}");
        }
    }

    #[test]
    fn render_truncates_and_marks() {
        assert_eq!(render(b"hello", 10), json!("hello"));
        assert_eq!(render(b"hello world", 5), json!({"text": "hello", "truncated_from_bytes": 11}));
        // A cut inside a multi-byte character keeps the valid prefix, still text.
        assert_eq!(render("héllo".as_bytes(), 2), json!({"text": "h", "truncated_from_bytes": 6}));
        assert_eq!(render(&[0xff, 0x00, 0x01], 10), json!({"base64": "/wAB"}));
        assert_eq!(render(&[0xff; 9], 3), json!({"base64": "////", "truncated_from_bytes": 9}));
    }

    #[test]
    fn write_tools_hidden_unless_allowed() {
        let names = |v: &Vayu| v.tool_router.list_all().into_iter().map(|t| t.name.to_string()).collect::<Vec<_>>();
        let ro = names(&Vayu::new("x:1", false));
        assert!(
            ro.contains(&"consume".into())
                && !ro.iter().any(|n| ["produce", "create_topic", "delete_topic"].contains(&n.as_str()))
        );
        assert_eq!(names(&Vayu::new("x:1", true)).len(), 8);
    }
}
