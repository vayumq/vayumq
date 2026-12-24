// SPDX-License-Identifier: AGPL-3.0-only
// Copyright (c) 2026 Cubiconix Technologies Private Limited

//! `vayu mcp`: a Model Context Protocol server so AI agents (Claude Code, Claude
//! Desktop, Cursor, ...) can inspect and use topics. It is a Kafka client
//! (crates/vayumq-client) against `--bootstrap`, so it works with VayuMQ and with any
//! Kafka-compatible broker. Transports: stdio (`vayu mcp`) and Streamable HTTP on
//! loopback (`vayu mcp --http ADDR`), both from the official `rmcp` SDK.
//!
//! Safe by default: write tools (create_topic, delete_topic, produce, reset_group_offsets) are
//! not even listed unless `--allow-writes` is given; delete_topic also needs the topic name
//! repeated as `confirm`, and reset_group_offsets only plans unless `dry_run: false`. Every read
//! result is capped in records and bytes so a big topic never floods the model's context, record
//! data passes through the console's masking rules, and every call can be written to an audit
//! log (`audit.rs`). Diagnosis tools (`cluster_health`, `diagnose_group`) turn metadata and lag
//! into plain-language findings (`diagnose.rs`).

mod audit;
mod diagnose;
mod ops;
mod remote;
mod settings;

use std::collections::{BTreeMap, HashMap};
use std::future::Future;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::{Duration, Instant};

use anyhow::{Context, Result, anyhow};
use base64::Engine;
use bytes::Bytes;
use rmcp::handler::server::{router::tool::ToolRouter, wrapper::Parameters};
use rmcp::model::{Implementation, ServerCapabilities, ServerConfig};
use rmcp::{ServerHandler, ServiceExt, schemars, tool, tool_handler, tool_router};
use serde::{Deserialize, Serialize};
use serde_json::{Map, Value, json};

use crate::audit::{Audit, ToolCall};
use crate::client;
use remote::{Meta, PartMeta, Remote, TopicMeta};
use settings::{ClusterCfg, Masker};

const CALL_TIMEOUT: Duration = Duration::from_secs(30);
const MAX_RECORDS: usize = 500;
const DEFAULT_RECORDS: usize = 20;
const MAX_BYTES: usize = 1 << 20;
const DEFAULT_BYTES: usize = 32 << 10;
const DEFAULT_VALUE_BYTES: usize = 2 << 10;
const DEFAULT_LAST: i64 = 10;
const MAX_LISTED: usize = 500;
const WRITE_TOOLS: [&str; 4] = ["create_topic", "delete_topic", "produce", "reset_group_offsets"];
const DEFAULT_SAMPLE_SECS: u64 = 10;
const MAX_SAMPLE_SECS: u64 = 60;

#[derive(clap::Args)]
pub struct Mcp {
    /// Serve Streamable HTTP at http://ADDR/mcp instead of stdio; loopback only
    #[arg(long, value_name = "ADDR")]
    http: Option<String>,
    /// Enable the write tools: create_topic, delete_topic, produce, reset_group_offsets
    #[arg(long)]
    allow_writes: bool,
    /// Append one JSON line per tool call (who, tool, arguments without record data, outcome)
    #[arg(long, value_name = "FILE", env = "VAYU_MCP_AUDIT_LOG")]
    audit_log: Option<PathBuf>,
    /// Console settings file whose masking rules apply to records the agent reads
    /// (default ~/.config/vayu/console.toml)
    #[arg(long, value_name = "FILE")]
    config: Option<PathBuf>,
}

/// What every MCP session shares: the write switch, the audit log and the masking rules.
#[derive(Clone)]
pub struct Opts {
    allow_writes: bool,
    audit: Option<Arc<Audit>>,
    mask: Masker,
}

impl Opts {
    /// `config`: the console settings file (missing = no masking rules).
    fn new(allow_writes: bool, audit_log: Option<&Path>, config: &Path) -> Result<Opts> {
        let audit = audit_log.map(Audit::file).transpose()?.map(Arc::new);
        let mask = Masker::new(&settings::load(config)?.masks)?;
        if let Some(path) = audit_log {
            tracing::info!("MCP audit log: {}", path.display());
        }
        Ok(Opts { allow_writes, audit, mask })
    }
}

/// stdio transport (default): the agent launches `vayu mcp` and talks JSON-RPC on stdin/stdout.
/// Nothing else may be written to stdout. With `--http ADDR`, Streamable HTTP instead.
pub async fn run(bootstrap: &str, a: Mcp) -> Result<()> {
    let config = a.config.clone().unwrap_or_else(settings::default_path);
    let opts = Opts::new(a.allow_writes, a.audit_log.as_deref(), &config)?;
    let sec = client::security();
    if let Some(addr) = &a.http {
        tracing_subscriber::fmt()
            .with_env_filter(tracing_subscriber::EnvFilter::try_from_default_env().unwrap_or_else(|_| "info".into()))
            .with_writer(std::io::stderr)
            .with_ansi(std::io::IsTerminal::is_terminal(&std::io::stderr()))
            .init();
        return serve_http(addr, bootstrap, opts, sec).await;
    }
    let who = sec.sasl.as_ref().map_or_else(|| "ANONYMOUS".to_string(), |s| format!("User:{}", s.1));
    let service = Vayu::new(bootstrap, &opts, sec, &who, "stdio").serve(rmcp::transport::stdio()).await?;
    service.waiting().await?;
    if let Some(audit) = opts.audit.and_then(Arc::into_inner) {
        audit.finish();
    }
    Ok(())
}

type Response = hyper::Response<http_body_util::combinators::BoxBody<Bytes, std::convert::Infallible>>;

/// Streamable HTTP transport at `http://<addr>/mcp`, for `vayu mcp --http`.
///
/// Without SASL in the global flags, anyone local may call it and calls run with those flags'
/// identity. With SASL, every request needs `Authorization: Basic`: that user and password become
/// the SASL login (same mechanism and TLS) of the user's own MCP service, so the cluster's ACLs
/// apply per user and sessions of one user are invisible to another.
async fn serve_http(addr: &str, bootstrap: &str, opts: Opts, sec: client::Security) -> Result<()> {
    use rmcp::transport::streamable_http_server::{
        StreamableHttpServerConfig, StreamableHttpService, session::local::LocalSessionManager,
    };

    let listener = tokio::net::TcpListener::bind(addr).await.with_context(|| format!("MCP listen on {addr}"))?;
    // Limit: loopback only (spec: transports/streamable-http "Security"); add the spec's OAuth
    // authorization (and TLS) before allowing other interfaces.
    if !listener.local_addr()?.ip().is_loopback() {
        anyhow::bail!("--http must bind a loopback address such as 127.0.0.1:9090, got {addr}");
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
    let mech = sec.sasl.as_ref().map(|s| s.0.clone());
    let anon = make(Vayu::new(bootstrap, &opts, sec.clone(), "ANONYMOUS", "http"));
    let users: Arc<Users<Svc>> = Arc::default();
    let (bootstrap, tls): (Arc<str>, _) = (bootstrap.into(), sec.tls);
    tracing::info!(
        "MCP (Streamable HTTP) on http://{addr}/mcp, writes {}, {}",
        if opts.allow_writes { "enabled" } else { "disabled" },
        if mech.is_some() { "each request logs in as its HTTP Basic user" } else { "no login" }
    );
    let service = move |peer: std::net::SocketAddr| {
        let (anon, users, make, bootstrap, tls, mech, opts) =
            (anon.clone(), users.clone(), make.clone(), bootstrap.clone(), tls.clone(), mech.clone(), opts.clone());
        hyper::service::service_fn(move |mut req: hyper::Request<hyper::body::Incoming>| {
            req.extensions_mut().insert(peer.ip());
            let (anon, users, make, bootstrap, tls, mech, opts) =
                (anon.clone(), users.clone(), make.clone(), bootstrap.clone(), tls.clone(), mech.clone(), opts.clone());
            async move {
                let Some(mech) = mech else {
                    return Ok::<_, std::convert::Infallible>(anon.handle(req).await);
                };
                let creds = req
                    .headers()
                    .get(hyper::header::AUTHORIZATION)
                    .and_then(|v| v.to_str().ok())
                    .and_then(|v| v.strip_prefix("Basic "))
                    .and_then(|b| base64::engine::general_purpose::STANDARD.decode(b.trim()).ok())
                    .and_then(|b| String::from_utf8(b).ok())
                    .and_then(|s| s.split_once(':').map(|(u, p)| (u.to_string(), p.to_string())));
                let Some((user, pass)) = creds else {
                    return Ok(error(401, "send Authorization: Basic with your cluster user and password"));
                };
                let sasl = Some((mech, user.clone(), pass.clone()));
                let sec = client::Security { tls, sasl };
                let made = users
                    .get(&user, &pass, login(&bootstrap, &sec), || {
                        make(Vayu::new(&bootstrap, &opts, sec.clone(), &format!("User:{user}"), "http"))
                    })
                    .await;
                Ok(match made {
                    Ok(svc) => svc.handle(req).await,
                    Err(401) => error(401, "the cluster refused this user name and password"),
                    Err(s) => error(s, "no bootstrap broker answered"),
                })
            }
        })
    };
    match crate::auth::http::serve(listener, None, "MCP", service).await {}
}

/// Log in to the first bootstrap broker that answers. Err: 401 refused, 502 none answered.
async fn login(bootstrap: &str, sec: &client::Security) -> Result<(), u16> {
    let Some((mech, user, pass)) = &sec.sasl else { return Ok(()) };
    let plain = client::Security { tls: sec.tls.clone(), sasl: None };
    for addr in bootstrap.split(',').map(str::trim).filter(|s| !s.is_empty()) {
        let Ok(Ok(mut c)) = tokio::time::timeout(CALL_TIMEOUT, client::Conn::connect_with(addr, &plain)).await else {
            continue;
        };
        return match tokio::time::timeout(CALL_TIMEOUT, c.authenticate(mech, user, pass)).await {
            Ok(Ok(())) => Ok(()),
            _ => Err(401),
        };
    }
    Err(502)
}

// Limit: logins kept per process (wrong passwords never add one); past it the least recently used
// is dropped: its MCP sessions end and its next request logs in again.
const MAX_USERS: usize = 256;
/// A kept login is checked with the cluster again after this, so a changed password stops working.
const LOGIN_TTL: Duration = Duration::from_secs(300);

/// Per-user MCP services over HTTP, keyed by (user, SHA-256 of password).
struct Users<S> {
    map: std::sync::Mutex<Logins<S>>,
}

struct Logins<S> {
    /// Service, when the login was last checked, and when it was last used (`clock`).
    by_key: HashMap<(String, Vec<u8>), (S, tokio::time::Instant, u64)>,
    clock: u64,
}

impl<S> Default for Users<S> {
    fn default() -> Self {
        Users { map: std::sync::Mutex::new(Logins { by_key: HashMap::new(), clock: 0 }) }
    }
}

impl<S: Clone> Users<S> {
    #[cfg(test)]
    fn len(&self) -> usize {
        self.map.lock().unwrap().by_key.len()
    }

    /// This login's service, made once `login` succeeds. Err: the HTTP status to answer with.
    async fn get(
        &self,
        user: &str,
        pass: &str,
        login: impl Future<Output = Result<(), u16>>,
        make: impl FnOnce() -> S,
    ) -> Result<S, u16> {
        let key = (user.to_string(), ring::digest::digest(&ring::digest::SHA256, pass.as_bytes()).as_ref().to_vec());
        {
            let mut m = self.map.lock().unwrap();
            m.clock += 1;
            let clock = m.clock;
            if let Some((svc, checked, used)) = m.by_key.get_mut(&key)
                && checked.elapsed() < LOGIN_TTL
            {
                *used = clock;
                return Ok(svc.clone());
            }
        }
        if let Err(status) = login.await {
            if status == 401 {
                self.map.lock().unwrap().by_key.remove(&key);
                tokio::time::sleep(crate::auth::FAILED_AUTH_DELAY).await;
            }
            return Err(status);
        }
        let mut m = self.map.lock().unwrap();
        m.clock += 1;
        let clock = m.clock;
        if m.by_key.len() >= MAX_USERS && !m.by_key.contains_key(&key) {
            let lru = m.by_key.iter().min_by_key(|(_, e)| e.2).map(|(k, _)| k.clone());
            m.by_key.remove(&lru.expect("invariant: full map"));
        }
        let now = tokio::time::Instant::now();
        let e = m.by_key.entry(key).or_insert_with(|| (make(), now, clock));
        (e.1, e.2) = (now, clock);
        Ok(e.0.clone())
    }
}

fn error(status: u16, msg: &str) -> Response {
    use http_body_util::BodyExt;
    hyper::Response::builder()
        .status(status)
        .header(hyper::header::CONTENT_TYPE, "application/json")
        .body(http_body_util::Full::new(Bytes::from(json!({ "error": msg }).to_string())).boxed())
        .expect("invariant: status and header are valid")
}

#[derive(Clone)]
pub struct Vayu {
    bootstrap: Arc<str>,
    allow_writes: bool,
    /// The client for any Kafka-compatible cluster: one connection per broker, each
    /// request sent to the partition leader or group coordinator it is for.
    remote: Arc<Remote>,
    mask: Masker,
    audit: Option<Arc<Audit>>,
    /// Who the calls run as, for the audit log: `User:<name>` or `ANONYMOUS`.
    who: Arc<str>,
    transport: &'static str,
    client_address: String,
    tool_router: ToolRouter<Vayu>,
}

impl Vayu {
    pub fn new(bootstrap: &str, opts: &Opts, sec: client::Security, who: &str, transport: &'static str) -> Vayu {
        let mut tool_router = Self::tool_router();
        if !opts.allow_writes {
            for t in WRITE_TOOLS {
                tool_router.remove_route(t);
            }
        }
        let cfg = ClusterCfg {
            name: "mcp".into(),
            bootstrap: bootstrap.into(),
            writes: opts.allow_writes,
            ..ClusterCfg::default()
        };
        Vayu {
            bootstrap: bootstrap.into(),
            allow_writes: opts.allow_writes,
            remote: Remote::with_security(cfg, sec),
            mask: opts.mask.clone(),
            audit: opts.audit.clone(),
            who: who.into(),
            transport,
            client_address: transport.into(),
            tool_router,
        }
    }

    /// Run one tool call and write its audit entry (when an audit log is configured).
    async fn audited(
        &self,
        tool: &'static str,
        args: Value,
        call: impl Future<Output = Result<String, String>>,
    ) -> Result<String, String> {
        let t0 = Instant::now();
        let res = call.await;
        if let Some(a) = &self.audit {
            a.tool(
                &self.who,
                &self.client_address,
                ToolCall {
                    transport: self.transport,
                    tool,
                    args: audit::redact(tool, args),
                    ok: res.is_ok(),
                    error: res.as_ref().err().cloned(),
                    ms: t0.elapsed().as_millis() as u64,
                    result_bytes: res.as_ref().map_or(0, String::len),
                },
            );
        }
        res
    }

    /// A broker call as a tool result: errors and timeouts become messages the model can act on.
    async fn call(&self, f: impl Future<Output = Result<Value>>) -> Result<String, String> {
        match tokio::time::timeout(CALL_TIMEOUT, f).await {
            Ok(r) => to_text(r),
            Err(_) => Err(format!("timed out after {CALL_TIMEOUT:?} talking to {}", self.bootstrap)),
        }
    }
}

#[derive(Deserialize, Serialize, schemars::JsonSchema)]
pub struct ListTopicsArgs {
    /// Only topics whose name contains this text
    contains: Option<String>,
}

#[derive(Deserialize, Serialize, schemars::JsonSchema)]
pub struct TopicArgs {
    /// Topic name
    topic: String,
}

#[derive(Deserialize, Serialize, schemars::JsonSchema)]
pub struct CreateTopicArgs {
    /// Topic name: letters, digits, '.', '_' and '-', at most 249 characters
    topic: String,
    /// Partition count (default: broker default)
    partitions: Option<i32>,
    /// Replication factor (default: broker default)
    replication_factor: Option<i16>,
}

#[derive(Deserialize, Serialize, schemars::JsonSchema)]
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

#[derive(Deserialize, Serialize, schemars::JsonSchema, Default)]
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

#[derive(Deserialize, Serialize, schemars::JsonSchema)]
pub struct GroupArgs {
    /// Consumer group id
    group: String,
}

#[derive(Deserialize, Serialize, schemars::JsonSchema)]
pub struct DeleteTopicArgs {
    /// Topic to delete
    topic: String,
    /// The topic name again, exactly: a guard against deleting the wrong topic
    confirm: String,
}

#[derive(Deserialize, Serialize, schemars::JsonSchema, Default)]
pub struct SearchArgs {
    /// Topic to search
    topic: String,
    /// Text to find, case-insensitive
    text: Option<String>,
    /// Where to look for `text`: any (default), key, value or headers
    look_in: Option<String>,
    /// Dot path of a field in JSON values, e.g. `customer.id` or `items.0.sku`. With `equals` the
    /// field must equal it; alone, the field must exist
    json_path: Option<String>,
    /// Value the `json_path` field must equal (numbers and booleans as written, e.g. 499 or true)
    equals: Option<String>,
    /// Only records with a timestamp at or before this (Unix epoch milliseconds)
    until_ms: Option<i64>,
    /// Only this partition (default: all)
    partition: Option<i32>,
    /// Search forward from the oldest retained records (default: the newest records, newest first)
    from_beginning: Option<bool>,
    /// Maximum matches to return (default 20, at most 500)
    max_records: Option<usize>,
    /// Records to examine at most (default 10000, at most 200000); `next` says where to continue
    scan_limit: Option<usize>,
    /// Longer keys, values and header values are cut to this many bytes (default 2048)
    max_value_bytes: Option<usize>,
}

#[derive(Deserialize, Serialize, schemars::JsonSchema)]
pub struct DiagnoseArgs {
    /// Consumer group id
    group: String,
    /// Seconds between the two lag samples used for rates and the trend (default 10, at most 60;
    /// 0 = one snapshot, no trend)
    sample_seconds: Option<u64>,
}

#[derive(Deserialize, Serialize, schemars::JsonSchema)]
pub struct ResetArgs {
    /// Consumer group id
    group: String,
    /// earliest, latest, offset (needs `offset`), shift (needs `by`) or time (needs `at_ms`)
    to: String,
    /// Target offset for to=offset (clamped to the partition's retained range)
    offset: Option<i64>,
    /// Records to move for to=shift: negative re-reads, positive skips
    by: Option<i64>,
    /// Timestamp for to=time (Unix epoch milliseconds): the first record at or after it
    at_ms: Option<i64>,
    /// Only this topic (default: every partition the group has committed)
    topic: Option<String>,
    /// Only these partitions of `topic`
    partitions: Option<Vec<i32>>,
    /// Plan only (default true). Set false to commit the new offsets; the group must have no
    /// running consumers, as with kafka-consumer-groups.sh --reset-offsets --execute
    dry_run: Option<bool>,
}

/// Search arguments as a message query (ops::ScanOpts / ops::Filter).
fn search_query(a: &SearchArgs) -> Result<HashMap<String, String>, String> {
    if a.text.as_deref().is_none_or(str::is_empty)
        && a.json_path.as_deref().is_none_or(str::is_empty)
        && a.until_ms.is_none()
    {
        return Err("give text, json_path or until_ms (to read without a filter use consume)".into());
    }
    if a.equals.is_some() && a.json_path.is_none() {
        return Err("equals needs json_path".into());
    }
    if a.partition.is_some_and(|p| p < 0) {
        return Err("partition must be >= 0".into());
    }
    let mut q = HashMap::new();
    let mut put = |k: &str, v: Option<String>| {
        if let Some(v) = v {
            q.insert(k.to_string(), v);
        }
    };
    put("q", a.text.clone());
    put("in", a.look_in.clone());
    put("path", a.json_path.clone());
    put("eq", a.equals.clone());
    put("until", a.until_ms.map(|t| t.to_string()));
    put("partition", a.partition.map(|p| p.to_string()));
    put("from", Some(if a.from_beginning == Some(true) { "earliest" } else { "latest" }.into()));
    put("limit", Some(a.max_records.unwrap_or(DEFAULT_RECORDS).to_string()));
    put("scan", a.scan_limit.map(|n| n.to_string()));
    put("value_bytes", Some(a.max_value_bytes.unwrap_or(DEFAULT_VALUE_BYTES).to_string()));
    Ok(q)
}

/// Reset arguments as a reset body (ops::ResetTo / ops::reset_scope).
fn reset_body(a: &ResetArgs) -> Value {
    json!({"to": a.to, "offset": a.offset, "by": a.by, "at": a.at_ms, "topic": a.topic, "partitions": a.partitions})
}

fn to_text(r: Result<Value>) -> Result<String, String> {
    r.map(|v| v.to_string()).map_err(|e| format!("{e:#}"))
}

/// Arguments as JSON for the audit log.
fn logged(a: &impl Serialize) -> Value {
    serde_json::to_value(a).unwrap_or(Value::Null)
}

#[tool_router]
impl Vayu {
    #[tool(
        description = "List topics with their partition counts.",
        annotations(read_only_hint = true, open_world_hint = false)
    )]
    async fn list_topics(&self, Parameters(a): Parameters<ListTopicsArgs>) -> Result<String, String> {
        self.audited("list_topics", logged(&a), self.call(list_topics(&self.remote, a))).await
    }

    #[tool(
        description = "Describe a topic: partitions with leader, replicas and earliest/latest offsets, message count, and non-default configs.",
        annotations(read_only_hint = true, open_world_hint = false)
    )]
    async fn describe_topic(&self, Parameters(a): Parameters<TopicArgs>) -> Result<String, String> {
        let args = logged(&a);
        self.audited("describe_topic", args, async {
            valid_topic(&a.topic)?;
            self.call(describe_topic(&self.remote, a.topic)).await
        })
        .await
    }

    #[tool(
        description = "Read records from a topic without joining a consumer group (no offsets are committed). \
            Start with one of: offset (with partition), timestamp_ms, from_beginning, or last (default: last 10 per partition). \
            Reads up to the current end and stops; results are capped by max_records and max_bytes, and long keys/values are cut. \
            Values are UTF-8 text, or {\"base64\": ...} for binary; cut ones are {\"text\"|\"base64\": ..., \"truncated_from_bytes\": N}. \
            `next` gives the offset to continue from per partition. Masking rules configured for the console apply. \
            To find specific records use search_messages.",
        annotations(read_only_hint = true, open_world_hint = false)
    )]
    async fn consume(&self, Parameters(a): Parameters<ConsumeArgs>) -> Result<String, String> {
        let args = logged(&a);
        self.audited("consume", args, async {
            valid_topic(&a.topic)?;
            let plan = plan(&a)?;
            self.call(consume(&self.remote, a, plan, &self.mask)).await
        })
        .await
    }

    #[tool(
        description = "Find records in a topic by text (in key, value or headers), by a JSON field (json_path, optionally equals), \
            or by time (until_ms). Scans the newest records first (or from_beginning) up to scan_limit records and returns the matches, \
            `scanned` (records examined) and `next` (offset to continue from per partition). Masking rules apply before matching.",
        annotations(read_only_hint = true, open_world_hint = false)
    )]
    async fn search_messages(&self, Parameters(a): Parameters<SearchArgs>) -> Result<String, String> {
        let args = logged(&a);
        self.audited("search_messages", args, async {
            valid_topic(&a.topic)?;
            let q = search_query(&a)?;
            self.call(self.remote.messages(&a.topic, &q, &self.mask)).await
        })
        .await
    }

    #[tool(
        description = "List consumer groups with their state.",
        annotations(read_only_hint = true, open_world_hint = false)
    )]
    async fn list_groups(&self) -> Result<String, String> {
        self.audited("list_groups", json!({}), self.call(self.remote.groups())).await
    }

    #[tool(
        description = "Describe a consumer group: state, members, and committed offset, end offset and lag per partition.",
        annotations(read_only_hint = true, open_world_hint = false)
    )]
    async fn describe_group(&self, Parameters(a): Parameters<GroupArgs>) -> Result<String, String> {
        let args = logged(&a);
        self.audited("describe_group", args, async {
            if a.group.is_empty() {
                return Err("group must not be empty".into());
            }
            let g = &a.group;
            self.call(async { self.remote.group(g).await?.ok_or_else(|| anyhow!("no group {g}")) }).await
        })
        .await
    }

    #[tool(
        description = "Diagnose a consumer group: samples lag twice (sample_seconds apart) and reports findings in plain words \
            with a severity (critical, warning, info): no running consumers, stuck or slow consumers, falling behind or catching up \
            (with rates and an estimate), rebalancing, idle consumers, partitions nobody consumes, and lag concentrated on one partition. \
            Also lists the partitions with the most lag and who owns them.",
        annotations(read_only_hint = true, open_world_hint = false)
    )]
    async fn diagnose_group(&self, Parameters(a): Parameters<DiagnoseArgs>) -> Result<String, String> {
        let args = logged(&a);
        self.audited("diagnose_group", args, async {
            if a.group.is_empty() {
                return Err("group must not be empty".into());
            }
            let secs = a.sample_seconds.unwrap_or(DEFAULT_SAMPLE_SECS).min(MAX_SAMPLE_SECS);
            let snap = || async {
                self.remote
                    .group(&a.group)
                    .await
                    .map_err(|e| format!("{e:#}"))?
                    .ok_or_else(|| format!("no group {}", a.group))
            };
            let first = snap().await?;
            if secs == 0 {
                return Ok(diagnose::group(&first, None).to_string());
            }
            let t0 = Instant::now();
            tokio::time::sleep(Duration::from_secs(secs)).await;
            let second = snap().await?;
            Ok(diagnose::group(&first, Some((&second, t0.elapsed().as_secs_f64()))).to_string())
        })
        .await
    }

    #[tool(
        description = "Check cluster health the way kafka-topics.sh --describe does: partitions without a live leader (unavailable), \
            below min.insync.replicas (acks=all writes fail), at min.insync.replicas (one more failure stops them), and \
            under-replicated; plus brokers and controller. Returns status healthy, degraded or critical and plain-language findings.",
        annotations(read_only_hint = true, open_world_hint = false)
    )]
    async fn cluster_health(&self) -> Result<String, String> {
        self.audited("cluster_health", json!({}), self.call(self.health())).await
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
        let args = logged(&a);
        self.audited("create_topic", args, async {
            valid_topic(&a.topic)?;
            if a.partitions.is_some_and(|p| p < 1) || a.replication_factor.is_some_and(|r| r < 1) {
                return Err("partitions and replication_factor must be at least 1".into());
            }
            let body = json!({"name": a.topic, "partitions": a.partitions, "replication_factor": a.replication_factor});
            self.call(self.remote.create_topic(&body)).await
        })
        .await
    }

    #[tool(
        description = "Delete a topic and all its records. Cannot be undone. `confirm` must repeat the topic name exactly; \
            ask the user before calling this.",
        annotations(read_only_hint = false, destructive_hint = true, idempotent_hint = true, open_world_hint = false)
    )]
    async fn delete_topic(&self, Parameters(a): Parameters<DeleteTopicArgs>) -> Result<String, String> {
        let args = logged(&a);
        self.audited("delete_topic", args, async {
            valid_topic(&a.topic)?;
            if a.confirm != a.topic {
                return Err(format!("not deleted: confirm must be exactly the topic name {:?}", a.topic));
            }
            self.call(self.remote.delete_topic(&a.topic)).await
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
        let args = logged(&a);
        self.audited("produce", args, async {
            valid_topic(&a.topic)?;
            self.call(produce(&self.remote, a)).await
        })
        .await
    }

    #[tool(
        description = "Move a consumer group's committed offsets, like kafka-consumer-groups.sh --reset-offsets. \
            Plans by default (dry_run true): returns per partition the current and new offset and lag before/after. \
            With dry_run false it commits them; the group must have no running consumers. Show the plan to the user first.",
        annotations(read_only_hint = false, destructive_hint = true, idempotent_hint = true, open_world_hint = false)
    )]
    async fn reset_group_offsets(&self, Parameters(a): Parameters<ResetArgs>) -> Result<String, String> {
        let args = logged(&a);
        self.audited("reset_group_offsets", args, async {
            if a.group.is_empty() {
                return Err("group must not be empty".into());
            }
            if let Some(t) = &a.topic {
                valid_topic(t)?;
            }
            if a.partitions.is_some() && a.topic.is_none() {
                return Err("partitions needs topic".into());
            }
            let execute = a.dry_run == Some(false);
            self.call(self.remote.reset(&a.group, &reset_body(&a), execute)).await
        })
        .await
    }
}

impl Vayu {
    async fn health(&self) -> Result<Value> {
        let m = self.remote.meta().await?;
        let parts: Vec<diagnose::Part> = m
            .topics
            .iter()
            .flat_map(|t| {
                t.parts.iter().map(|p| diagnose::Part {
                    topic: t.name.clone(),
                    p: p.p,
                    leader: p.leader,
                    replicas: p.replicas.clone(),
                    isr: p.isr.clone(),
                })
            })
            .collect();
        // min.insync.replicas matters only where it can exceed 1: topics with more than one replica.
        let mut min_isr = HashMap::new();
        for t in m.topics.iter().filter(|t| t.parts.iter().any(|p| p.replicas.len() > 1)).take(MAX_LISTED) {
            // Limit: one DescribeConfigs per replicated topic (first 500); batch the resources if clusters have thousands.
            if let Some(n) =
                self.remote.topic_config(&t.name, "min.insync.replicas").await?.and_then(|v| v.parse().ok())
            {
                min_isr.insert(t.name.clone(), n);
            }
        }
        let brokers: Vec<i32> = m.brokers.iter().map(|b| b.id).collect();
        Ok(diagnose::health(&brokers, m.controller, &parts, &min_isr))
    }
}

#[tool_handler(router = self.tool_router)]
impl ServerHandler for Vayu {
    async fn call_tool(
        &self,
        request: rmcp::model::CallToolRequestParams,
        context: rmcp::service::RequestContext<rmcp::RoleServer>,
    ) -> Result<rmcp::model::CallToolResponse, rmcp::ErrorData> {
        // HTTP sessions can span connections. Only take the peer IP from the request, never headers.
        let mut server = self.clone();
        if let Some(ip) =
            context.extensions.get::<hyper::http::request::Parts>().and_then(|p| p.extensions.get::<std::net::IpAddr>())
        {
            server.client_address = ip.to_string();
        }
        self.tool_router.call(rmcp::handler::server::tool::ToolCallContext::new(&server, request, context)).await
    }

    fn get_info(&self) -> ServerConfig {
        let mode = if self.allow_writes {
            "Write tools are enabled."
        } else {
            "Read-only: create_topic, delete_topic, produce and reset_group_offsets are disabled; the user can enable them with `vayu mcp --allow-writes`."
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

async fn list_topics(r: &Remote, a: ListTopicsArgs) -> Result<Value> {
    let m = r.meta().await?;
    let mut topics: Vec<&TopicMeta> =
        m.topics.iter().filter(|t| a.contains.as_deref().is_none_or(|s| t.name.contains(s))).collect();
    topics.sort_by(|x, y| x.name.cmp(&y.name));
    let total = topics.len();
    let list: Vec<Value> = topics
        .into_iter()
        .take(MAX_LISTED)
        .map(|t| {
            if t.internal {
                json!({"name": t.name, "partitions": t.parts.len(), "internal": true})
            } else {
                json!({"name": t.name, "partitions": t.parts.len()})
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

fn topic_meta<'a>(m: &'a Meta, topic: &str) -> Result<&'a TopicMeta> {
    m.topic(topic).ok_or_else(|| anyhow!("no topic {topic}"))
}

async fn describe_topic(r: &Remote, topic: String) -> Result<Value> {
    let m = r.meta().await?;
    let t = topic_meta(&m, &topic)?;
    let mut parts: Vec<&PartMeta> = t.parts.iter().collect();
    parts.sort_by_key(|p| p.p);
    let tps: Vec<(String, i32)> = parts.iter().map(|p| (topic.clone(), p.p)).collect();
    let (earliest, latest) = (r.offsets(&m, &tps, -2).await, r.offsets(&m, &tps, -1).await);
    let at = |o: &HashMap<(String, i32), i64>, p: i32| o.get(&(topic.clone(), p)).copied();
    let list: Vec<Value> = parts
        .iter()
        .take(MAX_LISTED)
        .map(|p| {
            json!({"partition": p.p, "leader": p.leader, "replicas": p.replicas, "isr": p.isr,
                   "earliest_offset": at(&earliest, p.p), "latest_offset": at(&latest, p.p)})
        })
        .collect();
    let messages: i64 = parts.iter().filter_map(|p| Some(at(&latest, p.p)? - at(&earliest, p.p)?)).sum();
    let mut out = capped("partitions", list, parts.len());
    let configs = match r.topic_configs(&topic).await {
        Ok(rows) => json!(
            rows.iter()
                .filter(|c| c["default"] == false)
                .filter_map(|c| Some((c["name"].as_str()?.to_string(), c["value"].clone())))
                .collect::<BTreeMap<_, _>>()
        ),
        Err(e) => json!(format!("configs unavailable: {e:#}")),
    };
    let o = out.as_object_mut().expect("invariant: capped() returns an object");
    o.insert("topic".into(), json!(topic));
    o.insert("topic_id".into(), json!(t.id));
    o.insert("messages".into(), json!(messages));
    o.insert("configs".into(), configs);
    Ok(out)
}

async fn produce(r: &Remote, a: ProduceArgs) -> Result<Value> {
    let body = json!({"key": a.key, "value": a.value, "tombstone": a.value.is_none(), "headers": a.headers,
                      "partition": a.partition});
    let mut v = r.produce(&a.topic, &body).await?;
    if let Some(o) = v.as_object_mut() {
        o.remove("scheduled");
    }
    Ok(v)
}

/// Read up to the end offsets seen at the start, from each partition's leader; never waits for
/// new records.
async fn consume(r: &Remote, a: ConsumeArgs, plan: Plan, mask: &Masker) -> Result<Value> {
    let m = r.meta().await?;
    let t = topic_meta(&m, &a.topic)?;
    let n = t.parts.len() as i32;
    let parts: Vec<i32> = match a.partition {
        Some(p) if p >= n => anyhow::bail!("partition {p} does not exist ({} has {n})", a.topic),
        Some(p) => vec![p],
        None => (0..n).collect(),
    };
    let tps: Vec<(String, i32)> = parts.iter().map(|p| (a.topic.clone(), *p)).collect();
    let at = |o: &HashMap<(String, i32), i64>, p: i32| o.get(&(a.topic.clone(), p)).copied();
    let ends = r.offsets(&m, &tps, -1).await;
    let end: Vec<i64> = parts
        .iter()
        .map(|p| at(&ends, *p).ok_or_else(|| anyhow!("can't read the end offset of {}-{p} (no leader?)", a.topic)))
        .collect::<Result<_>>()?;
    let earliest = || async { r.offsets(&m, &tps, -2).await };
    let from: Vec<i64> = match plan.start {
        Start::Offset(o) => vec![o],
        Start::Earliest => {
            let s = earliest().await;
            parts.iter().map(|p| at(&s, *p).unwrap_or(0)).collect()
        }
        // No record at or after the timestamp (missing or -1): nothing to read there.
        Start::Timestamp(ts) => {
            let by = r.offsets(&m, &tps, ts).await;
            parts.iter().zip(&end).map(|(p, e)| at(&by, *p).filter(|o| *o >= 0).unwrap_or(*e)).collect()
        }
        Start::Last(k) => {
            let s = earliest().await;
            parts.iter().zip(&end).map(|(p, e)| (e - k).max(at(&s, *p).unwrap_or(0))).collect()
        }
    };
    let mut pos: Vec<(i32, i64, i64)> = parts.iter().zip(from).zip(&end).map(|((p, f), e)| (*p, f, *e)).collect();
    let (mut records, mut bytes, mut truncated) = (Vec::new(), 0usize, None);
    'outer: for slot in pos.iter_mut() {
        while slot.1 < slot.2 {
            let recs = r.read(&m, &a.topic, slot.0, slot.1).await?;
            // Only control records / gaps left before the end (e.g. transaction markers).
            let Some(last) = recs.iter().map(|r| r.offset).max().filter(|o| *o >= slot.1) else { break };
            let (from, end) = (slot.1, slot.2);
            for rec in recs.into_iter().filter(|x| x.offset >= from && x.offset < end) {
                if records.len() >= plan.max_records {
                    truncated = Some("max_records");
                    break 'outer;
                }
                let rec_off = rec.offset;
                let rec = mask.apply(&a.topic, rec);
                let mut v = json!({"partition": slot.0, "offset": rec.offset, "timestamp": rec.timestamp,
                                   "key": opt(&rec.key, plan.max_value_bytes), "value": opt(&rec.value, plan.max_value_bytes)});
                if !rec.headers.is_empty() {
                    let h: Map<String, Value> =
                        rec.headers.iter().map(|(k, v)| (k.to_string(), opt(v, plan.max_value_bytes))).collect();
                    v["headers"] = Value::Object(h);
                }
                let size = v.to_string().len();
                if bytes + size > plan.max_bytes {
                    truncated = Some("max_bytes");
                    break 'outer;
                }
                bytes += size;
                records.push(v);
                slot.1 = rec_off + 1;
            }
            slot.1 = slot.1.max((last + 1).min(slot.2));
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

    #[tokio::test]
    async fn audit_success_keeps_sizes_and_omits_results() {
        let dir = std::env::temp_dir().join(format!("vayu-mcp-{}", uuid::Uuid::new_v4()));
        std::fs::create_dir(&dir).unwrap();
        let path = dir.join("events");
        let opts = Opts::new(false, Some(&path), &dir.join("config")).unwrap();
        let mut server = Vayu::new("localhost:9092", &opts, client::Security::default(), "User:test", "http");
        server.client_address = "::1".into();
        for (tool, args) in [("list_topics", json!({})), ("describe_group", json!({"group":"g"}))] {
            server.audited(tool, args, async { Ok("sensitive".into()) }).await.unwrap();
        }
        drop(server);
        Arc::into_inner(opts.audit.unwrap()).unwrap().finish();
        let text = std::fs::read_to_string(path).unwrap();
        assert!(!text.contains("sensitive"));
        let events: Vec<Value> = text.lines().map(|s| serde_json::from_str(s).unwrap()).collect();
        assert_eq!(events[0]["resource"], "kafka-cluster");
        assert_eq!(events[1]["resource"], "g");
        for e in events {
            assert_eq!(e["client_address"], "::1");
            assert_eq!(e["result_bytes"], 9);
            assert_eq!(e["outcome"], "success");
            assert_eq!(e["ok"], true);
        }
        std::fs::remove_dir_all(dir).unwrap();
    }

    #[test]
    fn write_tools_hidden_unless_allowed() {
        let names = |v: &Vayu| v.tool_router.list_all().into_iter().map(|t| t.name.to_string()).collect::<Vec<_>>();
        let mk = |w: bool| {
            let o = Opts { allow_writes: w, audit: None, mask: Masker::default() };
            Vayu::new("x:1", &o, client::Security::default(), "ANONYMOUS", "stdio")
        };
        let ro = names(&mk(false));
        assert!(ro.contains(&"consume".into()) && !ro.iter().any(|n| WRITE_TOOLS.contains(&n.as_str())));
        assert_eq!(ro.len(), 8);
        assert_eq!(names(&mk(true)).len(), 12);
    }

    #[test]
    fn http_flag() {
        #[derive(clap::Parser)]
        struct Cli {
            #[command(flatten)]
            mcp: Mcp,
        }
        let parse = |a: &[&str]| <Cli as clap::Parser>::try_parse_from(std::iter::once("mcp").chain(a.iter().copied()));
        assert_eq!(parse(&["--http", "127.0.0.1:9090"]).unwrap().mcp.http.as_deref(), Some("127.0.0.1:9090"));
        assert!(parse(&[]).unwrap().mcp.http.is_none()); // stdio
        assert!(parse(&["--http"]).is_err());
    }

    #[tokio::test(start_paused = true)]
    async fn http_users_get_own_services_after_login() {
        let users = Users::<String>::default();
        let ok = || async { Ok(()) };
        let a = users.get("alice", "pw", ok(), || "alice".into()).await.unwrap();
        let b = users.get("bob", "pw", ok(), || "bob".into()).await.unwrap();
        assert_eq!((a.as_str(), b.as_str()), ("alice", "bob"));
        // A known login is served from the map, without logging in again.
        let again = users.get("alice", "pw", async { panic!("logged in twice") }, || unreachable!()).await;
        assert_eq!(again.unwrap(), "alice");
        // A refused or unreachable login gets its status and no entry, even for a known user.
        assert_eq!(users.get("alice", "wrong", async { Err(401) }, || unreachable!()).await, Err(401));
        assert_eq!(users.get("carol", "pw", async { Err(502) }, || unreachable!()).await, Err(502));
        assert_eq!(users.len(), 2);
        // Full: the 257th login works and drops the least recently used one (bob).
        for i in 2..MAX_USERS {
            users.get(&format!("u{i}"), "pw", ok(), String::new).await.unwrap();
        }
        users.get("alice", "pw", async { panic!("logged in twice") }, || unreachable!()).await.unwrap();
        assert_eq!(users.get("dave", "pw", ok(), || "dave".into()).await.unwrap(), "dave");
        assert_eq!(users.len(), MAX_USERS);
        assert_eq!(
            users.get("alice", "pw", async { panic!("logged in twice") }, || unreachable!()).await.unwrap(),
            "alice"
        );
        assert_eq!(users.get("bob", "pw", ok(), || "bob again".into()).await.unwrap(), "bob again");
        // After LOGIN_TTL a login is checked with the cluster again: a changed password stops working.
        tokio::time::advance(LOGIN_TTL).await;
        assert_eq!(users.get("alice", "pw", async { Err(401) }, || unreachable!()).await, Err(401));
        assert_eq!(users.get("dave", "pw", ok(), || unreachable!()).await.unwrap(), "dave", "same service");
        assert_eq!(users.len(), MAX_USERS - 1);
    }
}
