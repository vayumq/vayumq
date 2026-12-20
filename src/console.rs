// SPDX-License-Identifier: AGPL-3.0-only
// Copyright (c) 2026 Cubiconix Technologies Private Limited

//! Web console: a small embedded UI plus a JSON API, in two modes with one UI.
//!
//! * Built-in (`vayu start --console`): served from the broker process, with full VayuMQ
//!   internals (console/local.rs) plus Prometheus `/metrics`.
//! * Standalone (`vayu console`): a console for any Kafka-compatible cluster (Apache Kafka,
//!   Redpanda, VayuMQ, ...) that talks to it only over the Kafka protocol (console/remote.rs).
//!
//! Both can hold several clusters (Settings → Clusters, saved to a 0600 TOML file by
//! console/settings.rs); the browser names one with `?cluster=ID` on every API call.
//!
//! Safety follows `vayu start --mcp` (mcp.rs `serve_http`): Host and Origin are checked against
//! DNS rebinding and cross-site requests; writes are off unless allowed (built-in:
//! `--console-allow-writes`; other clusters: their "writes allowed" setting). Every read is
//! capped in records and bytes like the MCP `consume` tool.
//!
//! Login: once users exist (built-in: the broker's SASL users; standalone: users in the config
//! directory, `vayu user add NAME --data-dir ~/.config/vayu`), or the console binds a
//! non-loopback address (which also needs HTTPS), every API call needs a session from
//! `POST /api/login`. The session cookie is HttpOnly + SameSite=Strict (+ Secure on HTTPS);
//! cross-site requests are already refused by the Origin check, and writes must be JSON (which
//! needs a CORS preflight we never grant). Scripts and Prometheus may send HTTP Basic instead.
//! On the built-in cluster a logged-in user sees and does only what the broker's ACLs allow;
//! other clusters enforce their own ACLs against the configured SASL user.
//! `--console-insecure-no-auth` keeps the no-login mode on any address.
//!
//! Enterprise seam: `Opts::ext` takes an [`Extension`] (SSO login, RBAC, audit log, fleet
//! views) from the private enterprise build; community passes None and never depends on it.
//! See docs/enterprise-console.md.

mod local;
pub(crate) mod ops;
pub(crate) mod remote;
pub(crate) mod settings;

use std::collections::HashMap;
use std::convert::Infallible;
use std::io::Write as _;
use std::path::PathBuf;
use std::sync::{Arc, Mutex, OnceLock, RwLock};
use std::time::{Duration, Instant};

use anyhow::{Context, Result};
use base64::Engine;
use bytes::Bytes;
use http_body_util::{BodyExt, Full, Limited, combinators::BoxBody};
use hyper::{Method, Request, Response, StatusCode, body::Incoming, header};
use serde_json::{Value, json};
use tokio::sync::watch;

use crate::auth::{Authz, Security, acl};
use crate::server::Broker;

pub use settings::{ClusterCfg, default_path as default_config_path};

use local::Local;
use remote::Remote;
use settings::{MaskRule, Masker, Settings};

const SESSION_COOKIE: &str = "vayu_session";
const SESSION_TTL: Duration = Duration::from_secs(12 * 3600);
const MAX_BODY: usize = 1 << 20;

pub struct Opts {
    pub addr: String,
    /// Built-in cluster: let the console create/delete topics, produce, edit and reset.
    pub allow_writes: bool,
    pub insecure_no_auth: bool,
    /// For the Connect panel.
    pub mcp: Option<String>,
    /// Login users (built-in: the broker's; standalone: the config directory's).
    pub sec: Arc<Security>,
    /// Serve HTTPS with this certificate.
    pub tls: Option<Arc<rustls::ServerConfig>>,
    /// Settings file (clusters, masking rules).
    pub config: PathBuf,
    /// Clusters given on the command line (`vayu console --bootstrap`); shown, never saved.
    pub extra: Vec<ClusterCfg>,
    /// The private enterprise build plugs in here; None in community.
    pub ext: Option<Arc<dyn Extension>>,
}

// ---------------------------------------------------------------------------
// Enterprise seam

pub type BoxFut<'a, T> = std::pin::Pin<Box<dyn std::future::Future<Output = T> + Send + 'a>>;

/// A request under `/ext/...`, handed to the extension as plain data.
#[allow(dead_code)] // read by the enterprise extension only
pub struct ExtRequest {
    pub method: String,
    pub path: String,
    pub query: HashMap<String, String>,
    pub headers: Vec<(String, String)>,
    pub body: Bytes,
    /// Signed-in principal, if any (e.g. "User:alice").
    pub principal: Option<String>,
}

pub struct ExtReply {
    pub status: u16,
    pub content_type: String,
    pub body: Vec<u8>,
    /// Redirect here (Location header).
    pub location: Option<String>,
    /// Start a console session for this principal (SSO callback), e.g. "User:alice@acme.com".
    pub login: Option<String>,
}

/// Hooks the enterprise console implements (SSO/OIDC, RBAC roles, audit log, fleet management).
/// Every method has a do-nothing default, so the seam can grow without breaking builds.
pub trait Extension: Send + Sync {
    /// Merged into `/api/features`: `{"edition": "enterprise", "nav": [{"id", "label", "path"}],
    /// "login_methods": [{"id", "label", "url"}], "enterprise": {"sso": true, ...}}`.
    fn features(&self) -> Value {
        json!({})
    }
    /// Handle `/ext/...` (login redirects and callbacks, extra API routes and pages).
    fn handle(&self, _req: ExtRequest) -> BoxFut<'_, Option<ExtReply>> {
        Box::pin(async { None })
    }
    /// RBAC: may `principal` do `action` ("topic.create", "group.reset", "settings.edit", ...)
    /// on `target` in `cluster`? None = no opinion (community rules apply).
    fn allow(&self, _principal: Option<&str>, _action: &str, _cluster: &str, _target: &str) -> Option<bool> {
        None
    }
    /// Audit log: called after every change made from the console, successful or not.
    fn audit(&self, _principal: Option<&str>, _action: &str, _cluster: &str, _target: &str, _ok: bool) {}
}

// ---------------------------------------------------------------------------

#[derive(Clone)]
enum Cluster {
    Local(Arc<Local>),
    Remote(Arc<Remote>),
}

impl Cluster {
    fn id(&self) -> &str {
        match self {
            Cluster::Local(_) => "local",
            Cluster::Remote(r) => &r.cfg.id,
        }
    }
    fn writes(&self) -> bool {
        match self {
            Cluster::Local(l) => l.allow_writes,
            Cluster::Remote(r) => r.cfg.writes,
        }
    }
}

struct Console {
    opts: Opts,
    /// Bound to a non-loopback address (with TLS + login, or insecure).
    public_bind: bool,
    /// Login sessions: token -> (principal, expiry).
    // Limit: in memory, so a restart logs everyone out; fine for a console.
    sessions: Mutex<HashMap<String, (Arc<str>, Instant)>>,
    local: Option<Arc<Local>>,
    /// Saved clusters (Settings), then the command line ones.
    remotes: RwLock<Vec<Arc<Remote>>>,
    saved: Mutex<Settings>,
    masker: RwLock<Masker>,
}

type Body = BoxBody<Bytes, Infallible>;

/// Serve the console; `b` is the built-in broker (None = standalone `vayu console`).
pub async fn serve(b: Option<Arc<Broker>>, opts: Opts) -> Result<()> {
    use hyper_util::rt::{TokioExecutor, TokioIo};
    use hyper_util::server::conn::auto::Builder;

    let listener =
        tokio::net::TcpListener::bind(&opts.addr).await.with_context(|| format!("console listen on {}", opts.addr))?;
    let public_bind = !listener.local_addr()?.ip().is_loopback();
    if public_bind && !opts.insecure_no_auth && opts.tls.is_none() {
        anyhow::bail!(
            "a non-loopback console ({}) needs HTTPS and a login: pass --ssl-cert/--ssl-key and create users \
             (vayu user add), or bind a loopback address such as 127.0.0.1:9080, or pass --console-insecure-no-auth",
            opts.addr
        );
    }
    if public_bind && !opts.insecure_no_auth && !opts.sec.has_users() {
        tracing::warn!("console on {} requires a login but there are no users yet (vayu user add)", opts.addr);
    }
    let saved = settings::load(&opts.config)?;
    let masker = Masker::new(&saved.masks)?;
    let mut remotes = vec![];
    for c in saved.clusters.iter().chain(&opts.extra) {
        match Remote::new(c.clone()) {
            Ok(r) => remotes.push(r),
            Err(e) => tracing::warn!("console: cluster {}: {e:#}", c.name),
        }
    }
    let scheme = if opts.tls.is_some() { "https" } else { "http" };
    let local = b.map(|b| Local::start(b, opts.allow_writes, opts.mcp.clone(), opts.sec.clone()));
    tracing::info!(
        "console on {scheme}://{}{}, {} other cluster(s), settings in {}",
        opts.addr,
        match &local {
            Some(l) => format!(" (built-in cluster, writes {})", if l.allow_writes { "enabled" } else { "disabled" }),
            None => String::new(),
        },
        remotes.len(),
        opts.config.display()
    );
    let acceptor = opts.tls.clone().map(tokio_rustls::TlsAcceptor::from);
    let c = Arc::new(Console {
        opts,
        public_bind,
        sessions: Mutex::new(HashMap::new()),
        local,
        remotes: RwLock::new(remotes),
        saved: Mutex::new(saved),
        masker: RwLock::new(masker),
    });
    loop {
        let (sock, peer) = listener.accept().await?;
        let (c, acceptor) = (c.clone(), acceptor.clone());
        tokio::spawn(async move {
            let svc = hyper::service::service_fn(move |req| {
                let c = c.clone();
                async move { Ok::<_, Infallible>(c.handle(req, peer.ip()).await) }
            });
            let _ = match acceptor {
                None => Builder::new(TokioExecutor::new()).serve_connection(TokioIo::new(sock), svc).await,
                Some(a) => match tokio::time::timeout(Duration::from_secs(10), a.accept(sock)).await {
                    Ok(Ok(tls)) => Builder::new(TokioExecutor::new()).serve_connection(TokioIo::new(tls), svc).await,
                    _ => return,
                },
            };
        });
    }
}

// ---------------------------------------------------------------------------
// HTTP

fn full(status: StatusCode, ctype: &str, body: impl Into<Bytes>) -> Response<Body> {
    Response::builder().status(status).header(header::CONTENT_TYPE, ctype).body(Full::new(body.into()).boxed()).unwrap()
}

fn ok(v: Value) -> Response<Body> {
    full(StatusCode::OK, "application/json", v.to_string())
}

fn err(status: StatusCode, msg: impl std::fmt::Display) -> Response<Body> {
    full(status, "application/json", json!({ "error": msg.to_string() }).to_string())
}

fn res(r: Result<Value>) -> Response<Body> {
    match r {
        Ok(v) => ok(v),
        Err(e) => err(StatusCode::BAD_REQUEST, format!("{e:#}")),
    }
}

fn opt(r: Result<Option<Value>>, what: &str) -> Response<Body> {
    match r {
        Ok(Some(v)) => ok(v),
        Ok(None) => err(StatusCode::NOT_FOUND, format!("no {what}")),
        Err(e) => err(StatusCode::BAD_GATEWAY, format!("{e:#}")),
    }
}

/// Host header names this server may be reached by (DNS rebinding defense).
pub(crate) fn host_ok(host: &str) -> bool {
    let name = match host.strip_prefix('[') {
        Some(v6) => v6.split(']').next().unwrap_or(""),
        None => host.rsplit_once(':').map_or(host, |(h, _)| h),
    };
    matches!(name, "localhost" | "127.0.0.1" | "::1")
}

/// Origin allowed: absent (non-browser clients) or a loopback page; on a non-loopback bind
/// also the page this server was reached as.
pub(crate) fn origin_ok(origin: Option<&str>, host: &str, remote: bool) -> bool {
    let Some(o) = origin else { return true };
    let Some(rest) = o.strip_prefix("http://").or_else(|| o.strip_prefix("https://")) else { return false };
    host_ok(rest) || (remote && rest == host)
}

pub(crate) async fn basic_login(
    headers: &hyper::HeaderMap,
    ip: std::net::IpAddr,
    sec: &Arc<Security>,
) -> Option<String> {
    let basic = headers.get(header::AUTHORIZATION).and_then(|v| v.to_str().ok()).and_then(|v| v.strip_prefix("Basic "));
    if let Some((u, p)) = basic
        .and_then(|b| base64::engine::general_purpose::STANDARD.decode(b.trim()).ok())
        .and_then(|b| String::from_utf8(b).ok())
        .and_then(|s| s.split_once(':').map(|(u, p)| (u.to_string(), p.to_string())))
        && sec.login(ip, &u, &p).await
    {
        return Some(u);
    }
    None
}

fn cookie(req: &Request<Incoming>, name: &str) -> Option<String> {
    req.headers().get_all(header::COOKIE).iter().filter_map(|v| v.to_str().ok()).flat_map(|v| v.split(';')).find_map(
        |kv| {
            let (k, v) = kv.trim().split_once('=')?;
            (k == name).then(|| v.to_string())
        },
    )
}

fn is_json(req: &Request<Incoming>) -> bool {
    req.headers()
        .get(header::CONTENT_TYPE)
        .and_then(|v| v.to_str().ok())
        .is_some_and(|v| v.starts_with("application/json"))
}

// The error is the ready-to-send HTTP response; boxing it would only add an allocation per request.
#[allow(clippy::result_large_err)]
async fn json_body(req: Request<Incoming>) -> Result<Value, Response<Body>> {
    let body = match Limited::new(req.into_body(), MAX_BODY).collect().await {
        Ok(b) => b.to_bytes(),
        Err(e) => return Err(err(StatusCode::PAYLOAD_TOO_LARGE, e)),
    };
    if body.is_empty() {
        return Ok(json!({}));
    }
    serde_json::from_slice(&body).map_err(|e| err(StatusCode::BAD_REQUEST, format!("bad JSON: {e}")))
}

/// Server-Sent Events: the history first, then every new sample.
fn sse(history: Vec<Value>, mut rx: watch::Receiver<Arc<str>>) -> Response<Body> {
    let (mut tx, body) = http_body_util::channel::Channel::<Bytes, Infallible>::new(4);
    tokio::spawn(async move {
        let first = format!("retry: 2000\nevent: history\ndata: {}\n\n", Value::Array(history));
        if tx.send_data(first.into()).await.is_err() {
            return;
        }
        rx.mark_unchanged();
        while rx.changed().await.is_ok() {
            let msg = format!("data: {}\n\n", &**rx.borrow_and_update());
            if tx.send_data(msg.into()).await.is_err() {
                return; // browser went away
            }
        }
    });
    stream_response(body)
}

fn stream_response(body: http_body_util::channel::Channel<Bytes, Infallible>) -> Response<Body> {
    Response::builder()
        .header(header::CONTENT_TYPE, "text/event-stream")
        .header("x-accel-buffering", "no")
        .body(body.boxed())
        .unwrap()
}

impl Console {
    async fn handle(self: Arc<Self>, req: Request<Incoming>, ip: std::net::IpAddr) -> Response<Body> {
        let host = req.headers().get(header::HOST).and_then(|h| h.to_str().ok()).unwrap_or("").to_string();
        let origin = req.headers().get(header::ORIGIN).map(|o| o.to_str().unwrap_or("invalid"));
        // A remote console is reached by its real name; its login cookie is the rebinding defense there.
        if !self.public_bind && !host_ok(&host) {
            return err(StatusCode::FORBIDDEN, "Host not allowed (the console only answers to localhost)");
        }
        if !origin_ok(origin, &host, self.public_bind) {
            return err(StatusCode::FORBIDDEN, "Origin not allowed");
        }
        let mut resp = self.route(req, ip).await;
        let h = resp.headers_mut();
        for (k, v) in [
            (
                "content-security-policy",
                "default-src 'self'; img-src 'self' data:; style-src 'self'; frame-ancestors 'none'; base-uri 'none'; form-action 'none'",
            ),
            ("x-content-type-options", "nosniff"),
            ("referrer-policy", "no-referrer"),
            ("cache-control", "no-store"),
        ] {
            h.entry(k).or_insert(v.parse().unwrap());
        }
        resp
    }

    fn login_required(&self) -> bool {
        !self.opts.insecure_no_auth && (self.public_bind || self.opts.sec.has_users())
    }

    fn session(&self, principal: &str) -> String {
        let token: String = crate::auth::scram::random(32).iter().map(|b| format!("{b:02x}")).collect();
        let mut m = self.sessions.lock().unwrap();
        if m.len() > 10_000 {
            m.retain(|_, (_, exp)| *exp > Instant::now());
        }
        m.insert(token.clone(), (principal.into(), Instant::now() + SESSION_TTL));
        let secure = if self.opts.tls.is_some() { "; Secure" } else { "" };
        format!(
            "{SESSION_COOKIE}={token}; Path=/; HttpOnly; SameSite=Strict; Max-Age={}{secure}",
            SESSION_TTL.as_secs()
        )
    }

    /// The caller's principal from the session cookie or HTTP Basic. Ok(None) = no login needed.
    async fn who(&self, req: &Request<Incoming>, ip: std::net::IpAddr) -> Result<Option<Authz>, ()> {
        let az = |p: Arc<str>| Authz { sec: self.opts.sec.clone(), principal: p, host: ip.to_string().into() };
        if let Some(t) = cookie(req, SESSION_COOKIE) {
            let mut m = self.sessions.lock().unwrap();
            match m.get(&t) {
                Some((p, exp)) if *exp > Instant::now() => return Ok(Some(az(p.clone()))),
                Some(_) => {
                    m.remove(&t);
                }
                None => {}
            }
        }
        if !self.login_required() {
            return Ok(None);
        }
        if let Some(u) = basic_login(req.headers(), ip, &self.opts.sec).await {
            return Ok(Some(az(format!("User:{u}").into())));
        }
        Err(())
    }

    async fn login(&self, req: Request<Incoming>, ip: std::net::IpAddr) -> Response<Body> {
        if !is_json(&req) {
            return err(StatusCode::UNSUPPORTED_MEDIA_TYPE, "send Content-Type: application/json");
        }
        let v: Value =
            match Limited::new(req.into_body(), 4096).collect().await.map(|b| serde_json::from_slice(&b.to_bytes())) {
                Ok(Ok(v)) => v,
                _ => return err(StatusCode::BAD_REQUEST, "send {\"username\": ..., \"password\": ...}"),
            };
        let (Some(u), Some(p)) = (v["username"].as_str(), v["password"].as_str()) else {
            return err(StatusCode::BAD_REQUEST, "send {\"username\": ..., \"password\": ...}");
        };
        if !self.opts.sec.login(ip, u, p).await {
            tracing::info!("console: failed login from {ip}");
            return err(StatusCode::UNAUTHORIZED, "wrong user name or password");
        }
        let mut r = ok(json!({"user": u}));
        r.headers_mut().insert(header::SET_COOKIE, self.session(&format!("User:{u}")).parse().unwrap());
        r
    }

    fn features(&self) -> Value {
        let mut f = json!({"edition": "community", "nav": [], "login_methods": [],
                           "enterprise": {"sso": false, "rbac": false, "audit": false, "fleet": false},
                           "builtin": self.local.is_some()});
        if let (Some(ext), Value::Object(f)) = (&self.opts.ext, &mut f)
            && let Value::Object(more) = ext.features()
        {
            f.extend(more);
        }
        f
    }

    fn clusters_list(&self) -> Vec<Cluster> {
        let mut v: Vec<Cluster> = self.local.iter().cloned().map(Cluster::Local).collect();
        v.extend(self.remotes.read().unwrap().iter().cloned().map(Cluster::Remote));
        v
    }

    fn cluster(&self, id: Option<&str>) -> Option<Cluster> {
        let all = self.clusters_list();
        match id.filter(|s| !s.is_empty()) {
            None => all.into_iter().next(),
            Some(id) => all.into_iter().find(|c| c.id() == id),
        }
    }

    async fn clusters(&self) -> Value {
        let cli: Vec<String> = self.opts.extra.iter().map(|c| c.id.clone()).collect();
        let mut out = vec![];
        if let Some(l) = &self.local {
            out.push(json!({"id": "local", "name": "This broker", "kind": "vayumq", "kind_label": "VayuMQ", "bootstrap": format!("{}:{}", l.b.host, l.b.port),
                            "writes": l.allow_writes, "source": "built-in", "status": "ok"}));
        }
        let remotes: Vec<Arc<Remote>> = self.remotes.read().unwrap().clone();
        let mut set = tokio::task::JoinSet::new();
        for (i, r) in remotes.into_iter().enumerate() {
            set.spawn(async move {
                let m = tokio::time::timeout(Duration::from_secs(4), r.meta()).await;
                let (kind, status) = match m {
                    Ok(Ok(m)) => (Some(ops::detect_kind(m.cluster_id.as_deref())), Ok(())),
                    Ok(Err(e)) => (None, Err(format!("{e:#}"))),
                    Err(_) => (None, Err("no answer within 4 s".to_string())),
                };
                (i, r.cfg.clone(), kind, status)
            });
        }
        let mut rows: Vec<_> = set.join_all().await;
        rows.sort_by_key(|r| r.0);
        for (_, c, kind, status) in rows {
            out.push(json!({"id": c.id, "name": c.name, "kind": kind, "kind_label": kind.map(ops::kind_label), "bootstrap": c.bootstrap, "writes": c.writes,
                            "source": if cli.contains(&c.id) { "command line" } else { "settings" },
                            "status": if status.is_ok() { "ok" } else { "error" }, "error": status.err()}));
        }
        json!({"clusters": out})
    }

    /// Hand `/ext/...` to the enterprise extension.
    async fn ext(&self, req: Request<Incoming>, ip: std::net::IpAddr) -> Response<Body> {
        let Some(ext) = self.opts.ext.clone() else { return err(StatusCode::NOT_FOUND, "not found") };
        let principal = self.who(&req, ip).await.ok().flatten().map(|w| w.principal.to_string());
        let headers = req
            .headers()
            .iter()
            .filter(|(k, _)| *k != header::COOKIE && *k != header::AUTHORIZATION)
            .map(|(k, v)| (k.to_string(), v.to_str().unwrap_or("").to_string()))
            .collect();
        let (method, path, query) =
            (req.method().to_string(), req.uri().path().to_string(), parse_query(req.uri().query().unwrap_or("")));
        let body = Limited::new(req.into_body(), MAX_BODY).collect().await.map(|b| b.to_bytes()).unwrap_or_default();
        let Some(r) = ext.handle(ExtRequest { method, path, query, headers, body, principal }).await else {
            return err(StatusCode::NOT_FOUND, "not found");
        };
        let mut resp = full(StatusCode::from_u16(r.status).unwrap_or(StatusCode::OK), &r.content_type, r.body);
        if let Some(l) = r.location.and_then(|l| l.parse().ok()) {
            resp.headers_mut().insert(header::LOCATION, l);
        }
        if let Some(p) = r.login {
            resp.headers_mut().insert(header::SET_COOKIE, self.session(&p).parse().unwrap());
        }
        resp
    }

    /// RBAC hook + audit hook around one change.
    fn allowed(&self, who: Option<&Authz>, action: &str, cluster: &str, target: &str) -> bool {
        let p = who.map(|w| w.principal.to_string());
        self.opts.ext.as_ref().and_then(|e| e.allow(p.as_deref(), action, cluster, target)) != Some(false)
    }

    fn audit(&self, who: Option<&Authz>, action: &str, cluster: &str, target: &str, r: &Response<Body>) {
        let ok = r.status().is_success();
        let p = who.map(|w| w.principal.to_string());
        tracing::info!(
            "console audit: {} {action} {cluster}/{target}: {}",
            p.as_deref().unwrap_or("local user"),
            if ok { "ok" } else { "failed" }
        );
        if let Some(e) = &self.opts.ext {
            e.audit(p.as_deref(), action, cluster, target, ok);
        }
    }

    async fn route(self: Arc<Self>, req: Request<Incoming>, ip: std::net::IpAddr) -> Response<Body> {
        let path = req.uri().path().to_string();
        let query = parse_query(req.uri().query().unwrap_or(""));
        let segs: Vec<String> = path.trim_matches('/').split('/').map(pct_decode).collect();
        let segs: Vec<&str> = segs.iter().map(String::as_str).collect();
        let gzip = req
            .headers()
            .get(header::ACCEPT_ENCODING)
            .and_then(|v| v.to_str().ok())
            .is_some_and(|v| v.contains("gzip"));
        let method = req.method().clone();
        match (&method, segs.as_slice()) {
            (&Method::POST, ["api", "login"]) => return self.login(req, ip).await,
            (&Method::POST, ["api", "logout"]) => {
                if let Some(t) = cookie(&req, SESSION_COOKIE) {
                    self.sessions.lock().unwrap().remove(&t);
                }
                let mut r = ok(json!({"user": null}));
                r.headers_mut().insert(
                    header::SET_COOKIE,
                    format!("{SESSION_COOKIE}=; Path=/; HttpOnly; SameSite=Strict; Max-Age=0").parse().unwrap(),
                );
                return r;
            }
            (_, ["ext", ..]) => return self.ext(req, ip).await,
            _ => {}
        }
        let api = matches!(segs.first(), Some(&"api") | Some(&"metrics"));
        let who = match self.who(&req, ip).await {
            Ok(w) => w,
            Err(()) if api && !matches!(segs.get(1), Some(&"session") | Some(&"features")) => {
                return err(StatusCode::UNAUTHORIZED, "login required");
            }
            Err(()) => None, // static assets (the login page), /api/session and /api/features
        };
        match segs.as_slice() {
            ["api", "session"] => {
                let f = self.features();
                return ok(
                    json!({"login_required": self.login_required(), "user": who.as_ref().map(|w| w.principal.strip_prefix("User:").unwrap_or(&w.principal).to_string()),
                                 "login_methods": f["login_methods"], "edition": f["edition"]}),
                );
            }
            ["api", "features"] => return ok(self.features()),
            _ => {}
        }
        if method != Method::GET && method != Method::HEAD && method != Method::DELETE && !is_json(&req) {
            // A JSON content type can't be sent cross-site without a CORS preflight, which we never answer.
            return err(StatusCode::UNSUPPORTED_MEDIA_TYPE, "send Content-Type: application/json");
        }
        // ACLs of the logged-in principal on the built-in broker (no login = everything allowed).
        let host = ip.to_string();
        let may = |op: i8, rt: i8, name: &str| {
            self.opts.sec.check(who.as_ref().map(|w| &*w.principal), &host, op, rt, Some(name))
        };
        if segs.first() == Some(&"api") && segs.get(1) == Some(&"settings") {
            return self
                .settings_route(
                    req,
                    &method,
                    &segs[2..],
                    who.as_ref(),
                    may(acl::ALTER, acl::CLUSTER, acl::CLUSTER_NAME),
                )
                .await;
        }
        if segs.as_slice() == ["api", "clusters"] {
            return ok(self.clusters().await);
        }
        if !api {
            return match method {
                Method::GET | Method::HEAD => asset(&path, gzip),
                _ => err(StatusCode::NOT_FOUND, "not found"),
            };
        }
        let Some(cluster) = self.cluster(query.get("cluster").map(String::as_str)) else {
            return full(
                StatusCode::NOT_FOUND,
                "application/json",
                json!({"error": "no cluster yet: add one in Settings", "setup": true}).to_string(),
            );
        };
        // Changes: writes must be allowed for this cluster, and the extension (RBAC) must agree.
        // A reset preview (dry run) is a read.
        let preview = matches!(
            segs.as_slice(),
            ["api", "groups", _, "reset", "preview"] | ["api", "registry", "compatibility", ..]
        );
        if method != Method::GET && method != Method::HEAD && !preview && !cluster.writes() {
            return err(
                StatusCode::FORBIDDEN,
                match cluster {
                    Cluster::Local(_) => {
                        "the console is read-only; restart with --console-allow-writes to enable writes"
                    }
                    Cluster::Remote(r) if r.cfg.id.starts_with("cli-") => {
                        "this cluster is read-only in the console; start `vayu console` with --allow-writes to change it"
                    }
                    Cluster::Remote(_) => {
                        "this cluster is read-only in the console; allow changes for it in Settings → Clusters"
                    }
                },
            );
        }
        let action = action_name(&method, &segs);
        let target = segs.get(2).copied().unwrap_or("");
        if let Some(a) = action
            && !self.allowed(who.as_ref(), a, cluster.id(), target)
        {
            return err(StatusCode::FORBIDDEN, "not allowed by your role");
        }
        let cid = cluster.id().to_string();
        let resp = match (cluster, segs.as_slice()) {
            (Cluster::Local(_), ["api", "registry", rest @ ..]) => registry_call(req, rest, &query).await,
            (Cluster::Remote(_), ["api", "registry", ..]) => err(
                StatusCode::NOT_FOUND,
                "Schemas are shown for the built-in console (vayu start --console --schema-registry)",
            ),
            (cluster, _) => match cluster {
                // Prometheus and the scheduler are per node; everything else needs the whole cluster.
                Cluster::Local(l) => match l.cluster_view(&l.az(who.as_ref())) {
                    Some(r) if !matches!(segs.as_slice(), ["metrics"] | ["api", "schedule"]) => {
                        self.remote_route(r, req, method, &segs, &query).await
                    }
                    _ => self.local_route(l, req, method, &segs, &query, who.as_ref(), &host, &may).await,
                },
                Cluster::Remote(r) => self.remote_route(r, req, method, &segs, &query).await,
            },
        };
        if let Some(a) = action {
            self.audit(who.as_ref(), a, &cid, target, &resp);
        }
        resp
    }

    async fn local_route(
        &self,
        l: Arc<Local>,
        req: Request<Incoming>,
        method: Method,
        segs: &[&str],
        query: &HashMap<String, String>,
        who: Option<&Authz>,
        host: &str,
        may: &(dyn Fn(i8, i8, &str) -> bool + Sync),
    ) -> Response<Body> {
        let forbidden = || err(StatusCode::FORBIDDEN, "not authorized (ACL)");
        let cluster_ok = may(acl::DESCRIBE, acl::CLUSTER, acl::CLUSTER_NAME);
        match segs {
            ["api", "overview" | "events" | "schedule" | "security" | "brokers" | "bundle" | "reassignments", ..]
            | ["metrics"]
                if !cluster_ok =>
            {
                return forbidden();
            }
            ["api", "topics", t, ..] if !may(acl::DESCRIBE, acl::TOPIC, t) => return forbidden(),
            ["api", "topics", t, "messages" | "tail"] if !may(acl::READ, acl::TOPIC, t) => return forbidden(),
            ["api", "topics", t, "produce"] if !may(acl::WRITE, acl::TOPIC, t) => return forbidden(),
            ["api", "groups", g, ..] if !may(acl::DESCRIBE, acl::GROUP, g) => return forbidden(),
            ["api", "topics", t] if method == Method::DELETE && !may(acl::DELETE, acl::TOPIC, t) => return forbidden(),
            _ => {}
        }
        let az = || l.az(who);
        // Direct create/delete run under the HTTP identity, even in no-login mode.
        let caller = || {
            who.cloned().unwrap_or_else(|| Authz {
                sec: l.sec.clone(),
                principal: "User:ANONYMOUS".into(),
                host: host.into(),
            })
        };
        let mask = self.masker.read().unwrap().clone();
        match (method, segs) {
            (Method::GET, ["api", "overview"]) => ok(l.overview()),
            (Method::GET, ["api", "events"]) => {
                let (h, rx) = l.watch();
                sse(h, rx)
            }
            (Method::GET, ["api", "topics"]) => ok(l.topics(may)),
            (Method::GET, ["api", "topics", t]) => {
                l.topic(t).await.map_or_else(|| err(StatusCode::NOT_FOUND, format!("no topic {t}")), ok)
            }
            (Method::GET, ["api", "topics", t, "messages"]) => {
                res(decode_wire(l.messages(t, query, &mask).await, t, &mask).await)
            }
            (Method::GET, ["api", "topics", t, "tail"]) => {
                tail(Cluster::Local(l.clone()), t.to_string(), query.clone(), mask)
            }
            (Method::GET, ["api", "groups"]) => {
                ok(l.groups(&|g: &str| cluster_ok || may(acl::DESCRIBE, acl::GROUP, g)).await)
            }
            (Method::GET, ["api", "groups", g]) => {
                l.group(g).await.map_or_else(|| err(StatusCode::NOT_FOUND, format!("no group {g}")), ok)
            }
            (Method::GET, ["api", "schedule"]) => ok(l.schedule()),
            (Method::GET, ["api", "security"]) => ok(l.security(who, self.login_required())),
            (Method::GET, ["api", "brokers"]) => ok(l.brokers()),
            (Method::GET, ["api", "reassignments"]) => res(l.reassignments(&az())),
            (Method::GET, ["api", "bundle"]) => ok(bundle_local(&l, who, self.login_required(), may).await),
            (Method::GET, ["api", "brokers", id, "configs"]) => res(match id.parse() {
                Ok(id) => l.broker_configs(id).await,
                Err(_) => Err(anyhow::anyhow!("broker id must be a number")),
            }),
            (Method::GET, ["metrics"]) => match l.prometheus().await {
                Ok(body) => full(StatusCode::OK, "text/plain; version=0.0.4; charset=utf-8", body),
                Err(e) => err(StatusCode::INTERNAL_SERVER_ERROR, e),
            },
            (Method::POST, ["api", "topics"]) => {
                let v = match json_body(req).await {
                    Ok(v) => v,
                    Err(r) => return r,
                };
                let name = v["name"].as_str().unwrap_or("");
                if !(cluster_ok && may(acl::CREATE, acl::CLUSTER, acl::CLUSTER_NAME))
                    && !may(acl::CREATE, acl::TOPIC, name)
                {
                    return forbidden();
                }
                res(l.create(v, &caller()).await)
            }
            (Method::DELETE, ["api", "topics", t]) => res(l.delete(t.to_string(), &caller()).await),
            (Method::DELETE, ["api", "groups", g]) => res(l.delete_group(g, &az()).await),
            (Method::POST, rest) => {
                let v = match json_body(req).await {
                    Ok(v) => v,
                    Err(r) => return r,
                };
                match rest {
                    ["api", "topics", t, "produce"] => res(l.produce(t, v).await),
                    ["api", "topics", t, "configs"] => res(l.alter_configs(2, t, &v, &az()).await),
                    ["api", "topics", t, "partitions"] => {
                        res(l.add_partitions(t, v["count"].as_i64().unwrap_or(0), &az()).await)
                    }
                    ["api", "groups", g, "reset", "preview"] => res(l.reset(g, &v, false, &az()).await),
                    ["api", "groups", g, "reset"] => res(l.reset(g, &v, true, &az()).await),
                    ["api", "topics", t, "delete-records"] => res(l.delete_records(t, &v, &az()).await),
                    ["api", "topics", t, "reassign"] => res(l.reassign(t, &v, &az()).await),
                    ["api", "groups", g, "offsets", "delete"] => res(l.delete_offsets(g, &v, &az()).await),
                    ["api", "acls"] => res(l.create_acl(&v, &az()).await),
                    ["api", "acls", "delete"] => res(l.delete_acl(&v, &az()).await),
                    _ => err(StatusCode::NOT_FOUND, "not found"),
                }
            }
            _ => err(StatusCode::NOT_FOUND, "not found"),
        }
    }

    async fn remote_route(
        &self,
        r: Arc<Remote>,
        req: Request<Incoming>,
        method: Method,
        segs: &[&str],
        query: &HashMap<String, String>,
    ) -> Response<Body> {
        let mask = self.masker.read().unwrap().clone();
        match (method, segs) {
            (Method::GET, ["api", "overview"]) => res(r.overview().await).map_status_gateway(),
            (Method::GET, ["api", "events"]) => {
                let (h, rx) = r.watch();
                sse(h, rx)
            }
            (Method::GET, ["api", "topics"]) => res(r.topics().await).map_status_gateway(),
            (Method::GET, ["api", "topics", t]) => opt(r.topic(t).await, &format!("topic {t}")),
            (Method::GET, ["api", "topics", t, "messages"]) => {
                res(decode_wire(r.messages(t, query, &mask).await, t, &mask).await)
            }
            (Method::GET, ["api", "topics", t, "tail"]) => {
                tail(Cluster::Remote(r.clone()), t.to_string(), query.clone(), mask)
            }
            (Method::GET, ["api", "groups"]) => res(r.groups().await).map_status_gateway(),
            (Method::GET, ["api", "groups", g]) => opt(r.group(g).await, &format!("group {g}")),
            (Method::GET, ["api", "security"]) => res(r.security().await),
            (Method::GET, ["api", "brokers"]) => res(r.brokers().await).map_status_gateway(),
            (Method::GET, ["api", "bundle"]) => ok(bundle_remote(&r).await),
            (Method::GET, ["api", "reassignments"]) => res(r.reassignments().await),
            (Method::GET, ["api", "brokers", id, "configs"]) => res(match id.parse() {
                Ok(id) => r.broker_configs(id).await,
                Err(_) => Err(anyhow::anyhow!("broker id must be a number")),
            }),
            (Method::GET, ["api", "schedule"] | ["metrics"]) => {
                err(StatusCode::NOT_FOUND, "this is a VayuMQ built-in console feature (vayu start --console)")
            }
            (Method::DELETE, ["api", "topics", t]) => res(r.delete_topic(t).await),
            (Method::DELETE, ["api", "groups", g]) => res(r.delete_group(g).await),
            (Method::POST, rest) => {
                let v = match json_body(req).await {
                    Ok(v) => v,
                    Err(e) => return e,
                };
                match rest {
                    ["api", "topics"] => res(r.create_topic(&v).await),
                    ["api", "topics", t, "produce"] => {
                        if !v["deliver_at"].is_null() || !v["deliver_after_ms"].is_null() {
                            return err(
                                StatusCode::BAD_REQUEST,
                                "scheduled delivery is a VayuMQ feature; this cluster can't hold messages until a time",
                            );
                        }
                        res(r.produce(t, &v).await)
                    }
                    ["api", "topics", t, "configs"] => res(r.alter_configs(2, t, &v).await),
                    ["api", "topics", t, "partitions"] => {
                        res(r.add_partitions(t, v["count"].as_i64().unwrap_or(0)).await)
                    }
                    ["api", "groups", g, "reset", "preview"] => res(r.reset(g, &v, false).await),
                    ["api", "groups", g, "reset"] => res(r.reset(g, &v, true).await),
                    ["api", "topics", t, "delete-records"] => res(r.delete_records(t, &v).await),
                    ["api", "topics", t, "reassign"] => res(r.reassign(t, &v).await),
                    ["api", "groups", g, "offsets", "delete"] => res(r.delete_offsets(g, &v).await),
                    ["api", "acls"] => res(r.create_acl(&v).await),
                    ["api", "acls", "delete"] => res(r.delete_acl(&v).await),
                    _ => err(StatusCode::NOT_FOUND, "not found"),
                }
            }
            _ => err(StatusCode::NOT_FOUND, "not found"),
        }
    }

    // -----------------------------------------------------------------------
    // Settings

    async fn settings_route(
        &self,
        req: Request<Incoming>,
        method: &Method,
        rest: &[&str],
        who: Option<&Authz>,
        cluster_alter: bool,
    ) -> Response<Body> {
        // Built-in: changing settings is a cluster admin's job (ALTER on the cluster, as for ACLs).
        let can_edit = self.local.is_none() || cluster_alter;
        if *method == Method::GET && rest.is_empty() {
            return ok(self.settings_view(can_edit));
        }
        let action = match rest {
            ["test"] => None,
            ["masks", "preview"] => None,
            _ => Some("settings.edit"),
        };
        if action.is_some() && (!can_edit || !self.allowed(who, "settings.edit", "", "")) {
            return err(StatusCode::FORBIDDEN, "changing settings needs ALTER on the cluster");
        }
        let v = if *method == Method::DELETE {
            json!({})
        } else {
            match json_body(req).await {
                Ok(v) => v,
                Err(r) => return r,
            }
        };
        let resp = match (method, rest) {
            (&Method::POST, ["clusters"]) => res(self.save_cluster(&v)),
            (&Method::DELETE, ["clusters", id]) => res(self.delete_cluster(id)),
            (&Method::POST, ["test"]) => res(self.test_cluster(&v).await),
            (&Method::POST, ["masks"]) => res(self.save_masks(&v)),
            (&Method::POST, ["masks", "preview"]) => res(preview_masks(&v)),
            _ => err(StatusCode::NOT_FOUND, "not found"),
        };
        if let Some(a) = action {
            self.audit(who, a, "", rest.join("/").as_str(), &resp);
        }
        resp
    }

    fn settings_view(&self, can_edit: bool) -> Value {
        let s = self.saved.lock().unwrap();
        let masks: Vec<Value> =
            s.masks.iter().map(|m| json!({"pattern": m.pattern, "field": m.field, "topic": m.topic})).collect();
        let mut clusters: Vec<Value> = s
            .clusters
            .iter()
            .map(|c| {
                let mut p = c.public();
                p["source"] = json!("settings");
                p
            })
            .collect();
        clusters.extend(self.opts.extra.iter().map(|c| {
            let mut p = c.public();
            p["source"] = json!("command line");
            p
        }));
        json!({"path": self.opts.config.display().to_string(), "can_edit": can_edit, "builtin": self.local.is_some(),
               "clusters": clusters, "masks": masks, "login_required": self.login_required()})
    }

    fn persist(&self, s: &Settings) -> Result<()> {
        settings::save(&self.opts.config, s).with_context(|| format!("save {}", self.opts.config.display()))
    }

    fn save_cluster(&self, v: &Value) -> Result<Value> {
        let mut s = self.saved.lock().unwrap();
        let id = v["id"].as_str().filter(|s| !s.is_empty());
        if id.is_some_and(|id| self.opts.extra.iter().any(|c| c.id == id)) {
            anyhow::bail!("this cluster comes from the command line (--bootstrap); change it there");
        }
        let old = id.and_then(|id| s.clusters.iter().position(|c| c.id == id));
        if id.is_some() && old.is_none() {
            anyhow::bail!("no saved cluster {}", id.unwrap_or_default());
        }
        let mut c = ClusterCfg::from_form(v, old.map(|i| &s.clusters[i]))?;
        if old.is_none() {
            let mut taken: Vec<&str> =
                s.clusters.iter().map(|c| c.id.as_str()).chain(self.opts.extra.iter().map(|c| c.id.as_str())).collect();
            taken.push("local");
            c.id = settings::slug(&c.name, &taken);
        }
        let r = Remote::new(c.clone())?; // TLS files readable, mechanism known
        let mut next = s.clone();
        match old {
            Some(i) => next.clusters[i] = c.clone(),
            None => next.clusters.push(c.clone()),
        }
        self.persist(&next)?;
        *s = next;
        let mut rs = self.remotes.write().unwrap();
        match rs.iter().position(|x| x.cfg.id == c.id) {
            Some(i) => rs[i] = r,
            None => {
                let at = (s.clusters.len() - 1).min(rs.len());
                rs.insert(at, r);
            }
        }
        tracing::info!("console: saved cluster {} ({})", c.name, c.bootstrap);
        Ok(json!({"cluster": c.public()}))
    }

    fn delete_cluster(&self, id: &str) -> Result<Value> {
        let mut s = self.saved.lock().unwrap();
        let mut next = s.clone();
        let before = next.clusters.len();
        next.clusters.retain(|c| c.id != id);
        if next.clusters.len() == before {
            anyhow::bail!("no saved cluster {id}");
        }
        self.persist(&next)?;
        *s = next;
        self.remotes.write().unwrap().retain(|r| r.cfg.id != id);
        tracing::info!("console: removed cluster {id}");
        Ok(json!({"deleted": id}))
    }

    async fn test_cluster(&self, v: &Value) -> Result<Value> {
        let old = {
            let s = self.saved.lock().unwrap();
            v["id"].as_str().and_then(|id| s.clusters.iter().chain(&self.opts.extra).find(|c| c.id == id).cloned())
        };
        let c = ClusterCfg::from_form(v, old.as_ref())?;
        let r = Remote::new(c)?;
        match tokio::time::timeout(Duration::from_secs(12), r.probe()).await {
            Ok(Ok(v)) => Ok(v),
            Ok(Err(e)) => Ok(json!({"ok": false, "error": format!("{e:#}"), "hint": hint(&format!("{e:#}"))})),
            Err(_) => Ok(
                json!({"ok": false, "error": "no answer within 12 s", "hint": "Check the address and that a firewall lets this machine reach it."}),
            ),
        }
    }

    fn save_masks(&self, v: &Value) -> Result<Value> {
        let rules = mask_rules(v)?;
        let m = Masker::new(&rules)?;
        let mut s = self.saved.lock().unwrap();
        let mut next = s.clone();
        next.masks = rules;
        self.persist(&next)?;
        *s = next;
        *self.masker.write().unwrap() = m;
        Ok(json!({"ok": true, "rules": s.masks.len()}))
    }
}

/// Response helper: a backend error while reading a whole screen is the cluster's fault (502).
trait GatewayStatus {
    fn map_status_gateway(self) -> Self;
}

impl GatewayStatus for Response<Body> {
    fn map_status_gateway(mut self) -> Self {
        if self.status() == StatusCode::BAD_REQUEST {
            *self.status_mut() = StatusCode::BAD_GATEWAY;
        }
        self
    }
}

/// What a change is called for RBAC and the audit log; None = a read.
fn action_name(method: &Method, segs: &[&str]) -> Option<&'static str> {
    Some(match (method, segs) {
        (&Method::POST, ["api", "registry", "compatibility", ..]) => return None,
        (&Method::POST | &Method::PUT | &Method::DELETE, ["api", "registry", ..]) => "schema.change",
        (&Method::POST, ["api", "topics"]) => "topic.create",
        (&Method::DELETE, ["api", "topics", _]) => "topic.delete",
        (&Method::POST, ["api", "topics", _, "produce"]) => "topic.produce",
        (&Method::POST, ["api", "topics", _, "configs"]) => "topic.configs",
        (&Method::POST, ["api", "topics", _, "partitions"]) => "topic.partitions",
        (&Method::POST, ["api", "topics", _, "delete-records"]) => "topic.delete_records",
        (&Method::POST, ["api", "topics", _, "reassign"]) => "topic.reassign",
        (&Method::POST, ["api", "groups", _, "offsets", "delete"]) => "group.offsets_delete",
        (&Method::POST, ["api", "groups", _, "reset"]) => "group.reset",
        (&Method::DELETE, ["api", "groups", _]) => "group.delete",
        (&Method::POST, ["api", "acls"]) => "acl.create",
        (&Method::POST, ["api", "acls", "delete"]) => "acl.delete",
        _ => return None,
    })
}

/// The built-in Schema Registry's REST API under /api/registry/ (the Schemas page). Errors come
/// back as the console's {"error"} with the registry's status.
async fn registry_call(req: Request<Incoming>, rest: &[&str], query: &HashMap<String, String>) -> Response<Body> {
    use percent_encoding::{NON_ALPHANUMERIC, utf8_percent_encode};
    let method = req.method().clone();
    let path: String = rest.iter().map(|s| format!("/{}", utf8_percent_encode(s, NON_ALPHANUMERIC))).collect();
    let q: Vec<String> = query
        .iter()
        .filter(|(k, _)| *k != "cluster")
        .map(|(k, v)| {
            format!("{}={}", utf8_percent_encode(k, NON_ALPHANUMERIC), utf8_percent_encode(v, NON_ALPHANUMERIC))
        })
        .collect();
    let uri =
        format!("{}{}{}", if path.is_empty() { "/" } else { &path }, if q.is_empty() { "" } else { "?" }, q.join("&"));
    let Ok(uri) = uri.parse::<hyper::Uri>() else { return err(StatusCode::BAD_REQUEST, "bad registry path") };
    let body = match Limited::new(req.into_body(), MAX_BODY).collect().await {
        Ok(b) => b.to_bytes(),
        Err(e) => return err(StatusCode::PAYLOAD_TOO_LARGE, e),
    };
    let (status, body) = crate::registry::call(method, &uri, &body).await;
    if status < 300 {
        return full(StatusCode::OK, "application/json", body);
    }
    let msg = serde_json::from_str::<Value>(&body).ok().and_then(|v| v["message"].as_str().map(str::to_owned));
    err(StatusCode::from_u16(status).unwrap_or(StatusCode::BAD_GATEWAY), msg.unwrap_or(body))
}

/// Records in the Schema Registry wire format, decoded with this node's registry (ops::render
/// marks them). The masking rules apply to the decoded JSON too. Without a registry, or for
/// bytes that do not decode, the raw view stays and `decode_error` says why.
async fn decode_wire(v: Result<Value>, topic: &str, mask: &Masker) -> Result<Value> {
    let mut v = v?;
    for r in v["records"].as_array_mut().into_iter().flatten() {
        for k in ["key", "value"] {
            let Some(wire) = r[k].as_object_mut().and_then(|o| o.remove("wire")) else { continue };
            let Some(bytes) = wire.as_str().and_then(|s| base64::engine::general_purpose::STANDARD.decode(s).ok())
            else {
                continue;
            };
            match crate::registry::describe(&bytes).await {
                Ok((json, schema)) => {
                    let plain = Bytes::from(json.to_string());
                    let text = mask.apply_value(topic, plain.clone());
                    if text != plain {
                        // A rule hid part of the decoded value: the raw bytes would show it.
                        let o = r[k].as_object_mut().expect("invariant: wire is set on objects");
                        o.remove("b64");
                        o.insert("text".into(), json!("(raw bytes hidden by Data safety rules)"));
                    }
                    r[k]["decoded"] = json!({"text": String::from_utf8_lossy(&text), "schema": schema});
                }
                Err(e) if e.code == 40801 => {} // no registry on this node
                Err(e) => r[k]["decode_error"] = json!(e.message),
            }
        }
    }
    Ok(v)
}

/// Topics and groups described in a diagnostics bundle (the lists themselves are complete up to
/// the usual listing cap).
const BUNDLE_DETAIL: usize = 200;

fn names(v: &Value, list: &str, key: &str) -> Vec<String> {
    let all = v[list].as_array().into_iter().flatten();
    all.filter_map(|x| x[key].as_str().map(str::to_string)).take(BUNDLE_DETAIL).collect()
}

fn bundle_doc(cluster: &str, parts: Vec<(&str, Value)>) -> Value {
    let mut doc = json!({
        "bundle": "vayumq-console-diagnostics/1",
        "console_version": env!("CARGO_PKG_VERSION"),
        "cluster": cluster,
        "generated_ms": crate::client::now_ms(),
        "note": "Cluster metadata, configs and offsets only: no message data, no passwords.",
    });
    for (k, v) in parts {
        doc[k] = v;
    }
    doc
}

/// A diagnostics bundle (Redpanda calls it a debug bundle): one JSON document with the overview,
/// brokers and their configs, topics with partitions and configs, consumer groups with lag and
/// ACLs, for attaching to a bug report or support ticket. Every part is a read the user could do
/// in the console anyway (the same ACL filtering applies on the built-in cluster).
async fn bundle_local(
    l: &Local,
    who: Option<&Authz>,
    login_required: bool,
    may: &(dyn Fn(i8, i8, &str) -> bool + Sync),
) -> Value {
    let topics = l.topics(may);
    let mut topic_detail = serde_json::Map::new();
    for t in names(&topics, "topics", "name") {
        if let Some(v) = l.topic(&t).await {
            topic_detail.insert(t, v);
        }
    }
    let groups = l.groups(&|g: &str| may(acl::DESCRIBE, acl::GROUP, g)).await;
    let mut group_detail = serde_json::Map::new();
    for g in names(&groups, "groups", "group") {
        if let Some(v) = l.group(&g).await {
            group_detail.insert(g, v);
        }
    }
    let brokers = l.brokers();
    let mut broker_configs = serde_json::Map::new();
    for id in brokers["brokers"].as_array().into_iter().flatten().filter_map(|b| b["id"].as_i64()) {
        let v = l.broker_configs(id as i32).await.unwrap_or_else(|e| json!({"error": format!("{e:#}")}));
        broker_configs.insert(id.to_string(), v);
    }
    bundle_doc(
        "local",
        vec![
            ("overview", l.overview()),
            ("brokers", brokers),
            ("broker_configs", Value::Object(broker_configs)),
            ("topics", topics),
            ("topic_detail", Value::Object(topic_detail)),
            ("groups", groups),
            ("group_detail", Value::Object(group_detail)),
            ("security", l.security(who, login_required)),
            ("schedule", l.schedule()),
        ],
    )
}

async fn bundle_remote(r: &Remote) -> Value {
    let or_err = |x: Result<Value>| x.unwrap_or_else(|e| json!({"error": format!("{e:#}")}));
    let topics = or_err(r.topics().await);
    let mut topic_detail = serde_json::Map::new();
    for t in names(&topics, "topics", "name") {
        if let Ok(Some(v)) = r.topic(&t).await {
            topic_detail.insert(t, v);
        }
    }
    let groups = or_err(r.groups().await);
    let mut group_detail = serde_json::Map::new();
    for g in names(&groups, "groups", "group") {
        if let Ok(Some(v)) = r.group(&g).await {
            group_detail.insert(g, v);
        }
    }
    let brokers = or_err(r.brokers().await);
    let mut broker_configs = serde_json::Map::new();
    for id in brokers["brokers"].as_array().into_iter().flatten().filter_map(|b| b["id"].as_i64()) {
        broker_configs.insert(id.to_string(), or_err(r.broker_configs(id as i32).await));
    }
    bundle_doc(
        &r.cfg.id,
        vec![
            ("overview", or_err(r.overview().await)),
            ("brokers", brokers),
            ("broker_configs", Value::Object(broker_configs)),
            ("topics", topics),
            ("topic_detail", Value::Object(topic_detail)),
            ("groups", groups),
            ("group_detail", Value::Object(group_detail)),
            ("security", or_err(r.security().await)),
        ],
    )
}

fn mask_rules(v: &Value) -> Result<Vec<MaskRule>> {
    let s = |m: &Value, k: &str| m[k].as_str().unwrap_or("").trim().to_string();
    Ok(v["masks"]
        .as_array()
        .context("send {\"masks\": [{\"pattern\": ..., \"field\": ..., \"topic\": ...}]}")?
        .iter()
        .map(|m| MaskRule { pattern: s(m, "pattern"), field: s(m, "field"), topic: s(m, "topic") })
        .filter(|m| !(m.pattern.is_empty() && m.field.is_empty()))
        .collect())
}

/// Try masking rules on a sample value before saving them.
fn preview_masks(v: &Value) -> Result<Value> {
    let m = Masker::new(&mask_rules(v)?)?;
    let sample = v["sample"].as_str().unwrap_or("");
    let rec = kafka_protocol::records::Record {
        transactional: false,
        control: false,
        delete_horizon: false,
        partition_leader_epoch: -1,
        producer_id: -1,
        producer_epoch: -1,
        timestamp_type: kafka_protocol::records::TimestampType::Creation,
        offset: 0,
        sequence: -1,
        timestamp: 0,
        key: None,
        value: Some(Bytes::from(sample.to_string())),
        headers: Default::default(),
    };
    let out = m.apply(v["topic"].as_str().unwrap_or(""), rec);
    Ok(json!({"masked": String::from_utf8_lossy(out.value.as_deref().unwrap_or_default())}))
}

/// Plain-words hint for a failed connection test.
fn hint(e: &str) -> &'static str {
    let e = e.to_lowercase();
    if e.contains("refused") {
        "Nothing is listening at that address. Check the host and port, and that the cluster is running."
    } else if e.contains("dns") || e.contains("lookup") || e.contains("resolve") || e.contains("not known") {
        "That host name doesn't resolve from this machine."
    } else if e.contains("sasl") || e.contains("authentication") {
        "The cluster refused the login. Check the SASL mechanism, user name and password."
    } else if e.contains("tls") || e.contains("certificate") {
        "The TLS handshake failed. Check that the cluster uses TLS on this port and that the CA file signed its certificate."
    } else if e.contains("closed the connection") {
        "The cluster closed the connection: it may expect TLS or SASL on this port."
    } else {
        "Check the address, TLS and SASL settings."
    }
}

fn tail(c: Cluster, topic: String, q: HashMap<String, String>, mask: Masker) -> Response<Body> {
    let (mut tx, body) = http_body_util::channel::Channel::<Bytes, Infallible>::new(8);
    tokio::spawn(async move {
        let r = match c {
            Cluster::Local(l) => l.tail(topic, q, mask, &mut tx).await,
            Cluster::Remote(r) => r.tail(topic, q, mask, &mut tx).await,
        };
        if let Err(e) = r {
            let _ = tx
                .send_data(Bytes::from(format!("event: problem\ndata: {}\n\n", json!({"error": format!("{e:#}")}))))
                .await;
        }
    });
    stream_response(body)
}

fn pct_decode(s: &str) -> String {
    let b = s.as_bytes();
    let mut out = Vec::with_capacity(b.len());
    let mut i = 0;
    while i < b.len() {
        let hex = |c: u8| (c as char).to_digit(16);
        match (b[i], b.get(i + 1).and_then(|c| hex(*c)), b.get(i + 2).and_then(|c| hex(*c))) {
            (b'%', Some(h), Some(l)) => {
                out.push((h * 16 + l) as u8);
                i += 3;
            }
            (b'+', ..) => {
                out.push(b' ');
                i += 1;
            }
            (c, ..) => {
                out.push(c);
                i += 1;
            }
        }
    }
    String::from_utf8_lossy(&out).into_owned()
}

fn parse_query(q: &str) -> HashMap<String, String> {
    q.split('&').filter_map(|kv| kv.split_once('=')).map(|(k, v)| (pct_decode(k), pct_decode(v))).collect()
}

// ---------------------------------------------------------------------------
// Embedded assets (ui/), gzipped once on first use.

const ASSETS: &[(&str, &str, &[u8])] = &[
    ("/", "text/html; charset=utf-8", include_bytes!("../ui/index.html")),
    ("/app.js", "text/javascript; charset=utf-8", include_bytes!("../ui/app.js")),
    ("/app.css", "text/css; charset=utf-8", include_bytes!("../ui/app.css")),
    ("/vendor/preact.mjs", "text/javascript; charset=utf-8", include_bytes!("../ui/vendor/preact.mjs")),
    ("/vendor/hooks.mjs", "text/javascript; charset=utf-8", include_bytes!("../ui/vendor/hooks.mjs")),
    ("/vendor/htm.mjs", "text/javascript; charset=utf-8", include_bytes!("../ui/vendor/htm.mjs")),
    ("/plex-sans.woff2", "font/woff2", include_bytes!("../ui/plex-sans.woff2")),
    ("/logo.svg", "image/svg+xml", include_bytes!("../assets/logo-icon.svg")),
];

fn asset(path: &str, gzip: bool) -> Response<Body> {
    static GZ: OnceLock<Vec<Bytes>> = OnceLock::new();
    // Client-side routes (#/...) all load the index; unknown files are 404.
    let i = ASSETS.iter().position(|a| a.0 == path).or_else(|| (!path.contains('.')).then_some(0));
    let Some(i) = i else { return err(StatusCode::NOT_FOUND, "not found") };
    let (_, ctype, raw) = ASSETS[i];
    let gz = GZ.get_or_init(|| {
        ASSETS
            .iter()
            .map(|a| {
                let mut e = flate2::write::GzEncoder::new(Vec::new(), flate2::Compression::best());
                e.write_all(a.2).unwrap();
                Bytes::from(e.finish().unwrap())
            })
            .collect()
    });
    let compressible = !ctype.starts_with("font/");
    let mut r = if gzip && compressible {
        full(StatusCode::OK, ctype, gz[i].clone())
    } else {
        full(StatusCode::OK, ctype, Bytes::from_static(raw))
    };
    let h = r.headers_mut();
    if gzip && compressible {
        h.insert(header::CONTENT_ENCODING, "gzip".parse().unwrap());
    }
    h.insert(header::VARY, "accept-encoding".parse().unwrap());
    // Limit: no-cache so a binary upgrade never mixes new HTML with old JS; ETag/hashed URLs if payload size matters.
    h.insert(header::CACHE_CONTROL, "no-cache".parse().unwrap());
    r
}

/// Gzipped bytes of all assets (for the size budget test).
#[cfg(test)]
fn payload_gz() -> usize {
    ASSETS
        .iter()
        .map(|a| {
            if a.1.starts_with("font/") {
                a.2.len()
            } else {
                let mut e = flate2::write::GzEncoder::new(Vec::new(), flate2::Compression::best());
                e.write_all(a.2).unwrap();
                e.finish().unwrap().len()
            }
        })
        .sum()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn host_and_origin_checks() {
        for h in ["localhost:8080", "127.0.0.1:8592", "[::1]:80", "localhost"] {
            assert!(host_ok(h), "{h}");
        }
        for h in ["evil.com", "evil.com:8080", "localhost.evil.com:80", "127.0.0.1.nip.io:8080", "", "[::2]:80"] {
            assert!(!host_ok(h), "{h}");
        }
        assert!(origin_ok(None, "localhost:1", false));
        assert!(origin_ok(Some("http://127.0.0.1:8592"), "127.0.0.1:8592", false));
        assert!(!origin_ok(Some("http://evil.com"), "localhost:1", false));
        assert!(!origin_ok(Some("null"), "localhost:1", false));
        assert!(!origin_ok(Some("https://localhost.evil.com"), "localhost:1", false));
        assert!(origin_ok(Some("http://10.0.0.5:8080"), "10.0.0.5:8080", true));
        assert!(origin_ok(Some("https://10.0.0.5:8080"), "10.0.0.5:8080", true));
        assert!(!origin_ok(Some("https://evil.com"), "10.0.0.5:8080", true));
        assert!(!origin_ok(Some("http://10.0.0.5:8080"), "10.0.0.5:8080", false));
    }

    #[test]
    fn decode_and_actions() {
        assert_eq!(pct_decode("a%2Fb+c%zz"), "a/b c%zz");
        assert_eq!(parse_query("from=time&at=5")["at"], "5");
        assert_eq!(action_name(&Method::POST, &["api", "groups", "g", "reset"]), Some("group.reset"));
        assert_eq!(action_name(&Method::GET, &["api", "topics"]), None);
        assert!(hint("connect to x: Connection refused").starts_with("Nothing"));
        let v = preview_masks(&json!({"masks": [{"field": "email"}], "sample": "{\"email\": \"a@b.in\"}"})).unwrap();
        assert!(v["masked"].as_str().unwrap().contains(settings::MASK));
    }

    #[test]
    fn payload_under_budget() {
        let n = payload_gz();
        assert!(n <= 160 << 10, "UI payload is {n} bytes gzipped (budget 160 KiB)");
    }
}
