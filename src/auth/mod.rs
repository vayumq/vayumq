// SPDX-License-Identifier: AGPL-3.0-only
// Copyright (c) 2026 Cubiconix Technologies Private Limited

//! Security: SASL authentication (PLAIN, SCRAM-SHA-256/512, OAUTHBEARER, GSSAPI), the user store, Kafka ACLs and
//! per-connection sessions. TLS lives in `tls.rs`, per-API authorization rules in `apis.rs`.
//!
//! Users and ACLs are small JSON files in the data dir (`users.json`, `acls.json`), written
//! atomically (temp file + fsync + rename + dir fsync). Only SCRAM credentials are stored
//! (salt, StoredKey, ServerKey), never passwords.
//!
//! In a cluster the replicated metadata (`cluster::meta`) is the source of truth: changes are
//! proposed through Raft, every node applies them, and the files become a local cache. Each
//! node merges the files it had before joining once, when it first catches up.
//!
//! Enterprise seam: Kafka's org.apache.kafka.server.authorizer.Authorizer has one community
//! implementation, selected when Security opens. All permission checks go through it.

pub mod acl;
pub mod apis;
pub mod cli;
#[cfg(feature = "gssapi")]
pub mod gssapi;
pub mod http;
// Used by `gssapi`; its rule tests run in every build.
#[cfg_attr(not(feature = "gssapi"), allow(dead_code))]
pub mod kerberos;
pub mod oauthbearer;
pub mod principal;
pub mod scram;
pub mod tls;
pub mod token;

use std::collections::{BTreeMap, HashMap};
use std::io::Write;
use std::net::IpAddr;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex, OnceLock, RwLock};
use std::time::{Duration, Instant};

use anyhow::{Context, Result, anyhow};
use bytes::Bytes;
use kafka_protocol::messages::*;
use kafka_protocol::protocol::StrBytes;

use crate::cluster::meta::{Cmd, Meta};
use acl::Acl;
use scram::{Credential, Mechanism};

pub const USERS_FILE: &str = "users.json";
pub const ACLS_FILE: &str = "acls.json";
pub const QUOTAS_FILE: &str = "quotas.json";

pub const TOPIC_AUTHORIZATION_FAILED: i16 = 29;
pub const GROUP_AUTHORIZATION_FAILED: i16 = 30;
pub const CLUSTER_AUTHORIZATION_FAILED: i16 = 31;
pub const UNSUPPORTED_SASL_MECHANISM: i16 = 33;
pub const ILLEGAL_SASL_STATE: i16 = 34;
pub const INVALID_REQUEST: i16 = 42;
pub const TRANSACTIONAL_ID_AUTHORIZATION_FAILED: i16 = 53;
pub const SECURITY_DISABLED: i16 = 54;
pub const SASL_AUTHENTICATION_FAILED: i16 = 58;
pub const RESOURCE_NOT_FOUND: i16 = 91;
pub const DUPLICATE_RESOURCE: i16 = 92;
pub const UNACCEPTABLE_CREDENTIAL: i16 = 93;

/// Kafka sends nothing back for a failed login for connection.failed.authentication.delay.ms
/// (100 ms default); a full second slows online guessing more and costs real clients nothing.
pub const FAILED_AUTH_DELAY: Duration = Duration::from_secs(1);
/// After this many failures from one IP in `FAIL_WINDOW`, logins from it fail without checking.
const MAX_FAILURES: u32 = 10;
const FAIL_WINDOW: Duration = Duration::from_secs(60);

pub type Users = BTreeMap<String, BTreeMap<Mechanism, Credential>>;

pub fn s(v: impl Into<String>) -> StrBytes {
    StrBytes::from_string(v.into())
}

/// Broker-side settings (flags on `vayu start`, Kafka names in brackets).
#[derive(Clone, Default)]
pub struct Config {
    /// authorizer.class.name is set: ACLs are enforced.
    pub authorizer: bool,
    /// super.users, e.g. `User:admin`.
    pub super_users: Vec<String>,
    /// allow.everyone.if.no.acl.found
    pub allow_if_no_acl: bool,
    pub ssl_mapper: principal::Mapper,
    /// sasl.enabled.mechanisms
    pub mechanisms: Vec<String>,
    /// connections.max.reauth.ms (0 = no broker limit, OAuth tokens still expire).
    pub reauth_ms: i64,
    pub oauthbearer: Option<Arc<oauthbearer::Validator>>,
    #[cfg(feature = "gssapi")]
    pub kerberos: Option<Arc<gssapi::Kerberos>>,
    /// max.connections, max.connections.per.ip, max.connections.per.ip.overrides
    pub connections: crate::quota::ConnectionLimits,
    /// Delegation tokens (delegation.token.*); None without a secret key.
    pub tokens: Option<token::TokenConfig>,
}

/// Synchronous, local decision. No name means Kafka's authorizeByResourceType.
/// No principal means the console is operating without login.
pub trait Authorizer: Send + Sync {
    fn authorize(&self, principal: Option<&str>, host: &str, op: i8, resource_type: i8, name: Option<&str>) -> bool;
}

pub struct Security {
    authorizer: Box<dyn Authorizer>,
    pub audit: OnceLock<Arc<crate::audit::Audit>>,
    dir: PathBuf,
    users: RwLock<Users>,
    acls: Arc<RwLock<Vec<Acl>>>,
    quotas: RwLock<Vec<crate::quota::Quota>>,
    /// Delegation tokens of a single node (a cluster keeps them in its metadata).
    tokens: RwLock<token::Tokens>,
    pub cfg: Config,
    failures: Mutex<HashMap<IpAddr, (u32, Instant)>>,
    /// Set in cluster mode: users and ACLs live in the replicated metadata.
    cluster: OnceLock<Arc<crate::cluster::Cluster>>,
    /// One `sync` at a time: the request that made a change and the task following the metadata
    /// both sync, and two concurrent writes of the same temp file would race on its rename.
    sync_lock: Mutex<()>,
}

fn write_atomic(dir: &Path, name: &str, data: &[u8]) -> std::io::Result<()> {
    let tmp = dir.join(format!("{name}.tmp"));
    let mut f = std::fs::File::create(&tmp)?;
    f.write_all(data)?;
    f.sync_all()?;
    std::fs::rename(&tmp, dir.join(name))?;
    std::fs::File::open(dir)?.sync_all()
}

fn load<T: serde::de::DeserializeOwned + Default>(dir: &Path, name: &str) -> Result<T> {
    match std::fs::read(dir.join(name)) {
        Ok(b) => serde_json::from_slice(&b).with_context(|| format!("parse {}", dir.join(name).display())),
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(T::default()),
        Err(e) => Err(e).with_context(|| format!("read {}", dir.join(name).display())),
    }
}

pub fn load_users(dir: &Path) -> Result<Users> {
    load(dir, USERS_FILE)
}

pub fn save_users(dir: &Path, u: &Users) -> Result<()> {
    std::fs::create_dir_all(dir)?;
    Ok(write_atomic(dir, USERS_FILE, &serde_json::to_vec_pretty(u)?)?)
}

fn save_acls(dir: &Path, a: &[Acl]) -> Result<()> {
    std::fs::create_dir_all(dir)?;
    Ok(write_atomic(dir, ACLS_FILE, &serde_json::to_vec_pretty(a)?)?)
}

fn save_quotas(dir: &Path, q: &[crate::quota::Quota]) -> Result<()> {
    save_json(dir, QUOTAS_FILE, &q)
}

fn save_json(dir: &Path, name: &str, v: &impl serde::Serialize) -> Result<()> {
    std::fs::create_dir_all(dir)?;
    Ok(write_atomic(dir, name, &serde_json::to_vec_pretty(v)?)?)
}

/// The credential changes that turn `cur` into `next`: Some = add or replace, None = remove.
fn users_diff(cur: &Users, next: &Users) -> Vec<(String, Mechanism, Option<Credential>)> {
    let mut ops = Vec::new();
    for (n, creds) in next {
        for (m, c) in creds {
            if cur.get(n).and_then(|x| x.get(m)) != Some(c) {
                ops.push((n.clone(), *m, Some(c.clone())));
            }
        }
    }
    for (n, creds) in cur {
        for m in creds.keys() {
            if !next.get(n).is_some_and(|x| x.contains_key(m)) {
                ops.push((n.clone(), *m, None));
            }
        }
    }
    ops
}

impl Security {
    pub fn open(dir: &Path, cfg: Config) -> Result<Security> {
        Self::open_with_authorizer(dir, cfg, None)
    }

    pub fn open_with_authorizer(dir: &Path, cfg: Config, authorizer: Option<Box<dyn Authorizer>>) -> Result<Security> {
        let users = load_users(dir)?;
        let acls = Arc::new(RwLock::new(load(dir, ACLS_FILE)?));
        let quotas = load(dir, QUOTAS_FILE)?;
        let tokens = load(dir, token::TOKENS_FILE)?;
        Ok(Security {
            dir: dir.to_path_buf(),
            users: RwLock::new(users),
            authorizer: authorizer.unwrap_or_else(|| Box::new(acl::StandardAuthorizer::new(&cfg, acls.clone()))),
            acls,
            audit: OnceLock::new(),
            quotas: RwLock::new(quotas),
            tokens: RwLock::new(tokens),
            cfg,
            failures: Mutex::default(),
            cluster: OnceLock::new(),
            sync_lock: Mutex::default(),
        })
    }

    #[cfg(test)]
    pub fn disabled() -> Security {
        let cfg = Config::default();
        let acls = Arc::default();
        Security {
            dir: PathBuf::new(),
            users: RwLock::default(),
            authorizer: Box::new(acl::StandardAuthorizer::new(&cfg, Arc::clone(&acls))),
            acls,
            audit: OnceLock::new(),
            quotas: RwLock::default(),
            tokens: RwLock::default(),
            cfg,
            failures: Mutex::default(),
            cluster: OnceLock::new(),
            sync_lock: Mutex::default(),
        }
    }

    pub fn has_users(&self) -> bool {
        !self.users.read().unwrap().is_empty()
    }

    pub fn credential(&self, user: &str, m: Mechanism) -> Option<Credential> {
        self.users.read().unwrap().get(user)?.get(&m).cloned()
    }

    /// Password check for PLAIN, the console and MCP. Unknown users cost the same PBKDF2 work.
    /// Blocking (PBKDF2): call from `spawn_blocking`.
    pub fn check_password(&self, user: &str, password: &str) -> bool {
        let cred =
            self.users.read().unwrap().get(user).and_then(|c| c.iter().next_back().map(|(m, c)| (*m, c.clone())));
        match cred {
            Some((m, c)) => scram::verify_password(m, &c, password),
            None => {
                let m = Mechanism::Sha512;
                scram::verify_password(m, &scram::unknown_user_credential(m, user), password);
                false
            }
        }
    }

    pub fn users(&self) -> Users {
        self.users.read().unwrap().clone()
    }

    /// Apply upserts and deletes all-or-nothing and persist; in a cluster, through Raft.
    pub async fn alter_users(&self, f: impl FnOnce(&mut Users)) -> Result<()> {
        let Some(c) = self.cluster.get() else {
            let mut g = self.users.write().unwrap();
            let mut next = g.clone();
            f(&mut next);
            next.retain(|_, c| !c.is_empty());
            save_users(&self.dir, &next)?;
            *g = next;
            return Ok(());
        };
        let cur = self.users();
        let mut next = cur.clone();
        f(&mut next);
        let ops = users_diff(&cur, &next);
        if ops.is_empty() {
            return Ok(());
        }
        c.propose(Cmd::AlterUsers { ops: ops.clone() }).await.map_err(|(code, msg)| anyhow!("{msg} (error {code})"))?;
        c.wait_for(|m| ops.iter().all(|(n, mech, cred)| m.users.get(n).and_then(|x| x.get(mech)) == cred.as_ref()))
            .await;
        self.sync(c.me, &c.meta())
    }

    /// Run `f` on the client quotas (read lock held: keep it short).
    pub fn with_quotas<R>(&self, f: impl FnOnce(&[crate::quota::Quota]) -> R) -> R {
        f(&self.quotas.read().unwrap())
    }

    /// Set or remove client quotas and persist; in a cluster, through Raft.
    pub async fn alter_quotas(&self, ops: Vec<crate::quota::Op>) -> Result<()> {
        if ops.is_empty() {
            return Ok(());
        }
        let Some(c) = self.cluster.get() else {
            let mut g = self.quotas.write().unwrap();
            let mut next = g.clone();
            crate::quota::apply(&mut next, &ops);
            save_quotas(&self.dir, &next)?;
            *g = next;
            return Ok(());
        };
        let mut want = c.meta().quotas;
        crate::quota::apply(&mut want, &ops);
        c.propose(Cmd::AlterQuotas { ops: ops.clone() })
            .await
            .map_err(|(code, msg)| anyhow!("{msg} (error {code})"))?;
        c.wait_for(|m| {
            ops.iter().all(|(e, k, _)| {
                let get = |q: &[crate::quota::Quota]| {
                    q.iter().find(|x| &x.entity == e).and_then(|x| x.values.get(k).copied())
                };
                get(&m.quotas) == get(&want)
            })
        })
        .await;
        self.sync(c.me, &c.meta())
    }

    pub fn acls(&self) -> Vec<Acl> {
        self.acls.read().unwrap().clone()
    }

    /// Add ACLs (duplicates are skipped) and persist; in a cluster, through Raft.
    pub async fn add_acls(&self, add: Vec<Acl>) -> Result<()> {
        self.change_acls(add, Vec::new()).await.map(|_| ())
    }

    /// Delete the ACLs matching each filter; returns the matches per filter. In a cluster the
    /// filters are matched against the replicated ACLs; the returned matches come from this
    /// node's copy just before (Kafka returns the controller's, which can be newer).
    pub async fn delete_acls(&self, filters: Vec<acl::Filter>) -> Result<Vec<Vec<Acl>>> {
        self.change_acls(Vec::new(), filters).await
    }

    async fn change_acls(&self, add: Vec<Acl>, filters: Vec<acl::Filter>) -> Result<Vec<Vec<Acl>>> {
        let matched = |acls: &[Acl]| -> Vec<Vec<Acl>> {
            filters.iter().map(|f| acls.iter().filter(|a| f.matches(a)).cloned().collect()).collect()
        };
        let Some(c) = self.cluster.get() else {
            let mut g = self.acls.write().unwrap();
            let out = matched(&g);
            let mut next = g.clone();
            next.retain(|a| !filters.iter().any(|f| f.matches(a)));
            for a in add {
                if !next.contains(&a) {
                    next.push(a);
                }
            }
            if next != *g {
                save_acls(&self.dir, &next)?;
                *g = next;
            }
            return Ok(out);
        };
        let out = matched(&self.acls());
        if add.is_empty() && filters.is_empty() {
            return Ok(out);
        }
        let gone: Vec<Acl> = out.iter().flatten().cloned().collect();
        let cmd = Cmd::AlterAcls { add: add.clone(), remove_matching: filters.clone() };
        c.propose(cmd).await.map_err(|(code, msg)| anyhow!("{msg} (error {code})"))?;
        c.wait_for(|m| add.iter().all(|a| m.acls.contains(a)) && !gone.iter().any(|a| m.acls.contains(a))).await;
        self.sync(c.me, &c.meta())?;
        Ok(out)
    }

    /// Cluster mode from now on: users and ACLs come from the replicated metadata.
    pub fn attach(&self, c: Arc<crate::cluster::Cluster>) {
        let _ = self.cluster.set(c);
    }

    /// Take users and ACLs from the replicated metadata (and cache them in the files), once this
    /// node's own pre-cluster files are merged in; until then the local files stay in force.
    pub fn sync(&self, me: i32, m: &Meta) -> Result<()> {
        if !m.imported.contains(&me) {
            return Ok(());
        }
        let _one_at_a_time = self.sync_lock.lock().unwrap();
        if *self.users.read().unwrap() != m.users {
            save_users(&self.dir, &m.users)?;
            *self.users.write().unwrap() = m.users.clone();
        }
        if *self.acls.read().unwrap() != m.acls {
            save_acls(&self.dir, &m.acls)?;
            *self.acls.write().unwrap() = m.acls.clone();
        }
        if *self.quotas.read().unwrap() != m.quotas {
            save_quotas(&self.dir, &m.quotas)?;
            *self.quotas.write().unwrap() = m.quotas.clone();
        }
        Ok(())
    }

    pub fn allowed(&self, principal: &str, host: &str, op: i8, resource_type: i8, name: &str) -> bool {
        self.check(Some(principal), host, op, resource_type, Some(name))
    }

    pub fn allowed_any(&self, principal: &str, host: &str, op: i8, resource_type: i8) -> bool {
        self.check(Some(principal), host, op, resource_type, None)
    }

    pub fn check(&self, principal: Option<&str>, host: &str, op: i8, resource_type: i8, name: Option<&str>) -> bool {
        let allowed = self.authorizer.authorize(principal, host, op, resource_type, name);
        if !allowed && let Some(audit) = self.audit.get() {
            audit.emit(
                principal.unwrap_or("ANONYMOUS"),
                host,
                acl::op_name(op),
                &format!("{}:{}", acl::type_name(resource_type), name.unwrap_or("*")),
                "denied",
                "authorization",
            );
        }
        allowed
    }

    /// True if this IP failed too often recently (brute-force brake).
    pub fn blocked(&self, ip: IpAddr) -> bool {
        self.failures.lock().unwrap().get(&ip).is_some_and(|(n, t)| *n >= MAX_FAILURES && t.elapsed() < FAIL_WINDOW)
    }

    pub fn failed(&self, ip: IpAddr) {
        let mut m = self.failures.lock().unwrap();
        if m.len() > 10_000 {
            m.retain(|_, (_, t)| t.elapsed() < FAIL_WINDOW);
        }
        let e = m.entry(ip).or_insert((0, Instant::now()));
        if e.1.elapsed() >= FAIL_WINDOW {
            *e = (0, Instant::now());
        }
        e.0 += 1;
    }

    /// Verify a user/password pair from the console or MCP: brute-force brake + delay on failure.
    pub async fn login(self: &Arc<Self>, ip: IpAddr, user: &str, password: &str) -> bool {
        let ok = !self.blocked(ip) && {
            let (me, u, p) = (self.clone(), user.to_string(), password.to_string());
            tokio::task::spawn_blocking(move || me.check_password(&u, &p)).await.unwrap_or(false)
        };
        if !ok {
            self.failed(ip);
            tokio::time::sleep(FAILED_AUTH_DELAY).await;
        }
        ok
    }
}

/// Who is asking, for authorization checks. Cheap to clone into reply futures.
#[derive(Clone)]
pub struct Authz {
    pub sec: Arc<Security>,
    pub principal: Arc<str>,
    pub host: Arc<str>,
}

impl Authz {
    pub fn changed(&self, action: &'static str, resource: &str) {
        if let Some(audit) = self.sec.audit.get() {
            audit.emit(&self.principal, &self.host, action, resource, "success", "applied");
        }
    }

    fn login_event(&self, mechanism: &str, outcome: &'static str, reason: &'static str) {
        if let Some(audit) = self.sec.audit.get() {
            audit.emit(&self.principal, &self.host, "sasl_login", mechanism, outcome, reason);
        }
    }

    pub fn ok(&self, op: i8, resource_type: i8, name: &str) -> bool {
        self.sec.allowed(&self.principal, &self.host, op, resource_type, name)
    }
    pub fn cluster(&self, op: i8) -> bool {
        self.ok(op, acl::CLUSTER, acl::CLUSTER_NAME)
    }
    pub fn topic(&self, op: i8, name: &str) -> bool {
        self.ok(op, acl::TOPIC, name)
    }
    pub fn group(&self, op: i8, name: &str) -> bool {
        self.ok(op, acl::GROUP, name)
    }
    /// A check that is not an attempt (Kafka's Action with logIfDenied false), so a denial
    /// does not reach the audit stream.
    pub fn may(&self, op: i8, resource_type: i8, name: &str) -> bool {
        self.sec.authorizer.authorize(Some(&self.principal), &self.host, op, resource_type, Some(name))
    }
    /// AuthHelper.authorizedOperations: the resource type's operations this client may do on
    /// the resource, as a bit field (bit n is AclOperation code n).
    pub fn operations(&self, resource_type: i8, name: &str) -> i32 {
        acl::supported_operations(resource_type)
            .iter()
            .filter(|op| self.may(**op, resource_type, name))
            .fold(0, |bits, op| bits | 1 << op)
    }
}

/// SCRAM client-first with a blocking-pool lookup: a token's credential costs PBKDF2.
async fn first_scram(
    sec: &Arc<Security>,
    m: Mechanism,
    msg: Bytes,
) -> Result<(Vec<u8>, scram::ScramPending), &'static str> {
    let sec = sec.clone();
    let lookup = move |u: &str, token: bool| if token { sec.token_credential(u, m) } else { sec.credential(u, m) };
    tokio::task::spawn_blocking(move || scram::server_first(m, &msg, lookup))
        .await
        .unwrap_or(Err("Authentication failed"))
}

enum State {
    Start,
    Plain,
    HandshakedScram(Mechanism),
    Scram(Box<scram::ScramPending>),
    OAuth,
    OAuthError,
    #[cfg(feature = "gssapi")]
    Gssapi(Box<gssapi::Acceptor>),
    Done,
}

/// One client connection's authentication state (SaslServerAuthenticator's role).
pub struct Session {
    pub az: Authz,
    pub ip: IpAddr,
    /// The listener this connection came in on, by index in `Broker::listeners`.
    pub listener: usize,
    /// The listener is SASL_PLAINTEXT or SASL_SSL.
    pub sasl: bool,
    /// Fetches may send records straight from segment files (sendfile): a plaintext listener.
    pub zero_copy: bool,
    state: State,
    authenticated: bool,
    mechanism: Option<String>,
    expires: Option<tokio::time::Instant>,
    token_expires_ms: Option<i64>,
    /// Logged in with a delegation token (KafkaPrincipal.tokenAuthenticated).
    token_auth: bool,
    /// SaslHandshake v0: the tokens that follow come without Kafka headers.
    pub raw: bool,
}

impl Session {
    /// `principal`: User:ANONYMOUS, or the mapped client certificate DN on SSL listeners.
    pub fn new(sec: Arc<Security>, principal: String, ip: IpAddr, listener: usize, sasl: bool) -> Session {
        let az = Authz { sec, principal: principal.into(), host: ip.to_string().into() };
        Session {
            az,
            ip,
            listener,
            sasl,
            zero_copy: false,
            state: State::Start,
            authenticated: !sasl,
            mechanism: None,
            expires: None,
            token_expires_ms: None,
            token_auth: false,
            raw: false,
        }
    }

    /// Delegation token requests are allowed on this connection (KafkaApis.allowTokenRequests).
    pub fn token_requests_allowed(&self) -> bool {
        token::requests_allowed(self.sasl, self.token_auth, &self.az.principal)
    }

    pub fn authenticated(&self) -> bool {
        self.authenticated
    }

    /// The next frame is a bare SASL token (after a v0 SaslHandshake, until the exchange ends).
    pub fn raw_tokens(&self) -> bool {
        self.raw && !matches!(self.state, State::Start | State::Done)
    }

    /// One bare token (SaslServerAuthenticator.handleSaslToken without Kafka headers, Kafka's
    /// SaslServerAuthenticator.java:430). Returns (token to send, keep connection); a failure
    /// closes the connection unanswered.
    pub async fn raw_token(&mut self, token: Bytes) -> (Option<Bytes>, bool) {
        let (r, keep) = self.authenticate(SaslAuthenticateRequest::default().with_auth_bytes(token), 0).await;
        if r.error_code != 0 {
            return (None, false);
        }
        // Kafka sends nothing when the SaslServer returns null: GSSAPI's last step, no other
        // mechanism (PLAIN and OAUTHBEARER answer an empty token).
        let null = matches!(self.state, State::Done) && self.mechanism.as_deref() == Some("GSSAPI");
        ((!null).then_some(r.auth_bytes), keep)
    }

    pub fn oauth_exchange(&self) -> bool {
        matches!(self.state, State::OAuth | State::OAuthError)
    }

    /// KIP-368: past the broker limit or the token expiry, only SASL requests are served.
    pub fn expired(&self) -> bool {
        // A forward wall-clock correction can expire the JWT early. A backward one
        // cannot prolong the session beyond the lifetime sent in SaslAuthenticate.
        self.expires.is_some_and(|t| tokio::time::Instant::now() >= t)
            || self.token_expires_ms.is_some_and(|exp| oauthbearer::unix_ms() >= exp)
    }

    // Only broker-defined reasons and the established identity belong in diagnostics.
    pub fn log_failure(&self, reason: &'static str) {
        self.az.login_event(self.mechanism.as_deref().unwrap_or("unknown"), "failure", reason);
        tracing::info!(peer = %self.ip, principal = ?self.az.principal, mechanism = self.mechanism.as_deref().unwrap_or("unknown"), %reason, "SASL authentication failed");
    }

    fn mechanisms(&self) -> Vec<StrBytes> {
        self.az.sec.cfg.mechanisms.iter().map(|m| s(m.clone())).collect()
    }

    /// SaslHandshake (v1: the token follows in SaslAuthenticate). Returns (response, keep connection).
    pub fn handshake(&mut self, r: SaslHandshakeRequest) -> (SaslHandshakeResponse, bool) {
        let resp = SaslHandshakeResponse::default().with_mechanisms(self.mechanisms());
        let wanted = r.mechanism.to_string();
        let enabled = self.az.sec.cfg.mechanisms.contains(&wanted);
        let reauth_ok = self.mechanism.as_ref().is_none_or(|m| *m == wanted);
        let next = match wanted.as_str() {
            "PLAIN" => Some(State::Plain),
            oauthbearer::MECHANISM => self.az.sec.cfg.oauthbearer.as_ref().map(|_| State::OAuth),
            #[cfg(feature = "gssapi")]
            gssapi::MECHANISM => self.az.sec.cfg.kerberos.as_ref().map(|k| State::Gssapi(Box::new(k.acceptor()))),
            name => Mechanism::from_name(name).map(State::HandshakedScram),
        };
        match self.state {
            State::Start | State::Done => {
                if let Some(next) = next.filter(|_| enabled && reauth_ok) {
                    self.state = next;
                    self.mechanism = Some(wanted);
                    return (resp, true);
                }
                self.log_failure("unsupported SASL mechanism or mechanism change");
                (resp.with_error_code(UNSUPPORTED_SASL_MECHANISM), false)
            }
            _ => {
                self.log_failure("unexpected SaslHandshake");
                (resp.with_error_code(ILLEGAL_SASL_STATE), false)
            }
        }
    }

    /// SaslAuthenticate. Returns (response, keep connection). Failures are delayed.
    pub async fn authenticate(&mut self, r: SaslAuthenticateRequest, version: i16) -> (SaslAuthenticateResponse, bool) {
        let resp = SaslAuthenticateResponse::default().with_error_message(None);
        let sec = self.az.sec.clone();
        let mech = self.mechanism.clone().unwrap_or_default();
        let phase = if self.authenticated { "re-authentication" } else { "authentication" };
        let fail = |msg: Option<&str>| {
            SaslAuthenticateResponse::default().with_error_code(SASL_AUTHENTICATION_FAILED).with_error_message(Some(s(
                msg.map_or_else(
                    // No detail by default: it could reveal whether the user exists (SaslServerAuthenticator).
                    || {
                        format!(
                            "Authentication failed during {phase} due to invalid credentials with SASL mechanism {mech}"
                        )
                    },
                    String::from,
                ),
            )))
        };
        if !matches!(self.state, State::OAuthError) && sec.blocked(self.ip) {
            self.log_failure("too many failed attempts");
            tokio::time::sleep(FAILED_AUTH_DELAY).await;
            return (
                fail(Some("Authentication failed: too many failed attempts from this address, try again later")),
                false,
            );
        }
        let mut life = sec.cfg.reauth_ms;
        let mut token_expires_ms = None;
        let mut token_auth = false;
        let outcome: Result<(String, Bytes), Option<&'static str>> =
            match std::mem::replace(&mut self.state, State::Start) {
                State::Plain => match scram::parse_plain(&r.auth_bytes) {
                    None => Err(Some("Authentication failed: Invalid SASL/PLAIN response")),
                    Some((user, pass)) => {
                        let (sec, u) = (sec.clone(), user.clone());
                        let ok =
                            tokio::task::spawn_blocking(move || sec.check_password(&u, &pass)).await.unwrap_or(false);
                        if ok { Ok((user, Bytes::new())) } else { Err(None) }
                    }
                },
                State::HandshakedScram(m) => match first_scram(&sec, m, r.auth_bytes.clone()).await {
                    Ok((reply, pending)) => {
                        self.state = State::Scram(Box::new(pending));
                        return (resp.with_auth_bytes(reply.into()), true);
                    }
                    Err(e) => Err(Some(e)),
                },
                State::Scram(p) => match (p.token, scram::server_final(*p, &r.auth_bytes)) {
                    // ScramSaslServer: a token logs in as its owner, until the token expires.
                    (true, Ok((id, reply))) => match sec.token_owner(&id) {
                        Some((owner, expiry)) => {
                            token_auth = true;
                            token_expires_ms = Some(expiry);
                            let left = (expiry - token::now_ms()).max(0);
                            life = if life > 0 { life.min(left) } else { left };
                            Ok((owner, reply.into()))
                        }
                        None => Err(None),
                    },
                    (false, Ok((user, reply))) => Ok((user, reply.into())),
                    (_, Err(_)) => Err(None),
                },
                State::OAuth => match oauthbearer::initial_response(&r.auth_bytes) {
                    None => Err(Some("Invalid OAUTHBEARER client first message")),
                    Some((authzid, jwt)) => {
                        let validator =
                            sec.cfg.oauthbearer.as_ref().expect("invariant: OAuth handshake requires a validator");
                        match validator.validate(jwt).await {
                            Ok(token) if authzid.is_empty() || authzid == token.user => {
                                token_expires_ms = Some(token.expires_ms);
                                life = if life > 0 { life.min(token.lifetime_ms) } else { token.lifetime_ms };
                                Ok((token.user, Bytes::new()))
                            }
                            Ok(_) => Err(Some("OAUTHBEARER authorization ID differs from token principal")),
                            Err(reason) => {
                                self.log_failure(reason);
                                sec.failed(self.ip);
                                self.state = State::OAuthError;
                                return (
                                    resp.with_auth_bytes(Bytes::from_static(oauthbearer::INVALID_TOKEN.as_bytes())),
                                    true,
                                );
                            }
                        }
                    }
                },
                #[cfg(feature = "gssapi")]
                State::Gssapi(mut acceptor) => {
                    let token = r.auth_bytes.clone();
                    let step = tokio::task::spawn_blocking(move || {
                        let step = acceptor.step(&token);
                        (acceptor, step)
                    })
                    .await;
                    match step {
                        Ok((acceptor, Ok(gssapi::Step::Reply(reply)))) => {
                            self.state = State::Gssapi(acceptor);
                            return (resp.with_auth_bytes(reply.into()), true);
                        }
                        Ok((_, Ok(gssapi::Step::Done(user)))) => Ok((user, Bytes::new())),
                        Ok((_, Err(reason))) => {
                            // Kerberos reasons (wrong key, no rule matches) help the operator and hold no secrets.
                            tracing::info!(peer = %self.ip, %reason, "GSSAPI authentication failed");
                            Err(None)
                        }
                        Err(_) => Err(None),
                    }
                }
                State::OAuthError => {
                    let msg = (r.auth_bytes.as_ref() == b"\x01").then_some(oauthbearer::INVALID_TOKEN);
                    tokio::time::sleep(FAILED_AUTH_DELAY).await;
                    return (fail(msg), false);
                }
                State::Start | State::Done => {
                    self.log_failure("unexpected SaslAuthenticate");
                    self.state = if self.authenticated { State::Done } else { State::Start };
                    return (
                        SaslAuthenticateResponse::default()
                            .with_error_code(ILLEGAL_SASL_STATE)
                            .with_error_message(Some(s("Unexpected SaslAuthenticate"))),
                        false,
                    );
                }
            };
        match outcome {
            Ok((user, reply)) => {
                let principal = format!("User:{user}");
                if self.authenticated && *self.az.principal != principal {
                    self.log_failure("principal change during re-authentication");
                    sec.failed(self.ip);
                    return (fail(Some("Cannot change principals during re-authentication")), false);
                }
                self.az.principal = principal.into();
                self.authenticated = true;
                self.state = State::Done;
                self.token_expires_ms = token_expires_ms;
                self.token_auth = token_auth;
                let now = tokio::time::Instant::now();
                self.expires = (life > 0).then(|| now.checked_add(Duration::from_millis(life as u64)).unwrap_or(now));
                self.az.login_event(&mech, "success", phase);
                tracing::debug!(ip = %self.ip, principal = ?self.az.principal, mechanism = %mech, %phase, "SASL authentication completed");
                (resp.with_auth_bytes(reply).with_session_lifetime_ms(if version >= 1 { life } else { 0 }), true)
            }
            Err(msg) => {
                self.log_failure(msg.unwrap_or("invalid credentials"));
                sec.failed(self.ip);
                tokio::time::sleep(FAILED_AUTH_DELAY).await;
                (fail(msg), false)
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn sec(dir: &Path, mechs: &[&str]) -> Arc<Security> {
        let cfg = Config { mechanisms: mechs.iter().map(|m| m.to_string()).collect(), ..Config::default() };
        let s = Security::open(dir, cfg).unwrap();
        futures_util::FutureExt::now_or_never(s.alter_users(|u| {
            for m in Mechanism::ALL {
                u.entry("alice".into()).or_default().insert(m, scram::new_credential(m, "pw", 4096));
            }
        }))
        .expect("single node: completes at once")
        .unwrap();
        Arc::new(s)
    }

    fn tmp(name: &str) -> PathBuf {
        let d = std::env::temp_dir().join(format!("vayu-auth-{name}-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&d);
        d
    }

    #[tokio::test(start_paused = true)]
    async fn sasl_state_machine() {
        let d = tmp("sm");
        let sec = sec(&d, &["PLAIN", "SCRAM-SHA-512"]);
        let ip: IpAddr = "127.0.0.1".parse().unwrap();
        let new = || Session::new(sec.clone(), "User:ANONYMOUS".into(), ip, 0, true);

        // PLAIN success.
        let mut ss = new();
        assert!(!ss.authenticated());
        let (r, ok) = ss.handshake(SaslHandshakeRequest::default().with_mechanism(s("PLAIN")));
        assert!(ok && r.error_code == 0 && r.mechanisms.len() == 2);
        let (r, ok) = ss
            .authenticate(SaslAuthenticateRequest::default().with_auth_bytes(Bytes::from_static(b"\0alice\0pw")), 2)
            .await;
        assert!(ok && r.error_code == 0, "{:?}", r.error_message);
        assert!(ss.authenticated() && &*ss.az.principal == "User:alice");
        // A second token after success is a protocol error.
        let (r, ok) = ss.authenticate(SaslAuthenticateRequest::default(), 2).await;
        assert!(!ok && r.error_code == ILLEGAL_SASL_STATE);

        // Wrong password, unknown mechanism, token before handshake.
        let mut ss = new();
        ss.handshake(SaslHandshakeRequest::default().with_mechanism(s("PLAIN")));
        let (r, ok) = ss
            .authenticate(SaslAuthenticateRequest::default().with_auth_bytes(Bytes::from_static(b"\0alice\0nope")), 2)
            .await;
        assert!(!ok && r.error_code == SASL_AUTHENTICATION_FAILED && !ss.authenticated());
        let (r, ok) = new().handshake(SaslHandshakeRequest::default().with_mechanism(s("SCRAM-SHA-256")));
        assert!(!ok && r.error_code == UNSUPPORTED_SASL_MECHANISM);
        let (r, ok) = new().authenticate(SaslAuthenticateRequest::default(), 2).await;
        assert!(!ok && r.error_code == ILLEGAL_SASL_STATE);

        // SCRAM-SHA-512, then re-authentication as the same user.
        let mut ss = new();
        for _ in 0..2 {
            ss.handshake(SaslHandshakeRequest::default().with_mechanism(s("SCRAM-SHA-512")));
            let (mut c, first) = scram::ScramClient::new(Mechanism::Sha512, "alice", "pw");
            let (r, ok) = ss.authenticate(SaslAuthenticateRequest::default().with_auth_bytes(first.into()), 2).await;
            assert!(ok && r.error_code == 0);
            let fin = c.final_message(&r.auth_bytes).unwrap();
            let (r, ok) = ss.authenticate(SaslAuthenticateRequest::default().with_auth_bytes(fin.into()), 2).await;
            assert!(ok && r.error_code == 0);
            c.verify(&r.auth_bytes).unwrap();
            assert_eq!(&*ss.az.principal, "User:alice");
        }
        // Re-authentication may not switch mechanism.
        assert!(!ss.handshake(SaslHandshakeRequest::default().with_mechanism(s("PLAIN"))).1);

        // Brute-force brake: after MAX_FAILURES, even the right password fails for a while.
        for _ in 0..MAX_FAILURES {
            sec.failed(ip);
        }
        let mut ss = new();
        ss.handshake(SaslHandshakeRequest::default().with_mechanism(s("PLAIN")));
        let (r, _) = ss
            .authenticate(SaslAuthenticateRequest::default().with_auth_bytes(Bytes::from_static(b"\0alice\0pw")), 2)
            .await;
        assert_eq!(r.error_code, SASL_AUTHENTICATION_FAILED);

        // Persisted: reopen sees the same users, hashed only.
        let raw = std::fs::read_to_string(d.join(USERS_FILE)).unwrap();
        assert!(raw.contains("stored_key") && !raw.contains("\"pw\""));
        assert!(Security::open(&d, Config::default()).unwrap().check_password("alice", "pw"));
        let _ = std::fs::remove_dir_all(&d);
    }

    /// SaslServerAuthenticator: enabling OAuth does not route another mechanism through it.
    #[tokio::test(start_paused = true)]
    async fn oauthbearer_mixed_listener() {
        let d = tmp("oauth-mixed");
        let mut security = sec(&d, &["PLAIN", "SCRAM-SHA-256", "SCRAM-SHA-512", oauthbearer::MECHANISM]);
        let ip = "127.0.0.1".parse().unwrap();
        let mut missing = Session::new(security.clone(), "User:ANONYMOUS".into(), ip, 0, true);
        let handshake = |mech: &str| SaslHandshakeRequest::default().with_mechanism(s(mech));
        assert_eq!(missing.handshake(handshake(oauthbearer::MECHANISM)).0.error_code, UNSUPPORTED_SASL_MECHANISM);
        drop(missing);
        Arc::get_mut(&mut security).unwrap().cfg.oauthbearer = Some(oauthbearer::tests::signed().await.0);
        let new = |sasl| Session::new(security.clone(), "User:ANONYMOUS".into(), ip, 0, sasl);
        let anon = new(false);
        assert!(anon.authenticated() && !anon.expired() && !anon.oauth_exchange());
        assert_eq!(&*anon.az.principal, "User:ANONYMOUS");
        let mut plain = new(true);
        assert!(plain.handshake(handshake("PLAIN")).1);
        let request = |bytes| SaslAuthenticateRequest::default().with_auth_bytes(bytes);
        let (res, keep) = plain.authenticate(request(Bytes::from_static(b"\0alice\0pw")), 2).await;
        assert!(keep && res.error_code == 0 && res.session_lifetime_ms == 0);
        assert_eq!(&*plain.az.principal, "User:alice");
        assert!(!plain.handshake(handshake(oauthbearer::MECHANISM)).1);
        for mech in Mechanism::ALL {
            let mut sess = new(true);
            assert!(sess.handshake(handshake(mech.name())).1);
            let (mut client, first) = scram::ScramClient::new(mech, "alice", "pw");
            let (res, keep) = sess.authenticate(request(first.into()), 2).await;
            assert!(keep && !sess.authenticated());
            let last = client.final_message(&res.auth_bytes).unwrap();
            let (res, keep) = sess.authenticate(request(last.into()), 2).await;
            client.verify(&res.auth_bytes).unwrap();
            assert!(keep && sess.authenticated() && res.session_lifetime_ms == 0);
            assert_eq!(&*sess.az.principal, "User:alice");
        }
        let _ = std::fs::remove_dir_all(d);
    }

    /// OAuthBearerSaslServerTest: extensions, authzid and the final acknowledgment of an OAuth error.
    #[tokio::test(start_paused = true)]
    async fn oauthbearer_exchange_and_reauth_lifetimes() {
        let now = oauthbearer::unix_ms() / 1000;
        let (validator, sign) = oauthbearer::tests::signed().await;
        let session = |reauth_ms| {
            let sec = Security::open(
                &tmp("oauth"),
                Config {
                    mechanisms: vec![oauthbearer::MECHANISM.into()],
                    oauthbearer: Some(validator.clone()),
                    reauth_ms,
                    ..Config::default()
                },
            )
            .unwrap();
            Session::new(Arc::new(sec), "User:ANONYMOUS".into(), "127.0.0.1".parse().unwrap(), 0, true)
        };
        let handshake = |sess: &mut Session| {
            let (res, keep) = sess.handshake(SaslHandshakeRequest::default().with_mechanism(s(oauthbearer::MECHANISM)));
            assert!(keep && res.error_code == 0 && sess.oauth_exchange());
        };
        let request = |user, authzid, exp| {
            let token = sign(user, exp);
            SaslAuthenticateRequest::default()
                .with_auth_bytes(format!("n,{authzid},\x01auth=Bearer {token}\x01trace=example\x01\x01").into())
        };
        let response =
            |bytes: &'static [u8]| SaslAuthenticateRequest::default().with_auth_bytes(Bytes::from_static(bytes));

        let mut sess = session(10_000);
        handshake(&mut sess);
        let (res, keep) = sess.authenticate(request("alice", "a=alice", now + 5), 2).await;
        assert!(keep && res.error_code == 0 && res.auth_bytes.is_empty());
        assert_eq!(&*sess.az.principal, "User:alice");
        assert!((1..=5_000).contains(&res.session_lifetime_ms));
        assert!(!sess.oauth_exchange());

        // Same principal re-authenticates before expiry. The broker limit wins for a longer token.
        handshake(&mut sess);
        let (res, keep) = sess.authenticate(request("alice", "", now + 120), 2).await;
        assert!(keep && res.error_code == 0);
        assert_eq!(res.session_lifetime_ms, 10_000);
        tokio::time::advance(Duration::from_millis(9_999)).await;
        assert!(!sess.expired());
        tokio::time::advance(Duration::from_millis(1)).await;
        assert!(sess.expired());
        handshake(&mut sess);
        let (res, keep) = sess.authenticate(request("bob", "", now + 120), 2).await;
        assert!(!keep && res.error_code == SASL_AUTHENTICATION_FAILED);
        assert_eq!(&*res.error_message.unwrap(), "Cannot change principals during re-authentication");

        for version in [0, 1, 2] {
            let mut sess = session(0);
            handshake(&mut sess);
            let (res, keep) = sess.authenticate(request("alice", "", now + 60), version).await;
            assert!(keep && res.error_code == 0 && !sess.expired());
            assert_eq!(res.session_lifetime_ms > 0, version > 0);
            tokio::time::advance(Duration::from_secs(60)).await;
            assert!(sess.expired(), "even with no broker limit and for v{version}");
        }
        let mut sess = session(0);
        handshake(&mut sess);
        let (res, keep) = sess.authenticate(request("alice", "", now - 1), 2).await;
        assert!(keep && !sess.authenticated());
        assert_eq!(res.auth_bytes, oauthbearer::INVALID_TOKEN.as_bytes());

        // Wall time can jump past expiration while the monotonic timer is still running.
        let mut sess = session(0);
        handshake(&mut sess);
        assert!(sess.authenticate(request("alice", "", now + 60), 2).await.1);
        sess.token_expires_ms = Some(oauthbearer::unix_ms());
        assert!(sess.expired());

        for ack in [&b"\x01"[..], &b"wrong"[..]] {
            let mut sess = session(0);
            for _ in 0..MAX_FAILURES - 1 {
                sess.az.sec.failed(sess.ip);
            }
            handshake(&mut sess);
            let (res, keep) = sess.authenticate(request("alice", "", now - 60), 2).await;
            assert!(keep && res.error_code == 0 && res.session_lifetime_ms == 0 && res.error_message.is_none());
            assert_eq!(res.auth_bytes, oauthbearer::INVALID_TOKEN.as_bytes());
            assert!(sess.az.sec.blocked(sess.ip) && !sess.authenticated());
            let (res, keep) = sess.authenticate(response(ack), 2).await;
            assert!(!keep && res.error_code == SASL_AUTHENTICATION_FAILED && res.auth_bytes.is_empty());
            assert_eq!(
                &*res.error_message.unwrap(),
                if ack == b"\x01" {
                    oauthbearer::INVALID_TOKEN
                } else {
                    "Authentication failed during authentication due to invalid credentials with SASL mechanism OAUTHBEARER"
                }
            );
        }

        let mut sess = session(0);
        handshake(&mut sess);
        let (res, keep) = sess.authenticate(request("alice", "a=bob", now + 60), 2).await;
        assert!(!keep && res.error_code == SASL_AUTHENTICATION_FAILED && !sess.authenticated());
        assert_eq!(&*res.error_message.unwrap(), "OAUTHBEARER authorization ID differs from token principal");
        let mut sess = session(0);
        handshake(&mut sess);
        let (res, keep) = sess.authenticate(response(b""), 2).await;
        assert!(!keep && res.error_code == SASL_AUTHENTICATION_FAILED && !sess.authenticated());
    }

    /// OAuthBearerSaslServerTest: malformed messages fail without logging any credential bytes.
    #[tokio::test(start_paused = true)]
    async fn oauthbearer_bad_frames_and_failure_log() {
        #[derive(Clone, Default)]
        struct Log(Arc<Mutex<Vec<u8>>>);
        impl Write for Log {
            fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
                self.0.lock().unwrap().write(buf)
            }
            fn flush(&mut self) -> std::io::Result<()> {
                Ok(())
            }
        }
        let log = Log::default();
        let writer = log.clone();
        let subscriber = tracing_subscriber::fmt()
            .without_time()
            .with_ansi(false)
            .with_max_level(tracing::Level::DEBUG)
            .with_writer(move || writer.clone())
            .finish();
        // tracing caches whether a log line is enabled when it is first hit. With a single
        // dispatcher (this test's) it asks only the default of the thread that hits it first, so
        // another test's thread without a subscriber turns the line off for good. With a second
        // one registered for the rest of the process, every dispatcher is asked.
        static OTHER: std::sync::OnceLock<tracing::Dispatch> = std::sync::OnceLock::new();
        OTHER.get_or_init(|| tracing::Dispatch::new(tracing::subscriber::NoSubscriber::default()));
        let _guard = tracing::subscriber::set_default(subscriber);
        let (validator, sign) = oauthbearer::tests::signed().await;
        let mut sec = Security::disabled();
        sec.cfg.mechanisms = vec![oauthbearer::MECHANISM.into(), "PLAIN".into()];
        sec.cfg.oauthbearer = Some(validator);
        let sec = Arc::new(sec);
        let new = || Session::new(sec.clone(), "User:ANONYMOUS".into(), "192.0.2.7".parse().unwrap(), 0, true);
        let handshake = || SaslHandshakeRequest::default().with_mechanism(s(oauthbearer::MECHANISM));
        let now = oauthbearer::unix_ms() / 1000;
        let jwt = sign("sensitive-claim", now + 60);
        let expired = sign("sensitive-claim", now - 1);
        let auth = format!("auth=Bearer {jwt}");
        // Another test's thread, without a subscriber, logs the failure first and so registers
        // the callsite: that must not turn it off for this thread's subscriber.
        std::thread::scope(|t| drop(t.spawn(|| new().log_failure("another test"))));
        for msg in [
            Vec::new(),
            format!("n,,\x01extension={jwt}\x01\x01").into_bytes(),
            format!("n,,\x01auth=Basic {jwt}\x01\x01").into_bytes(),
            format!("n,,\x01{auth}\x01{auth}\x01\x01").into_bytes(),
            format!("n,,\x01{auth}\x01bad-name=x\x01\x01").into_bytes(),
            format!("n,,\x01{auth}\x01trace=x\x01trace=y\x01\x01").into_bytes(),
            format!("n,,\x01{auth}{}\x01\x01", "a".repeat(16384)).into_bytes(),
            [format!("n,,\x01{auth}\x01trace=").as_bytes(), b"\xff\x01\x01"].concat(),
            format!("n,a={jwt},\x01{auth}\x01\x01").into_bytes(),
        ] {
            let mut sess = new();
            assert!(sess.handshake(handshake()).1);
            let (r, keep) = sess.authenticate(SaslAuthenticateRequest::default().with_auth_bytes(msg.into()), 2).await;
            assert!(!keep && r.error_code == SASL_AUTHENTICATION_FAILED && !sess.authenticated());
            assert!(!r.error_message.unwrap().contains(&jwt));
        }
        let mut sess = new();
        assert!(sess.handshake(handshake()).1);
        let req =
            SaslAuthenticateRequest::default().with_auth_bytes(format!("n,,\x01auth=Bearer {expired}\x01\x01").into());
        assert_eq!(sess.authenticate(req, 2).await.0.auth_bytes, oauthbearer::INVALID_TOKEN.as_bytes());
        assert!(!sess.authenticated());
        assert_eq!(sess.handshake(handshake()).0.error_code, ILLEGAL_SASL_STATE);
        assert!(!new().handshake(SaslHandshakeRequest::default().with_mechanism(s(jwt.clone()))).1);
        let logs = String::from_utf8(log.0.lock().unwrap().clone()).unwrap();
        for expected in ["peer=192.0.2.7", "User:ANONYMOUS", "JWT expired", "Invalid OAUTHBEARER", "authorization ID"] {
            assert!(logs.contains(expected), "missing {expected}");
        }
        assert!(!logs.contains("sensitive-claim") && !logs.contains(&jwt) && !logs.contains(&expired));
    }

    /// StandardAuthorizerTest: both named and by-type checks use the selected implementation.
    #[test]
    fn authorizer_selection() {
        struct OnlyByType;
        impl Authorizer for OnlyByType {
            fn authorize(&self, principal: Option<&str>, host: &str, op: i8, rt: i8, name: Option<&str>) -> bool {
                assert_eq!((principal, host, op, rt), (Some("User:root"), "h", acl::WRITE, acl::TOPIC));
                name.is_none()
            }
        }
        let cfg = Config { authorizer: true, super_users: vec!["User:root".into()], ..Config::default() };
        let sec = Security::open(&tmp("selection"), cfg.clone()).unwrap();
        assert!(sec.allowed("User:root", "h", acl::WRITE, acl::TOPIC, "t"));
        assert!(sec.check(None, "h", acl::WRITE, acl::TOPIC, Some("t")));
        assert!(!sec.allowed_any("User:ANONYMOUS", "h", acl::WRITE, acl::TOPIC));
        let sec = Security::open_with_authorizer(&tmp("custom"), cfg, Some(Box::new(OnlyByType))).unwrap();
        let az = Authz { sec: Arc::new(sec), principal: "User:root".into(), host: "h".into() };
        assert!(!az.topic(acl::WRITE, "t"));
        assert!(az.sec.allowed_any(&az.principal, &az.host, acl::WRITE, acl::TOPIC));
    }

    /// SaslServerAuthenticator / OAuthBearerSaslServerTest: only the established identity
    /// and a server-supplied reason may reach the audit stream.
    #[tokio::test(start_paused = true)]
    async fn audit_sasl_and_denials_exclude_credentials() {
        let d = tmp("login-audit");
        std::fs::create_dir(&d).unwrap();
        let path = d.join("events");
        let (validator, sign) = oauthbearer::tests::signed().await;
        let cfg = Config {
            mechanisms: vec!["PLAIN".into(), "OAUTHBEARER".into(), "SCRAM-SHA-256".into()],
            oauthbearer: Some(validator),
            authorizer: true,
            ..Config::default()
        };
        let sec = Arc::new(Security::open(&d, cfg).unwrap());
        let password = "sensitive-password";
        sec.alter_users(|u| {
            u.entry("alice".into())
                .or_default()
                .insert(Mechanism::Sha256, scram::new_credential(Mechanism::Sha256, password, 4096));
        })
        .await
        .unwrap();
        let audit = Arc::new(crate::audit::Audit::file(&path).unwrap());
        assert!(sec.audit.set(audit.clone()).is_ok());
        let session = |mechanism: &str| {
            let mut ss = Session::new(sec.clone(), "User:ANONYMOUS".into(), "10.2.3.4".parse().unwrap(), 0, true);
            assert!(ss.handshake(SaslHandshakeRequest::default().with_mechanism(s(mechanism))).1);
            ss
        };
        let now = oauthbearer::unix_ms() / 1000;
        let token = sign("alice", now + 120);
        let expired = sign("private-claim", now - 120);
        for (mechanism, input, success) in [
            ("PLAIN", format!("\0alice\0{password}"), true),
            ("PLAIN", "\0alice\0wrong-secret".into(), false),
            ("PLAIN", String::new(), false),
            ("OAUTHBEARER", format!("n,,\x01auth=Bearer {token}\x01\x01"), true),
            ("OAUTHBEARER", format!("n,,\x01auth=Bearer {expired}\x01\x01"), false),
        ] {
            let mut ss = session(mechanism);
            ss.authenticate(SaslAuthenticateRequest::default().with_auth_bytes(input.into()), 2).await;
            assert_eq!(ss.authenticated(), success);
        }
        let mut ss = session("SCRAM-SHA-256");
        let (mut client, first) = scram::ScramClient::new(Mechanism::Sha256, "alice", password);
        let (res, _) = ss.authenticate(SaslAuthenticateRequest::default().with_auth_bytes(first.into()), 2).await;
        let proof = client.final_message(&res.auth_bytes).unwrap();
        ss.authenticate(SaslAuthenticateRequest::default().with_auth_bytes(proof.clone().into()), 2).await;
        assert!(ss.authenticated());
        assert!(!ss.az.topic(acl::WRITE, "orders"));
        assert!(!sec.allowed_any(&ss.az.principal, &ss.az.host, acl::WRITE, acl::TOPIC));
        drop(ss);
        drop(sec);
        Arc::into_inner(audit).unwrap().finish();
        let text = std::fs::read_to_string(path).unwrap();
        for secret in
            [password, "wrong-secret", &token, &expired, "private-claim", std::str::from_utf8(&proof).unwrap()]
        {
            assert!(!text.contains(secret));
        }
        let events: Vec<serde_json::Value> = text.lines().map(|s| serde_json::from_str(s).unwrap()).collect();
        assert_eq!(events.len(), 8);
        for (i, e) in events.iter().enumerate() {
            assert_eq!(e["client_address"], "10.2.3.4");
            assert!(e["ts_ms"].as_i64().unwrap() > 0 && !e["reason"].as_str().unwrap().is_empty());
            let failure = matches!(i, 1 | 2 | 4);
            assert_eq!(e["principal"], if failure { "User:ANONYMOUS" } else { "User:alice" });
            assert_eq!(e["action"], if i < 6 { "sasl_login" } else { "WRITE" });
            assert_eq!(
                e["outcome"],
                if failure {
                    "failure"
                } else if i < 6 {
                    "success"
                } else {
                    "denied"
                }
            );
        }
        assert_eq!(events[6]["resource"], "TOPIC:orders");
        assert_eq!(events[7]["resource"], "TOPIC:*");
        std::fs::remove_dir_all(d).unwrap();
    }

    #[test]
    fn super_users_and_disabled_authorizer() {
        let d = tmp("su");
        let cfg = Config { authorizer: true, super_users: vec!["User:admin".into()], ..Config::default() };
        let sec = Security::open(&d, cfg).unwrap();
        assert!(sec.allowed("User:admin", "h", acl::ALTER, acl::CLUSTER, acl::CLUSTER_NAME));
        assert!(!sec.allowed("User:bob", "h", acl::DESCRIBE, acl::TOPIC, "t"));
        assert!(Security::disabled().allowed("User:bob", "h", acl::DESCRIBE, acl::TOPIC, "t"));
        let _ = std::fs::remove_dir_all(&d);
    }
}
