// SPDX-License-Identifier: AGPL-3.0-only
// Copyright (c) 2026 VayuMQ authors

//! Security: SASL authentication (PLAIN, SCRAM-SHA-256/512), the user store, Kafka ACLs and
//! per-connection sessions. TLS lives in `tls.rs`, per-API authorization rules in `apis.rs`.
//!
//! Users and ACLs are small JSON files in the data dir (`users.json`, `acls.json`), written
//! atomically (temp file + fsync + rename + dir fsync). Only SCRAM credentials are stored
//! (salt, StoredKey, ServerKey), never passwords.
//!
//! In a cluster the replicated metadata (`cluster::meta`) is the source of truth: changes are
//! proposed through Raft, every node applies them, and the files become a local cache. Each
//! node merges the files it had before joining once, when it first catches up.

pub mod acl;
pub mod apis;
pub mod cli;
pub mod scram;
pub mod tls;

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
    /// sasl.enabled.mechanisms
    pub mechanisms: Vec<String>,
    /// connections.max.reauth.ms (0 = sessions never expire)
    pub reauth_ms: i64,
}

pub struct Security {
    dir: PathBuf,
    users: RwLock<Users>,
    acls: RwLock<Vec<Acl>>,
    quotas: RwLock<Vec<crate::quota::Quota>>,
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
    std::fs::create_dir_all(dir)?;
    Ok(write_atomic(dir, QUOTAS_FILE, &serde_json::to_vec_pretty(q)?)?)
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
        let users = load_users(dir)?;
        let acls: Vec<Acl> = load(dir, ACLS_FILE)?;
        let quotas = load(dir, QUOTAS_FILE)?;
        Ok(Security {
            dir: dir.to_path_buf(),
            users: RwLock::new(users),
            acls: RwLock::new(acls),
            quotas: RwLock::new(quotas),
            cfg,
            failures: Mutex::default(),
            cluster: OnceLock::new(),
            sync_lock: Mutex::default(),
        })
    }

    #[cfg(test)]
    pub fn disabled() -> Security {
        Security {
            dir: PathBuf::new(),
            users: RwLock::default(),
            acls: RwLock::default(),
            quotas: RwLock::default(),
            cfg: Config::default(),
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
        !self.cfg.authorizer
            || self.cfg.super_users.iter().any(|u| u == principal)
            || acl::authorize(
                &self.acls.read().unwrap(),
                principal,
                host,
                op,
                resource_type,
                name,
                self.cfg.allow_if_no_acl,
            )
    }

    pub fn allowed_any(&self, principal: &str, host: &str, op: i8, resource_type: i8) -> bool {
        !self.cfg.authorizer
            || self.cfg.super_users.iter().any(|u| u == principal)
            || acl::authorize_any(
                &self.acls.read().unwrap(),
                principal,
                host,
                op,
                resource_type,
                self.cfg.allow_if_no_acl,
            )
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
}

enum State {
    Start,
    Handshaked(Option<Mechanism>), // None = PLAIN
    Scram(Box<scram::ScramPending>),
    Done,
}

/// One client connection's authentication state (SaslServerAuthenticator's role).
pub struct Session {
    pub az: Authz,
    pub ip: IpAddr,
    /// Advertised port of the listener this connection came in on.
    pub port: i32,
    /// The listener is SASL_PLAINTEXT or SASL_SSL.
    pub sasl: bool,
    state: State,
    authenticated: bool,
    mechanism: Option<String>,
    expires: Option<Instant>,
}

impl Session {
    /// `principal`: User:ANONYMOUS, or the client certificate DN on SSL listeners.
    pub fn new(sec: Arc<Security>, principal: String, ip: IpAddr, port: i32, sasl: bool) -> Session {
        let az = Authz { sec, principal: principal.into(), host: ip.to_string().into() };
        Session { az, ip, port, sasl, state: State::Start, authenticated: !sasl, mechanism: None, expires: None }
    }

    pub fn authenticated(&self) -> bool {
        self.authenticated
    }

    /// KIP-368: past connections.max.reauth.ms without re-authenticating, only SASL requests are served.
    pub fn expired(&self) -> bool {
        self.expires.is_some_and(|t| Instant::now() >= t)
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
        match self.state {
            State::Start | State::Done if enabled && reauth_ok => {
                self.state = State::Handshaked(Mechanism::from_name(&wanted));
                self.mechanism = Some(wanted);
                (resp, true)
            }
            State::Start | State::Done => {
                tracing::debug!("{}: unsupported SASL mechanism {wanted:?}", self.ip);
                (resp.with_error_code(UNSUPPORTED_SASL_MECHANISM), false)
            }
            _ => (resp.with_error_code(ILLEGAL_SASL_STATE), false),
        }
    }

    /// SaslAuthenticate. Returns (response, keep connection). Failures are delayed.
    pub async fn authenticate(&mut self, r: SaslAuthenticateRequest, version: i16) -> (SaslAuthenticateResponse, bool) {
        let resp = SaslAuthenticateResponse::default().with_error_message(None);
        let sec = self.az.sec.clone();
        let mech = self.mechanism.clone().unwrap_or_default();
        let fail = |msg: Option<&str>| {
            SaslAuthenticateResponse::default().with_error_code(SASL_AUTHENTICATION_FAILED).with_error_message(Some(s(msg.map_or_else(
                // No detail by default: it could reveal whether the user exists (SaslServerAuthenticator).
                || format!("Authentication failed during authentication due to invalid credentials with SASL mechanism {mech}"),
                String::from,
            ))))
        };
        if sec.blocked(self.ip) {
            tokio::time::sleep(FAILED_AUTH_DELAY).await;
            return (
                fail(Some("Authentication failed: too many failed attempts from this address, try again later")),
                false,
            );
        }
        let outcome: Result<(String, Bytes), Option<&'static str>> =
            match std::mem::replace(&mut self.state, State::Start) {
                State::Handshaked(None) => match scram::parse_plain(&r.auth_bytes) {
                    None => Err(Some("Authentication failed: Invalid SASL/PLAIN response")),
                    Some((user, pass)) => {
                        let (sec, u) = (sec.clone(), user.clone());
                        let ok =
                            tokio::task::spawn_blocking(move || sec.check_password(&u, &pass)).await.unwrap_or(false);
                        if ok { Ok((user, Bytes::new())) } else { Err(None) }
                    }
                },
                State::Handshaked(Some(m)) => match scram::server_first(m, &r.auth_bytes, |u| sec.credential(u, m)) {
                    Ok((reply, pending)) => {
                        self.state = State::Scram(Box::new(pending));
                        return (resp.with_auth_bytes(reply.into()), true);
                    }
                    Err(e) => Err(Some(e)),
                },
                State::Scram(p) => match scram::server_final(*p, &r.auth_bytes) {
                    Ok((user, reply)) => Ok((user, reply.into())),
                    Err(_) => Err(None),
                },
                State::Start | State::Done => {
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
                    return (fail(Some("Cannot change principals during re-authentication")), false);
                }
                self.az.principal = principal.into();
                self.authenticated = true;
                self.state = State::Done;
                let life = sec.cfg.reauth_ms;
                self.expires = (life > 0).then(|| Instant::now() + Duration::from_millis(life as u64));
                tracing::debug!("{}: authenticated as {} with {mech}", self.ip, self.az.principal);
                (resp.with_auth_bytes(reply).with_session_lifetime_ms(if version >= 1 { life } else { 0 }), true)
            }
            Err(msg) => {
                tracing::info!("{}: SASL {mech} authentication failed", self.ip);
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
        let new = || Session::new(sec.clone(), "User:ANONYMOUS".into(), ip, 9092, true);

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
