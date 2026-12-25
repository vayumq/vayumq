// SPDX-License-Identifier: AGPL-3.0-only
// Copyright (c) 2026 Cubiconix Technologies Private Limited

//! Delegation tokens (KIP-48): CreateDelegationToken, RenewDelegationToken,
//! ExpireDelegationToken and DescribeDelegationToken, and SCRAM logins with a token
//! (`tokenauth=true`). Mirrors Kafka's KafkaApis / ControllerApis token handlers,
//! `DelegationTokenControlManager` (create, renew, expire, sweep), `DelegationTokenManager`
//! (HmacSHA512 of the token id under `delegation.token.secret.key`, filterToken) and
//! `DelegationTokenCache` (SCRAM credentials from the HMAC).
//!
//! Tokens are replicated in the cluster metadata without their HMAC; every node computes it from
//! the shared secret, as Kafka does. The controller (or the single node) removes expired tokens
//! every `--delegation-token-expiry-check-interval-ms`.

use std::collections::BTreeMap;
use std::sync::Arc;
use std::time::Duration;

use base64::Engine;
use base64::engine::general_purpose::STANDARD as B64;
use bytes::Bytes;
use kafka_protocol::messages::create_delegation_token_response::CreateDelegationTokenResponse;
use kafka_protocol::messages::describe_delegation_token_response::{
    DescribedDelegationToken, DescribedDelegationTokenRenewer,
};
use kafka_protocol::messages::*;
use serde::{Deserialize, Serialize};

use super::scram::{self, Credential, MIN_ITERATIONS, Mechanism};
use super::{Authz, Security, acl, s};

pub const TOKENS_FILE: &str = "tokens.json";
const UNSUPPORTED_VERSION: i16 = 35;
const UNKNOWN_SERVER_ERROR: i16 = -1;
const DELEGATION_TOKEN_AUTH_DISABLED: i16 = 61;
const DELEGATION_TOKEN_NOT_FOUND: i16 = 62;
const DELEGATION_TOKEN_OWNER_MISMATCH: i16 = 63;
const DELEGATION_TOKEN_REQUEST_NOT_ALLOWED: i16 = 64;
const DELEGATION_TOKEN_AUTHORIZATION_FAILED: i16 = 65;
const DELEGATION_TOKEN_EXPIRED: i16 = 66;
const INVALID_PRINCIPAL_TYPE: i16 = 67;
/// DelegationTokenManager.ERROR_TIMESTAMP.
const ERROR_TIMESTAMP: i64 = -1;
/// DelegationTokenControlManager.MAX_RECORDS_PER_EXPIRATION.
const MAX_EXPIRED_PER_SWEEP: usize = 1000;

/// Broker settings (DelegationTokenManagerConfigs). Tokens are off without a secret.
#[derive(Clone)]
pub struct TokenConfig {
    /// delegation.token.secret.key: the same on every node.
    pub secret: Vec<u8>,
    /// delegation.token.max.lifetime.ms (7 days).
    pub max_lifetime_ms: i64,
    /// delegation.token.expiry.time.ms (1 day): the validity before a renewal is needed.
    pub expiry_ms: i64,
    /// delegation.token.expiry.check.interval.ms (1 hour).
    pub check_interval_ms: i64,
}

pub const DEFAULT_MAX_LIFETIME_MS: i64 = 7 * 24 * 60 * 60 * 1000;
pub const DEFAULT_EXPIRY_MS: i64 = 24 * 60 * 60 * 1000;
pub const DEFAULT_CHECK_INTERVAL_MS: i64 = 60 * 60 * 1000;

/// Kafka's TokenInformation (DelegationTokenRecord): principals as `Type:name`.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct TokenInfo {
    pub owner: String,
    pub requester: String,
    pub renewers: Vec<String>,
    pub issue_ms: i64,
    pub expiry_ms: i64,
    pub max_ms: i64,
}

impl TokenInfo {
    fn owner_or_renewer(&self, p: &str) -> bool {
        self.owner == p || self.renewers.iter().any(|r| r == p)
    }
    fn expired(&self, now: i64) -> bool {
        self.max_ms < now || self.expiry_ms < now
    }
}

/// Token id to its information.
pub type Tokens = BTreeMap<String, TokenInfo>;

/// A change to the tokens: set one (create, renew, expire later) or remove some.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub enum Change {
    Put(String, TokenInfo),
    Remove(Vec<String>),
}

pub fn apply(tokens: &mut Tokens, c: &Change) {
    match c {
        Change::Put(id, info) => drop(tokens.insert(id.clone(), info.clone())),
        Change::Remove(ids) => ids.iter().for_each(|id| drop(tokens.remove(id))),
    }
}

pub fn now_ms() -> i64 {
    super::oauthbearer::unix_ms()
}

fn split(p: &str) -> (&str, &str) {
    p.split_once(':').unwrap_or(("User", p))
}

/// Overflow-safe now + duration (DelegationTokenControlManager.sum).
fn sum(now: i64, d: i64) -> i64 {
    now.saturating_add(d)
}

impl Security {
    fn token_cfg(&self) -> Option<&TokenConfig> {
        self.cfg.tokens.as_ref()
    }

    pub fn tokens(&self) -> Tokens {
        match self.cluster.get() {
            Some(c) => c.tokens(),
            None => self.tokens.read().unwrap().clone(),
        }
    }

    /// DelegationTokenManager.createHmac: HmacSHA512(secret, token id).
    fn hmac(&self, id: &str) -> Option<Vec<u8>> {
        Some(vayumq_client::scram::mac(Mechanism::Sha512, &self.token_cfg()?.secret, id.as_bytes()))
    }

    /// DelegationTokenCache.tokenForHmac.
    // ponytail: one HMAC per token per lookup; an hmac -> id map if thousands of tokens ever matter.
    fn token_for_hmac(&self, hmac: &[u8]) -> Option<(String, TokenInfo)> {
        self.tokens().into_iter().find(|(id, _)| self.hmac(id).is_some_and(|h| scram::ct_eq(&h, hmac)))
    }

    /// A SCRAM credential for logging in with token `id` (DelegationTokenManager
    /// .prepareScramCredentials: the base64 HMAC is the password, at the minimum iterations).
    /// None for an unknown or expired token. Blocking (PBKDF2).
    pub fn token_credential(&self, id: &str, m: Mechanism) -> Option<Credential> {
        let info = self.tokens().get(id).cloned()?;
        if info.expired(now_ms()) {
            return None;
        }
        Some(scram::new_credential(m, &B64.encode(self.hmac(id)?), MIN_ITERATIONS))
    }

    /// The principal a token logs in as and when its session ends: its owner, its expiry.
    pub fn token_owner(&self, id: &str) -> Option<(String, i64)> {
        self.tokens().get(id).map(|t| (split(&t.owner).1.to_string(), t.expiry_ms))
    }

    /// Apply a change and persist; in a cluster, through Raft. An error code and message.
    pub async fn change_tokens(&self, change: Change) -> Result<(), (i16, String)> {
        let Some(c) = self.cluster.get() else {
            let mut g = self.tokens.write().unwrap();
            let mut next = g.clone();
            apply(&mut next, &change);
            super::save_json(&self.dir, TOKENS_FILE, &next).map_err(|e| (UNKNOWN_SERVER_ERROR, format!("{e:#}")))?;
            *g = next;
            return Ok(());
        };
        let cmd = crate::cluster::Cmd::AlterTokens { change: change.clone() };
        c.propose(cmd).await?;
        c.wait_for(|m| match &change {
            Change::Put(id, info) => m.tokens.get(id) == Some(info),
            Change::Remove(ids) => ids.iter().all(|id| !m.tokens.contains_key(id)),
        })
        .await;
        Ok(())
    }

    /// DelegationTokenControlManager.isEnabled plus MetadataVersion.isDelegationTokenSupported:
    /// the error a token request gets before anything else is looked at.
    fn token_unavailable(&self) -> Option<i16> {
        if self.token_cfg().is_none() {
            return Some(DELEGATION_TOKEN_AUTH_DISABLED);
        }
        self.cluster.get().is_some_and(|c| !c.meta_allows_tokens()).then_some(UNSUPPORTED_VERSION)
    }
}

/// KafkaApis.allowTokenRequests: never over a token-authenticated connection, PLAINTEXT, or
/// SSL without a client certificate (both leave the principal ANONYMOUS on a non-SASL listener).
pub fn requests_allowed(sasl: bool, token_auth: bool, principal: &str) -> bool {
    !token_auth && (sasl || principal != "User:ANONYMOUS")
}

/// CreateDelegationToken (KafkaApis.handleCreateTokenRequest, then
/// DelegationTokenControlManager.createDelegationToken).
pub async fn create(az: &Authz, r: CreateDelegationTokenRequest, allowed: bool) -> CreateDelegationTokenResponse {
    let requester = az.principal.to_string();
    let owner = match r.owner_principal_name.as_deref().filter(|n| !n.is_empty()) {
        Some(n) => format!("{}:{n}", r.owner_principal_type.as_deref().unwrap_or("User")),
        None => requester.clone(),
    };
    let (owner_type, owner_name) = split(&owner);
    let (rt, rn) = split(&requester);
    let resp = CreateDelegationTokenResponse::default()
        .with_principal_type(s(owner_type))
        .with_principal_name(s(owner_name))
        .with_token_requester_principal_type(s(rt))
        .with_token_requester_principal_name(s(rn));
    let fail = |code| resp.clone().with_error_code(code);
    if !allowed {
        return fail(DELEGATION_TOKEN_REQUEST_NOT_ALLOWED);
    }
    // The requester may always create a token for itself.
    if owner != requester && !az.ok(acl::CREATE_TOKENS, acl::USER, &owner) {
        return fail(DELEGATION_TOKEN_AUTHORIZATION_FAILED);
    }
    if r.renewers.iter().any(|p| p.principal_type.as_str() != "User") {
        return fail(INVALID_PRINCIPAL_TYPE);
    }
    let sec = &az.sec;
    if let Some(code) = sec.token_unavailable() {
        return fail(code);
    }
    let cfg = sec.token_cfg().expect("invariant: checked above");
    let now = now_ms();
    let life = if r.max_lifetime_ms > 0 { cfg.max_lifetime_ms.min(r.max_lifetime_ms) } else { cfg.max_lifetime_ms };
    let max_ms = sum(now, life);
    let info = TokenInfo {
        owner,
        requester,
        renewers: r.renewers.iter().map(|p| format!("{}:{}", p.principal_type, p.principal_name)).collect(),
        issue_ms: now,
        expiry_ms: max_ms.min(sum(now, cfg.expiry_ms)),
        max_ms,
    };
    let id = uuid::Uuid::new_v4().to_string();
    let hmac = sec.hmac(&id).expect("invariant: enabled");
    if let Err((code, msg)) = sec.change_tokens(Change::Put(id.clone(), info.clone())).await {
        tracing::warn!("CreateDelegationToken: {msg}");
        return fail(code);
    }
    az.changed("create_token", &id);
    resp.with_issue_timestamp_ms(now)
        .with_expiry_timestamp_ms(info.expiry_ms)
        .with_max_timestamp_ms(max_ms)
        .with_token_id(s(id))
        .with_hmac(Bytes::from(hmac))
}

/// RenewDelegationToken (DelegationTokenControlManager.renewDelegationToken).
pub async fn renew(az: &Authz, r: RenewDelegationTokenRequest, allowed: bool) -> RenewDelegationTokenResponse {
    let fail =
        |code| RenewDelegationTokenResponse::default().with_error_code(code).with_expiry_timestamp_ms(ERROR_TIMESTAMP);
    if !allowed {
        return fail(DELEGATION_TOKEN_REQUEST_NOT_ALLOWED);
    }
    let sec = &az.sec;
    if let Some(code) = sec.token_unavailable() {
        return fail(code);
    }
    let Some((id, mut info)) = sec.token_for_hmac(&r.hmac) else { return fail(DELEGATION_TOKEN_NOT_FOUND) };
    let now = now_ms();
    if info.expired(now) {
        return fail(DELEGATION_TOKEN_EXPIRED);
    }
    if !info.owner_or_renewer(&az.principal) {
        return fail(DELEGATION_TOKEN_OWNER_MISMATCH);
    }
    let cfg = sec.token_cfg().expect("invariant: enabled");
    let period = if r.renew_period_ms > 0 { cfg.expiry_ms.min(r.renew_period_ms) } else { cfg.expiry_ms };
    info.expiry_ms = info.max_ms.min(sum(now, period));
    let expiry = info.expiry_ms;
    if let Err((code, msg)) = sec.change_tokens(Change::Put(id.clone(), info)).await {
        tracing::warn!("RenewDelegationToken: {msg}");
        return fail(code);
    }
    az.changed("renew_token", &id);
    RenewDelegationTokenResponse::default().with_expiry_timestamp_ms(expiry)
}

/// ExpireDelegationToken (DelegationTokenControlManager.expireDelegationToken): a negative period
/// removes the token now.
pub async fn expire(az: &Authz, r: ExpireDelegationTokenRequest, allowed: bool) -> ExpireDelegationTokenResponse {
    let fail =
        |code| ExpireDelegationTokenResponse::default().with_error_code(code).with_expiry_timestamp_ms(ERROR_TIMESTAMP);
    if !allowed {
        return fail(DELEGATION_TOKEN_REQUEST_NOT_ALLOWED);
    }
    let sec = &az.sec;
    if let Some(code) = sec.token_unavailable() {
        return fail(code);
    }
    let Some((id, mut info)) = sec.token_for_hmac(&r.hmac) else { return fail(DELEGATION_TOKEN_NOT_FOUND) };
    if !info.owner_or_renewer(&az.principal) {
        return fail(DELEGATION_TOKEN_OWNER_MISMATCH);
    }
    let now = now_ms();
    let (change, expiry) = if r.expiry_time_period_ms < 0 {
        (Change::Remove(vec![id.clone()]), now)
    } else if info.expired(now) {
        return fail(DELEGATION_TOKEN_EXPIRED);
    } else {
        info.expiry_ms = info.max_ms.min(sum(now, r.expiry_time_period_ms));
        let e = info.expiry_ms;
        (Change::Put(id.clone(), info), e)
    };
    if let Err((code, msg)) = sec.change_tokens(change).await {
        tracing::warn!("ExpireDelegationToken: {msg}");
        return fail(code);
    }
    az.changed("expire_token", &id);
    ExpireDelegationTokenResponse::default().with_expiry_timestamp_ms(expiry)
}

/// DescribeDelegationToken (KafkaApis.handleDescribeTokensRequest, DelegationTokenManager
/// .filterToken): owners and renewers see their tokens; others need DESCRIBE on the token or
/// DESCRIBE_TOKENS on its owner (a USER resource).
pub fn describe(
    az: &Authz,
    r: &DescribeDelegationTokenRequest,
    allowed: bool,
    version: i16,
) -> DescribeDelegationTokenResponse {
    let fail = |code| DescribeDelegationTokenResponse::default().with_error_code(code);
    if !allowed {
        return fail(DELEGATION_TOKEN_REQUEST_NOT_ALLOWED);
    }
    let sec = &az.sec;
    if sec.token_cfg().is_none() {
        return fail(DELEGATION_TOKEN_AUTH_DISABLED);
    }
    let owners: Option<Vec<String>> =
        r.owners.as_ref().map(|o| o.iter().map(|p| format!("{}:{}", p.principal_type, p.principal_name)).collect());
    if owners.as_ref().is_some_and(Vec::is_empty) {
        return DescribeDelegationTokenResponse::default();
    }
    let me = &*az.principal;
    let tokens = sec
        .tokens()
        .into_iter()
        .filter(|(id, t)| {
            if owners.as_ref().is_some_and(|o| !o.iter().any(|p| t.owner_or_renewer(p))) {
                false
            } else {
                t.owner_or_renewer(me)
                    || az.ok(acl::DESCRIBE, acl::DELEGATION_TOKEN, id)
                    || az.ok(acl::DESCRIBE_TOKENS, acl::USER, &t.owner)
            }
        })
        .map(|(id, t)| {
            let (owner_type, owner_name) = split(&t.owner);
            let mut d = DescribedDelegationToken::default()
                .with_principal_type(s(owner_type))
                .with_principal_name(s(owner_name))
                .with_issue_timestamp(t.issue_ms)
                .with_expiry_timestamp(t.expiry_ms)
                .with_max_timestamp(t.max_ms)
                .with_hmac(Bytes::from(sec.hmac(&id).unwrap_or_default()))
                .with_token_id(s(id))
                .with_renewers(
                    t.renewers
                        .iter()
                        .map(|r| {
                            let (rt, rn) = split(r);
                            DescribedDelegationTokenRenewer::default()
                                .with_principal_type(s(rt))
                                .with_principal_name(s(rn))
                        })
                        .collect(),
                );
            if version > 2 {
                let (qt, qn) = split(&t.requester);
                d = d.with_token_requester_principal_type(s(qt)).with_token_requester_principal_name(s(qn));
            }
            d
        })
        .collect();
    DescribeDelegationTokenResponse::default().with_tokens(tokens)
}

/// The expired tokens to remove now (DelegationTokenControlManager.sweepExpiredDelegationTokens).
pub fn expired(tokens: &Tokens, now: i64) -> Vec<String> {
    tokens.iter().filter(|(_, t)| t.expired(now)).map(|(id, _)| id.clone()).take(MAX_EXPIRED_PER_SWEEP).collect()
}

/// Remove expired tokens every check interval: on the single node, or on the controller.
pub fn spawn_expiry(sec: Arc<Security>) {
    let Some(cfg) = sec.token_cfg().cloned() else { return };
    tokio::spawn(async move {
        let mut tick = tokio::time::interval(Duration::from_millis(cfg.check_interval_ms.max(1) as u64));
        loop {
            tick.tick().await;
            if sec.cluster.get().is_some_and(|c| c.controller() != Some(c.me)) {
                continue;
            }
            let ids = expired(&sec.tokens(), now_ms());
            if ids.is_empty() {
                continue;
            }
            tracing::info!("delegation tokens expired: {}", ids.join(", "));
            if let Err((_, msg)) = sec.change_tokens(Change::Remove(ids)).await {
                tracing::warn!("removing expired delegation tokens: {msg}");
            }
        }
    });
}

#[cfg(test)]
mod tests {
    //! DelegationTokenControlManagerTest / DelegationTokenEndToEndTest / KafkaApisTest token edges.
    use super::*;
    use crate::auth::Config;
    use crate::auth::acl::Acl;
    use kafka_protocol::messages::create_delegation_token_request::CreatableRenewers;
    use kafka_protocol::messages::describe_delegation_token_request::DescribeDelegationTokenOwner;

    fn sec(name: &str, secret: Option<&str>) -> (Arc<Security>, std::path::PathBuf) {
        let d = std::env::temp_dir().join(format!("vayu-token-{name}-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&d);
        let tokens = secret.map(|k| TokenConfig {
            secret: k.as_bytes().to_vec(),
            max_lifetime_ms: DEFAULT_MAX_LIFETIME_MS,
            expiry_ms: DEFAULT_EXPIRY_MS,
            check_interval_ms: DEFAULT_CHECK_INTERVAL_MS,
        });
        let cfg = Config { authorizer: true, mechanisms: vec!["SCRAM-SHA-256".into()], tokens, ..Config::default() };
        (Arc::new(Security::open(&d, cfg).unwrap()), d)
    }

    fn az(sec: &Arc<Security>, p: &str) -> Authz {
        Authz { sec: sec.clone(), principal: p.into(), host: "127.0.0.1".into() }
    }

    fn renewer(name: &str) -> CreatableRenewers {
        CreatableRenewers::default().with_principal_type(s("User")).with_principal_name(s(name))
    }

    #[test]
    fn requests_allowed_like_kafka() {
        assert!(!requests_allowed(false, false, "User:ANONYMOUS"), "PLAINTEXT, or SSL without a client certificate");
        assert!(requests_allowed(false, false, "User:CN=alice"), "SSL with a client certificate");
        assert!(requests_allowed(true, false, "User:alice"), "SASL_PLAINTEXT and SASL_SSL");
        assert!(!requests_allowed(true, true, "User:alice"), "never with a token");
    }

    #[tokio::test]
    async fn create_renew_expire_describe() {
        let (sec, d) = sec("crud", Some("secret"));
        let alice = az(&sec, "User:alice");
        let create = |owner: Option<&str>, renewers| {
            CreateDelegationTokenRequest::default()
                .with_owner_principal_type(owner.map(|_| s("User")))
                .with_owner_principal_name(owner.map(s))
                .with_renewers(renewers)
                .with_max_lifetime_ms(-1)
        };
        // Not allowed on this connection, for someone else without CREATE_TOKENS, bad renewer type.
        assert_eq!(create_(&alice, create(None, vec![]), false).await.error_code, 64);
        assert_eq!(create_(&alice, create(Some("bob"), vec![]), true).await.error_code, 65);
        let bad = CreatableRenewers::default().with_principal_type(s("Group")).with_principal_name(s("g"));
        assert_eq!(create_(&alice, create(None, vec![bad]), true).await.error_code, 67);

        let t = create_(&alice, create(None, vec![renewer("carol")]), true).await;
        assert_eq!(t.error_code, 0);
        assert_eq!((t.principal_name.as_str(), t.token_requester_principal_name.as_str()), ("alice", "alice"));
        assert_eq!(t.max_timestamp_ms - t.issue_timestamp_ms, DEFAULT_MAX_LIFETIME_MS);
        assert_eq!(t.expiry_timestamp_ms - t.issue_timestamp_ms, DEFAULT_EXPIRY_MS);
        assert_eq!(t.hmac.len(), 64, "HmacSHA512");
        let hmac = t.hmac.clone();

        // Describe: the owner and a renewer see it, bob only with DESCRIBE_TOKENS on User:alice.
        let ids = |a: &Authz, owners: Option<Vec<DescribeDelegationTokenOwner>>| {
            let r = DescribeDelegationTokenRequest::default().with_owners(owners);
            describe(a, &r, true, 3).tokens.iter().map(|t| t.token_id.to_string()).collect::<Vec<_>>()
        };
        let id = t.token_id.to_string();
        assert_eq!(ids(&alice, None), vec![id.clone()]);
        assert_eq!(ids(&az(&sec, "User:carol"), None), vec![id.clone()]);
        assert!(ids(&az(&sec, "User:bob"), None).is_empty());
        assert!(ids(&alice, Some(vec![])).is_empty(), "an empty owner list matches nothing");
        let other = DescribeDelegationTokenOwner::default().with_principal_type(s("User")).with_principal_name(s("x"));
        assert!(ids(&alice, Some(vec![other])).is_empty());
        let acl = Acl {
            resource_type: acl::USER,
            name: "User:alice".into(),
            pattern: acl::LITERAL,
            principal: "User:bob".into(),
            host: "*".into(),
            operation: acl::DESCRIBE_TOKENS,
            permission: acl::ALLOW,
        };
        sec.add_acls(vec![acl]).await.unwrap();
        assert_eq!(ids(&az(&sec, "User:bob"), None), vec![id.clone()]);
        let full = describe(&alice, &DescribeDelegationTokenRequest::default().with_owners(None), true, 3);
        assert_eq!((full.tokens[0].hmac.clone(), full.tokens[0].renewers.len()), (hmac.clone(), 1));
        assert_eq!(describe(&alice, &DescribeDelegationTokenRequest::default(), false, 3).error_code, 64);

        // Renew: owner or renewer only, capped at the max timestamp.
        let rq = |h: &Bytes, ms| RenewDelegationTokenRequest::default().with_hmac(h.clone()).with_renew_period_ms(ms);
        assert_eq!(renew(&az(&sec, "User:bob"), rq(&hmac, 1000), true).await.error_code, 63);
        assert_eq!(renew(&alice, rq(&Bytes::from_static(b"nope"), 1000), true).await.error_code, 62);
        let r = renew(&az(&sec, "User:carol"), rq(&hmac, 1000), true).await;
        assert_eq!(r.error_code, 0);
        assert!((r.expiry_timestamp_ms - now_ms() - 1000).abs() < 500);
        assert_eq!(sec.tokens()[&id].expiry_ms, r.expiry_timestamp_ms);

        // Expire later (capped at the max timestamp), then now; afterwards it is gone.
        let eq = |ms| ExpireDelegationTokenRequest::default().with_hmac(hmac.clone()).with_expiry_time_period_ms(ms);
        let e = expire(&alice, eq(i64::MAX), true).await;
        assert_eq!((e.error_code, e.expiry_timestamp_ms), (0, t.max_timestamp_ms));
        assert_eq!(expire(&alice, eq(-1), true).await.error_code, 0);
        assert!(sec.tokens().is_empty());
        assert_eq!(expire(&alice, eq(-1), true).await.error_code, 62);

        // Persisted on a single node, without the HMAC.
        create_(&alice, create(None, vec![]), true).await;
        let raw = std::fs::read_to_string(d.join(TOKENS_FILE)).unwrap();
        assert!(raw.contains("User:alice") && !raw.contains("hmac"));
        let _ = std::fs::remove_dir_all(&d);
    }

    async fn create_(a: &Authz, r: CreateDelegationTokenRequest, allowed: bool) -> CreateDelegationTokenResponse {
        create(a, r, allowed).await
    }

    #[tokio::test]
    async fn disabled_without_a_secret() {
        let (sec, d) = sec("off", None);
        let alice = az(&sec, "User:alice");
        assert_eq!(create(&alice, CreateDelegationTokenRequest::default(), true).await.error_code, 61);
        assert_eq!(
            describe(&alice, &DescribeDelegationTokenRequest::default().with_owners(None), true, 3).error_code,
            61
        );
        assert!(sec.token_credential("x", Mechanism::Sha256).is_none());
        let _ = std::fs::remove_dir_all(&d);
    }

    /// Sweep (DelegationTokenControlManager.sweepExpiredDelegationTokens) and login (ScramSaslServer):
    /// an expired token neither logs in nor survives the sweep; a live one logs in as its owner and
    /// may not ask for tokens.
    #[tokio::test]
    async fn token_login_and_expiry() {
        let (sec, d) = sec("login", Some("secret"));
        let alice = az(&sec, "User:alice");
        let t = create(&alice, CreateDelegationTokenRequest::default(), true).await;
        let id = t.token_id.to_string();
        let mut ss =
            crate::auth::Session::new(sec.clone(), "User:ANONYMOUS".into(), "127.0.0.1".parse().unwrap(), 9092, true);
        ss.handshake(SaslHandshakeRequest::default().with_mechanism(s("SCRAM-SHA-256")));
        let (mut c, first) = vayumq_client::scram::ScramClient::new_token(Mechanism::Sha256, &id, &B64.encode(&t.hmac));
        let (r, ok) = ss.authenticate(SaslAuthenticateRequest::default().with_auth_bytes(first.into()), 2).await;
        assert!(ok && r.error_code == 0, "{:?}", r.error_message);
        let (r, ok) = ss
            .authenticate(
                SaslAuthenticateRequest::default().with_auth_bytes(c.final_message(&r.auth_bytes).unwrap().into()),
                2,
            )
            .await;
        assert!(ok && r.error_code == 0, "{:?}", r.error_message);
        assert_eq!(&*ss.az.principal, "User:alice");
        assert!(!ss.token_requests_allowed());
        assert!(r.session_lifetime_ms > 0 && r.session_lifetime_ms <= DEFAULT_EXPIRY_MS, "{}", r.session_lifetime_ms);

        // Expire it in the past by hand: no login, and the sweep removes it.
        let mut info = sec.tokens()[&id].clone();
        info.expiry_ms = now_ms() - 1;
        sec.change_tokens(Change::Put(id.clone(), info)).await.unwrap();
        assert!(sec.token_credential(&id, Mechanism::Sha256).is_none());
        assert_eq!(expired(&sec.tokens(), now_ms()), vec![id]);
        let _ = std::fs::remove_dir_all(&d);
    }
}
