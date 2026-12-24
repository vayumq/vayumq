// SPDX-License-Identifier: AGPL-3.0-only
// Copyright (c) 2026 Cubiconix Technologies Private Limited

//! SASL/OAUTHBEARER (RFC 7628, KIP-255) and OIDC signing-key validation (KIP-768).
//! Follows Kafka's OAuthBearerSaslServer, OAuthBearerValidatorCallbackHandler, BrokerJwtValidator
//! and OAuthBearerUnsecuredValidatorCallbackHandler. Only the configured JWKS endpoint can supply
//! verification keys. Token diagnostics omit token and claim values.

use std::collections::HashSet;
use std::sync::{Arc, RwLock};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use anyhow::{Context, Result, ensure};
use base64::{Engine, engine::general_purpose::URL_SAFE_NO_PAD as B64};
use bytes::Bytes;
use futures_util::future::BoxFuture;
use http_body_util::{BodyExt, Empty, Limited};
use hyper::{Response, Uri, body::Body};
use hyper_rustls::HttpsConnectorBuilder;
use hyper_util::client::legacy::Client;
use hyper_util::rt::TokioExecutor;
use ring::signature;
use serde::{Deserialize, Deserializer, de};
use serde_json::{Map, Value};
use tokio::sync::Mutex;
use tokio::time::Instant;

pub const MECHANISM: &str = "OAUTHBEARER";
/// OAuthBearerSaslServer sends this challenge, then repeats it as the error message after 0x01.
pub const INVALID_TOKEN: &str = r#"{"status":"invalid_token"}"#;
const JWKS_TIMEOUT: Duration = Duration::from_secs(5);
// Limit: one refresh per second on cache misses per broker. Use a bounded per-kid backoff if
// frequent rotations need independent retries for different key IDs.
const JWKS_MISS_BACKOFF: Duration = Duration::from_secs(1);
// Limit: cap a JWKS reply at 1 MiB. Allow a configurable ceiling if providers need larger sets.
const MAX_JWKS_BYTES: usize = 1 << 20;
// Limit: bound decoding and signature work independently of Kafka's larger pre-auth frame limit.
// Raise these together if a provider needs larger tokens or extensions.
const MAX_JWT_BYTES: usize = 16 << 10;
const MAX_RESPONSE_BYTES: usize = 32 << 10;

#[derive(clap::Args)]
pub struct Options {
    /// HTTPS JWKS URL for OAUTHBEARER (Kafka sasl.oauthbearer.jwks.endpoint.url)
    #[arg(long, env = "VAYUMQ_OAUTHBEARER_JWKS_URL")]
    oauthbearer_jwks_url: Option<String>,
    /// Permit HTTP JWKS on 127.0.0.1 or [::1] for local tests only
    #[arg(long, env = "VAYUMQ_OAUTHBEARER_ALLOW_HTTP_JWKS")]
    oauthbearer_allow_http_jwks: bool,
    /// JWKS refresh interval in milliseconds (Kafka sasl.oauthbearer.jwks.endpoint.refresh.ms)
    #[arg(long, env = "VAYUMQ_OAUTHBEARER_JWKS_REFRESH_MS", default_value_t = 3_600_000, value_parser = clap::value_parser!(u64).range(1..))]
    oauthbearer_jwks_refresh_ms: u64,
    /// Expected JWT issuer (Kafka sasl.oauthbearer.expected.issuer)
    #[arg(long, env = "VAYUMQ_OAUTHBEARER_EXPECTED_ISSUER")]
    oauthbearer_expected_issuer: Option<String>,
    /// Accepted JWT audiences, comma-separated (Kafka sasl.oauthbearer.expected.audience)
    #[arg(long, env = "VAYUMQ_OAUTHBEARER_EXPECTED_AUDIENCE", value_delimiter = ',')]
    oauthbearer_expected_audience: Vec<String>,
    /// JWT claim used as the SASL principal (Kafka sasl.oauthbearer.sub.claim.name)
    #[arg(long, env = "VAYUMQ_OAUTHBEARER_PRINCIPAL_CLAIM", default_value = "sub")]
    oauthbearer_principal_claim: String,
    /// Allowed iat/nbf clock skew in seconds (0-300, default 30 for OIDC, 0 for unsecured)
    #[arg(long, env = "VAYUMQ_OAUTHBEARER_CLOCK_SKEW_SECONDS", value_parser = clap::value_parser!(u32).range(0..=300))]
    oauthbearer_clock_skew_seconds: Option<u32>,
    /// Accept unsigned OAUTHBEARER tokens for local development only, instead of JWKS validation
    #[arg(long, env = "VAYUMQ_OAUTHBEARER_ALLOW_UNSECURED")]
    oauthbearer_allow_unsecured: bool,
}

impl Options {
    pub async fn validator(&self, enabled: bool) -> Result<Option<Arc<Validator>>> {
        if !enabled {
            ensure!(
                !self.oauthbearer_allow_unsecured,
                "--oauthbearer-allow-unsecured requires OAUTHBEARER on a SASL listener"
            );
            return Ok(None);
        }
        let principal_claim = self.oauthbearer_principal_claim.trim().to_owned();
        ensure!(!principal_claim.is_empty(), "--oauthbearer-principal-claim must not be empty");
        let mode = if self.oauthbearer_allow_unsecured {
            ensure!(
                !self.oauthbearer_allow_http_jwks
                    && self.oauthbearer_jwks_url.is_none()
                    && self.oauthbearer_expected_issuer.is_none()
                    && self.oauthbearer_expected_audience.is_empty(),
                "--oauthbearer-allow-unsecured cannot be combined with JWKS settings, expected issuer or expected audience"
            );
            eprintln!(
                "WARNING: UNSECURED SASL/OAUTHBEARER IS ENABLED. Anyone who can reach a SASL listener can impersonate any principal. Use only for local development."
            );
            Mode::Unsecured
        } else {
            let url = self.oauthbearer_jwks_url.as_deref().context("OAUTHBEARER requires --oauthbearer-jwks-url")?;
            let issuer = self
                .oauthbearer_expected_issuer
                .as_ref()
                .filter(|s| !s.trim().is_empty())
                .context("OAUTHBEARER requires --oauthbearer-expected-issuer")?;
            let audiences = &self.oauthbearer_expected_audience;
            ensure!(
                !audiences.is_empty() && audiences.iter().all(|a| !a.trim().is_empty()),
                "OAUTHBEARER requires a nonempty --oauthbearer-expected-audience"
            );
            let keys = Jwks::open(
                url,
                self.oauthbearer_allow_http_jwks,
                Duration::from_millis(self.oauthbearer_jwks_refresh_ms),
            )
            .await?;
            Mode::Oidc { issuer: issuer.clone(), audiences: audiences.clone(), keys }
        };
        let skew_ms = i64::from(self.oauthbearer_clock_skew_seconds.unwrap_or(match mode {
            Mode::Oidc { .. } => 30,
            Mode::Unsecured => 0,
        })) * 1000;
        Ok(Some(Arc::new(Validator { mode, principal_claim, skew_ms })))
    }
}

pub struct Validator {
    mode: Mode,
    principal_claim: String,
    skew_ms: i64,
}

enum Mode {
    Oidc { issuer: String, audiences: Vec<String>, keys: Arc<Jwks> },
    Unsecured,
}

pub struct Token {
    pub user: String,
    pub expires_ms: i64,
    pub lifetime_ms: i64,
}

pub fn unix_ms() -> i64 {
    SystemTime::now().duration_since(UNIX_EPOCH).unwrap_or_default().as_millis() as i64
}

fn numeric_date(claims: &Map<String, Value>, key: &'static str) -> Result<Option<i64>, &'static str> {
    claims
        .get(key)
        .map(|v| {
            let ms = v.as_f64().ok_or(key)? * 1000.0;
            if (0.0..i64::MAX as f64).contains(&ms) { Ok(ms as i64) } else { Err(key) }
        })
        .transpose()
}

// RFC 7519 section 4: reject duplicate claim names. Deserializing straight into a
// Map would silently replace the first principal or expiry with the last one.
struct Claims;

impl<'de> de::Visitor<'de> for Claims {
    type Value = Map<String, Value>;

    fn expecting(&self, f: &mut std::fmt::Formatter) -> std::fmt::Result {
        f.write_str("a JWT claims object")
    }

    fn visit_map<A: de::MapAccess<'de>>(self, mut map: A) -> Result<Self::Value, A::Error> {
        let mut claims = Map::new();
        while let Some((key, value)) = map.next_entry()? {
            if claims.insert(key, value).is_some() {
                return Err(de::Error::custom("duplicate JWT claim"));
            }
        }
        Ok(claims)
    }
}

impl Validator {
    pub async fn validate(&self, jwt: &str) -> Result<Token, &'static str> {
        if jwt.len() > MAX_JWT_BYTES {
            return Err("JWT too large");
        }
        let (signed, sig) = jwt.rsplit_once('.').ok_or("invalid compact JWT")?;
        let (header, payload) = signed.split_once('.').ok_or("invalid compact JWT")?;
        let header: Header = serde_json::from_slice(&B64.decode(header).map_err(|_| "invalid JWT header")?)
            .map_err(|_| "invalid JWT header")?;
        if header.crit.is_some() || header.b64 == Some(false) {
            return Err("unsupported JWT header");
        }
        if let Mode::Oidc { keys, .. } = &self.mode {
            let alg = Algorithm::from_name(&header.alg).ok_or("unsupported JWT algorithm")?;
            let sig = B64.decode(sig).map_err(|_| "invalid JWT signature encoding")?;
            if sig.is_empty() || payload.is_empty() || payload.contains('.') {
                return Err("invalid compact JWT");
            }
            let kid = header.kid.as_deref().filter(|id| !id.trim().is_empty()).ok_or("missing JWT kid")?;
            keys.verify(kid, alg, signed.as_bytes(), &sig).await?;
        } else if header.alg != "none" || !sig.is_empty() {
            return Err("unsecured OAUTHBEARER requires alg none and an empty signature");
        }
        let payload = B64.decode(payload).map_err(|_| "invalid JWT payload")?;
        let mut json = serde_json::Deserializer::from_slice(&payload);
        let claims = json.deserialize_map(Claims).map_err(|_| "invalid JWT claims")?;
        json.end().map_err(|_| "invalid JWT claims")?;
        self.claims(&claims, unix_ms())
    }

    fn claims(&self, claims: &Map<String, Value>, now: i64) -> Result<Token, &'static str> {
        let exp = numeric_date(claims, "exp").map_err(|_| "invalid exp claim")?.ok_or("missing exp claim")?;
        let iat = numeric_date(claims, "iat").map_err(|_| "invalid iat claim")?;
        let nbf = numeric_date(claims, "nbf").map_err(|_| "invalid nbf claim")?;
        let ahead = now.saturating_add(self.skew_ms);
        // KIP-368: a zero lifetime means unlimited to the client. Never establish an
        // already expired session, even within the allowance for a fast issuer clock.
        if now >= exp {
            return Err("JWT expired");
        }
        if nbf.is_some_and(|time| time > ahead || time >= exp) {
            return Err("JWT not yet valid or nbf at or after expiration");
        }
        if iat.is_some_and(|time| time > ahead || time >= exp) {
            return Err("JWT issued in the future or iat at or after expiration");
        }
        if let Mode::Oidc { issuer, audiences, .. } = &self.mode {
            iat.ok_or("missing iat claim")?;
            if claims.get("iss").and_then(Value::as_str) != Some(issuer) {
                return Err("unexpected JWT issuer");
            }
            let allowed = |aud: &str| audiences.iter().any(|a| a == aud);
            let matches = match claims.get("aud") {
                Some(Value::String(aud)) => allowed(aud),
                Some(Value::Array(aud)) => {
                    aud.iter().all(Value::is_string) && aud.iter().filter_map(Value::as_str).any(allowed)
                }
                _ => false,
            };
            if !matches {
                return Err("unexpected JWT audience");
            }
        }
        let user = claims
            .get(&self.principal_claim)
            .and_then(Value::as_str)
            // Never normalize one identity into another principal (including a super user).
            .filter(|user| !user.is_empty() && user.trim() == *user && !user.chars().any(char::is_control))
            .ok_or("missing or invalid JWT principal claim")?;
        Ok(Token { user: user.to_owned(), expires_ms: exp, lifetime_ms: exp - now })
    }
}

#[derive(Deserialize)]
struct Header {
    alg: String,
    kid: Option<String>,
    crit: Option<Value>,
    b64: Option<bool>,
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum Algorithm {
    Rs256,
    Es256,
}

impl Algorithm {
    fn from_name(name: &str) -> Option<Self> {
        match name {
            "RS256" => Some(Self::Rs256),
            "ES256" => Some(Self::Es256),
            _ => None,
        }
    }
}

#[derive(Deserialize)]
struct Jwk {
    kid: Option<String>,
    kty: String,
    alg: Option<String>,
    #[serde(rename = "use")]
    usage: Option<String>,
    key_ops: Option<Vec<String>>,
    n: Option<String>,
    e: Option<String>,
    crv: Option<String>,
    x: Option<String>,
    y: Option<String>,
}

struct Key {
    kid: String,
    material: PublicKey,
}

enum PublicKey {
    Rsa(signature::RsaPublicKeyComponents<Vec<u8>>),
    Ec(Vec<u8>),
}

impl Jwk {
    fn into_key(self) -> Option<Key> {
        if self.usage.as_deref().is_some_and(|usage| usage != "sig")
            || self.key_ops.is_some_and(|ops| !ops.iter().any(|op| op == "verify"))
        {
            return None;
        }
        let material = match (self.kty.as_str(), self.alg.as_deref(), self.crv.as_deref()) {
            ("RSA", None | Some("RS256"), _) => PublicKey::Rsa(signature::RsaPublicKeyComponents {
                n: B64.decode(self.n?).ok()?,
                e: B64.decode(self.e?).ok()?,
            }),
            ("EC", None | Some("ES256"), Some("P-256")) => {
                let x = B64.decode(self.x?).ok()?;
                let y = B64.decode(self.y?).ok()?;
                if x.len() != 32 || y.len() != 32 {
                    return None;
                }
                PublicKey::Ec([&[4], x.as_slice(), y.as_slice()].concat())
            }
            _ => return None,
        };
        Some(Key { kid: self.kid.filter(|id| !id.trim().is_empty())?, material })
    }
}

impl PublicKey {
    fn algorithm(&self) -> Algorithm {
        match self {
            Self::Rsa(_) => Algorithm::Rs256,
            Self::Ec(_) => Algorithm::Es256,
        }
    }

    fn verify(&self, signed: &[u8], sig: &[u8]) -> Result<(), &'static str> {
        match self {
            Self::Rsa(key) => key.verify(&signature::RSA_PKCS1_2048_8192_SHA256, signed, sig),
            Self::Ec(key) => {
                signature::UnparsedPublicKey::new(&signature::ECDSA_P256_SHA256_FIXED, key).verify(signed, sig)
            }
        }
        .map_err(|_| "invalid JWT signature")
    }
}

type FetchKeys = Box<dyn Fn() -> BoxFuture<'static, Result<Vec<Key>>> + Send + Sync>;

struct Jwks {
    fetch: FetchKeys,
    keys: RwLock<Vec<Key>>,
    last_refresh: Mutex<Option<Instant>>,
}

impl Jwks {
    fn endpoint(url: &str, allow_http: bool) -> Result<Uri> {
        ensure!(!url.contains('#'), "JWKS URL must not contain a fragment");
        let url: Uri = url.parse().context("invalid JWKS URL")?;
        let host = url.host().filter(|h| !h.is_empty()).context("JWKS URL requires a host")?;
        ensure!(url.authority().is_none_or(|a| !a.as_str().contains('@')), "JWKS URL must not contain credentials");
        if url.scheme_str() != Some("https") {
            ensure!(
                allow_http && url.scheme_str() == Some("http") && matches!(host, "127.0.0.1" | "[::1]"),
                "JWKS URL requires HTTPS (use --oauthbearer-allow-http-jwks only for loopback tests)"
            );
            tracing::warn!("OAUTHBEARER using insecure loopback HTTP JWKS for local tests");
        }
        Ok(url)
    }

    async fn open(url: &str, allow_http: bool, interval: Duration) -> Result<Arc<Self>> {
        let url = Self::endpoint(url, allow_http)?;
        // Limit: bundled public roots only. A private JWKS CA would need its own trust configuration.
        let builder = HttpsConnectorBuilder::new()
            .with_provider_and_webpki_roots(vayumq_client::tls::provider())
            .map_err(|e| anyhow::anyhow!("OAUTHBEARER TLS setup: {e}"))?;
        let connector = if url.scheme_str() == Some("https") { builder.https_only() } else { builder.https_or_http() };
        let client = Client::builder(TokioExecutor::new())
            .build::<_, Empty<Bytes>>(connector.enable_http1().enable_http2().build());
        Self::start(interval, Box::new(move || Box::pin(Self::fetch(client.get(url.clone()))))).await
    }

    async fn start(interval: Duration, fetch: FetchKeys) -> Result<Arc<Self>> {
        let keys = fetch().await.context("load initial OAUTHBEARER JWKS")?;
        ensure!(!keys.is_empty(), "no usable OAUTHBEARER verification keys in initial JWKS");
        let jwks = Arc::new(Self { fetch, keys: RwLock::new(keys), last_refresh: Mutex::new(None) });
        let weak = Arc::downgrade(&jwks);
        tokio::spawn(async move {
            loop {
                tokio::time::sleep(interval).await;
                let Some(jwks) = weak.upgrade() else { break };
                let mut last = jwks.last_refresh.lock().await;
                jwks.refresh(&mut last).await;
            }
        });
        Ok(jwks)
    }

    async fn fetch<B>(
        request: impl Future<Output = Result<Response<B>, hyper_util::client::legacy::Error>>,
    ) -> Result<Vec<Key>>
    where
        B: Body<Data = Bytes>,
        B::Error: Into<Box<dyn std::error::Error + Send + Sync>>,
    {
        #[derive(Deserialize)]
        struct KeySet {
            keys: Vec<Value>,
        }
        let data = tokio::time::timeout(JWKS_TIMEOUT, async {
            let response = request.await.context("request JWKS")?;
            ensure!(response.status().is_success(), "JWKS endpoint returned HTTP {}", response.status());
            let body = Limited::new(response.into_body(), MAX_JWKS_BYTES)
                .collect()
                .await
                .map_err(anyhow::Error::from_boxed)
                .context("read JWKS reply")?;
            Ok(body.to_bytes())
        })
        .await
        .context("JWKS request timed out")??;
        let doc: KeySet = serde_json::from_slice(&data).context("decode JWKS reply")?;
        let keys =
            doc.keys.into_iter().filter_map(|value| serde_json::from_value::<Jwk>(value).ok()?.into_key()).collect();
        Ok(keys)
    }

    async fn refresh(&self, last: &mut Option<Instant>) {
        match (self.fetch)().await {
            Ok(keys) => {
                tracing::debug!(keys = keys.len(), "refreshed OAUTHBEARER JWKS");
                *self.keys.write().unwrap() = keys;
            }
            Err(error) => tracing::warn!(%error, "OAUTHBEARER JWKS refresh failed, keeping cached keys"),
        }
        *last = Some(Instant::now());
    }

    fn verify_cached(&self, kid: &str, alg: Algorithm, signed: &[u8], sig: &[u8]) -> Result<bool, &'static str> {
        let keys = self.keys.read().unwrap();
        let mut matches = keys.iter().filter(|key| key.material.algorithm() == alg && key.kid == kid);
        let Some(key) = matches.next() else { return Ok(false) };
        if matches.next().is_some() {
            return Err("ambiguous JWT verification key");
        }
        key.material.verify(signed, sig)?;
        Ok(true)
    }

    async fn verify(&self, kid: &str, alg: Algorithm, signed: &[u8], sig: &[u8]) -> Result<(), &'static str> {
        if self.verify_cached(kid, alg, signed, sig)? {
            return Ok(());
        }
        let mut last = self.last_refresh.lock().await;
        if self.verify_cached(kid, alg, signed, sig)? {
            return Ok(());
        }
        if last.is_none_or(|time| time.elapsed() >= JWKS_MISS_BACKOFF) {
            self.refresh(&mut last).await;
            if self.verify_cached(kid, alg, signed, sig)? {
                return Ok(());
            }
        }
        Err("no matching JWT verification key")
    }
}

/// OAuthBearerClientInitialResponse: GS2 header followed by SOH-delimited key/value pairs.
/// Both Kafka validators accept well-formed extensions. Only the JWT determines authorization.
pub fn initial_response(response: &[u8]) -> Option<(String, &str)> {
    if response.len() > MAX_RESPONSE_BYTES {
        return None;
    }
    let (header, fields) = std::str::from_utf8(response).ok()?.split_once('\x01')?;
    let id = header.strip_prefix("n,")?.strip_suffix(',')?;
    let mut authzid = String::new();
    if !id.is_empty() {
        let id = id.strip_prefix("a=").filter(|id| !id.is_empty())?;
        if !id.bytes().all(|b| b.is_ascii() && !b.is_ascii_control() && b != b',') {
            return None;
        }
        let mut chunks = id.split('=');
        authzid.push_str(chunks.next()?);
        for chunk in chunks {
            if let Some(rest) = chunk.strip_prefix("2C") {
                authzid.push(',');
                authzid.push_str(rest);
            } else {
                let rest = chunk.strip_prefix("3D")?;
                authzid.push('=');
                authzid.push_str(rest);
            }
        }
    }
    let mut auth = None;
    let mut names = HashSet::new();
    for field in fields.strip_suffix("\x01\x01")?.split('\x01') {
        let (key, value) = field.split_once('=')?;
        if key.is_empty()
            || !key.bytes().all(|b| b.is_ascii_alphabetic())
            || value.is_empty()
            || !value.bytes().all(|b| matches!(b, b' '..=b'~' | b'\t' | b'\r' | b'\n'))
        {
            return None;
        }
        if !names.insert(key) {
            return None;
        }
        if key == "auth" {
            auth = Some(value);
        }
    }
    let (scheme, token) = auth?.split_once(' ')?;
    let token = token.trim_start_matches(' ');
    let unpadded = token.trim_end_matches('=');
    if !scheme.eq_ignore_ascii_case("Bearer")
        || token.len() > MAX_JWT_BYTES
        || unpadded.is_empty()
        || !unpadded.bytes().all(|b| b.is_ascii_alphanumeric() || b"-._~+/".contains(&b))
    {
        return None;
    }
    Some((authzid, token))
}

#[cfg(test)]
pub(crate) mod tests {
    use super::*;
    use std::future::{pending, ready};
    use std::sync::atomic::{AtomicUsize, Ordering::Relaxed};

    use clap::Parser;
    use http_body_util::Full;
    use hyper::StatusCode;
    use ring::rand::SystemRandom;
    use ring::signature::{ECDSA_P256_SHA256_FIXED_SIGNING, EcdsaKeyPair, KeyPair};
    use serde_json::json;

    fn options(args: &[&str]) -> Options {
        let cli = crate::Cli::try_parse_from(["vayu", "start"].into_iter().chain(args.iter().copied())).unwrap();
        let crate::Cmd::Start(start) = cli.cmd else { panic!("expected start") };
        start.oauthbearer
    }

    async fn unsecured(skew: u32) -> Arc<Validator> {
        let skew = skew.to_string();
        options(&["--oauthbearer-allow-unsecured", "--oauthbearer-clock-skew-seconds", &skew])
            .validator(true)
            .await
            .unwrap()
            .unwrap()
    }

    fn unsigned(claims: &Value) -> String {
        format!("{}.", signing_input(&json!({"alg": "none"}), claims))
    }

    fn signing_input(header: &Value, claims: &Value) -> String {
        format!("{}.{}", B64.encode(header.to_string()), B64.encode(claims.to_string()))
    }

    fn ec_key(kid: &str) -> (EcdsaKeyPair, Value) {
        let rng = SystemRandom::new();
        let key = EcdsaKeyPair::generate_pkcs8(&ECDSA_P256_SHA256_FIXED_SIGNING, &rng).unwrap();
        let key = EcdsaKeyPair::from_pkcs8(&ECDSA_P256_SHA256_FIXED_SIGNING, key.as_ref(), &rng).unwrap();
        let point = key.public_key().as_ref();
        let jwk = json!({"kty": "EC", "alg": "ES256", "crv": "P-256", "use": "sig", "key_ops": ["verify"],
            "kid": kid, "x": B64.encode(&point[1..33]), "y": B64.encode(&point[33..65])});
        (key, jwk)
    }

    fn jwt(key: &EcdsaKeyPair, header: &Value, claims: &Value) -> String {
        sign_input(key, signing_input(header, claims))
    }

    fn sign_input(key: &EcdsaKeyPair, input: String) -> String {
        let sig = B64.encode(key.sign(&SystemRandom::new(), input.as_bytes()).unwrap().as_ref());
        format!("{input}.{sig}")
    }

    // Exercise the same body limit, status checks, parser and cache without opening a socket.
    struct Endpoint {
        response: Arc<RwLock<(StatusCode, Bytes)>>,
        requests: Arc<AtomicUsize>,
    }

    impl Endpoint {
        fn new(keys: &[Value]) -> Self {
            let response = Arc::new(RwLock::new((StatusCode::OK, Bytes::from(json!({"keys": keys}).to_string()))));
            Self { response, requests: Arc::new(AtomicUsize::new(0)) }
        }

        fn fetch(&self) -> FetchKeys {
            let (response, requests) = (self.response.clone(), self.requests.clone());
            Box::new(move || {
                requests.fetch_add(1, Relaxed);
                let (status, data) = response.read().unwrap().clone();
                Box::pin(async move {
                    tokio::task::yield_now().await;
                    let response = Response::builder().status(status).body(Full::new(data)).unwrap();
                    Jwks::fetch(ready(Ok(response))).await
                })
            })
        }

        async fn validator(&self, refresh_ms: u64) -> Arc<Validator> {
            let keys = Jwks::start(Duration::from_millis(refresh_ms), self.fetch()).await.unwrap();
            Arc::new(Validator {
                mode: Mode::Oidc { issuer: "issuer".into(), audiences: vec!["kafka".into(), "other".into()], keys },
                principal_claim: "uid".into(),
                skew_ms: 0,
            })
        }

        fn publish(&self, keys: &[Value]) {
            *self.response.write().unwrap() = (StatusCode::OK, Bytes::from(json!({"keys": keys}).to_string()));
        }
    }

    pub async fn signed() -> (Arc<Validator>, impl Fn(&str, i64) -> String) {
        let (key, jwk) = ec_key("current");
        let v = Endpoint::new(&[jwk]).validator(3_600_000).await;
        (v, move |user, exp| {
            let mut c = claims();
            c["uid"] = json!(user);
            c["exp"] = json!(exp);
            jwt(&key, &json!({"alg":"ES256","kid":"current"}), &c)
        })
    }

    fn claims() -> Value {
        let now = unix_ms() / 1000;
        json!({"iss": "issuer", "aud": "kafka", "iat": now - 1, "exp": now + 120, "uid": "alice"})
    }

    /// BrokerJwtValidatorTest: real signatures, required claims and broker issuer/audience policy.
    #[tokio::test]
    async fn signed_token_validates_claims_and_signature() {
        let (key, jwk) = ec_key("current");
        let (wrong_key, _) = ec_key("other");
        let v = Endpoint::new(&[jwk]).validator(3_600_000).await;
        let header = json!({"alg": "ES256", "kid": "current"});
        let base = claims();
        let check = |c: &Value| {
            let token = jwt(&key, &header, c);
            let v = &v;
            async move { v.validate(&token).await }
        };
        assert_eq!(check(&base).await.unwrap().user, "alice");
        let mut array = base.clone();
        array["aud"] = json!(["unrelated", "other"]);
        assert!(check(&array).await.is_ok());
        let now = unix_ms() / 1000;
        for (claim, invalid, reason) in [
            ("exp", json!(now - 1), "JWT expired"),
            ("exp", json!("tomorrow"), "invalid exp claim"),
            ("exp", json!(1e30), "invalid exp claim"),
            ("nbf", json!(now + 60), "JWT not yet valid or nbf at or after expiration"),
            ("nbf", json!(null), "invalid nbf claim"),
            ("iat", json!(-1), "invalid iat claim"),
            ("iat", json!(now + 60), "JWT issued in the future or iat at or after expiration"),
            ("iat", json!(now + 180), "JWT issued in the future or iat at or after expiration"),
            ("iat", json!(null), "invalid iat claim"),
            ("iss", json!(1), "unexpected JWT issuer"),
            ("aud", json!(null), "unexpected JWT audience"),
            ("iss", json!("different"), "unexpected JWT issuer"),
            ("aud", json!("different"), "unexpected JWT audience"),
            ("aud", json!(["kafka", 1]), "unexpected JWT audience"),
            ("aud", json!([]), "unexpected JWT audience"),
            ("uid", json!(""), "missing or invalid JWT principal claim"),
            ("uid", json!(" alice"), "missing or invalid JWT principal claim"),
            ("uid", json!("alice\nadmin"), "missing or invalid JWT principal claim"),
            ("uid", json!(" "), "missing or invalid JWT principal claim"),
            ("uid", json!(12), "missing or invalid JWT principal claim"),
        ] {
            let mut claims = base.clone();
            claims[claim] = invalid;
            assert_eq!(check(&claims).await.err(), Some(reason), "{claim}");
        }
        for (claim, reason) in [
            ("exp", "missing exp claim"),
            ("iat", "missing iat claim"),
            ("aud", "unexpected JWT audience"),
            ("iss", "unexpected JWT issuer"),
            ("uid", "missing or invalid JWT principal claim"),
        ] {
            let mut claims = base.clone();
            claims.as_object_mut().unwrap().remove(claim);
            assert_eq!(check(&claims).await.err(), Some(reason), "{claim}");
        }
        for header in [
            json!({"alg":"ES256"}),
            json!({"alg":"ES256","kid":""}),
            json!({"alg":"ES256","kid":" "}),
            json!({"alg":"ES256","kid":null}),
        ] {
            assert_eq!(v.validate(&jwt(&key, &header, &base)).await.err(), Some("missing JWT kid"));
        }
        for header in [json!({"alg":"none","kid":"current"}), json!({"alg":"es256","kid":"current"})] {
            assert_eq!(v.validate(&jwt(&key, &header, &base)).await.err(), Some("unsupported JWT algorithm"));
        }
        for header in [json!({"alg":"ES256","kid":"unknown"}), json!({"alg":"RS256","kid":"current"})] {
            assert_eq!(v.validate(&jwt(&key, &header, &base)).await.err(), Some("no matching JWT verification key"));
        }
        assert_eq!(v.validate(&jwt(&key, &header, &json!([]))).await.err(), Some("invalid JWT claims"));
        let duplicate = base.to_string().replacen('{', r#"{"u\u0069d":"bob","#, 1);
        for payload in [duplicate, format!("{base} {{}}")] {
            let input = format!("{}.{}", B64.encode(header.to_string()), B64.encode(payload));
            assert_eq!(v.validate(&sign_input(&key, input)).await.err(), Some("invalid JWT claims"));
        }
        let duplicate_alg = r#"{"alg":"none","alg":"ES256","kid":"current"}"#;
        let input = format!("{}.{}", B64.encode(duplicate_alg), B64.encode(base.to_string()));
        assert_eq!(v.validate(&sign_input(&key, input)).await.err(), Some("invalid JWT header"));
        let mut huge = base.clone();
        huge["padding"] = json!("a".repeat(MAX_JWT_BYTES));
        assert_eq!(v.validate(&jwt(&key, &header, &huge)).await.err(), Some("JWT too large"));
        assert_eq!(v.validate(&jwt(&wrong_key, &header, &base)).await.err(), Some("invalid JWT signature"));
        assert_eq!(v.validate(&unsigned(&base)).await.err(), Some("unsupported JWT algorithm"));
        assert_eq!(
            v.validate(&jwt(&key, &json!({"alg": "ES256", "crit": ["custom"]}), &base)).await.err(),
            Some("unsupported JWT header")
        );
        assert_eq!(
            v.validate(&jwt(&key, &json!({"alg": "ES256", "b64": false}), &base)).await.err(),
            Some("unsupported JWT header")
        );
        for bad in [
            "".into(),
            "e30..e30".into(),
            "!.abc.def".into(),
            format!("{}.!", signing_input(&header, &base)),
            format!("{}.", signing_input(&header, &base)),
        ] {
            assert!(v.validate(&bad).await.is_err(), "{bad}");
        }
    }

    /// BrokerJwtValidatorTest: enforce algorithm and key type before verifying the signature.
    #[tokio::test]
    async fn rs256_and_hmac_with_rsa_public_key() {
        use ring::{
            hmac,
            signature::{RSA_PKCS1_SHA256, RsaKeyPair, RsaPublicKeyComponents},
        };
        // ring signs RSA but does not generate RSA keys. Keep the test key in memory.
        let der = std::process::Command::new("openssl")
            .args(["genpkey", "-algorithm", "RSA", "-pkeyopt", "rsa_keygen_bits:2048", "-outform", "DER"])
            .output()
            .expect("openssl is required to generate the test RSA key");
        assert!(der.status.success());
        let key = RsaKeyPair::from_der(&der.stdout).or_else(|_| RsaKeyPair::from_pkcs8(&der.stdout)).unwrap();
        let public: RsaPublicKeyComponents<Vec<u8>> = key.public().into();
        let jwk = json!({"kty":"RSA","kid":"rsa","n":B64.encode(public.n),"e":B64.encode(public.e)});
        let v = Endpoint::new(&[jwk]).validator(3_600_000).await;
        let c = claims();
        let input = |alg| signing_input(&json!({"alg":alg,"kid":"rsa"}), &c);
        let rsa = input("RS256");
        let mut signature = vec![0; key.public().modulus_len()];
        key.sign(&RSA_PKCS1_SHA256, &SystemRandom::new(), rsa.as_bytes(), &mut signature).unwrap();
        assert_eq!(v.validate(&format!("{rsa}.{}", B64.encode(&signature))).await.unwrap().user, "alice");
        signature[0] ^= 1;
        assert_eq!(v.validate(&format!("{rsa}.{}", B64.encode(signature))).await.err(), Some("invalid JWT signature"));
        let hs = input("HS256");
        let mac = hmac::sign(&hmac::Key::new(hmac::HMAC_SHA256, key.public().as_ref()), hs.as_bytes());
        assert_eq!(v.validate(&format!("{hs}.{}", B64.encode(mac))).await.err(), Some("unsupported JWT algorithm"));
    }

    /// BrokerJwtValidatorTest: a fast issuer clock cannot extend the session past exp.
    #[tokio::test]
    async fn signed_clock_skew_and_ordering() {
        let (key, jwk) = ec_key("current");
        let mut v = Endpoint::new(&[jwk]).validator(3_600_000).await;
        Arc::get_mut(&mut v).unwrap().skew_ms = 30_000;
        let now = unix_ms() / 1000;
        for (iat, nbf, exp, valid) in [
            (30, 30, 60, true),
            (40, 0, 60, false),
            (0, 40, 60, false),
            (-10, -10, 0, false),
            (-10, -10, -1, false),
            (10, 0, 10, false),
            (0, 10, 10, false),
        ] {
            let mut c = claims();
            c["iat"] = json!(now + iat);
            c["nbf"] = json!(now + nbf);
            c["exp"] = json!(now + exp);
            let token = jwt(&key, &json!({"alg":"ES256","kid":"current"}), &c);
            assert_eq!(v.validate(&token).await.is_ok(), valid, "{c}");
        }
    }

    /// RefreshingHttpsJwksVerificationKeyResolverTest: new key IDs trigger a cache refresh.
    #[tokio::test(start_paused = true)]
    async fn unknown_kid_refreshes_once_and_preserves_keys_during_outage() {
        let (old, old_jwk) = ec_key("old");
        let (new_key, new_jwk) = ec_key("new");
        let server = Endpoint::new(&[old_jwk]);
        let v = server.validator(3_600_000).await;
        let base = claims();
        let old = jwt(&old, &json!({"alg": "ES256", "kid": "old"}), &base);
        let new = jwt(&new_key, &json!({"alg": "ES256", "kid": "new"}), &base);
        assert!(v.validate(&old).await.is_ok());
        server.publish(&[new_jwk]);
        let (a, b) = tokio::join!(v.validate(&new), v.validate(&new));
        assert!(a.is_ok() && b.is_ok());
        assert_eq!(v.validate(&old).await.err(), Some("no matching JWT verification key"));
        for kid in 0..100 {
            let unknown = jwt(&new_key, &json!({"alg":"ES256","kid":kid.to_string()}), &base);
            assert_eq!(v.validate(&unknown).await.err(), Some("no matching JWT verification key"));
        }
        assert_eq!(server.requests.load(Relaxed), 2, "miss backoff covers all key IDs");
        let Mode::Oidc { keys, .. } = &v.mode else { unreachable!() };
        assert_eq!(keys.keys.read().unwrap().len(), 1);
        let restarted = server.validator(3_600_000).await;
        assert!(restarted.validate(&new).await.is_ok());
        assert_eq!(server.requests.load(Relaxed), 3);
        *server.response.write().unwrap() = (StatusCode::SERVICE_UNAVAILABLE, Bytes::new());
        tokio::time::sleep(JWKS_MISS_BACKOFF).await;
        assert!(v.validate(&old).await.is_err());
        assert!(v.validate(&new).await.is_ok());
        assert!(v.validate(&old).await.is_err());
        assert_eq!(server.requests.load(Relaxed), 4);
    }

    /// RefreshingHttpsJwksTest: a scheduled refresh replaces the entire key set.
    #[tokio::test(start_paused = true)]
    async fn periodic_refresh_and_ambiguous_keys() {
        let (key, jwk) = ec_key("primary");
        let (_, another) = ec_key("primary");
        let server = Endpoint::new(&[jwk.clone(), another]);
        let v = server.validator(25).await;
        let token = jwt(&key, &json!({"alg": "ES256","kid":"primary"}), &claims());
        assert_eq!(v.validate(&token).await.err(), Some("ambiguous JWT verification key"));
        server.publish(&[jwk]);
        tokio::time::sleep(Duration::from_millis(40)).await;
        assert!(v.validate(&token).await.is_ok());
        server.publish(&[]);
        tokio::time::sleep(Duration::from_millis(30)).await;
        assert_eq!(v.validate(&token).await.err(), Some("no matching JWT verification key"));
        assert_eq!(server.requests.load(Relaxed), 3);
        assert!(Jwks::start(Duration::from_secs(1), server.fetch()).await.is_err(), "restart must load fresh keys");
    }

    /// RefreshingHttpsJwksTest: HTTPS except for explicitly allowed loopback HTTP endpoints.
    #[tokio::test(start_paused = true)]
    async fn jwks_invalid_config_and_response_limits() {
        for url in [
            "/jwks",
            "file:///keys",
            "https://user:password@host/jwks",
            "https://host/jwks#part",
            "http://",
            "http://example.com/jwks",
            "http://127.0.0.1.example.com",
            "ftp://127.0.0.1",
            "http://user@127.0.0.1",
        ] {
            assert!(Jwks::endpoint(url, true).is_err(), "{url}");
        }
        assert!(Jwks::endpoint("https://issuer.test/jwks", false).is_ok());
        for url in ["http://127.0.0.1:9099/jwks", "http://[::1]/jwks"] {
            assert!(Jwks::endpoint(url, false).is_err());
            assert!(Jwks::endpoint(url, true).is_ok());
        }
        let server = Endpoint::new(&[]);
        for (status, body, reason) in [
            (StatusCode::FOUND, Bytes::new(), "HTTP 302"),
            (StatusCode::OK, Bytes::from_static(b"{}"), "missing field `keys`"),
            (StatusCode::OK, Bytes::from(vec![b' '; MAX_JWKS_BYTES + 1]), "length limit exceeded"),
        ] {
            *server.response.write().unwrap() = (status, body);
            let err = Jwks::start(Duration::from_secs(1), server.fetch()).await.err().unwrap();
            assert!(format!("{err:#}").contains(reason), "{err:#}");
        }
        let mut body = br#"{"keys":[]}"#.to_vec();
        body.resize(MAX_JWKS_BYTES, b' ');
        *server.response.write().unwrap() = (StatusCode::OK, body.into());
        assert!(server.fetch()().await.unwrap().is_empty());
        let err = Jwks::fetch::<Full<Bytes>>(pending()).await.err().unwrap();
        assert!(err.to_string().contains("timed out"));
    }

    #[test]
    fn jwk_metadata_filters_non_verification_keys() {
        let (_, valid) = ec_key("one");
        for (key, invalid) in [
            ("kid", json!("")),
            ("kid", json!(null)),
            ("use", json!("enc")),
            ("key_ops", json!(["sign"])),
            ("alg", json!("RS256")),
            ("crv", json!("P-384")),
            ("x", json!("YQ")),
            ("y", json!("!")),
            ("kty", json!("oct")),
        ] {
            let mut jwk = valid.clone();
            jwk[key] = invalid;
            assert!(serde_json::from_value::<Jwk>(jwk).unwrap().into_key().is_none(), "{key}");
        }
    }

    /// OAuthBearerUnsecuredValidatorCallbackHandlerTest: optional iat, skew and unsigned JWT shape.
    #[tokio::test]
    async fn unsecured_opt_in_and_clock_skew() {
        assert_eq!(options(&["--oauthbearer-clock-skew-seconds", "300"]).oauthbearer_clock_skew_seconds, Some(300));
        for skew in ["301", "4294967295", "-1"] {
            assert!(crate::Cli::try_parse_from(["vayu", "start", "--oauthbearer-clock-skew-seconds", skew]).is_err());
        }
        assert!(options(&[]).validator(false).await.unwrap().is_none());
        for (args, enabled) in [
            (&[][..], true),
            (&["--oauthbearer-allow-unsecured"][..], false),
            (&["--oauthbearer-allow-unsecured", "--oauthbearer-allow-http-jwks"][..], true),
            (&["--oauthbearer-allow-unsecured", "--oauthbearer-jwks-url", "https://issuer/keys"][..], true),
            (&["--oauthbearer-jwks-url", "https://issuer/keys"][..], true),
            (&["--oauthbearer-jwks-url", "https://issuer/keys", "--oauthbearer-expected-issuer", "issuer"][..], true),
            (&["--oauthbearer-allow-unsecured", "--oauthbearer-principal-claim", " "][..], true),
        ] {
            assert!(options(args).validator(enabled).await.is_err(), "{args:?}");
        }
        let v = options(&["--oauthbearer-allow-unsecured"]).validator(true).await.unwrap().unwrap();
        assert_eq!(v.skew_ms, 0);
        let now = unix_ms();
        let claims = json!({"sub": "alice", "exp": (now + 60_000) as f64 / 1000.0});
        assert!(v.validate(&unsigned(&claims)).await.is_ok());
        assert!(v.validate(&format!("{}not-empty", unsigned(&claims))).await.is_err());
        assert!(v.validate(&format!("{}.", signing_input(&json!({"alg":"RS256"}), &claims))).await.is_err());
        assert!(v.validate(&format!("{}.array.", B64.encode(r#"{"alg":"none"}"#))).await.is_err());
        let skew = unsecured(2).await;
        for (time_claims, strict, relaxed) in [
            (json!({"exp": 99.999}), false, false),
            (json!({"exp": 98}), false, false),
            (json!({"exp": 120, "nbf": 102}), false, true),
            (json!({"exp": 120, "nbf": 102.001}), false, false),
            (json!({"exp": 120, "iat": 102}), false, true),
            (json!({"exp": 101, "iat": 101}), false, false),
            (json!({"exp": 101, "nbf": 102}), false, false),
        ] {
            let mut c = time_claims.as_object().unwrap().clone();
            c.insert("sub".into(), json!("alice"));
            assert_eq!(v.claims(&c, 100_000).is_ok(), strict, "{c:?}");
            assert_eq!(skew.claims(&c, 100_000).is_ok(), relaxed, "{c:?}");
        }
    }

    /// OAuthBearerClientInitialResponseTest: header, control separators, extensions and authzid.
    #[test]
    fn sasl_initial_response() {
        assert_eq!(
            initial_response(b"n,,\x01auth=bEaReR  abc.def.ghi\x01trace=present\x01\x01"),
            Some(("".into(), "abc.def.ghi"))
        );
        assert_eq!(
            initial_response(b"n,a=alice=2Cdev=3Dx,\x01auth=Bearer abc\x01\x01"),
            Some(("alice,dev=x".into(), "abc"))
        );
        let token = "a".repeat(MAX_JWT_BYTES);
        let max = format!("n,,\x01auth=Bearer {token}\x01\x01");
        assert!(initial_response(max.as_bytes()).is_some());
        assert!(initial_response(format!("n,,\x01auth=Bearer {token}a\x01\x01").as_bytes()).is_none());
        let overhead = max.len() + "\x01trace=".len();
        let extension = "b".repeat(MAX_RESPONSE_BYTES - overhead);
        let max = format!("n,,\x01auth=Bearer {token}\x01trace={extension}\x01\x01");
        assert_eq!(max.len(), MAX_RESPONSE_BYTES);
        assert!(initial_response(max.as_bytes()).is_some());
        assert!(initial_response(max.replace("trace=", "trace=b").as_bytes()).is_none());
        for input in [
            &b""[..],
            b"\xff",
            b"\x01",
            b"y,,\x01auth=Bearer abc\x01\x01",
            b"n,a=x\n,\x01auth=Bearer abc\x01\x01",
            b"n,,\x01auth=Bearer abc\x01trace=a\x01trace=b\x01\x01",
            b"n,a=,\x01auth=Bearer abc\x01\x01",
            b"n,a=x=3F,\x01auth=Bearer abc\x01\x01",
            b"n,a=x,y,\x01auth=Bearer abc\x01\x01",
            b"n,,\x01auth=Bearer abc\x01",
            b"n,,\x01trace=present\x01\x01",
            b"n,,\x01auth=Basic abc\x01\x01",
            b"n,,\x01auth=Bearer \x01\x01",
            b"n,,\x01auth=Bearer a=b\x01\x01",
            b"n,,\x01auth=Bearer abc\x01auth=Bearer xyz\x01\x01",
            b"n,,\x01auth=Bearer abc\x01trace-id=x\x01\x01",
            b"n,,\x01auth=Bearer abc\x01trace=\x01\x01",
        ] {
            assert!(initial_response(input).is_none(), "{input:?}");
        }
    }
}
