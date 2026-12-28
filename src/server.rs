// SPDX-License-Identifier: AGPL-3.0-only
// Copyright (c) 2026 The VayuMQ Authors

//! TCP listener, Kafka request framing, dispatch, and the cluster-level APIs
//! (ApiVersions, Metadata, CreateTopics). Data-path APIs live in `data.rs`.

use std::pin::Pin;
use std::sync::Arc;

use anyhow::{Context, Result, bail};
use bytes::{BufMut, Bytes, BytesMut};
use kafka_protocol::messages::api_versions_response::{ApiVersion, FinalizedFeatureKey, SupportedFeatureKey};
use kafka_protocol::messages::create_topics_response::CreatableTopicResult;
use kafka_protocol::messages::metadata_response::{
    MetadataResponseBroker, MetadataResponsePartition, MetadataResponseTopic,
};
use kafka_protocol::messages::*;
use kafka_protocol::protocol::{Decodable, Encodable, StrBytes};
use tokio::io::{AsyncBufRead, AsyncBufReadExt, AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt, BufReader};
use tokio::net::TcpListener;

use crate::auth::{self, acl, apis};
use crate::{admin, cluster, data, group, metrics, quota, schedule, share, txn};
use std::sync::atomic::Ordering::Relaxed;

pub struct Broker {
    pub store: data::Store,
    pub groups: group::Coordinator,
    pub txn: txn::Coordinator,
    pub node_id: i32,
    /// The first listener's advertised endpoint: what this node registers in a cluster.
    pub host: String,
    pub port: i32,
    /// The client listeners, in `--listen` order (a session names one by its index). Empty: one
    /// PLAINTEXT listener advertising `host:port`.
    pub listeners: Vec<Listener>,
    pub default_partitions: i32,
    /// Multi-node mode (`--peers`); None on a single node.
    pub cluster: Option<Arc<crate::cluster::Cluster>>,
}

/// APIs handled in this file and data.rs, with the version range we advertise. Only
/// list an API once its handler is real: clients trust this table. group.rs and
/// admin.rs keep their own tables; `supported()` joins all three.
const SUPPORTED: &[(ApiKey, i16, i16)] = &[
    (ApiKey::ApiVersions, 0, 4),
    (ApiKey::Metadata, 0, 12),
    (ApiKey::CreateTopics, 2, 7),
    // v12: transactions V2 (KIP-890), the partition joins the transaction on produce.
    (ApiKey::Produce, 3, 12),
    (ApiKey::Fetch, 4, 12),
    // v9: latest-tiered (-5, KIP-1005); v10: TimeoutMs, for remote lookups (remote ones are awaited
    // here, so it is not needed). earliest-pending-upload (-6) is v11, past kafka-protocol 0.18.
    (ApiKey::ListOffsets, 1, 10),
    (ApiKey::InitProducerId, 0, 5),
    // v0: bare tokens follow (pre-KIP-152 clients); librdkafka sends a handshake only to brokers
    // listing v0, then uses v1 and SaslAuthenticate.
    (ApiKey::SaslHandshake, 0, 1),
    (ApiKey::SaslAuthenticate, 0, 2),
    (ApiKey::CreateAcls, 1, 3),
    (ApiKey::DescribeAcls, 1, 3),
    (ApiKey::DeleteAcls, 1, 3),
    (ApiKey::DescribeUserScramCredentials, 0, 0),
    (ApiKey::AlterUserScramCredentials, 0, 0),
    // Client quotas (quota.rs); kafka-configs.sh --describe --entity-type users needs Describe.
    (ApiKey::DescribeClientQuotas, 0, 1),
    (ApiKey::AlterClientQuotas, 0, 1),
    // Delegation tokens (auth/token.rs), Kafka 4's versions.
    (ApiKey::CreateDelegationToken, 1, 3),
    (ApiKey::RenewDelegationToken, 1, 2),
    (ApiKey::ExpireDelegationToken, 1, 2),
    (ApiKey::DescribeDelegationToken, 1, 3),
];

fn supported() -> impl Iterator<Item = &'static (ApiKey, i16, i16)> {
    SUPPORTED
        .iter()
        .chain(group::SUPPORTED)
        .chain(admin::SUPPORTED)
        .chain(txn::SUPPORTED)
        .chain(cluster::apis::SUPPORTED)
        .chain(share::SUPPORTED)
}

const UNSUPPORTED_VERSION: i16 = 35;
const UNKNOWN_SERVER_ERROR: i16 = -1;
const UNKNOWN_TOPIC_OR_PARTITION: i16 = 3;
const INVALID_TOPIC_EXCEPTION: i16 = 17;
const TOPIC_ALREADY_EXISTS: i16 = 36;
const INVALID_PARTITIONS: i16 = 37;
const INVALID_REPLICATION_FACTOR: i16 = 38;
const INVALID_REQUEST: i16 = 42;
const LEADER_NOT_AVAILABLE: i16 = 5;
// Limit: 100 MiB frame cap, make configurable when someone needs bigger batches
const MAX_FRAME: usize = 100 << 20;
/// The most a fetch answers, whatever the client asks (Kafka's broker fetch.max.bytes, 55 MiB).
/// The first batch still goes out whole if it is bigger, so a consumer always makes progress.
const FETCH_MAX_BYTES: i32 = 55 << 20;
/// Bytes of requests read but not yet answered, over every connection (Kafka's
/// queued.max.request.bytes, a MemoryPool): beyond it no connection reads its next request until
/// replies go out, so many clients sending big batches slow down instead of exhausting memory.
static REQUEST_BYTES: std::sync::OnceLock<Arc<tokio::sync::Semaphore>> = std::sync::OnceLock::new();
pub const DEFAULT_QUEUED_MAX_REQUEST_BYTES: usize = 512 << 20;

/// `--queued-max-request-bytes`; set once at startup, before any connection.
pub fn set_queued_max_request_bytes(n: usize) {
    let _ = REQUEST_BYTES.set(Arc::new(tokio::sync::Semaphore::new(n.max(MAX_FRAME))));
}

fn request_bytes() -> Arc<tokio::sync::Semaphore> {
    REQUEST_BYTES.get_or_init(|| Arc::new(tokio::sync::Semaphore::new(DEFAULT_QUEUED_MAX_REQUEST_BYTES))).clone()
}
/// Before authentication frames are small (Kafka sasl.server.max.receive.size = 512 KiB),
/// and a connection gets this long to authenticate.
const MAX_PRE_AUTH_FRAME: usize = 512 << 10;
const PRE_AUTH_TIMEOUT: std::time::Duration = std::time::Duration::from_secs(30);
/// A started request that has not fully arrived within this closes the connection (clients give up
/// on a request after request.timeout.ms, 30 s, and Kafka closes idle connections).
const BODY_TIMEOUT: std::time::Duration = std::time::Duration::from_secs(30);
/// Kafka's connections.max.idle.ms default (10 min).
pub const DEFAULT_CONNECTIONS_MAX_IDLE_MS: i64 = 600_000;
static CONNECTIONS_MAX_IDLE_MS: std::sync::atomic::AtomicI64 =
    std::sync::atomic::AtomicI64::new(DEFAULT_CONNECTIONS_MAX_IDLE_MS);

/// `--connections-max-idle-ms`: a client connection with no request read and no reply written for
/// this long is closed (Kafka's Selector idle expiry); negative never closes. Set once at startup.
pub fn set_connections_max_idle_ms(ms: i64) {
    CONNECTIONS_MAX_IDLE_MS.store(ms, Relaxed);
}
const TLS_HANDSHAKE_TIMEOUT: std::time::Duration = std::time::Duration::from_secs(10);

/// Kafka listener security protocols (security.protocol).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Protocol {
    Plaintext,
    Ssl,
    SaslPlaintext,
    SaslSsl,
}

impl Protocol {
    pub fn tls(self) -> bool {
        matches!(self, Protocol::Ssl | Protocol::SaslSsl)
    }
    pub fn sasl(self) -> bool {
        matches!(self, Protocol::SaslPlaintext | Protocol::SaslSsl)
    }
    fn parse(p: &str) -> Result<Protocol> {
        Ok(match p.to_ascii_uppercase().as_str() {
            "PLAINTEXT" => Protocol::Plaintext,
            "SSL" => Protocol::Ssl,
            "SASL_PLAINTEXT" => Protocol::SaslPlaintext,
            "SASL_SSL" => Protocol::SaslSsl,
            _ => bail!("unknown listener protocol {p} (use PLAINTEXT, SSL, SASL_PLAINTEXT or SASL_SSL)"),
        })
    }
}

/// A client listener: its name (Kafka's listener name), protocol, bind address, and the endpoint
/// clients are told to connect to for it (`advertised.listeners`).
#[derive(Clone, Debug, PartialEq)]
pub struct Listener {
    pub name: String,
    pub protocol: Protocol,
    pub addr: String,
    pub host: String,
    pub port: i32,
}

/// The listener flags of `vayu start`, as given.
pub struct ListenerFlags<'a> {
    /// `--listen`: comma-separated `[NAME://]host:port` (Kafka `listeners`; an empty host means all
    /// interfaces). No name means PLAINTEXT. Without a protocol map the name is the protocol.
    pub listen: &'a str,
    /// `--advertised-listeners`: `NAME://host:port`, names from `--listen` (Kafka `advertised.listeners`).
    pub advertised: &'a str,
    /// `--listener-security-protocol-map`: `NAME:PROTOCOL` (Kafka `listener.security.protocol.map`).
    pub protocol_map: &'a str,
    /// `--advertised-host`: for listeners `advertised` leaves out.
    pub host: &'a str,
    /// `--advertised-port`: the first listener's port, unless `advertised` names it.
    pub port: Option<i32>,
}

/// `NAME://host:port` (or `host:port` with `default` as name): (upper-case name, host, port).
/// An IPv6 host may be in brackets, as Kafka writes it.
fn parse_endpoint(s: &str, default: Option<&str>) -> Result<(String, String, i32)> {
    let (name, hp) = match (s.split_once("://"), default) {
        (Some((n, hp)), _) => (n.to_ascii_uppercase(), hp),
        (None, Some(d)) => (d.to_string(), s),
        (None, None) => bail!("{s}: expected NAME://host:port"),
    };
    anyhow::ensure!(!name.is_empty(), "{s}: empty listener name");
    let (host, port) = hp.rsplit_once(':').with_context(|| format!("{s}: expected host:port"))?;
    let port = port.parse::<u16>().map_err(|_| anyhow::anyhow!("{s}: bad port {port}"))?;
    let host = host.strip_prefix('[').and_then(|h| h.strip_suffix(']')).unwrap_or(host);
    Ok((name, host.to_string(), i32::from(port)))
}

/// `host:port`, with brackets around an IPv6 host.
fn host_port(host: &str, port: i32) -> String {
    if host.contains(':') { format!("[{host}]:{port}") } else { format!("{host}:{port}") }
}

/// Endpoints as the `advertised.listeners` config writes them: `NAME://host:port,...`.
pub fn format_endpoints<'a>(eps: impl IntoIterator<Item = (&'a str, &'a str, i32)>) -> String {
    eps.into_iter().map(|(n, h, p)| format!("{n}://{}", host_port(h, p))).collect::<Vec<_>>().join(",")
}

/// The other way; None if any entry does not parse.
pub fn parse_endpoints(s: &str) -> Option<Vec<(String, String, i32)>> {
    s.split(',').map(str::trim).filter(|e| !e.is_empty()).map(|e| parse_endpoint(e, None).ok()).collect()
}

/// The client listeners from the `vayu start` flags, validated as Kafka's KafkaConfig does.
/// Without `--advertised-listeners` and `--listener-security-protocol-map`, the old form keeps
/// its meaning: the name is the protocol, every listener advertises `--advertised-host` and its
/// own port (`--advertised-port` for the first), and two listeners may share a protocol.
pub fn listeners(f: &ListenerFlags) -> Result<Vec<Listener>> {
    let entries =
        |s: &str| s.split(',').map(str::trim).filter(|e| !e.is_empty()).map(str::to_string).collect::<Vec<_>>();
    let named = !f.advertised.trim().is_empty() || !f.protocol_map.trim().is_empty();
    let mut map = std::collections::HashMap::new();
    for e in entries(f.protocol_map) {
        let (n, p) = e
            .split_once(':')
            .with_context(|| format!("--listener-security-protocol-map: {e}: expected NAME:PROTOCOL"))?;
        let n = n.trim().to_ascii_uppercase();
        anyhow::ensure!(!n.is_empty(), "--listener-security-protocol-map: {e}: empty listener name");
        let p = Protocol::parse(p.trim()).context("--listener-security-protocol-map")?;
        anyhow::ensure!(map.insert(n.clone(), p).is_none(), "--listener-security-protocol-map: {n} is given twice");
    }
    let mut out: Vec<Listener> = vec![];
    for e in entries(f.listen) {
        let (name, host, port) = parse_endpoint(&e, Some("PLAINTEXT")).context("--listen")?;
        let host = if host.is_empty() { "0.0.0.0".to_string() } else { host };
        // A name in the map has its protocol; else the name must be a protocol (the PROTOCOL:// form).
        let protocol = match map.get(&name) {
            Some(p) => *p,
            None if map.is_empty() => Protocol::parse(&name)?,
            None => Protocol::parse(&name).map_err(|_| {
                anyhow::anyhow!("--listen: no security protocol for listener {name}; add {name}:PROTOCOL to --listener-security-protocol-map")
            })?,
        };
        anyhow::ensure!(
            !named || !out.iter().any(|l| l.name == name),
            "--listen: each listener must have a different name, {name} is given twice"
        );
        let advertised_port = match f.port.filter(|_| out.is_empty()) {
            Some(p) => p,
            None => port,
        };
        out.push(Listener {
            name,
            protocol,
            addr: host_port(&host, port),
            host: f.host.to_string(),
            port: advertised_port,
        });
    }
    anyhow::ensure!(!out.is_empty(), "--listen is empty");
    let mut seen = std::collections::HashSet::new();
    for e in entries(f.advertised) {
        let (name, host, port) = parse_endpoint(&e, None).context("--advertised-listeners")?;
        anyhow::ensure!(seen.insert(name.clone()), "--advertised-listeners: {name} is given twice");
        anyhow::ensure!(
            !host.is_empty() && host != "0.0.0.0" && host != "::",
            "--advertised-listeners: {e}: advertise a host name or IP clients can reach, not {}",
            if host.is_empty() { "an empty host" } else { host.as_str() }
        );
        let l = out
            .iter_mut()
            .find(|l| l.name == name)
            .with_context(|| format!("--advertised-listeners: {name} is not a listener in --listen"))?;
        (l.host, l.port) = (host, port);
    }
    Ok(out)
}

pub async fn run(
    broker: Arc<Broker>,
    listeners: Vec<Listener>,
    sec: Arc<auth::Security>,
    tls: Option<Arc<rustls::ServerConfig>>,
) -> Result<()> {
    let mut tasks = tokio::task::JoinSet::new();
    // One count for all client listeners, as Kafka's ConnectionQuotas (cluster traffic has its own port).
    let conns = quota::Connections::new(sec.cfg.connections.clone());
    for (index, l) in listeners.into_iter().enumerate() {
        let listen = l.addr.clone();
        let listener = TcpListener::bind(&listen).await.with_context(|| {
            format!("cannot listen on {listen} for the Kafka API (is another vayu or Kafka already running? use --listen to pick another port)")
        })?;
        tracing::info!(
            "{} ({:?}) listener on {listen}, advertised as {}",
            l.name,
            l.protocol,
            host_port(&l.host, l.port)
        );
        let acceptor = match (l.protocol.tls(), &tls) {
            (false, _) => None,
            (true, Some(c)) => Some(tokio_rustls::TlsAcceptor::from(c.clone())),
            (true, None) => bail!("listener {listen} is {:?} but no --ssl-cert/--ssl-key was given", l.protocol),
        };
        let (broker, sec, conns) = (broker.clone(), sec.clone(), conns.clone());
        tasks.spawn(async move {
            // Kafka enables client listeners only once the broker has caught up with the
            // metadata (BrokerServer: initialCatchUpFuture); until then connections wait in the
            // backlog. Serving earlier answers from an empty image: every topic "unknown".
            if let Some(c) = &broker.cluster {
                while !c.serves_clients() {
                    tokio::time::sleep(std::time::Duration::from_millis(50)).await;
                }
            }
            loop {
                // Kafka's Acceptor never exits on an accept error: out of fds (EMFILE) or a peer
                // that reset before accept must not take the listener down for everyone else.
                let (sock, peer) = match listener.accept().await {
                    Ok(c) => c,
                    Err(e) => {
                        tracing::warn!("accept on {listen}: {e}");
                        tokio::time::sleep(std::time::Duration::from_millis(100)).await;
                        continue;
                    }
                };
                if let Err(e) = sock.set_nodelay(true) {
                    tracing::debug!("{peer}: set TCP_NODELAY: {e}");
                    continue;
                }
                // ConnectionQuotas.inc, without blocking this loop.
                let slot = match sec.with_quotas(|q| conns.admit(peer.ip(), q)) {
                    quota::Admission::Accept(slot) => slot,
                    quota::Admission::Close(limit) => {
                        tracing::debug!("{peer}: connection closed, {limit} reached");
                        continue;
                    }
                    quota::Admission::Throttle(d) => {
                        tracing::debug!("{peer}: connection_creation_rate reached, closing in {d:?}");
                        conns.close_later(sock, d);
                        continue;
                    }
                };
                let (broker, sec, acceptor) = (broker.clone(), sec.clone(), acceptor.clone());
                let sasl = l.protocol.sasl();
                metrics::add(&metrics::CONNECTIONS_TOTAL, 1);
                metrics::CONNECTIONS.fetch_add(1, Relaxed);
                tokio::spawn(async move {
                    let _slot = slot;
                    let anon = || "User:ANONYMOUS".to_string();
                    let res = match acceptor {
                        None => {
                            let (rd, wr) = sock.into_split();
                            serve(broker, rd, wr, auth::Session::new(sec, anon(), peer.ip(), index, sasl)).await
                        }
                        Some(a) => match tokio::time::timeout(TLS_HANDSHAKE_TIMEOUT, a.accept(sock)).await {
                            Err(_) => Err(anyhow::anyhow!("TLS handshake timed out")),
                            Ok(Err(e)) => Err(anyhow::anyhow!("TLS handshake: {e}")),
                            Ok(Ok(tls)) => {
                                // DefaultKafkaPrincipalBuilder uses the SASL identity on SASL_SSL.
                                let cert = tls.get_ref().1.peer_certificates().and_then(|c| c.first());
                                let principal = match cert.filter(|_| !sasl) {
                                    Some(cert) => sec.cfg.ssl_mapper.principal(cert),
                                    None => Ok(anon()),
                                };
                                match principal {
                                    Err(e) => Err(e),
                                    Ok(name) => {
                                        let (rd, wr) = tokio::io::split(tls);
                                        serve(broker, rd, wr, auth::Session::new(sec, name, peer.ip(), index, sasl))
                                            .await
                                    }
                                }
                            }
                        },
                    };
                    if let Err(e) = res {
                        tracing::debug!("{peer}: {e:#}");
                    }
                    metrics::CONNECTIONS.fetch_sub(1, Relaxed);
                });
            }
        });
    }
    match tasks.join_next().await {
        Some(r) => r?,
        None => Ok(()),
    }
}

/// A response that may still be waiting (on fsync, or a fetch long-poll).
pub(crate) type Reply = Pin<Box<dyn Future<Output = Result<Frame>> + Send>>;

/// Requests read but not yet answered, per connection (backpressure bound).
const MAX_IN_FLIGHT: usize = 64;

/// Pipelined: the reader decodes each request and does its ordered work (log appends)
/// immediately, then queues the reply; the writer awaits replies in order. So fsyncs
/// of back-to-back produces overlap and get grouped, while order is preserved.
///
/// A connection holds one request's memory at most: it reads its next request only once the
/// previous one's bytes are freed, when nothing refers to them any more (a handled produce) or
/// when its reply is written. Kafka mutes a channel from each request until its response is sent.
///
/// On SASL listeners nothing but ApiVersions, SaslHandshake and SaslAuthenticate is served
/// until authentication completes; those are answered by the reader itself, in order, so a
/// pipelining client can never get a request in ahead of its login.
async fn serve<R, W>(broker: Arc<Broker>, rd: R, wr: W, sess: auth::Session) -> Result<()>
where
    R: AsyncRead + Unpin,
    W: Sink,
{
    serve_in(broker, rd, wr, sess, request_bytes()).await
}

/// `serve`, drawing request memory from `pool`.
async fn serve_in<R, W>(
    broker: Arc<Broker>,
    rd: R,
    wr: W,
    mut sess: auth::Session,
    pool: Arc<tokio::sync::Semaphore>,
) -> Result<()>
where
    R: AsyncRead + Unpin,
    W: Sink,
{
    // Plaintext only, as Kafka (TLS must encrypt the bytes in userspace). SASL listeners keep the
    // copy too.
    // Linux only: macOS's sendfile has another signature; there fetches take the copy path.
    sess.zero_copy = cfg!(target_os = "linux") && wr.tcp().is_some() && !sess.sasl;
    let mut rd = BufReader::new(rd);
    let conn = share::next_conn_id();
    // When the connection last read a request or wrote a reply, in ms since it opened.
    let opened = tokio::time::Instant::now();
    let last_io = Arc::new(std::sync::atomic::AtomicU64::new(0));
    let touch = move |at: &std::sync::atomic::AtomicU64| at.store(opened.elapsed().as_millis() as u64, Relaxed);
    type Queued = (Reply, Option<metrics::RequestTimer>, Release);
    let one = Arc::new(tokio::sync::Semaphore::new(1)); // the connection's request slot
    let (tx, mut rx) = tokio::sync::mpsc::channel::<Queued>(MAX_IN_FLIGHT);
    let writer_broker = broker.clone();
    let written = last_io.clone();
    let mut writer = tokio::spawn(async move {
        let mut wr = wr;
        // Each reply goes out as soon as it's ready (like Kafka's one send per response);
        // buffering until the queue drained held finished acks behind slower replies.
        while let Some((reply, _timer, _release)) = rx.recv().await {
            reply.await?.write(&writer_broker, &mut wr).await?;
            touch(&written);
        }
        anyhow::Ok(())
    });
    let read = async {
        let mut deadline = tokio::time::Instant::now() + PRE_AUTH_TIMEOUT;
        loop {
            // Muted until the previous request's memory is freed.
            let slot = one.clone().acquire_owned().await.expect("invariant: never closed");
            let authed = sess.authenticated();
            let authenticating = sess.oauth_exchange();
            let bounded = !authed || authenticating;
            let len = if bounded {
                tokio::time::timeout_at(deadline, rd.read_i32()).await.with_context(|| {
                    sess.log_failure("SASL exchange timed out");
                    format!("SASL exchange timed out for {:?}", sess.az.principal)
                })?
            } else {
                rd.read_i32().await
            };
            let len = match len {
                Ok(n) => n as usize,
                Err(e) if e.kind() == std::io::ErrorKind::UnexpectedEof => return Ok(()),
                Err(e) => return Err(e.into()),
            };
            touch(&last_io);
            if len > if bounded { MAX_PRE_AUTH_FRAME } else { MAX_FRAME } {
                if bounded {
                    sess.log_failure("SASL frame exceeds limit");
                }
                bail!("frame of {len} bytes exceeds limit");
            }
            // The frame's bytes stay reserved until freed (`Release`). The whole frame must arrive
            // within BODY_TIMEOUT, or before login within the SASL deadline.
            let body = read_body(&mut rd, len, &pool);
            let (frame, permit) = if bounded {
                tokio::time::timeout_at(deadline, body).await.with_context(|| {
                    sess.log_failure("SASL exchange timed out");
                    format!("SASL exchange timed out for {:?}", sess.az.principal)
                })??
            } else {
                tokio::time::timeout(BODY_TIMEOUT, body).await.context("request body timed out")??
            };
            let key = if len >= 2 { i16::from_be_bytes([frame[0], frame[1]]) } else { -1 };
            let held = Arc::new(std::sync::Mutex::new(Some((permit, slot))));
            let (frame, release) =
                (Bytes::from_owner(Request { bytes: frame, _release: Release(held.clone()) }), Release(held));
            if sess.raw_tokens() {
                let (reply, keep) = sess.raw_token(frame).await;
                if let Some(token) = reply {
                    let mut bytes = BytesMut::with_capacity(4 + token.len());
                    bytes.put_i32(token.len() as i32);
                    bytes.put_slice(&token);
                    let frame = Frame { bytes, files: vec![], guarded: None };
                    if tx.send((ready(Ok(frame)), None, release)).await.is_err() {
                        return Ok(());
                    }
                }
                if !keep {
                    return Ok(());
                }
                continue;
            }
            let timer = metrics::RequestTimer::start(key);
            let is_sasl = key == ApiKey::SaslHandshake as i16 || key == ApiKey::SaslAuthenticate as i16;
            if sess.sasl && (is_sasl || authenticating || (!authed && key != ApiKey::ApiVersions as i16)) {
                if !is_sasl {
                    // As Kafka's SaslServerAuthenticator: close, no answer.
                    sess.log_failure("request before authentication completed");
                    bail!("{:?} before authentication completed for {:?}", ApiKey::try_from(key), sess.az.principal);
                }
                let (reply, keep) = sasl(&mut sess, frame).await.map_err(|_| {
                    sess.log_failure("malformed SASL request");
                    anyhow::anyhow!("malformed SASL request")
                })?;
                if authed && !authenticating && sess.oauth_exchange() {
                    deadline = tokio::time::Instant::now() + PRE_AUTH_TIMEOUT;
                }
                if tx.send((ready(Ok(reply)), timer, release)).await.is_err() || !keep {
                    return Ok(());
                }
                continue;
            }
            quota::unmuted(conn).await; // a throttled client's next request waits (KIP-219)
            if sess.expired() {
                bail!("SASL session expired for {:?} without re-authentication", sess.az.principal);
            }
            let reply = handle(&broker, &sess, conn, frame)
                .await
                .with_context(|| format!("Kafka request from {:?} failed", sess.az.principal))?;
            if tx.send((reply, timer, release)).await.is_err() {
                return Ok(()); // writer died; its error is reported below
            }
        }
    };
    // connections.max.idle.ms: Kafka's Selector closes a channel with no read or write for that
    // long, whatever its listener, a reply still pending included.
    let idle = async {
        let Ok(max) = u64::try_from(CONNECTIONS_MAX_IDLE_MS.load(Relaxed)) else {
            return std::future::pending().await;
        };
        loop {
            let at = opened + std::time::Duration::from_millis(last_io.load(Relaxed) + max);
            if tokio::time::Instant::now() >= at {
                return;
            }
            tokio::time::sleep_until(at).await;
        }
    };
    // A failed partial send must also drop the TLS read half: its peer may be
    // waiting for the rest of the frame before sending another request.
    let (res, writer_done) = tokio::select! {
        r = read => (r, false),
        r = &mut writer => (r.map_err(anyhow::Error::from).and_then(|result| result), true),
        () = idle => {
            writer.abort(); // its reply may never come
            (Err(anyhow::anyhow!("closed after connections.max.idle.ms without a request or reply")), true)
        }
    };
    share::disconnected(&broker, conn); // its share sessions end, their records are released
    quota::disconnected(conn);
    drop(tx);
    if !writer_done {
        writer.await??;
    }
    res
}

/// A request's pool reservation and its connection's request slot. Both the request's bytes and
/// its queued reply hold a `Release`; the first dropped frees them.
struct Release(Arc<std::sync::Mutex<Option<(tokio::sync::OwnedSemaphorePermit, tokio::sync::OwnedSemaphorePermit)>>>);

impl Drop for Release {
    fn drop(&mut self) {
        self.0.lock().unwrap().take();
    }
}

/// A request's bytes; the decoded request's fields share them.
struct Request {
    bytes: Vec<u8>,
    _release: Release,
}

impl AsRef<[u8]> for Request {
    fn as_ref(&self) -> &[u8] {
        &self.bytes
    }
}

/// Reads a request body of `len` bytes. Request memory is reserved once bytes have arrived, as
/// the buffer grows (doubling, so at most twice what has arrived), as Kafka's NetworkReceive draws
/// from its MemoryPool while reading: a client that announces a big frame and sends a byte holds a
/// byte. The caller bounds the whole frame's time.
async fn read_body<R: AsyncBufRead + Unpin>(
    rd: &mut R,
    len: usize,
    pool: &Arc<tokio::sync::Semaphore>,
) -> Result<(Vec<u8>, tokio::sync::OwnedSemaphorePermit)> {
    let mut frame = Vec::new();
    let mut permit = pool.clone().acquire_many_owned(0).await.expect("invariant: never closed");
    while frame.len() < len {
        if frame.len() == frame.capacity() {
            let arrived = rd.fill_buf().await?.len();
            if arrived == 0 {
                bail!("connection closed inside a request");
            }
            let more = (frame.capacity() * 2).max(arrived).min(len) - frame.capacity();
            permit.merge(pool.clone().acquire_many_owned(more as u32).await.expect("invariant: never closed"));
            frame.reserve_exact(more);
        }
        let room = (frame.capacity().min(len) - frame.len()) as u64;
        let n = (&mut *rd).take(room).read_buf(&mut frame).await?;
        if n == 0 {
            bail!("connection closed inside a request");
        }
    }
    Ok((frame, permit))
}

/// A throttled response: clients that throttle themselves (KIP-219) get it at once and the
/// connection is muted; older request versions get it late, as Kafka did before KIP-219.
async fn throttle(conn: u64, t: std::time::Duration, client_throttles: bool) {
    if client_throttles {
        quota::mute(conn, t);
    } else if !t.is_zero() {
        tokio::time::sleep(t).await;
    }
}

fn ready(r: Result<Frame>) -> Reply {
    Box::pin(std::future::ready(r))
}

/// SaslHandshake / SaslAuthenticate on a SASL listener. Returns (response frame, keep connection).
async fn sasl(sess: &mut auth::Session, mut frame: Bytes) -> Result<(Frame, bool)> {
    if frame.len() < 8 {
        bail!("short frame");
    }
    let api = ApiKey::try_from(i16::from_be_bytes([frame[0], frame[1]])).map_err(|_| anyhow::anyhow!("bad api key"))?;
    let version = i16::from_be_bytes([frame[2], frame[3]]);
    if !supported().any(|(k, min, max)| *k == api && (*min..=*max).contains(&version)) {
        bail!("unsupported {api:?} v{version}");
    }
    let header = RequestHeader::decode(&mut frame, api.request_header_version(version)).context("request header")?;
    let request = RequestKind::decode(api, &mut frame, version);
    let (resp, keep) = match request {
        // SaslServerAuthenticator: once the header is known we can send an auth
        // error for a malformed token envelope without exposing decoder errors.
        _ if sess.oauth_exchange() && api == ApiKey::SaslAuthenticate && (request.is_err() || !frame.is_empty()) => {
            let (r, keep) = sess.authenticate(SaslAuthenticateRequest::default(), version).await;
            (ResponseKind::SaslAuthenticate(r), keep)
        }
        Err(e) => return Err(e).context("request body"),
        Ok(RequestKind::SaslHandshake(r)) => {
            let (r, keep) = sess.handshake(r);
            sess.raw = version == 0;
            (ResponseKind::SaslHandshake(r), keep)
        }
        Ok(RequestKind::SaslAuthenticate(r)) => {
            let (r, keep) = sess.authenticate(r, version).await;
            (ResponseKind::SaslAuthenticate(r), keep)
        }
        _ => bail!("not a SASL request"),
    };
    Ok((encode(header.correlation_id, api.response_header_version(version), resp, version, None)?, keep))
}

/// Decode one request frame, do its ordered part now, and return the reply
/// (the full response frame, length prefix included). The time spent polling both counts
/// against the client's request_percentage quota (`quota::Busy`).
pub(crate) async fn handle(b: &Arc<Broker>, sess: &auth::Session, conn: u64, frame: Bytes) -> Result<Reply> {
    let busy = Arc::new(quota::Busy::default());
    let reply = quota::timed(&busy, request(b, sess, conn, frame, busy.clone())).await?;
    Ok(Box::pin(async move { quota::timed(&busy, reply).await }))
}

async fn request(
    b: &Arc<Broker>,
    sess: &auth::Session,
    conn: u64,
    mut frame: Bytes,
    busy: Arc<quota::Busy>,
) -> Result<Reply> {
    if frame.len() < 8 {
        bail!("short frame");
    }
    let key = i16::from_be_bytes([frame[0], frame[1]]);
    let version = i16::from_be_bytes([frame[2], frame[3]]);
    let api = ApiKey::try_from(key).map_err(|_| anyhow::anyhow!("unknown api key {key}"))?;

    // ApiVersions must answer even when the client asks for a version we don't
    // speak; it falls back to v0 with UNSUPPORTED_VERSION so the client can retry.
    let supported = supported().find(|(k, ..)| *k == api);
    if api == ApiKey::ApiVersions && supported.is_some_and(|(_, _, max)| version > *max) {
        let correlation_id = i32::from_be_bytes([frame[4], frame[5], frame[6], frame[7]]);
        let resp = api_versions_response(b, 0).with_error_code(UNSUPPORTED_VERSION);
        return Ok(ready(encode(correlation_id, 0, ResponseKind::ApiVersions(resp), 0, None)));
    }
    match supported {
        Some((_, min, max)) if (*min..=*max).contains(&version) => {}
        _ => bail!("unsupported {api:?} v{version}"),
    }

    let size = frame.len();
    let header = RequestHeader::decode(&mut frame, api.request_header_version(version)).context("request header")?;
    let req = RequestKind::decode(api, &mut frame, version).context("request body")?;

    let (cid, hv) = (header.correlation_id, api.response_header_version(version));
    // Capture before any log access. An intervening resignation or gap in renewals
    // invalidates this response even if the broker holds a fresh lease at send time.
    let generation = match api {
        ApiKey::Produce | ApiKey::Fetch | ApiKey::ListOffsets => b.cluster.as_ref().map(|c| c.lease_generation()),
        _ => None,
    };
    // RequestHandlerHelper.sendResponseMaybeThrottle: charge the request quota, mute the
    // connection for the throttle and return it for the response's throttle_time_ms.
    let user: Arc<str> = quota::user_of(&sess.az.principal).into();
    let client: Arc<str> = header.client_id.as_deref().unwrap_or("").into();
    // ControllerMutationQuotaManager.newQuotaFor: strict from the request version that knows
    // THROTTLING_QUOTA_EXCEEDED (ControllerApis: CreateTopics 6, DeleteTopics 5, CreatePartitions 3).
    let mutations = |strict_since: i16| {
        sess.az.sec.with_quotas(|q| quota::Mutations::new(q, &user, &client, version >= strict_since))
    };
    let charge = {
        let sec = sess.az.sec.clone();
        let (user, client) = (user.clone(), client.clone());
        move |exempt: bool| -> i32 {
            let t = sec.with_quotas(|q| quota::charge_request(q, &user, &client, busy.so_far(), exempt));
            quota::mute(conn, t);
            t.as_millis() as i32
        }
    };
    let done = {
        let charge = charge.clone();
        move |mut resp: ResponseKind| {
            quota::set_throttle(&mut resp, charge(false));
            encode(cid, hv, resp, version, generation)
        }
    };
    let b = b.clone();
    // Authorization (KafkaApis): filter the request, run the handler, merge the denials back.
    let az = sess.az.clone();
    let listener = sess.listener;
    // Handler in another module: `async fn(&Broker, Request, version) -> Response`.
    macro_rules! call {
        ($kind:ident, $f:path, $r:expr) => {
            Box::pin(async move { done(ResponseKind::$kind($f(&b, $r, version).await)) })
        };
    }
    // Transaction handler: `async fn(&Arc<Broker>, Request, version, &Authz) -> Response`.
    macro_rules! txn_call {
        ($kind:ident, $f:path, $r:expr) => {
            Box::pin(async move { done(ResponseKind::$kind($f(&b, $r, version, &az).await)) })
        };
    }
    // An error-only response for a group API the client may not READ.
    macro_rules! group_denied {
        ($kind:ident, $resp:ty) => {
            ready(done(ResponseKind::$kind(<$resp>::default().with_error_code(auth::GROUP_AUTHORIZATION_FAILED))))
        };
    }
    Ok(match req {
        RequestKind::ApiVersions(_) => ready(done(ResponseKind::ApiVersions(api_versions_response(&b, version)))),
        RequestKind::Metadata(r) => {
            Box::pin(async move { done(ResponseKind::Metadata(metadata(&b, r, &az, listener).await)) })
        }
        RequestKind::CreateTopics(mut r) => {
            let denied = apis::create_topics(&az, &mut r);
            let mut q = mutations(6);
            Box::pin(async move {
                let apply = !r.validate_only;
                let mut resp = create_topics(&b, r, &mut q).await;
                resp.throttle_time_ms = q.finish(conn);
                if apply {
                    for t in resp.topics.iter().filter(|t| t.error_code == 0) {
                        az.changed("create_topic", &t.name);
                    }
                }
                apis::create_topics_configs(&az, &mut resp);
                resp.topics.extend(denied);
                done(ResponseKind::CreateTopics(resp))
            })
        }
        RequestKind::Produce(mut r) => {
            // acks=0: the client expects no response at all.
            let acks0 = r.acks == 0;
            let mut rejected = apis::produce(&az, &mut r);
            rejected.extend(schedule::reject_invalid(&b, &mut r)); // bad vayu.schedule requests
            if crate::ext::get().is_some() {
                rejected.extend(crate::ext::check_produce(&b, &mut r).await);
            }
            let rejected: Vec<_> = rejected.into_iter().map(|(t, p)| (data::own(&t), p)).collect();
            let t0 = std::time::Instant::now();
            // A transactional produce is first verified with the transaction coordinator; the
            // connection reads nothing else meanwhile, so appends keep request order (Kafka mutes
            // the channel the same way).
            let checks = match r.transactional_id {
                Some(_) => Some(txn::verify_produce(&b, &r, version).await),
                None => None,
            };
            let durable = data::produce_txn(&b, r, version, checks); // appends happen here, in request order
            let client = header.client_id.as_deref().unwrap_or("").to_string();
            Box::pin(async move {
                let mut resp = schedule::add_rejected(durable.await, rejected);
                metrics::PRODUCE_LATENCY.record(t0.elapsed());
                // ClientQuotaManager: the request's bytes count against producer_byte_rate.
                let user = quota::user_of(&az.principal);
                let t = az.sec.with_quotas(|q| quota::record(q, quota::PRODUCER_BYTE_RATE, user, &client, size as f64));
                resp.throttle_time_ms = t.as_millis().min(i32::MAX as u128) as i32;
                throttle(conn, t, version >= 6).await;
                if acks0 {
                    charge(true); // KafkaApis: the request quota is not enforced for acks=0
                    Ok(Frame::default())
                } else {
                    done(ResponseKind::Produce(resp))
                }
            })
        }
        RequestKind::Fetch(mut r) => {
            r.max_bytes = r.max_bytes.min(FETCH_MAX_BYTES);
            r.min_bytes = r.min_bytes.min(r.max_bytes);
            // KIP-227: an incremental fetch becomes a plain one over its session's partitions.
            let session = data::session::begin(&mut r, &az.principal);
            if matches!(session, data::session::Ctx::Error(_)) {
                r.topics.clear();
                r.max_wait_ms = 0;
            }
            let denied = apis::fetch(&az, &mut r);
            let client = header.client_id.as_deref().unwrap_or("").to_string();
            // Under a consumer_byte_rate quota a fetch returns at most one second of it (Kafka caps
            // fetch.max.bytes at the bytes its quota window allows), so no single answer outgrows it.
            let user = quota::user_of(&az.principal).to_string();
            if let Some((rate, _)) =
                az.sec.with_quotas(|q| quota::resolve(q, &user, &client, quota::CONSUMER_BYTE_RATE))
            {
                r.max_bytes = r.max_bytes.min(rate.min(i32::MAX as f64) as i32);
                r.min_bytes = r.min_bytes.min(r.max_bytes);
            }
            let zero_copy = sess.zero_copy;
            Box::pin(async move {
                let (mut resp, ranges) = data::fetch_with(&b, r, zero_copy).await;
                resp.responses.extend(denied);
                data::session::finish(&session, &mut resp);
                // ClientQuotaManager: the response's bytes count against consumer_byte_rate.
                let bytes: usize = resp
                    .responses
                    .iter()
                    .flat_map(|t| &t.partitions)
                    .filter_map(|p| p.records.as_ref())
                    .map(|r| r.len())
                    .sum();
                let t =
                    az.sec.with_quotas(|q| quota::record(q, quota::CONSUMER_BYTE_RATE, &user, &client, bytes as f64));
                resp.throttle_time_ms = t.as_millis().min(i32::MAX as u128) as i32;
                b.store.count_fetch(&resp, &ranges);
                throttle(conn, t, version >= 8).await;
                let mut resp = ResponseKind::Fetch(resp);
                quota::set_throttle(&mut resp, charge(false));
                encode_with(cid, hv, resp, version, generation, &ranges)
            })
        }
        RequestKind::ListOffsets(mut r) => {
            let denied = apis::list_offsets(&az, &mut r);
            Box::pin(async move {
                let mut resp = data::list_offsets(&b, r, version).await;
                resp.topics.extend(denied);
                done(ResponseKind::ListOffsets(resp))
            })
        }
        RequestKind::InitProducerId(r) if r.transactional_id.is_some() => {
            Box::pin(
                async move { done(ResponseKind::InitProducerId(txn::init_producer_id(&b, r, version, &az).await)) },
            )
        }
        RequestKind::InitProducerId(r) => match apis::init_producer_id(&az, &r) {
            Some(denied) => ready(done(ResponseKind::InitProducerId(denied))),
            None => {
                Box::pin(
                    async move { done(ResponseKind::InitProducerId(data::init_producer_id(&b, r, version).await)) },
                )
            }
        },
        RequestKind::FindCoordinator(r) => {
            let (key_type, key) = (r.key_type, r.key.to_string());
            Box::pin(async move {
                let mut resp =
                    apis::find_coordinator(&az, key_type, group::find_coordinator(&b, r, version).await, version, &key);
                // The coordinator's endpoint on this connection's listener; none there: not available.
                let brokers = b.brokers(listener);
                let fix = |code: &mut i16, node: &mut BrokerId, host: &mut StrBytes, port: &mut i32| {
                    if *code != 0 {
                        return;
                    }
                    (*code, *node, *host, *port) = match brokers.iter().find(|b| b.0 == node.0) {
                        Some((_, h, p)) => (0, *node, StrBytes::from_string(h.clone()), *p),
                        None => (COORDINATOR_NOT_AVAILABLE, BrokerId(-1), StrBytes::default(), -1),
                    };
                };
                // v4+ answers in `coordinators` only (the top-level fields must stay unset).
                if resp.coordinators.is_empty() {
                    fix(&mut resp.error_code, &mut resp.node_id, &mut resp.host, &mut resp.port);
                }
                for c in resp.coordinators.iter_mut() {
                    fix(&mut c.error_code, &mut c.node_id, &mut c.host, &mut c.port);
                }
                done(ResponseKind::FindCoordinator(resp))
            })
        }
        RequestKind::JoinGroup(r) if apis::group_read_denied(&az, &r.group_id) => ready(done(ResponseKind::JoinGroup(
            JoinGroupResponse::default().with_error_code(auth::GROUP_AUTHORIZATION_FAILED).with_generation_id(-1),
        ))),
        RequestKind::SyncGroup(r) if apis::group_read_denied(&az, &r.group_id) => {
            group_denied!(SyncGroup, SyncGroupResponse)
        }
        RequestKind::Heartbeat(r) if apis::group_read_denied(&az, &r.group_id) => {
            group_denied!(Heartbeat, HeartbeatResponse)
        }
        RequestKind::LeaveGroup(r) if apis::group_read_denied(&az, &r.group_id) => {
            group_denied!(LeaveGroup, LeaveGroupResponse)
        }
        RequestKind::ConsumerGroupHeartbeat(r) if apis::group_read_denied(&az, &r.group_id) => {
            group_denied!(ConsumerGroupHeartbeat, ConsumerGroupHeartbeatResponse)
        }
        RequestKind::ConsumerGroupHeartbeat(r) => match apis::consumer_group_heartbeat(&az, &r) {
            Some(denied) => ready(done(ResponseKind::ConsumerGroupHeartbeat(denied))),
            None => {
                let client_id = header.client_id.as_deref().unwrap_or("").to_string();
                let client = (client_id, format!("/{}", az.host));
                Box::pin(async move {
                    let describable = |t: &str| az.topic(acl::DESCRIBE, t);
                    let resp = group::consumer_group_heartbeat(&b, r, version, client, &describable).await;
                    done(ResponseKind::ConsumerGroupHeartbeat(resp))
                })
            }
        },
        RequestKind::ConsumerGroupDescribe(mut r) => {
            let denied = apis::consumer_group_describe(&az, &mut r);
            let with_ops = r.include_authorized_operations;
            Box::pin(async move {
                let mut resp = group::consumer_group_describe(&b, r, version).await;
                apis::consumer_group_describe_topics(&az, with_ops, &mut resp);
                resp.groups.extend(denied);
                done(ResponseKind::ConsumerGroupDescribe(resp))
            })
        }
        RequestKind::StreamsGroupHeartbeat(_) if !streams_groups(&b) => {
            ready(done(ResponseKind::StreamsGroupHeartbeat(
                StreamsGroupHeartbeatResponse::default().with_error_code(UNSUPPORTED_VERSION),
            )))
        }
        RequestKind::StreamsGroupHeartbeat(r) if apis::group_read_denied(&az, &r.group_id) => {
            group_denied!(StreamsGroupHeartbeat, StreamsGroupHeartbeatResponse)
        }
        RequestKind::StreamsGroupHeartbeat(r) => {
            match apis::streams_group_heartbeat(&az, &r, |t| internal_topic(&b, t)) {
                Some(denied) => ready(done(ResponseKind::StreamsGroupHeartbeat(denied))),
                None => {
                    let client_id = header.client_id.as_deref().unwrap_or("").to_string();
                    let client = (client_id, format!("/{}", az.host));
                    Box::pin(async move {
                        let may_create = |t: &str| apis::may_create_topic(&az, t);
                        let resp = group::streams_group_heartbeat(&b, r, client, &may_create).await;
                        done(ResponseKind::StreamsGroupHeartbeat(resp))
                    })
                }
            }
        }
        RequestKind::StreamsGroupDescribe(mut r) => {
            let denied = apis::streams_group_describe(&az, &mut r);
            let with_ops = r.include_authorized_operations;
            Box::pin(async move {
                let mut resp = group::streams_group_describe(&b, r, version).await;
                if with_ops {
                    for g in resp.groups.iter_mut().filter(|g| g.error_code == 0) {
                        g.authorized_operations = az.operations(acl::GROUP, &g.group_id);
                    }
                }
                resp.groups.extend(denied);
                done(ResponseKind::StreamsGroupDescribe(resp))
            })
        }
        RequestKind::JoinGroup(r) => {
            let client = (header.client_id.as_deref().unwrap_or("").to_string(), format!("/{}", az.host));
            Box::pin(async move { done(ResponseKind::JoinGroup(group::join_group(&b, r, version, client).await)) })
        }
        RequestKind::SyncGroup(r) => call!(SyncGroup, group::sync_group, r),
        RequestKind::Heartbeat(r) => call!(Heartbeat, group::heartbeat, r),
        RequestKind::LeaveGroup(r) => call!(LeaveGroup, group::leave_group, r),
        RequestKind::OffsetCommit(mut r) => {
            let denied = apis::offset_commit(&az, &mut r);
            if r.topics.is_empty() && !denied.is_empty() {
                return Ok(ready(done(ResponseKind::OffsetCommit(
                    OffsetCommitResponse::default().with_topics(denied),
                ))));
            }
            // Queued now, in the order the connection sent them; answered once durable.
            let committed = group::offset_commit(&b, r, version);
            Box::pin(async move {
                let mut resp = committed.await;
                resp.topics.extend(denied);
                done(ResponseKind::OffsetCommit(resp))
            })
        }
        RequestKind::OffsetFetch(r) => {
            let scope = apis::offset_fetch_scope(&r);
            Box::pin(async move {
                done(ResponseKind::OffsetFetch(apis::offset_fetch(
                    &az,
                    &scope,
                    group::offset_fetch(&b, r, version).await,
                )))
            })
        }
        RequestKind::ListGroups(r) => Box::pin(async move {
            done(ResponseKind::ListGroups(apis::list_groups(&az, group::list_groups(&b, r, version).await)))
        }),
        RequestKind::DescribeGroups(r) => Box::pin(async move {
            let with_ops = version >= 3 && r.include_authorized_operations;
            let resp = group::describe_groups(&b, r, version).await;
            done(ResponseKind::DescribeGroups(apis::describe_groups(&az, with_ops, resp)))
        }),
        RequestKind::DeleteGroups(mut r) => {
            let denied = apis::delete_groups(&az, &mut r);
            Box::pin(async move {
                let mut resp = group::delete_groups(&b, r, version).await;
                resp.results.extend(denied);
                done(ResponseKind::DeleteGroups(resp))
            })
        }
        RequestKind::AddPartitionsToTxn(r) => txn_call!(AddPartitionsToTxn, txn::add_partitions_to_txn, r),
        RequestKind::AddOffsetsToTxn(r) => txn_call!(AddOffsetsToTxn, txn::add_offsets_to_txn, r),
        RequestKind::EndTxn(r) => txn_call!(EndTxn, txn::end_txn, r),
        RequestKind::DescribeTransactions(r) => txn_call!(DescribeTransactions, txn::describe_transactions, r),
        RequestKind::ListTransactions(r) => txn_call!(ListTransactions, txn::list_transactions, r),
        RequestKind::DescribeProducers(r) => txn_call!(DescribeProducers, txn::describe_producers, r),
        RequestKind::TxnOffsetCommit(mut r) => {
            let denied = apis::txn_offset_commit(&az, &mut r);
            Box::pin(async move {
                let mut resp = group::txn_offset_commit(&b, r, version).await;
                resp.topics.extend(denied);
                done(ResponseKind::TxnOffsetCommit(resp))
            })
        }
        RequestKind::DescribeConfigs(mut r) => {
            let denied = apis::describe_configs(&az, &mut r);
            Box::pin(async move {
                let mut resp = admin::describe_configs(&b, r, version).await;
                resp.results.extend(denied);
                done(ResponseKind::DescribeConfigs(resp))
            })
        }
        RequestKind::IncrementalAlterConfigs(mut r) => {
            let denied = apis::incremental_alter_configs(&az, &mut r);
            Box::pin(async move {
                let mut resp = admin::apply_configs(&b, &az, r, version).await;
                resp.responses.extend(denied);
                done(ResponseKind::IncrementalAlterConfigs(resp))
            })
        }
        RequestKind::AlterConfigs(r) => {
            let (mut inc, refused) = admin::legacy_alter_configs(&b, r);
            let denied = apis::incremental_alter_configs(&az, &mut inc);
            Box::pin(async move {
                let mut resp = admin::apply_configs(&b, &az, inc, version).await;
                resp.responses.extend(denied);
                done(ResponseKind::AlterConfigs(admin::legacy_alter_configs_response(resp.responses, refused)))
            })
        }
        RequestKind::DeleteTopics(mut r) => {
            let denied = apis::delete_topics(&b, &az, &mut r);
            let mut q = mutations(5);
            Box::pin(async move {
                let mut resp = admin::delete_topics(&b, r, &mut q).await;
                resp.throttle_time_ms = q.finish(conn);
                for name in resp.responses.iter().filter(|t| t.error_code == 0).filter_map(|t| t.name.as_ref()) {
                    az.changed("delete_topic", name);
                }
                resp.responses.extend(denied);
                done(ResponseKind::DeleteTopics(resp))
            })
        }
        RequestKind::DeleteRecords(mut r) => {
            let denied = apis::delete_records(&az, &mut r);
            Box::pin(async move {
                let mut resp = admin::delete_records(&b, r, version).await;
                resp.topics.extend(denied);
                done(ResponseKind::DeleteRecords(resp))
            })
        }
        RequestKind::OffsetDelete(mut r) => {
            let denied = apis::offset_delete(&az, &mut r);
            Box::pin(async move {
                let resp = match denied {
                    Err(code) => OffsetDeleteResponse::default().with_error_code(code),
                    Ok(denied) => {
                        let mut resp = group::offset_delete(&b, r, version).await;
                        resp.topics.extend(denied);
                        resp
                    }
                };
                done(ResponseKind::OffsetDelete(resp))
            })
        }
        RequestKind::CreatePartitions(mut r) => {
            let denied = apis::create_partitions(&az, &mut r);
            let mut q = mutations(3);
            Box::pin(async move {
                let mut resp = admin::create_partitions(&b, r, &mut q).await;
                resp.throttle_time_ms = q.finish(conn);
                resp.results.extend(denied);
                done(ResponseKind::CreatePartitions(resp))
            })
        }
        RequestKind::DescribeCluster(r) => Box::pin(async move {
            // AuthHelper.computeDescribeClusterResponse: operations only with DESCRIBE on the cluster.
            let with_ops = r.include_cluster_authorized_operations;
            let mut resp = admin::describe_cluster(&b, r, listener).await;
            if with_ops {
                resp.cluster_authorized_operations =
                    if az.cluster(acl::DESCRIBE) { az.operations(acl::CLUSTER, acl::CLUSTER_NAME) } else { 0 };
            }
            done(ResponseKind::DescribeCluster(resp))
        }),
        RequestKind::CreateAcls(r) => {
            Box::pin(async move { done(ResponseKind::CreateAcls(apis::create_acls(&az, r).await)) })
        }
        RequestKind::DescribeAcls(r) => ready(done(ResponseKind::DescribeAcls(apis::describe_acls(&az, r)))),
        RequestKind::DeleteAcls(r) => {
            Box::pin(async move { done(ResponseKind::DeleteAcls(apis::delete_acls(&az, r).await)) })
        }
        RequestKind::AlterUserScramCredentials(r) => {
            Box::pin(async move { done(ResponseKind::AlterUserScramCredentials(apis::alter_scram(&az, r).await)) })
        }
        RequestKind::DescribeUserScramCredentials(r) => {
            ready(done(ResponseKind::DescribeUserScramCredentials(apis::describe_scram(&az, r))))
        }
        RequestKind::DescribeClientQuotas(r) => {
            // KafkaApis.handleDescribeClientQuotasRequest: DESCRIBE_CONFIGS on the cluster.
            let resp = if az.cluster(acl::DESCRIBE_CONFIGS) {
                az.sec.with_quotas(|q| quota::describe(q, &r))
            } else {
                DescribeClientQuotasResponse::default()
                    .with_error_message(None)
                    .with_error_code(auth::CLUSTER_AUTHORIZATION_FAILED)
            };
            ready(done(ResponseKind::DescribeClientQuotas(resp)))
        }
        RequestKind::AlterClientQuotas(r) => Box::pin(async move {
            // KafkaApis.handleAlterClientQuotasRequest: ALTER_CONFIGS on the cluster.
            let (mut entries, ops) = quota::alter(&r);
            let fail = |entries: &mut Vec<_>, code: i16, msg: String| {
                for e in entries.iter_mut().filter(|e: &&mut alter_client_quotas_response::EntryData| e.error_code == 0)
                {
                    e.error_code = code;
                    e.error_message = Some(StrBytes::from_string(msg.clone()));
                }
            };
            let level = b.cluster.as_ref().map_or(Ok(()), |c| c.meta().check_quota_ops(&ops));
            if !az.cluster(acl::ALTER_CONFIGS) {
                fail(&mut entries, auth::CLUSTER_AUTHORIZATION_FAILED, "Cluster authorization failed.".into());
            } else if let Err((code, msg)) = level {
                fail(&mut entries, code, msg);
            } else if !r.validate_only
                && let Err(e) = az.sec.alter_quotas(ops).await
            {
                fail(&mut entries, UNKNOWN_SERVER_ERROR, e.to_string());
            }
            if !r.validate_only && az.sec.audit.get().is_some() {
                for (entry, result) in r.entries.iter().zip(&entries) {
                    if result.error_code == 0 && !entry.ops.is_empty() {
                        let target = entry
                            .entity
                            .iter()
                            .map(|e| format!("{}={}", e.entity_type, e.entity_name.as_deref().unwrap_or("<default>")))
                            .collect::<Vec<_>>()
                            .join(",");
                        az.changed("alter_quota", &target);
                    }
                }
            }
            done(ResponseKind::AlterClientQuotas(AlterClientQuotasResponse::default().with_entries(entries)))
        }),
        RequestKind::AlterPartitionReassignments(r) => Box::pin(async move {
            done(ResponseKind::AlterPartitionReassignments(cluster::apis::alter_reassignments(&b, &az, r).await))
        }),
        RequestKind::ListPartitionReassignments(r) => {
            ready(done(ResponseKind::ListPartitionReassignments(cluster::apis::list_reassignments(&b, &az, r))))
        }
        RequestKind::ElectLeaders(r) => Box::pin(async move {
            done(ResponseKind::ElectLeaders(cluster::apis::elect_leaders(&b, &az, r, version).await))
        }),
        RequestKind::AddRaftVoter(r) => {
            Box::pin(async move { done(ResponseKind::AddRaftVoter(cluster::apis::add_raft_voter(&b, &az, r).await)) })
        }
        RequestKind::RemoveRaftVoter(r) => {
            Box::pin(
                async move { done(ResponseKind::RemoveRaftVoter(cluster::apis::remove_raft_voter(&b, &az, r).await)) },
            )
        }
        RequestKind::DescribeQuorum(_) => {
            Box::pin(async move { done(ResponseKind::DescribeQuorum(cluster::apis::describe_quorum(&b, &az).await)) })
        }
        RequestKind::OffsetForLeaderEpoch(r) => {
            ready(done(ResponseKind::OffsetForLeaderEpoch(cluster::apis::offset_for_leader_epoch(&b, &az, r))))
        }
        RequestKind::AlterReplicaLogDirs(r) => {
            ready(done(ResponseKind::AlterReplicaLogDirs(cluster::apis::alter_replica_log_dirs(&b, &az, r))))
        }
        RequestKind::DescribeLogDirs(r) => {
            ready(done(ResponseKind::DescribeLogDirs(cluster::apis::describe_log_dirs(&b, &az, r))))
        }
        RequestKind::DescribeTopicPartitions(r) => {
            let resp = cluster::apis::describe_topic_partitions(&b, &az, r).unwrap_or_else(|(code, msg)| {
                tracing::debug!("DescribeTopicPartitions: {code} {msg}");
                DescribeTopicPartitionsResponse::default()
            });
            ready(done(ResponseKind::DescribeTopicPartitions(resp)))
        }
        RequestKind::CreateDelegationToken(r) => {
            let allowed = sess.token_requests_allowed();
            Box::pin(
                async move { done(ResponseKind::CreateDelegationToken(auth::token::create(&az, r, allowed).await)) },
            )
        }
        RequestKind::RenewDelegationToken(r) => {
            let allowed = sess.token_requests_allowed();
            Box::pin(async move { done(ResponseKind::RenewDelegationToken(auth::token::renew(&az, r, allowed).await)) })
        }
        RequestKind::ExpireDelegationToken(r) => {
            let allowed = sess.token_requests_allowed();
            Box::pin(
                async move { done(ResponseKind::ExpireDelegationToken(auth::token::expire(&az, r, allowed).await)) },
            )
        }
        RequestKind::DescribeDelegationToken(r) => {
            let resp = auth::token::describe(&az, &r, sess.token_requests_allowed(), version);
            ready(done(ResponseKind::DescribeDelegationToken(resp)))
        }
        // Only reached on listeners without SASL (SASL listeners answer these in `sasl`), as Kafka.
        RequestKind::SaslHandshake(_) => ready(done(ResponseKind::SaslHandshake(
            SaslHandshakeResponse::default().with_error_code(auth::ILLEGAL_SASL_STATE),
        ))),
        RequestKind::SaslAuthenticate(_) => ready(done(ResponseKind::SaslAuthenticate(
            SaslAuthenticateResponse::default()
                .with_error_code(auth::ILLEGAL_SASL_STATE)
                .with_error_message(Some(StrBytes::from_static_str("SASL is not enabled on this listener"))),
        ))),
        r @ (RequestKind::ShareGroupHeartbeat(_)
        | RequestKind::ShareGroupDescribe(_)
        | RequestKind::ShareFetch(_)
        | RequestKind::ShareAcknowledge(_)
        | RequestKind::DescribeShareGroupOffsets(_)
        | RequestKind::AlterShareGroupOffsets(_)
        | RequestKind::DeleteShareGroupOffsets(_)) => {
            let client = header.client_id.map(|c| c.to_string()).unwrap_or_default();
            Box::pin(async move {
                let resp = share::handle(&b, r, &az, conn, client, listener).await.expect("invariant: a share API");
                done(resp)
            })
        }
        _ => bail!("no handler for {api:?}"),
    })
}

#[derive(Default)]
pub(crate) struct Frame {
    bytes: BytesMut,
    /// File ranges sent with sendfile, each after the first `.0` bytes of `bytes`.
    files: Vec<(usize, data::FileRange)>,
    guarded: Option<Box<GuardedReply>>,
}

/// A connection's write half. Plaintext TCP can also send file ranges with sendfile.
pub(crate) trait Sink: AsyncWrite + Unpin + Send + 'static {
    fn tcp(&self) -> Option<&tokio::net::TcpStream> {
        None
    }
}

impl Sink for tokio::net::tcp::OwnedWriteHalf {
    fn tcp(&self) -> Option<&tokio::net::TcpStream> {
        Some(self.as_ref())
    }
}

impl<T: AsyncWrite + Send + 'static> Sink for tokio::io::WriteHalf<T> {}
impl Sink for tokio::io::Sink {}
#[cfg(test)]
impl Sink for tokio::io::DuplexStream {}

/// Sends `range` from its file with sendfile (Kafka's PlaintextTransportLayer.transferFrom).
#[cfg(target_os = "linux")]
async fn send_file(sock: &tokio::net::TcpStream, range: &data::FileRange) -> Result<()> {
    use std::os::fd::AsRawFd;
    let (mut off, end) = (range.pos as libc::off_t, (range.pos + range.len as u64) as libc::off_t);
    while off < end {
        sock.writable().await?;
        let sent = sock.try_io(tokio::io::Interest::WRITABLE, || {
            // SAFETY: both fds are open for the call (`sock` and `range.file` are borrowed), and
            // sendfile only reads the file and advances `off`.
            let n = unsafe { libc::sendfile(sock.as_raw_fd(), range.file.as_raw_fd(), &mut off, (end - off) as usize) };
            if n < 0 { Err(std::io::Error::last_os_error()) } else { Ok(n) }
        });
        match sent {
            // The file ends before the range: it was cut while this frame was going out. Its length
            // is on the wire already, so drop the connection (as Kafka's FileRecords.writeTo throws).
            Ok(0) => bail!("segment file truncated during a zero-copy fetch"),
            Ok(_) => {}
            Err(e) if matches!(e.kind(), std::io::ErrorKind::WouldBlock | std::io::ErrorKind::Interrupted) => {}
            Err(e) => return Err(e.into()),
        }
    }
    Ok(())
}

/// Never called: `zero_copy` is off outside Linux.
#[cfg(not(target_os = "linux"))]
async fn send_file(_: &tokio::net::TcpStream, _: &data::FileRange) -> Result<()> {
    anyhow::bail!("zero-copy fetch needs Linux")
}

/// Encode buffer that turns the stand-ins for file ranges (`data::zero_copy_slot`) into file
/// parts of the frame instead of copying them.
struct Spliced<'a> {
    out: BytesMut,
    ranges: &'a [data::FileRange],
    files: Vec<(usize, data::FileRange)>,
    /// Bytes of the frame in `files`.
    spliced: usize,
}

// SAFETY: every method but put_slice delegates to the BytesMut; put_slice either delegates or
// writes nothing to it.
unsafe impl BufMut for Spliced<'_> {
    fn remaining_mut(&self) -> usize {
        self.out.remaining_mut()
    }

    unsafe fn advance_mut(&mut self, n: usize) {
        // SAFETY: the caller's guarantee for `n` is passed on unchanged.
        unsafe { self.out.advance_mut(n) }
    }

    fn chunk_mut(&mut self) -> &mut bytes::buf::UninitSlice {
        self.out.chunk_mut()
    }

    fn put_slice(&mut self, src: &[u8]) {
        match data::zero_copy_slot(src) {
            Some(slot) => {
                self.files.push((self.out.len(), self.ranges[slot].clone()));
                self.spliced += src.len();
            }
            None => self.out.put_slice(src),
        }
    }
}

// Messages never seek back across records (only compression codecs use gaps), so offsets map to
// `out` by taking off what went to `files`.
impl kafka_protocol::protocol::buf::ByteBufMut for Spliced<'_> {
    fn offset(&self) -> usize {
        self.spliced + self.out.len()
    }

    fn seek(&mut self, offset: usize) {
        self.out.resize(offset - self.spliced, 0);
    }

    fn range(&mut self, r: std::ops::Range<usize>) -> &mut [u8] {
        &mut self.out[r.start - self.spliced..r.end - self.spliced]
    }
}

struct GuardedReply {
    generation: u64,
    correlation_id: i32,
    header_version: i16,
    version: i16,
    response: ResponseKind,
}

impl Frame {
    fn recheck(&mut self, b: &Broker, written: usize) -> Result<()> {
        let (Some(g), Some(c)) = (&self.guarded, &b.cluster) else { return Ok(()) };
        if c.valid_lease(g.generation) {
            return Ok(());
        }
        let mut g = self.guarded.take().expect("invariant: checked above");
        // S3 topics have no leader to lose: their answers stand (data/s3.rs).
        refuse_successes(&mut g.response, |name, p| {
            if b.store.is_s3_topic(name) {
                return false;
            }
            let epoch = b.store.replica_role(name, p).map_or(-1, |(_, e)| e);
            c.refused(name, p, epoch);
            true
        });
        // A partial Kafka frame can't be replaced. Disconnect so the client retries.
        anyhow::ensure!(written == 0, "lease expired during response write");
        *self = encode(g.correlation_id, g.header_version, g.response, g.version, None)?;
        Ok(())
    }

    pub(crate) fn forwarded(mut self, b: &Broker) -> Result<Vec<u8>> {
        self.recheck(b, 0)?;
        let mut out = Vec::with_capacity(self.bytes.len());
        let mut at = 0;
        for (upto, range) in &self.files {
            out.extend_from_slice(&self.bytes[at..*upto]);
            out.extend(range.read()?);
            at = *upto;
        }
        out.extend_from_slice(&self.bytes[at..]);
        Ok(out)
    }

    async fn write(mut self, b: &Broker, wr: &mut impl Sink) -> Result<()> {
        if self.guarded.is_none() && self.files.is_empty() {
            wr.write_all(&self.bytes).await?;
            return Ok(());
        }
        self.recheck(b, 0)?; // an expired lease replaces the whole frame, file ranges too
        let files = std::mem::take(&mut self.files);
        // From here a recheck can only fail: the bytes must stay in step with `files`.
        let (mut at, mut written) = (0, usize::from(!files.is_empty()));
        for (upto, range) in &files {
            self.write_bytes(b, wr, at, Some(*upto), &mut written).await?;
            self.recheck(b, written)?;
            match wr.tcp() {
                Some(sock) => send_file(sock, range).await?,
                None => wr.write_all(&range.read()?).await?,
            }
            (at, written) = (*upto, written + range.len);
        }
        self.write_bytes(b, wr, at, None, &mut written).await
    }

    /// Writes `bytes[at..end]` (to the end of the frame, which a recheck may replace, if None);
    /// `written` is 0 until anything of the frame went out.
    async fn write_bytes(
        &mut self,
        b: &Broker,
        wr: &mut impl Sink,
        mut at: usize,
        end: Option<usize>,
        written: &mut usize,
    ) -> Result<()> {
        // Recheck after encoding, quota waits and every wake from socket backpressure.
        // Limit: userspace cannot atomically check time and enter the kernel. A pause
        // after this check can delay an already linearized reply, as can TCP itself.
        std::future::poll_fn(|cx| {
            while at < end.unwrap_or(self.bytes.len()) {
                self.recheck(b, *written)?;
                let end = end.unwrap_or(self.bytes.len());
                let n = std::task::ready!(Pin::new(&mut *wr).poll_write(cx, &self.bytes[at..end]))?;
                if n == 0 {
                    return std::task::Poll::Ready(Err(anyhow::anyhow!("short Kafka response write")));
                }
                at += n;
                *written += n;
            }
            std::task::Poll::Ready(Ok(()))
        })
        .await
    }
}

/// Kafka NotLeaderOrFollowerException extends InvalidMetadataException (retriable).
/// Preserve authorization and validation failures, strip all data from former successes.
fn refuse_successes(response: &mut ResponseKind, mut refused: impl FnMut(&str, i32) -> bool) {
    let code = data::NOT_LEADER_OR_FOLLOWER;
    match response {
        ResponseKind::Fetch(r) => {
            for t in &mut r.responses {
                for p in t.partitions.iter_mut().filter(|p| p.error_code == 0) {
                    if !refused(&t.topic, p.partition_index) {
                        continue;
                    }
                    *p = fetch_response::PartitionData::default()
                        .with_partition_index(p.partition_index)
                        .with_error_code(code)
                        .with_high_watermark(-1)
                        .with_records(None)
                        .with_aborted_transactions(None);
                }
            }
        }
        ResponseKind::ListOffsets(r) => {
            for t in &mut r.topics {
                for p in t.partitions.iter_mut().filter(|p| p.error_code == 0) {
                    if !refused(&t.name, p.partition_index) {
                        continue;
                    }
                    *p = list_offsets_response::ListOffsetsPartitionResponse::default()
                        .with_partition_index(p.partition_index)
                        .with_error_code(code)
                        .with_timestamp(-1)
                        .with_offset(-1);
                }
            }
        }
        ResponseKind::Produce(r) => {
            for t in &mut r.responses {
                for p in t.partition_responses.iter_mut().filter(|p| p.error_code == 0) {
                    if !refused(&t.name, p.index) {
                        continue;
                    }
                    *p = produce_response::PartitionProduceResponse::default()
                        .with_index(p.index)
                        .with_error_code(code)
                        .with_base_offset(-1);
                }
            }
        }
        _ => {}
    }
}

fn encode(
    correlation_id: i32,
    header_version: i16,
    resp: ResponseKind,
    version: i16,
    generation: Option<u64>,
) -> Result<Frame> {
    encode_with(correlation_id, header_version, resp, version, generation, &[])
}

/// `encode` of a response whose records may stand for file `ranges` (`data::fetch_with`).
fn encode_with(
    correlation_id: i32,
    header_version: i16,
    resp: ResponseKind,
    version: i16,
    generation: Option<u64>,
    ranges: &[data::FileRange],
) -> Result<Frame> {
    // A fetch response is mostly record bytes: size the buffer once, not by doubling (each
    // doubling copied everything so far; that was most of encode's memcpy in a fetch profile).
    let body = match &resp {
        ResponseKind::Fetch(r) => r.compute_size(version).unwrap_or(0),
        _ => 0,
    };
    let in_files: usize = ranges.iter().map(|r| r.len).sum();
    let out = BytesMut::with_capacity(64 + body.saturating_sub(in_files));
    let mut out = Spliced { out, ranges, files: vec![], spliced: 0 };
    out.put_i32(0); // length placeholder
    ResponseHeader::default().with_correlation_id(correlation_id).encode(&mut out, header_version)?;
    match &resp {
        ResponseKind::Fetch(r) => r.encode(&mut out, version)?, // the only one with file ranges
        _ => resp.encode(&mut out.out, version)?,
    }
    let Spliced { mut out, files, spliced, .. } = out;
    let len = (out.len() + spliced - 4) as i32;
    out[..4].copy_from_slice(&len.to_be_bytes());
    let guarded = generation.map(|generation| {
        // Keep only what we need to build the error response. Don't pin a second
        // copy of every batch while a slow client drains the encoded frame.
        let mut resp = resp;
        if let ResponseKind::Fetch(r) = &mut resp {
            for p in r.responses.iter_mut().flat_map(|t| &mut t.partitions) {
                p.records = None;
                p.aborted_transactions = None;
            }
        }
        Box::new(GuardedReply { generation, correlation_id, header_version, version, response: resp })
    });
    Ok(Frame { bytes: out, files, guarded })
}

/// Streams groups (KIP-1071) are offered once every node of a cluster serves them (metadata
/// level 10), as Kafka offers them once `streams.version` is finalized.
pub(crate) fn streams_groups(b: &Broker) -> bool {
    b.cluster.as_ref().is_none_or(|c| c.streams_groups())
}

fn api_versions(streams: bool) -> Vec<ApiVersion> {
    supported()
        .filter(|(k, ..)| streams || !group::STREAMS_APIS.contains(k))
        .map(|(k, min, max)| {
            ApiVersion::default().with_api_key(*k as i16).with_min_version(*min).with_max_version(*max)
        })
        .collect()
}

/// ApiVersions with the feature levels (v3+ tagged fields, KIP-584): `transaction.version`
/// (KIP-890: supported 0-2, finalized at `txn::TRANSACTION_VERSION`; clients use transactions V2
/// when it is 2), `group.version` 1, which says the consumer group protocol (KIP-848) is on,
/// as a Kafka 4.x cluster with it enabled reports. `streams.version` 1 (streams groups) is
/// finalized once `streams_groups`.
/// Below v4, supported features whose min version is 0 are left out: Java clients before 3.9
/// refuse a 0 minimum and drop the connection (Kafka: ApiVersionsResponse
/// maybeFilterSupportedFeatureKeys, KAFKA-17492).
fn api_versions_response(b: &Broker, version: i16) -> ApiVersionsResponse {
    let streams = streams_groups(b);
    let (tv, gv) = (txn::TRANSACTION_VERSION.load(Relaxed), group::GROUP_VERSION);
    let (txn_name, group_name) =
        (StrBytes::from_static_str("transaction.version"), StrBytes::from_static_str("group.version"));
    let (share_name, sv) = (StrBytes::from_static_str(share::FEATURE.0), share::FEATURE.1);
    let (streams_name, stv) = (StrBytes::from_static_str(group::STREAMS_FEATURE.0), group::STREAMS_FEATURE.1);
    let mut finalized = vec![
        FinalizedFeatureKey::default()
            .with_name(txn_name.clone())
            .with_min_version_level(tv)
            .with_max_version_level(tv),
        FinalizedFeatureKey::default()
            .with_name(group_name.clone())
            .with_min_version_level(gv)
            .with_max_version_level(gv),
        FinalizedFeatureKey::default()
            .with_name(share_name.clone())
            .with_min_version_level(sv)
            .with_max_version_level(sv),
    ];
    if streams {
        finalized.push(
            FinalizedFeatureKey::default()
                .with_name(streams_name.clone())
                .with_min_version_level(stv)
                .with_max_version_level(stv),
        );
    }
    ApiVersionsResponse::default()
        .with_api_keys(api_versions(streams))
        .with_supported_features(
            [
                SupportedFeatureKey::default().with_name(txn_name).with_min_version(0).with_max_version(2),
                SupportedFeatureKey::default().with_name(group_name).with_min_version(0).with_max_version(gv),
                SupportedFeatureKey::default().with_name(share_name).with_min_version(0).with_max_version(sv),
                SupportedFeatureKey::default().with_name(streams_name).with_min_version(0).with_max_version(stv),
            ]
            .into_iter()
            .filter(|f| version >= 4 || f.min_version > 0)
            .collect(),
        )
        // Kafka: the metadata offset; here 1, and 2 once streams.version is finalized, the only
        // feature that changes at runtime
        .with_finalized_features_epoch(1 + streams as i64)
        .with_finalized_features(finalized)
}

fn topic_metadata(b: &Broker, t: &data::TopicInfo, cm: Option<&cluster::Meta>) -> MetadataResponseTopic {
    let me = BrokerId(b.node_id);
    let partitions = match cm.and_then(|m| Some((m, m.topics.get(&t.name)?))) {
        // A cluster: leaders, epochs, replicas and ISRs from the replicated metadata.
        Some((m, ct)) => ct
            .parts
            .iter()
            .enumerate()
            .map(|(i, p)| {
                let ids = |v: &[i32]| v.iter().map(|r| BrokerId(*r)).collect::<Vec<_>>();
                if let Some((leader, live)) = m.s3_view(&t.name, i as i32, None) {
                    return MetadataResponsePartition::default()
                        .with_error_code(if leader == cluster::NO_LEADER { LEADER_NOT_AVAILABLE } else { 0 })
                        .with_partition_index(i as i32)
                        .with_leader_id(BrokerId(leader))
                        .with_replica_nodes(ids(&live))
                        .with_isr_nodes(ids(&live));
                }
                let offline: Vec<i32> = p
                    .replicas
                    .iter()
                    .copied()
                    .filter(|r| m.brokers.get(r).is_none_or(|b| b.fenced) || p.offline.contains(r))
                    .collect();
                MetadataResponsePartition::default()
                    .with_error_code(if p.leader == cluster::NO_LEADER { LEADER_NOT_AVAILABLE } else { 0 })
                    .with_partition_index(i as i32)
                    .with_leader_id(BrokerId(p.leader))
                    .with_leader_epoch(p.leader_epoch)
                    .with_replica_nodes(ids(&p.replicas))
                    .with_isr_nodes(ids(&p.isr))
                    .with_offline_replicas(ids(&offline))
            })
            .collect(),
        None => (0..t.partitions)
            .map(|p| {
                MetadataResponsePartition::default()
                    .with_partition_index(p)
                    .with_leader_id(me)
                    .with_replica_nodes(vec![me])
                    .with_isr_nodes(vec![me])
            })
            .collect(),
    };
    MetadataResponseTopic::default()
        .with_name(Some(TopicName(StrBytes::from_string(t.name.clone()))))
        .with_topic_id(t.id)
        .with_is_internal(internal_topic(b, &t.name))
        .with_partitions(partitions)
}

/// Kafka's Topic.isInternal: the coordinator topics, which `kafka-topics.sh --exclude-internal`
/// hides and Admin.listTopics leaves out unless asked; also the audit topic when enabled.
pub fn internal_topic(b: &Broker, name: &str) -> bool {
    name == cluster::OFFSETS_TOPIC || name == txn::TXN_TOPIC || b.store.is_audit_topic(name)
}

/// Topics of the in-broker CDC removed in 0.6. vayu-connect imports a connector's position from
/// them once, so clients can read them but not write or delete them.
pub const CDC_CONNECTORS: &str = "__vayu_cdc_connectors";
pub const CDC_STATE: &str = "__vayu_cdc_state";

pub fn old_cdc_topic(name: &str) -> bool {
    name == CDC_CONNECTORS || name == CDC_STATE
}

/// Internal topics (offsets, transactions, schedules, schemas) rely on fsync before
/// every ack: refuse a `flush.messages` above 1 for them.
pub fn flush_refused(b: &Broker, name: &str, flush_messages: Option<&str>) -> Option<String> {
    let internal = internal_topic(b, name) || name.starts_with('_') || crate::schedule::internal_topic(name);
    (internal && flush_messages.is_some_and(|v| v.trim() != "1"))
        .then(|| format!("{name} is internal and always fsyncs before acking (flush.messages=1)"))
}

/// Authorization as KafkaApis.handleTopicMetadataRequest: topics the client may not DESCRIBE are
/// hidden from "all topics" and answered TOPIC_AUTHORIZATION_FAILED (without checking existence)
/// when named; auto-creation needs CREATE on the cluster or the topic.
impl Broker {
    /// A topic as clients see it: from the cluster metadata in a cluster, else from the store.
    pub fn topic_info(&self, name: &str) -> Option<data::TopicInfo> {
        match &self.cluster {
            Some(c) => c.meta().topics.get(name).map(|t| data::TopicInfo {
                name: name.to_string(),
                id: t.id,
                partitions: t.parts.len() as i32,
            }),
            None => self.store.topic(name),
        }
    }

    /// Every topic clients can see, sorted by name.
    pub fn topic_infos(&self) -> Vec<data::TopicInfo> {
        match &self.cluster {
            Some(c) => c
                .meta()
                .topics
                .iter()
                .map(|(n, t)| data::TopicInfo { name: n.clone(), id: t.id, partitions: t.parts.len() as i32 })
                .collect(),
            None => self.store.topics(),
        }
    }

    /// Listener `i`'s name and the endpoint this node advertises on it.
    pub fn advertised(&self, i: usize) -> (&str, &str, i32) {
        match self.listeners.get(i) {
            Some(l) => (&l.name, &l.host, l.port),
            None => ("PLAINTEXT", &self.host, self.port),
        }
    }

    /// This node's client endpoints as Kafka's `advertised.listeners` writes them.
    pub fn advertised_listeners(&self) -> String {
        format_endpoints((0..self.listeners.len().max(1)).map(|i| self.advertised(i)))
    }

    /// The brokers clients of listener `i` can reach, (id, host, port), as Kafka's
    /// MetadataCache.getAliveBrokerNodes(listenerName) (`Cluster::endpoints`).
    pub fn brokers(&self, i: usize) -> Vec<(i32, String, i32)> {
        let (name, host, port) = self.advertised(i);
        let me = (self.node_id, host.to_string(), port);
        let Some(c) = &self.cluster else { return vec![me] };
        let mut out: Vec<_> = c.endpoints(name).into_iter().filter(|b| b.0 != self.node_id).collect();
        out.push(me);
        out.sort();
        out
    }

    /// Broker `node`'s endpoint for listener `i`'s clients, if it is live and has one.
    pub fn endpoint(&self, node: i32, i: usize) -> Option<(String, i32)> {
        self.brokers(i).into_iter().find(|b| b.0 == node).map(|(_, h, p)| (h, p))
    }

    /// Each broker's rack (`--broker-rack`), as Metadata and DescribeCluster report them.
    pub fn racks(&self) -> std::collections::HashMap<i32, String> {
        self.cluster.as_ref().map(|c| c.racks()).unwrap_or_default()
    }

    /// The controller's id (this node on a single node, -1 while a cluster has none).
    pub fn controller_id(&self) -> i32 {
        self.cluster.as_ref().map_or(self.node_id, |c| c.controller().unwrap_or(-1))
    }
}

/// Kafka error COORDINATOR_NOT_AVAILABLE.
const COORDINATOR_NOT_AVAILABLE: i16 = 15;

/// Kafka error UNKNOWN_TOPIC_ID.
const UNKNOWN_TOPIC_ID: i16 = 100;

async fn metadata(b: &Broker, req: MetadataRequest, az: &auth::Authz, listener: usize) -> MetadataResponse {
    let denied = |name: String| {
        MetadataResponseTopic::default()
            .with_name(Some(TopicName(StrBytes::from_string(name))))
            .with_error_code(auth::TOPIC_AUTHORIZATION_FAILED)
    };
    let (topic_ops, cluster_ops) = (req.include_topic_authorized_operations, req.include_cluster_authorized_operations);
    let mut topics = vec![];
    match req.topics {
        None => {
            let cm = b.cluster.as_ref().map(|c| c.meta());
            for t in b.topic_infos().iter().filter(|t| az.topic(acl::DESCRIBE, &t.name)) {
                topics.push(topic_metadata(b, t, cm.as_ref()));
            }
        }
        Some(wanted) => {
            // v12+: topics asked by id (KafkaApis.getTopicMetadata), e.g. by KIP-848 consumers
            // resolving the topic ids of their assignment. Never auto-created.
            let by_id = |t: &kafka_protocol::messages::metadata_request::MetadataRequestTopic| {
                t.name.as_ref().is_none_or(|n| n.is_empty()) && !t.topic_id.is_nil()
            };
            let ids: Vec<_> = wanted.iter().filter(|t| by_id(t)).map(|t| t.topic_id).collect();
            if !ids.is_empty() {
                let (infos, cm) = (b.topic_infos(), b.cluster.as_ref().map(|c| c.meta()));
                for id in ids {
                    let error =
                        |code| MetadataResponseTopic::default().with_name(None).with_topic_id(id).with_error_code(code);
                    topics.push(match infos.iter().find(|t| t.id == id) {
                        None => error(UNKNOWN_TOPIC_ID),
                        Some(t) if !az.topic(acl::DESCRIBE, &t.name) => error(auth::TOPIC_AUTHORIZATION_FAILED),
                        Some(t) => topic_metadata(b, t, cm.as_ref()),
                    });
                }
            }
            for name in wanted.into_iter().filter(|t| !by_id(t)).filter_map(|t| t.name) {
                let name = name.0.to_string();
                if !az.topic(acl::DESCRIBE, &name) {
                    topics.push(denied(name));
                    continue;
                }
                if b.topic_info(&name).is_none() && data::validate_topic_name(&name).is_err() {
                    // KafkaApis.getTopicMetadata: an unknown topic with an illegal name.
                    topics.push(
                        MetadataResponseTopic::default()
                            .with_name(Some(TopicName(StrBytes::from_string(name))))
                            .with_error_code(INVALID_TOPIC_EXCEPTION),
                    );
                    continue;
                }
                if b.topic_info(&name).is_none() && req.allow_auto_topic_creation {
                    if !az.cluster(acl::CREATE) && !az.topic(acl::CREATE, &name) {
                        topics.push(denied(name));
                        continue;
                    }
                    let res = match &b.cluster {
                        Some(c) => c
                            .create_topic(&name, b.default_partitions, -1, Default::default())
                            .await
                            .map_err(|(code, m)| anyhow::anyhow!("{code} {m}")),
                        None => b.store.create_topic(&name, b.default_partitions).map(drop),
                    };
                    if let Err(e) = res {
                        tracing::warn!("auto-create {name}: {e:#}");
                    } else {
                        az.changed("create_topic", &name);
                    }
                }
                let cm = b.cluster.as_ref().map(|c| c.meta());
                topics.push(match b.topic_info(&name) {
                    Some(t) => topic_metadata(b, &t, cm.as_ref()),
                    None => MetadataResponseTopic::default()
                        .with_name(Some(TopicName(StrBytes::from_string(name))))
                        .with_error_code(UNKNOWN_TOPIC_OR_PARTITION),
                });
            }
        }
    }
    let racks = b.racks();
    let brokers = b.brokers(listener);
    // KRaftMetadataCache.partitionMetadata: a leader with no endpoint on this listener is no
    // leader for its clients (LEADER_NOT_AVAILABLE).
    for p in topics.iter_mut().flat_map(|t| t.partitions.iter_mut()) {
        if p.leader_id.0 != cluster::NO_LEADER && !brokers.iter().any(|b| b.0 == p.leader_id.0) {
            p.leader_id = BrokerId(cluster::NO_LEADER);
            p.error_code = LEADER_NOT_AVAILABLE;
        }
    }
    let brokers = brokers
        .into_iter()
        .map(|(id, host, port)| {
            MetadataResponseBroker::default()
                .with_node_id(BrokerId(id))
                .with_host(StrBytes::from_string(host))
                .with_port(port)
                .with_rack(racks.get(&id).cloned().map(StrBytes::from_string))
        })
        .collect();
    // KafkaApis.handleTopicMetadataRequest (v8+): authorized operations of the topics it
    // describes (not of those it refuses), and of the cluster (v8-10) with DESCRIBE on it.
    if topic_ops {
        for t in
            topics.iter_mut().filter(|t| ![auth::TOPIC_AUTHORIZATION_FAILED, UNKNOWN_TOPIC_ID].contains(&t.error_code))
        {
            if let Some(name) = &t.name {
                t.topic_authorized_operations = az.operations(acl::TOPIC, name);
            }
        }
    }
    let cluster_authorized_operations = match cluster_ops {
        false => i32::MIN,
        true if az.cluster(acl::DESCRIBE) => az.operations(acl::CLUSTER, acl::CLUSTER_NAME),
        true => 0,
    };
    MetadataResponse::default()
        .with_brokers(brokers)
        .with_cluster_id(Some(StrBytes::from_static_str("vayumq")))
        .with_controller_id(BrokerId(b.controller_id()))
        .with_cluster_authorized_operations(cluster_authorized_operations)
        .with_topics(topics)
}

pub(crate) async fn create_topics(
    b: &Broker,
    req: CreateTopicsRequest,
    q: &mut quota::Mutations,
) -> CreateTopicsResponse {
    const INVALID_CONFIG: i16 = 40;
    const POLICY_VIOLATION: i16 = 44;
    // Whole request is rejected when its total partition count is too high (Kafka
    // ReplicationControlManager.validateTotalNumberOfPartitions).
    let total: i64 = req
        .topics
        .iter()
        .map(|t| if t.num_partitions == -1 { b.default_partitions as i64 } else { t.num_partitions.max(0) as i64 })
        .sum();
    if total > data::MAX_PARTITIONS_PER_REQUEST as i64 {
        let topics = req
            .topics
            .into_iter()
            .map(|t| {
                CreatableTopicResult::default()
                    .with_name(t.name)
                    .with_error_code(POLICY_VIOLATION)
                    .with_error_message(Some(StrBytes::from_static_str("Too many partitions in request.")))
            })
            .collect();
        return CreateTopicsResponse::default().with_topics(topics);
    }
    // ControllerApis.createTopics: a name given twice fails every copy of it.
    let mut seen = std::collections::HashMap::new();
    for t in &req.topics {
        *seen.entry(t.name.0.to_string()).or_insert(0) += 1;
    }
    // A cluster checks against the replicated metadata and the live brokers.
    let cm = b.cluster.as_ref().map(|c| c.meta());
    let exists = |n: &str| cm.as_ref().map_or_else(|| b.store.topic(n).is_some(), |m| m.topics.contains_key(n));
    let collides = |n: &str| match &cm {
        Some(m) => data::colliding_name(m.topics.keys(), n),
        None => b.store.colliding_topic(n),
    };
    let live = cm.as_ref().map_or(1, |m| m.eligible().len() as i16);
    let default_rf = b.cluster.as_ref().map_or(1, |c| (c.default_rf as i16).min(live.max(1)));
    let mut topics = vec![];
    for t in req.topics {
        {
            let name = t.name.0.to_string();
            // Each partition's replicas, when the client chose them (then they give the counts).
            let manual = (!t.assignments.is_empty()).then(|| manual_assignment(&t, cm.as_ref(), b.node_id));
            let assignment = manual.clone().and_then(Result::ok).unwrap_or_default();
            let n = match assignment.len() {
                0 if t.num_partitions == -1 => b.default_partitions,
                0 => t.num_partitions,
                len => len as i32,
            };
            // A null value means "use the default", as in Kafka.
            let configs: Vec<(String, String)> =
                t.configs.iter().filter_map(|c| Some((c.name.to_string(), c.value.as_ref()?.to_string()))).collect();
            let bad_config = configs
                .iter()
                .find_map(|(k, v)| data::validate_config(k, v).err())
                .or_else(|| data::check_new_topic_configs(&configs).err())
                .or_else(|| crate::ext::check_topic_change(&name, None, &configs.iter().cloned().collect()).err())
                .or_else(|| b.store.remote_refused(configs.iter().map(|(k, v)| (k.as_str(), v.as_str()))));
            // Same checks and order as ReplicationControlManager.createTopic, so validate_only
            // answers exactly what a real create would.
            let (code, message) = if seen[&name] > 1 {
                (INVALID_REQUEST, Some("Duplicate topic name.".to_string()))
            } else if let Err(e) = data::validate_topic_name(&name) {
                (INVALID_TOPIC_EXCEPTION, Some(e))
            } else if exists(&name) {
                (TOPIC_ALREADY_EXISTS, Some(format!("Topic '{name}' already exists.")))
            } else if let Some(other) = collides(&name) {
                (INVALID_TOPIC_EXCEPTION, Some(format!("Topic '{name}' collides with existing topic: {other}")))
            } else if let Some(Err((code, msg))) = manual {
                (code, Some(msg))
            } else if assignment.is_empty() && n < 1 {
                (INVALID_PARTITIONS, Some("Number of partitions was set to an invalid non-positive value.".to_string()))
            } else if assignment.is_empty() && (t.replication_factor == 0 || t.replication_factor < -1) {
                (
                    INVALID_REPLICATION_FACTOR,
                    Some("Replication factor must be larger than 0, or -1 to use the default value.".to_string()),
                )
            } else if assignment.is_empty() && t.replication_factor > live {
                let msg = format!(
                    "Unable to replicate the partition {} time(s): The target replication factor of {} cannot be reached because only {live} broker(s) are registered.",
                    t.replication_factor, t.replication_factor
                );
                (INVALID_REPLICATION_FACTOR, Some(msg))
            } else if let Some(reason) = bad_config {
                (INVALID_CONFIG, Some(reason))
            } else if let Some(Err((code, msg))) =
                b.cluster.as_ref().map(|c| c.meta().check_topic_configs(configs.iter().map(|c| &c.0)))
            {
                (code, Some(msg))
            } else if let Some(msg) =
                flush_refused(b, &name, configs.iter().find(|c| c.0 == "flush.messages").map(|c| c.1.as_str()))
            {
                (POLICY_VIOLATION, Some(msg))
            } else if let Err((code, msg)) = q.record(n) {
                // ReplicationControlManager.createTopic: after validation, before validate_only.
                (code, Some(msg))
            } else if req.validate_only {
                (0, None)
            } else if let Some(c) = &b.cluster {
                let cfg = configs.iter().cloned().collect();
                match c.create_topic_with(&name, n, t.replication_factor as i32, cfg, assignment.clone()).await {
                    Ok(()) => (0, None),
                    Err((code, msg)) => (code, Some(msg)),
                }
            } else {
                match b.store.create_topic_with_configs(&name, n, &configs) {
                    // Accepted but not acted on (compaction): say so instead of pretending.
                    Ok(_) => (0, configs.iter().find_map(|(k, v)| data::config_note(k, v)).map(String::from)),
                    Err(e) => {
                        tracing::warn!("create {name}: {e:#}");
                        (-1, Some(format!("{e:#}")))
                    }
                }
            };
            let rf = match assignment.first() {
                Some(replicas) => replicas.len() as i16,
                None if t.replication_factor == -1 => default_rf,
                None => t.replication_factor,
            };
            topics.push(
                CreatableTopicResult::default()
                    .with_name(t.name)
                    .with_error_code(code)
                    .with_error_message(message.map(StrBytes::from_string))
                    .with_num_partitions(n)
                    .with_replication_factor(rf)
                    .with_topic_id(b.topic_info(&name).map(|t| t.id).unwrap_or_default()),
            );
        }
    }
    CreateTopicsResponse::default().with_topics(topics)
}

/// CreateTopics with each partition's replicas given (ReplicationControlManager.createTopic):
/// partition count and replication factor must be -1, each partition index given once and the
/// indexes 0..n. The replica lists are checked as the controller will apply them
/// (`Meta::assign`); a single node is the only broker there is.
fn manual_assignment(
    t: &kafka_protocol::messages::create_topics_request::CreatableTopic,
    meta: Option<&cluster::Meta>,
    me: i32,
) -> Result<Vec<Vec<i32>>, (i16, String)> {
    const INVALID_REPLICA_ASSIGNMENT: i16 = 39;
    let bad = |code, msg: &str| Err((code, msg.to_string()));
    if t.replication_factor != -1 {
        return bad(
            INVALID_REQUEST,
            "A manual partition assignment was specified, but replication factor was not set to -1.",
        );
    }
    if t.num_partitions != -1 {
        return bad(
            INVALID_REQUEST,
            "A manual partition assignment was specified, but numPartitions was not set to -1.",
        );
    }
    let mut by_index = std::collections::BTreeMap::new();
    for a in &t.assignments {
        if by_index.insert(a.partition_index, a.broker_ids.iter().map(|id| id.0).collect::<Vec<i32>>()).is_some() {
            let msg = format!("Found multiple manual partition assignments for partition {}", a.partition_index);
            return Err((INVALID_REPLICA_ASSIGNMENT, msg));
        }
    }
    if !by_index.keys().copied().eq(0..by_index.len() as i32) {
        return bad(INVALID_REPLICA_ASSIGNMENT, "partitions should be a consecutive 0-based integer sequence");
    }
    let assignment: Vec<Vec<i32>> = by_index.into_values().collect();
    match meta {
        Some(m) => m.assign(0, &assignment, None)?,
        None => cluster::Meta::single(me).assign(0, &assignment, None)?,
    };
    Ok(assignment)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::auth::{Security, scram};
    use crate::client::{self, Conn};
    use kafka_protocol::protocol::Request;

    /// KafkaConfig / SocketServerConfigs.listenerListToEndPoints: listener names, the protocol
    /// map, advertised.listeners as a subset of listeners, and the old single-host form unchanged.
    #[test]
    fn listener_flags() {
        let parse = |listen: &str, advertised: &str, map: &str| {
            listeners(&ListenerFlags { listen, advertised, protocol_map: map, host: "localhost", port: None })
        };
        let err =
            |listen: &str, advertised: &str, map: &str| format!("{:#}", parse(listen, advertised, map).unwrap_err());
        let l = |name: &str, protocol, addr: &str, host: &str, port| Listener {
            name: name.into(),
            protocol,
            addr: addr.into(),
            host: host.into(),
            port,
        };
        // The old form: the name is the protocol, an empty host binds everywhere, and listeners
        // may share a protocol; --advertised-port moves only the first.
        let old = listeners(&ListenerFlags {
            listen: ":9092, sasl_ssl://[::1]:9093,127.0.0.1:9094",
            advertised: "",
            protocol_map: "",
            host: "h",
            port: Some(9393),
        })
        .unwrap();
        assert_eq!(
            old,
            [
                l("PLAINTEXT", Protocol::Plaintext, "0.0.0.0:9092", "h", 9393),
                l("SASL_SSL", Protocol::SaslSsl, "[::1]:9093", "h", 9093),
                l("PLAINTEXT", Protocol::Plaintext, "127.0.0.1:9094", "h", 9094),
            ]
        );
        // Named listeners; one left out of --advertised-listeners keeps --advertised-host.
        let named = parse(
            "INTERNAL://0.0.0.0:9092,external://:9094,SSL://:9095",
            "INTERNAL://pod-0.svc:9092,EXTERNAL://[2001:db8::1]:31094",
            "INTERNAL:PLAINTEXT, EXTERNAL:sasl_ssl",
        )
        .unwrap();
        assert_eq!(
            named,
            [
                l("INTERNAL", Protocol::Plaintext, "0.0.0.0:9092", "pod-0.svc", 9092),
                l("EXTERNAL", Protocol::SaslSsl, "0.0.0.0:9094", "2001:db8::1", 31094),
                l("SSL", Protocol::Ssl, "0.0.0.0:9095", "localhost", 9095),
            ]
        );
        let config = format_endpoints(named.iter().map(|l| (&*l.name, &*l.host, l.port)));
        assert_eq!(config, "INTERNAL://pod-0.svc:9092,EXTERNAL://[2001:db8::1]:31094,SSL://localhost:9095");
        let back = parse_endpoints(&config).unwrap();
        assert_eq!(back[1], ("EXTERNAL".to_string(), "2001:db8::1".to_string(), 31094));
        assert_eq!(parse_endpoints("A://h:1,B://nope"), None);
        // Errors.
        let e = err("A://:1,a://:2", "", "A:PLAINTEXT");
        assert!(e.contains("different name"), "{e}");
        let e = err("PLAINTEXT://:1,PLAINTEXT://:2", "PLAINTEXT://h:1", "");
        assert!(e.contains("different name"), "{e}");
        let e = err("A://:1", "B://h:1", "A:PLAINTEXT");
        assert!(e.contains("B is not a listener in --listen"), "{e}");
        let e = err("A://:1", "A://h:1,A://g:1", "A:PLAINTEXT");
        assert!(e.contains("A is given twice"), "{e}");
        let e = err("A://:1", "", "A:TLS");
        assert!(e.contains("unknown listener protocol TLS"), "{e}");
        let e = err("TLS://:1", "", "");
        assert!(e.contains("unknown listener protocol TLS"), "{e}");
        let e = err("A://:1,B://:2", "", "A:SSL");
        assert!(e.contains("no security protocol for listener B"), "{e}");
        let e = err("A://:1", "", "A:SSL,a:SSL");
        assert!(e.contains("A is given twice"), "{e}");
        for host in ["0.0.0.0", "", "[::]"] {
            let e = err("A://:1", &format!("A://{host}:1"), "A:PLAINTEXT");
            assert!(e.contains("advertise a host name or IP clients can reach"), "{host}: {e}");
        }
        let e = err("A://:1", "A://h:99999", "A:PLAINTEXT");
        assert!(e.contains("bad port"), "{e}");
        let e = err("A://:1", "h:1", "A:PLAINTEXT");
        assert!(e.contains("expected NAME://host:port"), "{e}");
        assert!(err(" , ", "", "").contains("--listen is empty"));
    }

    fn frame<R: Request>(req: R, version: i16, cid: i32) -> Vec<u8> {
        let mut b = BytesMut::new();
        b.put_i32(0);
        RequestHeader::default()
            .with_request_api_key(R::KEY)
            .with_request_api_version(version)
            .with_correlation_id(cid)
            .with_client_id(Some(StrBytes::from_static_str("t")))
            .encode(&mut b, R::header_version(version))
            .unwrap();
        req.encode(&mut b, version).unwrap();
        let n = (b.len() - 4) as i32;
        b[..4].copy_from_slice(&n.to_be_bytes());
        b.to_vec()
    }

    async fn response(rd: &mut (impl AsyncRead + Unpin)) -> Option<(i32, Bytes)> {
        let n = rd.read_i32().await.ok()? as usize;
        let mut f = vec![0u8; n];
        rd.read_exact(&mut f).await.ok()?;
        let cid = i32::from_be_bytes([f[0], f[1], f[2], f[3]]);
        Some((cid, Bytes::from(f)))
    }

    /// SASL listener: nothing but ApiVersions/SASL before login, even when pipelined; ACLs after.
    #[tokio::test]
    async fn auth_before_api_and_acls() {
        let dir = std::env::temp_dir().join(format!("vayumq-server-auth-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        let b = Arc::new(Broker {
            store: data::Store::open(&dir).unwrap(),
            groups: group::Coordinator::open(&dir).unwrap(),
            txn: crate::txn::Coordinator::open(&dir).unwrap(),
            node_id: 0,
            host: "localhost".into(),
            port: 0,
            listeners: vec![],
            default_partitions: 1,
            cluster: None,
        });
        b.store.create_topic("t", 1).unwrap();
        b.store.create_topic("secret", 1).unwrap();
        let cfg = auth::Config {
            authorizer: true,
            mechanisms: vec!["PLAIN".into(), "SCRAM-SHA-512".into()],
            ..Default::default()
        };
        let sec = Arc::new(Security::open(&dir, cfg).unwrap());
        sec.alter_users(|u| {
            u.entry("alice".into())
                .or_default()
                .insert(scram::Mechanism::Sha512, scram::new_credential(scram::Mechanism::Sha512, "pw", 4096));
        })
        .await
        .unwrap();
        sec.add_acls(vec![acl::Acl {
            resource_type: acl::TOPIC,
            name: "t".into(),
            pattern: acl::LITERAL,
            principal: "User:alice".into(),
            host: "*".into(),
            operation: acl::READ,
            permission: acl::ALLOW,
        }])
        .await
        .unwrap();
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap().to_string();
        let (b2, sec2) = (b.clone(), sec.clone());
        tokio::spawn(async move {
            loop {
                let (sock, peer) = listener.accept().await.unwrap();
                let (rd, wr) = sock.into_split();
                let sess = auth::Session::new(sec2.clone(), "User:ANONYMOUS".into(), peer.ip(), 0, true);
                tokio::spawn(serve(b2.clone(), rd, wr, sess));
            }
        });

        // Unauthenticated: ApiVersions works, Metadata closes the connection unanswered.
        let mut c = Conn::connect_with(&addr, &client::Security::default()).await.unwrap();
        assert!(c.metadata(None).await.is_err());

        // Pipelined login + Metadata in one write: answered in order, Metadata after the login.
        let mut sock = tokio::net::TcpStream::connect(&addr).await.unwrap();
        let mut burst = frame(ApiVersionsRequest::default(), 3, 1);
        burst.extend(frame(SaslHandshakeRequest::default().with_mechanism(StrBytes::from_static_str("PLAIN")), 1, 2));
        burst.extend(frame(
            SaslAuthenticateRequest::default().with_auth_bytes(Bytes::from_static(b"\0alice\0pw")),
            2,
            3,
        ));
        burst.extend(frame(MetadataRequest::default().with_topics(None), 12, 4));
        sock.write_all(&burst).await.unwrap();
        let mut cids = vec![];
        let mut last = Bytes::new();
        for _ in 0..4 {
            let (cid, f) = response(&mut sock).await.expect("response");
            cids.push(cid);
            last = f;
        }
        assert_eq!(cids, [1, 2, 3, 4]);
        let mut body = last.clone();
        ResponseHeader::decode(&mut body, 1).unwrap();
        let md = MetadataResponse::decode(&mut body, 12).unwrap();
        let names: Vec<String> = md.topics.iter().map(|t| t.name.as_ref().unwrap().to_string()).collect();
        assert_eq!(names, ["t"]); // "secret" is hidden: no DESCRIBE

        // Pipelined request after a failed login: never answered.
        let mut sock = tokio::net::TcpStream::connect(&addr).await.unwrap();
        let mut burst = frame(SaslHandshakeRequest::default().with_mechanism(StrBytes::from_static_str("PLAIN")), 1, 1);
        burst.extend(frame(
            SaslAuthenticateRequest::default().with_auth_bytes(Bytes::from_static(b"\0alice\0bad")),
            2,
            2,
        ));
        burst.extend(frame(MetadataRequest::default().with_topics(None), 12, 3));
        sock.write_all(&burst).await.unwrap();
        assert_eq!(response(&mut sock).await.map(|r| r.0), Some(1));
        let (_, f) = response(&mut sock).await.unwrap();
        let mut body = f.clone();
        ResponseHeader::decode(&mut body, 1).unwrap();
        assert_eq!(
            SaslAuthenticateResponse::decode(&mut body, 2).unwrap().error_code,
            auth::SASL_AUTHENTICATION_FAILED
        );
        assert!(response(&mut sock).await.is_none());

        // SaslHandshake v0: a bare PLAIN token, answered by a bare (empty) token, then requests.
        let mut sock = tokio::net::TcpStream::connect(&addr).await.unwrap();
        sock.write_all(&frame(
            SaslHandshakeRequest::default().with_mechanism(StrBytes::from_static_str("PLAIN")),
            0,
            1,
        ))
        .await
        .unwrap();
        assert_eq!(response(&mut sock).await.map(|r| r.0), Some(1));
        let token = b"\0alice\0pw";
        sock.write_all(&[&(token.len() as i32).to_be_bytes()[..], token].concat()).await.unwrap();
        assert_eq!(sock.read_i32().await.unwrap(), 0);
        sock.write_all(&frame(MetadataRequest::default().with_topics(None), 12, 2)).await.unwrap();
        assert_eq!(response(&mut sock).await.map(|r| r.0), Some(2));
        // A wrong bare token closes the connection unanswered.
        let mut sock = tokio::net::TcpStream::connect(&addr).await.unwrap();
        sock.write_all(&frame(
            SaslHandshakeRequest::default().with_mechanism(StrBytes::from_static_str("PLAIN")),
            0,
            1,
        ))
        .await
        .unwrap();
        assert_eq!(response(&mut sock).await.map(|r| r.0), Some(1));
        sock.write_all(&[&10i32.to_be_bytes()[..], b"\0alice\0bad"].concat()).await.unwrap();
        assert!(sock.read_i32().await.is_err());

        // SCRAM login through the client: ACLs apply per topic.
        let sasl = client::Security { tls: None, sasl: Some(("SCRAM-SHA-512".into(), "alice".into(), "pw".into())) };
        let mut c = Conn::connect_with(&addr, &sasl).await.unwrap();
        let md = c.metadata(Some(&["t", "secret"])).await.unwrap();
        assert_eq!(md.topics.iter().map(|t| t.error_code).collect::<Vec<_>>(), [0, auth::TOPIC_AUTHORIZATION_FAILED]);
        let batch = client::encode_batch([(None, Some(Bytes::from("x")))], 1).unwrap();
        let err = c.produce("t", 0, batch, -1).await.unwrap_err().to_string();
        assert!(err.contains("TOPIC_AUTHORIZATION_FAILED"), "{err}");
        assert!(c.fetch("t", &[(0, 0)], 0).await.is_ok());
        assert!(c.fetch("secret", &[(0, 0)], 0).await.unwrap_err().to_string().contains("TOPIC_AUTHORIZATION_FAILED"));
        let wrong = client::Security { tls: None, sasl: Some(("SCRAM-SHA-512".into(), "alice".into(), "nope".into())) };
        assert!(Conn::connect_with(&addr, &wrong).await.is_err());
        let exported = metrics::prometheus(&b, std::time::Duration::ZERO, 0).await.unwrap();
        for api in ["SaslHandshake", "SaslAuthenticate"] {
            let prefix = format!("vayu_requests_total{{api=\"{api}\"}} ");
            let count = exported.lines().find_map(|line| line.strip_prefix(&prefix)).unwrap().parse::<u64>().unwrap();
            assert!(count >= 3, "expected SASL requests in {api}, saw {count}");
        }
        let _ = std::fs::remove_dir_all(&dir);
    }

    /// SaslServerAuthenticator/KafkaChannel: incomplete and expired sessions cannot dispatch requests.
    #[tokio::test(start_paused = true)]
    async fn oauthbearer_listener_bounds_authentication_and_reauth() {
        use crate::auth::oauthbearer::{MECHANISM, tests};
        use std::time::Duration;

        let (broker, dir) = test_broker("oauth-wire");
        let (validator, sign) = tests::signed().await;
        let cfg = auth::Config {
            mechanisms: vec![MECHANISM.into()],
            oauthbearer: Some(validator),
            reauth_ms: 0,
            ..Default::default()
        };
        let sec = Arc::new(Security::open(&dir, cfg).unwrap());
        let connect = || {
            let (sock, server) = tokio::io::duplex(4096);
            let (rd, wr) = tokio::io::split(server);
            let sess = auth::Session::new(sec.clone(), "User:ANONYMOUS".into(), "127.0.0.1".parse().unwrap(), 0, true);
            (sock, tokio::spawn(serve(broker.clone(), rd, wr, sess)))
        };
        let jwt = sign("alice", auth::oauthbearer::unix_ms() / 1000 + 60);
        let handshake =
            frame(SaslHandshakeRequest::default().with_mechanism(StrBytes::from_static_str(MECHANISM)), 1, 1);
        let token = frame(
            SaslAuthenticateRequest::default().with_auth_bytes(format!("n,,\x01auth=Bearer {jwt}\x01\x01").into()),
            2,
            2,
        );
        let metadata = frame(MetadataRequest::default().with_topics(None), 12, 3);
        for reauth in [false, true] {
            let (mut sock, server) = connect();
            sock.write_all(&handshake).await.unwrap();
            assert_eq!(response(&mut sock).await.unwrap().0, 1);
            sock.write_all(&token).await.unwrap();
            let (cid, mut body) = response(&mut sock).await.unwrap();
            assert_eq!(cid, 2);
            ResponseHeader::decode(&mut body, 1).unwrap();
            let lifetime = SaslAuthenticateResponse::decode(&mut body, 2).unwrap().session_lifetime_ms;
            assert!((1..=60_000).contains(&lifetime));
            if reauth {
                sock.write_all(&handshake).await.unwrap();
                assert_eq!(response(&mut sock).await.unwrap().0, 1);
            } else {
                tokio::time::advance(Duration::from_millis(lifetime as u64)).await;
            }
            sock.write_all(&metadata).await.unwrap();
            assert!(response(&mut sock).await.is_none());
            let error = server.await.unwrap().unwrap_err().to_string();
            let expected = if reauth { "before authentication completed for" } else { "session expired for" };
            assert!(error.contains(expected) && error.contains("User:alice"), "{error}");
        }

        // Truncated and trailing bytes in an otherwise valid SaslAuthenticate body.
        for delta in [-1, 1] {
            let (mut sock, server) = connect();
            sock.write_all(&handshake).await.unwrap();
            assert_eq!(response(&mut sock).await.unwrap().0, 1);
            let mut bad = token[4..].to_vec();
            bad.resize((bad.len() as i32 + delta) as usize, 0);
            sock.write_i32(bad.len() as i32).await.unwrap();
            sock.write_all(&bad).await.unwrap();
            let (_, mut body) = response(&mut sock).await.unwrap();
            ResponseHeader::decode(&mut body, 1).unwrap();
            assert_eq!(
                SaslAuthenticateResponse::decode(&mut body, 2).unwrap().error_code,
                auth::SASL_AUTHENTICATION_FAILED
            );
            assert!(response(&mut sock).await.is_none());
            server.await.unwrap().unwrap();
        }
        let (mut sock, server) = connect();
        sock.write_all(&handshake).await.unwrap();
        assert_eq!(response(&mut sock).await.unwrap().0, 1);
        assert!(server.await.unwrap().unwrap_err().to_string().contains("SASL exchange timed out"));

        let (mut sock, server) = connect();
        sock.write_i32((MAX_PRE_AUTH_FRAME + 1) as i32).await.unwrap();
        assert!(server.await.unwrap().unwrap_err().to_string().contains("exceeds limit"));

        let (mut sock, server) = connect();
        sock.write_all(&handshake).await.unwrap();
        assert_eq!(response(&mut sock).await.unwrap().0, 1);
        sock.write_i32(100).await.unwrap();
        sock.write_all(b"partial").await.unwrap();
        assert!(server.await.unwrap().unwrap_err().to_string().contains("SASL exchange timed out"));
        let _ = std::fs::remove_dir_all(dir);
    }

    #[tokio::test]
    async fn api_versions_hides_zero_min_features_below_v4() {
        let (b, dir) = test_broker("apiv-features");
        // Java clients before 3.9 drop the connection on a supported feature with min 0 (KAFKA-17492).
        assert!(api_versions_response(&b, 3).supported_features.is_empty());
        let v4 = api_versions_response(&b, 4);
        assert!(v4.supported_features.iter().any(|f| f.name.as_str() == "transaction.version"));
        assert!(!api_versions_response(&b, 3).finalized_features.is_empty());
        let _ = std::fs::remove_dir_all(dir);
    }

    fn test_broker(name: &str) -> (Arc<Broker>, std::path::PathBuf) {
        let dir = std::env::temp_dir().join(format!("vayumq-server-{name}-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        let b = Arc::new(Broker {
            store: data::Store::open(&dir).unwrap(),
            groups: group::Coordinator::open(&dir).unwrap(),
            txn: crate::txn::Coordinator::open(&dir).unwrap(),
            node_id: 0,
            host: "localhost".into(),
            port: 0,
            listeners: vec![],
            default_partitions: 2,
            cluster: None,
        });
        (b, dir)
    }

    async fn client_reply(b: &Arc<Broker>, request: Vec<u8>) -> Frame {
        let session = auth::Session::new(
            Arc::new(Security::disabled()),
            "User:ANONYMOUS".into(),
            std::net::Ipv4Addr::LOCALHOST.into(),
            0,
            false,
        );
        handle(b, &session, share::next_conn_id(), Bytes::from(request).slice(4..)).await.unwrap().await.unwrap()
    }

    fn latest() -> Vec<u8> {
        let p = list_offsets_request::ListOffsetsPartition::default().with_partition_index(0).with_timestamp(-1);
        let t = list_offsets_request::ListOffsetsTopic::default()
            .with_name(client::topic_name("t"))
            .with_partitions(vec![p]);
        frame(ListOffsetsRequest::default().with_topics(vec![t]), 1, 31)
    }

    fn end(bytes: &[u8]) -> (i16, i64) {
        let r = ListOffsetsResponse::decode(&mut Bytes::copy_from_slice(&bytes[8..]), 1).unwrap();
        let p = &r.topics[0].partitions[0];
        (p.error_code, p.offset)
    }

    /// ControllerApis and the actual cluster CLI over an in-memory Kafka connection.
    /// The voter is 2. Broker 3 never fetches, keeping the reassignment in flight.
    #[tokio::test(start_paused = true)]
    async fn maintenance_and_cancel_remove_over_kafka() {
        use cluster::cli::{ClusterCmd, Mode, run_on};
        let dir = std::env::temp_dir().join(format!("vayu-ops-{}", uuid::Uuid::new_v4()));
        let b = cluster::tests::leased_broker(&dir).await;
        let c = b.cluster.as_ref().unwrap();
        c.propose(cluster::Cmd::BrokerUp { node: 3, host: "h".into(), port: 9003 }).await.unwrap();
        let (client, server) = tokio::io::duplex(65536);
        let (rd, wr) = tokio::io::split(server);
        let session = auth::Session::new(
            Arc::new(Security::disabled()),
            "User:admin".into(),
            std::net::Ipv4Addr::LOCALHOST.into(),
            0,
            false,
        );
        let task = tokio::spawn(serve(b.clone(), rd, wr, session));
        let (rd, wr) = tokio::io::split(client);
        let mut conn = Conn::over(Box::new(rd), Box::new(wr), &client::Security::default(), "local").await.unwrap();
        let maintenance = |mode| ClusterCmd::Maintenance { mode, id: 3, timeout: 30 };
        run_on(&mut conn, maintenance(Mode::On)).await.unwrap();
        assert_eq!(c.meta().maintenance, Some(3));
        run_on(&mut conn, maintenance(Mode::Off)).await.unwrap();
        let remove = ClusterCmd::RemoveNode { id: 2, throttle: Some(1024), timeout_secs: 0 };
        assert!(run_on(&mut conn, remove).await.unwrap_err().to_string().contains("still holds replicas"));
        let m = c.meta();
        assert_eq!(m.drains[&2].rate, 1024);
        assert_eq!(m.topics["t"].parts[0].removing, [2]);
        run_on(&mut conn, ClusterCmd::Status).await.unwrap();
        run_on(&mut conn, ClusterCmd::CancelRemove { id: 2 }).await.unwrap();
        let m = c.meta();
        assert!(m.drains.is_empty());
        assert!(m.brokers.contains_key(&2) && c.members().0.contains(&2));
        assert_eq!(m.topics["t"].parts[0].replicas, [2]);
        let err = run_on(&mut conn, ClusterCmd::CancelRemove { id: 3 }).await.unwrap_err();
        assert!(err.to_string().contains("add-node 3"), "{err}");
        drop(conn);
        task.await.unwrap().unwrap();
        std::fs::remove_dir_all(dir).unwrap();
    }

    /// Each listener's clients get that listener's endpoint: Metadata, DescribeCluster and
    /// FindCoordinator (v3 at the top level, v4+ in `coordinators` only).
    #[tokio::test]
    async fn endpoints_per_listener() {
        let (old, dir) = test_broker("listeners");
        drop(old);
        let l = |name: &str, host: &str, port| Listener {
            name: name.into(),
            protocol: Protocol::Plaintext,
            addr: String::new(),
            host: host.into(),
            port,
        };
        let b = Arc::new(Broker {
            store: data::Store::open(&dir).unwrap(),
            groups: group::Coordinator::open(&dir).unwrap(),
            txn: crate::txn::Coordinator::open(&dir).unwrap(),
            node_id: 0,
            host: "in".into(),
            port: 9092,
            listeners: vec![l("IN", "in", 9092), l("OUT", "out", 31094)],
            default_partitions: 1,
            cluster: None,
        });
        drop(b.store.create_topic("t", 1));
        for (i, host, port) in [(0, "in", 9092), (1, "out", 31094)] {
            let sess = auth::Session::new(
                Arc::new(Security::disabled()),
                "User:ANONYMOUS".into(),
                std::net::Ipv4Addr::LOCALHOST.into(),
                i,
                false,
            );
            let ask = async |req: Vec<u8>| {
                let reply = handle(&b, &sess, share::next_conn_id(), Bytes::from(req).slice(4..)).await.unwrap();
                let mut body = Bytes::from(reply.await.unwrap().forwarded(&b).unwrap()).slice(4..);
                ResponseHeader::decode(&mut body, 1).unwrap();
                body
            };
            let md = MetadataResponse::decode(&mut ask(frame(MetadataRequest::default(), 12, 1)).await, 12).unwrap();
            assert_eq!((md.brokers[0].host.as_str(), md.brokers[0].port), (host, port));
            let dc = DescribeClusterResponse::decode(&mut ask(frame(DescribeClusterRequest::default(), 0, 2)).await, 0)
                .unwrap();
            assert_eq!((dc.brokers[0].host.as_str(), dc.brokers[0].port), (host, port));
            let v3 = FindCoordinatorRequest::default().with_key(StrBytes::from_static_str("g"));
            let r = FindCoordinatorResponse::decode(&mut ask(frame(v3, 3, 3)).await, 3).unwrap();
            assert_eq!((r.error_code, r.host.as_str(), r.port), (0, host, port));
            let v4 = FindCoordinatorRequest::default().with_coordinator_keys(vec![StrBytes::from_static_str("g")]);
            let r = FindCoordinatorResponse::decode(&mut ask(frame(v4, 4, 4)).await, 4).unwrap();
            let c = &r.coordinators[0];
            assert_eq!((c.error_code, c.host.as_str(), c.port), (0, host, port));
        }
        std::fs::remove_dir_all(dir).unwrap();
    }

    /// FeatureControlManagerTest.testUpdateFeatures: until finalization a 0.2
    /// controller's liveness-only reply suffices, including at socket write time.
    #[tokio::test(start_paused = true)]
    async fn mixed_cluster_serves_without_a_lease() {
        let dir = std::env::temp_dir().join(format!("vayu-rolling-{}", uuid::Uuid::new_v4()));
        let b = cluster::tests::mixed_broker(&dir).await;
        let batch = client::encode_batch([(None, Some(Bytes::from_static(b"a")))], client::now_ms()).unwrap();
        let req = frame(client::produce_request("t", vec![(0, batch)], -1), 3, 30);
        let ack = client_reply(&b, req).await;
        tokio::time::advance(cluster::SESSION_TIMEOUT * 2).await;
        let bytes = ack.forwarded(&b).unwrap();
        let r = ProduceResponse::decode(&mut &bytes[8..], 3).unwrap();
        assert_eq!(r.responses[0].partition_responses[0].error_code, 0);
        assert_eq!(end(&client_reply(&b, latest()).await.forwarded(&b).unwrap()), (0, 1));
        let p = fetch_request::FetchPartition::default().with_partition(0).with_partition_max_bytes(1024);
        let t = fetch_request::FetchTopic::default().with_topic(client::topic_name("t")).with_partitions(vec![p]);
        let req = frame(FetchRequest::default().with_topics(vec![t]).with_max_bytes(1024), 4, 32);
        let bytes = client_reply(&b, req).await.forwarded(&b).unwrap();
        let r = FetchResponse::decode(&mut &bytes[8..], 4).unwrap();
        let p = &r.responses[0].partitions[0];
        assert_eq!((p.error_code, p.high_watermark), (0, 1));
        assert!(p.records.as_ref().is_some_and(|records| !records.is_empty()));
        std::fs::remove_dir_all(dir).unwrap();
    }

    /// SocketServerTest: a stalled write must revalidate even an already encoded reply.
    #[tokio::test(start_paused = true)]
    async fn lease_rechecked_on_socket_wakeup_and_before_read() {
        let dir = std::env::temp_dir().join(format!("vayu-lease-{}", uuid::Uuid::new_v4()));
        let b = cluster::tests::leased_broker(&dir).await;
        let batch = client::encode_batch([(None, Some(Bytes::from_static(b"a")))], client::now_ms()).unwrap();
        let produce = frame(client::produce_request("t", vec![(0, batch)], -1), 3, 30);
        let ack = client_reply(&b, produce.clone()).await;
        let offsets = client_reply(&b, latest()).await;
        assert_eq!(end(&offsets.bytes), (0, 1));
        let p = fetch_request::FetchPartition::default().with_partition(0).with_partition_max_bytes(1024);
        let t = fetch_request::FetchTopic::default().with_topic(client::topic_name("t")).with_partitions(vec![p]);
        let request = frame(FetchRequest::default().with_topics(vec![t]).with_max_bytes(1024), 4, 32);
        let fetch = client_reply(&b, request.clone()).await;
        let data = FetchResponse::decode(&mut &fetch.bytes[8..], 4).unwrap();
        assert_eq!(data.responses[0].partitions[0].high_watermark, 1);
        let (mut writer, mut reader) = tokio::io::duplex(128);
        writer.write_all(&[0; 128]).await.unwrap();
        let send = offsets.write(&b, &mut writer);
        tokio::pin!(send);
        assert!(futures_util::poll!(&mut send).is_pending());
        let (mut short, mut peer) = tokio::io::duplex(4);
        let partial = client_reply(&b, latest()).await.write(&b, &mut short);
        tokio::pin!(partial);
        assert!(futures_util::poll!(&mut partial).is_pending());
        tokio::time::advance(cluster::SESSION_TIMEOUT).await;
        assert!(peer.read_i32().await.unwrap() > 0);
        assert!(partial.await.is_err());
        reader.read_exact(&mut [0; 128]).await.unwrap();
        send.await.unwrap();
        let mut bytes = [0; 128];
        let n = reader.read(&mut bytes).await.unwrap();
        assert_eq!(end(&bytes[..n]), (6, -1));
        assert_eq!(end(&client_reply(&b, latest()).await.bytes), (6, -1));
        for bytes in [fetch.forwarded(&b).unwrap(), client_reply(&b, request).await.bytes.to_vec()] {
            let r = FetchResponse::decode(&mut &bytes[8..], 4).unwrap();
            let p = &r.responses[0].partitions[0];
            assert_eq!((p.error_code, p.high_watermark), (6, -1));
            assert!(p.records.as_ref().is_none_or(Bytes::is_empty));
        }
        for bytes in [ack.forwarded(&b).unwrap(), client_reply(&b, produce).await.bytes.to_vec()] {
            let r = ProduceResponse::decode(&mut &bytes[8..], 3).unwrap();
            let p = &r.responses[0].partition_responses[0];
            assert_eq!((p.error_code, p.base_offset), (6, -1));
        }
        let metrics = metrics::prometheus(&b, std::time::Duration::ZERO, 0).await.unwrap();
        assert!(metrics.contains("vayu_lease_expired_total "));
        std::fs::remove_dir_all(dir).unwrap();
    }

    #[tokio::test(start_paused = true)]
    async fn single_node_has_no_lease_deadline() {
        let (b, dir) = test_broker("no-lease");
        b.store.create_topic("t", 1).unwrap();
        let reply = client_reply(&b, latest()).await;
        tokio::time::advance(cluster::SESSION_TIMEOUT * 2).await;
        assert_eq!(end(&reply.forwarded(&b).unwrap()), (0, 0));
        std::fs::remove_dir_all(dir).unwrap();
    }

    /// SocketServerTest.testClientDisconnectionUpdatesRequestMetrics, using in-memory frames.
    #[tokio::test]
    async fn request_metrics_record_success_and_decode_failure() {
        let (b, dir) = test_broker("metrics");
        let session = || {
            auth::Session::new(
                Arc::new(Security::disabled()),
                "User:ANONYMOUS".into(),
                std::net::Ipv4Addr::LOCALHOST.into(),
                0,
                false,
            )
        };
        let ok = frame(ApiVersionsRequest::default(), 3, 1);
        serve(b.clone(), ok.as_slice(), tokio::io::sink(), session()).await.unwrap();
        let bad = [0, 0, 0, 2, 0, ApiKey::ApiVersions as u8];
        assert!(serve(b.clone(), bad.as_slice(), tokio::io::sink(), session()).await.is_err());
        let text = metrics::prometheus(&b, std::time::Duration::ZERO, 0).await.unwrap();
        let sample = |prefix: &str| text.lines().find_map(|l| l.strip_prefix(prefix)).unwrap().parse::<u64>().unwrap();
        let n = sample(r#"vayu_requests_total{api="ApiVersions"} "#);
        assert!(n >= 2);
        assert_eq!(sample(r#"vayu_request_latency_seconds_count{api="ApiVersions"} "#), n);
        assert_eq!(sample(r#"vayu_request_latency_seconds_bucket{api="ApiVersions",le="+Inf"} "#), n);
        assert!(!text.contains("client_id="));
        std::fs::remove_dir_all(dir).unwrap();
    }

    /// ControllerApis / KafkaApis: report successful resources in mixed batches only,
    /// using the requesting principal. Walk the wire dispatch without a socket.
    #[tokio::test]
    async fn audit_admin_changes() {
        use alter_client_quotas_request::{EntityData, EntryData, OpData};
        use auth::s;
        use incremental_alter_configs_request::{AlterConfigsResource, AlterableConfig};
        let (b, dir) = test_broker("audit-admin");
        let path = dir.join("events");
        let cfg = auth::Config { authorizer: true, super_users: vec!["User:root".into()], ..Default::default() };
        let sec = Arc::new(Security::open(&dir, cfg).unwrap());
        let audit = Arc::new(crate::audit::Audit::file(&path).unwrap());
        assert!(sec.audit.set(audit.clone()).is_ok());
        let sess = auth::Session::new(sec, "User:root".into(), "::1".parse().unwrap(), 0, false);
        let send = |bytes: Vec<u8>| async {
            handle(&b, &sess, 1, Bytes::from(bytes).slice(4..)).await.unwrap().await.unwrap();
        };
        let topic = |name| TopicName(s(name));
        let create = |name| {
            create_topics_request::CreatableTopic::default()
                .with_name(topic(name))
                .with_replication_factor(1)
                .with_num_partitions(1)
        };
        let req = CreateTopicsRequest::default().with_topics(vec![create("orders"), create("..")]);
        send(frame(req.clone().with_validate_only(true), 6, 1)).await;
        send(frame(req, 6, 2)).await;
        let config = AlterableConfig::default().with_name(s("retention.ms")).with_value(Some(s("10000")));
        let res = AlterConfigsResource::default()
            .with_resource_type(2)
            .with_resource_name(s("orders"))
            .with_configs(vec![config]);
        let req = IncrementalAlterConfigsRequest::default().with_resources(vec![res]);
        send(frame(req.clone().with_validate_only(true), 1, 3)).await;
        send(frame(req, 1, 4)).await;
        let legacy = alter_configs_request::AlterConfigsResource::default()
            .with_resource_type(2)
            .with_resource_name(s("orders"));
        send(frame(AlterConfigsRequest::default().with_resources(vec![legacy]), 2, 5)).await;

        let allow = create_acls_request::AclCreation::default()
            .with_resource_type(acl::TOPIC)
            .with_resource_name(s("orders"))
            .with_resource_pattern_type(acl::LITERAL)
            .with_principal(s("User:alice"))
            .with_host(s("*"))
            .with_operation(acl::READ)
            .with_permission_type(acl::ALLOW);
        let deny = allow.clone().with_resource_pattern_type(acl::PREFIXED).with_permission_type(acl::DENY);
        send(frame(CreateAclsRequest::default().with_creations(vec![allow, deny]), 3, 6)).await;
        let filter = delete_acls_request::DeleteAclsFilter::default()
            .with_resource_type_filter(acl::TOPIC)
            .with_pattern_type_filter(acl::ANY)
            .with_resource_name_filter(None)
            .with_host_filter(None)
            .with_principal_filter(None)
            .with_operation(acl::ANY)
            .with_permission_type(acl::ANY);
        let req = DeleteAclsRequest::default().with_filters(vec![filter]);
        send(frame(req.clone(), 3, 7)).await;
        send(frame(req, 3, 8)).await;
        let user = alter_user_scram_credentials_request::ScramCredentialUpsertion::default()
            .with_name(s("alice"))
            .with_mechanism(1)
            .with_iterations(4096)
            .with_salt(Bytes::from_static(b"private-salt"))
            .with_salted_password(Bytes::from_static(b"private-hash"));
        send(frame(AlterUserScramCredentialsRequest::default().with_upsertions(vec![user]), 0, 9)).await;
        let del = alter_user_scram_credentials_request::ScramCredentialDeletion::default()
            .with_name(s("alice"))
            .with_mechanism(1);
        send(frame(AlterUserScramCredentialsRequest::default().with_deletions(vec![del]), 0, 10)).await;
        let e = EntryData::default()
            .with_entity(vec![EntityData::default().with_entity_type(s("user")).with_entity_name(Some(s("alice")))])
            .with_ops(vec![OpData::default().with_key(s(quota::PRODUCER_BYTE_RATE)).with_value(10.)]);
        let req = AlterClientQuotasRequest::default().with_entries(vec![EntryData::default(), e]);
        send(frame(req.clone().with_validate_only(true), 1, 11)).await;
        send(frame(req, 1, 12)).await;
        let id = b.topic_info("orders").unwrap().id;
        let del = delete_topics_request::DeleteTopicState::default().with_name(None).with_topic_id(id);
        send(frame(DeleteTopicsRequest::default().with_topics(vec![del]), 6, 13)).await;
        let req = metadata_request::MetadataRequestTopic::default().with_name(Some(topic("auto")));
        send(frame(
            MetadataRequest::default().with_topics(Some(vec![req])).with_allow_auto_topic_creation(true),
            12,
            14,
        ))
        .await;
        drop(sess);
        Arc::into_inner(audit).unwrap().finish();
        let text = std::fs::read_to_string(path).unwrap();
        assert!(!text.contains("private-"));
        let entries: Vec<serde_json::Value> = text.lines().map(|s| serde_json::from_str(s).unwrap()).collect();
        let actions: Vec<_> = entries
            .iter()
            .map(|e| {
                assert_eq!(e["principal"], "User:root");
                assert_eq!(e["client_address"], "::1");
                assert_eq!(e["outcome"], "success");
                (e["action"].as_str().unwrap(), e["resource"].as_str().unwrap())
            })
            .collect();
        let allow = "TOPIC:orders LITERAL ALLOW READ User:alice from *";
        let deny = "TOPIC:orders PREFIXED DENY READ User:alice from *";
        assert_eq!(
            actions,
            [
                ("create_topic", "orders"),
                ("alter_configs", "TOPIC:orders"),
                ("alter_configs", "TOPIC:orders"),
                ("create_acl", allow),
                ("create_acl", deny),
                ("delete_acl", allow),
                ("delete_acl", deny),
                ("alter_user", "alice"),
                ("alter_user", "alice"),
                ("alter_quota", "user=alice"),
                ("delete_topic", "orders"),
                ("create_topic", "auto"),
            ]
        );
        std::fs::remove_dir_all(dir).unwrap();
    }

    #[tokio::test]
    async fn audit_topic_follows_replica_role() {
        use crate::audit::{TOPIC, append};
        let (mut b, dir) = test_broker("audit-leader");
        Arc::get_mut(&mut b).unwrap().store.audit_topic = true;
        b.store.enter_cluster_mode(0).unwrap();
        // ISR of 1 of 2 replicas; unset, min.insync.replicas would be 2 (default_min_isr).
        b.store.create_topic_with_configs(TOPIC, 1, &[("min.insync.replicas".into(), "1".into())]).unwrap();
        let event = br#"{"action":"create_topic","resource":"orders"}"#;
        let set_role = |role, epoch| {
            let st = data::ReplicaState {
                adding: 0,
                role,
                leader_epoch: epoch,
                partition_epoch: epoch,
                replicas: vec![0, 1],
                isr: vec![if role == data::Role::Leader { 0 } else { 1 }],
            };
            b.store.set_replica_state(TOPIC, 0, 0, &st).unwrap();
        };
        // The controller publishes the topic before reconcile installs the leader locally.
        let (result, ()) = tokio::join!(append(&b, event.to_vec()), async {
            tokio::task::yield_now().await;
            set_role(data::Role::Leader, 1);
        });
        result.unwrap();
        set_role(data::Role::Follower(1), 2);
        assert!(append(&b, event.to_vec()).await.is_err());
        set_role(data::Role::Leader, 3);
        append(&b, event.to_vec()).await.unwrap();
        let records = b.store.read_all(TOPIC, 0).unwrap().into_iter().flat_map(|b| client::decode(b).unwrap()).count();
        assert_eq!(records, 2);
        std::fs::remove_dir_all(dir).unwrap();
    }

    #[tokio::test]
    async fn audit_topic_is_internal_and_reopens() {
        use crate::audit::{Audit, TOPIC};
        let (mut b, dir) = test_broker("audit-topic");
        assert!(crate::audit::append(&b, vec![]).await.is_err());
        Arc::get_mut(&mut b).unwrap().store.audit_topic = true;
        for invalid in [Vec::new(), b"bad".to_vec(), vec![b' '; (1 << 20) + 1]] {
            assert!(crate::audit::receive(&b, invalid).await.is_err());
        }
        let sink = Audit::topic(b.clone()).unwrap();
        for name in ["a", "b"] {
            sink.emit("User:test", "h", "create_topic", name, "success", "applied");
        }
        tokio::task::spawn_blocking(move || sink.finish()).await.unwrap();
        assert!(topic_metadata(&b, &b.topic_info(TOPIC).unwrap(), None).is_internal);
        let az =
            auth::Authz { sec: Arc::new(Security::disabled()), principal: "User:anonymous".into(), host: "h".into() };
        let topics =
            cluster::apis::describe_topic_partitions(&b, &az, DescribeTopicPartitionsRequest::default()).unwrap();
        assert!(topics.topics[0].is_internal);
        let batch = client::encode_batch([(None, Some(Bytes::from_static(b"fake")))], client::now_ms()).unwrap();
        let mut r = client::produce_request(TOPIC, vec![(0, batch)], -1);
        assert_eq!(schedule::reject_invalid(&b, &mut r)[0].1.error_code, INVALID_TOPIC_EXCEPTION);
        let batch = client::encode_batch_headers(
            [(None, Some(Bytes::from_static(b"fake")))],
            client::now_ms(),
            &[(schedule::H_TARGET, TOPIC.to_string()), (schedule::H_AFTER, "1".into())],
            None,
        )
        .unwrap();
        let mut r = client::produce_request(schedule::TOPIC, vec![(0, batch)], -1);
        assert!(schedule::reject_invalid(&b, &mut r)[0].1.error_message.as_ref().unwrap().contains(TOPIC));
        crate::audit::receive(&b, br#"{"action":"WRITE","resource":"c"}"#.to_vec()).await.unwrap();
        drop(b);
        let store = data::Store::open(&dir).unwrap();
        let rows: Vec<serde_json::Value> = store
            .read_all(TOPIC, 0)
            .unwrap()
            .into_iter()
            .flat_map(|bytes| client::decode(bytes).unwrap())
            .map(|r| serde_json::from_slice(&r.value.unwrap()).unwrap())
            .collect();
        assert_eq!(rows.len(), 3);
        assert_eq!(rows[2]["resource"], "c");
        assert_eq!(rows[0]["resource"], "a");
        assert_eq!(rows[1]["resource"], "b");
        std::fs::remove_dir_all(dir).unwrap();
    }

    /// Starts `run` on a free port with no security; returns the address.
    async fn start(b: &Arc<Broker>) -> String {
        let addr = std::net::TcpListener::bind("127.0.0.1:0").unwrap().local_addr().unwrap().to_string();
        let l = Listener {
            name: "PLAINTEXT".into(),
            protocol: Protocol::Plaintext,
            addr: addr.clone(),
            host: "localhost".into(),
            port: 0,
        };
        tokio::spawn(run(b.clone(), vec![l], Arc::new(Security::disabled()), None));
        for _ in 0..100 {
            if tokio::net::TcpStream::connect(&addr).await.is_ok() {
                break;
            }
            tokio::time::sleep(std::time::Duration::from_millis(10)).await;
        }
        addr
    }

    /// ControllerApis.createTopics / ReplicationControlManager.createTopic (ReplicationControlManagerTest
    /// testCreateTopics, testCreateTopicsWithValidateOnlyFlag, testInvalidCreateTopicsWithCollidingNames,
    /// testCreateTopicsWithPolicy-style counts): every error has Kafka's code, and validate_only
    /// answers what a real create would.
    #[tokio::test]
    async fn create_topics_validation() {
        use kafka_protocol::messages::create_topics_request::CreatableTopic;
        let (b, dir) = test_broker("create");
        b.store.create_topic("a.b", 1).unwrap();
        let t = |name: &str, parts: i32, rf: i16| {
            CreatableTopic::default()
                .with_name(TopicName(StrBytes::from_string(name.into())))
                .with_num_partitions(parts)
                .with_replication_factor(rf)
        };
        let cases = [
            (t("ok", 3, 1), 0),
            (t("dflt", -1, -1), 0),
            (t("..", 1, 1), INVALID_TOPIC_EXCEPTION),
            (t("bad name", 1, 1), INVALID_TOPIC_EXCEPTION),
            (t(&"x".repeat(250), 1, 1), INVALID_TOPIC_EXCEPTION),
            (t("a_b", 1, 1), INVALID_TOPIC_EXCEPTION),
            (t("a.b", 1, 1), TOPIC_ALREADY_EXISTS),
            (t("zero", 0, 1), INVALID_PARTITIONS),
            (t("neg", -2, 1), INVALID_PARTITIONS),
            (t("rf0", 1, 0), INVALID_REPLICATION_FACTOR),
            (t("rf3", 1, 3), INVALID_REPLICATION_FACTOR),
            (t("dup", 1, 1), INVALID_REQUEST),
            (t("dup", 1, 1), INVALID_REQUEST),
        ];
        for validate_only in [true, false] {
            let req = CreateTopicsRequest::default()
                .with_validate_only(validate_only)
                .with_topics(cases.iter().map(|c| c.0.clone()).collect());
            let resp = create_topics(&b, req, &mut quota::Mutations::unbounded()).await;
            for (r, (_, want)) in resp.topics.iter().zip(&cases) {
                assert_eq!(
                    r.error_code,
                    *want,
                    "{} (validate_only {validate_only}): {:?}",
                    r.name.as_str(),
                    r.error_message
                );
            }
            assert_eq!(b.store.topic("ok").is_some(), !validate_only);
        }
        assert_eq!(b.store.topic("dflt").unwrap().partitions, 2);
        assert!(b.store.topic("dup").is_none());
        // Over the per-request cap: the whole request fails.
        let req = CreateTopicsRequest::default()
            .with_topics(vec![t("big", data::MAX_PARTITIONS_PER_REQUEST, 1), t("one", 1, 1)]);
        assert!(
            create_topics(&b, req, &mut quota::Mutations::unbounded()).await.topics.iter().all(|r| r.error_code == 44)
        );
        // Metadata for an unknown topic with an illegal name (KafkaApis.getTopicMetadata).
        let md = MetadataRequest::default().with_allow_auto_topic_creation(true).with_topics(Some(vec![
            kafka_protocol::messages::metadata_request::MetadataRequestTopic::default()
                .with_name(Some(TopicName(StrBytes::from_static_str("no/pe")))),
        ]));
        let az =
            auth::Authz { sec: Arc::new(Security::disabled()), principal: "User:ANONYMOUS".into(), host: "h".into() };
        assert_eq!(metadata(&b, md, &az, 0).await.topics[0].error_code, INVALID_TOPIC_EXCEPTION);
        // By topic id (v12+): known ids resolve, unknown ones are UNKNOWN_TOPIC_ID.
        let by_id = |id| kafka_protocol::messages::metadata_request::MetadataRequestTopic::default().with_topic_id(id);
        let known = b.store.topic("dflt").unwrap().id;
        let md = MetadataRequest::default().with_topics(Some(vec![by_id(known), by_id(uuid::Uuid::from_u128(7))]));
        let r = metadata(&b, md, &az, 0).await;
        let got: Vec<_> = r.topics.iter().map(|t| (t.name.as_ref().map(|n| n.0.to_string()), t.error_code)).collect();
        assert_eq!(got, vec![(Some("dflt".into()), 0), (None, UNKNOWN_TOPIC_ID)]);
        let _ = std::fs::remove_dir_all(&dir);
    }

    /// ReplicationControlManager.createTopic with assignments (kafka-topics.sh --replica-assignment)
    /// on a single node, whose only broker is itself: counts must be -1, indexes 0..n once each,
    /// replica lists checked as validateManualPartitionAssignment does.
    #[tokio::test]
    async fn create_topics_with_manual_assignment() {
        use kafka_protocol::messages::create_topics_request::{CreatableReplicaAssignment, CreatableTopic};
        let (b, dir) = test_broker("manual");
        let t = |name: &str, parts: i32, rf: i16, a: &[(i32, &[i32])]| {
            let a = a.iter().map(|(p, ids)| {
                CreatableReplicaAssignment::default()
                    .with_partition_index(*p)
                    .with_broker_ids(ids.iter().map(|&id| BrokerId(id)).collect())
            });
            CreatableTopic::default()
                .with_name(TopicName(StrBytes::from_string(name.into())))
                .with_num_partitions(parts)
                .with_replication_factor(rf)
                .with_assignments(a.collect())
        };
        let me = b.node_id;
        let cases = [
            (t("ok", -1, -1, &[(1, &[me]), (0, &[me])]), 0, ""),
            (
                t("rf", -1, 1, &[(0, &[me])]),
                INVALID_REQUEST,
                "A manual partition assignment was specified, but replication factor was not set to -1.",
            ),
            (
                t("n", 1, -1, &[(0, &[me])]),
                INVALID_REQUEST,
                "A manual partition assignment was specified, but numPartitions was not set to -1.",
            ),
            (
                t("twice", -1, -1, &[(0, &[me]), (0, &[me])]),
                39,
                "Found multiple manual partition assignments for partition 0",
            ),
            (
                t("gap", -1, -1, &[(0, &[me]), (2, &[me])]),
                39,
                "partitions should be a consecutive 0-based integer sequence",
            ),
            (t("empty", -1, -1, &[(0, &[])]), 39, "The manual partition assignment includes an empty replica list."),
            (
                t("other", -1, -1, &[(0, &[me + 1])]),
                39,
                "The manual partition assignment includes broker 1, but no such broker is registered.",
            ),
        ];
        let req = CreateTopicsRequest::default().with_topics(cases.iter().map(|c| c.0.clone()).collect());
        let resp = create_topics(&b, req, &mut quota::Mutations::unbounded()).await;
        for (r, (_, code, msg)) in resp.topics.iter().zip(&cases) {
            assert_eq!((r.error_code, r.error_message.as_deref().unwrap_or("")), (*code, *msg), "{}", r.name.as_str());
        }
        assert_eq!((resp.topics[0].num_partitions, resp.topics[0].replication_factor), (2, 1));
        assert_eq!(b.store.topic("ok").unwrap().partitions, 2);
        assert!(b.store.topic("rf").is_none() && b.store.topic("other").is_none());
        let _ = std::fs::remove_dir_all(&dir);
    }

    /// Topic.isInternal: Metadata flags the coordinator topics (kafka-topics.sh --exclude-internal).
    #[tokio::test]
    async fn internal_topics() {
        let (b, dir) = test_broker("internal");
        assert!(internal_topic(&b, "__consumer_offsets") && internal_topic(&b, "__transaction_state"));
        assert!(!internal_topic(&b, "__vayu_schedule_state") && !internal_topic(&b, "orders"));
        // Internal topics never ack before fsync; ordinary ones may.
        for t in ["__consumer_offsets", "__vayu_schedule_state", "_schemas", crate::schedule::TOPIC] {
            assert!(flush_refused(&b, t, Some("10000")).is_some(), "{t}");
            assert!(flush_refused(&b, t, Some("1")).is_none() && flush_refused(&b, t, None).is_none(), "{t}");
        }
        assert!(flush_refused(&b, "orders", Some("10000")).is_none());
        let _ = std::fs::remove_dir_all(&dir);
    }

    /// The removed CDC's topics stay readable for vayu-connect's import, but not writable.
    #[tokio::test]
    async fn old_cdc_topics_are_kept() {
        use kafka_protocol::messages::delete_records_request::{DeleteRecordsPartition, DeleteRecordsTopic};
        let (b, dir) = test_broker("old-cdc");
        b.store.create_topic(CDC_STATE, 1).unwrap();
        let batch = client::encode_batch([(None, Some(Bytes::from_static(b"x")))], client::now_ms()).unwrap();
        let mut r = client::produce_request(CDC_STATE, vec![(0, batch)], -1);
        assert_eq!(schedule::reject_invalid(&b, &mut r)[0].1.error_code, INVALID_TOPIC_EXCEPTION);
        let del =
            DeleteTopicsRequest::default().with_topic_names(vec![TopicName(StrBytes::from_static_str(CDC_STATE))]);
        assert_eq!(
            crate::admin::delete_topics(&b, del, &mut quota::Mutations::unbounded()).await.responses[0].error_code,
            44
        );
        let p = DeleteRecordsPartition::default().with_offset(-1);
        let t = DeleteRecordsTopic::default().with_name(TopicName(StrBytes::from_static_str(CDC_STATE)));
        let req = DeleteRecordsRequest::default().with_topics(vec![t.with_partitions(vec![p])]);
        assert_eq!(crate::admin::delete_records(&b, req, 2).await.topics[0].partitions[0].error_code, 44);
        assert!(b.topic_info(CDC_STATE).is_some());
        let _ = std::fs::remove_dir_all(&dir);
    }

    /// Clients that vanish mid-frame or right after a produce (KafkaApis is unaffected:
    /// SocketServerTest.testClientDisconnectionUpdatesRequestMetrics / closing mid-request), and
    /// many connections at once (SocketServerTest.testMaxConnectionsPerIp-style load).
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn disconnects_and_many_connections() {
        let (b, dir) = test_broker("conns");
        b.store.create_topic("t", 1).unwrap();
        let addr = start(&b).await;
        // Half a frame, then EOF; a length bigger than the limit; then a produce whose reply is never read.
        let mut s = tokio::net::TcpStream::connect(&addr).await.unwrap();
        s.write_all(&[0, 0, 0, 100, 0, 18]).await.unwrap();
        drop(s);
        let mut s = tokio::net::TcpStream::connect(&addr).await.unwrap();
        s.write_all(&i32::MAX.to_be_bytes()).await.unwrap();
        drop(s);
        let batch = client::encode_batch([(None, Some(Bytes::from("x")))], 1).unwrap();
        let mut s = tokio::net::TcpStream::connect(&addr).await.unwrap();
        s.write_all(&frame(client::produce_request("t", vec![(0, batch)], -1), 9, 1)).await.unwrap();
        drop(s);
        // 500 concurrent clients all get answers.
        let mut tasks = tokio::task::JoinSet::new();
        for _ in 0..500 {
            let addr = addr.clone();
            tasks.spawn(async move {
                let mut c = Conn::connect(&addr).await.unwrap();
                c.metadata(Some(&["t"])).await.unwrap().topics.len()
            });
        }
        assert!(tasks.join_all().await.into_iter().all(|n| n == 1));
        let mut c = Conn::connect(&addr).await.unwrap();
        for _ in 0..100 {
            if c.list_offsets("t", &[0], -1).await.unwrap() == [1] {
                break;
            }
            tokio::time::sleep(std::time::Duration::from_millis(10)).await;
        }
        assert_eq!(c.list_offsets("t", &[0], -1).await.unwrap(), [1], "the orphaned produce became visible");
        let _ = std::fs::remove_dir_all(&dir);
    }

    /// Out of file descriptors: accept fails with EMFILE, the listener must survive it and serve
    /// again once fds free up (Kafka's Acceptor logs and keeps going). Runs in a child process
    /// with a low RLIMIT_NOFILE.
    #[test]
    fn accept_survives_fd_exhaustion() {
        let exe = std::env::current_exe().unwrap();
        let name = "server::tests::child_fd_exhaustion";
        let out = std::process::Command::new("sh")
            .arg("-c")
            .arg(format!("ulimit -n 256; exec \"$0\" --exact {name} --ignored --nocapture --test-threads=1"))
            .arg(exe)
            .env("VAYU_CHILD", name)
            .output()
            .unwrap();
        let stdout = String::from_utf8_lossy(&out.stdout);
        assert!(
            out.status.success() && stdout.contains("SERVED AFTER EMFILE"),
            "{stdout}\n{}",
            String::from_utf8_lossy(&out.stderr)
        );
    }

    #[tokio::test]
    #[ignore = "child process of accept_survives_fd_exhaustion"]
    async fn child_fd_exhaustion() {
        if std::env::var("VAYU_CHILD").as_deref() != Ok("server::tests::child_fd_exhaustion") {
            return;
        }
        let (b, dir) = test_broker("emfile");
        let addr = start(&b).await;
        // Use up the fds: every connection costs one here and one in the server.
        let mut held = vec![];
        while let Ok(Ok(s)) =
            tokio::time::timeout(std::time::Duration::from_millis(500), tokio::net::TcpStream::connect(&addr)).await
        {
            held.push(s);
            if held.len() > 400 {
                break;
            }
        }
        let mut hog = vec![];
        while let Ok(f) = std::fs::File::open("/dev/null") {
            hog.push(f);
        }
        tokio::time::sleep(std::time::Duration::from_millis(300)).await; // accept hits EMFILE meanwhile
        drop(hog);
        drop(held);
        tokio::time::sleep(std::time::Duration::from_millis(500)).await;
        let mut c =
            tokio::time::timeout(std::time::Duration::from_secs(5), Conn::connect(&addr)).await.unwrap().unwrap();
        assert!(!c.metadata(None).await.unwrap().brokers.is_empty());
        println!("SERVED AFTER EMFILE");
        let _ = std::fs::remove_dir_all(&dir);
    }

    /// Serves plaintext connections of `b` on a local port; returns its address.
    async fn listen(b: Arc<Broker>, dir: &std::path::Path) -> String {
        let sec = Arc::new(Security::open(dir, auth::Config::default()).unwrap());
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap().to_string();
        tokio::spawn(async move {
            loop {
                let (sock, peer) = listener.accept().await.unwrap();
                let (rd, wr) = sock.into_split();
                let sess = auth::Session::new(sec.clone(), "User:ANONYMOUS".into(), peer.ip(), 0, false);
                tokio::spawn(serve(b.clone(), rd, wr, sess));
            }
        });
        addr
    }

    /// A plaintext fetch sends records with sendfile: the frame must be byte for byte the one the
    /// copy path builds, for old and new versions and when max_bytes stops partway.
    #[cfg(target_os = "linux")]
    #[tokio::test]
    async fn zero_copy_fetch_matches_the_copy_path() {
        let (b, dir) = test_broker("zero-copy");
        b.store.create_topic("t", 2).unwrap();
        for i in 0..6 {
            let value = Bytes::from(vec![b'a' + i as u8; 300]);
            let batch = client::encode_batch([(None, Some(value))], client::now_ms()).unwrap();
            client_reply(&b, frame(client::produce_request("t", vec![(i % 2, batch)], -1), 3, 30)).await;
        }
        let addr = listen(b.clone(), &dir).await;
        let mut sock = tokio::net::TcpStream::connect(&addr).await.unwrap();
        for (version, max_bytes, isolation) in [(4, 1 << 20, 0), (12, 1 << 20, 0), (12, 700, 0), (11, 1 << 20, 1)] {
            let parts = (0..2)
                .map(|i| fetch_request::FetchPartition::default().with_partition(i).with_partition_max_bytes(1 << 20));
            let t = fetch_request::FetchTopic::default()
                .with_topic(client::topic_name("t"))
                .with_partitions(parts.collect());
            let req = FetchRequest::default().with_topics(vec![t]).with_max_bytes(max_bytes);
            let req = frame(req.with_isolation_level(isolation), version, 40);
            sock.write_all(&req).await.unwrap();
            let (_, wire) = response(&mut sock).await.unwrap();
            let copied = client_reply(&b, req).await.bytes;
            assert_eq!(&wire[..], &copied[4..], "v{version} max_bytes {max_bytes}");
            let r = FetchResponse::decode(&mut &wire[4 + (version >= 12) as usize..], version).unwrap();
            assert!(r.responses[0].partitions[0].records.as_ref().is_some_and(|r| r.len() > 300));
        }
        let _ = std::fs::remove_dir_all(dir);
    }

    /// compression.type=zstd: a gzip produce is stored as zstd, and a consumer gets valid batches
    /// with the records it sent, through the zero-copy (sendfile) and the copy fetch.
    #[tokio::test]
    async fn compression_type_batches_fetch_through_both_paths() {
        let (b, dir) = test_broker("compression-type");
        b.store.create_topic_with_configs("t", 1, &[("compression.type".into(), "zstd".into())]).unwrap();
        let sent: Vec<_> =
            (0..10).map(|i| (Some(Bytes::from(format!("k{i}"))), Some(Bytes::from(vec![b'v'; 200 + i])))).collect();
        let plain = client::encode_batch(sent.clone(), client::now_ms()).unwrap();
        let gzip = data::recompress(&plain, 1, None).unwrap();
        let r = client_reply(&b, frame(client::produce_request("t", vec![(0, gzip.into())], -1), 8, 30)).await;
        let r = ProduceResponse::decode(&mut &r.bytes[8..], 8).unwrap();
        assert_eq!(r.responses[0].partition_responses[0].error_code, 0);
        let addr = listen(b.clone(), &dir).await;
        let mut sock = tokio::net::TcpStream::connect(&addr).await.unwrap();
        let part = fetch_request::FetchPartition::default().with_partition(0).with_partition_max_bytes(1 << 20);
        let t = fetch_request::FetchTopic::default().with_topic(client::topic_name("t")).with_partitions(vec![part]);
        let req = frame(FetchRequest::default().with_topics(vec![t]).with_max_bytes(1 << 20), 12, 40);
        sock.write_all(&req).await.unwrap();
        let (_, wire) = response(&mut sock).await.unwrap();
        assert_eq!(&wire[..], &client_reply(&b, req).await.bytes[4..], "zero-copy matches the copy path");
        let r = FetchResponse::decode(&mut &wire[5..], 12).unwrap();
        let records = r.responses[0].partitions[0].records.clone().unwrap();
        assert_eq!(i16::from_be_bytes([records[21], records[22]]) & 7, 4, "stored as zstd");
        let got = client::decode(records).unwrap();
        let got: Vec<_> = got.into_iter().map(|r| (r.key, r.value)).collect();
        assert_eq!(got, sent);
        let _ = std::fs::remove_dir_all(dir);
    }

    /// A range past the end of its (truncated) file: sendfile hits EOF and the send fails instead
    /// of padding or hanging, so the connection drops (Kafka's FileRecords.writeTo).
    #[cfg(target_os = "linux")]
    #[tokio::test]
    async fn sendfile_past_a_truncated_end_fails() {
        let path = std::env::temp_dir().join(format!("vayu-sendfile-{}", std::process::id()));
        std::fs::write(&path, [7u8; 100]).unwrap();
        let file = Arc::new(std::fs::File::open(&path).unwrap());
        std::fs::remove_file(&path).unwrap();
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let mut peer = tokio::net::TcpStream::connect(listener.local_addr().unwrap()).await.unwrap();
        let (sock, _) = listener.accept().await.unwrap();
        let ok = data::FileRange { file: file.clone(), pos: 10, len: 90, records: 1 };
        send_file(&sock, &ok).await.unwrap();
        let mut got = [0u8; 90];
        peer.read_exact(&mut got).await.unwrap();
        assert_eq!(got, [7u8; 90]);
        let past = data::FileRange { file, pos: 50, len: 80, records: 1 };
        assert!(send_file(&sock, &past).await.unwrap_err().to_string().contains("truncated"));
    }

    /// Kafka's MemoryPool is drawn from as a request's bytes are read, and idle connections close
    /// (connections.max.idle.ms). Before, each connection that sent only a 100 MiB length
    /// reserved 100 MiB of the shared request pool for ever: six of them stalled every client.
    #[tokio::test]
    async fn connections_that_send_only_a_length_hold_no_request_memory() {
        let (b, dir) = test_broker("s2-length-only");
        let addr = listen(b, &dir).await;
        let mut idle = vec![];
        for _ in 0..6 {
            let mut s = tokio::net::TcpStream::connect(&addr).await.unwrap();
            s.write_all(&(100i32 << 20).to_be_bytes()).await.unwrap(); // length only, then nothing
            idle.push(s);
        }
        tokio::time::sleep(std::time::Duration::from_millis(300)).await;
        let mut s = tokio::net::TcpStream::connect(&addr).await.unwrap();
        s.write_all(&frame(ApiVersionsRequest::default(), 0, 7)).await.unwrap();
        let answered = tokio::time::timeout(std::time::Duration::from_secs(5), response(&mut s)).await;
        let _ = std::fs::remove_dir_all(&dir);
        assert_eq!(answered.ok().flatten().map(|r| r.0), Some(7), "ApiVersions answered");
    }

    /// One connection served over an in-memory stream, drawing request memory from `pool`.
    fn duplex_conn(
        b: Arc<Broker>,
        pool: Arc<tokio::sync::Semaphore>,
    ) -> (tokio::io::DuplexStream, tokio::task::JoinHandle<Result<()>>) {
        let (client, server) = tokio::io::duplex(64 << 10);
        let (rd, wr) = tokio::io::split(server);
        let sess = auth::Session::new(
            Arc::new(Security::disabled()),
            "User:ANONYMOUS".into(),
            std::net::Ipv4Addr::LOCALHOST.into(),
            0,
            false,
        );
        (client, tokio::spawn(serve_in(b, rd, wr, sess, pool)))
    }

    async fn answered(s: &mut tokio::io::DuplexStream) -> Option<i32> {
        tokio::time::timeout(std::time::Duration::from_secs(5), response(s)).await.ok().flatten().map(|r| r.0)
    }

    /// connections.max.idle.ms (Kafka: 10 min): a connection with no request or reply for that long
    /// is closed, whatever its listener's protocol. Before, it stayed open (and held its fd) for ever.
    #[tokio::test(start_paused = true)]
    async fn idle_connection_closes_after_connections_max_idle_ms() {
        let (b, dir) = test_broker("a4-idle");
        let (mut c, task) = duplex_conn(b, request_bytes());
        let idle = std::time::Duration::from_millis(DEFAULT_CONNECTIONS_MAX_IDLE_MS as u64);
        c.write_all(&frame(ApiVersionsRequest::default(), 0, 7)).await.unwrap();
        assert_eq!(answered(&mut c).await, Some(7));
        tokio::time::sleep(idle - std::time::Duration::from_secs(1)).await;
        c.write_all(&frame(ApiVersionsRequest::default(), 0, 8)).await.unwrap();
        assert_eq!(answered(&mut c).await, Some(8), "a request restarts the idle time");
        tokio::time::sleep(idle - std::time::Duration::from_secs(1)).await;
        assert!(!task.is_finished(), "open before connections.max.idle.ms");
        tokio::time::sleep(std::time::Duration::from_secs(2)).await;
        let r = tokio::time::timeout(std::time::Duration::from_secs(1), c.read(&mut [0u8; 1])).await;
        let _ = std::fs::remove_dir_all(&dir);
        assert!(matches!(r, Ok(Ok(0))), "idle connection still open: {r:?}");
    }

    /// An ApiVersions v0 frame padded with zeros to `len` bytes (padding is ignored).
    fn padded(cid: i32, len: usize) -> Vec<u8> {
        let mut f = frame(ApiVersionsRequest::default(), 0, cid);
        f.resize(len, 0);
        let n = (len - 4) as i32;
        f[..4].copy_from_slice(&n.to_be_bytes());
        f
    }

    /// Kafka mutes a connection from a request until its response is sent (SocketServer), so one
    /// connection holds one request's memory at most. Before, requests pipelined behind a reply that
    /// never comes (a fetch waiting for ever) kept theirs, and one connection drained the pool.
    #[tokio::test(start_paused = true)]
    async fn one_connection_holds_one_request_of_memory() {
        let (b, dir) = test_broker("a4-mute");
        b.store.create_topic("t", 1).unwrap();
        let size = 4 << 20;
        let pool = Arc::new(tokio::sync::Semaphore::new(size));
        let (mut a, _ta) = duplex_conn(b.clone(), pool.clone());
        let p = fetch_request::FetchPartition::default().with_partition(0).with_partition_max_bytes(1 << 20);
        let t = fetch_request::FetchTopic::default().with_topic(client::topic_name("t")).with_partitions(vec![p]);
        let fetch = FetchRequest::default().with_topics(vec![t]).with_max_wait_ms(i32::MAX).with_min_bytes(1);
        let fetch = frame(fetch.with_max_bytes(1 << 20), 4, 1);
        a.write_all(&fetch).await.unwrap();
        let _writer = tokio::spawn(async move {
            for cid in 2..6 {
                a.write_all(&padded(cid, 1 << 20)).await.unwrap();
            }
            a
        });
        tokio::time::sleep(std::time::Duration::from_secs(1)).await;
        let held = size - pool.available_permits();
        assert!(held <= fetch.len(), "one connection holds {held} bytes of requests");
        let (mut c, _tc) = duplex_conn(b, pool);
        c.write_all(&frame(ApiVersionsRequest::default(), 0, 7)).await.unwrap();
        let _ = std::fs::remove_dir_all(&dir);
        assert_eq!(answered(&mut c).await, Some(7), "another client is answered");
    }

    /// A produce frees its request bytes once appended, before its ack, so a connection keeps
    /// pipelining produces while their fsyncs run (the connection is muted only while they live).
    #[tokio::test]
    async fn handled_produce_keeps_no_request_bytes() {
        struct Flagged(Vec<u8>, Arc<std::sync::atomic::AtomicBool>);
        impl AsRef<[u8]> for Flagged {
            fn as_ref(&self) -> &[u8] {
                &self.0
            }
        }
        impl Drop for Flagged {
            fn drop(&mut self) {
                self.1.store(true, Relaxed);
            }
        }
        let (b, dir) = test_broker("a4-produce");
        b.store.create_topic("t", 1).unwrap();
        let session = auth::Session::new(
            Arc::new(Security::disabled()),
            "User:ANONYMOUS".into(),
            std::net::Ipv4Addr::LOCALHOST.into(),
            0,
            false,
        );
        let batch = client::encode_batch([(None, Some(Bytes::from_static(b"v")))], client::now_ms()).unwrap();
        let parts = [("t", 0), ("t", 5), ("unknown", 0)]; // appended, no such partition, no such topic
        for (topic, partition) in parts {
            let req = frame(client::produce_request(topic, vec![(partition, batch.clone())], -1), 3, 30);
            let freed = Arc::new(std::sync::atomic::AtomicBool::new(false));
            let bytes = Bytes::from_owner(Flagged(req[4..].to_vec(), freed.clone()));
            let reply = handle(&b, &session, share::next_conn_id(), bytes).await.unwrap();
            assert!(freed.load(Relaxed), "{topic}-{partition}: request bytes kept until the ack");
            reply.await.unwrap();
        }
        let _ = std::fs::remove_dir_all(&dir);
    }

    /// Requests pipelined behind a slow reply still go ahead when they hold no request memory
    /// once handled: their replies come back in order.
    #[tokio::test(start_paused = true)]
    async fn handled_requests_still_pipeline_behind_a_slow_reply() {
        let (b, dir) = test_broker("a4-pipeline");
        let size = 4 << 20;
        let pool = Arc::new(tokio::sync::Semaphore::new(size));
        let (mut a, _ta) = duplex_conn(b, pool.clone());
        let fetch = FetchRequest::default().with_max_wait_ms(3_000).with_min_bytes(1);
        a.write_all(&frame(fetch, 4, 1)).await.unwrap();
        for cid in 2..6 {
            a.write_all(&padded(cid, 1 << 20)).await.unwrap();
        }
        tokio::time::sleep(std::time::Duration::from_secs(1)).await;
        assert_eq!(pool.available_permits(), size, "nothing held while the fetch waits");
        for cid in 1..6 {
            assert_eq!(answered(&mut a).await, Some(cid));
        }
        let _ = std::fs::remove_dir_all(&dir);
    }

    /// A request body draws request memory as its bytes arrive (Kafka's MemoryPool is drawn from
    /// while reading). Before, each started frame reserved 64 KiB up front, so many connections
    /// that sent a length and one byte drained the pool and every other client stalled.
    #[tokio::test(start_paused = true)]
    async fn slow_request_bodies_hold_only_what_arrived() {
        let (b, dir) = test_broker("a4-slow-bodies");
        let size = 1 << 20;
        let pool = Arc::new(tokio::sync::Semaphore::new(size));
        let mut slow = vec![];
        for _ in 0..32 {
            let (mut s, task) = duplex_conn(b.clone(), pool.clone());
            s.write_all(&(100i32 << 20).to_be_bytes()).await.unwrap();
            s.write_all(&[0]).await.unwrap();
            slow.push((s, task));
        }
        tokio::time::sleep(std::time::Duration::from_secs(1)).await;
        let held = size - pool.available_permits();
        assert!(held <= 32 * 2, "32 one-byte bodies hold {held} bytes");
        let (mut c, _tc) = duplex_conn(b, pool);
        c.write_all(&frame(ApiVersionsRequest::default(), 0, 7)).await.unwrap();
        let _ = std::fs::remove_dir_all(&dir);
        assert_eq!(answered(&mut c).await, Some(7), "another client is answered");
    }

    /// BODY_TIMEOUT bounds the whole frame: a body trickling in a byte at a time is dropped.
    #[tokio::test(start_paused = true)]
    async fn trickling_request_body_closes_after_body_timeout() {
        let (b, dir) = test_broker("a4-trickle");
        let (mut s, task) = duplex_conn(b, request_bytes());
        s.write_all(&1000i32.to_be_bytes()).await.unwrap();
        for _ in 0..3 {
            let _ = s.write_all(&[0]).await; // fails once the broker closed the connection
            tokio::time::sleep(BODY_TIMEOUT / 2 + std::time::Duration::from_secs(1)).await;
        }
        let _ = std::fs::remove_dir_all(&dir);
        assert!(task.is_finished(), "a frame open for {:?}", BODY_TIMEOUT * 3 / 2);
    }

    /// A request whose body stops arriving is dropped after BODY_TIMEOUT, releasing what it held.
    #[tokio::test(start_paused = true)]
    async fn stalled_request_body_closes_the_connection() {
        let (b, dir) = test_broker("s2-stalled");
        let addr = listen(b, &dir).await;
        let mut s = tokio::net::TcpStream::connect(&addr).await.unwrap();
        s.write_all(&1000i32.to_be_bytes()).await.unwrap();
        s.write_all(&[0; 10]).await.unwrap();
        let start = tokio::time::Instant::now();
        let mut buf = [0u8; 1];
        assert_eq!(s.read(&mut buf).await.unwrap(), 0, "closed by the broker");
        assert!(start.elapsed() >= BODY_TIMEOUT);
        let _ = std::fs::remove_dir_all(&dir);
    }
}
