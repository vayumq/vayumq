// SPDX-License-Identifier: AGPL-3.0-only
// Copyright (c) 2026 Cubiconix Technologies Private Limited

//! Node-to-node transport on the `--peers` address, one request at a time per connection.
//! Request `u32 len | u8 kind | body`, reply `u32 len | body`. Bodies are JSON, except that a
//! replica fetch reply is `u32 json_len | JSON | record batches` (batches go as stored), and a
//! FETCH_MANY reply `u32 json_len | JSON [[answer, records length], ...] | each one's batches`.
//!
//! With `use_tls` (cluster certificates given) every connection is mutual TLS: both ends present a
//! certificate signed by the cluster CA, and the server also checks that the client's principal
//! (`User:<subject DN>`) may act as a broker, as Kafka requires CLUSTER_ACTION on the cluster for
//! inter-broker and controller requests (`KafkaApis`, `ControllerApis`). Without it the port is
//! plain TCP and unauthenticated, like Kafka's PLAINTEXT controller listener.

use std::future::Future;
use std::io;
use std::net::IpAddr;
use std::sync::{Arc, OnceLock};
use std::time::Duration;

use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};

pub const RAFT_APPEND: u8 = 1;
pub const RAFT_VOTE: u8 = 2;
pub const RAFT_PRE_VOTE: u8 = 3;
pub const RAFT_SNAPSHOT: u8 = 4;
/// A metadata command for the controller (the Raft leader).
pub const PROPOSE: u8 = 5;
/// A broker's heartbeat to the controller.
pub const HEARTBEAT: u8 = 6;
/// A follower fetching from a partition leader.
pub const FETCH: u8 = 7;
/// Transactions: produce verification to the coordinator, markers to partition leaders (`crate::txn`).
pub const TXN: u8 = 8;
/// A heartbeat that also carries the metadata level the node supports (older controllers close
/// the connection on it; the node then falls back to HEARTBEAT).
pub const HEARTBEAT_LEVEL: u8 = 9;
/// "Who are you": (node id, supported metadata level, has no Raft state yet, and whether the
/// metadata has the asker as a broker; the body is the asker's id or empty).
pub const NODE_INFO: u8 = 10;
/// Add or remove a node (Raft membership + broker registration), for the controller.
pub const MEMBERSHIP: u8 = 11;
/// The controller's view of the quorum (DescribeQuorum).
pub const QUORUM: u8 = 12;
/// A partition leader reading/writing share-group state at the group coordinator (share.rs).
pub const SHARE: u8 = 13;
/// One Kafka request on behalf of a principal, answered by this node as if it came in on its own
/// listener (Kafka's EnvelopeRequest, KIP-590): body `u32 header_len | {"principal": ..} | request`,
/// reply the response frame. The HTTP Proxy uses it to reach partition leaders and group
/// coordinators as the logged-in user. It trusts the internal port as Raft and PROPOSE already do.
pub const FORWARD: u8 = 14;
/// The scheduler reading or appending on a partition leader (`crate::schedule`).
pub const SCHEDULE: u8 = 15;
/// A scheduler's source and destination metadata check against the quorum.
pub const SCHEDULE_METADATA: u8 = 16;
// 17 and 18 were the in-broker CDC (removed in 0.6); never reuse them, a 0.5 node may still send
// them. They now get "unknown internal request kind" and a closed connection.
/// Bounded reads of leader high watermarks for the group coordinator's `/metrics` scrape.
pub const LAG_ENDS: u8 = 19;
/// One JSON audit event for the leader of __vayu_audit-0.
pub const AUDIT: u8 = 20;
/// Quorum-confirmed heartbeat. Reply: required applied Raft index, or null on refusal.
pub const LEASE_HEARTBEAT: u8 = 21;
/// Invalidate the lease and outstanding grants before moving live leadership.
pub const RESIGN: u8 = 22;
/// The controller lets a node with an empty data dir take part in Raft (`Cluster::admitted`).
pub const ADMIT: u8 = 23;
/// Controlled shutdown: a stopping broker (body: its id), already resigned, asks to be fenced.
pub const SHUTDOWN: u8 = 24;
/// Raft leadership transfer (openraft `TransferLeaderRequest`), sent by a stopping controller.
pub const RAFT_TRANSFER: u8 = 25;
/// A follower's fetch of many partitions from one leader (`cluster::Fetcher`), metadata level 11.
pub const FETCH_MANY: u8 = 26;

/// Snapshots and fetch replies fit well below this.
const MAX_FRAME: usize = 256 << 20;
const TLS_HANDSHAKE_TIMEOUT: Duration = Duration::from_secs(10);

/// Mutual TLS for the internal port.
pub struct Tls {
    pub server: Arc<rustls::ServerConfig>,
    pub client: Arc<rustls::ClientConfig>,
    pub mapper: crate::auth::principal::Mapper,
    /// May this principal, connecting from this address, act as a broker?
    pub authorize: Box<dyn Fn(&str, IpAddr) -> bool + Send + Sync>,
}

/// Limit: process-wide (one broker per process), like schedule::STATS
static TLS: OnceLock<Tls> = OnceLock::new();

/// From now on every internal connection, in and out, is mutual TLS. Call before `serve`/`Conn`.
pub fn use_tls(t: Tls) {
    let _ = TLS.set(t);
}

trait Io: AsyncRead + AsyncWrite + Unpin + Send + Sync {}
impl<T: AsyncRead + AsyncWrite + Unpin + Send + Sync> Io for T {}

/// A lazily (re)connected client connection to one peer.
pub struct Conn {
    addr: String,
    sock: Option<Box<dyn Io>>,
}

/// The host part of `host:port` / `[v6]:port`, as the name the peer's certificate must carry.
fn host_of(addr: &str) -> &str {
    let h = addr.rsplit_once(':').map_or(addr, |(h, _)| h);
    h.strip_prefix('[').and_then(|h| h.strip_suffix(']')).unwrap_or(h)
}

async fn connect(addr: &str) -> io::Result<Box<dyn Io>> {
    let s = TcpStream::connect(addr).await?;
    s.set_nodelay(true)?;
    let Some(t) = TLS.get() else {
        return Ok(Box::new(s));
    };
    let name = rustls_pki_types::ServerName::try_from(host_of(addr).to_string())
        .map_err(|e| io::Error::other(format!("{addr}: not a valid TLS server name: {e}")))?;
    let tls = tokio_rustls::TlsConnector::from(t.client.clone()).connect(name, s).await?;
    Ok(Box::new(tls))
}

impl Conn {
    pub fn new(addr: String) -> Conn {
        Conn { addr, sock: None }
    }

    /// One request/reply; any error or timeout drops the connection (the next call reconnects).
    pub async fn call(&mut self, kind: u8, body: &[u8], timeout: Duration) -> io::Result<Vec<u8>> {
        match tokio::time::timeout(timeout, self.exchange(kind, body)).await {
            Ok(Ok(v)) => Ok(v),
            Ok(Err(e)) => {
                self.sock = None;
                Err(e)
            }
            Err(_) => {
                self.sock = None;
                Err(io::Error::new(io::ErrorKind::TimedOut, format!("{} timed out", self.addr)))
            }
        }
    }

    async fn exchange(&mut self, kind: u8, body: &[u8]) -> io::Result<Vec<u8>> {
        if self.sock.is_none() {
            self.sock = Some(connect(&self.addr).await?);
        }
        let s = self.sock.as_mut().expect("invariant: connected above");
        let mut req = Vec::with_capacity(body.len() + 5);
        req.extend(((body.len() + 1) as u32).to_be_bytes());
        req.push(kind);
        req.extend_from_slice(body);
        s.write_all(&req).await?;
        let len = s.read_u32().await? as usize;
        if len > MAX_FRAME {
            return Err(io::Error::other(format!("reply of {len} bytes from {}", self.addr)));
        }
        // Not zeroed first: a fetch reply can be megabytes.
        let mut out = Vec::with_capacity(len);
        while out.len() < len {
            if (&mut *s).take((len - out.len()) as u64).read_buf(&mut out).await? == 0 {
                return Err(io::ErrorKind::UnexpectedEof.into());
            }
        }
        Ok(out)
    }
}

/// Writes `u32 len | body` without copying the body behind its length.
async fn write_frame(sock: &mut (impl AsyncWrite + Unpin), body: &[u8]) -> io::Result<()> {
    let len = (body.len() as u32).to_be_bytes();
    let mut bufs = [io::IoSlice::new(&len), io::IoSlice::new(body)];
    let mut left = &mut bufs[..];
    while !left.is_empty() {
        match sock.write_vectored(left).await? {
            0 => return Err(io::ErrorKind::WriteZero.into()),
            n => io::IoSlice::advance_slices(&mut left, n),
        }
    }
    Ok(())
}

/// Serves `handle(kind, body) -> reply` on every connection; a handler error closes it.
pub async fn serve<F, Fut>(listener: TcpListener, handle: F) -> io::Result<()>
where
    F: Fn(u8, Vec<u8>) -> Fut + Send + Sync + 'static,
    Fut: Future<Output = io::Result<Vec<u8>>> + Send,
{
    let handle = Arc::new(handle);
    loop {
        let (sock, peer) = match listener.accept().await {
            Ok(c) => c,
            Err(e) => {
                tracing::warn!("internal listener accept: {e}");
                tokio::time::sleep(Duration::from_millis(100)).await;
                continue;
            }
        };
        let _ = sock.set_nodelay(true);
        let handle = handle.clone();
        tokio::spawn(async move {
            let res = match TLS.get() {
                None => session(sock, &*handle).await,
                Some(t) => match accept(t, sock, peer.ip()).await {
                    Ok(tls) => session(tls, &*handle).await,
                    Err(e) => {
                        // Refused before any request is read: an unauthenticated peer can't
                        // make the server allocate a frame or touch Raft.
                        tracing::warn!("internal connection from {peer} refused: {e}");
                        return;
                    }
                },
            };
            if let Err(e) = res {
                tracing::debug!("internal connection from {peer}: {e}");
            }
        });
    }
}

/// TLS handshake (the client must present a certificate the cluster CA signed), then the
/// broker check on the certificate's principal.
async fn accept(t: &Tls, sock: TcpStream, ip: IpAddr) -> io::Result<impl Io + use<>> {
    let acceptor = tokio_rustls::TlsAcceptor::from(t.server.clone());
    let tls = tokio::time::timeout(TLS_HANDSHAKE_TIMEOUT, acceptor.accept(sock))
        .await
        .map_err(|_| io::Error::new(io::ErrorKind::TimedOut, "TLS handshake timed out"))??;
    // Kafka SslChannelBuilder uses the same mapper on inter-broker SSL listeners.
    let cert = tls
        .get_ref()
        .1
        .peer_certificates()
        .and_then(|c| c.first())
        .ok_or_else(|| io::Error::other("no client certificate"))?;
    let principal = t.mapper.principal(cert).map_err(io::Error::other)?;
    if !(t.authorize)(&principal, ip) {
        return Err(io::Error::new(
            io::ErrorKind::PermissionDenied,
            format!(
                "{principal} may not act as a broker (add it to --super-users, or allow ClusterAction on the cluster)"
            ),
        ));
    }
    Ok(tls)
}

/// Requests and replies on one connection until the peer closes it.
async fn session<F, Fut>(mut sock: impl AsyncRead + AsyncWrite + Unpin, handle: &F) -> io::Result<()>
where
    F: Fn(u8, Vec<u8>) -> Fut,
    Fut: Future<Output = io::Result<Vec<u8>>>,
{
    loop {
        let len = match sock.read_u32().await {
            Ok(n) => n as usize,
            Err(e) if e.kind() == io::ErrorKind::UnexpectedEof => return Ok(()),
            Err(e) => return Err(e),
        };
        if len == 0 || len > MAX_FRAME {
            return Err(io::Error::other(format!("bad frame length {len}")));
        }
        let mut buf = vec![0u8; len];
        sock.read_exact(&mut buf).await?;
        let kind = buf[0];
        buf.remove(0);
        let reply = handle(kind, buf).await?;
        write_frame(&mut sock, &reply).await?;
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn tls_server_name_is_the_peer_host() {
        assert_eq!(host_of("node1.internal:9193"), "node1.internal");
        assert_eq!(host_of("10.0.0.5:9193"), "10.0.0.5");
        assert_eq!(host_of("[fd00::5]:9193"), "fd00::5");
    }

    #[tokio::test]
    async fn request_reply_and_reconnect() {
        let l = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = l.local_addr().unwrap().to_string();
        tokio::spawn(serve(l, |kind, body| async move {
            if kind == 9 {
                return Err(io::Error::other("closing"));
            }
            Ok([vec![kind], body].concat())
        }));
        let mut c = Conn::new(addr);
        assert_eq!(c.call(1, b"abc", Duration::from_secs(5)).await.unwrap(), b"\x01abc");
        assert!(c.call(9, b"", Duration::from_secs(5)).await.is_err()); // server closed it
        assert_eq!(c.call(2, b"", Duration::from_secs(5)).await.unwrap(), b"\x02"); // reconnected
    }
}
