// SPDX-License-Identifier: AGPL-3.0-only
// Copyright (c) 2026 Cubiconix Technologies Private Limited

//! Shared by the HTTP servers (admin API, Schema Registry, HTTP Proxy, MCP): `serve` with its
//! timeouts and connection cap; Host and Origin checks against DNS rebinding and cross-site
//! requests, and HTTP Basic with SASL users.

use std::net::SocketAddr;
use std::pin::Pin;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering::Relaxed};
use std::task::{Context, Poll};
use std::time::Duration;

use base64::Engine;
use hyper::body::{Body, Incoming};
use hyper::{Request, Response, header};
use hyper_util::rt::{TokioExecutor, TokioIo, TokioTimer};
use hyper_util::server::conn::auto::Builder;
use tokio::io::{AsyncRead, AsyncWrite, ReadBuf};
use tokio::time::Instant;

use super::Security;

/// Request headers must arrive within this, counted from when the connection waits for them, so
/// an idle HTTP/1 keep-alive connection closes after it too (hyper's default, which needs a timer).
const HEADER_READ_TIMEOUT: Duration = Duration::from_secs(30);
/// A connection that reads and writes nothing for this long is closed, whatever its protocol (an
/// HTTP/2 connection has no header timeout). The longest request, a proxy records poll, waits 30 s.
const IDLE_TIMEOUT: Duration = Duration::from_secs(120);
// Limit: open connections per HTTP server; past it new ones are closed. Make it a flag when a
// deployment needs more.
const MAX_CONNECTIONS: usize = 1024;
const TLS_HANDSHAKE_TIMEOUT: Duration = Duration::from_secs(10);

type BoxError = Box<dyn std::error::Error + Send + Sync>;

/// Serves HTTP/1 and HTTP/2 on `listener`, over TLS with `tls`: `service(peer)` answers each
/// connection's requests. Never returns: an accept error (out of fds) is logged and retried, as
/// Kafka's Acceptor does.
pub(crate) async fn serve<F, S, B>(
    listener: tokio::net::TcpListener,
    tls: Option<tokio_rustls::TlsAcceptor>,
    what: &'static str,
    service: F,
) -> std::convert::Infallible
where
    F: Fn(SocketAddr) -> S,
    S: hyper::service::Service<Request<Incoming>, Response = Response<B>> + Send + 'static,
    S::Future: Send + 'static,
    S::Error: Into<BoxError>,
    B: Body + Send + 'static,
    B::Data: Send,
    B::Error: Into<BoxError>,
{
    serve_capped(listener, tls, what, service, MAX_CONNECTIONS).await
}

async fn serve_capped<F, S, B>(
    listener: tokio::net::TcpListener,
    tls: Option<tokio_rustls::TlsAcceptor>,
    what: &'static str,
    service: F,
    max: usize,
) -> std::convert::Infallible
where
    F: Fn(SocketAddr) -> S,
    S: hyper::service::Service<Request<Incoming>, Response = Response<B>> + Send + 'static,
    S::Future: Send + 'static,
    S::Error: Into<BoxError>,
    B: Body + Send + 'static,
    B::Data: Send,
    B::Error: Into<BoxError>,
{
    let slots = Arc::new(tokio::sync::Semaphore::new(max));
    loop {
        let (sock, peer) = match listener.accept().await {
            Ok(c) => c,
            Err(e) => {
                tracing::warn!("{what} accept: {e}");
                tokio::time::sleep(Duration::from_millis(100)).await;
                continue;
            }
        };
        let Ok(slot) = slots.clone().try_acquire_owned() else {
            tracing::debug!("{what}: connection from {peer} closed, {max} already open");
            continue;
        };
        let (svc, tls) = (service(peer), tls.clone());
        tokio::spawn(async move {
            let _slot = slot;
            match tls {
                None => connection(sock, svc).await,
                Some(a) => {
                    if let Ok(Ok(s)) = tokio::time::timeout(TLS_HANDSHAKE_TIMEOUT, a.accept(sock)).await {
                        connection(s, svc).await
                    }
                }
            }
        });
    }
}

/// One connection, closed after IDLE_TIMEOUT without a byte either way.
async fn connection<I, S, B>(io: I, svc: S)
where
    I: AsyncRead + AsyncWrite + Unpin + Send + 'static,
    S: hyper::service::Service<Request<Incoming>, Response = Response<B>> + Send + 'static,
    S::Future: Send + 'static,
    S::Error: Into<BoxError>,
    B: Body + Send + 'static,
    B::Data: Send,
    B::Error: Into<BoxError>,
{
    let opened = Instant::now();
    let last = Arc::new(AtomicU64::new(0));
    let io = Watched { io, opened, last: last.clone() };
    let mut builder = Builder::new(TokioExecutor::new());
    builder.http1().timer(TokioTimer::new()).header_read_timeout(HEADER_READ_TIMEOUT);
    let conn = builder.serve_connection(TokioIo::new(io), svc);
    let idle = async {
        loop {
            let at = opened + Duration::from_millis(last.load(Relaxed)) + IDLE_TIMEOUT;
            if Instant::now() >= at {
                return;
            }
            tokio::time::sleep_until(at).await;
        }
    };
    tokio::select! {
        _ = conn => {}
        () = idle => {}
    }
}

/// An I/O stream that notes when it last read or wrote a byte.
struct Watched<T> {
    io: T,
    opened: Instant,
    /// Milliseconds since `opened`.
    last: Arc<AtomicU64>,
}

impl<T> Watched<T> {
    fn touch(&self) {
        self.last.store(self.opened.elapsed().as_millis() as u64, Relaxed);
    }
}

impl<T: AsyncRead + Unpin> AsyncRead for Watched<T> {
    fn poll_read(mut self: Pin<&mut Self>, cx: &mut Context<'_>, buf: &mut ReadBuf<'_>) -> Poll<std::io::Result<()>> {
        let before = buf.filled().len();
        let r = Pin::new(&mut self.io).poll_read(cx, buf);
        if buf.filled().len() > before {
            self.touch();
        }
        r
    }
}

impl<T: AsyncWrite + Unpin> AsyncWrite for Watched<T> {
    fn poll_write(mut self: Pin<&mut Self>, cx: &mut Context<'_>, buf: &[u8]) -> Poll<std::io::Result<usize>> {
        let r = Pin::new(&mut self.io).poll_write(cx, buf);
        if matches!(r, Poll::Ready(Ok(n)) if n > 0) {
            self.touch();
        }
        r
    }

    fn poll_write_vectored(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        bufs: &[std::io::IoSlice<'_>],
    ) -> Poll<std::io::Result<usize>> {
        let r = Pin::new(&mut self.io).poll_write_vectored(cx, bufs);
        if matches!(r, Poll::Ready(Ok(n)) if n > 0) {
            self.touch();
        }
        r
    }

    fn is_write_vectored(&self) -> bool {
        self.io.is_write_vectored()
    }

    fn poll_flush(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<std::io::Result<()>> {
        Pin::new(&mut self.io).poll_flush(cx)
    }

    fn poll_shutdown(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<std::io::Result<()>> {
        Pin::new(&mut self.io).poll_shutdown(cx)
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

/// The SASL user of a valid `Authorization: Basic` header.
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

#[cfg(test)]
mod tests {
    use super::*;
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    use tokio::net::TcpStream;

    /// A server answering "ok" to everything, with at most `max` connections.
    async fn listening(max: usize) -> SocketAddr {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let service = |_| {
            hyper::service::service_fn(|_| async {
                Ok::<_, std::convert::Infallible>(Response::new(http_body_util::Full::new(bytes::Bytes::from("ok"))))
            })
        };
        tokio::spawn(serve_capped(listener, None, "test", service, max));
        addr
    }

    /// HTTP/2 has no header timeout: a connection that goes quiet after the preface is closed
    /// after IDLE_TIMEOUT.
    #[tokio::test(start_paused = true)]
    async fn quiet_http2_connection_closes() {
        let mut s = TcpStream::connect(listening(8).await).await.unwrap();
        s.write_all(b"PRI * HTTP/2.0\r\n\r\nSM\r\n\r\n").await.unwrap();
        // Let the kernel deliver the bytes before paused time can jump (see admin_api tests).
        std::thread::sleep(std::time::Duration::from_millis(200));
        let start = Instant::now();
        let r = tokio::time::timeout(IDLE_TIMEOUT * 2, s.read_to_end(&mut vec![])).await;
        assert!(matches!(r, Ok(Ok(_))), "still open: {r:?}");
        assert!(start.elapsed() >= IDLE_TIMEOUT, "closed after {:?}", start.elapsed());
    }

    /// An idle HTTP/1 keep-alive connection is closed after HEADER_READ_TIMEOUT.
    #[tokio::test(start_paused = true)]
    async fn idle_keep_alive_closes() {
        let mut s = TcpStream::connect(listening(8).await).await.unwrap();
        s.write_all(b"GET / HTTP/1.1\r\nHost: localhost\r\n\r\n").await.unwrap();
        // Let the kernel deliver the bytes before paused time can jump (see admin_api tests).
        std::thread::sleep(std::time::Duration::from_millis(200));
        let start = Instant::now();
        let mut got = vec![];
        let r = tokio::time::timeout(IDLE_TIMEOUT, s.read_to_end(&mut got)).await;
        assert!(matches!(r, Ok(Ok(_))), "still open: {r:?}");
        assert!(got.starts_with(b"HTTP/1.1 200"), "{}", String::from_utf8_lossy(&got));
        assert!(start.elapsed() >= HEADER_READ_TIMEOUT, "closed after {:?}", start.elapsed());
    }

    /// Past the cap a new connection is closed at once; one slot freed, the next is served.
    #[tokio::test]
    async fn connections_past_the_cap_are_closed() {
        let addr = listening(2).await;
        let held = [TcpStream::connect(addr).await.unwrap(), TcpStream::connect(addr).await.unwrap()];
        let mut over = TcpStream::connect(addr).await.unwrap();
        let r = tokio::time::timeout(Duration::from_secs(5), over.read_to_end(&mut vec![])).await;
        assert!(matches!(r, Ok(Ok(0))), "{r:?}");
        drop(held);
        for _ in 0..100 {
            let mut s = TcpStream::connect(addr).await.unwrap();
            s.write_all(b"GET / HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n").await.unwrap();
            let mut got = vec![];
            let _ = s.read_to_end(&mut got).await;
            if got.starts_with(b"HTTP/1.1 200") {
                return;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        panic!("no connection served after the others closed");
    }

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
}
