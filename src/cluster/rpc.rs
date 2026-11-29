// SPDX-License-Identifier: AGPL-3.0-only
// Copyright (c) 2026 VayuMQ authors

//! Node-to-node transport on the `--peers` address: plain TCP, one request at a time per
//! connection. Request `u32 len | u8 kind | body`, reply `u32 len | body`. Bodies are JSON, except
//! that a replica fetch reply is `u32 json_len | JSON | record batches` (batches go as stored).
//!
//! The port is unauthenticated, like Kafka's PLAINTEXT controller listener: keep it on a private
//! network. // Limit: no TLS/auth on the internal port; mTLS with the --ssl-* certs when needed

use std::future::Future;
use std::io;
use std::sync::Arc;
use std::time::Duration;

use tokio::io::{AsyncReadExt, AsyncWriteExt};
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

/// Snapshots and fetch replies fit well below this.
const MAX_FRAME: usize = 256 << 20;

/// A lazily (re)connected client connection to one peer.
pub struct Conn {
    addr: String,
    sock: Option<TcpStream>,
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
            let s = TcpStream::connect(&self.addr).await?;
            s.set_nodelay(true)?;
            self.sock = Some(s);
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
        let mut out = vec![0u8; len];
        s.read_exact(&mut out).await?;
        Ok(out)
    }
}

/// Serves `handle(kind, body) -> reply` on every connection; a handler error closes it.
pub async fn serve<F, Fut>(listener: TcpListener, handle: F) -> io::Result<()>
where
    F: Fn(u8, Vec<u8>) -> Fut + Send + Sync + 'static,
    Fut: Future<Output = io::Result<Vec<u8>>> + Send,
{
    let handle = Arc::new(handle);
    loop {
        let (mut sock, peer) = match listener.accept().await {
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
            let res: io::Result<()> = async {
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
                    let mut out = Vec::with_capacity(reply.len() + 4);
                    out.extend((reply.len() as u32).to_be_bytes());
                    out.extend(reply);
                    sock.write_all(&out).await?;
                }
            }
            .await;
            if let Err(e) = res {
                tracing::debug!("internal connection from {peer}: {e}");
            }
        });
    }
}

#[cfg(test)]
mod tests {
    use super::*;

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
