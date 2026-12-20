// SPDX-License-Identifier: AGPL-3.0-only
// Copyright (c) 2026 Cubiconix Technologies Private Limited

//! The small part of the Postgres frontend/backend protocol CDC needs, on plain tokio: startup
//! (optionally in logical replication mode), SCRAM-SHA-256 / cleartext / trust auth, the simple
//! query protocol (text results) and CopyBoth for `START_REPLICATION`.
//!
//! Why not a crate: tokio-postgres has no replication mode, the maintained replication crates
//! (`pgwire-replication`, forks of rust-postgres) only cover the stream and would still need a
//! second SQL client for snapshots. The subset below is ~300 lines on deps we already have
//! (SCRAM comes from `auth::scram::ScramClient`, which follows RFC 5802/7677 as Postgres does).
//!
//! References (postgresql.org/docs/17): protocol-flow.html (startup, simple query, COPY),
//! protocol-message-formats.html (every message below), sasl-authentication.html (SCRAM, the
//! user name in client-first is ignored), protocol-replication.html (`replication=database`,
//! CopyBoth, XLogData / keepalive / standby status).
// Limit: no TLS to Postgres yet (sslmode=require); add rustls with a server-cert verifier when needed.
// Limit: no MD5 auth (ring has no MD5; Postgres 18 deprecates it); SCRAM is the default since Postgres 14.

use std::time::Duration;

use anyhow::{Context, Result, bail};
use bytes::{Buf, BufMut, Bytes, BytesMut};
use tokio::io::{AsyncReadExt, AsyncWriteExt, BufReader};
use tokio::net::TcpStream;
use tokio::net::tcp::{OwnedReadHalf, OwnedWriteHalf};

use crate::auth::scram::{Mechanism, ScramClient};
use crate::cdc::pgoutput::Rd;

/// Messages above this are refused (a row is at most 1 GB in Postgres; a bigger length is a broken stream).
const MAX_MESSAGE: usize = 1 << 30;

pub struct Opts {
    pub host: String,
    pub port: u16,
    pub user: String,
    pub password: Option<String>,
    pub db: String,
    pub replication: bool,
}

/// Column of a result set: name, type OID, type modifier (RowDescription).
#[derive(Clone, Debug)]
pub struct Col {
    pub name: String,
    pub type_oid: u32,
    pub typmod: i32,
}

#[derive(Default, Debug)]
pub struct Rows {
    pub cols: Vec<Col>,
    pub rows: Vec<Vec<Option<String>>>,
}

pub struct Conn {
    rd: BufReader<OwnedReadHalf>,
    pub wr: Writer,
}

pub struct Writer(OwnedWriteHalf);

impl Writer {
    pub async fn send(&mut self, tag: u8, body: &[u8]) -> Result<()> {
        let mut m = Vec::with_capacity(body.len() + 5);
        m.push(tag);
        m.extend(((body.len() + 4) as u32).to_be_bytes());
        m.extend(body);
        self.0.write_all(&m).await?;
        Ok(())
    }
}

/// Postgres ErrorResponse fields as one line: `ERROR 42501: permission denied ... (hint: ...)`.
fn error_text(mut b: Bytes) -> String {
    let (mut sev, mut code, mut msg, mut detail, mut hint) =
        (String::new(), String::new(), String::new(), String::new(), String::new());
    while b.has_remaining() {
        let t = b.get_u8();
        if t == 0 {
            break;
        }
        let v = cstr(&mut b).unwrap_or_default();
        match t {
            b'V' => sev = v,
            b'C' => code = v,
            b'M' => msg = v,
            b'D' => detail = v,
            b'H' => hint = v,
            _ => {}
        }
    }
    let mut s = format!("{sev} {code}: {msg}");
    if !detail.is_empty() {
        s += &format!(" ({detail})");
    }
    if !hint.is_empty() {
        s += &format!(" (hint: {hint})");
    }
    s
}

pub fn cstr(b: &mut Bytes) -> Result<String> {
    let end = b.iter().position(|&c| c == 0).context("unterminated string")?;
    let s = String::from_utf8_lossy(&b[..end]).into_owned();
    b.advance(end + 1);
    Ok(s)
}

/// SQL string literal (standard_conforming_strings is on since Postgres 9.1).
pub fn lit(s: &str) -> String {
    format!("'{}'", s.replace('\'', "''"))
}

/// SQL identifier.
pub fn ident(s: &str) -> String {
    format!("\"{}\"", s.replace('"', "\"\""))
}

impl Conn {
    pub async fn connect(o: &Opts) -> Result<Conn> {
        let addr = format!("{}:{}", o.host, o.port);
        let tcp = tokio::time::timeout(Duration::from_secs(10), TcpStream::connect(&addr))
            .await
            .with_context(|| format!("connect to Postgres at {addr}: timed out"))?
            .with_context(|| format!("connect to Postgres at {addr}"))?;
        tcp.set_nodelay(true)?;
        let (r, w) = tcp.into_split();
        let mut c = Conn { rd: BufReader::with_capacity(64 << 10, r), wr: Writer(w) };
        // Startup: protocol 3.0 and parameters. The GUCs fix the text format of values, so the
        // converters see one date/interval/float style whatever the server defaults are.
        let mut body = 196608u32.to_be_bytes().to_vec();
        let mut kv = vec![
            ("user", o.user.as_str()),
            ("database", o.db.as_str()),
            ("application_name", "vayumq-cdc"),
            ("client_encoding", "UTF8"),
            ("DateStyle", "ISO, YMD"),
            ("TimeZone", "UTC"),
            ("IntervalStyle", "iso_8601"),
            ("extra_float_digits", "3"),
            ("bytea_output", "hex"),
        ];
        if o.replication {
            kv.push(("replication", "database"));
        }
        for (k, v) in kv {
            body.extend(k.as_bytes());
            body.push(0);
            body.extend(v.as_bytes());
            body.push(0);
        }
        body.push(0);
        let mut m = ((body.len() + 4) as u32).to_be_bytes().to_vec();
        m.extend(body);
        c.wr.0.write_all(&m).await?;
        c.auth(o).await?;
        Ok(c)
    }

    async fn auth(&mut self, o: &Opts) -> Result<()> {
        let mut scram: Option<ScramClient> = None;
        let password = || {
            o.password.clone().with_context(|| {
                format!(
                    "Postgres asks a password for user {} but none is configured (--password-env or --password-file)",
                    o.user
                )
            })
        };
        loop {
            let (tag, b) = self.msg().await?;
            let mut r = Rd(b.clone());
            match tag {
                b'R' => match r.u32()? {
                    0 => {}
                    3 => {
                        let mut p = password()?.into_bytes();
                        p.push(0);
                        self.wr.send(b'p', &p).await?;
                    }
                    5 => bail!(
                        "Postgres asks for MD5 password auth, which VayuMQ CDC does not support; set password_encryption=scram-sha-256 and reset the password (scram is the default since Postgres 14)"
                    ),
                    10 => {
                        let mechs: Vec<String> =
                            std::iter::from_fn(|| r.cstr().ok().filter(|s| !s.is_empty())).collect();
                        if !mechs.iter().any(|m| m == "SCRAM-SHA-256") {
                            bail!("Postgres offers SASL {mechs:?}; only SCRAM-SHA-256 is supported");
                        }
                        // The user name in client-first is ignored by Postgres (sasl-authentication.html).
                        let (client, first) = ScramClient::new(Mechanism::Sha256, "", &password()?);
                        scram = Some(client);
                        let mut m = b"SCRAM-SHA-256\0".to_vec();
                        m.extend((first.len() as u32).to_be_bytes());
                        m.extend(first);
                        self.wr.send(b'p', &m).await?;
                    }
                    11 => {
                        let c = scram.as_mut().context("SASLContinue before SASL")?;
                        let fin = c.final_message(&r.rest()).map_err(anyhow::Error::msg)?;
                        self.wr.send(b'p', &fin).await?;
                    }
                    12 => scram
                        .as_ref()
                        .context("SASLFinal before SASL")?
                        .verify(&r.rest())
                        .map_err(anyhow::Error::msg)?,
                    n => bail!("unsupported Postgres auth method {n}"),
                },
                b'E' => bail!("Postgres: {}", error_text(b)),
                b'Z' => return Ok(()),
                _ => {} // ParameterStatus, BackendKeyData, NoticeResponse
            }
        }
    }

    /// One backend message (tag, body).
    pub async fn msg(&mut self) -> Result<(u8, Bytes)> {
        read_msg(&mut self.rd).await
    }

    /// Runs `sql` (one or more statements) with the simple query protocol; one `Rows` per
    /// statement that returned rows. A Postgres error becomes an `Err` with its message.
    pub async fn query(&mut self, sql: &str) -> Result<Vec<Rows>> {
        let mut q = sql.as_bytes().to_vec();
        q.push(0);
        self.wr.send(b'Q', &q).await?;
        let (mut out, mut err) = (vec![], None);
        loop {
            let (tag, b) = self.msg().await?;
            match tag {
                b'T' => {
                    let mut r = Rd(b);
                    let n = r.u16()?;
                    let mut cols = vec![];
                    for _ in 0..n {
                        let name = r.cstr()?;
                        r.bytes(6)?; // table oid, attnum
                        let type_oid = r.u32()?;
                        r.bytes(2)?;
                        let typmod = r.i32()?;
                        r.bytes(2)?;
                        cols.push(Col { name, type_oid, typmod });
                    }
                    out.push(Rows { cols, rows: vec![] });
                }
                b'D' => {
                    let mut r = Rd(b);
                    let n = r.u16()?;
                    let mut row = Vec::with_capacity(n as usize);
                    for _ in 0..n {
                        let len = r.i32()?;
                        if len < 0 {
                            row.push(None);
                        } else {
                            row.push(Some(String::from_utf8_lossy(&r.bytes(len as usize)?).into_owned()));
                        }
                    }
                    out.last_mut().context("DataRow before RowDescription")?.rows.push(row);
                }
                b'E' => err = Some(error_text(b)),
                b'Z' => break,
                b'G' | b'H' => bail!("unexpected COPY in query {sql:?}"),
                _ => {} // CommandComplete, EmptyQueryResponse, NoticeResponse, ParameterStatus
            }
        }
        match err {
            Some(e) => bail!("Postgres: {e}"),
            None => Ok(out),
        }
    }

    /// Single value of a one-row query.
    pub async fn value(&mut self, sql: &str) -> Result<Option<String>> {
        Ok(self
            .query(sql)
            .await?
            .into_iter()
            .next()
            .and_then(|r| r.rows.into_iter().next())
            .and_then(|r| r.into_iter().next().flatten()))
    }

    /// Sends a command that answers CopyBothResponse (START_REPLICATION) and waits for it.
    pub async fn start_copy_both(&mut self, sql: &str) -> Result<()> {
        let mut q = sql.as_bytes().to_vec();
        q.push(0);
        self.wr.send(b'Q', &q).await?;
        loop {
            let (tag, b) = self.msg().await?;
            match tag {
                b'W' => return Ok(()),
                b'E' => bail!("Postgres: {}", error_text(b)),
                _ => {}
            }
        }
    }

    /// Splits the connection after `start_copy_both`: a task reads CopyData payloads into a
    /// bounded channel (so the caller can wait with a timeout without tearing a message apart;
    /// a full channel stops reading the socket, which is the backpressure to Postgres).
    pub fn into_copy_stream(self, cap: usize) -> (tokio::sync::mpsc::Receiver<Result<Bytes>>, Writer) {
        let (tx, rx) = tokio::sync::mpsc::channel(cap);
        let mut rd = self.rd;
        tokio::spawn(async move {
            loop {
                let msg = tokio::select! {
                    biased;
                    _ = tx.closed() => return,
                    msg = read_msg(&mut rd) => msg,
                };
                let r = match msg {
                    Ok((b'd', b)) => Ok(b),
                    Ok((b'E', b)) => Err(anyhow::anyhow!("Postgres: {}", error_text(b))),
                    Ok((b'c', _)) => Err(anyhow::anyhow!("Postgres ended the replication stream")),
                    Ok(_) => continue, // NoticeResponse, ParameterStatus
                    Err(e) => Err(e),
                };
                let stop = r.is_err();
                if tx.send(r).await.is_err() || stop {
                    return;
                }
            }
        });
        (rx, self.wr)
    }
}

async fn read_msg(rd: &mut BufReader<OwnedReadHalf>) -> Result<(u8, Bytes)> {
    let tag = rd.read_u8().await.context("Postgres closed the connection")?;
    let len = rd.read_u32().await? as usize;
    if !(4..=MAX_MESSAGE).contains(&len) {
        bail!("bad Postgres message length {len}");
    }
    let mut b = BytesMut::zeroed(len - 4);
    rd.read_exact(&mut b).await?;
    Ok((tag, b.freeze()))
}

/// Standby status update (protocol-replication.html): written, flushed, applied = `lsn`.
/// For a logical slot the flushed position becomes `confirmed_flush_lsn`.
pub fn standby_status(lsn: u64, now_us_since_2000: i64, reply: bool) -> Vec<u8> {
    let mut m = BytesMut::with_capacity(34);
    m.put_u8(b'r');
    for _ in 0..3 {
        m.put_u64(lsn);
    }
    m.put_i64(now_us_since_2000);
    m.put_u8(reply as u8);
    m.to_vec()
}

/// "X/Y" text form of an LSN.
pub fn lsn_text(lsn: u64) -> String {
    format!("{:X}/{:X}", lsn >> 32, lsn & 0xffff_ffff)
}

pub fn parse_lsn(s: &str) -> Option<u64> {
    let (hi, lo) = s.trim().split_once('/')?;
    Some((u64::from_str_radix(hi, 16).ok()? << 32) | u64::from_str_radix(lo, 16).ok()?)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn dropping_copy_stream_closes_an_idle_connection() {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let client = TcpStream::connect(listener.local_addr().unwrap()).await.unwrap();
        let (mut server, _) = listener.accept().await.unwrap();
        let (rd, wr) = client.into_split();
        let (mut rx, wr) = Conn { rd: BufReader::new(rd), wr: Writer(wr) }.into_copy_stream(1);
        // Keep the peer idle after one message, as a walsender with nothing to stream would be.
        server.write_all(b"d\0\0\0\x05x").await.unwrap();
        assert_eq!(rx.recv().await.unwrap().unwrap(), b"x"[..]);
        drop(rx);
        // Drop the write half without shutting down TCP writes. The reader task owns the last
        // half and must release it even if the peer sends nothing further.
        wr.0.forget();
        let mut byte = [0];
        assert_eq!(tokio::time::timeout(Duration::from_secs(1), server.read(&mut byte)).await.unwrap().unwrap(), 0);
    }

    #[test]
    fn lsn_roundtrip() {
        assert_eq!(parse_lsn("0/1565E80"), Some(0x1565E80));
        assert_eq!(parse_lsn("16/B374D848"), Some(0x16_B374_D848));
        assert_eq!(lsn_text(0x16_B374_D848), "16/B374D848");
        assert_eq!(parse_lsn("junk"), None);
    }

    #[test]
    fn error_fields() {
        let mut b = BytesMut::new();
        for (t, v) in
            [(b'S', "ERROR"), (b'V', "ERROR"), (b'C', "42501"), (b'M', "permission denied"), (b'H', "grant it")]
        {
            b.put_u8(t);
            b.extend_from_slice(v.as_bytes());
            b.put_u8(0);
        }
        b.put_u8(0);
        assert_eq!(error_text(b.freeze()), "ERROR 42501: permission denied (hint: grant it)");
    }

    #[test]
    fn quoting() {
        assert_eq!(lit("a'b"), "'a''b'");
        assert_eq!(ident("we\"ird"), "\"we\"\"ird\"");
    }
}
