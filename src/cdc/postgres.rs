// SPDX-License-Identifier: AGPL-3.0-only
// Copyright (c) 2026 Cubiconix Technologies Private Limited

//! Postgres source: logical replication with the built-in `pgoutput` plugin.
//!
//! Setup (Debezium PostgresReplicationConnection.initPublication / createReplicationSlot):
//! publication `vayu_<name>` FOR TABLE ... (created if missing, used as is if it exists), then
//! slot `vayu_<name>` with `CREATE_REPLICATION_SLOT ... LOGICAL pgoutput (SNAPSHOT 'export')`.
//! Needs wal_level=logical and a role with REPLICATION (or superuser) that owns the tables (for
//! CREATE PUBLICATION) and can SELECT them (for the snapshot).
//!
//! Snapshot (Debezium PostgresSnapshotChangeEventSource, snapshot.mode=initial): while the
//! replication connection that created the slot stays idle, a second connection runs
//! `BEGIN ISOLATION LEVEL REPEATABLE READ; SET TRANSACTION SNAPSHOT '<exported>'` and reads each
//! table in primary key order through a cursor (bounded memory). That snapshot is exactly the
//! database at the slot's consistent point, so snapshot rows + streamed changes = every change
//! once. Rows are op "r" and carry header `vayu-cdc-snap` = {table index, primary key as text}.
//!
//! Exactly once across a crash *during* the snapshot (Debezium restarts the snapshot and
//! duplicates rows): the exported snapshot dies with its connection, so the rest is read from a
//! new REPEATABLE READ snapshot T, starting after the last primary key in the topic. The slot is
//! kept, so streaming still starts at the original consistent point; changes of transactions T
//! already saw would then be applied twice for rows read from T. Each resume therefore records a
//! `Region` (where T started, T's xmin/xmax/in-progress xids from pg_current_snapshot(), and the
//! WAL insert position at T) before writing a row, and the stream skips a change exactly when
//! its row lies in a region whose snapshot already contains its transaction. This is the
//! visibility rule Postgres itself applies (xid < xmin, or < xmax and not in progress), and the
//! idea of DBLog's watermark-based chunk deduplication (Debezium incremental snapshots), with
//! the snapshot's own xid set instead of watermark writes. Region checks stop once the stream
//! passes the region's WAL position.
//!
//! Streaming (protocol-replication.html, protocol-logicalrep-message-formats.html):
//! `START_REPLICATION SLOT s LOGICAL 0/0 (proto_version '1', publication_names 'p')` resumes at the
//! slot's confirmed_flush_lsn. Events are buffered, flushed (fsync) when the socket has nothing
//! more ready or the buffer is full, and only then is the commit's end LSN reported as flushed
//! (standby status update), like Debezium's commitOffset -> flushLsn after Kafka acks.
//! A session advisory lock on the connector name serializes snapshot, streaming and cleanup
//! while leadership changes. The walsender holds the lock so its timeout releases the lock
//! and the slot together if the broker disappears without closing its connection.
//! Change -> events (Debezium PostgresChangeRecordEmitter / RelationalChangeRecordEmitter):
//!   INSERT -> c; UPDATE -> u (before = old row under REPLICA IDENTITY FULL, else null); UPDATE of
//!   the primary key -> d (old key) + tombstone + c (new key); DELETE -> d + tombstone (only
//!   with a key). TRUNCATE is skipped (Debezium's default skipped.operations=t).
//!   Key = primary key columns (from pg_index, not the replica identity, so FULL tables keep
//!   their real key); null for a table without one.

use std::collections::HashMap;
use std::time::{Duration, Instant};

use anyhow::{Context, Result, bail};
use bytes::Bytes;
use kafka_protocol::protocol::StrBytes;
use serde::{Deserialize, Serialize};

use crate::cdc::convert::{self, PG_EPOCH_US, Src};
use crate::cdc::pg::{self, Conn, ident, lit, lsn_text};
use crate::cdc::pgoutput::{self, Column, Copy, Datum, Msg};
use crate::cdc::{Config, Sink, SnapshotMode, Source, pos_header};
use crate::client::{Headers, now_ms};

pub const H_SNAP: &str = "vayu-cdc-snap";
/// Rows per cursor FETCH in the snapshot.
const SNAPSHOT_FETCH: usize = 2000;
/// Standby status at least this often (wal_sender_timeout defaults to 60 s).
const STATUS_EVERY: Duration = Duration::from_secs(1);

/// Durable source state (value of the connector's key in `__vayu_cdc_state`).
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
pub struct State {
    /// One per slot incarnation; stamped into every position.
    pub run: String,
    pub slot: String,
    pub publication: String,
    pub created_publication: bool,
    /// Persisted before slot creation, so a successor can adopt the slot after a crash.
    #[serde(default)]
    pub setup_pending: bool,
    /// Consistent point of the slot.
    pub start_lsn: u64,
    pub snapshot_done: bool,
    /// Tables (in config order) whose snapshot is complete.
    pub tables_done: usize,
    pub regions: Vec<Region>,
}

/// A part of the snapshot read from a resumed snapshot (see module docs).
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct Region {
    /// The region starts at this table, after this primary key (None: at the table's start).
    pub table: usize,
    pub after_pk: Option<Vec<String>>,
    pub xmin: u64,
    pub xmax: u64,
    pub xip: Vec<u64>,
    /// WAL insert position inside the snapshot: every transaction it sees committed before.
    pub lsn: u64,
}

impl Region {
    /// pg_current_snapshot() text "xmin:xmax:xip,xip".
    fn parse_snapshot(s: &str) -> Option<(u64, u64, Vec<u64>)> {
        let mut p = s.split(':');
        let (xmin, xmax) = (p.next()?.parse().ok()?, p.next()?.parse().ok()?);
        let xip = p
            .next()
            .unwrap_or("")
            .split(',')
            .filter(|x| !x.is_empty())
            .map(|x| x.parse().ok())
            .collect::<Option<_>>()?;
        Some((xmin, xmax, xip))
    }

    /// Did this region's snapshot see transaction `xid` (32-bit, from the stream) committed?
    fn sees(&self, xid: u32) -> bool {
        // Widen to 64 bits: the full xid nearest to xmax (a live xid is within 2^31 of it).
        let diff = xid.wrapping_sub(self.xmax as u32) as i32;
        let x = self.xmax.wrapping_add_signed(diff as i64);
        x < self.xmin || (x < self.xmax && !self.xip.contains(&x))
    }
}

pub struct PgSource {
    cfg: Config,
    host: String,
    port: u16,
    user: String,
    db: String,
    slot: String,
    publication: String,
}

/// A configured table as found in the catalog.
struct Table {
    schema: String,
    name: String,
    topic: String,
    /// Primary key columns in key order, with their SQL types (for casts in comparisons).
    pk: Vec<(String, String)>,
}

/// Relation as the stream describes it, mapped to our table.
struct Rel {
    table: usize,
    cols: Vec<Column>,
    /// Index in `cols` of each primary key column, in key order.
    pk_idx: Vec<usize>,
}

fn percent_decode(s: &str) -> String {
    let b = s.as_bytes();
    let mut out = vec![];
    let mut i = 0;
    while i < b.len() {
        if b[i] == b'%'
            && let Some(v) = s.get(i + 1..i + 3).and_then(|h| u8::from_str_radix(h, 16).ok())
        {
            out.push(v);
            i += 3;
            continue;
        }
        out.push(b[i]);
        i += 1;
    }
    String::from_utf8_lossy(&out).into_owned()
}

impl PgSource {
    pub fn new(cfg: Config) -> Result<PgSource> {
        let rest = cfg.url.split_once("://").map(|(_, r)| r).context("bad URL")?;
        let (auth, path) = rest.split_once('/').context("URL needs a database: postgres://user@host:5432/db")?;
        let db = path.split('?').next().unwrap_or_default();
        let (user, hostport) = auth.rsplit_once('@').context("URL needs a user: postgres://user@host/db")?;
        let (host, port) = match hostport.rsplit_once(':') {
            Some((h, p)) if !h.ends_with(']') || p.parse::<u16>().is_ok() => (h, p.parse().context("bad port in URL")?),
            _ => (hostport, 5432),
        };
        if db.is_empty() || user.is_empty() || host.is_empty() {
            bail!("URL must look like postgres://user@host:5432/db");
        }
        let slot = format!("vayu_{}", cfg.name);
        Ok(PgSource {
            host: host.trim_start_matches('[').trim_end_matches(']').to_string(),
            port,
            user: percent_decode(user),
            db: percent_decode(db),
            publication: slot.clone(),
            slot,
            cfg,
        })
    }

    async fn connect(&self, replication: bool) -> Result<Conn> {
        let o = pg::Opts {
            host: self.host.clone(),
            port: self.port,
            user: self.user.clone(),
            password: self.cfg.password()?,
            db: self.db.clone(),
            replication,
        };
        Conn::connect(&o).await
    }

    async fn lock_source(&self, q: &mut Conn) -> Result<()> {
        let sql = format!("SELECT pg_try_advisory_lock(1986090357, hashtext({}))::text", lit(&self.slot));
        if q.value(&sql).await?.as_deref() != Some("true") {
            bail!("replication slot {}: the previous CDC worker still holds the source lock", self.slot);
        }
        Ok(())
    }

    /// Catalog lookups and checks with clear errors.
    async fn tables(&self, q: &mut Conn) -> Result<Vec<Table>> {
        let wal = q.value("SHOW wal_level").await?.unwrap_or_default();
        if wal != "logical" {
            bail!(
                "Postgres wal_level is '{wal}'; CDC needs wal_level=logical (ALTER SYSTEM SET wal_level = logical; then restart Postgres)"
            );
        }
        let mut out = vec![];
        for t in &self.cfg.tables {
            let (schema, name) = t.split_once('.').unwrap_or(("public", t));
            let found = q
                .query(&format!(
                    "SELECT c.oid::text, c.relreplident::text FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace WHERE n.nspname = {} AND c.relname = {} AND c.relkind IN ('r','p')",
                    lit(schema),
                    lit(name)
                ))
                .await?;
            let Some(row) = found.first().and_then(|r| r.rows.first()) else {
                bail!("table {schema}.{name} not found in database {}", self.db)
            };
            let oid = row[0].clone().unwrap_or_default();
            let replident = row[1].clone().unwrap_or_default();
            let pk = q
                .query(&format!(
                    "SELECT a.attname, format_type(a.atttypid, a.atttypmod) FROM pg_index i JOIN pg_attribute a ON a.attrelid = i.indrelid AND a.attnum = ANY(i.indkey) \
                     WHERE i.indrelid = {oid} AND i.indisprimary ORDER BY array_position(i.indkey::int2[], a.attnum)"
                ))
                .await?;
            let pk: Vec<(String, String)> = pk
                .first()
                .map(|r| {
                    r.rows
                        .iter()
                        .map(|r| (r[0].clone().unwrap_or_default(), r[1].clone().unwrap_or_default()))
                        .collect()
                })
                .unwrap_or_default();
            if pk.is_empty() && replident != "f" {
                tracing::warn!(
                    "cdc {}: {schema}.{name} has no primary key: its events have a null key, and Postgres rejects UPDATE/DELETE on it until you run ALTER TABLE {schema}.{name} REPLICA IDENTITY FULL",
                    self.cfg.name
                );
            }
            out.push(Table {
                schema: schema.into(),
                name: name.into(),
                topic: crate::cdc::topic_for(&self.cfg.topic_prefix, schema, name),
                pk,
            });
        }
        Ok(out)
    }

    async fn ensure_publication(&self, q: &mut Conn, tables: &[Table], st: &mut State) -> Result<()> {
        let list =
            tables.iter().map(|t| format!("{}.{}", ident(&t.schema), ident(&t.name))).collect::<Vec<_>>().join(", ");
        if q.value(&format!("SELECT 1 FROM pg_publication WHERE pubname = {}", lit(&self.publication))).await?.is_none()
        {
            q.query(&format!("CREATE PUBLICATION {} FOR TABLE {list}", ident(&self.publication))).await.with_context(|| {
                format!("create publication {} (the role needs to own the tables and have CREATE on the database; or a DBA runs: CREATE PUBLICATION {} FOR TABLE {list})", self.publication, ident(&self.publication))
            })?;
            st.created_publication = true;
            tracing::info!("cdc {}: created publication {} for {list}", self.cfg.name, self.publication);
            return Ok(());
        }
        let have = q
            .query(&format!(
                "SELECT schemaname, tablename FROM pg_publication_tables WHERE pubname = {}",
                lit(&self.publication)
            ))
            .await?;
        let have: Vec<(String, String)> = have
            .first()
            .map(|r| {
                r.rows.iter().map(|r| (r[0].clone().unwrap_or_default(), r[1].clone().unwrap_or_default())).collect()
            })
            .unwrap_or_default();
        let missing: Vec<&Table> =
            tables.iter().filter(|t| !have.iter().any(|(s, n)| *s == t.schema && *n == t.name)).collect();
        if !missing.is_empty() {
            let m = missing
                .iter()
                .map(|t| format!("{}.{}", ident(&t.schema), ident(&t.name)))
                .collect::<Vec<_>>()
                .join(", ");
            bail!(
                "publication {} exists but lacks {m}: ALTER PUBLICATION {} ADD TABLE {m}",
                self.publication,
                ident(&self.publication)
            );
        }
        Ok(())
    }

    async fn slot_lsn(&self, q: &mut Conn) -> Result<Option<u64>> {
        let v = q.query(&format!("SELECT confirmed_flush_lsn::text, coalesce(wal_status, '') FROM pg_replication_slots WHERE slot_name = {}", lit(&self.slot))).await?;
        let Some(row) = v.first().and_then(|r| r.rows.first()) else { return Ok(None) };
        if row[1].as_deref() == Some("lost") {
            bail!(
                "replication slot {} was invalidated by Postgres (max_slot_wal_keep_size): changes were lost; remove and add the connector again",
                self.slot
            );
        }
        Ok(row[0].as_deref().and_then(pg::parse_lsn).or(Some(0)))
    }
}

/// (op or '-' for a tombstone, before, after, Kafka key, primary key as text) of one record.
type Event = (char, Option<String>, Option<String>, Option<String>, Option<Vec<String>>);

/// Primary key text values of a row, in key order (None if the table has no key).
fn pk_text(pk_idx: &[usize], vals: &[Datum]) -> Option<Vec<String>> {
    if pk_idx.is_empty() {
        return None;
    }
    pk_idx.iter().map(|&i| if let Some(Datum::Text(s)) = vals.get(i) { Some(s.clone()) } else { None }).collect()
}

fn snap_header(t: usize, pk: &Option<Vec<String>>) -> (StrBytes, Option<Bytes>) {
    (StrBytes::from_static_str(H_SNAP), Some(Bytes::from(serde_json::json!({"t": t, "pk": pk}).to_string())))
}

/// (table index, primary key) of a snapshot record of run `run`.
fn parse_snap(r: &kafka_protocol::records::Record, run: &str) -> Option<(usize, Option<Vec<String>>)> {
    crate::cdc::parse_pos(r, run)?;
    let v = r.headers.iter().find(|(k, _)| **k == *H_SNAP)?.1.as_ref()?;
    let j: serde_json::Value = serde_json::from_slice(v).ok()?;
    Some((j["t"].as_u64()? as usize, serde_json::from_value(j["pk"].clone()).ok()?))
}

/// `(a, b) > (x, y)` for a primary key, typed like the table (row comparison = ORDER BY order).
fn pk_cmp_sql(pk: &[(String, String)], a: &[String], op: &str, b: &[String]) -> String {
    let side = |v: &[String]| {
        v.iter().zip(pk).map(|(v, (_, ty))| format!("CAST({} AS {ty})", lit(v))).collect::<Vec<_>>().join(", ")
    };
    format!("ROW({}) {op} ROW({})", side(a), side(b))
}

impl Source for PgSource {
    async fn run(&self, sink: &mut Sink) -> Result<()> {
        let mut q = self.connect(false).await?;
        let tables = self.tables(&mut q).await?;
        for t in &tables {
            sink.ensure_topic(&t.topic).await?;
        }
        let mut st: State = match sink.load_state().await? {
            Some(v) => serde_json::from_value(v).context("corrupt CDC state")?,
            None => State::default(),
        };
        let mut repl = self.connect(true).await.with_context(|| {
            format!(
                "replication connection (fix: ALTER ROLE {} REPLICATION; and allow it in pg_hba.conf)",
                ident(&self.user)
            )
        })?;
        self.lock_source(&mut repl).await?;
        let mut slot = self.slot_lsn(&mut q).await?;
        let mut exported = None;
        if st.run.is_empty() {
            // A slot without a recorded run is left over from an older connector.
            if slot.is_some() {
                q.query(&format!("SELECT pg_drop_replication_slot({})", lit(&self.slot))).await?;
                slot = None;
            }
            self.ensure_publication(&mut q, &tables, &mut st).await?;
            st.run = uuid::Uuid::new_v4().simple().to_string();
            st.slot = self.slot.clone();
            st.publication = self.publication.clone();
            st.setup_pending = true;
            sink.save_state(&serde_json::to_value(&st)?).await?;
        }
        if st.setup_pending {
            if let Some(lsn) = slot {
                // No feedback can have been sent yet. Keep the slot's original consistent point.
                st.start_lsn = lsn;
                tracing::info!("cdc {}: recovered slot {} at {}", self.cfg.name, self.slot, lsn_text(lsn));
            } else {
                let mode = if self.cfg.snapshot == SnapshotMode::Initial { "export" } else { "nothing" };
                let r = repl.query(&format!("CREATE_REPLICATION_SLOT {} LOGICAL pgoutput (SNAPSHOT '{mode}')", ident(&self.slot))).await.with_context(|| format!("create replication slot {} (needs the REPLICATION attribute and a free slot: max_replication_slots)", self.slot))?;
                let row = r.first().and_then(|r| r.rows.first()).context("CREATE_REPLICATION_SLOT returned nothing")?;
                st.start_lsn =
                    row.get(1).and_then(|v| v.as_deref()).and_then(pg::parse_lsn).context("no consistent point")?;
                exported = row.get(2).cloned().flatten();
                tracing::info!("cdc {}: created slot {} at {}", self.cfg.name, self.slot, lsn_text(st.start_lsn));
            }
            st.snapshot_done = self.cfg.snapshot == SnapshotMode::Never;
            st.setup_pending = false;
            sink.save_state(&serde_json::to_value(&st)?).await?;
        } else if slot.is_none() {
            bail!(
                "replication slot {} is gone (dropped in Postgres?): changes since the last confirmed position may be lost; vayu cdc remove {} and add it again to snapshot afresh",
                self.slot,
                self.cfg.name
            );
        } else {
            self.ensure_publication(&mut q, &tables, &mut st).await?;
        }
        sink.run = st.run.clone();

        if !st.snapshot_done {
            self.snapshot(&mut q, sink, &tables, &mut st, exported).await?;
        }
        drop(q);
        self.stream(repl, sink, &tables, &st).await
    }

    async fn cleanup(&self, state: serde_json::Value) -> Result<()> {
        let st: State = serde_json::from_value(state)?;
        let mut q = self.connect(false).await?;
        self.lock_source(&mut q).await?;
        // The aborted stream's walsender may still hold the slot for a moment.
        for i in 0.. {
            let r = q
                .query(&format!(
                    "SELECT pg_drop_replication_slot(slot_name) FROM pg_replication_slots WHERE slot_name = {}",
                    lit(&self.slot)
                ))
                .await;
            match r {
                Ok(_) => break,
                Err(e) if i < 20 && e.to_string().contains("55006") => {
                    tokio::time::sleep(Duration::from_millis(500)).await
                }
                Err(e) => return Err(e),
            }
        }
        if st.created_publication {
            q.query(&format!("DROP PUBLICATION IF EXISTS {}", ident(&self.publication))).await?;
        }
        Ok(())
    }
}

impl PgSource {
    async fn snapshot(
        &self,
        q: &mut Conn,
        sink: &mut Sink,
        tables: &[Table],
        st: &mut State,
        exported: Option<String>,
    ) -> Result<()> {
        let name = &self.cfg.name;
        let mut after_pk = None;
        match exported {
            Some(snap) => {
                q.query(&format!(
                    "BEGIN ISOLATION LEVEL REPEATABLE READ READ ONLY; SET TRANSACTION SNAPSHOT {}",
                    lit(&snap)
                ))
                .await?;
                tracing::info!("cdc {name}: snapshot of {} tables at {}", tables.len(), lsn_text(st.start_lsn));
            }
            None => {
                // Resume after a crash: continue after the last row written, from a new snapshot.
                let t = st.tables_done;
                if let Some(table) = tables.get(t)
                    && let Some(last) = sink.last(&table.topic).await?
                    && let Some((ti, pk)) = parse_snap(&last, &st.run)
                    && ti == t
                {
                    after_pk = pk;
                }
                let r = q.query("BEGIN ISOLATION LEVEL REPEATABLE READ READ ONLY; SELECT pg_current_snapshot()::text, pg_current_wal_insert_lsn()::text").await?;
                let row = r.first().and_then(|r| r.rows.first()).context("no snapshot info")?;
                let (xmin, xmax, xip) =
                    row[0].as_deref().and_then(Region::parse_snapshot).context("bad pg_current_snapshot()")?;
                let lsn = row[1].as_deref().and_then(pg::parse_lsn).context("bad wal lsn")?;
                st.regions.push(Region { table: t, after_pk: after_pk.clone(), xmin, xmax, xip, lsn });
                sink.save_state(&serde_json::to_value(&*st)?).await?;
                tracing::info!("cdc {name}: resuming snapshot at table {t} after key {after_pk:?}");
            }
        }
        sink.status(|s| s.state = "snapshot".into());
        let ts_us = now_ms() * 1000;
        let start_lsn = st.start_lsn;
        let src = |ti: usize, snapshot: &'static str| Src {
            name: &self.cfg.topic_prefix,
            db: &self.db,
            schema: &tables[ti].schema,
            table: &tables[ti].name,
            ts_us,
            snapshot,
            tx_id: None,
            lsn: Some(start_lsn),
            last_commit_lsn: None,
        };
        let mut held = None;
        for (ti, t) in tables.iter().enumerate().skip(st.tables_done) {
            let order = if t.pk.is_empty() {
                String::new()
            } else {
                format!(" ORDER BY {}", t.pk.iter().map(|(c, _)| ident(c)).collect::<Vec<_>>().join(", "))
            };
            let filter = match (&after_pk, t.pk.is_empty()) {
                (Some(pk), false) => format!(
                    " WHERE ROW({}) > ROW({})",
                    t.pk.iter().map(|(c, _)| ident(c)).collect::<Vec<_>>().join(", "),
                    pk.iter()
                        .zip(&t.pk)
                        .map(|(v, (_, ty))| format!("CAST({} AS {ty})", lit(v)))
                        .collect::<Vec<_>>()
                        .join(", ")
                ),
                // Limit: a table without a primary key restarts its snapshot after a crash (duplicates its rows); resume by ctid if it matters
                _ => String::new(),
            };
            after_pk = None;
            q.query(&format!(
                "DECLARE vayu_snap NO SCROLL CURSOR FOR SELECT * FROM {}.{}{filter}{order}",
                ident(&t.schema),
                ident(&t.name)
            ))
            .await?;
            let mut n = 0u64;
            loop {
                let mut r = q.query(&format!("FETCH {SNAPSHOT_FETCH} FROM vayu_snap")).await?;
                let Some(rows) = r.pop() else { break };
                if rows.rows.is_empty() {
                    break;
                }
                let cols: Vec<Column> = rows
                    .cols
                    .iter()
                    .map(|c| Column {
                        name: c.name.clone(),
                        type_oid: c.type_oid,
                        typmod: c.typmod,
                        key: t.pk.iter().any(|(k, _)| *k == c.name),
                    })
                    .collect();
                let pk_idx: Vec<usize> =
                    t.pk.iter().filter_map(|(k, _)| cols.iter().position(|c| c.name == *k)).collect();
                let got = rows.rows.len() as u64;
                for row in rows.rows {
                    let vals: Vec<Datum> = row.into_iter().map(|v| v.map_or(Datum::Null, Datum::Text)).collect();
                    let headers: Headers =
                        [pos_header(&st.run, 0, 0), snap_header(ti, &pk_text(&pk_idx, &vals))].into_iter().collect();
                    // The very last row is marked snapshot "last" (Debezium), so hold one row back.
                    if let Some((k, after, h)) =
                        held.replace((convert::key(&cols, &vals), convert::row(&cols, &vals, None), headers))
                    {
                        sink.push(
                            &t.topic,
                            k,
                            Some(convert::envelope(None, Some(&after), &src(ti, "true"), 'r', now_ms() * 1000)),
                            h,
                        );
                    }
                    n += 1;
                    if sink.full() {
                        sink.flush().await?;
                    }
                }
                sink.flush().await?;
                sink.status(|s| s.snapshot_rows += got);
            }
            if let Some((k, after, h)) = held.take() {
                let mark = if ti + 1 == tables.len() { "last" } else { "true" };
                sink.push(
                    &t.topic,
                    k,
                    Some(convert::envelope(None, Some(&after), &src(ti, mark), 'r', now_ms() * 1000)),
                    h,
                );
            }
            q.query("CLOSE vayu_snap").await?;
            sink.flush().await?;
            st.tables_done = ti + 1;
            sink.save_state(&serde_json::to_value(&*st)?).await?;
            tracing::info!("cdc {name}: snapshot of {}.{} done, {n} rows", t.schema, t.name);
        }
        q.query("COMMIT").await?;
        st.snapshot_done = true;
        sink.save_state(&serde_json::to_value(&*st)?).await?;
        Ok(())
    }

    async fn stream(&self, mut repl: Conn, sink: &mut Sink, tables: &[Table], st: &State) -> Result<()> {
        let name = &self.cfg.name;
        // Highest position already in each topic: the replay skips up to it.
        let mut done: Vec<(u64, u64)> = vec![];
        for t in tables {
            let last = sink.last(&t.topic).await?;
            done.push(last.and_then(|r| crate::cdc::parse_pos(&r, &st.run)).unwrap_or((0, 0)));
        }
        let mut confirmed = {
            let mut q = self.connect(false).await?;
            self.slot_lsn(&mut q).await?.unwrap_or(0)
        };
        repl.start_copy_both(&format!(
            "START_REPLICATION SLOT {} LOGICAL 0/0 (proto_version '1', publication_names {})",
            ident(&self.slot),
            lit(&self.publication)
        ))
        .await?;
        let (mut rx, mut wr) = repl.into_copy_stream(256);
        tracing::info!("cdc {name}: streaming from {} (slot {})", lsn_text(confirmed), self.slot);
        sink.status(|s| {
            s.state = "streaming".into();
            s.error = None;
            s.confirmed = Some(lsn_text(confirmed));
        });
        let regions_until = st.regions.iter().map(|r| r.lsn).max().unwrap_or(0);
        let mut cmp_conn: Option<Conn> = None;
        let mut in_snapshot = 0u64; // changes skipped because a resumed snapshot already has them
        let mut rels: HashMap<u32, Option<Rel>> = HashMap::new();
        // (final_lsn, commit_ts µs since 2000, xid, next record index)
        let mut txn: Option<(u64, i64, u32, u64)> = None;
        let (mut last_commit, mut unflushed_commit, mut server_end) = (None::<u64>, None::<u64>, confirmed);
        let (mut events, mut last_event_ms) = (0u64, None);
        let mut last_status = Instant::now() - STATUS_EVERY;
        let mut reply_now = false;
        loop {
            let msg = match tokio::time::timeout(STATUS_EVERY, rx.recv()).await {
                Ok(Some(m)) => Some(m?),
                Ok(None) => bail!("replication stream closed"),
                Err(_) => None,
            };
            if let Some(m) = msg {
                match pgoutput::decode_copy(m)? {
                    Copy::Keepalive { end, reply } => {
                        server_end = server_end.max(end);
                        reply_now |= reply;
                        // Idle and everything durable: nothing before `end` is still coming
                        // (the walsender's keepalive carries its sent position), so the slot may
                        // move on and Postgres can recycle WAL of unrelated tables.
                        if txn.is_none() && sink.is_empty() && unflushed_commit.is_none() {
                            confirmed = confirmed.max(end);
                        }
                    }
                    Copy::XLog { start, end, data } => {
                        server_end = server_end.max(end);
                        match pgoutput::decode(data)? {
                            Msg::Begin { final_lsn, commit_ts, xid } => txn = Some((final_lsn, commit_ts, xid, 0)),
                            Msg::Commit { end_lsn, lsn, commit_ts } => {
                                txn = None;
                                last_commit = Some(lsn);
                                unflushed_commit = Some(end_lsn);
                                last_event_ms = Some((commit_ts + PG_EPOCH_US) / 1000);
                            }
                            Msg::Relation(r) => {
                                // A publication made by a DBA may hold more tables: those are skipped.
                                let rel =
                                    tables.iter().position(|t| t.schema == r.schema && t.name == r.name).map(|ti| {
                                        let pk = &tables[ti].pk;
                                        let cols: Vec<Column> = r
                                            .cols
                                            .into_iter()
                                            .map(|mut c| {
                                                c.key = pk.iter().any(|(k, _)| *k == c.name);
                                                c
                                            })
                                            .collect();
                                        let pk_idx = pk
                                            .iter()
                                            .filter_map(|(k, _)| cols.iter().position(|c| c.name == *k))
                                            .collect();
                                        Rel { table: ti, cols, pk_idx }
                                    });
                                rels.insert(r.oid, rel);
                            }
                            Msg::Truncate { rels: oids } => {
                                for o in oids {
                                    if let Some(Some(r)) = rels.get(&o) {
                                        tracing::warn!(
                                            "cdc {name}: TRUNCATE of {}.{} is not emitted as events",
                                            tables[r.table].schema,
                                            tables[r.table].name
                                        );
                                    }
                                }
                            }
                            Msg::Other(_) => {}
                            change => {
                                let (final_lsn, commit_ts, xid, idx) =
                                    txn.as_mut().context("change outside a transaction")?;
                                let (Msg::Insert { rel: rel_oid, .. }
                                | Msg::Update { rel: rel_oid, .. }
                                | Msg::Delete { rel: rel_oid, .. }) = &change
                                else {
                                    unreachable!("invariant: other messages are matched above")
                                };
                                let rel_oid = *rel_oid;
                                let Some(rel) = rels
                                    .get(&rel_oid)
                                    .with_context(|| format!("change for unknown relation {rel_oid}"))?
                                else {
                                    continue;
                                };
                                let t = &tables[rel.table];
                                let mut out: Vec<Event> = vec![];
                                match &change {
                                    Msg::Insert { new, .. } => out.push((
                                        'c',
                                        None,
                                        Some(convert::row(&rel.cols, new, None)),
                                        convert::key(&rel.cols, new),
                                        pk_text(&rel.pk_idx, new),
                                    )),
                                    Msg::Update { old, new, .. } => {
                                        let old_vals = old.as_ref().map(|(_, o)| o.as_slice());
                                        let key_changed = old_vals.is_some_and(|o| {
                                            !rel.pk_idx.is_empty()
                                                && pk_text(&rel.pk_idx, o) != pk_text(&rel.pk_idx, new)
                                        });
                                        if key_changed {
                                            let o = old_vals.expect("invariant: key_changed implies old");
                                            out.push((
                                                'd',
                                                Some(convert::row(&rel.cols, o, None)),
                                                None,
                                                convert::key(&rel.cols, o),
                                                pk_text(&rel.pk_idx, o),
                                            ));
                                            out.push((
                                                '-',
                                                None,
                                                None,
                                                convert::key(&rel.cols, o),
                                                pk_text(&rel.pk_idx, o),
                                            ));
                                            out.push((
                                                'c',
                                                None,
                                                Some(convert::row(&rel.cols, new, None)),
                                                convert::key(&rel.cols, new),
                                                pk_text(&rel.pk_idx, new),
                                            ));
                                        } else {
                                            let before = old
                                                .as_ref()
                                                .filter(|(k, _)| *k == b'O')
                                                .map(|(_, o)| convert::row(&rel.cols, o, None));
                                            let full_old =
                                                old.as_ref().filter(|(k, _)| *k == b'O').map(|(_, o)| o.as_slice());
                                            out.push((
                                                'u',
                                                before,
                                                Some(convert::row(&rel.cols, new, full_old)),
                                                convert::key(&rel.cols, new),
                                                pk_text(&rel.pk_idx, new),
                                            ));
                                        }
                                    }
                                    Msg::Delete { old: (_, o), .. } => {
                                        let key = convert::key(&rel.cols, o);
                                        out.push((
                                            'd',
                                            Some(convert::row(&rel.cols, o, None)),
                                            None,
                                            key.clone(),
                                            pk_text(&rel.pk_idx, o),
                                        ));
                                        if key.is_some() {
                                            out.push(('-', None, None, key, pk_text(&rel.pk_idx, o)));
                                        }
                                    }
                                    _ => {}
                                }
                                for (op, before, after, key, pk) in out {
                                    let pos = (*final_lsn, *idx);
                                    *idx += 1;
                                    if pos <= done[rel.table] {
                                        continue; // already in the topic (replay after a restart)
                                    }
                                    if *final_lsn < regions_until
                                        && self
                                            .in_resumed_snapshot(&mut cmp_conn, st, rel.table, t, *xid, *final_lsn, &pk)
                                            .await?
                                    {
                                        in_snapshot += 1;
                                        continue;
                                    }
                                    let value = (op != '-').then(|| {
                                        let src = Src {
                                            name: &self.cfg.topic_prefix,
                                            db: &self.db,
                                            schema: &t.schema,
                                            table: &t.name,
                                            ts_us: *commit_ts + PG_EPOCH_US,
                                            snapshot: "false",
                                            tx_id: Some(*xid),
                                            lsn: Some(start),
                                            last_commit_lsn: last_commit,
                                        };
                                        convert::envelope(
                                            before.as_deref(),
                                            after.as_deref(),
                                            &src,
                                            op,
                                            now_ms() * 1000,
                                        )
                                    });
                                    sink.push(
                                        &t.topic,
                                        key,
                                        value,
                                        [pos_header(&st.run, pos.0, pos.1)].into_iter().collect(),
                                    );
                                    events += u64::from(op != '-');
                                }
                            }
                        }
                    }
                }
            }
            // Flush when nothing more is ready (natural batching) or the buffer is full.
            if (!sink.is_empty() || unflushed_commit.is_some()) && (rx.is_empty() || sink.full()) {
                sink.flush().await?;
                if let Some(c) = unflushed_commit.take() {
                    confirmed = confirmed.max(c);
                }
            }
            if reply_now || last_status.elapsed() >= STATUS_EVERY {
                let now_pg = now_ms() * 1000 - PG_EPOCH_US;
                wr.send(b'd', &pg::standby_status(confirmed, now_pg, false)).await?;
                reply_now = false;
                last_status = Instant::now();
                if in_snapshot > 0 {
                    tracing::info!(
                        "cdc {name}: skipped {in_snapshot} changes already contained in the resumed snapshot"
                    );
                    in_snapshot = 0;
                }
                let ev = std::mem::take(&mut events);
                sink.status(|s| {
                    s.state = "streaming".into();
                    s.events += ev;
                    s.last_event_ms = last_event_ms.or(s.last_event_ms);
                    s.confirmed = Some(lsn_text(confirmed));
                    s.server = Some(lsn_text(server_end));
                    s.lag_bytes = Some(server_end.saturating_sub(confirmed));
                });
            }
        }
    }

    /// Exactly-once rule for resumed snapshots (module docs): is this change already contained
    /// in the snapshot rows of the region its row belongs to?
    #[allow(clippy::too_many_arguments)]
    async fn in_resumed_snapshot(
        &self,
        conn: &mut Option<Conn>,
        st: &State,
        ti: usize,
        t: &Table,
        xid: u32,
        final_lsn: u64,
        pk: &Option<Vec<String>>,
    ) -> Result<bool> {
        for r in st.regions.iter().rev() {
            // Is (table, key) at or after the region's start?
            let inside = match (r.table.cmp(&ti), &r.after_pk, pk) {
                (std::cmp::Ordering::Less, ..) => true,
                (std::cmp::Ordering::Greater, ..) => false,
                (_, None, _) => true,
                (_, Some(_), None) => false, // no key: counted as an earlier region (see the snapshot limit note)
                (_, Some(after), Some(k)) => {
                    if conn.is_none() {
                        *conn = Some(self.connect(false).await?);
                    }
                    let c = conn.as_mut().expect("invariant: set above");
                    c.value(&format!("SELECT ({})::text", pk_cmp_sql(&t.pk, k, ">", after))).await?.as_deref()
                        == Some("true")
                }
            };
            if inside {
                return Ok(final_lsn < r.lsn && r.sees(xid));
            }
        }
        Ok(false) // region 0: the slot's own exported snapshot, which the stream starts after
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn slot_setup_state_roundtrips_and_loads_legacy_state() {
        let mut state = State { run: "a".into(), slot: "vayu_shop".into(), setup_pending: true, ..State::default() };
        let mut serialized = serde_json::to_value(&state).unwrap();
        assert_eq!(serde_json::from_value::<State>(serialized.clone()).unwrap(), state);
        serialized.as_object_mut().unwrap().remove("setup_pending");
        state.setup_pending = false;
        assert_eq!(serde_json::from_value::<State>(serialized).unwrap(), state);
    }

    #[test]
    fn url_parsing() {
        let cfg = |url: &str| Config {
            name: "shop".into(),
            url: url.into(),
            tables: vec![],
            topic_prefix: "shop".into(),
            snapshot: SnapshotMode::Initial,
            password_env: None,
            password_file: None,
            removed: false,
        };
        let s = PgSource::new(cfg("postgres://cdc%40x@db.internal:6543/app?sslmode=disable")).unwrap();
        assert_eq!(
            (s.user.as_str(), s.host.as_str(), s.port, s.db.as_str(), s.slot.as_str()),
            ("cdc@x", "db.internal", 6543, "app", "vayu_shop")
        );
        let s = PgSource::new(cfg("postgresql://u@localhost/d")).unwrap();
        assert_eq!((s.host.as_str(), s.port), ("localhost", 5432));
        assert!(PgSource::new(cfg("postgres://localhost/d")).is_err());
        assert!(PgSource::new(cfg("postgres://u@localhost")).is_err());
    }

    #[test]
    fn snapshot_visibility() {
        let (xmin, xmax, xip) = Region::parse_snapshot("100:105:101,103").unwrap();
        let r = Region { table: 0, after_pk: None, xmin, xmax, xip, lsn: 0 };
        assert!(r.sees(99) && r.sees(102) && r.sees(104));
        assert!(!r.sees(101) && !r.sees(103) && !r.sees(105) && !r.sees(200));
        assert_eq!(Region::parse_snapshot("5:5:"), Some((5, 5, vec![])));
        // epoch 1: xmax = 2^32 + 10; a streamed xid 0xFFFFFFF0 belongs to epoch 0 (visible)
        let r = Region { table: 0, after_pk: None, xmin: (1 << 32) + 5, xmax: (1 << 32) + 10, xip: vec![], lsn: 0 };
        assert!(r.sees(0xFFFF_FFF0) && r.sees(7) && !r.sees(12));
    }

    #[test]
    fn pk_comparison_sql() {
        let pk = vec![("a".to_string(), "integer".to_string()), ("b".to_string(), "text".to_string())];
        assert_eq!(
            pk_cmp_sql(&pk, &["1".into(), "x'y".into()], ">", &["1".into(), "a".into()]),
            "ROW(CAST('1' AS integer), CAST('x''y' AS text)) > ROW(CAST('1' AS integer), CAST('a' AS text))"
        );
    }
}
