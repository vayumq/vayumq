// SPDX-License-Identifier: AGPL-3.0-only
// Copyright (c) 2026 Cubiconix Technologies Private Limited

//! Decoding of the logical replication stream: the CopyData framing (XLogData 'w', primary
//! keepalive 'k') from protocol-replication.html and the pgoutput messages (proto_version 1)
//! from protocol-logicalrep-message-formats.html. Pure functions, no I/O; never panics on bad
//! bytes (every read is checked).
//!
//! Debezium's counterpart is `connection/pgoutput/PgOutputMessageDecoder.java` (same message
//! set; it also reads tuple data as text, 'u' = unchanged TOAST, 'n' = NULL).

use anyhow::{Context, Result, bail};
use bytes::{Buf, Bytes};

/// Checked big-endian reader over a message body.
pub struct Rd(pub Bytes);

impl Rd {
    fn need(&self, n: usize) -> Result<()> {
        if self.0.remaining() < n {
            bail!("truncated message: need {n} bytes, have {}", self.0.remaining());
        }
        Ok(())
    }
    pub fn u8(&mut self) -> Result<u8> {
        self.need(1)?;
        Ok(self.0.get_u8())
    }
    pub fn u16(&mut self) -> Result<u16> {
        self.need(2)?;
        Ok(self.0.get_u16())
    }
    pub fn i32(&mut self) -> Result<i32> {
        self.need(4)?;
        Ok(self.0.get_i32())
    }
    pub fn u32(&mut self) -> Result<u32> {
        self.need(4)?;
        Ok(self.0.get_u32())
    }
    pub fn u64(&mut self) -> Result<u64> {
        self.need(8)?;
        Ok(self.0.get_u64())
    }
    pub fn i64(&mut self) -> Result<i64> {
        self.need(8)?;
        Ok(self.0.get_i64())
    }
    pub fn bytes(&mut self, n: usize) -> Result<Bytes> {
        self.need(n)?;
        Ok(self.0.split_to(n))
    }
    pub fn cstr(&mut self) -> Result<String> {
        crate::cdc::pg::cstr(&mut self.0)
    }
    pub fn rest(self) -> Bytes {
        self.0
    }
}

/// One CopyData payload of the replication stream.
#[derive(Debug, PartialEq)]
pub enum Copy {
    /// XLogData: WAL start of this message, server's current WAL end, pgoutput message.
    XLog { start: u64, end: u64, data: Bytes },
    /// Primary keepalive: server's WAL end, whether it wants a status update now.
    Keepalive { end: u64, reply: bool },
}

pub fn decode_copy(b: Bytes) -> Result<Copy> {
    let mut r = Rd(b);
    match r.u8()? {
        b'w' => {
            let (start, end, _time) = (r.u64()?, r.u64()?, r.i64()?);
            Ok(Copy::XLog { start, end, data: r.rest() })
        }
        b'k' => {
            let (end, _time) = (r.u64()?, r.i64()?);
            Ok(Copy::Keepalive { end, reply: r.u8()? != 0 })
        }
        t => bail!("unknown replication message {:?}", t as char),
    }
}

#[derive(Clone, Debug, PartialEq)]
pub struct Column {
    pub name: String,
    pub type_oid: u32,
    pub typmod: i32,
    /// Part of the replica identity (the primary key under REPLICA IDENTITY DEFAULT).
    pub key: bool,
}

#[derive(Clone, Debug, PartialEq)]
pub struct Relation {
    pub oid: u32,
    pub schema: String,
    pub name: String,
    /// relreplident: 'd' default (primary key), 'n' nothing, 'f' full, 'i' index.
    pub replident: u8,
    pub cols: Vec<Column>,
}

#[derive(Clone, Debug, PartialEq)]
pub enum Datum {
    Null,
    /// TOASTed value not changed by this UPDATE; Postgres does not send it.
    Unchanged,
    Text(String),
}

pub type Tuple = Vec<Datum>;

#[derive(Debug, PartialEq)]
pub enum Msg {
    /// final_lsn is the LSN of the commit record; commit_ts is µs since 2000-01-01.
    Begin {
        final_lsn: u64,
        commit_ts: i64,
        xid: u32,
    },
    Commit {
        lsn: u64,
        end_lsn: u64,
        commit_ts: i64,
    },
    Relation(Relation),
    Insert {
        rel: u32,
        new: Tuple,
    },
    /// old: ('K', key columns) when the key changed, or ('O', whole row) under REPLICA IDENTITY FULL.
    Update {
        rel: u32,
        old: Option<(u8, Tuple)>,
        new: Tuple,
    },
    Delete {
        rel: u32,
        old: (u8, Tuple),
    },
    Truncate {
        rels: Vec<u32>,
    },
    /// Origin, Type, logical decoding Message: nothing to emit.
    Other(u8),
}

fn tuple(r: &mut Rd) -> Result<Tuple> {
    let n = r.u16()?;
    let mut t = Vec::with_capacity(n as usize);
    for _ in 0..n {
        t.push(match r.u8()? {
            b'n' => Datum::Null,
            b'u' => Datum::Unchanged,
            b't' => {
                let len = r.i32()?;
                let len = usize::try_from(len).context("negative datum length")?;
                Datum::Text(String::from_utf8_lossy(&r.bytes(len)?).into_owned())
            }
            k => bail!("unsupported tuple datum kind {:?} (binary mode is not requested)", k as char),
        });
    }
    Ok(t)
}

pub fn decode(b: Bytes) -> Result<Msg> {
    let mut r = Rd(b);
    let tag = r.u8()?;
    Ok(match tag {
        b'B' => Msg::Begin { final_lsn: r.u64()?, commit_ts: r.i64()?, xid: r.u32()? },
        b'C' => {
            let _flags = r.u8()?;
            Msg::Commit { lsn: r.u64()?, end_lsn: r.u64()?, commit_ts: r.i64()? }
        }
        b'R' => {
            let oid = r.u32()?;
            let (schema, name) = (r.cstr()?, r.cstr()?);
            let replident = r.u8()?;
            let n = r.u16()?;
            let mut cols = Vec::with_capacity(n as usize);
            for _ in 0..n {
                let flags = r.u8()?;
                cols.push(Column { name: r.cstr()?, type_oid: r.u32()?, typmod: r.i32()?, key: flags & 1 == 1 });
            }
            Msg::Relation(Relation { oid, schema, name, replident, cols })
        }
        b'I' => {
            let rel = r.u32()?;
            if r.u8()? != b'N' {
                bail!("insert without new tuple");
            }
            Msg::Insert { rel, new: tuple(&mut r)? }
        }
        b'U' => {
            let rel = r.u32()?;
            let mut kind = r.u8()?;
            let mut old = None;
            if matches!(kind, b'K' | b'O') {
                old = Some((kind, tuple(&mut r)?));
                kind = r.u8()?;
            }
            if kind != b'N' {
                bail!("update without new tuple");
            }
            Msg::Update { rel, old, new: tuple(&mut r)? }
        }
        b'D' => {
            let rel = r.u32()?;
            let kind = r.u8()?;
            if !matches!(kind, b'K' | b'O') {
                bail!("delete without old tuple");
            }
            Msg::Delete { rel, old: (kind, tuple(&mut r)?) }
        }
        b'T' => {
            let n = r.u32()?;
            let _options = r.u8()?;
            Msg::Truncate { rels: (0..n.min(65536)).map(|_| r.u32()).collect::<Result<_>>()? }
        }
        t => Msg::Other(t),
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    fn hex(s: &str) -> Bytes {
        Bytes::from((0..s.len()).step_by(2).map(|i| u8::from_str_radix(&s[i..i + 2], 16).unwrap()).collect::<Vec<_>>())
    }
    fn t(s: &str) -> Datum {
        Datum::Text(s.into())
    }

    // Captured from postgres:17.12 with pg_logical_slot_peek_binary_changes(..., 'proto_version',
    // '1', 'publication_names', 'p') for:
    //   create table t(id int primary key, name text, amt numeric(10,2), ts timestamptz, j jsonb,
    //                  u uuid, b bytea, arr int[], big text);  -- row 1 has a TOASTed `big`
    //   begin; insert into t values (2,'a''b',12.50,'2026-01-31 10:00:00.123456+00','{"x":1}',
    //          'a0eebc99-...', '\x0102', ARRAY[1,NULL,3], null); update t set name='c' where id=1; commit;
    //   update t set id=3 where id=2; delete from t where id=3;
    //   create table nopk(a int, b text) replica identity full: insert, update, delete
    const BEGIN: &str = "420000000001566020000304596a04b9a8000002ff";
    const REL_T: &str = "52000040177075626c69630074006400090169640000000017ffffffff006e616d650000000019ffffffff00616d7400000006a4000a000600747300000004a0ffffffff006a0000000edaffffffff00750000000b86ffffffff00620000000011ffffffff0061727200000003efffffffff006269670000000019ffffffff";
    const INSERT: &str = "49000040174e00097400000001327400000003612762740000000531322e3530740000001d323032362d30312d33312031303a30303a30302e3132333435362b303074000000087b2278223a20317d740000002461306565626339392d396330622d346566382d626236642d36626239626433383061313174000000065c7830313032740000000a7b312c4e554c4c2c337d6e";
    const UPDATE_TOAST: &str = "55000040174e00097400000001317400000001636e6e6e6e6e6e75";
    const COMMIT: &str = "430000000000015660200000000001566050000304596a04b9a8";
    const UPDATE_KEY: &str = "55000040174b00097400000001326e6e6e6e6e6e6e6e4e00097400000001337400000003612762740000000531322e3530740000001d323032362d30312d33312031303a30303a30302e3132333435362b303074000000087b2278223a20317d740000002461306565626339392d396330622d346566382d626236642d36626239626433383061313174000000065c7830313032740000000a7b312c4e554c4c2c337d6e";
    const DELETE_KEY: &str = "44000040174b00097400000001336e6e6e6e6e6e6e6e";
    const REL_NOPK: &str = "520000401e7075626c6963006e6f706b0066000201610000000017ffffffff01620000000019ffffffff";
    const UPDATE_FULL: &str = "550000401e4f00027400000001317400000001784e0002740000000131740000000179";
    const DELETE_FULL: &str = "440000401e4f0002740000000131740000000179";
    // after `alter table t add column extra int`: the relation is sent again with 10 columns
    const REL_T_ADDED: &str = "52000040177075626c696300740064000a0169640000000017ffffffff006e616d650000000019ffffffff00616d7400000006a4000a000600747300000004a0ffffffff006a0000000edaffffffff00750000000b86ffffffff00620000000011ffffffff0061727200000003efffffffff006269670000000019ffffffff0065787472610000000017ffffffff";

    #[test]
    fn begin_commit() {
        assert_eq!(
            decode(hex(BEGIN)).unwrap(),
            Msg::Begin { final_lsn: 0x1566020, commit_ts: 0x304596a04b9a8, xid: 767 }
        );
        assert_eq!(
            decode(hex(COMMIT)).unwrap(),
            Msg::Commit { lsn: 0x1566020, end_lsn: 0x1566050, commit_ts: 0x304596a04b9a8 }
        );
    }

    #[test]
    fn relation() {
        let Msg::Relation(r) = decode(hex(REL_T)).unwrap() else { panic!() };
        assert_eq!((r.oid, r.schema.as_str(), r.name.as_str(), r.replident), (16407, "public", "t", b'd'));
        let names: Vec<_> = r.cols.iter().map(|c| c.name.as_str()).collect();
        assert_eq!(names, ["id", "name", "amt", "ts", "j", "u", "b", "arr", "big"]);
        assert!(r.cols[0].key && !r.cols[1].key);
        assert_eq!((r.cols[0].type_oid, r.cols[2].type_oid, r.cols[2].typmod), (23, 1700, (10 << 16 | 2) + 4));
        assert_eq!(
            [r.cols[3].type_oid, r.cols[4].type_oid, r.cols[5].type_oid, r.cols[6].type_oid, r.cols[7].type_oid],
            [1184, 3802, 2950, 17, 1007]
        );
        let Msg::Relation(r2) = decode(hex(REL_T_ADDED)).unwrap() else { panic!() };
        assert_eq!(r2.cols.len(), 10);
        assert_eq!(r2.cols[9].name, "extra");
        let Msg::Relation(n) = decode(hex(REL_NOPK)).unwrap() else { panic!() };
        assert_eq!((n.replident, n.cols.iter().all(|c| c.key)), (b'f', true));
    }

    #[test]
    fn insert_update_delete() {
        let Msg::Insert { rel, new } = decode(hex(INSERT)).unwrap() else { panic!() };
        assert_eq!(rel, 16407);
        assert_eq!(
            new,
            [
                t("2"),
                t("a'b"),
                t("12.50"),
                t("2026-01-31 10:00:00.123456+00"),
                t("{\"x\": 1}"),
                t("a0eebc99-9c0b-4ef8-bb6d-6bb9bd380a11"),
                t("\\x0102"),
                t("{1,NULL,3}"),
                Datum::Null
            ]
        );
        let Msg::Update { old, new, .. } = decode(hex(UPDATE_TOAST)).unwrap() else { panic!() };
        assert_eq!(old, None);
        assert_eq!(new[1], t("c"));
        assert_eq!(new[8], Datum::Unchanged);
        let Msg::Update { old: Some((b'K', k)), new, .. } = decode(hex(UPDATE_KEY)).unwrap() else { panic!() };
        assert_eq!((&k[0], &k[1], &new[0]), (&t("2"), &Datum::Null, &t("3")));
        assert_eq!(
            decode(hex(DELETE_KEY)).unwrap(),
            Msg::Delete {
                rel: 16407,
                old: (b'K', [t("3")].into_iter().chain(std::iter::repeat_n(Datum::Null, 8)).collect())
            }
        );
        let Msg::Update { old: Some((b'O', o)), new, .. } = decode(hex(UPDATE_FULL)).unwrap() else { panic!() };
        assert_eq!((o, new), (vec![t("1"), t("x")], vec![t("1"), t("y")]));
        let Msg::Delete { old: (b'O', o), .. } = decode(hex(DELETE_FULL)).unwrap() else { panic!() };
        assert_eq!(o, [t("1"), t("y")]);
    }

    #[test]
    fn truncated_input_is_an_error_not_a_panic() {
        for m in [BEGIN, REL_T, INSERT, UPDATE_KEY, COMMIT] {
            let b = hex(m);
            for cut in 0..b.len() {
                let _ = decode(b.slice(..cut)); // must not panic
            }
        }
        assert!(decode(hex(INSERT).slice(..20)).is_err());
    }

    #[test]
    fn copy_framing() {
        let mut w = vec![b'w'];
        w.extend(5u64.to_be_bytes());
        w.extend(9u64.to_be_bytes());
        w.extend(0i64.to_be_bytes());
        w.extend(hex(BEGIN));
        let Copy::XLog { start, end, data } = decode_copy(Bytes::from(w)).unwrap() else { panic!() };
        assert_eq!((start, end, data,), (5, 9, hex(BEGIN)));
        let mut k = vec![b'k'];
        k.extend(7u64.to_be_bytes());
        k.extend(0i64.to_be_bytes());
        k.push(1);
        assert_eq!(decode_copy(Bytes::from(k)).unwrap(), Copy::Keepalive { end: 7, reply: true });
        assert!(decode_copy(Bytes::from_static(b"k\0")).is_err());
    }
}
