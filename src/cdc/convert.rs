// SPDX-License-Identifier: AGPL-3.0-only
// Copyright (c) 2026 Cubiconix Technologies Private Limited

//! Postgres values (text format) to Debezium-compatible JSON, and the change event envelope.
//!
//! Output matches Debezium's PostgreSQL connector with Kafka Connect's JsonConverter and
//! `schemas.enable=false`, default settings except `decimal.handling.mode=string`:
//!   ints, oid -> number; float -> number ("NaN"/"Infinity" as strings, like Jackson's
//!   QUOTE_NON_NUMERIC_NUMBERS); bool -> true/false; numeric/money -> string (exact; Debezium's
//!   default "precise" mode writes unscaled bytes that a schemaless consumer cannot decode);
//!   date -> days since epoch; timestamp -> epoch ms (precision <= 3) or µs (Timestamp /
//!   MicroTimestamp, time.precision.mode=adaptive); timestamptz -> ISO-8601 UTC string
//!   (ZonedTimestamp); time -> ms or µs of day (Time / MicroTime); timetz -> ISO string
//!   (ZonedTime); interval -> µs with 365.25/12 days per month (MicroDuration.durationMicros);
//!   bytea -> base64 (JsonConverter writes BYTES as base64); json/jsonb/xml/uuid/text/enum and
//!   anything else -> string; arrays of the above -> JSON arrays (nested for multi-dimensional).
//!   Unchanged TOAST values -> "__debezium_unavailable_value" (Debezium's default
//!   unavailable.value.placeholder, UnchangedToastedPlaceholder.java).
//! Sources: Debezium PostgresValueConverter.java, io/debezium/time/*.java, AbstractSourceInfoStructMaker.java,
//! PostgresSourceInfoStructMaker.java; Postgres datatype-datetime.html (ISO output style),
//! arrays.html#ARRAYS-IO (array literal syntax).

use base64::Engine;
use std::fmt::Write;

use crate::cdc::pgoutput::{Column, Datum};

pub const UNAVAILABLE: &str = "__debezium_unavailable_value";
/// 2000-01-01 (Postgres epoch) in Unix µs.
pub const PG_EPOCH_US: i64 = 946_684_800_000_000;

pub fn json_str(out: &mut String, s: &str) {
    out.push_str(&serde_json::to_string(s).expect("invariant: serializing a str cannot fail"));
}

fn is_int(s: &str) -> bool {
    let d = s.strip_prefix('-').unwrap_or(s);
    !d.is_empty() && d.bytes().all(|c| c.is_ascii_digit())
}

/// Element type of a built-in array type.
fn array_elem(oid: u32) -> Option<u32> {
    Some(match oid {
        1000 => 16,
        1001 => 17,
        1002 => 18,
        1003 => 19,
        1005 => 21,
        1007 => 23,
        1009 => 25,
        1014 => 1042,
        1015 => 1043,
        1016 => 20,
        1021 => 700,
        1022 => 701,
        1028 => 26,
        1115 => 1114,
        1182 => 1082,
        1183 => 1083,
        1185 => 1184,
        1187 => 1186,
        1231 => 1700,
        1270 => 1266,
        199 => 114,
        2951 => 2950,
        3807 => 3802,
        _ => return None,
    })
}

/// Writes the JSON for one non-null value in Postgres text output (DateStyle ISO, TimeZone UTC,
/// IntervalStyle iso_8601, bytea_output hex: set by `pg::Conn::connect`).
pub fn value(out: &mut String, oid: u32, typmod: i32, s: &str) {
    let ok = match oid {
        20 | 21 | 23 | 26 if is_int(s) => {
            out.push_str(s);
            true
        }
        700 | 701 if s.parse::<f64>().is_ok_and(f64::is_finite) => {
            out.push_str(s);
            true
        }
        16 => {
            out.push_str(if s == "t" { "true" } else { "false" });
            true
        }
        // Debezium decimal.handling.mode=string: BigDecimal.toString, NaN as "NAN"; money as a plain decimal
        1700 if s == "NaN" => {
            out.push_str("\"NAN\"");
            true
        }
        790 => {
            let neg = s.contains('-') || s.starts_with('(');
            let digits: String = s.chars().filter(|c| c.is_ascii_digit() || *c == '.').collect();
            json_str(out, &format!("{}{digits}", if neg { "-" } else { "" }));
            true
        }
        17 => match decode_hex(s) {
            Some(b) => {
                json_str(out, &base64::engine::general_purpose::STANDARD.encode(b));
                true
            }
            None => false,
        },
        1082 => date_days(s).map(|d| write!(out, "{d}").unwrap()).is_some(),
        1114 => timestamp_us(s)
            .map(|us| {
                if precision(typmod) <= 3 { write!(out, "{}", us.div_euclid(1000)) } else { write!(out, "{us}") }
                    .unwrap()
            })
            .is_some(),
        1184 => match timestamp_us(s) {
            Some(us) => {
                json_str(out, &iso_utc(us, precision(typmod)));
                true
            }
            None => false,
        },
        1083 => time_us(s)
            .map(|us| if precision(typmod) <= 3 { write!(out, "{}", us / 1000) } else { write!(out, "{us}") }.unwrap())
            .is_some(),
        1266 => match timetz_utc_us(s) {
            Some(us) => {
                // ZonedTime: java ISO_OFFSET_TIME, no trailing zeros (checked against Debezium 3.7.1)
                let t = iso_utc(us, 6);
                let t = &t[t.find('T').expect("invariant: iso_utc has a T") + 1..t.len() - 1];
                json_str(out, &format!("{}Z", t.trim_end_matches('0').trim_end_matches('.')));
                true
            }
            None => false,
        },
        1186 => interval_us(s).map(|us| write!(out, "{us}").unwrap()).is_some(),
        _ => match array_elem(oid) {
            Some(elem) => match parse_array(s) {
                Some(a) => {
                    write_array(out, elem, typmod, &a);
                    true
                }
                None => false,
            },
            None => false,
        },
    };
    if !ok {
        json_str(out, s); // numeric, text, json, uuid, enum, infinity timestamps, ...
    }
}

fn precision(typmod: i32) -> i32 {
    if typmod < 0 { 6 } else { typmod }
}

fn decode_hex(s: &str) -> Option<Vec<u8>> {
    let h = s.strip_prefix("\\x")?.as_bytes();
    if h.len() % 2 != 0 {
        return None;
    }
    h.chunks(2).map(|c| u8::from_str_radix(std::str::from_utf8(c).ok()?, 16).ok()).collect()
}

/// Howard Hinnant's days_from_civil.
fn days_from_civil(y: i64, m: i64, d: i64) -> i64 {
    let y = if m <= 2 { y - 1 } else { y };
    let era = y.div_euclid(400);
    let yoe = y - era * 400;
    let doy = (153 * (if m > 2 { m - 3 } else { m + 9 }) + 2) / 5 + d - 1;
    era * 146_097 + yoe * 365 + yoe / 4 - yoe / 100 + doy - 719_468
}

pub(crate) fn civil_from_days(z: i64) -> (i64, i64, i64) {
    let z = z + 719_468;
    let era = z.div_euclid(146_097);
    let doe = z - era * 146_097;
    let yoe = (doe - doe / 1460 + doe / 36524 - doe / 146_096) / 365;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let d = doy - (153 * mp + 2) / 5 + 1;
    let m = if mp < 10 { mp + 3 } else { mp - 9 };
    (yoe + era * 400 + i64::from(m <= 2), m, d)
}

fn num(s: &str) -> Option<i64> {
    (!s.is_empty() && s.bytes().all(|c| c.is_ascii_digit())).then(|| s.parse().ok()).flatten()
}

/// "YYYY-MM-DD" (AD only; BC dates and infinity stay strings).
fn date_days(s: &str) -> Option<i64> {
    let mut p = s.splitn(3, '-');
    let (y, m, d) = (num(p.next()?)?, num(p.next()?)?, num(p.next()?)?);
    ((1..=12).contains(&m) && (1..=31).contains(&d)).then(|| days_from_civil(y, m, d))
}

/// "HH:MM:SS[.ffffff]" -> µs of day.
fn time_us(s: &str) -> Option<i64> {
    let (hms, frac) = s.split_once('.').unwrap_or((s, ""));
    let mut p = hms.splitn(3, ':');
    let (h, m, sec) = (num(p.next()?)?, num(p.next()?)?, num(p.next()?)?);
    let f = if frac.is_empty() { 0 } else { num(frac).filter(|_| frac.len() <= 6)? * 10i64.pow(6 - frac.len() as u32) };
    Some(((h * 60 + m) * 60 + sec) * 1_000_000 + f)
}

/// "YYYY-MM-DD HH:MM:SS[.ffffff][+HH[:MM[:SS]]]" -> Unix µs.
fn timestamp_us(s: &str) -> Option<i64> {
    let (date, rest) = s.split_once(' ')?;
    let days = date_days(date)?;
    let (time, off) = match rest.find(['+', '-']) {
        Some(i) => (&rest[..i], Some(&rest[i..])),
        None => (rest, None),
    };
    let mut us = days * 86_400_000_000 + time_us(time)?;
    if let Some(off) = off {
        let sign = if off.starts_with('-') { -1 } else { 1 };
        let mut parts = off[1..].split(':');
        let (h, m, sec) = (num(parts.next()?)?, parts.next().map_or(Some(0), num)?, parts.next().map_or(Some(0), num)?);
        us -= sign * ((h * 60 + m) * 60 + sec) * 1_000_000;
    }
    Some(us)
}

/// "HH:MM:SS[.f]+HH[:MM]" -> µs of day in UTC (Debezium ZonedTime moves the offset to UTC).
fn timetz_utc_us(s: &str) -> Option<i64> {
    let i = s.rfind(['+', '-'])?;
    let local = time_us(&s[..i])?;
    let sign = if s[i..].starts_with('-') { -1 } else { 1 };
    let mut p = s[i + 1..].split(':');
    let (h, m) = (num(p.next()?)?, p.next().map_or(Some(0), num)?);
    Some((local - sign * (h * 60 + m) * 60_000_000).rem_euclid(86_400_000_000))
}

/// Unix µs -> "2026-01-31T10:00:00.123456Z", `digits` fraction digits (the column precision:
/// Debezium 3 ZonedTimestamp/ZonedTime pad to it, e.g. "...T00:00:00.000000Z").
pub fn iso_utc(us: i64, digits: i32) -> String {
    let (days, rem) = (us.div_euclid(86_400_000_000), us.rem_euclid(86_400_000_000));
    let (y, m, d) = civil_from_days(days);
    let (secs, frac) = (rem / 1_000_000, rem % 1_000_000);
    let mut s = format!("{y:04}-{m:02}-{d:02}T{:02}:{:02}:{:02}", secs / 3600, secs / 60 % 60, secs % 60);
    let digits = digits.clamp(0, 6) as usize;
    if digits > 0 {
        s += &format!(".{frac:06}")[..digits + 1];
    }
    s.push('Z');
    s
}

/// ISO 8601 interval "P1Y2M3DT4H5M6.5S" (IntervalStyle iso_8601; parts may be negative) -> µs,
/// Debezium MicroDuration.durationMicros with DAYS_PER_MONTH_AVG = 365.25 / 12.
fn interval_us(s: &str) -> Option<i64> {
    let body = s.strip_prefix('P')?;
    let (date, time) = body.split_once('T').unwrap_or((body, ""));
    let (mut months, mut days, mut secs) = (0f64, 0f64, 0f64);
    for (part, is_time) in [(date, false), (time, true)] {
        let mut n = String::new();
        for c in part.chars() {
            if c.is_ascii_digit() || c == '.' || c == '-' {
                n.push(c);
                continue;
            }
            let v: f64 = n.parse().ok()?;
            n.clear();
            match (c, is_time) {
                ('Y', false) => months += v * 12.0,
                ('M', false) => months += v,
                ('W', false) => days += v * 7.0,
                ('D', false) => days += v,
                ('H', true) => secs += v * 3600.0,
                ('M', true) => secs += v * 60.0,
                ('S', true) => secs += v,
                _ => return None,
            }
        }
        if !n.is_empty() {
            return None;
        }
    }
    let total_days = months * (365.25 / 12.0) + days;
    Some(((total_days * 86_400.0 + secs) * 1e6) as i64)
}

#[derive(Debug, PartialEq)]
enum Arr {
    Null,
    S(String),
    L(Vec<Arr>),
}

/// Postgres array literal: `{1,NULL,"a b","x\"y"}`, nested `{{1,2},{3,4}}`, optional `[1:2]=` bounds.
fn parse_array(s: &str) -> Option<Arr> {
    let s = if s.starts_with('[') { &s[s.find('=')? + 1..] } else { s };
    let b = s.as_bytes();
    let mut i = 0;
    let a = parse_level(b, &mut i)?;
    (i == b.len()).then_some(a)
}

fn parse_level(b: &[u8], i: &mut usize) -> Option<Arr> {
    if b.get(*i) != Some(&b'{') {
        return None;
    }
    *i += 1;
    let mut items = vec![];
    if b.get(*i) == Some(&b'}') {
        *i += 1;
        return Some(Arr::L(items));
    }
    loop {
        match b.get(*i)? {
            b'{' => items.push(parse_level(b, i)?),
            b'"' => {
                *i += 1;
                let mut v = vec![];
                loop {
                    match *b.get(*i)? {
                        b'\\' => {
                            v.push(*b.get(*i + 1)?);
                            *i += 2;
                        }
                        b'"' => {
                            *i += 1;
                            break;
                        }
                        c => {
                            v.push(c);
                            *i += 1;
                        }
                    }
                }
                items.push(Arr::S(String::from_utf8(v).ok()?));
            }
            _ => {
                let start = *i;
                while !matches!(b.get(*i)?, b',' | b'}') {
                    *i += 1;
                }
                let v = std::str::from_utf8(&b[start..*i]).ok()?.trim();
                items.push(if v.eq_ignore_ascii_case("NULL") { Arr::Null } else { Arr::S(v.to_string()) });
            }
        }
        match b.get(*i)? {
            b',' => *i += 1,
            b'}' => {
                *i += 1;
                return Some(Arr::L(items));
            }
            _ => return None,
        }
    }
}

fn write_array(out: &mut String, elem: u32, typmod: i32, a: &Arr) {
    match a {
        Arr::Null => out.push_str("null"),
        Arr::S(s) => value(out, elem, typmod, s),
        Arr::L(items) => {
            out.push('[');
            for (i, x) in items.iter().enumerate() {
                if i > 0 {
                    out.push(',');
                }
                write_array(out, elem, typmod, x);
            }
            out.push(']');
        }
    }
}

fn datum(out: &mut String, c: &Column, d: &Datum, fallback: Option<&Datum>) {
    match (d, fallback) {
        (Datum::Null, _) => out.push_str("null"),
        (Datum::Text(s), _) | (Datum::Unchanged, Some(Datum::Text(s))) => value(out, c.type_oid, c.typmod, s),
        (Datum::Unchanged, _) => json_str(out, UNAVAILABLE),
    }
}

/// `{"col": value, ...}` in table column order. An unchanged TOAST value is taken from
/// `fallback` (the old row under REPLICA IDENTITY FULL) when it has one.
pub fn row(cols: &[Column], vals: &[Datum], fallback: Option<&[Datum]>) -> String {
    let mut out = String::from("{");
    for (i, c) in cols.iter().enumerate() {
        if i > 0 {
            out.push(',');
        }
        json_str(&mut out, &c.name);
        out.push(':');
        // Fewer values than columns: a column added after this change was decoded.
        datum(&mut out, c, vals.get(i).unwrap_or(&Datum::Null), fallback.and_then(|f| f.get(i)));
    }
    out.push('}');
    out
}

/// Kafka key: the primary key columns as a JSON object; None for a table without one.
pub fn key(cols: &[Column], vals: &[Datum]) -> Option<String> {
    let mut out = String::from("{");
    let mut any = false;
    for (i, c) in cols.iter().enumerate().filter(|(_, c)| c.key) {
        if any {
            out.push(',');
        }
        any = true;
        json_str(&mut out, &c.name);
        out.push(':');
        datum(&mut out, c, vals.get(i).unwrap_or(&Datum::Null), None);
    }
    out.push('}');
    any.then_some(out)
}

/// Debezium `source` block (PostgresSourceInfoStructMaker field order).
pub struct Src<'a> {
    pub name: &'a str,
    pub db: &'a str,
    pub schema: &'a str,
    pub table: &'a str,
    /// Commit time (streaming) or snapshot time, Unix µs.
    pub ts_us: i64,
    /// "true" / "last" for snapshot rows, "false" when streaming.
    pub snapshot: &'a str,
    pub tx_id: Option<u32>,
    pub lsn: Option<u64>,
    pub last_commit_lsn: Option<u64>,
}

/// The change event value: before, after, source, transaction, op, ts_ms/ts_us/ts_ns.
pub fn envelope(before: Option<&str>, after: Option<&str>, src: &Src, op: char, now_us: i64) -> String {
    let mut o = String::with_capacity(before.map_or(0, str::len) + after.map_or(0, str::len) + 400);
    let _ = write!(
        o,
        "{{\"before\":{},\"after\":{},\"source\":{{\"version\":",
        before.unwrap_or("null"),
        after.unwrap_or("null")
    );
    json_str(&mut o, concat!("vayumq-", env!("CARGO_PKG_VERSION")));
    o.push_str(",\"connector\":\"postgresql\",\"name\":");
    json_str(&mut o, src.name);
    let _ = write!(o, ",\"ts_ms\":{},\"snapshot\":", src.ts_us.div_euclid(1000));
    json_str(&mut o, src.snapshot);
    o.push_str(",\"db\":");
    json_str(&mut o, src.db);
    o.push_str(",\"sequence\":");
    let lsn_str = |l: Option<u64>| l.map_or("null".to_string(), |l| format!("\"{l}\""));
    json_str(&mut o, &format!("[{},{}]", lsn_str(src.last_commit_lsn), lsn_str(src.lsn)));
    let _ = write!(o, ",\"ts_us\":{},\"ts_ns\":{},\"schema\":", src.ts_us, src.ts_us.saturating_mul(1000));
    json_str(&mut o, src.schema);
    o.push_str(",\"table\":");
    json_str(&mut o, src.table);
    let opt = |v: Option<u64>| v.map_or("null".to_string(), |v| v.to_string());
    let _ = write!(
        o,
        ",\"txId\":{},\"lsn\":{},\"xmin\":null,\"origin\":null,\"origin_lsn\":null}},\"transaction\":null,\"op\":\"{op}\",\"ts_ms\":{},\"ts_us\":{now_us},\"ts_ns\":{}}}",
        opt(src.tx_id.map(u64::from)),
        opt(src.lsn),
        now_us.div_euclid(1000),
        now_us.saturating_mul(1000)
    );
    o
}

#[cfg(test)]
mod tests {
    use super::*;

    fn v(oid: u32, typmod: i32, s: &str) -> String {
        let mut o = String::new();
        value(&mut o, oid, typmod, s);
        o
    }

    #[test]
    fn scalars() {
        assert_eq!(v(23, -1, "42"), "42");
        assert_eq!(v(20, -1, "-9223372036854775808"), "-9223372036854775808");
        assert_eq!(v(701, -1, "1.5e+20"), "1.5e+20");
        assert_eq!(v(701, -1, "NaN"), "\"NaN\"");
        assert_eq!(v(700, -1, "-Infinity"), "\"-Infinity\"");
        assert_eq!(v(16, -1, "t"), "true");
        assert_eq!(v(1700, -1, "12345678901234567890.123456789"), "\"12345678901234567890.123456789\"");
        assert_eq!(v(25, -1, "a\"b\n"), "\"a\\\"b\\n\"");
        assert_eq!(v(3802, -1, "{\"x\": 1}"), "\"{\\\"x\\\": 1}\"");
        assert_eq!(v(2950, -1, "a0eebc99-9c0b-4ef8-bb6d-6bb9bd380a11"), "\"a0eebc99-9c0b-4ef8-bb6d-6bb9bd380a11\"");
        assert_eq!(v(17, -1, "\\x0102ff"), "\"AQL/\"");
        assert_eq!(v(17, -1, "\\x"), "\"\"");
    }

    #[test]
    fn dates_and_times() {
        assert_eq!(v(1082, -1, "1970-01-02"), "1");
        assert_eq!(v(1082, -1, "1969-12-31"), "-1");
        assert_eq!(v(1082, -1, "infinity"), "\"infinity\"");
        // timestamp(6) -> µs, timestamp(3) -> ms
        assert_eq!(v(1114, -1, "2026-01-31 10:00:00.123456"), "1769853600123456");
        assert_eq!(v(1114, 3, "2026-01-31 10:00:00.123"), "1769853600123");
        assert_eq!(v(1114, -1, "1969-12-31 23:59:59.5"), "-500000");
        assert_eq!(v(1184, -1, "2026-01-31 10:00:00.123456+00"), "\"2026-01-31T10:00:00.123456Z\"");
        assert_eq!(v(1184, -1, "2026-01-31 10:00:00+05:30"), "\"2026-01-31T04:30:00.000000Z\"");
        assert_eq!(v(1184, -1, "2026-01-31 10:00:00.5+00"), "\"2026-01-31T10:00:00.500000Z\"");
        // Captured from Debezium 3.7.1 (docs/proof/cdc.sh compares the rest of the shape)
        assert_eq!(v(1184, -1, "2026-02-01 00:00:00+00"), "\"2026-02-01T00:00:00.000000Z\"");
        assert_eq!(v(1083, -1, "10:00:00.25"), "36000250000");
        assert_eq!(v(1083, 0, "10:00:01"), "36001000");
        assert_eq!(v(1266, -1, "10:00:00.25+00"), "\"10:00:00.25Z\"");
        assert_eq!(v(1266, -1, "01:00:00+05:30"), "\"19:30:00Z\"");
        assert_eq!(v(1266, -1, "01:00:00.5+05:30"), "\"19:30:00.5Z\""); // Debezium 3.7.1 output
        assert_eq!(v(790, -1, "-$1,012.50"), "\"-1012.50\"");
        assert_eq!(v(1700, -1, "NaN"), "\"NAN\"");
        assert_eq!(
            v(1186, -1, "P1Y2M3DT4H5M6.5S"),
            ((14.0 * 365.25 / 12.0 + 3.0) * 86400e6 + (4.0 * 3600.0 + 5.0 * 60.0 + 6.5) * 1e6)
                .to_string()
                .split('.')
                .next()
                .unwrap()
        );
        assert_eq!(v(1186, -1, "PT-1H"), "-3600000000");
        assert_eq!(iso_utc(0, 0), "1970-01-01T00:00:00Z");
        assert_eq!(iso_utc(0, 6), "1970-01-01T00:00:00.000000Z");
        assert_eq!(iso_utc(-1, 6), "1969-12-31T23:59:59.999999Z");
        assert_eq!(iso_utc(1_500, 3), "1970-01-01T00:00:00.001Z");
    }

    #[test]
    fn arrays() {
        assert_eq!(v(1007, -1, "{1,NULL,3}"), "[1,null,3]");
        assert_eq!(v(1009, -1, "{a,\"b c\",\"d\\\"e\",NULL,\"NULL\"}"), "[\"a\",\"b c\",\"d\\\"e\",null,\"NULL\"]");
        assert_eq!(v(1007, -1, "{{1,2},{3,4}}"), "[[1,2],[3,4]]");
        assert_eq!(v(1007, -1, "[0:1]={5,6}"), "[5,6]");
        assert_eq!(v(1007, -1, "{}"), "[]");
        assert_eq!(v(1007, -1, "{1,2"), "\"{1,2\""); // malformed: kept as a string, no panic
    }

    fn col(name: &str, oid: u32, key: bool) -> Column {
        Column { name: name.into(), type_oid: oid, typmod: -1, key }
    }

    #[test]
    fn rows_keys_toast() {
        let cols = [col("id", 23, true), col("big", 25, false), col("n", 1700, false)];
        let t = |s: &str| Datum::Text(s.into());
        assert_eq!(
            row(&cols, &[t("1"), Datum::Unchanged, Datum::Null], None),
            "{\"id\":1,\"big\":\"__debezium_unavailable_value\",\"n\":null}"
        );
        assert_eq!(
            row(&cols, &[t("1"), Datum::Unchanged, Datum::Null], Some(&[t("1"), t("old"), Datum::Null])),
            "{\"id\":1,\"big\":\"old\",\"n\":null}"
        );
        assert_eq!(key(&cols, &[t("1"), t("x"), Datum::Null]).as_deref(), Some("{\"id\":1}"));
        assert_eq!(key(&[col("a", 23, false)], &[t("1")]), None);
        // a column added later than the change: null
        assert_eq!(row(&cols, &[t("1")], None), "{\"id\":1,\"big\":null,\"n\":null}");
    }

    #[test]
    fn envelope_shape() {
        let src = Src {
            name: "shop",
            db: "app",
            schema: "public",
            table: "orders",
            ts_us: 1_700_000_000_123_456,
            snapshot: "false",
            tx_id: Some(767),
            lsn: Some(22437920),
            last_commit_lsn: Some(22437888),
        };
        let e = envelope(None, Some("{\"id\":1}"), &src, 'c', 1_700_000_001_000_000);
        let j: serde_json::Value = serde_json::from_str(&e).unwrap();
        assert_eq!(j["after"]["id"], 1);
        assert!(j["before"].is_null() && j["transaction"].is_null());
        assert_eq!(j["op"], "c");
        assert_eq!(j["ts_ms"], 1_700_000_001_000i64);
        let s = &j["source"];
        assert_eq!(
            (s["connector"].as_str(), s["name"].as_str(), s["table"].as_str()),
            (Some("postgresql"), Some("shop"), Some("orders"))
        );
        assert_eq!(
            (s["ts_ms"].as_i64(), s["txId"].as_i64(), s["lsn"].as_i64()),
            (Some(1_700_000_000_123), Some(767), Some(22437920))
        );
        assert_eq!(s["sequence"], "[\"22437888\",\"22437920\"]");
        let keys: Vec<_> = j.as_object().unwrap().keys().cloned().collect();
        assert_eq!(keys.len(), 8);
    }
}
