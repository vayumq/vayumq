// SPDX-License-Identifier: AGPL-3.0-only
// Copyright (c) 2026 Cubiconix Technologies Private Limited

//! Records in the Confluent wire format: magic byte 0, the schema id (big-endian u32), then for
//! Protobuf the message indexes, then the payload. JSON in and out follows Karapace
//! core/serialization.py: Avro accepts plain values or Avro JSON tagged unions and returns
//! plain values, bytes and fixed are ISO-8859-1 strings, JSON Schema validates both ways and
//! Protobuf uses the proto3 JSON mapping of the schema's first message.

use std::collections::{BTreeMap, HashMap};

use apache_avro::reader::datum::GenericDatumReader;
use apache_avro::schema::{NamesRef, ResolvedSchema};
use apache_avro::writer::datum::GenericDatumWriter;
use apache_avro::{Schema, types::Value as A};
use prost_reflect::{DynamicMessage, FileDescriptor, MessageDescriptor, SerializeOptions, prost::Message};
use serde_json::{Map, Value, json};

use super::store::Parsed;

/// The record bytes for `value` under schema `id`.
pub(super) fn encode(id: i32, parsed: &Parsed, value: &Value) -> Result<Vec<u8>, String> {
    let mut out = vec![0];
    out.extend(id.to_be_bytes());
    match parsed {
        Parsed::Avro(a) => {
            let schema = a.schema();
            let resolved = ResolvedSchema::try_from(schema).map_err(|e| e.to_string())?;
            let datum = to_avro(schema, resolved.get_names(), value)?;
            let writer = GenericDatumWriter::builder(schema).build().map_err(|e| e.to_string())?;
            out.extend(writer.write_value_to_vec(datum).map_err(|e| e.to_string())?);
        }
        Parsed::Json(j) => {
            j.validator()?.validate(value).map_err(|e| e.to_string())?;
            out.extend(value.to_string().into_bytes());
        }
        Parsed::Protobuf(p) => {
            let desc = first_message(p.file())?;
            let msg = DynamicMessage::deserialize(desc, value).map_err(|e| e.to_string())?;
            out.push(0); // message indexes [0]
            out.extend(msg.encode_to_vec());
        }
    }
    Ok(out)
}

/// The schema id of a wire-format record, and its payload.
pub(crate) fn header(bytes: &[u8]) -> Option<(i32, &[u8])> {
    match bytes {
        [0, a, b, c, d, rest @ ..] => Some((i32::from_be_bytes([*a, *b, *c, *d]), rest)),
        _ => None,
    }
}

/// The JSON for a payload written with `parsed` (the bytes after the header).
pub(super) fn decode(parsed: &Parsed, mut payload: &[u8]) -> Result<Value, String> {
    match parsed {
        Parsed::Avro(a) => {
            let reader = GenericDatumReader::builder(a.schema()).build().map_err(|e| e.to_string())?;
            let v = reader.read_value(&mut payload).map_err(|e| e.to_string())?;
            if !payload.is_empty() {
                return Err("trailing bytes after the Avro value".into());
            }
            Ok(from_avro(v))
        }
        Parsed::Json(j) => {
            let v: Value = serde_json::from_slice(payload).map_err(|e| e.to_string())?;
            j.validator()?.validate(&v).map_err(|e| e.to_string())?;
            Ok(v)
        }
        Parsed::Protobuf(p) => {
            let mut desc = first_message(p.file())?;
            let path = indexes(&mut payload)?;
            for (depth, i) in path.iter().enumerate() {
                let i = usize::try_from(*i).map_err(|_| "negative message index")?;
                let next = if depth == 0 { p.file().messages().nth(i) } else { desc.child_messages().nth(i) };
                desc = next.ok_or_else(|| format!("message index {i} not in the schema"))?;
            }
            let msg = DynamicMessage::decode(desc, payload).map_err(|e| e.to_string())?;
            let opts = SerializeOptions::new().skip_default_fields(false);
            msg.serialize_with_options(serde_json::value::Serializer, &opts).map_err(|e| e.to_string())
        }
    }
}

fn first_message(file: &FileDescriptor) -> Result<MessageDescriptor, String> {
    file.messages().next().ok_or_else(|| "the Protobuf schema has no message".into())
}

/// Confluent message indexes: a zigzag varint count, then that many zigzag varints; 0 = [0].
fn indexes(buf: &mut &[u8]) -> Result<Vec<i64>, String> {
    let mut varint = || -> Result<i64, String> {
        let mut n: u64 = 0;
        for shift in (0..64).step_by(7) {
            let (&b, rest) = buf.split_first().ok_or("truncated message indexes")?;
            *buf = rest;
            n |= u64::from(b & 0x7f) << shift;
            if b < 0x80 {
                return Ok((n >> 1) as i64 ^ -((n & 1) as i64));
            }
        }
        Err("bad varint in message indexes".into())
    };
    let count = varint()?;
    if count == 0 {
        return Ok(vec![0]);
    }
    if !(1..=100).contains(&count) {
        return Err(format!("bad message index count {count}"));
    }
    (0..count).map(|_| varint()).collect()
}

fn latin1(s: &str) -> Result<Vec<u8>, String> {
    s.chars()
        .map(|c| u8::try_from(c as u32).map_err(|_| format!("'{c}' is not a byte (use \\u0000-\\u00ff)")))
        .collect()
}

fn type_name(s: &Schema, names: &NamesRef) -> String {
    match s {
        Schema::Ref { name } => names.get(name).map_or_else(|| name.to_string(), |s| type_name(s, names)),
        Schema::Record(r) => r.name.to_string(),
        Schema::Enum(e) => e.name.to_string(),
        Schema::Fixed(f) | Schema::Duration(f) => f.name.to_string(),
        Schema::Decimal(_) | Schema::BigDecimal => "bytes".into(),
        Schema::Uuid(_) => "string".into(),
        Schema::Date | Schema::TimeMillis => "int".into(),
        Schema::TimeMicros
        | Schema::TimestampMillis
        | Schema::TimestampMicros
        | Schema::TimestampNanos
        | Schema::LocalTimestampMillis
        | Schema::LocalTimestampMicros
        | Schema::LocalTimestampNanos => "long".into(),
        Schema::Array(_) => "array".into(),
        Schema::Map(_) => "map".into(),
        other => serde_json::to_value(other).ok().and_then(|v| v.as_str().map(str::to_owned)).unwrap_or_default(),
    }
}

fn to_avro(s: &Schema, names: &NamesRef, v: &Value) -> Result<A, String> {
    let bad = || format!("expected {} but got {v}", type_name(s, names));
    let int = || v.as_i64().and_then(|n| i32::try_from(n).ok()).ok_or_else(bad);
    let long = || v.as_i64().ok_or_else(bad);
    Ok(match s {
        Schema::Ref { name } => {
            return to_avro(names.get(name).ok_or_else(|| format!("unknown type {name}"))?, names, v);
        }
        Schema::Null if v.is_null() => A::Null,
        Schema::Boolean => A::Boolean(v.as_bool().ok_or_else(bad)?),
        Schema::Int => A::Int(int()?),
        Schema::Date => A::Date(int()?),
        Schema::TimeMillis => A::TimeMillis(int()?),
        Schema::Long => A::Long(long()?),
        Schema::TimeMicros => A::TimeMicros(long()?),
        Schema::TimestampMillis => A::TimestampMillis(long()?),
        Schema::TimestampMicros => A::TimestampMicros(long()?),
        Schema::TimestampNanos => A::TimestampNanos(long()?),
        Schema::LocalTimestampMillis => A::LocalTimestampMillis(long()?),
        Schema::LocalTimestampMicros => A::LocalTimestampMicros(long()?),
        Schema::LocalTimestampNanos => A::LocalTimestampNanos(long()?),
        Schema::Float => A::Float(v.as_f64().ok_or_else(bad)? as f32),
        Schema::Double => A::Double(v.as_f64().ok_or_else(bad)?),
        Schema::String => A::String(v.as_str().ok_or_else(bad)?.to_owned()),
        Schema::Uuid(_) => A::Uuid(v.as_str().and_then(|s| s.parse().ok()).ok_or_else(bad)?),
        Schema::Bytes => A::Bytes(latin1(v.as_str().ok_or_else(bad)?)?),
        Schema::Decimal(_) => {
            A::Decimal(apache_avro::Decimal::new(latin1(v.as_str().ok_or_else(bad)?)?).map_err(|e| e.to_string())?)
        }
        Schema::Fixed(f) => {
            let b = latin1(v.as_str().ok_or_else(bad)?)?;
            if b.len() != f.size {
                return Err(format!("{} needs {} bytes, got {}", f.name, f.size, b.len()));
            }
            A::Fixed(f.size, b)
        }
        Schema::Duration(_) => {
            let b: [u8; 12] = latin1(v.as_str().ok_or_else(bad)?)?.try_into().map_err(|_| "a duration is 12 bytes")?;
            A::Duration(b.into())
        }
        Schema::Enum(e) => {
            let sym = v.as_str().ok_or_else(bad)?;
            let i = e.symbols.iter().position(|s| s == sym).ok_or_else(|| format!("'{sym}' is not a {}", e.name))?;
            A::Enum(i as u32, sym.to_owned())
        }
        Schema::Array(a) => A::Array(
            v.as_array().ok_or_else(bad)?.iter().map(|x| to_avro(&a.items, names, x)).collect::<Result<_, _>>()?,
        ),
        Schema::Map(m) => A::Map(
            v.as_object()
                .ok_or_else(bad)?
                .iter()
                .map(|(k, x)| Ok((k.clone(), to_avro(&m.types, names, x)?)))
                .collect::<Result<HashMap<_, _>, String>>()?,
        ),
        Schema::Record(r) => {
            let o = v.as_object().ok_or_else(bad)?;
            let mut fields = Vec::with_capacity(r.fields.len());
            for f in &r.fields {
                let x = o.get(&f.name).or(f.default.as_ref()).ok_or_else(|| format!("missing field {}", f.name))?;
                fields.push((f.name.clone(), to_avro(&f.schema, names, x).map_err(|e| format!("{}: {e}", f.name))?));
            }
            A::Record(fields)
        }
        Schema::Union(u) => {
            let variants = u.variants();
            // Avro JSON: {"type name": value}. Else the first branch the plain value fits.
            if let Some((tag, inner)) = v.as_object().filter(|o| o.len() == 1).and_then(|o| o.iter().next()) {
                for (i, b) in variants.iter().enumerate() {
                    let name = type_name(b, names);
                    if name == *tag || name.rsplit('.').next() == Some(tag.as_str()) {
                        return Ok(A::Union(i as u32, Box::new(to_avro(b, names, inner)?)));
                    }
                }
            }
            for (i, b) in variants.iter().enumerate() {
                if let Ok(x) = to_avro(b, names, v) {
                    return Ok(A::Union(i as u32, Box::new(x)));
                }
            }
            return Err(format!("{v} matches no branch of the union"));
        }
        _ => return Err(bad()),
    })
}

fn bytes(b: &[u8]) -> Value {
    Value::String(b.iter().map(|&c| char::from(c)).collect())
}

fn from_avro(v: A) -> Value {
    match v {
        A::Null => Value::Null,
        A::Boolean(b) => json!(b),
        A::Int(n) | A::Date(n) | A::TimeMillis(n) => json!(n),
        A::Long(n)
        | A::TimeMicros(n)
        | A::TimestampMillis(n)
        | A::TimestampMicros(n)
        | A::TimestampNanos(n)
        | A::LocalTimestampMillis(n)
        | A::LocalTimestampMicros(n)
        | A::LocalTimestampNanos(n) => json!(n),
        A::Float(f) => json!(f),
        A::Double(f) => json!(f),
        A::Bytes(b) | A::Fixed(_, b) => bytes(&b),
        A::String(s) | A::Enum(_, s) => Value::String(s),
        A::Union(_, b) => from_avro(*b),
        A::Array(a) => Value::Array(a.into_iter().map(from_avro).collect()),
        A::Map(m) => Value::Object(
            m.into_iter().map(|(k, v)| (k, from_avro(v))).collect::<BTreeMap<_, _>>().into_iter().collect(),
        ),
        A::Record(fs) => Value::Object(fs.into_iter().map(|(k, v)| (k, from_avro(v))).collect::<Map<_, _>>()),
        A::Decimal(d) => Vec::<u8>::try_from(d).map_or(Value::Null, |b| bytes(&b)),
        A::BigDecimal(d) => Value::String(d.to_string()),
        A::Duration(d) => bytes(&<[u8; 12]>::from(d)),
        A::Uuid(u) => Value::String(u.to_string()),
    }
}

#[cfg(test)]
mod tests {
    #[test]
    fn message_indexes() {
        let mut b: &[u8] = &[0, 9];
        assert_eq!(super::indexes(&mut b).unwrap(), vec![0]);
        assert_eq!(b, &[9]);
        // Count 2 (zigzag 4), then 1 (zigzag 2) and 0: the first nested message of the second.
        let mut b: &[u8] = &[4, 2, 0, 7];
        assert_eq!(super::indexes(&mut b).unwrap(), vec![1, 0]);
        assert_eq!(b, &[7]);
        assert!(super::indexes(&mut &[2u8][..]).is_err());
        assert_eq!(super::header(&[0, 0, 0, 0, 5, 1]), Some((5, &[1u8][..])));
        assert_eq!(super::header(&[1, 0, 0, 0, 5]), None);
    }

    #[test]
    fn decimal_json_round_trip() {
        let s = apache_avro::Schema::parse_str(r#"{"type":"bytes","logicalType":"decimal","precision":6,"scale":2}"#)
            .unwrap();
        let names = Default::default();
        let v = serde_json::json!("\u{0}\u{ff}");
        let a = super::to_avro(&s, &names, &v).unwrap();
        assert_eq!(super::from_avro(a), v);
        assert!(super::to_avro(&s, &names, &serde_json::json!("")).is_err());
    }
}
