// SPDX-License-Identifier: AGPL-3.0-only
// Copyright (c) 2026 Cubiconix Technologies Private Limited

//! Replay of a compacted _schemas partition. See Karapace core/schema_reader.py,
//! core/schema_registry.py and core/key_format.py. Kafka compaction compares *bytes*,
//! so preserve the original key on updates, even for older key orders and magic values.
//! Parse schemas lazily. Compaction can put a referenced definition after its users.

use std::collections::{BTreeMap, BTreeSet};
use std::sync::OnceLock;
use std::time::{Duration, Instant};

use bytes::Bytes;
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};

use super::avro::Avro;
use super::json::Json;
use super::protobuf::Protobuf;
use super::{Error, Result};

#[derive(Clone, Debug, Deserialize, Serialize, Eq, PartialEq, Ord, PartialOrd)]
pub(super) struct Reference {
    pub name: String,
    pub subject: String,
    pub version: i32,
}

#[derive(Debug, Deserialize, Serialize)]
pub(super) struct Document {
    pub schema: String,
    #[serde(default = "avro", rename = "schemaType", skip_serializing_if = "is_avro")]
    pub kind: String,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub references: Vec<Reference>,
    // File name, source info and explicit presence of default values cannot be
    // reconstructed from .proto. Only accept these bytes from the log, never REST.
    #[serde(skip)]
    pub serialized: Option<String>,
}

impl Document {
    // Karapace TypedSchema.normalize_schema_str. Keep all metadata and array order.
    pub fn json_identity(&self) -> Result<String> {
        let mut schema: Value = serde_json::from_str(&self.schema).map_err(Error::invalid)?;
        schema.sort_all_objects();
        Ok(schema.to_string())
    }

    pub fn record(&self, subject: &str, id: i32, version: i32, deleted: bool) -> Value {
        let mut value = json!(self);
        value["subject"] = json!(subject);
        value["id"] = json!(id);
        value["version"] = json!(version);
        value["deleted"] = json!(deleted);
        if let Some(bytes) = &self.serialized {
            value["vayuProtobuf"] = json!(bytes);
        }
        value
    }

    pub fn parse(&self, store: &Store, deleted: bool) -> Result<Parsed> {
        match self.kind.as_str() {
            "JSON" => Json::parse(self, store, deleted).map(Parsed::Json),
            "PROTOBUF" => Protobuf::parse(self, store, deleted).map(Parsed::Protobuf),
            _ => Avro::parse(self, store, deleted).map(Parsed::Avro),
        }
    }

    pub fn matcher(&self, parsed: &Parsed, store: &Store) -> Result<impl Fn(&Entry) -> bool> {
        let identity = matches!(self.kind.as_str(), "AVRO" | "JSON").then(|| self.json_identity()).transpose()?;
        Ok(move |entry: &Entry| {
            if self.kind != entry.doc.kind || self.references != entry.doc.references {
                return false;
            }
            match parsed {
                Parsed::Avro(_) | Parsed::Json(_) => identity == entry.json_identity,
                Parsed::Protobuf(new) => {
                    matches!(entry.parsed(store), Ok(Parsed::Protobuf(old)) if new.canonical == old.canonical)
                }
            }
        })
    }
}

pub(super) enum Parsed {
    Avro(Avro),
    Json(Json),
    Protobuf(Protobuf),
}

impl Parsed {
    pub fn check(&self, old: &Self, level: &str) -> std::result::Result<(), String> {
        match (self, old) {
            (Self::Json(new), Self::Json(old)) => new.check(old, level),
            (Self::Avro(new), Self::Avro(old)) => new.check(old, level),
            (Self::Protobuf(new), Self::Protobuf(old)) => new.check(old, level),
            _ => Err("Schema type changed".into()),
        }
    }
}

fn avro() -> String {
    "AVRO".into()
}

fn is_avro(kind: &str) -> bool {
    kind == "AVRO"
}

pub(super) struct Entry {
    pub id: i32,
    pub doc: Document,
    pub deleted: bool,
    pub key: Bytes,
    json_identity: Option<String>,
    parsed: OnceLock<Parsed>,
}

impl Entry {
    pub fn parsed(&self, store: &Store) -> Result<&Parsed> {
        if let Some(parsed) = self.parsed.get() {
            return Ok(parsed);
        }
        let parsed = self.doc.parse(store, true)?;
        Ok(self.parsed.get_or_init(|| parsed))
    }

    pub fn response(&self, subject: &str, version: i32) -> Value {
        let mut body = json!(self.doc);
        body["id"] = json!(self.id);
        body["subject"] = json!(subject);
        body["version"] = json!(version);
        body
    }
}

#[derive(Serialize)]
struct Key<'a> {
    keytype: &'a str,
    subject: Option<&'a str>,
    #[serde(skip_serializing_if = "Option::is_none")]
    version: Option<i32>,
    magic: u8,
}

pub(super) fn key(kind: &str, subject: Option<&str>, version: Option<i32>) -> Bytes {
    let k = Key { keytype: kind, subject, version, magic: u8::from(version.is_some()) };
    serde_json::to_vec(&k).expect("invariant: a key contains only strings and integers").into()
}

#[derive(Debug)]
pub(super) struct Change {
    pub key: Bytes,
    pub value: Option<Bytes>,
}

impl Change {
    pub fn put(key: Bytes, body: Value) -> Self {
        Self { key, value: Some(body.to_string().into()) }
    }

    pub fn remove(key: Bytes) -> Self {
        Self { key, value: None }
    }
}

#[derive(Default)]
pub(super) struct Settings(BTreeMap<String, (Bytes, String)>);

impl Settings {
    pub fn get(&self, subject: &str) -> Option<&str> {
        self.0.get(subject).map(|(_, v)| v.as_str())
    }

    pub fn key(&self, kind: &str, subject: &str) -> Bytes {
        self.0
            .get(subject)
            .map(|(k, _)| k.clone())
            .unwrap_or_else(|| key(kind, (!subject.is_empty()).then_some(subject), None))
    }
}

pub(super) type Versions = BTreeMap<i32, Entry>;

#[derive(Default)]
pub(super) struct Store {
    pub subjects: BTreeMap<String, Versions>,
    pub ids: BTreeMap<i32, BTreeSet<(String, i32)>>,
    pub max_id: i32,
    pub config: Settings,
    pub mode: Settings,
    last_warning: Option<Instant>,
}

impl Store {
    pub fn level(&self, subject: &str) -> &str {
        self.config.get(subject).or_else(|| self.config.get("")).unwrap_or("BACKWARD")
    }

    pub fn mode(&self, subject: &str) -> &str {
        self.mode.get(subject).or_else(|| self.mode.get("")).unwrap_or("READWRITE")
    }

    pub fn versions(&self, s: &str, deleted: bool) -> Result<&Versions> {
        self.subjects
            .get(s)
            .filter(|vs| deleted || vs.values().any(|v| !v.deleted))
            .ok_or_else(|| Error::new(40401, format!("Subject '{s}' not found.")))
    }

    pub fn version(&self, s: &str, v: &str, deleted: bool) -> Result<(i32, &Entry)> {
        let wanted = match v {
            "latest" | "-1" => None,
            _ => Some(positive(v)?),
        };
        self.versions(s, deleted)?
            .iter()
            .rev()
            .find(|(n, e)| wanted.is_none_or(|w| w == **n) && (deleted || !e.deleted))
            .map(|(&n, e)| (n, e))
            .ok_or_else(|| Error::new(40402, format!("Version {v} not found.")))
    }

    pub fn referenced_by(&self, s: &str, version: i32) -> BTreeSet<i32> {
        self.subjects
            .values()
            .flat_map(|vs| vs.values())
            .filter(|e| !e.deleted && e.doc.references.iter().any(|r| r.subject == s && r.version == version))
            .map(|e| e.id)
            .collect()
    }

    pub fn live_subjects(&self) -> usize {
        self.subjects.values().filter(|vs| vs.values().any(|e| !e.deleted)).count()
    }

    // Only replay tolerates bad records. The local append path calls apply directly.
    pub fn replay(&mut self, offset: i64, key: Option<Bytes>, value: Option<&[u8]>) {
        let result = key.ok_or_else(|| Error::store("missing key")).and_then(|key| self.apply(key, value));
        if let Err(e) = result
            && self.last_warning.is_none_or(|at| at.elapsed() >= Duration::from_secs(60))
        {
            tracing::warn!(offset, error = %e.message, "skipping invalid _schemas record");
            self.last_warning = Some(Instant::now());
        }
    }

    pub fn apply(&mut self, raw: Bytes, value: Option<&[u8]>) -> Result<()> {
        let k: Value = serde_json::from_slice(&raw).map_err(Error::store)?;
        let s = match &k["subject"] {
            Value::Null => "",
            Value::String(s) => s.as_str(),
            _ => return Err(Error::store("invalid subject")),
        };
        let kind = k["keytype"].as_str().ok_or_else(|| Error::store("missing or invalid keytype"))?;
        let body: Option<Value> = value.map(serde_json::from_slice).transpose().map_err(Error::store)?.flatten();
        if let Some(subject) = body.as_ref().and_then(|v| v.get("subject"))
            && subject != &k["subject"]
        {
            return Err(Error::store("subject differs from key"));
        }
        match kind {
            "SCHEMA" => {
                let version = number(&k["version"])?;
                if s.is_empty() {
                    return Err(Error::store("empty SCHEMA subject"));
                }
                let entry = if let Some(mut v) = body {
                    if let Some(n) = v.get("version")
                        && number(n)? != version
                    {
                        return Err(Error::store("version differs from key"));
                    }
                    let id = number(&v["id"])?;
                    let deleted = match v.get("deleted") {
                        Some(v) => v.as_bool().ok_or_else(|| Error::store("invalid deleted flag"))?,
                        None => false,
                    };
                    // Older writers may serialize absent optional fields as JSON null.
                    if let Some(fields) = v.as_object_mut() {
                        fields.retain(|k, value| !value.is_null() || (k != "references" && k != "schemaType"));
                    }
                    let serialized = match v.get_mut("vayuProtobuf").map(Value::take) {
                        Some(Value::String(bytes)) => Some(bytes),
                        _ => None,
                    };
                    let mut doc: Document = serde_json::from_value(v).map_err(Error::store)?;
                    doc.serialized = serialized;
                    doc.references.sort();
                    let json_identity =
                        matches!(doc.kind.as_str(), "AVRO" | "JSON").then(|| doc.json_identity()).transpose()?;
                    self.max_id = self.max_id.max(id);
                    Some(Entry { id, doc, deleted, key: raw, json_identity, parsed: OnceLock::new() })
                } else {
                    None
                };
                let versions = self.subjects.entry(s.into()).or_default();
                if let Some(old) = versions.remove(&version)
                    && let Some(uses) = self.ids.get_mut(&old.id)
                {
                    uses.remove(&(s.into(), version));
                    if uses.is_empty() {
                        self.ids.remove(&old.id);
                    }
                }
                if let Some(entry) = entry {
                    self.ids.entry(entry.id).or_default().insert((s.into(), version));
                    versions.insert(version, entry);
                } else if versions.is_empty() {
                    self.subjects.remove(s);
                }
            }
            "MODE" | "CONFIG" => {
                let (settings, field) =
                    if kind == "MODE" { (&mut self.mode, "mode") } else { (&mut self.config, "compatibilityLevel") };
                if let Some(body) = body {
                    let v = body[field].as_str().ok_or_else(|| Error::store("invalid registry setting"))?;
                    settings.0.insert(s.into(), (raw, v.into()));
                } else {
                    settings.0.remove(s);
                }
            }
            "DELETE_SUBJECT" => {
                let Some(v) = body else { return Ok(()) };
                if s.is_empty() {
                    return Err(Error::store("empty DELETE_SUBJECT subject"));
                }
                let through = number(&v["version"])?;
                if let Some(versions) = self.subjects.get_mut(s) {
                    for (_, e) in versions.range_mut(..=through) {
                        e.deleted = true;
                    }
                }
            }
            "NOOP" => {
                // Keep the high id through compaction even if its last use is tombstoned.
                // Other registries ignore this optional payload.
                if let Some(id) = body.as_ref().and_then(|v| v.get("vayuMaxId")) {
                    self.max_id = self.max_id.max(number(id)?);
                }
            }
            _ => return Err(Error::store("unknown keytype")),
        }
        Ok(())
    }
}

fn number(v: &Value) -> Result<i32> {
    v.as_i64()
        .and_then(|n| i32::try_from(n).ok())
        .filter(|n| *n > 0)
        .ok_or_else(|| Error::store("invalid _schemas id or version"))
}

pub(super) fn positive(v: &str) -> Result<i32> {
    v.parse::<i32>()
        .ok()
        .filter(|n| *n > 0 && !v.starts_with('+'))
        .ok_or_else(|| Error::new(42202, format!("Invalid version '{v}'.")))
}
