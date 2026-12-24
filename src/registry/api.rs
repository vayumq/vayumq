// SPDX-License-Identifier: AGPL-3.0-only
// Copyright (c) 2026 Cubiconix Technologies Private Limited

//! Confluent REST routing and validation, following Karapace api/controller.py and
//! tests/integration/test_schema_registry_mode.py. Planning never changes the index.
//! A failed compare-and-append discards the entire plan, including allocated ids.

use std::collections::{BTreeMap, BTreeSet};

use hyper::{Method, Uri};
use percent_encoding::percent_decode_str;
use serde_json::{Value, json};

use super::store::{Change, Document, Entry, Parsed, Store, key, positive};
use super::{Error, Result};

#[derive(Debug)]
pub(super) struct Plan {
    pub body: String,
    pub changes: Vec<Change>,
}

fn reply(value: Value) -> Plan {
    Plan { body: value.to_string(), changes: vec![] }
}

fn write(value: Value, change: Change) -> Plan {
    Plan { body: value.to_string(), changes: vec![change] }
}

fn raw(entry: &Entry) -> Plan {
    Plan { body: entry.doc.schema.clone(), changes: vec![] }
}

fn decode(s: &str) -> Result<String> {
    percent_decode_str(s).decode_utf8().map(|s| s.into_owned()).map_err(|_| Error::new(400, "Invalid UTF-8 in URL"))
}

pub(super) struct Request {
    method: Method,
    path: Vec<String>,
    query: BTreeMap<String, String>,
    body: Value,
}

impl Request {
    pub fn new(method: Method, uri: &Uri, bytes: &[u8]) -> Result<Self> {
        let path = uri.path().trim_end_matches('/').split('/').skip(1).map(decode).collect::<Result<Vec<_>>>()?;
        if path.iter().any(String::is_empty) {
            return Err(Error::new(404, "Empty path component"));
        }
        let mut query = BTreeMap::new();
        for pair in uri.query().unwrap_or("").split('&') {
            let (k, v) = pair.split_once('=').unwrap_or((pair, "true"));
            query.insert(decode(k)?, decode(&v.replace('+', " "))?);
        }
        let body =
            if bytes.is_empty() { Value::Null } else { serde_json::from_slice(bytes).map_err(Error::invalid)? };
        Ok(Self { method, path, query, body })
    }

    fn flag(&self, name: &str) -> bool {
        self.query.get(name).is_some_and(|v| v.eq_ignore_ascii_case("true") || v.is_empty())
    }

    // Karapace api/controller.py serializes only Protobuf schema envelopes.
    fn response(&self, db: &Store, entry: &Entry, mut body: Value) -> Result<Plan> {
        if self.query.get("format").is_some_and(|v| v == "serialized") && entry.doc.kind == "PROTOBUF" {
            if let Some(bytes) = &entry.doc.serialized {
                body["schema"] = json!(bytes);
            } else if let Parsed::Protobuf(schema) = entry.parsed(db)? {
                body["schema"] = json!(schema.serialized()?);
            }
        }
        Ok(reply(body))
    }

    pub fn plan(&self, db: &Store) -> Result<Plan> {
        let path = self.path.iter().map(String::as_str).collect::<Vec<_>>();
        let deleted = self.flag("deleted");
        let plan = match (&self.method, path.as_slice()) {
            (&Method::GET, []) => reply(json!({})),
            (&Method::GET, ["schemas", "types"]) => reply(json!(["JSON", "AVRO", "PROTOBUF"])),
            (&Method::GET, ["schemas", "ids", id, rest @ ..]) => {
                let locations = id
                    .parse()
                    .ok()
                    .and_then(|id: i32| db.ids.get(&id))
                    .ok_or_else(|| Error::new(40403, format!("Schema {id} not found.")))?;
                let (s, n) = locations.first().ok_or_else(|| Error::store("empty schema index"))?;
                let entry = &db.subjects[s][n];
                let visible = locations.iter().filter(|(s, n)| deleted || !db.subjects[s][n].deleted);
                match rest {
                    [] => self.response(db, entry, json!(entry.doc))?,
                    ["schema"] => raw(entry),
                    ["subjects"] => reply(json!(visible.map(|(s, _)| s).collect::<BTreeSet<_>>())),
                    ["versions"] => {
                        reply(json!(visible.map(|(s, n)| json!({"subject":s,"version":n})).collect::<Vec<_>>()))
                    }
                    _ => return Err(Error::new(404, "Unknown schema endpoint")),
                }
            }
            (&Method::GET, ["subjects"]) => {
                let prefix = self.query.get("subjectPrefix").map_or("", String::as_str);
                reply(json!(
                    db.subjects
                        .iter()
                        .filter(|(s, vs)| s.starts_with(prefix) && (deleted || vs.values().any(|e| !e.deleted)))
                        .map(|(s, _)| s)
                        .collect::<Vec<_>>()
                ))
            }
            (&Method::GET, ["subjects", s, "versions"]) => reply(json!(
                db.versions(s, deleted)?
                    .iter()
                    .filter(|(_, e)| deleted || !e.deleted)
                    .map(|(n, _)| n)
                    .collect::<Vec<_>>()
            )),
            (&Method::GET, ["subjects", s, "versions", v, rest @ ..]) => {
                let (n, entry) = db.version(s, v, deleted)?;
                match rest {
                    [] => self.response(db, entry, entry.response(s, n))?,
                    ["schema"] => raw(entry),
                    ["referencedby"] => reply(json!(db.referenced_by(s, n))),
                    _ => return Err(Error::new(404, "Unknown version endpoint")),
                }
            }
            (&Method::POST, ["subjects", s, "versions"]) => self.register(db, s)?,
            (&Method::POST, ["subjects", s]) => {
                let versions = db.versions(s, deleted)?;
                let (doc, candidate) = self.document(db, deleted)?;
                let matches = doc.matcher(&candidate, db)?;
                let (n, e) = versions
                    .iter()
                    .rev()
                    .find(|(_, e)| (deleted || !e.deleted) && matches(e))
                    .ok_or_else(|| Error::new(40403, "Schema not found."))?;
                self.response(db, e, e.response(s, *n))?
            }
            (&Method::POST, ["compatibility", "subjects", s, "versions", rest @ ..]) if rest.len() <= 1 => {
                // Confluent API: /versions/{v} tests one version, /versions uses
                // the registration policy (all live versions for a transitive level).
                let selected = rest.first().map(|v| db.version(s, v, false)).transpose()?;
                let (_, candidate) = self.document(db, false)?;
                let issue = conflict(db, s, &candidate, selected)?;
                let mut body = json!({"is_compatible":issue.is_none()});
                if self.flag("verbose") {
                    body["messages"] = json!(issue.into_iter().collect::<Vec<_>>());
                }
                reply(body)
            }
            (&Method::DELETE, ["subjects", s]) => self.delete(db, s, None)?,
            (&Method::DELETE, ["subjects", s, "versions", v]) => self.delete(db, s, Some(v))?,
            (_, [kind @ ("config" | "mode"), rest @ ..]) if rest.len() <= 1 => {
                self.settings(db, kind, rest.first().copied().unwrap_or(""))?
            }
            _ => return Err(Error::new(404, "Unknown registry endpoint")),
        };
        Ok(plan)
    }

    fn settings(&self, db: &Store, kind: &str, s: &str) -> Result<Plan> {
        let global = s.is_empty();
        let fallback = global || self.flag("defaultToGlobal");
        let subject = (!global).then_some(s);
        let unknown = !global && !db.subjects.contains_key(s) && db.mode.get(s).is_none() && db.config.get(s).is_none();
        if unknown && !fallback && self.method == Method::GET {
            return Err(Error::new(40401, format!("Subject '{s}' not found.")));
        }
        match (kind, &self.method) {
            ("config", &Method::GET) => {
                if !fallback && db.config.get(s).is_none() {
                    return Err(Error::new(40408, format!("Subject '{s}' has no compatibility setting.")));
                }
                Ok(reply(json!({"compatibilityLevel":db.level(s)})))
            }
            ("config", &Method::PUT) => {
                writable(db, s)?;
                let level = self.body["compatibility"].as_str().unwrap_or("").to_ascii_uppercase();
                if !matches!(
                    level.as_str(),
                    "NONE"
                        | "BACKWARD"
                        | "BACKWARD_TRANSITIVE"
                        | "FORWARD"
                        | "FORWARD_TRANSITIVE"
                        | "FULL"
                        | "FULL_TRANSITIVE"
                ) {
                    return Err(Error::new(42203, "Invalid compatibility level"));
                }
                Ok(write(
                    json!({"compatibility":level}),
                    Change::put(db.config.key("CONFIG", s), json!({"compatibilityLevel":level})),
                ))
            }
            ("config", &Method::DELETE) if !global => {
                writable(db, s)?;
                Ok(write(json!({"compatibility":db.level("")}), Change::remove(db.config.key("CONFIG", s))))
            }
            ("mode", &Method::GET) => {
                if !fallback && db.mode.get(s).is_none() {
                    return Err(Error::new(40409, format!("Subject '{s}' has no mode setting.")));
                }
                Ok(reply(json!({"mode":db.mode(s)})))
            }
            ("mode", &Method::PUT) => {
                let mode = self.body["mode"].as_str().unwrap_or("").to_ascii_uppercase();
                if !matches!(mode.as_str(), "READWRITE" | "READONLY" | "IMPORT") {
                    return Err(Error::new(42204, "Invalid mode"));
                }
                if mode == "IMPORT"
                    && db.mode.get(s) != Some("IMPORT")
                    && (if global { !db.subjects.is_empty() } else { db.subjects.contains_key(s) })
                {
                    return Err(Error::new(40901, "IMPORT requires an empty registry or subject"));
                }
                Ok(write(
                    json!({"mode":mode}),
                    Change::put(db.mode.key("MODE", s), json!({"subject":subject,"mode":mode})),
                ))
            }
            // Karapace mode.py `mode_delete_subject`: 40401 when there is no override.
            ("mode", &Method::DELETE) if !global => {
                if db.mode.get(s).is_none() {
                    return Err(Error::new(40401, format!("Subject '{s}' not found.")));
                }
                Ok(write(json!({"mode":db.mode("")}), Change::remove(db.mode.key("MODE", s))))
            }
            _ => Err(Error::new(405, "Method not allowed")),
        }
    }

    fn document(&self, db: &Store, deleted: bool) -> Result<(Document, Parsed)> {
        let mut doc: Document = serde_json::from_value(self.body.clone()).map_err(Error::invalid)?;
        doc.kind.make_ascii_uppercase();
        for r in &mut doc.references {
            if r.version == -1 {
                r.version = db.version(&r.subject, "latest", deleted).map_err(|e| Error::invalid(e.message))?.0;
            }
        }
        doc.references.sort();
        let candidate = doc.parse(db, deleted)?;
        let normalize = self.flag("normalize");
        match &candidate {
            Parsed::Avro(_) | Parsed::Json(_) if normalize => doc.schema = doc.json_identity()?,
            Parsed::Protobuf(schema) => schema.prepare(&mut doc, normalize, db, deleted)?,
            _ => {}
        }
        Ok((doc, candidate))
    }

    fn register(&self, db: &Store, s: &str) -> Result<Plan> {
        writable(db, s)?;
        let import = db.mode(s) == "IMPORT";
        if (import && self.body.get("id").is_none())
            || (!import && (self.body.get("id").is_some() || self.body.get("version").is_some()))
        {
            return Err(Error::new(42205, "Explicit IDs and versions require IMPORT mode and an ID"));
        }
        let (doc, candidate) = self.document(db, false)?;
        let matches = doc.matcher(&candidate, db)?;
        let versions = db.subjects.get(s);
        let existing = versions.into_iter().flatten().rev().find(|(_, e)| !e.deleted && matches(e));
        let next = || {
            versions
                .and_then(|vs| vs.last_key_value())
                .map_or(0, |(&n, _)| n)
                .checked_add(1)
                .ok_or_else(|| Error::store("Subject version space exhausted"))
        };
        let (id, version) = if import {
            let id = positive(&self.body["id"].to_string()).map_err(|_| Error::invalid("Invalid schema ID"))?;
            let version = match self.body.get("version") {
                Some(v) => positive(&v.to_string())?,
                None => existing.map(|(&n, _)| Ok(n)).unwrap_or_else(next)?,
            };
            if let Some(slot) = versions.and_then(|vs| vs.get(&version)) {
                if slot.id != id || !matches(slot) {
                    return Err(Error::new(40901, "Version already bound to another schema"));
                }
                if !slot.deleted {
                    return Ok(reply(json!({"id":id})));
                }
            }
            (id, version)
        } else {
            if let Some((_, e)) = existing {
                return Ok(reply(json!({"id":e.id})));
            }
            if let Some(message) = conflict(db, s, &candidate, None)? {
                return Err(Error::new(409, message));
            }
            (0, next()?)
        };

        let mut assigned = id;
        for (&known, locations) in &db.ids {
            if locations.iter().any(|(subject, n)| matches(&db.subjects[subject][n])) {
                if import && known != id {
                    return Err(Error::new(40901, "Schema already bound to another ID"));
                }
                assigned = known;
                break;
            }
            if import && known == id {
                return Err(Error::new(40901, "ID already bound to another schema"));
            }
        }
        if assigned == 0 {
            assigned = db.max_id.checked_add(1).ok_or_else(|| Error::store("Schema ID space exhausted"))?;
        }
        let value = doc.record(s, assigned, version, false);
        let key = versions
            .and_then(|vs| vs.get(&version))
            .map(|e| e.key.clone())
            .unwrap_or_else(|| key("SCHEMA", Some(s), Some(version)));
        Ok(write(json!({"id":assigned}), Change::put(key, value)))
    }

    fn delete(&self, db: &Store, s: &str, version: Option<&str>) -> Result<Plan> {
        writable(db, s)?;
        let permanent = self.flag("permanent");
        let versions = db.versions(s, true)?;
        let targets = if let Some(v) = version {
            let (n, e) = db.version(s, v, permanent || !matches!(v, "latest" | "-1"))?;
            if e.deleted != permanent {
                return Err(if permanent {
                    Error::new(40407, "Version must be soft-deleted first")
                } else {
                    Error::new(40406, "Version already soft-deleted")
                });
            }
            vec![n]
        } else {
            if permanent && versions.values().any(|e| !e.deleted) {
                return Err(Error::new(40405, "Subject must be soft-deleted first"));
            }
            versions.iter().filter(|(_, e)| e.deleted == permanent).map(|(&n, _)| n).collect()
        };
        let Some(&last) = targets.last() else {
            return Err(Error::new(40404, "Subject already soft-deleted"));
        };
        if let Some(r) = db
            .subjects
            .values()
            .flat_map(|vs| vs.values())
            .filter(|e| !e.deleted)
            .flat_map(|e| &e.doc.references)
            .find(|r| r.subject == s && targets.binary_search(&r.version).is_ok())
        {
            return Err(Error::new(42206, format!("References exist to '{s}' version {}", r.version)));
        }
        let body = if version.is_some() { json!(last) } else { json!(targets) };
        if permanent {
            let mut plan = reply(body);
            if targets.iter().any(|n| versions[n].id == db.max_id) {
                plan.changes.push(Change::put(
                    bytes::Bytes::from_static(br#"{"keytype":"NOOP","magic":0}"#),
                    json!({"vayuMaxId":db.max_id}),
                ));
            }
            plan.changes.extend(targets.iter().map(|n| Change::remove(versions[n].key.clone())));
            if targets.len() == versions.len() {
                for (kind, settings) in [("CONFIG", &db.config), ("MODE", &db.mode)] {
                    if settings.get(s).is_some() {
                        plan.changes.push(Change::remove(settings.key(kind, s)));
                    }
                }
            }
            Ok(plan)
        } else if version.is_some() {
            let e = &versions[&last];
            let record = e.doc.record(s, e.id, last, true);
            Ok(write(body, Change::put(e.key.clone(), record)))
        } else {
            Ok(write(body, Change::put(key("DELETE_SUBJECT", Some(s), None), json!({"subject":s,"version":last}))))
        }
    }
}

fn writable(db: &Store, s: &str) -> Result<()> {
    if db.mode(s) == "READONLY" {
        return Err(Error::new(42205, "Operation not permitted in READONLY mode"));
    }
    Ok(())
}

fn conflict(db: &Store, s: &str, proposed: &Parsed, selected: Option<(i32, &Entry)>) -> Result<Option<String>> {
    let level = db.level(s);
    if level == "NONE" {
        return Ok(None);
    }
    let Some(versions) = db.subjects.get(s) else { return Ok(None) };
    let check = |n, entry: &Entry| -> Result<Option<String>> {
        let old = entry.parsed(db)?;
        Ok(proposed.check(old, level).err().map(|why| format!("{level} incompatibility with '{s}' version {n}: {why}")))
    };
    if let Some((n, entry)) = selected {
        return check(n, entry);
    }
    let mut live = versions.iter().filter(|(_, e)| !e.deleted);
    if !level.ends_with("_TRANSITIVE") {
        return match live.next_back() {
            Some((&n, e)) => check(n, e),
            None => Ok(None),
        };
    }
    for (&n, entry) in live {
        if let Some(issue) = check(n, entry)? {
            return Ok(Some(issue));
        }
    }
    Ok(None)
}
