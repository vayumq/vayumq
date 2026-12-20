// SPDX-License-Identifier: AGPL-3.0-only
// Copyright (c) 2026 Cubiconix Technologies Private Limited

//! Avro resolution follows Karapace core/compatibility/schema_compatibility.py and
//! tests/integration/test_schema.py. The proposed schema is the reader for BACKWARD.

use std::collections::BTreeMap;

use apache_avro::{
    Schema,
    schema_compatibility::{Compatibility, SchemaCompatibility},
};
use serde_json::Value;

use super::store::{Document, Store};
use super::{Error, Result};

pub(super) struct Avro {
    resolved: Schema,
}

impl Avro {
    pub fn parse(doc: &Document, store: &Store, deleted: bool) -> Result<Self> {
        if doc.kind != "AVRO" {
            return Err(Error::invalid(format!("{} schemas are not supported yet", doc.kind)));
        }
        let mut deps = BTreeMap::new();
        let mut pending: Vec<_> = doc.references.iter().collect();
        while let Some(r) = pending.pop() {
            let (_, entry) = store.version(&r.subject, &r.version.to_string(), deleted).map_err(|_| {
                Error::invalid(format!("Unresolved reference '{}' to {} version {}", r.name, r.subject, r.version))
            })?;
            if entry.doc.kind != "AVRO" || fullname(&entry.doc.schema).as_deref() != Some(&r.name) {
                return Err(Error::invalid(format!("Invalid Avro reference '{}'", r.name)));
            }
            if let Some(old) = deps.insert(&r.name, &entry.doc.schema) {
                if old != &entry.doc.schema {
                    return Err(Error::invalid(format!("Conflicting definitions of '{}'", r.name)));
                }
                continue;
            }
            pending.extend(&entry.doc.references);
        }

        let (mut resolved, definitions) = if deps.is_empty() {
            (Schema::parse_str(&doc.schema).map_err(Error::invalid)?, Vec::new())
        } else {
            Schema::parse_str_with_list(&doc.schema, deps.values()).map_err(Error::invalid)?
        };
        if !definitions.is_empty() {
            // Comparing Ref names alone misses incompatible changes in another subject.
            resolved.denormalize(&definitions).map_err(Error::invalid)?;
        }
        Ok(Self { resolved })
    }

    pub fn schema(&self) -> &Schema {
        &self.resolved
    }

    pub fn check(&self, old: &Self, level: &str) -> std::result::Result<(), String> {
        let reads = |reader: &Schema, writer: &Schema| {
            // apache-avro 0.22 also returns Ok for a partial match. Karapace
            // test_union_to_union requires *every* writer branch to resolve.
            match SchemaCompatibility::can_read(writer, reader) {
                Ok(Compatibility::Full) => Ok(()),
                Ok(_) => Err("Only some writer values match the reader schema".to_string()),
                Err(error) => Err(error.to_string()),
            }
        };
        if level.starts_with("BACKWARD") || level.starts_with("FULL") {
            reads(&self.resolved, &old.resolved)?;
        }
        if level.starts_with("FORWARD") || level.starts_with("FULL") {
            reads(&old.resolved, &self.resolved)?;
        }
        Ok(())
    }
}

fn qualify(name: &str, namespace: &str) -> String {
    if namespace.is_empty() || name.contains('.') { name.into() } else { format!("{namespace}.{name}") }
}

fn fullname(schema: &str) -> Option<String> {
    let value: Value = serde_json::from_str(schema).ok()?;
    Some(qualify(value["name"].as_str()?, value["namespace"].as_str().unwrap_or("")))
}
