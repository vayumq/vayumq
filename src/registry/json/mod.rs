// SPDX-License-Identifier: AGPL-3.0-only
// Copyright (c) 2026 Cubiconix Technologies Private Limited

//! JSON Schema draft selection follows Karapace core/schema_models.py.
//! Port of the reference and keyword walks in core/compatibility/jsonschema/utils.py.
//! Each document has its own reference names. Keep pointers into the original
//! document valid across draft changes and avoid expanding recursive schemas.
// Limit: reference names and JSON Pointer fragments only, no URI retrieval or anchors.

mod compare;

use std::collections::{BTreeMap, BTreeSet, HashSet};

use percent_encoding::percent_decode_str;
use serde_json::Value;

use super::store::{Document, Store};
use super::{Error, Result};

struct File {
    root: Value,
    imports: BTreeMap<String, usize>,
}

pub(super) struct Json {
    files: Vec<File>,
    unsupported: BTreeSet<String>,
}

fn validate(source: &str) -> Result<Value> {
    let schema: Value = serde_json::from_str(source).map_err(Error::invalid)?;
    if !schema.is_object() && !schema.is_boolean() {
        return Err(Error::invalid("Expected a JSON Schema object or boolean"));
    }
    let uri = match schema.get("$schema") {
        None => "",
        Some(Value::String(s)) => s.trim_end_matches('#'),
        _ => return Err(Error::invalid("$schema must be a string URI")),
    };
    let draft = uri.strip_prefix("https://").or_else(|| uri.strip_prefix("http://")).unwrap_or("");
    match draft {
        "json-schema.org/draft-04/schema" => jsonschema::draft4::meta::validate(&schema),
        "json-schema.org/draft-06/schema" => jsonschema::draft6::meta::validate(&schema),
        "json-schema.org/draft/2019-09/schema" => jsonschema::draft201909::meta::validate(&schema),
        "json-schema.org/draft/2020-12/schema" => jsonschema::draft202012::meta::validate(&schema),
        // Like validator_for(..., default=Draft7Validator), including unknown URIs.
        _ => jsonschema::draft7::meta::validate(&schema),
    }
    .map_err(Error::invalid)?;
    Ok(schema)
}

impl Json {
    pub fn parse(doc: &Document, db: &Store, deleted: bool) -> Result<Self> {
        let mut files = Vec::new();
        let mut pending = vec![doc];
        let mut ids = BTreeMap::new();
        while let Some(doc) = pending.get(files.len()).copied() {
            let mut imports = BTreeMap::new();
            for r in &doc.references {
                let (_, entry) = db.version(&r.subject, &r.version.to_string(), deleted).map_err(|_| {
                    Error::invalid(format!("Unresolved reference '{}' to {} version {}", r.name, r.subject, r.version))
                })?;
                if entry.doc.kind != "JSON" || r.name.is_empty() || r.name.contains('#') {
                    return Err(Error::invalid(format!("Invalid JSON reference '{}'", r.name)));
                }
                let index = *ids.entry(entry.id).or_insert_with(|| {
                    pending.push(&entry.doc);
                    pending.len() - 1
                });
                if imports.insert(r.name.clone(), index).is_some_and(|i| i != index) {
                    return Err(Error::invalid(format!("Conflicting definitions of '{}'", r.name)));
                }
            }
            files.push(File { root: validate(&doc.schema)?, imports });
        }
        let mut unsupported = BTreeSet::new();
        let mut stack: Vec<_> = files.iter().map(|file| Node::new(&files, file, &file.root)).collect();
        let mut seen = HashSet::new();
        while let Some(node) = stack.pop() {
            if !seen.insert(std::ptr::from_ref(node.value)) {
                continue;
            }
            if node.value.get("$ref").is_some() {
                stack.push(node.resolve()?);
            }
            // Only walk schema positions. Property names, defaults, enum members
            // and examples can contain arbitrary strings or objects named "$ref".
            for (key, value) in node.value.as_object().into_iter().flatten() {
                if matches!(
                    key.as_str(),
                    "$dynamicRef"
                        | "$dynamicAnchor"
                        | "$recursiveRef"
                        | "$recursiveAnchor"
                        | "unevaluatedProperties"
                        | "unevaluatedItems"
                        | "$vocabulary"
                ) {
                    unsupported.insert(key.clone());
                }
                match key.as_str() {
                    "properties" | "patternProperties" | "definitions" | "$defs" | "dependentSchemas"
                    | "dependencies" => {
                        for (_, sub) in value.as_object().into_iter().flatten() {
                            stack.push(node.child(sub));
                        }
                    }
                    "items" | "prefixItems" | "allOf" | "anyOf" | "oneOf" if value.is_array() => {
                        for sub in value.as_array().into_iter().flatten() {
                            stack.push(node.child(sub));
                        }
                    }
                    "items"
                    | "additionalItems"
                    | "additionalProperties"
                    | "propertyNames"
                    | "contains"
                    | "unevaluatedItems"
                    | "unevaluatedProperties"
                    | "contentSchema"
                    | "not"
                    | "if"
                    | "then"
                    | "else" => {
                        stack.push(node.child(value));
                    }
                    _ => {}
                }
            }
        }
        Ok(Self { files, unsupported })
    }

    /// A validator for record values; references resolve by name, never over the network.
    pub fn validator(&self) -> std::result::Result<jsonschema::Validator, String> {
        let named = self
            .files
            .iter()
            .flat_map(|f| f.imports.iter().map(|(name, &i)| (name.clone(), self.files[i].root.clone())))
            .collect();
        jsonschema::options().with_retriever(Named(named)).build(&self.files[0].root).map_err(|e| e.to_string())
    }

    fn root(&self) -> Node<'_> {
        Node::new(&self.files, &self.files[0], &self.files[0].root)
    }

    // Karapace core/compatibility/schema_compatibility.py
    pub fn check(&self, old: &Self, level: &str) -> std::result::Result<(), String> {
        if level == "NONE" {
            return Ok(());
        }
        let keywords = self.unsupported.union(&old.unsupported).map(String::as_str).collect::<Vec<_>>();
        if !keywords.is_empty() {
            return Err(format!(
                "type_mismatch: Compatibility checking is not supported for JSON Schema keyword(s): {}. \
                 Register the schema under a subject with compatibility NONE, or remove these keywords.",
                keywords.join(", ")
            ));
        }
        let mut issues = Vec::new();
        if level.starts_with("BACKWARD") || level.starts_with("FULL") {
            issues.extend(compare::check(self.root(), old.root()));
        }
        if level.starts_with("FORWARD") || level.starts_with("FULL") {
            issues.extend(compare::check(old.root(), self.root()));
        }
        if issues.is_empty() { Ok(()) } else { Err(issues.join(", ")) }
    }
}

struct Named(BTreeMap<String, Value>);

impl jsonschema::Retrieve for Named {
    fn retrieve(
        &self,
        uri: &jsonschema::Uri<String>,
    ) -> std::result::Result<Value, Box<dyn std::error::Error + Send + Sync>> {
        let path = uri.path().as_str().trim_start_matches('/');
        self.0
            .get(path)
            .or_else(|| self.0.get(uri.as_str()))
            .cloned()
            .ok_or_else(|| format!("unresolved reference {}", uri.as_str()).into())
    }
}

#[derive(Clone, Copy)]
struct Node<'a> {
    files: &'a [File],
    file: &'a File,
    value: &'a Value,
    // A type array is an anyOf whose branches share all other assertions.
    subtype: Option<&'a str>,
}

impl<'a> Node<'a> {
    fn new(files: &'a [File], file: &'a File, value: &'a Value) -> Self {
        Self { files, file, value, subtype: None }
    }

    fn child(self, value: &'a Value) -> Self {
        Self::new(self.files, self.file, value)
    }

    fn resolve(mut self) -> Result<Self> {
        let mut seen = HashSet::new();
        while let Some(reference) = self.value.get("$ref") {
            let reference = reference.as_str().ok_or_else(|| Error::invalid("$ref must be a string"))?;
            if !seen.insert(std::ptr::from_ref(self.value)) {
                return Err(Error::invalid(format!("Circular $ref '{reference}' without a schema")));
            }
            let missing = || Error::invalid(format!("Unresolved $ref '{reference}'"));
            let (name, fragment) = reference.split_once('#').unwrap_or((reference, ""));
            if !name.is_empty() {
                self.file = &self.files[*self.file.imports.get(name).ok_or_else(missing)?];
            }
            let pointer = percent_decode_str(fragment).decode_utf8().map_err(Error::invalid)?;
            self.value =
                self.file.root.pointer(&pointer).filter(|v| v.is_object() || v.is_boolean()).ok_or_else(missing)?;
        }
        Ok(self)
    }
}
