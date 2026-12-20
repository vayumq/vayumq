// SPDX-License-Identifier: AGPL-3.0-only
// Copyright (c) 2026 Cubiconix Technologies Private Limited

//! Like Karapace core/protobuf/schema.py and serialization.py, accept source or a
//! single FileDescriptorProto. Resolve imports in memory, never on the broker's disk.
//! The file's name is transport metadata. Only reference names identify imports.
// Limit: proto2 and proto3 only. A submission describes one file, not a FileDescriptorSet.

mod compare;
mod print;
#[cfg(test)]
mod tests;

use std::collections::{BTreeMap, BTreeSet};

use base64::{Engine, engine::general_purpose::STANDARD as B64};
use prost_reflect::{DynamicMessage, FileDescriptor, ReflectMessage, prost::Message};
use prost_types::FileDescriptorProto;
use protox::{
    Compiler,
    file::{File, FileResolver, GoogleFileResolver},
};

use super::store::{Document, Store};
use super::{Error, Result};

#[derive(Debug)]
struct Sources {
    root: File,
    imports: BTreeMap<String, String>,
}

impl FileResolver for Sources {
    fn open_file(&self, name: &str) -> std::result::Result<File, protox::Error> {
        if name == self.root.file_descriptor_proto().name() {
            Ok(self.root.clone())
        } else if let Some(source) = self.imports.get(name) {
            File::from_source(name, source)
        } else {
            GoogleFileResolver::new().open_file(name)
        }
    }
}

fn imports(doc: &Document, db: &Store, deleted: bool) -> Result<BTreeMap<String, String>> {
    let mut files = BTreeMap::new();
    let mut pending: Vec<_> = doc.references.iter().collect();
    while let Some(r) = pending.pop() {
        let (_, entry) = db.version(&r.subject, &r.version.to_string(), deleted).map_err(|_| {
            Error::invalid(format!("Unresolved reference '{}' to {} version {}", r.name, r.subject, r.version))
        })?;
        if entry.doc.kind != "PROTOBUF" || r.name.is_empty() {
            return Err(Error::invalid(format!("Invalid Protobuf reference '{}'", r.name)));
        }
        if let Some(old) = files.insert(r.name.clone(), entry) {
            if old.id != entry.id {
                return Err(Error::invalid(format!("Conflicting definitions of '{}'", r.name)));
            }
            continue;
        }
        pending.extend(&entry.doc.references);
    }
    Ok(files.into_iter().map(|(name, entry)| (name, entry.doc.schema.clone())).collect())
}

pub(super) struct Protobuf {
    file: FileDescriptor,
    pub canonical: String,
    binary: bool,
}

impl Protobuf {
    pub fn parse(doc: &Document, db: &Store, deleted: bool) -> Result<Self> {
        let imports = imports(doc, db, deleted)?;
        let mut name = "schema.proto".to_owned();
        while imports.contains_key(&name) {
            name.insert(0, '_');
        }
        let source = doc.schema.trim();
        if source.strip_prefix("edition").is_some_and(|suffix| suffix.trim_start().starts_with('=')) {
            return Err(Error::invalid("Protobuf editions are unsupported. Use proto2 or proto3"));
        }
        let binary = !source.contains([';', '{', '}']);
        let root = if binary {
            let bytes =
                B64.decode(source).map_err(|e| Error::invalid(format!("Invalid base64 FileDescriptorProto: {e}")))?;
            if bytes.is_empty() {
                return Err(Error::invalid("Empty Protobuf schema"));
            }
            // Validate before assigning a virtual file name. DynamicMessage
            // preserves custom options, including extensions defined by imports.
            let mut proto = DynamicMessage::decode(FileDescriptorProto::default().descriptor(), bytes.as_slice())
                .map_err(Error::invalid)?;
            if proto.fields().next().is_none() {
                return Err(Error::invalid("Expected a FileDescriptorProto"));
            }
            proto.set_field_by_name("name", prost_reflect::Value::String(name.clone()));
            File::decode_file_descriptor_proto(proto.encode_to_vec().as_slice()).map_err(Error::invalid)?
        } else {
            File::from_source(&name, source).map_err(Error::invalid)?
        };
        if !matches!(root.file_descriptor_proto().syntax(), "" | "proto2" | "proto3") {
            return Err(Error::invalid("Only proto2 and proto3 are supported, not editions"));
        }
        // A transitive reference resolves the importing file's own dependencies.
        // A direct import still needs a direct reference, even in a diamond.
        let direct: BTreeSet<_> = doc.references.iter().map(|r| &r.name).collect();
        for path in &root.file_descriptor_proto().dependency {
            if imports.contains_key(path)
                && !direct.contains(path)
                && GoogleFileResolver::new().open_file(path).is_err()
            {
                return Err(Error::invalid(format!("Missing reference for import '{path}'")));
            }
        }
        let mut compiler = Compiler::with_file_resolver(Sources { root, imports });
        compiler.open_file(&name).map_err(Error::invalid)?;
        let file = compiler
            .descriptor_pool()
            .get_file_by_name(&name)
            .ok_or_else(|| Error::invalid("Missing root descriptor"))?;
        let canonical = print::schema(&file, false)?;
        Ok(Self { file, canonical, binary })
    }

    pub fn prepare(&self, doc: &mut Document, normalize: bool, db: &Store, deleted: bool) -> Result<()> {
        if !self.binary && !normalize {
            return Ok(());
        }
        if self.binary {
            doc.serialized = Some(doc.schema.trim().to_owned());
        }
        doc.schema = if normalize { print::schema(&self.file, true)? } else { self.canonical.clone() };
        // Replay and subsequent imports compile the stored text. Never append
        // a descriptor that cannot be represented by that source.
        if Self::parse(doc, db, deleted)?.canonical != self.canonical {
            return Err(Error::invalid("Protobuf descriptor cannot round trip through .proto text"));
        }
        Ok(())
    }

    pub fn file(&self) -> &FileDescriptor {
        &self.file
    }

    pub fn serialized(&self) -> Result<String> {
        // Keep extension bytes. prost_types alone would discard custom options.
        let mut proto = DynamicMessage::decode(
            self.file.file_descriptor_proto().descriptor(),
            self.file.encode_to_vec().as_slice(),
        )
        .map_err(Error::invalid)?;
        proto.clear_field_by_name("source_code_info");
        Ok(B64.encode(proto.encode_to_vec()))
    }

    pub fn check(&self, old: &Self, level: &str) -> std::result::Result<(), String> {
        if level.starts_with("BACKWARD") || level.starts_with("FULL") {
            compare::check(&old.file, &self.file)?;
        }
        if level.starts_with("FORWARD") || level.starts_with("FULL") {
            compare::check(&self.file, &old.file)?;
        }
        Ok(())
    }
}
