// SPDX-License-Identifier: AGPL-3.0-only
// Copyright (c) 2026 Cubiconix Technologies Private Limited

//! Port of Karapace core/compatibility/protobuf/checks.py and core/protobuf/
//! compare_result.py, compare_type_lists.py, compare_type_storage.py,
//! proto_file_element.py, message_element.py, one_of_element.py, field_element.py,
//! proto_type.py and enum_element.py. Compare writer to reader. The descriptor
//! pool resolves lexical scope and references, including recursive types.
// Limit: like compare_type_lists.py, ignore declaration moves. Kafka message indexes still depend on order.

use std::collections::{BTreeMap, HashSet};

use prost_reflect::{EnumDescriptor, FieldDescriptor, FileDescriptor, Kind, MessageDescriptor, Syntax};
use prost_types::field_descriptor_proto::Label;

pub(super) fn check(writer: &FileDescriptor, reader: &FileDescriptor) -> Result<(), String> {
    let issues = compare(writer, reader)
        .into_iter()
        .filter(|(change, _)| {
            matches!(
                *change,
                "MESSAGE_MOVE"
                    | "MESSAGE_DROP"
                    | "FIELD_LABEL_ALTER"
                    | "FIELD_KIND_ALTER"
                    | "FIELD_TYPE_ALTER"
                    | "FIELD_TAG_ALTER"
                    | "ONE_OF_FIELD_DROP"
                    | "FEW_FIELDS_CONVERTED_TO_ONE_OF"
            )
        })
        .map(|(change, path)| format!("Incompatible modification Modification.{change} at {path}"))
        .collect::<Vec<_>>();
    if issues.is_empty() { Ok(()) } else { Err(issues.join(", ")) }
}

#[derive(Default)]
struct Comparison {
    changes: Vec<(&'static str, String)>,
    pending: Vec<(MessageDescriptor, MessageDescriptor, String)>,
    seen: HashSet<(String, String)>,
}

pub(super) fn compare(writer: &FileDescriptor, reader: &FileDescriptor) -> Vec<(&'static str, String)> {
    let mut result = Comparison::default();
    if writer.package_name() != reader.package_name() {
        result.add("PACKAGE_ALTER", "");
    }
    if writer.syntax() != reader.syntax() {
        result.add("SYNTAX_ALTER", "");
    }
    result.types("", types(writer.messages(), writer.enums()), types(reader.messages(), reader.enums()));
    while let Some((a, b, path)) = result.pending.pop() {
        if result.seen.insert((a.full_name().into(), b.full_name().into())) {
            result.message(&path, a, b);
        }
    }
    result.changes
}

fn types(
    messages: impl Iterator<Item = MessageDescriptor>,
    enums: impl Iterator<Item = EnumDescriptor>,
) -> BTreeMap<String, Kind> {
    messages
        .filter(|m| !m.is_map_entry())
        .map(|m| (m.name().to_owned(), Kind::Message(m)))
        .chain(enums.map(|e| (e.name().to_owned(), Kind::Enum(e))))
        .collect()
}

fn oneof(f: &FieldDescriptor) -> Option<String> {
    if f.field_descriptor_proto().proto3_optional() { None } else { f.containing_oneof().map(|o| o.name().to_owned()) }
}

fn label(f: &FieldDescriptor) -> Option<Label> {
    let proto = f.field_descriptor_proto();
    if f.parent_file().syntax() == Syntax::Proto3 && proto.label() == Label::Optional && !proto.proto3_optional() {
        None
    } else {
        Some(proto.label())
    }
}

fn scalar(kind: &Kind) -> &'static str {
    match kind {
        Kind::Int32 | Kind::Int64 | Kind::Uint32 | Kind::Uint64 | Kind::Bool | Kind::Enum(_) => "varint",
        Kind::Sint32 | Kind::Sint64 => "zigzag",
        Kind::Fixed32 | Kind::Sfixed32 => "fixed32",
        Kind::Fixed64 | Kind::Sfixed64 => "fixed64",
        Kind::Float => "float",
        Kind::Double => "double",
        Kind::String | Kind::Bytes => "length-delimited",
        Kind::Message(_) => "message",
    }
}

fn short(m: &MessageDescriptor) -> &str {
    m.full_name().strip_prefix(m.package_name()).unwrap_or(m.full_name()).trim_start_matches('.')
}

impl Comparison {
    fn add(&mut self, change: &'static str, path: &str) {
        self.changes.push((change, path.into()));
    }

    fn types(&mut self, prefix: &str, writer: BTreeMap<String, Kind>, mut reader: BTreeMap<String, Kind>) {
        for (name, a) in writer {
            let path = format!("{prefix}{name}");
            match (a, reader.remove(&name)) {
                (Kind::Message(a), Some(Kind::Message(b))) => self.pending.push((a, b, path)),
                (Kind::Message(_), None) => self.add("MESSAGE_DROP", &path),
                (Kind::Enum(_), None) => self.add("ENUM_DROP", &path),
                (Kind::Enum(a), Some(Kind::Enum(b))) => {
                    let mut values: BTreeMap<_, _> = b.values().map(|v| (v.number(), v)).collect();
                    for v in a.values() {
                        let key = format!("{path}.{}", v.number());
                        match values.remove(&v.number()) {
                            Some(w) if v.name() != w.name() => self.add("ENUM_CONSTANT_ALTER", &key),
                            None => self.add("ENUM_CONSTANT_DROP", &key),
                            _ => {}
                        }
                    }
                    for tag in values.keys() {
                        self.add("ENUM_CONSTANT_ADD", &format!("{path}.{tag}"));
                    }
                }
                _ => self.add("TYPE_ALTER", &path),
            }
        }
        for (name, b) in reader {
            self.add(if b.as_message().is_some() { "MESSAGE_ADD" } else { "ENUM_ADD" }, &format!("{prefix}{name}"));
        }
    }

    fn message(&mut self, path: &str, a: MessageDescriptor, b: MessageDescriptor) {
        let fields = |m: &MessageDescriptor| {
            let mut groups = BTreeMap::<_, BTreeMap<_, _>>::new();
            for f in m.fields() {
                groups.entry(oneof(&f)).or_default().insert(f.number(), f);
            }
            groups
        };
        let mut old = fields(&a);
        let mut new = fields(&b);
        let mut before = old.remove(&None).unwrap_or_default();
        let after = new.remove(&None).unwrap_or_default();
        for (name, group) in &new {
            let converted = group.keys().filter(|n| before.remove(n).is_some()).count();
            if converted > 1 {
                self.add("FEW_FIELDS_CONVERTED_TO_ONE_OF", &format!("{path}.{}", name.as_deref().unwrap()));
            }
        }
        for f in before.values() {
            if let Some(g) = b.get_field_by_name(f.name())
                && oneof(&g).is_none()
                && g.number() != f.number()
            {
                self.add("FIELD_TAG_ALTER", &format!("{path}.{}", f.name()));
            }
        }
        self.fields(path, before, after, false);
        for (name, group) in old {
            let key = format!("{path}.{}", name.as_deref().unwrap());
            if let Some(other) = new.remove(&name) {
                self.fields(&key, group, other, true);
            } else {
                self.add("ONE_OF_DROP", &key);
            }
        }
        for name in new.keys().flatten() {
            self.add("ONE_OF_ADD", &format!("{path}.{name}"));
        }
        self.types(
            &format!("{path}."),
            types(a.child_messages(), a.child_enums()),
            types(b.child_messages(), b.child_enums()),
        );
    }

    fn fields(
        &mut self,
        path: &str,
        writer: BTreeMap<u32, FieldDescriptor>,
        mut reader: BTreeMap<u32, FieldDescriptor>,
        group: bool,
    ) {
        for (tag, a) in writer {
            let key = format!("{path}.{tag}");
            if let Some(b) = reader.remove(&tag) {
                if a.name() != b.name() {
                    self.add("FIELD_NAME_ALTER", &key);
                }
                self.field(&key, a, b, true);
            } else {
                self.add(if group { "ONE_OF_FIELD_DROP" } else { "FIELD_DROP" }, &key);
            }
        }
        for tag in reader.keys() {
            self.add(if group { "ONE_OF_FIELD_ADD" } else { "FIELD_ADD" }, &format!("{path}.{tag}"));
        }
    }

    /// `labels`: false for map entry keys and values, which have no label of their own
    /// (Karapace compare_map compares their types only).
    fn field(&mut self, path: &str, a: FieldDescriptor, b: FieldDescriptor, labels: bool) {
        let (x, y) = (a.kind(), b.kind());
        if a.is_map() != b.is_map() {
            self.add("FIELD_KIND_ALTER", path);
        } else if let (Kind::Message(m), Kind::Message(n)) = (&x, &y) {
            if a.is_map() {
                for tag in [1, 2] {
                    if let (Some(k), Some(v)) = (m.get_field(tag), n.get_field(tag)) {
                        self.field(path, k, v, false);
                    }
                }
            } else if short(m) != short(n) {
                // Built-ins have no user-supplied type definition in Karapace.
                let built_in = |m: &MessageDescriptor| m.parent_file().name().starts_with("google/protobuf/");
                if built_in(m) || built_in(n) {
                    self.add("FIELD_TYPE_ALTER", path);
                } else {
                    // Karapace stops at the rename (field_element.py compare_message). The bytes
                    // still have to decode as the new type, so compare its contents too.
                    self.add("FIELD_NAME_ALTER", path);
                    self.pending.push((m.clone(), n.clone(), path.into()));
                }
            } else {
                self.pending.push((m.clone(), n.clone(), path.into()));
            }
        } else {
            if labels && label(&a) != label(&b) && !matches!(scalar(&x), "length-delimited" | "message") {
                self.add("FIELD_LABEL_ALTER", path);
            }
            if scalar(&x) != scalar(&y) {
                self.add("FIELD_KIND_ALTER", path);
            }
        }
    }
}
