// SPDX-License-Identifier: AGPL-3.0-only
// Copyright (c) 2026 Cubiconix Technologies Private Limited

//! Descriptor printing adapted from Karapace core/protobuf/serialization.py,
//! message_element.py, field_element.py and enum_element.py. Use reflected
//! options at every scope so that extension values survive a text round trip.
//! Normalization follows core/protobuf/proto_normalizations.py. Map shorthand
//! and proto3 optional are restored even without normalization.

use std::collections::{HashMap, HashSet};
use std::fmt::Display;

use prost_reflect::{
    DynamicMessage, EnumDescriptor, ExtensionDescriptor, FileDescriptor, Kind, MessageDescriptor, Syntax, Value,
};
use prost_types::{
    FieldDescriptorProto,
    field_descriptor_proto::{Label, Type},
};

use super::{Error, Result};

fn quote(s: &str) -> String {
    Value::String(s.to_owned()).to_string()
}

fn range(start: i32, end: i32, max: i32) -> String {
    if start == end {
        start.to_string()
    } else if end == max {
        format!("{start} to max")
    } else {
        format!("{start} to {end}")
    }
}

fn json_name(name: &str) -> String {
    let mut upper = false;
    let mut result = String::new();
    for c in name.chars() {
        if c != '_' {
            result.push(if upper { c.to_ascii_uppercase() } else { c });
        }
        upper = c == '_';
    }
    result
}

fn option_values(out: &mut Vec<(String, String)>, name: &str, kind: &Kind, value: &Value) -> Result<()> {
    let text = match value {
        Value::List(values) => {
            for value in values {
                option_values(out, name, kind, value)?;
            }
            return Ok(());
        }
        Value::EnumNumber(n) => kind
            .as_enum()
            .and_then(|e| e.get_value(*n))
            .ok_or_else(|| Error::invalid(format!("Unknown enum value {n} for option {name}")))?
            .name()
            .to_owned(),
        _ => value.to_string(),
    };
    out.push((name.into(), text));
    Ok(())
}

struct Printer<'a> {
    file: &'a FileDescriptor,
    normalize: bool,
    type_counts: HashMap<String, usize>,
    dynamic_file: Option<DynamicMessage>,
    output: String,
    depth: usize,
}

pub(super) fn schema(file: &FileDescriptor, normalize: bool) -> Result<String> {
    // Karapace's type tree only shortens unique names. Index suffixes once
    // instead of scanning every file in the pool for every field.
    let mut type_counts = HashMap::new();
    if normalize {
        let pool = file.parent_pool();
        let mut index = |mut name: &str| {
            loop {
                *type_counts.entry(name.to_owned()).or_default() += 1;
                let Some((_, suffix)) = name.split_once('.') else { break };
                name = suffix;
            }
        };
        for m in pool.all_messages() {
            index(m.full_name());
        }
        for e in pool.all_enums() {
            index(e.full_name());
        }
    }
    let mut p = Printer { file, normalize, type_counts, dynamic_file: None, output: String::new(), depth: 0 };
    let proto = file.file_descriptor_proto();
    let syntax = if file.syntax() == Syntax::Proto3 { "proto3" } else { "proto2" };
    p.line(format_args!("syntax = \"{syntax}\";"));
    if !proto.package().is_empty() {
        p.line(format_args!("package {};", proto.package()));
    }
    for (i, name) in proto.dependency.iter().enumerate() {
        let modifier = if proto.public_dependency.contains(&(i as i32)) {
            "public "
        } else if proto.weak_dependency.contains(&(i as i32)) {
            "weak "
        } else {
            ""
        };
        p.line(format_args!("import {modifier}{};", quote(name)));
    }
    if proto.options.is_some() {
        p.output.push('\n');
        p.options(file.options())?;
    }
    p.output.push('\n');
    for e in file.enums() {
        p.enumeration(e)?;
    }
    let groups = group_names(proto.extension.iter());
    for m in file.messages().filter(|m| !groups.contains(m.full_name())) {
        p.message(&m, format!("message {}", m.name()))?;
    }
    p.extensions(file.extensions())?;
    for service in file.services() {
        p.open(format_args!("service {}", service.name()));
        p.options(service.options())?;
        for method in service.methods() {
            let m = method.method_descriptor_proto();
            let stream = |yes| if yes { "stream " } else { "" };
            let sig = format!(
                "rpc {} ({}{}) returns ({}{})",
                m.name(),
                stream(m.client_streaming()),
                m.input_type(),
                stream(m.server_streaming()),
                m.output_type()
            );
            if m.options.is_some() {
                p.open(sig);
                p.options(method.options())?;
                p.close();
            } else {
                p.line(format_args!("{sig};"));
            }
        }
        p.close();
    }
    Ok(p.output)
}

fn group_names<'a>(fields: impl Iterator<Item = &'a FieldDescriptorProto>) -> HashSet<&'a str> {
    fields.filter(|f| f.r#type() == Type::Group).map(|f| f.type_name().trim_start_matches('.')).collect()
}

impl Printer<'_> {
    fn line(&mut self, text: impl Display) {
        use std::fmt::Write;
        writeln!(self.output, "{:width$}{text}", "", width = self.depth * 2).unwrap();
    }

    fn open(&mut self, name: impl Display) {
        self.line(format_args!("{name} {{"));
        self.depth += 1;
    }

    fn close(&mut self) {
        self.depth -= 1;
        self.line("}");
    }

    fn options(&mut self, options: DynamicMessage) -> Result<()> {
        for entry in self.entries(options)? {
            self.line(format_args!("option {entry};"));
        }
        Ok(())
    }

    fn entries(&self, options: DynamicMessage) -> Result<Vec<String>> {
        if options.unknown_fields().next().is_some() {
            return Err(Error::invalid("Unknown Protobuf option, import its definition"));
        }
        let mut entries = Vec::new();
        for (field, value) in options.fields() {
            option_values(&mut entries, field.name(), &field.kind(), value)?;
        }
        for (extension, value) in options.extensions() {
            option_values(&mut entries, &format!("({})", extension.full_name()), &extension.kind(), value)?;
        }
        if self.normalize {
            entries.sort_by(|a, b| a.0.trim_start_matches('(').cmp(b.0.trim_start_matches('(')));
        }
        Ok(entries.into_iter().map(|(name, value)| format!("{name} = {value}")).collect())
    }

    fn enumeration(&mut self, e: EnumDescriptor) -> Result<()> {
        self.open(format_args!("enum {}", e.name()));
        self.options(e.options())?;
        let proto = e.enum_descriptor_proto();
        for r in &proto.reserved_range {
            self.line(format_args!("reserved {};", range(r.start(), r.end(), i32::MAX)));
        }
        for name in &proto.reserved_name {
            self.line(format_args!("reserved {};", quote(name)));
        }
        for v in &proto.value {
            let value = e.get_value_by_name(v.name()).ok_or_else(|| Error::invalid("Missing enum value"))?;
            let options = brackets(self.entries(value.options())?);
            self.line(format_args!("{} = {}{options};", value.name(), value.number()));
        }
        self.close();
        Ok(())
    }

    // Extension ranges lack a reflected descriptor of their own. Follow the
    // message path in the dynamic file so custom range options are retained.
    fn range_options(&mut self, message: &MessageDescriptor, index: usize) -> Result<Vec<String>> {
        let invalid = || Error::invalid("Invalid extension range options");
        if self.dynamic_file.is_none() {
            let ty = self
                .file
                .parent_pool()
                .get_message_by_name("google.protobuf.FileDescriptorProto")
                .ok_or_else(invalid)?;
            self.dynamic_file =
                Some(DynamicMessage::decode(ty, self.file.encode_to_vec().as_slice()).map_err(Error::invalid)?);
        }
        let mut current = self.dynamic_file.as_ref().ok_or_else(invalid)?;
        for pair in message.path().as_chunks::<2>().0 {
            let (_, children) = current.fields().find(|(f, _)| f.number() == pair[0] as u32).ok_or_else(invalid)?;
            current = children
                .as_list()
                .and_then(|items| items.get(pair[1] as usize))
                .and_then(Value::as_message)
                .ok_or_else(invalid)?;
        }
        let ranges = current.get_field_by_name("extension_range").ok_or_else(invalid)?;
        let range =
            ranges.as_list().and_then(|items| items.get(index)).and_then(Value::as_message).ok_or_else(invalid)?;
        let options = range.get_field_by_name("options").ok_or_else(invalid)?;
        self.entries(options.as_message().ok_or_else(invalid)?.clone())
    }

    fn message(&mut self, m: &MessageDescriptor, header: String) -> Result<()> {
        self.open(header);
        self.options(m.options())?;
        let proto = m.descriptor_proto();
        for r in &proto.reserved_range {
            self.line(format_args!("reserved {};", range(r.start(), r.end().saturating_sub(1), 536870911)));
        }
        for name in &proto.reserved_name {
            self.line(format_args!("reserved {};", quote(name)));
        }
        for (index, r) in proto.extension_range.iter().enumerate() {
            let options = if r.options.is_some() { brackets(self.range_options(m, index)?) } else { String::new() };
            self.line(format_args!("extensions {}{options};", range(r.start(), r.end().saturating_sub(1), 536870911)));
        }
        for e in m.child_enums() {
            self.enumeration(e)?;
        }
        // A map or group generates a nested descriptor at its declaration
        // position. Interleave explicit nested types to keep both lists ordered.
        let groups = group_names(proto.field.iter().chain(&proto.extension));
        let mut nested = m.child_messages().peekable();
        let mut oneof = None;
        let oneofs: Vec<_> = m.oneofs().collect();
        for f in &proto.field {
            let field = m.get_field(f.number() as u32).ok_or_else(|| Error::invalid("Missing field descriptor"))?;
            let next = f.oneof_index.filter(|_| !f.proto3_optional());
            if oneof != next {
                if oneof.is_some() {
                    self.close();
                }
                oneof = None;
            }
            if f.r#type() == Type::Group
                && field.kind().as_message().and_then(|g| g.parent_message()).as_ref() != Some(m)
            {
                return Err(Error::invalid("Invalid group definition"));
            }
            if field.is_map() || f.r#type() == Type::Group {
                while let Some(child) =
                    nested.next_if(|child| !child.is_map_entry() && !groups.contains(child.full_name()))
                {
                    self.message(&child, format!("message {}", child.name()))?;
                }
                nested.next_if(|child| child.full_name() == f.type_name().trim_start_matches('.'));
            }
            if oneof != next {
                if let Some(index) = next {
                    let group = oneofs.get(index as usize).ok_or_else(|| Error::invalid("Invalid oneof index"))?;
                    self.open(format_args!("oneof {}", group.name()));
                    self.options(group.options())?;
                }
                oneof = next;
            }
            self.field(f, field.kind(), field.options(), field.is_map())?;
        }
        if oneof.is_some() {
            self.close();
        }
        for child in nested {
            if !child.is_map_entry() && !groups.contains(child.full_name()) {
                self.message(&child, format!("message {}", child.name()))?;
            }
        }
        self.extensions(m.child_extensions())?;
        self.close();
        Ok(())
    }

    fn extensions(&mut self, fields: impl Iterator<Item = ExtensionDescriptor>) -> Result<()> {
        for field in fields {
            let f = field.field_descriptor_proto();
            self.open(format_args!("extend {}", f.extendee()));
            self.field(f, field.kind(), field.options(), false)?;
            self.close();
        }
        Ok(())
    }

    fn type_name(&self, f: &FieldDescriptorProto) -> String {
        if f.type_name().is_empty() {
            return f.r#type().as_str_name().trim_start_matches("TYPE_").to_ascii_lowercase();
        }
        let name = f.type_name();
        if self.normalize {
            let full = name.trim_start_matches('.');
            let short = full.strip_prefix(self.file.package_name()).and_then(|n| n.strip_prefix('.')).unwrap_or(full);
            if self.type_counts.get(short) == Some(&1)
                && (short != full || self.file.package_name().is_empty() || full.starts_with("google.protobuf."))
            {
                return short.into();
            }
        }
        name.into()
    }

    fn field(&mut self, f: &FieldDescriptorProto, kind: Kind, options: DynamicMessage, map: bool) -> Result<()> {
        let label = match f.label() {
            _ if map => "",
            Label::Repeated => "repeated ",
            Label::Required => "required ",
            Label::Optional
                if f.proto3_optional() || (self.file.syntax() == Syntax::Proto2 && f.oneof_index.is_none()) =>
            {
                "optional "
            }
            Label::Optional => "",
        };
        let mut entries = self.entries(options)?;
        if let Some(value) = &f.default_value {
            let default = match f.r#type() {
                Type::String => quote(value),
                Type::Bytes => format!("\"{value}\""),
                _ => value.clone(),
            };
            entries.push(format!("default = {default}"));
        }
        if let Some(json) = &f.json_name
            && *json != json_name(f.name())
        {
            entries.push(format!("json_name = {}", quote(json)));
        }
        let suffix = brackets(entries);
        if f.r#type() == Type::Group {
            let group = kind.as_message().ok_or_else(|| Error::invalid("Invalid group"))?;
            return self.message(group, format!("{label}group {} = {}{suffix}", group.name(), f.number()));
        }
        let ty = if map {
            let entry = kind.as_message().ok_or_else(|| Error::invalid("Invalid map"))?;
            let component = |n| {
                entry
                    .get_field(n)
                    .map(|f| self.type_name(f.field_descriptor_proto()))
                    .ok_or_else(|| Error::invalid("Invalid map entry"))
            };
            format!("map<{}, {}>", component(1)?, component(2)?)
        } else {
            self.type_name(f)
        };
        self.line(format_args!("{label}{ty} {} = {}{suffix};", f.name(), f.number()));
        Ok(())
    }
}

fn brackets(entries: Vec<String>) -> String {
    if entries.is_empty() { String::new() } else { format!(" [{}]", entries.join(", ")) }
}
