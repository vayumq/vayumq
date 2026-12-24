// SPDX-License-Identifier: AGPL-3.0-only
// Copyright (c) 2026 Cubiconix Technologies Private Limited

//! Port of Karapace core/compatibility/jsonschema/checks.py, types.py and utils.py.
//! The reader comes first. Keep Karapace's diagnostic codes and message text,
//! including "None" (the previous value) for newly introduced assertions.

use std::collections::{BTreeMap, BTreeSet, HashMap, VecDeque};

use regex_automata::{Anchored, Input, meta::Regex};
use serde_json::Value;

use super::Node;

impl<'a> Node<'a> {
    fn get(self, key: &str) -> &'a Value {
        &self.value[key]
    }

    fn kind(self) -> &'a str {
        if let Some(kind) = self.subtype {
            return kind;
        }
        if self.value.is_boolean() {
            return "BooleanSchema";
        }
        if self.get("type").is_array() {
            return "anyOf";
        }
        for key in ["allOf", "anyOf", "oneOf", "not"] {
            if self.value.get(key).is_some() {
                return key;
            }
        }
        self.get("type").as_str().unwrap_or(if self.get("enum").is_array() { "enum" } else { "object" })
    }

    fn branches(self) -> Vec<Self> {
        if self.subtype.is_none()
            && let Some(types) = self.get("type").as_array()
        {
            return types.iter().filter_map(Value::as_str).map(|t| Self { subtype: Some(t), ..self }).collect();
        }
        match self.kind() {
            "not" => vec![self.child(self.get("not"))],
            kind @ ("anyOf" | "oneOf" | "allOf") => {
                self.get(kind).as_array().into_iter().flatten().map(|v| self.child(v)).collect()
            }
            _ => Vec::new(),
        }
    }

    fn open(self) -> bool {
        self.get("patternProperties").as_object().is_none_or(|m| m.is_empty())
            && (self.get("additionalProperties").is_null() || self.get("additionalProperties") == true)
    }

    // Canonicalize the 2019-09 split, giving legacy dependencies precedence.
    fn dependencies(self) -> BTreeMap<&'a str, &'a Value> {
        ["dependentRequired", "dependentSchemas", "dependencies"]
            .into_iter()
            .flat_map(|key| self.get(key).as_object().into_iter().flatten())
            .map(|(k, v)| (k.as_str(), v))
            .collect()
    }
}

fn label(kind: &str) -> String {
    match kind {
        "anyOf" => "Subschema.ANY_OF".into(),
        "oneOf" => "Subschema.ONE_OF".into(),
        "allOf" => "Subschema.ALL_OF".into(),
        "not" => "Subschema.NOT".into(),
        "enum" => "Keyword.ENUM".into(),
        "BooleanSchema" => "<class 'karapace.core.compatibility.jsonschema.types.BooleanSchema'>".into(),
        _ => format!("Instance.{}", kind.to_ascii_uppercase()),
    }
}

fn display(v: &Value) -> String {
    match v {
        Value::Bool(true) => "True".into(),
        Value::Bool(false) => "False".into(),
        Value::String(s) => s.clone(),
        _ => v.to_string(),
    }
}

/// A `default` on the property or on what its `$ref` points to (Karapace inlines refs first).
fn has_default(n: Node) -> bool {
    n.value.get("default").is_some() || n.resolve().is_ok_and(|n| n.value.get("default").is_some())
}

/// `y` is a whole multiple of `x`, allowing for float rounding (0.3 of 0.1).
fn multiple_of(y: f64, x: f64) -> bool {
    let q = y / x;
    (q - q.round()).abs() <= 1e-9 * q.abs().max(1.0)
}

fn strings(v: &Value) -> BTreeSet<&str> {
    v.as_array().into_iter().flatten().filter_map(Value::as_str).collect()
}

#[derive(Default)]
struct Comparison<'a> {
    active: Vec<(Node<'a>, Node<'a>)>,
    issues: Vec<String>,
    steps: usize,
    // patternProperties, compiled once per comparison (None: not a valid regex).
    patterns: HashMap<&'a str, Option<Regex>>,
}

// Limit: bound both recursive descent and the cross product of union branches.
const MAX_STEPS: usize = 100_000;

pub(super) fn check(reader: Node<'_>, writer: Node<'_>) -> Vec<String> {
    let mut comparison = Comparison::default();
    comparison.compare(reader, writer, "#");
    if comparison.steps > MAX_STEPS {
        return vec!["JSON Schema compatibility comparison limit exceeded".into()];
    }
    comparison.issues
}

impl<'a> Comparison<'a> {
    fn issue(&mut self, path: &str, kind: &str, message: impl std::fmt::Display) {
        self.issues.push(format!("{kind} at {path}: {message}"));
    }

    fn mismatch(&mut self, path: &str, reader: &str, writer: &str) {
        self.issue(
            path,
            "type_changed",
            format!("type {} is not compatible with type {}", label(reader), label(writer)),
        );
    }

    // Each pattern tried counts as a step, so many patterns times many names hits the limit.
    fn fallback(&mut self, node: Node<'a>, name: &str) -> Option<Node<'a>> {
        for (pattern, sub) in node.get("patternProperties").as_object().into_iter().flatten() {
            self.steps += 1;
            if self.steps > MAX_STEPS {
                return None;
            }
            let re = self.patterns.entry(pattern).or_insert_with(|| Regex::new(pattern).ok());
            if re.as_ref().is_some_and(|re| re.is_match(Input::new(name).anchored(Anchored::Yes))) {
                return Some(node.child(sub));
            }
        }
        node.value.get("additionalProperties").map(|v| node.child(v))
    }

    // Branch comparisons are tentative. Discard diagnostics for failed matches.
    fn accepts(&mut self, r: Node<'a>, w: Node<'a>) -> bool {
        let before = self.issues.len();
        self.compare(r, w, "#");
        let ok = self.issues.len() == before;
        self.issues.truncate(before);
        ok
    }

    fn compare(&mut self, r: Node<'a>, w: Node<'a>, path: &str) {
        self.steps += 1;
        if self.steps > MAX_STEPS || self.active.len() >= 64 {
            self.steps = MAX_STEPS + 1;
            return;
        }
        let (r, w) = match (r.resolve(), w.resolve()) {
            (Ok(r), Ok(w)) => (r, w),
            (Err(e), _) | (_, Err(e)) => return self.issue(path, "type_mismatch", e.message),
        };
        let same = |x: Node, y: Node| std::ptr::eq(x.value, y.value) && x.subtype == y.subtype;
        if self.active.iter().any(|&(a, b)| same(a, r) && same(b, w)) {
            return;
        }
        self.active.push((r, w));
        self.compare_types(r, w, path);
        self.active.pop();
    }

    fn compare_types(&mut self, r: Node<'a>, w: Node<'a>, path: &str) {
        match (r.value.is_null(), w.value.is_null()) {
            (true, true) => return,
            (true, false) => return self.issue(path, "schema_removed", "schema removed"),
            (false, true) => {
                return self.issue(
                    path,
                    "schema_added",
                    "schema added, previously used values may not be valid anymore",
                );
            }
            _ => {}
        }
        let (a, b) = (r.kind(), w.kind());
        match (a, b) {
            ("integer" | "number", "integer" | "number") => self.numeric(r, w, path),
            ("anyOf" | "oneOf" | "allOf", _) | (_, "anyOf" | "oneOf" | "allOf") => return self.combined(r, w, path),
            _ if (a == "object" || r.value == true) && (b == "object" || w.value == true) => self.object(r, w, path),
            _ if a != b => return self.mismatch(path, a, b),
            ("not", _) => self.compare(r.child(r.get("not")), w.child(w.get("not")), &format!("{path}/not")),
            ("string", _) => self.assertions(
                r,
                w,
                path,
                &[("maxLength", "max_length"), ("minLength", "min_length"), ("pattern", "pattern")],
            ),
            ("array", _) => self.array(r, w, path),
            // Boolean schemas compare with each other, including true vs false. Enums below.
            _ => {}
        }
        self.enumerated(r, w, path);
    }

    // enum and const restrict values whatever the type, so they are compared next to it (Karapace
    // only compares enum without type). A const is a one-value enum.
    fn enumerated(&mut self, r: Node, w: Node, path: &str) {
        fn values(n: Node<'_>) -> Option<Vec<&Value>> {
            match (n.value.get("const"), n.get("enum").as_array()) {
                (Some(c), _) => Some(vec![c]),
                (None, Some(e)) => Some(e.iter().collect()),
                (None, None) => None,
            }
        }
        // JSON Schema compares numbers by value: 1 and 1.0 are the same.
        let same = |x: &Value, y: &Value| x == y || x.is_number() && y.is_number() && x.as_f64() == y.as_f64();
        let Some(allowed) = values(r) else { return };
        let path = &format!("{path}/enum");
        let Some(produced) = values(w) else {
            return self.issue(path, "enum_array_added", "Introduced incompatible assertion enum with value None");
        };
        let removed: Vec<String> =
            produced.into_iter().filter(|v| !allowed.iter().any(|a| same(a, v))).map(display).collect();
        if !removed.is_empty() {
            self.issue(
                path,
                "enum_array_narrowed",
                format!("some of enum options are no longer valid {}", removed.join(", ")),
            );
        }
    }

    fn assertions(&mut self, r: Node, w: Node, path: &str, checks: &[(&str, &str)]) {
        for &(key, kind) in checks {
            let (new, old) = (r.get(key), w.get(key));
            if new.is_null() {
                continue;
            }
            if old.is_null() {
                self.issue(
                    path,
                    &format!("{kind}_added"),
                    format!("Introduced incompatible assertion {key} with value None"),
                );
            } else if key == "pattern" && new != old {
                self.issue(
                    path,
                    "pattern_changed",
                    format!("Assertion of pattern changed from {} to {}", display(old), display(new)),
                );
            } else if key != "pattern" {
                let upper = key.starts_with("max") || key == "exclusiveMaximum";
                // Draft-4 boolean exclusiveMaximum/Minimum: Karapace compares them as numbers,
                // which is backwards. Never flagged (flagging false -> true would reject what
                // Karapace accepts).
                let number = |v: &Value| v.as_f64();
                if let (Some(x), Some(y)) = (number(new), number(old))
                    && (if upper { x < y } else { x > y })
                {
                    let change = if upper { "decreased" } else { "increased" };
                    self.issue(
                        path,
                        &format!("{kind}_{change}"),
                        format!("More restrictive assertion {key} from {} to {}", display(old), display(new)),
                    );
                }
            }
        }
    }

    fn numeric(&mut self, r: Node, w: Node, path: &str) {
        self.assertions(
            r,
            w,
            path,
            &[
                ("maximum", "maximum"),
                ("minimum", "minimum"),
                ("exclusiveMaximum", "maximum_exclusive"),
                ("exclusiveMinimum", "minimum_exclusive"),
            ],
        );
        // Karapace calls this assertion "multiple". Also accept its standard spelling.
        for key in ["multiple", "multipleOf"] {
            if let Some(x) = r.get(key).as_f64() {
                match w.get(key).as_f64() {
                    None => self.issue(
                        path,
                        "multiple_added",
                        format!("Introduced incompatible assertion {key} with value None"),
                    ),
                    Some(y) if x > y => {
                        self.issue(path, "multiple_expanded", format!("Multiple must not increase ({x} > {y})"))
                    }
                    Some(y) if x != y && !multiple_of(y, x) => self.issue(
                        path,
                        "multiple_changed",
                        format!("{x} must be an integer multiple of {y} ({y} % {x} = 0)"),
                    ),
                    _ => {}
                }
            }
        }
        if r.kind() == "integer" && w.kind() == "number" {
            self.issue(path, "type_narrowed", "Writer produces numbers while reader only accepted integers");
        }
    }

    fn object(&mut self, r: Node<'a>, w: Node<'a>, path: &str) {
        let (rp, wp) = (r.get("properties"), w.get("properties"));
        let properties = format!("{path}/properties");
        let (required, was_required) = (strings(r.get("required")), strings(w.get("required")));
        let mut restricted = Vec::new();
        for (name, value) in rp.as_object().into_iter().flatten() {
            let field = format!("{properties}/{name}");
            if let Some(old) = wp.get(name) {
                if !strings(&value["required"]).is_empty() && strings(&old["required"]).is_empty() {
                    self.issue(&field, "required_attribute_added", format!("Property {name} became required"));
                }
                self.compare(r.child(value), w.child(old), &field);
            } else if w.open() {
                // Allow typed optional additions to an open object. Retain
                // Karapace's checks for closed readers and empty schemas.
                if !r.open()
                    || value.as_object().is_some_and(|obj| obj.is_empty())
                    || required.contains(name.as_str()) && !has_default(r.child(value))
                {
                    restricted.push(name.as_str());
                }
            } else if let Some(old) = self.fallback(w, name)
                && old.value != false
                && !self.accepts(r.child(value), old)
            {
                self.issue(
                    &field,
                    "property_added_not_covered_by_partially_open_content_model",
                    "incompatible schemas",
                );
            }
        }
        if !restricted.is_empty() {
            let names = restricted.join(", ");
            let message = format!(
                "Restricting acceptable values of properties is an incompatible change. \
                 The following properties {names} accepted any value because of the lack of validation \
                 (the object schema had neither patternProperties nor additionalProperties), \
                 now these values are restricted."
            );
            self.issue(&properties, "property_added_to_open_content_model", message);
        }
        for name in required.difference(&was_required) {
            if has_default(r.child(&rp[*name])) {
                continue;
            }
            if wp.get(*name).is_some() {
                self.issue(&properties, "required_attribute_added", format!("Property {name} became required"));
            } else {
                self.issue(
                    &properties,
                    "required_property_added_to_unopen_content_model",
                    format!("Property {name} added without a default"),
                );
            }
        }
        if !r.open() {
            for (name, value) in wp.as_object().into_iter().flatten() {
                if rp.get(name).is_some() {
                    continue;
                }
                let field = format!("{properties}/{name}");
                if let Some(new) = self.fallback(r, name) {
                    let before = self.issues.len();
                    self.compare(new, w.child(value), &field);
                    if self.issues.len() != before {
                        self.issue(
                            &field,
                            "property_removed_not_covered_by_partially_open_content_model",
                            format!("property {name} is not compatible"),
                        );
                    }
                } else {
                    self.issue(
                        &field,
                        "property_removed_from_closed_content_model",
                        format!("The property {name} is not accepted anymore"),
                    );
                }
            }
        }
        self.dependencies(r, w, path);
        self.assertions(r, w, path, &[("maxProperties", "max_properties"), ("minProperties", "min_properties")]);
        let (new, old) = (r.get("additionalProperties"), w.get("additionalProperties"));
        let extra = format!("{path}/additionalProperties");
        if !new.is_null() && old.is_null() {
            self.issue(&extra, "additional_properties_narrowed", "additionalProperties introduced");
        } else if !new.is_null() && !old.is_null() && old != false && new != true {
            if new == false {
                self.issue(&extra, "additional_properties_narrowed", "additionalProperties introduced");
            } else {
                self.compare(r.child(new), w.child(old), &extra);
            }
        }
    }

    fn dependencies(&mut self, r: Node<'a>, w: Node<'a>, path: &str) {
        let old = w.dependencies();
        for (name, new) in r.dependencies() {
            if new.is_array() {
                if let Some(prev) = old.get(name).filter(|v| v.is_array()) {
                    let extra = strings(new).difference(&strings(prev)).map(|s| format!("'{s}'")).collect::<Vec<_>>();
                    if !extra.is_empty() {
                        self.issue(
                            path,
                            "dependency_array_extended",
                            format!("new dependencies {{{}}}", extra.join(", ")),
                        );
                    }
                } else {
                    self.issue(path, "dependency_array_added", "incompatible dependency array");
                }
            } else if let Some(prev) = old.get(name).filter(|v| !v.is_array()) {
                self.compare(r.child(new), w.child(prev), path);
            } else {
                self.issue(path, "dependency_schema_added", format!("new dependency schema {name}"));
            }
        }
    }

    fn array(&mut self, r: Node<'a>, w: Node<'a>, path: &str) {
        // Draft 2020-12 renamed tuple items to prefixItems, moving
        // additionalItems into the vacated items position.
        fn items(schema: Node<'_>) -> (&Value, &Value) {
            let tuple = schema.value.get("prefixItems");
            let additional =
                schema.value.get("additionalItems").or_else(|| tuple.and_then(|_| schema.value.get("items")));
            (tuple.unwrap_or(schema.get("items")), additional.unwrap_or(&Value::Bool(true)))
        }
        let ((new, more), (old, extra)) = (items(r), items(w));
        let additional = format!("{path}/additionalItems");
        match (new.as_array(), old.as_array()) {
            (None, None) => self.compare(r.child(new), w.child(old), &format!("{path}/items/0")),
            (Some(a), Some(b)) => {
                for (i, (x, y)) in a.iter().zip(b).enumerate() {
                    self.compare(r.child(x), w.child(y), &format!("{path}/items/{i}"));
                }
                if b.len() > a.len() && more != true {
                    if more == false {
                        self.issue(
                            &additional,
                            "item_removed_from_closed_content_model",
                            format!("Elements starting from index {} are not allowed", a.len()),
                        );
                    } else {
                        for (i, y) in b.iter().enumerate().skip(a.len()) {
                            if !self.accepts(r.child(more), w.child(y)) {
                                self.issue(
                                    &additional,
                                    "item_removed_not_covered_by_partially_open_content_model",
                                    format!("Item in position {i} is not compatible"),
                                );
                            }
                        }
                    }
                }
                if a.len() > b.len() {
                    if extra != true {
                        for (i, x) in a.iter().enumerate().skip(b.len()) {
                            if !self.accepts(r.child(x), w.child(extra)) {
                                self.issue(
                                    &format!("{path}/items/{i}"),
                                    "item_added_not_covered_by_partially_open_content_model",
                                    "New element schema incompatible with the other version",
                                );
                            }
                        }
                    }
                    self.issue(
                        path,
                        "item_added_to_open_content_model",
                        format!("Elements starting from index {} are now required", b.len()),
                    );
                }
                if more == false && extra != false {
                    self.issue(&additional, "additional_items_removed", "Additional items are not longer allowed");
                } else if more.is_object() && extra != false && !self.accepts(r.child(more), w.child(extra)) {
                    self.issue(
                        &additional,
                        "additional_items_narrowed",
                        "Items are now restricted, old values may not be valid anymore",
                    );
                }
            }
            _ => return self.mismatch(path, "array", "array"),
        }
        self.assertions(r, w, path, &[("maxItems", "max_items"), ("minItems", "min_items")]);
        if r.get("uniqueItems") == true && w.get("uniqueItems") != true {
            self.issue(path, "unique_items_added", "Introduced incompatible assertion uniqueItems with value None");
        }
    }

    fn combined(&mut self, r: Node<'a>, w: Node<'a>, path: &str) {
        let (a, b) = (r.kind(), w.kind());
        let path = &format!("{path}/{a}");
        let combined = |kind| matches!(kind, "allOf" | "anyOf" | "oneOf");
        let (readers, writers) = (r.branches(), w.branches());
        let (n, m) = (readers.len(), writers.len());
        if combined(a) && !combined(b) && (n == 1 || a != "allOf") {
            if !readers.iter().any(|&v| self.accepts(v, w)) {
                self.mismatch(path, a, b);
            }
        } else if !combined(a) && combined(b) && m == 1 {
            if !self.accepts(r, writers[0]) {
                self.mismatch(path, a, b);
            }
        } else if n == 0 || m == 0 {
            self.mismatch(path, a, b);
        } else if a != "anyOf" && a != b {
            self.issue(
                path,
                "combined_type_changed",
                format!("incompatible subschema change, from {} to {}", label(a), label(b)),
            );
        } else if a == "allOf" && n > m {
            self.issue(
                path,
                "product_type_extended",
                format!("Not all required schemas were provided, number of required schemas increased from {m} to {n}"),
            );
        } else if a != "allOf" && n < m {
            self.issue(
                path,
                "sum_type_narrowed",
                format!("Not all schemas are accepted, number of schemas reduced from {m} to {n}"),
            );
        } else {
            if n.saturating_mul(m) > MAX_STEPS {
                self.steps = MAX_STEPS + 1;
                return;
            }
            // Match every reader constraint (allOf) or every writer alternative
            // (anyOf/oneOf) to a distinct partner, independent of branch order.
            let mut edges = vec![Vec::new(); n.min(m)];
            for (i, &x) in readers.iter().enumerate() {
                for (j, &y) in writers.iter().enumerate() {
                    if self.accepts(x, y) {
                        let (from, to) = if a == "allOf" { (i, j) } else { (j, i) };
                        edges[from].push(to);
                    }
                    if self.steps > MAX_STEPS {
                        return;
                    }
                }
            }
            if !matches_all(&edges, n.max(m)) {
                self.issue(path, "combined_type_subschemas_changed", "subschemas are incompatible");
            }
        }
    }
}

// Bipartite maximum matching (Karapace uses networkx). Each augmenting
// path may reassign earlier matches to make room for the next branch.
fn matches_all(edges: &[Vec<usize>], count: usize) -> bool {
    let mut owner = vec![None; count];
    let mut matched = vec![None; edges.len()];
    for start in 0..edges.len() {
        let mut queue = VecDeque::from([start]);
        let mut parent = vec![None; count];
        let mut free = 'search: loop {
            let Some(left) = queue.pop_front() else { return false };
            for &right in &edges[left] {
                if parent[right].is_some() {
                    continue;
                }
                parent[right] = Some(left);
                match owner[right] {
                    Some(next) => queue.push_back(next),
                    None => break 'search right,
                }
            }
        };
        while let Some(left) = parent[free] {
            owner[free] = Some(left);
            let Some(previous) = matched[left].replace(free) else { break };
            free = previous;
        }
    }
    true
}
