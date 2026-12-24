// SPDX-License-Identifier: AGPL-3.0-only
// Copyright (c) 2026 Cubiconix Technologies Private Limited

//! JSON Schema registration, compatibility, references and replay.

mod karapace;

use super::*;

fn document(source: &str) -> Value {
    json!({"schemaType":"JSON","schema":source})
}

fn body(schema: Value) -> Value {
    document(&schema.to_string())
}

const DRAFT7: &str = "http://json-schema.org/draft-07/schema#";
const DRAFT2019: &str = "https://json-schema.org/draft/2019-09/schema";
const DRAFT2020: &str = "https://json-schema.org/draft/2020-12/schema";
const PATH: &str = "/subjects/s/versions";
const CHECK: &str = "/compatibility/subjects/s/versions?verbose=true";

// Karapace test_schema_models.py: test_draft_selected_from_schema_keyword,
// test_no_schema_keyword_defaults_to_draft7, test_unknown_schema_uri_defaults_to_draft7,
// test_invalid_schema_for_declared_draft_raises, test_non_string_schema_keyword_raises_invalid_schema,
// test_no_network_fetch_on_parse, test_stored_newer_draft_schema_loads_and_is_compatible_checkable.
// test_schema_reader.py: test_jsonschema_invalid_json_raises_invalid_schema.
// test_jsonschema.py: test_schemaregistry_register_retrieve_list_newer_drafts.
#[test]
fn drafts_and_validation() {
    let draft4 = "http://json-schema.org/draft-04/schema#";
    let draft6 = "http://json-schema.org/draft-06/schema#";
    for uri in [draft4, draft6, DRAFT7, DRAFT2019, DRAFT2020, "http://example.com/unknown", ""] {
        let db = &mut Store::default();
        let mut schema = json!({"type":"object","properties":{"a":{"type":"string"}}});
        if !uri.is_empty() {
            schema["$schema"] = json!(uri);
        }
        if uri == DRAFT2019 {
            schema["dependentRequired"] = json!({"a":["b"]});
        }
        if uri == DRAFT2020 {
            schema["properties"]["items"] = json!({"type":"array","prefixItems":[{"type":"integer"}]});
        }
        let valid = body(schema.clone());
        assert_eq!(post(db, PATH, valid.clone())["id"], 1);
        assert_eq!(get(db, "/schemas/ids/1"), valid);
        assert_eq!(get(db, "/subjects/s/versions/latest")["schema"], valid["schema"]);
        assert_eq!(get(db, PATH), json!([1]));
        assert_eq!(post(db, CHECK, valid)["is_compatible"], true);
        let validator = match uri {
            DRAFT2019 => jsonschema::draft201909::new(&schema),
            DRAFT2020 => jsonschema::draft202012::new(&schema),
            _ if uri == draft4 => jsonschema::draft4::new(&schema),
            _ if uri == draft6 => jsonschema::draft6::new(&schema),
            _ => jsonschema::draft7::new(&schema),
        }
        .unwrap();
        assert!(validator.is_valid(&json!({"a":"x","b":true})));
        assert!(!validator.is_valid(&json!({"a":100})));
        schema["type"] = json!(5);
        fails(db, Method::POST, PATH, body(schema), 42201);
    }
    let db = &mut Store::default();
    for invalid in [
        "not-json",
        "[]",
        "4",
        "null",
        r#""string""#,
        r#"{"type":5}"#,
        r#"{"$schema":123}"#,
        r#"{"$schema":["x"]}"#,
        r#"{"$schema":{"k":1}}"#,
    ] {
        fails(db, Method::POST, PATH, document(invalid), 42201);
    }
    for invalid in [
        json!({"exclusiveMinimum":true,"minimum":0}),
        json!({"$schema":draft4,"minimum":0,"exclusiveMinimum":1}),
        json!({"$schema":draft6,"exclusiveMinimum":false}),
        json!({"$schema":DRAFT2019,"dependentRequired":{"a":1}}),
        json!({"$schema":DRAFT2020,"items":[true]}),
        json!({"$schema":DRAFT2020,"prefixItems":1}),
    ] {
        fails(db, Method::POST, PATH, body(invalid), 42201);
    }
    post(db, PATH, body(json!({"$schema":draft4,"minimum":0,"exclusiveMinimum":true})));
}

// Karapace kafka_rest_apis/test_rest.py: test_publish_invalid_data_for_schema.
// The broker stores schema text. Clients validate the actual records.
#[test]
fn validate_instances() {
    let schema =
        json!({"type":"object","properties":{"validField":{"type":"string"},"invalidField":{"type":"integer"}}});
    let valid = json!({"validField":"ok","invalidField":1});
    let invalid = json!({"validField":"ok","invalidField":"not an integer"});
    assert!(jsonschema::is_valid(&schema, &valid));
    assert!(!jsonschema::is_valid(&schema, &invalid));
    for b in [true, false] {
        assert_eq!(jsonschema::is_valid(&json!(b), &valid), b);
    }
}

// Karapace test_schema.py: test_schema_versions_multiple_subjects_same_schema,
// test_schema_json_subject_comparison. test_schema_registry.py: test_includes_schema_type_for_non_avro.
// test_controller_branches.py: test_validate_schema_type_accepts_known_types,
// test_schemas_types_returns_supported_types.
#[test]
fn identity_and_normalization() {
    let db = &mut Store::default();
    let original = document(r#"{ "value": "int", "type": "string", "x":{"z":2,"a":1} }"#);
    let sorted = document(r#"{"type":"string","value":"int","x":{"a":1,"z":2}}"#);
    assert_eq!(get(db, "/schemas/types"), json!(["JSON", "AVRO", "PROTOBUF"]));
    assert_eq!(post(db, PATH, original.clone())["id"], 1);
    assert_eq!(post(db, PATH, sorted.clone())["id"], 1);
    assert_eq!(get(db, "/schemas/ids/1"), original);
    for candidate in [original.clone(), sorted.clone()] {
        let found = post(db, "/subjects/s", candidate);
        assert_eq!(found["version"], 1);
        assert_eq!(found["schemaType"], "JSON");
        assert_eq!(found["schema"], original["schema"]);
    }
    assert_eq!(post(db, "/subjects/t/versions?normalize=true", original)["id"], 1);
    assert_eq!(get(db, "/subjects/t/versions/1")["schema"], sorted["schema"]);
    assert_eq!(get(db, "/schemas/ids/1/versions"), json!([{"subject":"s","version":1},{"subject":"t","version":1}]));
    assert_eq!(post(db, PATH, body(json!({"type":"string","value":"other"})))["id"], 2);
}

// Karapace test_schema_registry_mode.py: test_import_json_schema.
// test_schema_reader.py: test_regression_soft_delete_schemas_should_be_registered.
#[test]
fn import_and_boolean_replay() {
    let db = &mut Store::default();
    put(db, "/mode/s", json!({"mode":"IMPORT"}));
    post(db, PATH, json!({"schemaType":"JSON","schema":"true","id":101501,"version":4}));
    put(db, "/mode/s", json!({"mode":"READWRITE"}));
    assert_eq!(get(db, "/subjects/s/versions/4")["schemaType"], "JSON");
    assert_eq!(post(db, PATH, document("false"))["id"], 101502);
    delete(db, "/subjects/s/versions/5");
    assert_eq!(get(db, "/subjects/s/versions/latest")["schema"], "true");
    assert_eq!(get(db, "/schemas/ids/101502")["schema"], "false");
    assert_eq!(get(db, "/subjects/s/versions?deleted=true"), json!([4, 5]));
}

fn reference(schema: Value, name: &str, subject: &str, version: i32) -> Value {
    let mut value = body(schema);
    value["references"] = json!([{"name":name,"subject":subject,"version":version}]);
    value
}

// Karapace test_controller_branches.py: test_validate_references_rejects_json_schema_refs.
// The registry extends Karapace here by accepting resolved references.
#[test]
fn reference_chain() {
    let db = &mut Store::default();
    let c = |kind| body(json!({"$schema":DRAFT2020,"$defs":{"x":{"type":kind}},"$ref":"#/$defs/x"}));
    let b = |version| reference(json!({"definitions":{"address":{"$ref":"c.json"}}}), "c.json", "c", version);
    let a = |version| {
        reference(
            json!({"type":"object","properties":{"addr":{"$ref":"address.json#/definitions/address"}}}),
            "address.json",
            "b",
            version,
        )
    };
    fails(db, Method::POST, PATH, a(1), 42201);
    let bp = "/subjects/b/versions";
    let cp = "/subjects/c/versions";
    assert_eq!(post(db, cp, c("number"))["id"], 1);
    assert_eq!(post(db, bp, b(-1))["id"], 2);
    assert_eq!(post(db, PATH, a(-1))["id"], 3);
    assert_eq!(post(db, PATH, a(1))["id"], 3);
    assert_eq!(get(db, "/subjects/s/versions/latest")["references"], a(1)["references"]);
    assert_eq!(get(db, "/subjects/b/versions/1/referencedby"), json!([3]));
    assert_eq!(get(db, "/subjects/c/versions/1/referencedby"), json!([2]));
    fails(db, Method::DELETE, "/subjects/c/versions/1", Value::Null, 42206);
    fails(db, Method::DELETE, "/subjects/b", Value::Null, 42206);
    put(db, "/config/c", json!({"compatibility":"NONE"}));
    post(db, cp, c("integer"));
    assert_eq!(post(db, bp, b(-1))["id"], 5);
    let preview = post(db, CHECK, a(-1));
    assert!(preview["messages"][0].as_str().unwrap().contains("type_narrowed"), "{preview}");
    fails(db, Method::POST, PATH, a(2), 409);
    put(db, "/config/s", json!({"compatibility":"FORWARD"}));
    assert_eq!(post(db, PATH, a(2))["id"], 6);
    fails(db, Method::POST, "/subjects/s", a(99), 42201);
    fails(db, Method::POST, PATH, reference(json!({"$ref":"address.json#/missing"}), "address.json", "b", 1), 42201);
    post(db, "/subjects/avro/versions", schema(json!("int")));
    fails(db, Method::POST, PATH, reference(json!({"$ref":"x"}), "x", "avro", 1), 42201);
    delete(db, "/subjects/s/versions/1");
    assert_eq!(delete(db, "/subjects/b/versions/1"), 1);
    assert_eq!(delete(db, "/subjects/c/versions/1"), 1);
    fails(db, Method::POST, PATH, a(1), 42201);
}

#[test]
fn local_pointers_and_recursion() {
    let db = &mut Store::default();
    for missing in
        ["#/definitions/x", "#/$defs/x", "file:///tmp/unknown", "https://example.com/schema", "unknown.json", "#"]
    {
        fails(db, Method::POST, PATH, body(json!({"properties":{"x":{"$ref":missing}},"$ref":missing})), 42201);
    }
    let tree = |kind| {
        body(
            json!({"type":"object","properties":{"next":{"$ref":"#"},"x":{"$ref":"#/$defs/a~1b%20c"}},"$defs":{"a/b c":{"type":kind}}}),
        )
    };
    post(db, PATH, tree("integer"));
    post(db, PATH, tree("number"));
    assert_eq!(post(db, CHECK, tree("integer"))["is_compatible"], false);
    fails(db, Method::POST, PATH, body(json!({"properties":{"x":{"$ref":"missing"}}})), 42201);
}

// Karapace test_compatibility.py: test_schema_type_can_change_when_mode_none,
// test_schema_compatible_in_transitive_mode, test_schema_incompatible_in_transitive_mode.
#[test]
fn live_versions() {
    let db = &mut Store::default();
    post(db, PATH, schema(json!("int")));
    let config = "/config/s";
    let array = |name| body(json!({"type":"array","name":name}));
    fails(db, Method::POST, PATH, array("old"), 409);
    put(db, config, json!({"compatibility":"NONE"}));
    post(db, PATH, array("old"));
    delete(db, "/subjects/s/versions/1");
    put(db, config, json!({"compatibility":"FULL_TRANSITIVE"}));
    post(db, PATH, array("new"));
    let int = body(json!({"type":"integer"}));
    fails(db, Method::POST, PATH, int.clone(), 409);
    put(db, config, json!({"compatibility":"NONE"}));
    post(db, PATH, int);
    let number = body(json!({"type":"number"}));
    for (level, latest, all) in [
        ("BACKWARD", true, true),
        ("FORWARD", false, false),
        ("FULL", false, false),
        ("NONE", true, true),
        ("BACKWARD_TRANSITIVE", true, false),
        ("FORWARD_TRANSITIVE", false, false),
        ("FULL_TRANSITIVE", false, false),
    ] {
        put(db, config, json!({"compatibility":level}));
        assert_eq!(post(db, "/compatibility/subjects/s/versions/latest", number.clone())["is_compatible"], latest);
        assert_eq!(post(db, CHECK, number.clone())["is_compatible"], all);
    }
}

// Karapace test_draft_2019_2020_compatibility.py and test_schema_models.py:
// test_definitions_and_defs_are_equivalent, test_items_list_and_prefix_items_are_equivalent,
// test_closed_tuple_additional_items_and_items_false_are_equivalent,
// test_dependencies_and_dependent_required_are_equivalent, test_adding_prefix_items_position_is_backward_incompatible,
// test_dependent_required_matches_dependencies_behaviour, test_2020_12_prefix_items_is_accepted,
// test_2020_12_defs_ref_is_accepted, test_2019_09_dependent_required_is_accepted,
// test_widening_a_constraint_still_compatible, test_type_narrowing_still_incompatible,
// test_structurally_equal_cross_draft_is_compatible, test_structurally_breaking_cross_draft_is_incompatible,
// test_compat_check_emits_no_resolver_deprecation. Karapace test_jsonschema.py:
// test_schemaregistry_cross_draft_compatible_evolution, test_schemaregistry_cross_draft_breaking_evolution_is_rejected.
#[test]
fn across_drafts() {
    for (old, new) in [
        (
            json!({"definitions":{"a":{"type":"string"}},"$ref":"#/definitions/a"}),
            json!({"$schema":DRAFT2020,"$defs":{"a":{"type":"string"}},"$ref":"#/$defs/a"}),
        ),
        (
            json!({"type":"array","items":[{"type":"integer"}]}),
            json!({"$schema":DRAFT2020,"type":"array","prefixItems":[{"type":"integer"}]}),
        ),
        (
            json!({"type":"array","items":[{"type":"integer"}],"additionalItems":false}),
            json!({"$schema":DRAFT2020,"type":"array","prefixItems":[{"type":"integer"}],"items":false}),
        ),
        (
            json!({"type":"object","dependencies":{"a":["b"]}}),
            json!({"$schema":DRAFT2019,"type":"object","dependentRequired":{"a":["b"]}}),
        ),
        (
            json!({"type":"object","properties":{"a":{"type":"string"}},"additionalProperties":true}),
            json!({"$schema":DRAFT2020,"type":"object","properties":{"a":{"type":"string"}},"additionalProperties":true}),
        ),
    ] {
        let db = &mut Store::default();
        let mut draft7 = old;
        draft7["$schema"] = json!(DRAFT7);
        post(db, PATH, body(draft7));
        for level in ["BACKWARD", "FORWARD", "FULL"] {
            put(db, "/config/s", json!({"compatibility":level}));
            assert_eq!(post(db, CHECK, body(new.clone()))["is_compatible"], true);
        }
        assert_eq!(post(db, PATH, body(new))["id"], 2);
    }
    for (old, new) in [
        (
            json!({"$schema":DRAFT2020,"type":"array","prefixItems":[{"type":"integer"}]}),
            json!({"$schema":DRAFT2020,"type":"array","prefixItems":[{"type":"integer"},{"type":"string"}]}),
        ),
        (
            json!({"$schema":DRAFT7,"type":"object","properties":{"a":{"type":"number"}}}),
            json!({"$schema":DRAFT2020,"type":"object","properties":{"a":{"type":"integer"}}}),
        ),
        (json!({"$schema":DRAFT7,"type":"number"}), json!({"$schema":DRAFT7,"type":"integer"})),
        (
            json!({"$schema":DRAFT7,"type":"object"}),
            json!({"$schema":DRAFT7,"type":"object","dependencies":{"a":["b"]}}),
        ),
        (
            json!({"$schema":DRAFT2020,"type":"object"}),
            json!({"$schema":DRAFT2020,"type":"object","dependentRequired":{"a":["b"]}}),
        ),
    ] {
        let db = &mut Store::default();
        post(db, PATH, body(old));
        fails(db, Method::POST, PATH, body(new), 409);
    }
    let db = &mut Store::default();
    post(db, PATH, body(json!({"$schema":DRAFT7,"type":"integer","maximum":10})));
    post(db, PATH, body(json!({"$schema":DRAFT7,"type":"integer"})));
}

// Karapace test_draft_2019_2020_compatibility.py: test_unsupported_keyword_is_rejected,
// test_unsupported_keyword_allowed_under_none_mode, test_unsupported_keyword_detected_when_nested,
// test_keyword_like_names_and_values_do_not_trip_guard. test_jsonschema.py:
// test_schemaregistry_unsupported_keyword_rejected_under_compat,
// test_schemaregistry_unsupported_keyword_allowed_under_none.
#[test]
fn unsupported_keywords() {
    for (keyword, value) in [
        ("unevaluatedProperties", json!(false)),
        ("unevaluatedItems", json!(false)),
        ("$dynamicRef", json!("#node")),
        ("$dynamicAnchor", json!("node")),
        ("$recursiveRef", json!("#")),
        ("$recursiveAnchor", json!(true)),
        ("$vocabulary", json!({"https://json-schema.org/draft/2020-12/vocab/core":true})),
    ] {
        let db = &mut Store::default();
        let draft = if keyword == "$recursiveAnchor" { DRAFT2019 } else { DRAFT2020 };
        let mut schema = json!({"$schema":draft,"type":"object"});
        post(db, PATH, body(schema.clone()));
        schema[keyword] = value;
        if keyword == "$dynamicRef" {
            fails(db, Method::POST, PATH, body(schema.clone()), 409);
            schema["$dynamicAnchor"] = json!("node");
        }
        let err = request(db, Method::POST, PATH, body(schema.clone())).unwrap_err();
        assert_eq!(err.code, 409, "{keyword}: {err:?}");
        assert!(err.message.contains(keyword));
        fails(db, Method::POST, PATH, body(json!({"properties":{"a":schema}})), 409);
        put(db, "/config/s", json!({"compatibility":"NONE"}));
        post(db, PATH, body(schema));
    }
    let db = &mut Store::default();
    let schema = body(json!({"$schema":DRAFT2020,"type":"object",
        "properties":{"unevaluatedItems":{"type":"string"},"$vocabulary":{"type":"string"},"$ref":{}},
        "$defs":{"unevaluatedProperties":{"type":"string"}},
        "enum":["$dynamicRef","unevaluatedItems"],"const":{"$vocabulary":{"x":true}},
        "default":{"$ref":"example"},"examples":[{"$ref":"example"}]}));
    post(db, PATH, schema.clone());
    assert_eq!(post(db, CHECK, schema)["is_compatible"], true);
}

#[test]
fn open_object_evolution() {
    let db = &mut Store::default();
    let mut schema = json!({"type":"object","properties":{"price":{"type":"number"}}});
    post(db, PATH, body(schema.clone()));
    schema["properties"]["note"] = json!({"type":"string"});
    schema["required"] = json!(["note"]);
    fails(db, Method::POST, PATH, body(schema.clone()), 409);
    schema["required"] = json!([]);
    assert_eq!(post(db, PATH, body(schema.clone()))["id"], 2);
    schema["required"] = json!(["note"]);
    fails(db, Method::POST, PATH, body(schema.clone()), 409);
    schema["properties"]["note"]["default"] = json!("");
    post(db, PATH, body(schema));
}

#[test]
fn diagnostics_and_matching() {
    for (writer, reader, code, message) in [
        (
            json!({"type":"number"}),
            json!({"type":"integer"}),
            "type_narrowed",
            "Writer produces numbers while reader only accepted integers",
        ),
        (
            json!({"type":"integer","maximum":10}),
            json!({"type":"integer","maximum":5}),
            "maximum_decreased",
            "More restrictive assertion maximum from 10 to 5",
        ),
        (
            json!({"type":"string"}),
            json!({"type":"string","minLength":1}),
            "min_length_added",
            "Introduced incompatible assertion minLength with value None",
        ),
        (
            json!({"type":"string","pattern":"a"}),
            json!({"type":"string","pattern":"b"}),
            "pattern_changed",
            "Assertion of pattern changed from a to b",
        ),
        (
            json!({"type":"number","multiple":4}),
            json!({"type":"number","multiple":3}),
            "multiple_changed",
            "3 must be an integer multiple of 4",
        ),
        (
            json!({"type":"number","multipleOf":2}),
            json!({"type":"number","multipleOf":4}),
            "multiple_expanded",
            "Multiple must not increase",
        ),
        (json!({"type":"array"}), json!({"type":"array","uniqueItems":true}), "unique_items_added", "uniqueItems"),
        (
            json!({"enum":["x","y"]}),
            json!({"enum":["y"]}),
            "enum_array_narrowed",
            "some of enum options are no longer valid x",
        ),
        (json!({"allOf":[{}]}), json!({"allOf":[{},{}]}), "product_type_extended", "increased from 1 to 2"),
        (json!({"anyOf":[{},{}]}), json!({"anyOf":[{}]}), "sum_type_narrowed", "reduced from 2 to 1"),
        (json!({"anyOf":[{},{}]}), json!({"oneOf":[{},{}]}), "combined_type_changed", "incompatible subschema change"),
        (
            json!({"anyOf":[{"type":"integer"},{"type":"integer"}]}),
            json!({"anyOf":[{"type":"number"},{"type":"string"}]}),
            "combined_type_subschemas_changed",
            "subschemas are incompatible",
        ),
    ] {
        let db = &mut Store::default();
        post(db, PATH, body(writer));
        let err = request(db, Method::POST, PATH, body(reader)).unwrap_err();
        assert_eq!(err.code, 409);
        assert!(err.message.contains(code) && err.message.contains(message), "{err:?}");
    }
    // Matching integer to number first would strand the number writer.
    let db = &mut Store::default();
    post(db, PATH, body(json!({"anyOf":[{"type":"integer"},{"type":"number"}]})));
    post(db, PATH, body(json!({"anyOf":[{"type":"number"},{"type":"integer"}]})));
}

// Compaction can place the users first. Local names can refer to different
// subjects in the two branches, even when the intermediate text is identical.
#[test]
fn scoped_references_after_replay() {
    let db = &mut Store::default();
    let left = reference(json!({"$ref":"item.json"}), "item.json", "numbers", 1);
    let right = reference(json!({"$ref":"item.json"}), "item.json", "strings", 1);
    let mut root = body(json!({"type":"object","properties":{"n":{"$ref":"left"},"s":{"$ref":"right"}}}));
    root["references"] =
        json!([{"name":"left","subject":"left","version":1},{"name":"right","subject":"right","version":1}]);
    for (subject, id, mut value) in [
        ("s", 5, root.clone()),
        ("left", 3, left),
        ("right", 4, right),
        ("numbers", 1, body(json!({"type":"number"}))),
        ("strings", 2, body(json!({"type":"string"}))),
    ] {
        value["id"] = json!(id);
        db.apply(key("SCHEMA", Some(subject), Some(1)), Some(value.to_string().as_bytes())).unwrap();
    }
    let inline = |n, s| body(json!({"type":"object","properties":{"n":{"type":n},"s":{"type":s}}}));
    assert_eq!(post(db, CHECK, inline("number", "string"))["is_compatible"], true);
    assert_eq!(post(db, CHECK, inline("string", "number"))["is_compatible"], false);
    root["references"].as_array_mut().unwrap().reverse();
    assert_eq!(post(db, "/subjects/s", root.clone())["id"], 5);
    root["references"][0]["name"] = json!("left");
    fails(db, Method::POST, PATH, root, 42201);
}

#[test]
fn tuple_and_object_constraints() {
    for (old, new, kind) in [
        (json!({"type":"array"}), json!({"type":"array","items":{"type":"integer"}}), "schema_added"),
        (json!({"type":"array","items":{"type":"integer"}}), json!({"type":"array"}), "schema_removed"),
        (
            json!({"type":"array","items":[true]}),
            json!({"type":"array","items":[true],"additionalItems":false}),
            "additional_items_removed",
        ),
        (
            json!({"type":"array","items":[true,{"type":"number"}]}),
            json!({"type":"array","items":[true],"additionalItems":false}),
            "item_removed_from_closed_content_model",
        ),
        (
            json!({"type":"array","items":[true,{"type":"number"}]}),
            json!({"type":"array","items":[true],"additionalItems":{"type":"integer"}}),
            "item_removed_not_covered_by_partially_open_content_model",
        ),
        (
            json!({"type":"array","items":[true],"additionalItems":{"type":"number"}}),
            json!({"type":"array","items":[true,{"type":"integer"}]}),
            "item_added_not_covered_by_partially_open_content_model",
        ),
        (json!({"dependencies":{"a":["b"]}}), json!({"dependencies":{"a":["b","c"]}}), "dependency_array_extended"),
        (json!({}), json!({"$schema":DRAFT2019,"dependentSchemas":{"a":{"type":"string"}}}), "dependency_schema_added"),
        (
            json!({"dependencies":{"a":{"type":"number"}}}),
            json!({"$schema":DRAFT2019,"dependentSchemas":{"a":{"type":"integer"}}}),
            "type_narrowed",
        ),
        (
            json!({"properties":{"x":{"type":"number"}}}),
            json!({"patternProperties":{"^y":{"type":"string"}}}),
            "property_removed_from_closed_content_model",
        ),
    ] {
        let db = &mut Store::default();
        post(db, PATH, body(old));
        let err = request(db, Method::POST, PATH, body(new)).unwrap_err();
        assert_eq!(err.code, 409, "{err:?}");
        assert!(err.message.contains(kind), "{err:?}");
    }
}

// Each patternProperties lookup is work. A closed object with many patterns
// and many unmatched properties must hit the comparison limit, not run on.
#[test]
fn pattern_scans_count_toward_the_limit() {
    let db = &mut Store::default();
    let patterns: serde_json::Map<String, Value> = (0..400).map(|i| (format!("^p{i}$"), json!({}))).collect();
    let properties: serde_json::Map<String, Value> = (0..400).map(|i| (format!("q{i}"), json!({}))).collect();
    post(db, PATH, body(json!({"type":"object","patternProperties":patterns,"additionalProperties":false})));
    let reader = json!({"type":"object","properties":properties,"additionalProperties":false});
    let err = request(db, Method::POST, PATH, body(reader)).unwrap_err();
    assert!(err.message.contains("comparison limit exceeded"), "{err:?}");
}

// enum and const narrow a typed schema too: the reader must accept every value the writer can
// produce, whatever the type keyword says.
#[test]
fn enum_and_const_with_type() {
    for (writer, reader, ok) in [
        (json!({"type":"string","enum":["A","B"]}), json!({"type":"string","enum":["A"]}), false),
        (json!({"type":"string","enum":["A"]}), json!({"type":"string","enum":["A","B"]}), true),
        (json!({"type":"string"}), json!({"type":"string","enum":["A"]}), false),
        (json!({"type":"string","enum":["A"]}), json!({"type":"string"}), true),
        (json!({"type":"string","const":"A"}), json!({"type":"string","const":"B"}), false),
        (json!({"type":"string","const":"A"}), json!({"type":"string","enum":["A","B"]}), true),
        (json!({"type":"string","enum":["A","B"]}), json!({"type":"string","const":"A"}), false),
        (json!({"type":"integer","enum":[1,2]}), json!({"type":"number","enum":[1.0,2]}), true),
        (json!({"type":"integer","enum":[1,2]}), json!({"type":"integer","enum":[2]}), false),
        (json!({"type":"array","enum":[[1]]}), json!({"type":"array","enum":[[2]]}), false),
        (json!({"const":"A"}), json!({"const":"B"}), false),
        (
            json!({"type":"object","properties":{"s":{"type":"string","enum":["NEW","PAID","VOID"]}}}),
            json!({"type":"object","properties":{"s":{"type":"string","enum":["NEW","PAID"]}}}),
            false,
        ),
    ] {
        let db = &mut Store::default();
        post(db, PATH, body(writer.clone()));
        let got = request(db, Method::POST, PATH, body(reader.clone()));
        assert_eq!(got.is_ok(), ok, "{writer} -> {reader}: {got:?}");
    }
}

/// Registers each writer, then its reader at BACKWARD; lists the pairs refused.
fn refused(cases: &[(Value, Value)]) -> Vec<String> {
    let mut failed = vec![];
    for (writer, reader) in cases {
        let db = &mut Store::default();
        post(db, PATH, body(writer.clone()));
        if let Err(e) = request(db, Method::POST, PATH, body(reader.clone())) {
            failed.push(format!("{writer} -> {reader}: {}", e.message));
        }
    }
    failed
}

// J6: draft-4 boolean exclusiveMaximum true -> false loosens; multipleOf 0.3 -> 0.1 loosens
// though 0.3 % 0.1 is not 0 in floats.
#[test]
fn loosened_number_assertions() {
    let draft4 = "http://json-schema.org/draft-04/schema#";
    let failed = refused(&[
        (
            json!({"$schema":draft4,"type":"number","maximum":5,"exclusiveMaximum":true}),
            json!({"$schema":draft4,"type":"number","maximum":5,"exclusiveMaximum":false}),
        ),
        (json!({"type":"number","multipleOf":0.3}), json!({"type":"number","multipleOf":0.1})),
        (json!({"type":"number","multipleOf":0.3}), json!({"type":"number","multipleOf":0.2})),
    ]);
    assert_eq!(failed.len(), 1, "{failed:#?}");
    assert!(failed[0].contains("0.2"), "0.3 is not a multiple of 0.2: {failed:#?}");
}

// J9: a newly required property whose default lives behind its $ref has a default (Karapace
// inlines references first).
#[test]
fn required_property_default_behind_a_reference() {
    let db = &mut Store::default();
    post(db, PATH, body(json!({"type":"object","properties":{"a":{"type":"string"}}})));
    let reader = json!({
        "type":"object",
        "properties":{"a":{"$ref":"#/$defs/A"}},
        "required":["a"],
        "$defs":{"A":{"type":"string","default":"x"}}
    });
    let got = request(db, Method::POST, PATH, body(reader));
    assert!(got.is_ok(), "{got:?}");
}
