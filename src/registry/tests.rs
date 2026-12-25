// SPDX-License-Identifier: AGPL-3.0-only
// Copyright (c) 2026 Cubiconix Technologies Private Limited

//! Behavior from Karapace tests/integration/test_schema.py, test_schema_compatibility.py
//! and test_schema_registry_mode.py. Apply the exact planned Kafka bytes to the next read.

mod json;

use hyper::Method;
use serde_json::{Value, json};

use super::{
    Error, Result,
    api::Request,
    avro::Avro,
    store::{Document, Store, key},
};

fn request(db: &mut Store, method: Method, path: &str, body: Value) -> Result<Value> {
    let plan = Request::new(method, &path.parse().unwrap(), &serde_json::to_vec(&body).unwrap())?.plan(db)?;
    for change in plan.changes {
        db.apply(change.key, change.value.as_deref())?;
    }
    Ok(serde_json::from_str(&plan.body).unwrap())
}

fn get(db: &mut Store, path: &str) -> Value {
    request(db, Method::GET, path, Value::Null).unwrap()
}

fn post(db: &mut Store, path: &str, body: Value) -> Value {
    request(db, Method::POST, path, body).unwrap()
}

fn put(db: &mut Store, path: &str, body: Value) {
    request(db, Method::PUT, path, body).unwrap();
}

fn delete(db: &mut Store, path: &str) -> Value {
    request(db, Method::DELETE, path, Value::Null).unwrap()
}

fn fails(db: &mut Store, method: Method, path: &str, body: Value, code: u16) {
    let error = request(db, method, path, body).unwrap_err();
    assert_eq!(error.code, code, "{path}: {}", error.message);
    assert_eq!(error.response().status(), if code >= 10000 { code / 100 } else { code });
}

fn schema(value: Value) -> Value {
    json!({"schema":value.to_string()})
}

#[test]
fn replay_records_and_tombstones() {
    let db = &mut Store::default();
    for n in [7, 2, 5] {
        let v = json!({"subject":"a","version":n,"id":n,"schema":"\"int\""});
        db.apply(key("SCHEMA", Some("a"), Some(n)), Some(v.to_string().as_bytes())).unwrap();
    }
    assert_eq!(get(db, "/subjects/a/versions"), json!([2, 5, 7]));
    db.apply(key("CONFIG", None, None), Some(br#"{"compatibilityLevel":"FULL"}"#)).unwrap();
    db.apply(key("CONFIG", Some("a"), None), Some(br#"{"compatibilityLevel":"NONE"}"#)).unwrap();
    db.apply(key("MODE", Some("a"), None), Some(br#"{"mode":"READONLY"}"#)).unwrap();
    db.apply(key("NOOP", None, None), None).unwrap();
    db.replay(8, Some(key("FUTURE", None, None)), Some(b"{}"));
    db.replay(9, Some(key("MODE", Some("a"), None)), Some(br#"{"mode":false}"#));
    db.replay(10, Some(key("CONFIG", Some("a"), None)), Some(b"{}"));
    assert_eq!(db.mode("a"), "READONLY");
    assert_eq!(db.level("a"), "NONE");
    db.apply(key("CONFIG", Some("a"), None), None).unwrap();
    db.apply(key("MODE", Some("a"), None), None).unwrap();
    assert_eq!(db.mode("a"), "READWRITE");
    assert_eq!(db.level("a"), "FULL");
    db.apply(key("DELETE_SUBJECT", Some("a"), None), Some(br#"{"subject":"a","version":5}"#)).unwrap();
    assert_eq!(get(db, "/subjects/a/versions"), json!([7]));
    db.apply(key("SCHEMA", Some("a"), Some(7)), None).unwrap();
    assert_eq!(get(db, "/subjects/a/versions?deleted=true"), json!([2, 5]));
    assert_eq!(get(db, "/subjects"), json!([]));
    assert_eq!(db.max_id, 7);
    assert!(!db.ids.contains_key(&7));
    assert_eq!(db.apply(key("SCHEMA", Some("a"), Some(1)), Some(b"{}")).unwrap_err().code, 50001);
    assert_eq!(Error::timeout().code, 50002);
    assert_eq!(Error::timeout().response().status(), 500);
}

#[test]
fn encoded_subjects_and_deletion_errors() {
    let db = &mut Store::default();
    let s = "a/+%ह";
    let k = key("SCHEMA", Some(s), Some(1));
    assert_eq!(k, r#"{"keytype":"SCHEMA","subject":"a/+%ह","version":1,"magic":1}"#);
    db.apply(k, Some(br#"{"id":31,"schema":"\"int\""}"#)).unwrap();
    let p = "/subjects/a%2F+%25%E0%A4%B9";
    let v = format!("{p}/versions/1");
    assert_eq!(get(db, "/subjects?subjectPrefix=a%2F%2B"), json!([s]));
    assert_eq!(get(db, &v)["subject"], s);
    assert_eq!(get(db, "/schemas/ids/31/subjects"), json!([s]));
    assert_eq!(get(db, "/schemas/ids/31/versions"), json!([{"subject":s,"version":1}]));
    fails(db, Method::GET, "/schemas/ids/98", Value::Null, 40403);
    fails(db, Method::GET, "/subjects/none/versions", Value::Null, 40401);
    fails(db, Method::GET, &format!("{p}/versions/0"), Value::Null, 42202);
    fails(db, Method::GET, &format!("{p}/versions/2"), Value::Null, 40402);
    fails(db, Method::DELETE, &format!("{p}?permanent"), Value::Null, 40405);
    fails(db, Method::DELETE, &format!("{v}?permanent"), Value::Null, 40407);
    assert_eq!(delete(db, &v), 1);
    fails(db, Method::DELETE, &v, Value::Null, 40406);
    fails(db, Method::DELETE, p, Value::Null, 40404);
    assert_eq!(delete(db, &format!("{p}?permanent=true")), json!([1]));
    assert!(db.subjects.is_empty());
    assert_eq!(db.max_id, 31);
}

/// R1, Karapace mode.py `mode_delete_subject`: DELETE /mode/{subject} removes the subject's
/// override and answers the global mode; 40401 when there is none.
#[test]
fn delete_subject_mode() {
    let db = &mut Store::default();
    fails(db, Method::DELETE, "/mode/a", Value::Null, 40401);
    put(db, "/mode", json!({"mode":"READONLY"}));
    put(db, "/mode/a", json!({"mode":"READWRITE"}));
    assert_eq!(delete(db, "/mode/a"), json!({"mode":"READONLY"}));
    fails(db, Method::GET, "/mode/a", Value::Null, 40401); // nothing left of subject a
    assert_eq!(db.mode("a"), "READONLY");
    fails(db, Method::DELETE, "/mode/a", Value::Null, 40401);
}

#[test]
fn settings_and_readonly() {
    let db = &mut Store::default();
    assert_eq!(get(db, "/mode")["mode"], "READWRITE");
    assert_eq!(get(db, "/config")["compatibilityLevel"], "BACKWARD");
    fails(db, Method::PUT, "/config", json!({"compatibility":"ANY"}), 42203);
    fails(db, Method::PUT, "/mode", json!({"mode":"UNKNOWN"}), 42204);
    put(db, "/config/a", json!({"compatibility":"NONE"}));
    fails(db, Method::GET, "/mode/a", Value::Null, 40409);
    put(db, "/mode/a", json!({"mode":"READWRITE"}));
    delete(db, "/config/a");
    fails(db, Method::GET, "/config/a", Value::Null, 40408);
    assert_eq!(get(db, "/config/a?defaultToGlobal=true")["compatibilityLevel"], "BACKWARD");
    put(db, "/mode", json!({"mode":"READONLY"}));
    fails(db, Method::POST, "/subjects/b/versions", schema(json!("int")), 42205);
    fails(db, Method::DELETE, "/subjects/b", Value::Null, 42205);
    fails(db, Method::PUT, "/config", json!({"compatibility":"FULL"}), 42205);
    put(db, "/mode", json!({"mode":"READWRITE"}));
    for kind in ["UNKNOWN", "PROTOBUF"] {
        fails(db, Method::POST, "/subjects/a/versions", json!({"schemaType":kind,"schema":"{}"}), 42201);
    }
}

#[test]
fn full_schema_identity_for_registration_and_lookup() {
    for query in ["", "?normalize=true"] {
        let db = &mut Store::default();
        let p = &format!("/subjects/a/versions{query}");
        let lookup = &format!("/subjects/a{query}");
        let mut r = record(json!("int"));
        r["doc"] = json!("first");
        let original = schema(r.clone());
        let reordered = json!({"schema":r#"{ "type":"record", "name":"R", "fields":[{"type":"int", "name":"x"}], "doc":"first" }"#});
        assert_eq!(post(db, p, original.clone())["id"], 1);
        assert_eq!(post(db, p, reordered.clone())["id"], 1);
        assert_eq!(post(db, lookup, reordered.clone())["version"], 1);
        assert_eq!(post(db, "/subjects/b/versions", reordered)["id"], 1);

        r["fields"][0]["default"] = json!(0);
        let defaulted = schema(r.clone());
        fails(db, Method::POST, lookup, defaulted.clone(), 40403);
        assert_eq!(post(db, p, defaulted.clone())["id"], 2);
        r["doc"] = json!("second");
        let documented = schema(r);
        fails(db, Method::POST, lookup, documented.clone(), 40403);
        assert_eq!(post(db, p, documented.clone())["id"], 3);
        assert_eq!(get(db, "/subjects/a/versions"), json!([1, 2, 3]));
        for (version, body) in [(1, original), (2, defaulted), (3, documented)] {
            let found = post(db, lookup, body.clone());
            assert_eq!(found["version"], version);
            assert_eq!(found["id"], version);
            assert_eq!(
                serde_json::from_str::<Value>(found["schema"].as_str().unwrap()).unwrap().to_string(),
                body["schema"]
            );
        }
    }
}

#[test]
fn allocation_lookup_and_normalize() {
    let db = &mut Store::default();
    let orig = json!({"schema":" \"int\" "});
    let int = schema(json!("int"));
    let p = "/subjects/a/versions";
    assert_eq!(post(db, p, int.clone()), json!({"id":1}));
    assert_eq!(post(db, "/subjects/b/versions?normalize=true", orig)["id"], 1);
    assert_eq!(get(db, "/subjects/b/versions/latest")["schema"], int["schema"]);
    assert_eq!(delete(db, "/subjects/a"), json!([1]));
    assert_eq!(post(db, "/subjects/a?deleted", int.clone())["version"], 1);
    assert_eq!(post(db, p, int.clone())["id"], 1);
    assert_eq!(get(db, p), json!([2]));
    assert_eq!(post(db, "/subjects/a", int)["version"], 2);
    delete(db, "/subjects/a");
    delete(db, "/subjects/a?permanent");
    assert_eq!(post(db, p, schema(json!("long")))["id"], 2);
    assert_eq!(get(db, p), json!([1]));
    assert_eq!(get(db, "/schemas/ids/1/subjects"), json!(["b"]));
}

#[test]
fn import_roundtrip_and_collisions() {
    let db = &mut Store::default();
    let p = "/subjects/a/versions";
    let imported = json!({"schema":"\"int\"","version":5,"id":100});
    fails(db, Method::POST, p, imported.clone(), 42205);
    put(db, "/mode/a", json!({"mode":"IMPORT"}));
    fails(db, Method::POST, p, schema(json!("int")), 42205);
    for _ in 0..2 {
        assert_eq!(post(db, p, imported.clone())["id"], 100);
    }
    post(db, p, json!({"schema":"\"string\"","version":2,"id":42}));
    fails(db, Method::POST, p, json!({"schema":"\"float\"","version":2,"id":41}), 40901);
    fails(db, Method::POST, p, json!({"schema":"\"float\"","version":4,"id":100}), 40901);
    assert_eq!(get(db, p), json!([2, 5]));
    delete(db, "/subjects/a/versions/latest");
    post(db, p, imported);
    put(db, "/mode/a", json!({"mode":"READWRITE"}));
    assert_eq!(post(db, p, schema(json!("long")))["id"], 101);
    assert_eq!(get(db, p), json!([2, 5, 6]));
    for path in ["/mode", "/mode/a"] {
        fails(db, Method::PUT, path, json!({"mode":"IMPORT"}), 40901);
    }
}

#[test]
fn references_follow_versions_and_block_deletion() {
    let db = &mut Store::default();
    let mut child = schema(json!({"name":"Child","type":"record","fields":[{"name":"p","type":"a.Parent"}]}));
    child["references"] = json!([{"name":"a.Parent","subject":"p","version":-1}]);
    fails(db, Method::POST, "/subjects/c/versions", child.clone(), 42201);
    for t in ["int", "long"] {
        let parent = schema(json!({"type":"record","namespace":"a","name":"Parent","fields":[{"name":"x","type":t}]}));
        post(db, "/subjects/p/versions", parent);
        post(db, "/subjects/c/versions", child.clone());
    }
    assert_eq!(get(db, "/subjects/c/versions"), json!([1, 2]));
    assert_eq!(get(db, "/subjects/p/versions/1/referencedby"), json!([2]));
    assert_eq!(get(db, "/subjects/c/versions/1")["references"][0]["version"], 1);
    for p in ["/subjects/p", "/subjects/p/versions/1"] {
        fails(db, Method::DELETE, p, Value::Null, 42206);
    }
    delete(db, "/subjects/c");
    assert_eq!(delete(db, "/subjects/p"), json!([1, 2]));
}

fn record(field: Value) -> Value {
    json!({"name":"R","type":"record","fields":[{"name":"x","type":field}]})
}

// Karapace test_schema.py: test_union_to_union, test_record_nested_schema_compatibility,
// test_enum_schema, test_fixed_schema, test_primitive_schema and test_union_comparing_to_other_types.
#[test]
fn karapace_avro_resolution() {
    let parse = |v| {
        let doc: Document = serde_json::from_value(schema(v)).unwrap();
        Avro::parse(&doc, &Store::default(), false).unwrap()
    };
    let enum_a = json!({"type":"enum","name":"Suit","symbols":["A"]});
    let enum_b = json!({"type":"enum","name":"Suit","symbols":["A","B"]});
    let fixed = json!({"type":"fixed","name":"Digest","size":16});
    let array = json!({"type":"array","items":"string"});
    let added = json!({"name":"R","type":"record","fields":[{"name":"x","type":"int"},{"name":"y","type":"string"}]});
    let mut optional = added.clone();
    optional["fields"][1]["default"] = json!("");
    let nested = |t| json!([{"type":"array","items":t}]);
    for (old, new, backward, forward) in [
        (json!("int"), json!("long"), true, false),
        (json!("string"), json!("bytes"), true, true),
        (json!("string"), json!("int"), false, false),
        (json!(["int", "string"]), json!(["null", "string"]), false, false),
        (json!(["string", "int"]), json!(["int", "string", "null"]), true, false),
        (json!([array, "string"]), json!("string"), false, true),
        (array.clone(), json!([array, "string"]), true, false),
        (json!({"type":"map","values":"int"}), json!({"type":"map","values":"long"}), true, false),
        (json!({"type":"array","items":"int"}), json!({"type":"array","items":"long"}), true, false),
        (enum_a.clone(), enum_b, true, false),
        (enum_a, json!({"type":"enum","name":"Other","symbols":["A"]}), false, false),
        (fixed.clone(), json!({"type":"fixed","name":"Digest","size":32}), false, false),
        (fixed, json!({"type":"fixed","name":"Other","size":16}), false, false),
        (record(json!("int")), added, false, true),
        (nested(record(json!("int"))), nested(optional), true, true),
    ] {
        for wrap in [false, true] {
            let wrap_schema = |v: &Value| {
                if wrap {
                    json!({"name":"Outer","type":"record","fields":[{"name":"inner","type":v}]})
                } else {
                    v.clone()
                }
            };
            let (a, b) = (parse(wrap_schema(&old)), parse(wrap_schema(&new)));
            for (level, expected) in [("BACKWARD", backward), ("FORWARD", forward), ("FULL", backward && forward)] {
                assert_eq!(b.check(&a, level).is_ok(), expected, "{level} {old} -> {new}, nested {wrap}");
            }
        }
    }
}

// Karapace test_schema_compatibility.py cases 0..7 and test_schema.py test_transitive_compatibility.
#[test]
fn transitive_and_deleted_versions() {
    let db = &mut Store::default();
    let p = "/subjects/a/versions";
    let check = "/compatibility/subjects/a/versions";
    let int = schema(record(json!("int")));
    fails(db, Method::POST, &format!("{check}/latest"), int.clone(), 40401);
    fails(db, Method::POST, p, json!({"schema":"broken"}), 42201);
    put(db, "/config", json!({"compatibility":"NONE"}));
    for t in ["string", "double", "long"] {
        post(db, p, schema(record(json!(t))));
    }
    delete(db, "/subjects/a/versions/latest");
    for level in ["BACKWARD", "BACKWARD_TRANSITIVE", "FORWARD", "FORWARD_TRANSITIVE", "FULL", "FULL_TRANSITIVE"] {
        put(db, "/config", json!({"compatibility":level}));
        let transitive = level.ends_with("_TRANSITIVE");
        let ok = level == "FORWARD";
        let result = post(db, &format!("{check}?verbose=true"), int.clone());
        assert_eq!(result["is_compatible"], ok, "{level}");
        assert_eq!(
            post(db, &format!("{check}/latest"), int.clone()),
            json!({"is_compatible":level.starts_with("FORWARD")})
        );
        if !ok {
            assert!(result["messages"][0].as_str().unwrap().contains(if transitive {
                "version 1"
            } else {
                "version 2"
            }));
            fails(db, Method::POST, p, int.clone(), 409);
        }
        assert_eq!(post(db, &format!("{check}/2"), int.clone())["is_compatible"], level.starts_with("FORWARD"));
    }
    assert_eq!(post(db, check, schema(record(json!("double"))))["is_compatible"], false);
}

// Karapace test_schema.py test_type_compatibility. Check promotions in record
// fields in both directions, including the symmetric bytes/string conversion.
#[test]
fn primitive_field_promotions() {
    let types = ["int", "long", "float", "double", "boolean", "string", "bytes", "null"];
    let schemas = types.map(|name| {
        let doc: Document = serde_json::from_value(schema(record(json!(name)))).unwrap();
        Avro::parse(&doc, &Store::default(), false).unwrap()
    });
    for (i, old) in schemas.iter().enumerate() {
        for (j, new) in schemas.iter().enumerate() {
            let same = i == j || matches!((i, j), (5, 6) | (6, 5));
            let backward = same || (i < j && j < 4);
            let forward = same || (j < i && i < 4);
            for (level, expected) in [("BACKWARD", backward), ("FORWARD", forward), ("FULL", same)] {
                assert_eq!(new.check(old, level).is_ok(), expected, "{level} {} -> {}", types[i], types[j]);
            }
        }
    }
}

#[test]
fn migrated_key_order_and_high_id_survive_compaction() {
    let db = &mut Store::default();
    let old = bytes::Bytes::from_static(br#"{"version":3,"magic":0,"keytype":"SCHEMA","subject":"s"}"#);
    db.apply(old.clone(), Some(br#"{"id":77,"schema":"\"int\"","references":null,"schemaType":null}"#)).unwrap();
    delete(db, "/subjects/s/versions/3");
    assert_eq!(db.subjects["s"][&3].key, old);
    let plan =
        Request::new(Method::DELETE, &"/subjects/s?permanent=true".parse().unwrap(), b"").unwrap().plan(db).unwrap();
    assert!(plan.changes.iter().any(|c| c.key == old && c.value.is_none()));
    // A cleaner can remove both the original SCHEMA and its tombstone.
    let mut fresh = Store::default();
    for c in plan.changes.into_iter().filter(|c| c.value.is_some()) {
        fresh.apply(c.key, c.value.as_deref()).unwrap();
    }
    assert_eq!(fresh.max_id, 77);
    assert!(fresh.ids.is_empty());
}

fn broker(dir: &std::path::Path) -> crate::server::Broker {
    crate::server::Broker {
        store: crate::data::Store::open(dir).unwrap(),
        groups: crate::group::Coordinator::open(dir).unwrap(),
        txn: crate::txn::Coordinator::open(dir).unwrap(),
        node_id: 0,
        host: "localhost".into(),
        port: 0,
        listeners: vec![],
        default_partitions: 1,
        cluster: None,
    }
}

#[tokio::test]
async fn replay_skips_bad_records_and_serves_requests() {
    let dir = std::env::temp_dir().join(format!("vayu-registry-{}", uuid::Uuid::new_v4()));
    {
        let b = broker(&dir);
        let mut replica = super::initialize(&b).await.unwrap();
        let version = |n| key("SCHEMA", Some("a"), Some(n));
        let records = [
            (version(1), r#"{"id":1,"schema":"\"int\""}"#),
            ("garbage".into(), "{}"),
            (version(1), "garbage"),
            (version(2), r#"{"schema":"\"int\""}"#),
            (version(2), r#"{"id":"99","schema":"\"int\""}"#),
            (key("SCHEMA", Some("a"), None), r#"{"id":99,"schema":"\"int\""}"#),
            (version(-1), r#"{"id":99,"schema":"\"int\""}"#),
            (version(2), r#"{"id":99,"version":-1,"schema":"\"int\""}"#),
            (version(2), r#"{"id":99,"schema":false}"#),
            (version(2), r#"{"id":99,"schema":"bad json"}"#),
            (version(1), r#"{"id":99,"deleted":"false","schema":"\"int\""}"#),
            (version(3), r#"{"id":2,"schema":"\"long\""}"#),
        ];
        let end = records.len() as i64;
        let batch = crate::client::encode_batch(
            records.into_iter().map(|(k, v)| (Some(k), Some(v.into()))),
            crate::client::now_ms(),
        )
        .unwrap();
        let target = (super::TOPIC, 0, Some(replica.id));
        assert_eq!(crate::schedule::compare_append(&b, target, 0, &batch, None).await.unwrap(), 0);
        let path = "/subjects/a/versions".parse().unwrap();
        let read = Request::new(Method::GET, &path, b"").unwrap();
        assert_eq!(replica.execute(&b, &read).await.unwrap(), "[1,3]");
        assert_eq!(replica.next, end);
        assert_eq!(replica.db.ids.keys().copied().collect::<Vec<_>>(), [1, 2]);
        let write = Request::new(Method::POST, &path, br#"{"schema":"\"double\""}"#).unwrap();
        assert_eq!(replica.execute(&b, &write).await.unwrap(), r#"{"id":3}"#);
        assert_eq!(replica.execute(&b, &read).await.unwrap(), "[1,3,4]");
    }
    std::fs::remove_dir_all(dir).unwrap();
}

// schedule.rs recovery fence, with two registry views racing on one log.
#[tokio::test]
async fn stale_writer_replans_and_restart_replays_the_committed_prefix() {
    let dir = std::env::temp_dir().join(format!("vayu-registry-{}", uuid::Uuid::new_v4()));
    let register = |path: &str, t: &str| {
        Request::new(Method::POST, &path.parse().unwrap(), schema(json!(t)).to_string().as_bytes()).unwrap()
    };
    {
        let b = broker(&dir);
        let mut first = super::initialize(&b).await.unwrap();
        let mut second = super::initialize(&b).await.unwrap();
        let a = register("/subjects/a/versions", "int");
        let b_request = register("/subjects/b/versions", "long");
        let stale = b_request.plan(&second.db).unwrap();
        let batch = crate::client::encode_batch(
            stale.changes.into_iter().map(|c| (Some(c.key), c.value)),
            crate::client::now_ms(),
        )
        .unwrap();
        assert_eq!(first.execute(&b, &a).await.unwrap(), r#"{"id":1}"#);
        let target = (super::TOPIC, 0, Some(second.id));
        assert_eq!(crate::schedule::compare_append(&b, target, second.next, &batch, None).await.unwrap(), 74);
        assert_eq!(second.execute(&b, &b_request).await.unwrap(), r#"{"id":2}"#);
        first.catch_up(&b).await.unwrap();
        assert_eq!(first.next, 2);
        assert_eq!(first.db.ids, second.db.ids);
    }
    {
        let b = broker(&dir);
        let replica = super::initialize(&b).await.unwrap();
        assert_eq!(replica.next, 2);
        assert_eq!(replica.db.version("b", "latest", false).unwrap().1.id, 2);
    }
    std::fs::remove_dir_all(dir).unwrap();
}

fn protobuf(source: &str) -> Value {
    json!({"schemaType":"PROTOBUF","schema":source})
}

// Karapace tests/integration/test_schema_protobuf.py: test_protobuf_binary_serialized,
// test_protobuf_schema_with_blank_documentation_lines, test_protobuf_customer_update,
// test_protobuf_schema_normalization, test_protobuf_update_ordering.
#[test]
fn protobuf_text_and_descriptor_identity() {
    use base64::{Engine, engine::general_purpose::STANDARD};
    use prost_reflect::prost::Message;
    let db = &mut Store::default();
    assert_eq!(get(db, "/schemas/types"), json!(["JSON", "AVRO", "PROTOBUF"]));
    let path = "/subjects/key/versions";
    let binary = concat!(
        "Cg5tZXNzYWdlcy5wcm90byIRCgNLZXkSCgoCaWQYASABKAUiMQoDRG9nEgwKBG5hbW",
        "UYASABKAkSDgoGd2VpZ2h0GAIgASgFEgwKBHRveXMYBCADKAliBnByb3RvMw=="
    );
    let source = "syntax = \"proto3\";\n\nmessage Key {\n  int32 id = 1;\n}\nmessage Dog {\n  string name = 1;\n  int32 weight = 2;\n  repeated string toys = 4;\n}\n";
    assert_eq!(post(db, path, protobuf(binary))["id"], 1);
    assert_eq!(get(db, "/schemas/ids/1"), protobuf(source));
    let commented = format!("// Dog\n//\n// Key\n{}", source.replace(" = ", "="));
    assert_eq!(post(db, path, protobuf(&commented))["id"], 1);
    assert_eq!(post(db, "/subjects/text/versions", protobuf(&commented))["id"], 1);
    assert_eq!(get(db, "/subjects/text/versions/1")["schema"], commented);
    assert_eq!(post(db, "/subjects/text", protobuf(binary))["version"], 1);
    for result in [
        get(db, "/schemas/ids/1?format=serialized"),
        get(db, "/subjects/key/versions/latest?format=serialized"),
        post(db, "/subjects/key?format=serialized", protobuf(source)),
    ] {
        assert_eq!(result["schema"], binary);
        assert!(result.get("vayuProtobuf").is_none());
    }
    let text = get(db, "/subjects/text/versions/latest?format=serialized");
    let bytes = STANDARD.decode(text["schema"].as_str().unwrap()).unwrap();
    let descriptor = prost_types::FileDescriptorProto::decode(bytes.as_slice()).unwrap();
    assert_eq!(descriptor.message_type[1].name(), "Dog");
    assert!(descriptor.source_code_info.is_none());
    assert_eq!(post(db, path, protobuf(text["schema"].as_str().unwrap()))["id"], 1);
    let evolved = protobuf(&source.replace("toys = 4;", "toys = 4; string id = 5;"));
    assert_eq!(post(db, path, evolved.clone())["id"], 2);
    assert_eq!(post(db, path, protobuf(source))["id"], 1);
    assert_eq!(post(db, "/subjects/key", evolved)["version"], 2);
    delete(db, "/subjects/key/versions/1");
    assert_eq!(get(db, "/schemas/ids/1?format=serialized")["schema"], binary);
    post(db, "/subjects/av/versions", schema(json!("int")));
    assert_eq!(get(db, "/schemas/ids/3?format=serialized"), schema(json!("int")));
    fails(db, Method::POST, path, schema(json!("int")), 409);
}

// Karapace test_registering_normalized_schema, test_normalized_schema_idempotence_produce_and_fetch.
#[test]
fn protobuf_normalization_and_validation() {
    let db = &mut Store::default();
    let path = "/subjects/p/versions";
    let source = r#"syntax = "proto3"; package example;
        import "google/protobuf/timestamp.proto";
        option java_package = "com.example";
        option java_multiple_files = true;
        message Foo { message Nested {} .example.Foo.Nested value = 2;
          .google.protobuf.Timestamp created = 1; map<string,int32> counts = 3; }
    "#;
    let normalized = "/subjects/p/versions?normalize=true";
    let body = protobuf(source);
    assert_eq!(post(db, normalized, body.clone())["id"], 1);
    let stored = get(db, "/subjects/p/versions/latest")["schema"].as_str().unwrap().to_string();
    assert!(stored.find("option java_multiple_files").unwrap() < stored.find("option java_package").unwrap());
    assert!(stored.contains("Foo.Nested value = 2;"));
    assert!(stored.contains("google.protobuf.Timestamp created = 1;"));
    assert!(stored.contains("map<string, int32> counts = 3;"));
    assert_eq!(post(db, "/subjects/p?normalize=true", body)["version"], 1);
    assert_eq!(post(db, normalized, protobuf(&stored))["id"], 1);
    let binary = get(db, "/schemas/ids/1?format=serialized");
    assert_eq!(post(db, normalized, binary)["id"], 1);
    // test_protobuf_missing_google_import, test_references (invalid schema, missing reference).
    for invalid in [
        "syntax=\"proto3\"; message Bad {",
        "syntax=\"proto3\"; message M {google.type.PostalAddress x = 1;}",
        "syntax=\"proto3\"; import \"missing.proto\"; message M {}",
        "edition = \"2023\"; message M {}",
        "!!!",
        "AA==",
        "",
    ] {
        fails(db, Method::POST, path, protobuf(invalid), 42201);
    }
    let error = request(db, Method::POST, path, protobuf("syntax=\"proto3\"; message M { Missing x=1; }")).unwrap_err();
    assert!(error.message.contains("Missing"), "{}", error.message);
}

// Karapace test_protobuf_schema_references, test_protobuf_schema_jjaakola_one,
// test_protobuf_schema_verifier, test_references, test_reference_update_creates_new_schema_version,
// test_protobuf_error. A diamond importing a nested type, with the same file
// name on both edges. Subject names are independent of import paths.
#[test]
fn protobuf_reference_graph() {
    let db = &mut Store::default();
    let p = "/subjects/root/versions";
    let leaf = |ty: &str| {
        protobuf(&format!(
            "syntax=\"proto3\"; package shop; message Other {{}} message Item {{message Inner {{{ty} id=1;}}}}"
        ))
    };
    let branch = |name: &str, n: i32| {
        json!({"schemaType":"PROTOBUF",
        "schema":format!("syntax=\"proto3\"; import \"types/item.proto\"; message {name} {{ shop.Item.Inner item=1; }}"),
        "references":[{"subject":"items","name":"types/item.proto","version":n}]})
    };
    let root = |n: i32| {
        json!({"schemaType":"PROTOBUF",
        "schema":"syntax=\"proto3\"; import \"left.proto\"; import \"right.proto\"; message Root { Left l=1; Right r=2; }",
        "references":[{"subject":"right","name":"right.proto","version":n},{"subject":"left","name":"left.proto","version":n}]})
    };
    fails(db, Method::POST, p, root(1), 42201);
    fails(db, Method::POST, "/subjects/left/versions", branch("Left", 1), 42201);
    for s in ["items", "left", "right"] {
        put(db, &format!("/config/{s}"), json!({"compatibility":"NONE"}));
    }
    for (n, ty) in [(1, "string"), (2, "bytes"), (3, "int32")] {
        post(db, "/subjects/items/versions", leaf(ty));
        for name in ["Left", "Right"] {
            let path = format!("/subjects/{}/versions", name.to_lowercase());
            post(db, &path, branch(name, -1));
        }
        if n == 3 {
            fails(db, Method::POST, p, root(n), 409);
            let detail = post(db, "/compatibility/subjects/root/versions?verbose=true", root(n));
            assert!(detail["messages"][0].as_str().unwrap().contains("FIELD_KIND_ALTER"));
        } else {
            let result = post(db, p, root(-1));
            assert_eq!(post(db, "/subjects/root", root(n))["id"], result["id"]);
            assert_eq!(get(db, "/subjects/root/versions/latest")["references"][0]["version"], n);
        }
    }
    assert_eq!(get(db, p), json!([1, 2]));
    assert_eq!(get(db, "/subjects/items/versions/1/referencedby"), json!([2, 3]));
    for path in ["/subjects/items", "/subjects/items/versions/1", "/subjects/left/versions/2"] {
        fails(db, Method::DELETE, path, Value::Null, 42206);
    }
    let mut conflict = root(1);
    conflict["references"][0]["version"] = json!(2);
    fails(db, Method::POST, p, conflict, 42201);
    let mut no_import = root(1);
    no_import["references"].as_array_mut().unwrap().pop();
    fails(db, Method::POST, p, no_import, 42201);
    assert_eq!(post(db, p, protobuf("syntax=\"proto3\"; message Root {}"))["id"], 12);
    delete(db, "/subjects/root");
    for path in ["/subjects/left", "/subjects/right", "/subjects/items"] {
        delete(db, path);
    }
}

#[test]
fn protobuf_levels_and_live_versions() {
    let db = &mut Store::default();
    let path = "/subjects/p/versions";
    let check = "/compatibility/subjects/p/versions";
    put(db, "/config", json!({"compatibility":"NONE"}));
    for types in ["message First {}", "message Second {}", "message Deleted {}"] {
        post(db, path, protobuf(types));
    }
    delete(db, "/subjects/p/versions/3");
    for (candidate, backward, forward) in [
        ("message Second {} message Extra {}", true, false),
        ("message Second {optional int32 n=2;}", true, true),
        ("enum E { A=0; }", false, true),
    ] {
        for level in ["BACKWARD", "FORWARD", "FULL", "BACKWARD_TRANSITIVE", "FORWARD_TRANSITIVE", "FULL_TRANSITIVE"] {
            put(db, "/config", json!({"compatibility":level}));
            let latest = if level.starts_with("BACKWARD") {
                backward
            } else if level.starts_with("FORWARD") {
                forward
            } else {
                backward && forward
            };
            let all = if level.ends_with("_TRANSITIVE") {
                level.starts_with("FORWARD") && candidate.starts_with("enum")
            } else {
                latest
            };
            assert_eq!(post(db, &format!("{check}/latest"), protobuf(candidate))["is_compatible"], latest, "{level}");
            assert_eq!(post(db, check, protobuf(candidate))["is_compatible"], all, "{level}");
        }
    }
    let both = protobuf("message First {} message Second {}");
    put(db, "/config", json!({"compatibility":"BACKWARD_TRANSITIVE"}));
    assert_eq!(post(db, check, both.clone())["is_compatible"], true);
    post(db, path, both);
}

// Karapace test_protobuf_schema_verifier: the option definition lives in
// another subject. Replay the importer first, as after Kafka compaction.
#[test]
fn protobuf_imported_options_after_replay() {
    let db = &mut Store::default();
    let definition = protobuf(
        r#"syntax="proto2"; package annotations; import "google/protobuf/descriptor.proto";
        extend google.protobuf.FieldOptions {optional string label=51000;}"#,
    );
    let source = json!({"schemaType":"PROTOBUF","references":[{"name":"tags.proto","subject":"tags","version":1}],
        "schema":r#"syntax="proto3"; import "tags.proto";
        message M { string value=1 [(annotations.label)="ok"]; }"#});
    let plan = |db: &Store, path: &str, body: &Value| {
        Request::new(Method::POST, &path.parse().unwrap(), &serde_json::to_vec(body).unwrap())
            .unwrap()
            .plan(db)
            .unwrap()
            .changes
            .pop()
            .unwrap()
    };
    let dep = plan(db, "/subjects/tags/versions", &definition);
    db.apply(dep.key.clone(), dep.value.as_deref()).unwrap();
    let root = plan(db, "/subjects/main/versions", &source);
    let fresh = &mut Store::default();
    for change in [root, dep] {
        fresh.apply(change.key, change.value.as_deref()).unwrap();
    }
    let bytes = get(fresh, "/schemas/ids/2?format=serialized");
    assert_eq!(post(fresh, "/subjects/main", bytes.clone())["id"], 2);
    assert_eq!(post(fresh, "/subjects/other/versions", bytes)["id"], 2);
    let printed = get(fresh, "/subjects/other/versions/1");
    assert!(printed["schema"].as_str().unwrap().contains("(annotations.label) = \"ok\""));
    let mut different = source;
    different["schema"] = json!(different["schema"].as_str().unwrap().replace("ok", "changed"));
    assert_eq!(post(fresh, "/subjects/other/versions", different)["id"], 3);
}
