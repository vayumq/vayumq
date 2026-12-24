// SPDX-License-Identifier: AGPL-3.0-only
// Copyright (c) 2026 Cubiconix Technologies Private Limited

//! Behavior ported from Karapace tests/unit/protobuf. Compare compiled
//! descriptors without source locations, including serialized extensions.

use super::*;

fn parse(source: &str) -> Protobuf {
    let doc = Document { kind: "PROTOBUF".into(), schema: source.into(), references: vec![], serialized: None };
    Protobuf::parse(&doc, &Store::default(), false).unwrap_or_else(|e| panic!("{}\n{source}", e.message))
}

fn roundtrip(source: &str) -> String {
    let original = parse(source);
    let binary = original.serialized().unwrap();
    for text in [&original.canonical, &print::schema(&original.file, true).unwrap()] {
        let printed = parse(text);
        assert_eq!(binary, printed.serialized().unwrap(), "{text}");
        assert_eq!(original.canonical, printed.canonical);
    }
    assert_eq!(parse(&binary).canonical, original.canonical);
    original.canonical
}

// test_message_element.py and test_enum_element.py: test_empty_to_schema,
// test_simple_to_schema, test_add_multiple_fields, test_add_multiple_constants,
// test_simple_with_documentation_to_schema, test_simple_with_options_to_schema,
// test_add_multiple_options, test_simple_with_nested_elements_to_schema,
// test_add_multiple_types, test_simple_with_extensions_to_schema,
// test_add_multiple_extensions, test_one_of_to_schema, test_one_of_with_group_to_schema,
// test_add_multiple_one_ofs, test_reserved_to_schema, test_group_to_schema,
// test_multiple_everything_to_schema, test_field_to_schema,
// test_field_with_default_string_to_schema_in_proto2, test_field_with_default_number_to_schema,
// test_field_with_default_bool_to_schema, test_one_of_field_to_schema,
// test_field_with_documentation_to_schema, test_field_with_one_option_to_schema,
// test_field_with_more_than_one_option_to_schema, test_field_with_options_to_schema,
// test_one_of_with_options. test_field_element.py: test_field, test_add_multiple_options,
// test_default_is_set, test_json_name_and_default_value, test_json_name.
#[test]
fn printer_roundtrip() {
    let text = roundtrip(
        r#"
        syntax = "proto2";
        package demo;
        import "google/protobuf/descriptor.proto";
        option java_package = "com.demo";
        option optimize_for = SPEED;
        option (meta) = { name: "orders" number: 7 };
        message Meta { required string name = 1; optional int32 number = 2; }
        extend google.protobuf.FileOptions { optional Meta meta = 51001; }
        extend google.protobuf.MessageOptions { optional bool enabled = 51002; }
        extend google.protobuf.FieldOptions { repeated string note = 51003; }
        extend google.protobuf.EnumOptions { optional string category = 51004; }
        extend google.protobuf.EnumValueOptions { optional int32 rank = 51005; }
        extend google.protobuf.OneofOptions { optional bool unique = 51006; }
        extend google.protobuf.ExtensionRangeOptions { optional bool open_range = 51007; }
        // Documentation
        message Item {
          option deprecated = true;
          option (enabled) = false;
          reserved 21, 25 to 27, 50 to 55;
          reserved "obsolete", "deleted";
          extensions 100 to 110; extensions 200 to max [(open_range)=true];
          message Empty {}
          enum Color {
             option allow_alias = true;
             option (category) = "paint";
             reserved 9 to 11;
             reserved "BLUE";
             RED = 0;
             GREEN = 2 [deprecated = true, (rank) = 4];
             WHITE = 1;
             PINK = 2;
          }
          required int32 id = 1 [default = -7];
          // Field documentation
          optional string first_name = 4 [default = "a\n\"z", (note) = "a", (note) = "b", json_name = "display"];
          optional bytes raw = 5 [default = "\001\377\""];
          optional bool flag = 6 [default = true];
          optional Color color = 7 [default = RED];
          repeated fixed32 nums = 8 [packed = true, deprecated = true];
          map<string, Empty> things = 9;
          message Child { optional Item item = 1; }
          oneof choice {
            option (unique) = true;
            string label = 10;
            Child child = 11;
          }
          oneof second { group Details = 14 { optional int32 index = 1; } int32 count = 12; }
          optional group Legacy = 13 { required string key = 1; }
          extend Item { optional int32 more = 101; }
        }
        extend Item { optional string extra = 100; optional group ExtraGroup = 102 { optional int32 count=1; } }
        service Items {
           option deprecated = true;
           rpc Stream (stream Item) returns (stream Item.Child) { option deprecated = true; }
           rpc Get (Item) returns (Item);
        }
    "#,
    );
    assert!(text.contains("(demo.meta)"));
    assert!(text.contains("json_name = \"display\""));
    assert!(!text.contains("Documentation"));
    assert_eq!(text.matches("json_name").count(), 1);
    let text = roundtrip(
        r#"syntax="proto3";
        message A { optional int32 field_number = 1 [json_name="fieldNumber"];
                    map<string,int32> counts = 2; oneof data { bytes raw = 4; bool valid = 3; } }
        message B {}"#,
    );
    assert!(!text.contains("json_name"));
    assert!(text.contains("optional int32 field_number"));
    assert!(!text.contains("CountsEntry"));
}

fn proto3(body: &str) -> Protobuf {
    parse(&format!("syntax=\"proto3\"; {body}"))
}

// Karapace test_protobuf_compatibility.py
#[test]
fn compatibility_changes() {
    let base =
        "package a1; message TestMessage { message Value {string str=1;} string test=1; .a1.TestMessage.Value val=2; }";
    let original = proto3(base);
    // test_compatibility_package, test_compatibility_field_add,
    // test_compatibility_field_drop, test_compatibility_field_add_drop
    for changed in
        [base.replace("a1", "a2"), base.replace("str=1;", "str=1; string str2=2;"), base.replace("str=1", "str2=1")]
    {
        let other = proto3(&changed);
        other.check(&original, "FULL").unwrap();
    }
    // test_compatibility_enum_add
    let int = base.replace("str=1;", "str=1; int32 x=2;");
    let en = int.replace("int32 x=2;", "Enu x=2; enum Enu { A=0; B=1; }");
    proto3(&en).check(&proto3(&int), "FULL").unwrap();

    // test_compatibility_ordering_change_msg (use a legal tag in HodoCode)
    let fred = "message Fred {int32 fredfield=1;}";
    let hodo = "message HodoCode {int32 hodofield=1;}";
    let changes = |a: &str, b: &str| compare::compare(&proto3(a).file, &proto3(b).file);
    assert!(changes(&format!("{fred}{hodo}"), &format!("{hodo}{fred}")).is_empty());
    // test_compatibility_ordering_change, test_compatibility_ordering_change2
    let hodo = "enum HodoCode { HODO_CODE_UNSPECIFIED=0; }";
    let fred = "message Fred { HodoCode hodecode=1; }";
    let added = fred.replace('}', "string id=2; }");
    for new in [format!("{hodo}{added}"), format!("{added}{hodo}")] {
        assert_eq!(changes(&format!("{fred}{hodo}"), &new), [("FIELD_ADD", "Fred.2".into())]);
    }
    // test_compatibility_field_tag_change
    let foo = "message Foo {string fieldA=1;string fieldB=2;string fieldC=3;string fieldX=4;}";
    let moved = foo.replace("=4", "=5");
    assert_eq!(
        changes(foo, &moved),
        [("FIELD_TAG_ALTER", "Foo.fieldX".into()), ("FIELD_DROP", "Foo.4".into()), ("FIELD_ADD", "Foo.5".into())]
    );
    assert!(proto3(&moved).check(&proto3(foo), "BACKWARD").is_err());

    // test_compare_elements.py: test_compare_oneof, test_compare_field
    let group = "message Page { oneof info {int32 page_number=2;int32 result_per_page=3;} }";
    let extended = group.replace("=3;", "=3;int32 view=4;");
    assert_eq!(changes(group, &extended), [("ONE_OF_FIELD_ADD", "Page.info.4".into())]);
    let field = "message Page {optional bool test=3 [deprecated=true];}";
    assert_eq!(changes(field, &field.replace("test", "best")), [("FIELD_NAME_ALTER", "Page.3".into())]);

    // Stricter than Karapace: a field moved to a renamed message type is compared by
    // content. A compatible rename passes; one whose fields changed wire kind does not.
    let old = "message A {int32 x=1;} message Holder {A a=1;}";
    let same = "message A {int32 x=1;} message B {int64 x=1;} message Holder {B a=1;}";
    let broken = "message A {int32 x=1;} message B {string x=1;} message Holder {B a=1;}";
    proto3(same).check(&proto3(old), "BACKWARD").unwrap();
    assert!(proto3(broken).check(&proto3(old), "BACKWARD").is_err());
}

// PB2: map entries carry no label of their own (Karapace compare_map compares key and value
// types only), so proto2 -> proto3 of an unchanged map is no FIELD_LABEL_ALTER.
#[test]
fn map_entries_ignore_the_syntax_label() {
    let body = "message A { map<string, int32> m = 1; }";
    let (two, three) = (parse(&format!("syntax=\"proto2\"; {body}")), proto3(body));
    three.check(&two, "FULL").unwrap();
    two.check(&three, "FULL").unwrap();
}

#[test]
fn wire_kinds_labels_and_oneof_direction() {
    let scalar = |ty: &str| proto3(&format!("message A {{ {ty} x=1; A next=2; }}"));
    let kinds = [
        "int32 int64 uint32 uint64 bool",
        "sint32 sint64",
        "fixed32 sfixed32",
        "fixed64 sfixed64",
        "float",
        "double",
        "string bytes",
    ];
    let schemas: Vec<_> =
        kinds.iter().flat_map(|group| group.split_whitespace().map(move |ty| (group, ty, scalar(ty)))).collect();
    for (g, a, old) in &schemas {
        for (h, b, new) in &schemas {
            assert_eq!(new.check(old, "BACKWARD").is_ok(), g == h, "{a} -> {b}");
        }
        let repeated = scalar(&format!("repeated {a}"));
        assert_eq!(repeated.check(old, "FULL").is_ok(), matches!(*a, "string" | "bytes"));
    }
    scalar("map<int64,bytes>").check(&scalar("map<int32,string>"), "FULL").unwrap();
    for (before, after, reason) in [
        ("int32 x=1;", "optional int32 x=1;", "FIELD_LABEL_ALTER"),
        ("string x=1;", "A x=1;", "FIELD_KIND_ALTER"),
        ("map<string, A> x=1;", "map<int32, A> x=1;", "FIELD_KIND_ALTER"),
        ("map<string, A> x=1;", "map<string, bytes> x=1;", "FIELD_KIND_ALTER"),
        ("oneof p {int32 x=1;string y=3;}", "oneof p {int32 x=1;}", "ONE_OF_FIELD_DROP"),
        ("int32 x=1;string y=3;", "oneof p {int32 x=1;string y=3;}", "FEW_FIELDS_CONVERTED_TO_ONE_OF"),
        ("message Inner {}", "", "MESSAGE_DROP"),
    ] {
        let schema = |fields: &str| proto3(&format!("message A {{ A next=2; {fields} }}"));
        let (old, new) = (schema(before), schema(after));
        let error = new.check(&old, "BACKWARD").unwrap_err();
        assert!(error.contains(reason), "{error}");
        if matches!(reason, "ONE_OF_FIELD_DROP" | "MESSAGE_DROP" | "FEW_FIELDS_CONVERTED_TO_ONE_OF") {
            new.check(&old, "FORWARD").unwrap();
        }
    }
}
