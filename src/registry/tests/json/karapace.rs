// SPDX-License-Identifier: AGPL-3.0-only
// Copyright (c) 2026 Cubiconix Technologies Private Limited

//! Port of Karapace tests/schemas/json_schemas.py,
//! tests/unit/compatibility/jsonschema/test_jsonschema_compatibility.py and
//! tests/integration/test_jsonschema.py. Run their shared cases through REST
//! planning and replay. A compatibility preview also checks identical schemas,
//! which would otherwise skip the comparison on registration.

use super::*;

const NOT_OF_EMPTY: &str = r##"{"not":{}}"##;
const NOT_OF_TRUE: &str = r##"{"not":true}"##;
const FALSE: &str = r##"false"##;
const TRUE: &str = r##"true"##;
const EMPTY: &str = r##"{}"##;
const BOOLEAN: &str = r##"{"type":"boolean"}"##;
const INT: &str = r##"{"type":"integer"}"##;
const NUMBER: &str = r##"{"type":"number"}"##;
const STRING: &str = r##"{"type":"string"}"##;
const OBJECT: &str = r##"{"type":"object"}"##;
const ARRAY: &str = r##"{"type":"array"}"##;
const NOT_BOOLEAN: &str = r##"{"not":{"type":"boolean"}}"##;
const NOT_INT: &str = r##"{"not":{"type":"integer"}}"##;
const NOT_NUMBER: &str = r##"{"not":{"type":"number"}}"##;
const NOT_STRING: &str = r##"{"not":{"type":"string"}}"##;
const NOT_OBJECT: &str = r##"{"not":{"type":"object"}}"##;
const NOT_ARRAY: &str = r##"{"not":{"type":"array"}}"##;
const MAX_LENGTH: &str = r##"{"type":"string","maxLength":3}"##;
const MAX_LENGTH_DECREASED: &str = r##"{"type":"string","maxLength":2}"##;
const MIN_LENGTH: &str = r##"{"type":"string","minLength":5}"##;
const MIN_LENGTH_INCREASED: &str = r##"{"type":"string","minLength":7}"##;
const MIN_PATTERN: &str = r##"{"type":"string","pattern":"a*"}"##;
const MIN_PATTERN_STRICT: &str = r##"{"type":"string","pattern":"a+"}"##;
const MAXIMUM_INTEGER: &str = r##"{"type":"integer","maximum":13}"##;
const MAXIMUM_NUMBER: &str = r##"{"type":"number","maximum":13}"##;
const MAXIMUM_DECREASED_INTEGER: &str = r##"{"type":"integer","maximum":11}"##;
const MAXIMUM_DECREASED_NUMBER: &str = r##"{"type":"number","maximum":11}"##;
const MINIMUM_INTEGER: &str = r##"{"type":"integer","minimum":17}"##;
const MINIMUM_NUMBER: &str = r##"{"type":"number","minimum":17}"##;
const MINIMUM_INCREASED_INTEGER: &str = r##"{"type":"integer","minimum":19}"##;
const MINIMUM_INCREASED_NUMBER: &str = r##"{"type":"number","minimum":19}"##;
const EXCLUSIVE_MAXIMUM_INTEGER: &str = r##"{"type":"integer","exclusiveMaximum":29}"##;
const EXCLUSIVE_MAXIMUM_NUMBER: &str = r##"{"type":"number","exclusiveMaximum":29}"##;
const EXCLUSIVE_MAXIMUM_DECREASED_INTEGER: &str = r##"{"type":"integer","exclusiveMaximum":23}"##;
const EXCLUSIVE_MAXIMUM_DECREASED_NUMBER: &str = r##"{"type":"number","exclusiveMaximum":23}"##;
const EXCLUSIVE_MINIMUM_INTEGER: &str = r##"{"type":"integer","exclusiveMinimum":31}"##;
const EXCLUSIVE_MINIMUM_NUMBER: &str = r##"{"type":"number","exclusiveMinimum":31}"##;
const EXCLUSIVE_MINIMUM_INCREASED_INTEGER: &str = r##"{"type":"integer","exclusiveMinimum":37}"##;
const EXCLUSIVE_MINIMUM_INCREASED_NUMBER: &str = r##"{"type":"number","exclusiveMinimum":37}"##;
const MAX_PROPERTIES: &str = r##"{"type":"object","maxProperties":43}"##;
const MAX_PROPERTIES_DECREASED: &str = r##"{"type":"object","maxProperties":41}"##;
const MIN_PROPERTIES: &str = r##"{"type":"object","minProperties":47}"##;
const MIN_PROPERTIES_INCREASED: &str = r##"{"type":"object","minProperties":53}"##;
const MAX_ITEMS: &str = r##"{"type":"array","maxItems":61}"##;
const MAX_ITEMS_DECREASED: &str = r##"{"type":"array","maxItems":59}"##;
const MIN_ITEMS: &str = r##"{"type":"array","minItems":67}"##;
const MIN_ITEMS_INCREASED: &str = r##"{"type":"array","minItems":71}"##;
const TUPLE_OF_INT_INT: &str =
    r##"{"type":"array","items":[{"type":"integer"},{"type":"integer"}],"additionalItems":false}"##;
const TUPLE_OF_INT: &str = r##"{"type":"array","items":[{"type":"integer"}],"additionalItems":false}"##;
const TUPLE_OF_INT_WITH_ADDITIONAL_INT: &str =
    r##"{"type":"array","items":[{"type":"integer"}],"additionalItems":{"type":"integer"}}"##;
const TUPLE_OF_INT_INT_OPEN: &str = r##"{"type":"array","items":[{"type":"integer"},{"type":"integer"}]}"##;
const TUPLE_OF_INT_OPEN: &str = r##"{"type":"array","items":[{"type":"integer"}]}"##;
const ARRAY_OF_INT: &str = r##"{"type":"array","items":{"type":"integer"}}"##;
const ARRAY_OF_NUMBER: &str = r##"{"type":"array","items":{"type":"number"}}"##;
const ARRAY_OF_STRING: &str = r##"{"type":"array","items":{"type":"string"}}"##;
const ENUM_AB: &str = r##"{"enum":["A","B"]}"##;
const ENUM_ABC: &str = r##"{"enum":["A","B","C"]}"##;
const ENUM_BC: &str = r##"{"enum":["B","C"]}"##;
const ONEOF_STRING: &str = r##"{"oneOf":[{"type":"string"}]}"##;
const ONEOF_STRING_INT: &str = r##"{"oneOf":[{"type":"string"},{"type":"integer"}]}"##;
const ONEOF_INT: &str = r##"{"oneOf":[{"type":"integer"}]}"##;
const ONEOF_NUMBER: &str = r##"{"oneOf":[{"type":"number"}]}"##;
const TYPES_STRING_INT: &str = r##"{"type":["string","integer"]}"##;
const TYPES_STRING: &str = r##"{"type":["string"]}"##;
const TYPES_STRING_NULL: &str = r##"{"type":["string","null"]}"##;
const TYPES_INT_BOOL: &str = r##"{"type":["integer","boolean"]}"##;
const TYPES_STRING_NULL_BOOL: &str = r##"{"type":["string","null","boolean"]}"##;
const A_STRING_OBJECT: &str = r##"{"type":"object","properties":{"a":{"type":"string"}}}"##;
const A_STRING_OR_NULL_OBJECT: &str = r##"{"type":"object","properties":{"a":{"type":["string","null"]}}}"##;
const A_INT_OR_BOOL_OBJECT: &str = r##"{"type":"object","properties":{"a":{"type":["integer","boolean"]}}}"##;
const EMPTY_OBJECT: &str = r##"{"type":"object","additionalProperties":false}"##;
const A_OBJECT: &str = r##"{"type":"object","properties":{"a":{}}}"##;
const A_INT_OBJECT: &str = r##"{"type":"object","additionalProperties":false,"properties":{"a":{"type":"integer"}}}"##;
const A_DINT_OBJECT: &str =
    r##"{"type":"object","additionalProperties":false,"properties":{"a":{"type":"integer","default":0}}}"##;
const B_INT_OBJECT: &str = r##"{"type":"object","additionalProperties":false,"properties":{"b":{"type":"integer"}}}"##;
const A_INT_OPEN_OBJECT: &str = r##"{"type":"object","properties":{"a":{"type":"integer"}}}"##;
const B_INT_OPEN_OBJECT: &str = r##"{"type":"object","properties":{"b":{"type":"integer"}}}"##;
const B_DINT_OPEN_OBJECT: &str = r##"{"type":"object","properties":{"b":{"type":"integer","default":0}}}"##;
const A_INT_B_INT_OBJECT: &str =
    r##"{"type":"object","additionalProperties":false,"properties":{"a":{"type":"integer"},"b":{"type":"integer"}}}"##;
const A_DINT_B_INT_OBJECT: &str = r##"{"type":"object","additionalProperties":false,"properties":{"a":{"type":"integer","default":0},"b":{"type":"integer"}}}"##;
const A_INT_B_INT_REQUIRED_OBJECT: &str = r##"{"type":"object","additionalProperties":false,"required":["b"],"properties":{"a":{"type":"integer"},"b":{"type":"integer"}}}"##;
const A_INT_B_DINT_OBJECT: &str = r##"{"type":"object","additionalProperties":false,"properties":{"a":{"type":"integer"},"b":{"type":"integer","default":0}}}"##;
const A_INT_B_DINT_REQUIRED_OBJECT: &str = r##"{"type":"object","additionalProperties":false,"required":["b"],"properties":{"a":{"type":"integer"},"b":{"type":"integer","default":0}}}"##;
const A_DINT_B_DINT_OBJECT: &str = r##"{"type":"object","additionalProperties":false,"properties":{"a":{"type":"integer","default":0},"b":{"type":"integer","default":0}}}"##;
const A_DINT_B_NUM_OBJECT: &str = r##"{"type":"object","additionalProperties":false,"properties":{"a":{"type":"integer","default":1},"b":{"type":"number"}}}"##;
const A_DINT_B_NUM_C_DINT_OBJECT: &str = r##"{"type":"object","additionalProperties":false,"properties":{"a":{"type":"integer","default":1},"b":{"type":"number"},"c":{"type":"integer","default":0}}}"##;
const B_NUM_C_DINT_OPEN_OBJECT: &str =
    r##"{"type":"object","properties":{"b":{"type":"number"},"c":{"type":"integer","default":0}}}"##;
const B_NUM_C_INT_OPEN_OBJECT: &str =
    r##"{"type":"object","properties":{"b":{"type":"number"},"c":{"type":"integer"}}}"##;
const B_NUM_C_INT_OBJECT: &str =
    r##"{"type":"object","additionalProperties":false,"properties":{"b":{"type":"number"},"c":{"type":"integer"}}}"##;
const PATTERN_PROPERTY_ASTAR_OBJECT: &str = r##"{"type":"object","patternProperties":{"^a*":{}}}"##;
const PROPERTY_NAMES_ASTAR_OBJECT: &str = r##"{"type":"object","propertyNames":{"pattern":"a*"}}"##;
const ARRAY_OF_POSITIVE_INTEGER: &str = r##"{"type":"array","items":{"type":"integer","exclusiveMinimum":0}}"##;
const ARRAY_OF_POSITIVE_INTEGER_THROUGH_REF: &str = r##"{"type":"array","items":{"$ref":"#/$defs/positiveInteger"},"$defs":{"positiveInteger":{"type":"integer","exclusiveMinimum":0}}}"##;
const ONEOF_ARRAY_A_DINT_B_NUM: &str = r##"{"oneOf":[{"type":"array","items":{"type":"object","additionalProperties":false,"properties":{"a":{"type":"integer","default":1},"b":{"type":"number"}}}}]}"##;
const ONEOF_ARRAY_B_NUM_C_INT: &str = r##"{"oneOf":[{"type":"array","items":{"type":"object","additionalProperties":false,"properties":{"b":{"type":"number"},"c":{"type":"integer"}}}}]}"##;
const ONEOF_ARRAY_B_NUM_C_DINT_OPEN: &str = r##"{"oneOf":[{"type":"array","items":{"type":"object","properties":{"b":{"type":"number"},"c":{"type":"integer","default":0}}}}]}"##;
const EVERY_TYPE: &str = r##"{"type":"object","required":["boolF","intF","numberF","stringF","enumF","arrayF","recordF"],"properties":{"recordF":{"type":"object","properties":{"f":{"type":"number"}}},"stringF":{"type":"string"},"boolF":{"type":"boolean"},"intF":{"type":"integer"},"enumF":{"enum":["S"]},"arrayF":{"type":"array","items":{"type":"string"}},"numberF":{"type":"number"},"bool0":{"type":"boolean"}}}"##;

fn backward(reader: &str, writer: &str, compatible: bool) {
    let db = &mut Store::default();
    let versions = "/subjects/item/versions";
    let first = post(db, versions, document(writer));
    let preview = post(db, "/compatibility/subjects/item/versions?verbose=true", document(reader));
    assert_eq!(preview["is_compatible"], compatible, "{reader} <- {writer}: {preview}");
    if compatible {
        let second = post(db, versions, document(reader));
        assert_eq!(first == second, reader == writer);
    } else {
        assert_ne!(preview["messages"], json!([]));
        fails(db, Method::POST, versions, document(reader), 409);
    }
}

// test_true_schema_is_compatible_with_object, test_schemaregistry_true_schema_is_compatible_with_object
// test_reflexivity, test_same_jsonschema_must_have_same_id
#[test]
fn identity_and_true_reader() {
    let object_schemas = [
        A_DINT_B_DINT_OBJECT,
        A_DINT_B_INT_OBJECT,
        A_DINT_B_NUM_C_DINT_OBJECT,
        A_DINT_B_NUM_OBJECT,
        A_DINT_OBJECT,
        A_INT_B_DINT_OBJECT,
        A_INT_B_DINT_REQUIRED_OBJECT,
        A_INT_B_INT_OBJECT,
        A_INT_B_INT_REQUIRED_OBJECT,
        A_INT_OBJECT,
        A_INT_OPEN_OBJECT,
        A_OBJECT,
        B_DINT_OPEN_OBJECT,
        B_INT_OBJECT,
        B_INT_OPEN_OBJECT,
        B_NUM_C_DINT_OPEN_OBJECT,
        B_NUM_C_INT_OBJECT,
        B_NUM_C_INT_OPEN_OBJECT,
        EMPTY_OBJECT,
        EMPTY,
        EVERY_TYPE,
        MAX_PROPERTIES,
        MAX_PROPERTIES_DECREASED,
        MIN_PROPERTIES,
        MIN_PROPERTIES_INCREASED,
        OBJECT,
        PATTERN_PROPERTY_ASTAR_OBJECT,
        PROPERTY_NAMES_ASTAR_OBJECT,
    ];
    let boolean_schemas = [TRUE, FALSE];
    let non_object_schemas = [
        BOOLEAN,
        ARRAY_OF_INT,
        ARRAY_OF_NUMBER,
        ARRAY_OF_POSITIVE_INTEGER,
        ARRAY_OF_POSITIVE_INTEGER_THROUGH_REF,
        ARRAY_OF_STRING,
        ARRAY,
        ENUM_AB,
        ENUM_ABC,
        ENUM_BC,
        EXCLUSIVE_MAXIMUM_DECREASED_INTEGER,
        EXCLUSIVE_MAXIMUM_DECREASED_NUMBER,
        EXCLUSIVE_MAXIMUM_INTEGER,
        EXCLUSIVE_MAXIMUM_NUMBER,
        EXCLUSIVE_MINIMUM_INCREASED_INTEGER,
        EXCLUSIVE_MINIMUM_INCREASED_NUMBER,
        EXCLUSIVE_MINIMUM_INTEGER,
        EXCLUSIVE_MINIMUM_NUMBER,
        INT,
        MAX_ITEMS_DECREASED,
        MAX_ITEMS,
        MAX_LENGTH_DECREASED,
        MAX_LENGTH,
        MAXIMUM_DECREASED_INTEGER,
        MAXIMUM_DECREASED_NUMBER,
        MAXIMUM_INTEGER,
        MAXIMUM_NUMBER,
        MIN_ITEMS_INCREASED,
        MIN_ITEMS,
        MIN_LENGTH_INCREASED,
        MIN_LENGTH,
        MIN_PATTERN,
        MIN_PATTERN_STRICT,
        MINIMUM_INCREASED_INTEGER,
        MINIMUM_INCREASED_NUMBER,
        MINIMUM_INTEGER,
        MINIMUM_NUMBER,
        NOT_ARRAY,
        NOT_BOOLEAN,
        NOT_INT,
        NOT_NUMBER,
        NOT_OBJECT,
        NOT_OF_EMPTY,
        NOT_OF_TRUE,
        NOT_STRING,
        NUMBER,
        ONEOF_ARRAY_A_DINT_B_NUM,
        ONEOF_ARRAY_B_NUM_C_DINT_OPEN,
        ONEOF_ARRAY_B_NUM_C_INT,
        ONEOF_INT,
        ONEOF_NUMBER,
        ONEOF_STRING_INT,
        ONEOF_STRING,
        STRING,
        TUPLE_OF_INT_INT_OPEN,
        TUPLE_OF_INT_INT,
        TUPLE_OF_INT_OPEN,
        TUPLE_OF_INT,
        TUPLE_OF_INT_WITH_ADDITIONAL_INT,
        TYPES_STRING_INT,
        TYPES_STRING,
    ];
    for writer in object_schemas.into_iter().chain(boolean_schemas).chain(non_object_schemas) {
        backward(writer, writer, true);
        backward(TRUE, writer, !non_object_schemas.contains(&writer));
        for mode in ["BACKWARD", "FORWARD", "FULL"] {
            for metadata in [Value::Null, json!({})] {
                for rules in [Value::Null, json!({})] {
                    let db = &mut Store::default();
                    put(db, "/config/item", json!({"compatibility":mode}));
                    let mut body = document(writer);
                    body["metadata"] = metadata.clone();
                    body["ruleSet"] = rules;
                    let first = post(db, "/subjects/item/versions", body.clone());
                    assert_eq!(first, post(db, "/subjects/item/versions", body));
                }
            }
        }
    }
}

// test_extra_optional_field_with_open_model_is_compatible
// test_schemaregistry_schemaregistry_extra_optional_field_with_open_model_is_compatible
#[test]
fn extra_optional_field_with_open_model_is_compatible() {
    backward(OBJECT, A_INT_OBJECT, true);
    backward(TRUE, A_INT_OBJECT, true);
    backward(EMPTY, A_INT_OBJECT, true);
    backward(B_INT_OPEN_OBJECT, A_INT_OBJECT, true);
    backward(A_INT_B_INT_OBJECT, A_INT_OBJECT, true);
    backward(A_DINT_B_NUM_C_DINT_OBJECT, A_DINT_B_NUM_OBJECT, true);
    backward(B_NUM_C_DINT_OPEN_OBJECT, A_DINT_B_NUM_C_DINT_OBJECT, true);
    backward(B_NUM_C_INT_OPEN_OBJECT, A_DINT_B_NUM_OBJECT, true);
    backward(B_NUM_C_DINT_OPEN_OBJECT, A_DINT_B_NUM_OBJECT, true);
}

// test_extra_field_with_closed_model_is_incompatible
// test_schemaregistry_schemaregistry_extra_field_with_closed_model_is_incompatible
#[test]
fn extra_field_with_closed_model_is_incompatible() {
    backward(A_INT_OBJECT, FALSE, false);
    backward(NOT_OF_TRUE, A_INT_OBJECT, false);
    backward(NOT_OF_EMPTY, A_INT_OBJECT, false);
    backward(B_INT_OBJECT, A_INT_OBJECT, false);
    backward(B_NUM_C_INT_OBJECT, A_DINT_B_NUM_OBJECT, false);
    backward(B_NUM_C_INT_OBJECT, A_DINT_B_NUM_C_DINT_OBJECT, false);
}

// test_missing_required_field_is_incompatible
// test_schemaregistry_schemaregistry_missing_required_field_is_incompatible
#[test]
fn missing_required_field_is_incompatible() {
    backward(A_INT_B_INT_REQUIRED_OBJECT, A_INT_OBJECT, false);
    backward(A_INT_OBJECT, A_INT_B_DINT_REQUIRED_OBJECT, false);
}

// test_giving_a_default_value_for_a_non_required_field_is_compatible
// test_schemaregistry_giving_a_default_value_for_a_non_required_field_is_compatible
#[test]
fn giving_a_default_value_for_a_non_required_field_is_compatible() {
    backward(OBJECT, A_DINT_OBJECT, true);
    backward(TRUE, A_DINT_OBJECT, true);
    backward(EMPTY, A_DINT_OBJECT, true);
    backward(B_DINT_OPEN_OBJECT, A_INT_OBJECT, true);
    backward(A_INT_B_DINT_OBJECT, A_INT_OBJECT, true);
    backward(A_DINT_B_INT_OBJECT, A_INT_OBJECT, true);
    backward(B_NUM_C_DINT_OPEN_OBJECT, A_DINT_B_NUM_OBJECT, true);
    backward(A_DINT_B_DINT_OBJECT, A_INT_OBJECT, true);
    backward(A_DINT_B_DINT_OBJECT, EMPTY_OBJECT, true);
}

// test_boolean_schemas_are_backward_compatible
// test_schemaregistry_boolean_schemas_are_backward_compatible
#[test]
fn boolean_schemas_are_backward_compatible() {
    backward(FALSE, TRUE, true);
    backward(TRUE, FALSE, true);
}

// test_from_closed_to_open_is_incompatible
// test_schemaregistry_from_closed_to_open_is_incompatible
#[test]
fn from_closed_to_open_is_incompatible() {
    backward(B_NUM_C_INT_OBJECT, B_NUM_C_DINT_OPEN_OBJECT, false);
}

// test_union_with_incompatible_elements
// test_schemaregistry_union_with_incompatible_elements
#[test]
fn union_with_incompatible_elements() {
    backward(ONEOF_ARRAY_B_NUM_C_INT, ONEOF_ARRAY_A_DINT_B_NUM, false);
}

// test_union_with_compatible_elements
// test_schemaregistry_union_with_compatible_elements
#[test]
fn union_with_compatible_elements() {
    backward(ONEOF_ARRAY_B_NUM_C_DINT_OPEN, ONEOF_ARRAY_A_DINT_B_NUM, true);
}

// test_array_and_tuples_are_incompatible
// test_schemaregistry_array_and_tuples_are_incompatible
#[test]
fn array_and_tuples_are_incompatible() {
    backward(TUPLE_OF_INT_OPEN, ARRAY_OF_INT, false);
    backward(ARRAY_OF_INT, TUPLE_OF_INT_OPEN, false);
}

// test_schema_compatibility_successes
// test_schemaregistry_schema_compatibility_successes
#[test]
fn schema_compatibility_successes() {
    backward(NUMBER, INT, true);
    backward(ARRAY_OF_NUMBER, ARRAY_OF_INT, true);
    backward(TUPLE_OF_INT_OPEN, TUPLE_OF_INT, true);
    backward(TUPLE_OF_INT_WITH_ADDITIONAL_INT, TUPLE_OF_INT, true);
    backward(ENUM_ABC, ENUM_AB, true);
    backward(ONEOF_STRING_INT, ONEOF_STRING, true);
    backward(ONEOF_STRING_INT, STRING, true);
    backward(A_INT_OPEN_OBJECT, A_INT_B_INT_OBJECT, true);
    backward(TUPLE_OF_INT_OPEN, TUPLE_OF_INT_INT_OPEN, true);
    backward(TUPLE_OF_INT_OPEN, TUPLE_OF_INT_INT, true);
    backward(ONEOF_STRING, STRING, true);
    backward(STRING, ONEOF_STRING, true);
    backward(A_INT_OBJECT, EMPTY_OBJECT, true);
    backward(A_INT_B_INT_OBJECT, A_INT_OBJECT, true);
}

// test_type_narrowing_incompabilities
// test_schemaregistry_type_narrowing_incompabilities
#[test]
fn type_narrowing_incompabilities() {
    backward(INT, NUMBER, false);
    backward(ARRAY_OF_INT, ARRAY_OF_NUMBER, false);
    backward(ENUM_AB, ENUM_ABC, false);
    backward(ENUM_BC, ENUM_ABC, false);
    backward(ONEOF_INT, ONEOF_NUMBER, false);
    backward(ONEOF_STRING, ONEOF_STRING_INT, false);
    backward(INT, ONEOF_STRING_INT, false);
}

// test_type_mismatch_incompabilities
// test_schemaregistry_type_mismatch_incompabilities
#[test]
fn type_mismatch_incompabilities() {
    backward(BOOLEAN, INT, false);
    backward(INT, BOOLEAN, false);
    backward(STRING, BOOLEAN, false);
    backward(STRING, INT, false);
    backward(ARRAY_OF_INT, ARRAY_OF_STRING, false);
    backward(TUPLE_OF_INT_INT, TUPLE_OF_INT_OPEN, false);
    backward(TUPLE_OF_INT_INT_OPEN, TUPLE_OF_INT_OPEN, false);
    backward(INT, ENUM_AB, false);
    backward(ENUM_AB, INT, false);
}

// test_true_and_false_schemas
// test_schemaregistry_true_and_false_schemas
#[test]
fn true_and_false_schemas() {
    backward(NOT_OF_TRUE, NOT_OF_EMPTY, true);
    backward(EMPTY, TRUE, true);
    backward(NOT_OF_EMPTY, TRUE, false);
    backward(NOT_OF_TRUE, TRUE, false);
    backward(A_INT_B_INT_REQUIRED_OBJECT, TRUE, false);
    backward(A_INT_B_INT_REQUIRED_OBJECT, FALSE, false);
    backward(FALSE, NOT_OF_TRUE, false);
    backward(NOT_OF_TRUE, FALSE, false);
    backward(NOT_OF_EMPTY, FALSE, false);
    backward(FALSE, NOT_OF_EMPTY, false);
    backward(TRUE, NOT_OF_EMPTY, false);
    backward(TRUE, NOT_OF_TRUE, false);
}

// test_schema_restrict_attributes_is_incompatible
// test_schemaregistry_schema_restrict_attributes_is_incompatible
#[test]
fn schema_restrict_attributes_is_incompatible() {
    backward(MAX_LENGTH, STRING, false);
    backward(MAX_LENGTH_DECREASED, MAX_LENGTH, false);
    backward(MIN_LENGTH, STRING, false);
    backward(MIN_LENGTH_INCREASED, MIN_LENGTH, false);
    backward(MIN_PATTERN, STRING, false);
    backward(MIN_PATTERN_STRICT, MIN_PATTERN, false);
    backward(MAXIMUM_INTEGER, INT, false);
    backward(MAXIMUM_NUMBER, INT, false);
    backward(MAXIMUM_NUMBER, NUMBER, false);
    backward(MAXIMUM_DECREASED_NUMBER, MAXIMUM_NUMBER, false);
    backward(MINIMUM_NUMBER, INT, false);
    backward(MINIMUM_NUMBER, NUMBER, false);
    backward(MINIMUM_INCREASED_NUMBER, MINIMUM_NUMBER, false);
    backward(EXCLUSIVE_MAXIMUM_NUMBER, INT, false);
    backward(EXCLUSIVE_MAXIMUM_NUMBER, NUMBER, false);
    backward(EXCLUSIVE_MAXIMUM_DECREASED_NUMBER, EXCLUSIVE_MAXIMUM_NUMBER, false);
    backward(EXCLUSIVE_MINIMUM_NUMBER, NUMBER, false);
    backward(EXCLUSIVE_MINIMUM_NUMBER, INT, false);
    backward(EXCLUSIVE_MINIMUM_INCREASED_NUMBER, EXCLUSIVE_MINIMUM_NUMBER, false);
    backward(MAX_PROPERTIES, OBJECT, false);
    backward(MAX_PROPERTIES_DECREASED, MAX_PROPERTIES, false);
    backward(MIN_PROPERTIES, OBJECT, false);
    backward(MIN_PROPERTIES_INCREASED, MIN_PROPERTIES, false);
    backward(MAX_ITEMS, ARRAY, false);
    backward(MAX_ITEMS_DECREASED, MAX_ITEMS, false);
    backward(MIN_ITEMS, ARRAY, false);
    backward(MIN_ITEMS_INCREASED, MIN_ITEMS, false);
    backward(MAXIMUM_DECREASED_INTEGER, MAXIMUM_INTEGER, false);
    backward(MINIMUM_INCREASED_INTEGER, MINIMUM_INTEGER, false);
    backward(EXCLUSIVE_MAXIMUM_DECREASED_INTEGER, EXCLUSIVE_MAXIMUM_NUMBER, false);
    backward(EXCLUSIVE_MINIMUM_INCREASED_INTEGER, EXCLUSIVE_MINIMUM_INTEGER, false);
}

// test_schema_broadenning_attributes_is_compatible
// test_schemaregistry_schema_broadenning_attributes_is_compatible
#[test]
fn schema_broadenning_attributes_is_compatible() {
    backward(STRING, MAX_LENGTH, true);
    backward(MAX_LENGTH, MAX_LENGTH_DECREASED, true);
    backward(STRING, MIN_LENGTH, true);
    backward(MIN_LENGTH, MIN_LENGTH_INCREASED, true);
    backward(STRING, MIN_PATTERN, true);
    backward(INT, MAXIMUM_INTEGER, true);
    backward(NUMBER, MAXIMUM_NUMBER, true);
    backward(MAXIMUM_NUMBER, MAXIMUM_DECREASED_NUMBER, true);
    backward(INT, MINIMUM_INTEGER, true);
    backward(NUMBER, MINIMUM_NUMBER, true);
    backward(MINIMUM_NUMBER, MINIMUM_INCREASED_NUMBER, true);
    backward(INT, EXCLUSIVE_MAXIMUM_INTEGER, true);
    backward(NUMBER, EXCLUSIVE_MAXIMUM_NUMBER, true);
    backward(EXCLUSIVE_MAXIMUM_NUMBER, EXCLUSIVE_MAXIMUM_DECREASED_NUMBER, true);
    backward(NUMBER, EXCLUSIVE_MINIMUM_NUMBER, true);
    backward(INT, EXCLUSIVE_MINIMUM_INTEGER, true);
    backward(EXCLUSIVE_MINIMUM_NUMBER, EXCLUSIVE_MINIMUM_INCREASED_NUMBER, true);
    backward(OBJECT, MAX_PROPERTIES, true);
    backward(MAX_PROPERTIES, MAX_PROPERTIES_DECREASED, true);
    backward(OBJECT, MIN_PROPERTIES, true);
    backward(MIN_PROPERTIES, MIN_PROPERTIES_INCREASED, true);
    backward(ARRAY, MAX_ITEMS, true);
    backward(MAX_ITEMS, MAX_ITEMS_DECREASED, true);
    backward(ARRAY, MIN_ITEMS, true);
    backward(MIN_ITEMS, MIN_ITEMS_INCREASED, true);
}

// test_pattern_properties
// test_schemaregistry_pattern_properties
#[test]
fn pattern_properties() {
    backward(OBJECT, PATTERN_PROPERTY_ASTAR_OBJECT, true);
    backward(A_OBJECT, PATTERN_PROPERTY_ASTAR_OBJECT, true);
    backward(PATTERN_PROPERTY_ASTAR_OBJECT, A_OBJECT, true);
    backward(A_INT_OBJECT, PATTERN_PROPERTY_ASTAR_OBJECT, false);
    backward(PATTERN_PROPERTY_ASTAR_OBJECT, B_INT_OBJECT, false);
    backward(B_INT_OBJECT, PATTERN_PROPERTY_ASTAR_OBJECT, false);
}

// test_object_properties
// test_schemaregistry_object_properties
#[test]
fn object_properties() {
    backward(A_OBJECT, OBJECT, false);
    backward(OBJECT, A_OBJECT, true);
    backward(A_INT_OBJECT, OBJECT, false);
    backward(B_INT_OBJECT, OBJECT, false);
}

// test_property_names
// test_schemaregistry_property_names
#[test]
fn property_names() {
    backward(OBJECT, PROPERTY_NAMES_ASTAR_OBJECT, true);
    backward(A_OBJECT, PROPERTY_NAMES_ASTAR_OBJECT, false);
    backward(PROPERTY_NAMES_ASTAR_OBJECT, A_OBJECT, true);
    backward(A_INT_OBJECT, PROPERTY_NAMES_ASTAR_OBJECT, false);
    backward(PROPERTY_NAMES_ASTAR_OBJECT, B_INT_OBJECT, true);
}

// test_type_with_list
// test_schemaregistry_type_with_list
#[test]
fn type_with_list() {
    backward(STRING, TYPES_STRING, true);
    backward(TYPES_STRING_INT, TYPES_STRING, true);
}

// test_type_array_reader_vs_plain_writer
#[test]
fn type_array_reader_vs_plain_writer() {
    backward(TYPES_STRING_NULL, STRING, true);
    backward(A_STRING_OR_NULL_OBJECT, A_STRING_OBJECT, true);
    backward(TYPES_INT_BOOL, INT, true);
    backward(TYPES_STRING_NULL_BOOL, STRING, true);
    backward(TYPES_STRING_NULL, BOOLEAN, false);
    backward(A_STRING_OR_NULL_OBJECT, A_INT_OPEN_OBJECT, false);
    backward(A_INT_OR_BOOL_OBJECT, A_STRING_OBJECT, false);
}

// test_ref
// test_schemaregistry_ref
#[test]
fn local_ref() {
    backward(ARRAY_OF_POSITIVE_INTEGER, ARRAY_OF_POSITIVE_INTEGER_THROUGH_REF, true);
    backward(ARRAY_OF_POSITIVE_INTEGER_THROUGH_REF, ARRAY_OF_POSITIVE_INTEGER, true);
}
