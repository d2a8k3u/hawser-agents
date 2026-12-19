use hawser_agents_core::protocol::Path;
use hawser_agents_core::schema::{Schema, check_args, check_schema};
use serde_json::{Value, json};

fn schema(value: Value) -> Schema {
    check_schema(&value, &Path::Root).unwrap_or_else(|error| panic!("{value}: {error:?}"))
}

fn schema_error(value: Value) -> String {
    check_schema(&value, &Path::Root)
        .expect_err("schema must be rejected")
        .message
}

#[test]
fn annotations_ignored_supported_keywords_accepted() {
    schema(json!({
        "type": "object",
        "title": "Lookup",
        "description": "Finds a record",
        "default": {"q": "x"},
        "properties": {
            "q": {"type": ["string", "null"], "description": "query", "enum": ["a", null]},
            "tags": {"type": "array", "items": {"type": "string"}},
            "limits": {"type": "object", "additionalProperties": {"type": "integer"}},
            "strict": {"type": "object", "additionalProperties": false},
            "score": {"type": "number"},
            "flag": {"type": "boolean"},
        },
        "required": ["q"],
    }));

    let rejected = [
        (
            json!({"properties": {"q": {"pattern": "x"}}}),
            "properties.q.pattern: unsupported schema keyword",
        ),
        (json!({"type": "float"}), "type: unsupported type"),
        (json!({"type": ["string", 1]}), "type[1]: must be a string"),
        (
            json!({"items": [{"type": "string"}]}),
            "items: must be an object",
        ),
        (
            json!({"additionalProperties": "no"}),
            "additionalProperties: must be a boolean or an object",
        ),
        (
            json!({"required": ["q", 1]}),
            "required[1]: must be a string",
        ),
        (json!({"enum": "a"}), "enum: must be an array"),
        (json!(true), "document: must be an object"),
    ];
    for (value, message) in rejected {
        assert_eq!(schema_error(value.clone()), message, "schema {value}");
    }
}

#[test]
fn type_required_enum_items_checked() {
    let checked = schema(json!({
        "type": "object",
        "properties": {
            "count": {"type": "integer"},
            "label": {"type": ["string", "null"]},
            "mode": {"enum": ["fast", 1]},
            "ids": {"type": "array", "items": {"type": "integer"}},
        },
        "required": ["count"],
    }));

    let accepted = [
        json!({"count": 1}),
        json!({"count": 2.0, "label": null, "mode": 1.0, "ids": [1, 2]}),
        json!({"count": -3, "label": "x", "mode": "fast", "extra": true}),
    ];
    for args in accepted {
        assert_eq!(check_args(&checked, &args), Ok(()), "args {args}");
    }

    let rejected = [
        (json!({}), "arguments.count: is required"),
        (json!({"count": 1.5}), "arguments.count: must be integer"),
        (
            json!({"count": 1, "label": 2}),
            "arguments.label: must be string or null",
        ),
        (
            json!({"count": 1, "mode": "secret-value"}),
            "arguments.mode: must be one of the enum values",
        ),
        (
            json!({"count": 1, "ids": [1, "x"]}),
            "arguments.ids[1]: must be integer",
        ),
        (json!([]), "arguments: must be object"),
    ];
    for (args, message) in rejected {
        assert_eq!(
            check_args(&checked, &args),
            Err(message.to_owned()),
            "args {args}"
        );
    }
}

#[test]
fn additional_properties_schema_checks_extra_keys() {
    let checked = schema(json!({
        "type": "object",
        "properties": {"name": {"type": "string"}},
        "additionalProperties": {"type": "integer"},
    }));

    assert_eq!(check_args(&checked, &json!({"name": "n", "x": 1})), Ok(()));
    assert_eq!(
        check_args(&checked, &json!({"x": "a"})),
        Err("arguments.x: must be integer".to_owned())
    );
}

#[test]
fn additional_properties_false_rejects_extra() {
    let checked = schema(json!({
        "type": "object",
        "properties": {"name": {"type": "string"}},
        "additionalProperties": false,
    }));

    assert_eq!(check_args(&checked, &json!({"name": "n"})), Ok(()));
    assert_eq!(
        check_args(&checked, &json!({"name": "n", "x": 1})),
        Err("arguments.x: is not allowed".to_owned())
    );
}
