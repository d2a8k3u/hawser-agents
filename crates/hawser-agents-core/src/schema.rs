use std::collections::BTreeMap;

use serde_json::{Map, Value};

use crate::canonical::{self, Canonical};
use crate::protocol::{CoreError, Path, invalid_input};
use crate::runtime::check_payload_depth;

const IGNORED_ANNOTATIONS: [&str; 3] = ["default", "description", "title"];
const OBJECT_TYPE: &str = "object";

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum JsonType {
    Object,
    Array,
    String,
    Integer,
    Number,
    Boolean,
    Null,
}

impl JsonType {
    const ALL: [JsonType; 7] = [
        JsonType::Object,
        JsonType::Array,
        JsonType::String,
        JsonType::Integer,
        JsonType::Number,
        JsonType::Boolean,
        JsonType::Null,
    ];

    fn name(self) -> &'static str {
        match self {
            JsonType::Object => "object",
            JsonType::Array => "array",
            JsonType::String => "string",
            JsonType::Integer => "integer",
            JsonType::Number => "number",
            JsonType::Boolean => "boolean",
            JsonType::Null => "null",
        }
    }

    fn from_name(name: &str) -> Option<JsonType> {
        JsonType::ALL
            .into_iter()
            .find(|json_type| json_type.name() == name)
    }

    fn matches(self, value: &Value) -> bool {
        match (self, value) {
            (JsonType::Integer, Value::Number(number)) => canonical::is_integer(number),
            (JsonType::Object, Value::Object(_))
            | (JsonType::Array, Value::Array(_))
            | (JsonType::String, Value::String(_))
            | (JsonType::Number, Value::Number(_))
            | (JsonType::Boolean, Value::Bool(_))
            | (JsonType::Null, Value::Null) => true,
            _ => false,
        }
    }
}

#[derive(Debug, Default, PartialEq, Eq)]
enum AdditionalProperties {
    #[default]
    Allowed,
    Forbidden,
    Checked(Box<Schema>),
}

#[derive(Debug, Default, PartialEq, Eq)]
pub struct Schema {
    types: Option<Vec<JsonType>>,
    properties: BTreeMap<String, Schema>,
    required: Vec<String>,
    items: Option<Box<Schema>>,
    allowed_values: Option<Vec<Canonical>>,
    additional_properties: AdditionalProperties,
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum UnknownKeywords {
    Rejected,
    Skipped,
}

pub fn check_schema(value: &Value, path: &Path) -> Result<Schema, CoreError> {
    parse_schema(value, path, UnknownKeywords::Rejected)
}

pub fn check_external(value: &Value, path: &Path) -> Result<Schema, CoreError> {
    check_payload_depth(value, path)?;
    if value.get("type") != Some(&Value::from(OBJECT_TYPE)) {
        return Err(invalid_input(&path.key("type"), r#"must be "object""#));
    }
    parse_schema(value, path, UnknownKeywords::Skipped)
}

fn parse_schema(value: &Value, path: &Path, unknown: UnknownKeywords) -> Result<Schema, CoreError> {
    let members = value
        .as_object()
        .ok_or_else(|| invalid_input(path, "must be an object"))?;
    let mut schema = Schema::default();
    for (keyword, member) in members {
        let keyword_path = path.key(keyword);
        match keyword.as_str() {
            "type" => schema.types = Some(parse_types(member, &keyword_path)?),
            "properties" => {
                schema.properties = parse_properties(member, &keyword_path, unknown)?;
            }
            "required" => schema.required = parse_required(member, &keyword_path)?,
            "items" => {
                schema.items = Some(Box::new(parse_schema(member, &keyword_path, unknown)?));
            }
            "enum" => schema.allowed_values = Some(parse_enum(member, &keyword_path)?),
            "additionalProperties" => {
                schema.additional_properties =
                    parse_additional_properties(member, &keyword_path, unknown)?;
            }
            annotation if IGNORED_ANNOTATIONS.contains(&annotation) => {}
            _ if unknown == UnknownKeywords::Skipped => {}
            _ => return Err(invalid_input(&keyword_path, "unsupported schema keyword")),
        }
    }
    Ok(schema)
}

fn parse_types(value: &Value, path: &Path) -> Result<Vec<JsonType>, CoreError> {
    let type_named = |name: &str, path: &Path| {
        JsonType::from_name(name).ok_or_else(|| invalid_input(path, "unsupported type"))
    };
    match value {
        Value::String(name) => Ok(vec![type_named(name, path)?]),
        Value::Array(names) => names
            .iter()
            .enumerate()
            .map(|(index, name)| {
                let name_path = path.index(index);
                let name = name
                    .as_str()
                    .ok_or_else(|| invalid_input(&name_path, "must be a string"))?;
                type_named(name, &name_path)
            })
            .collect(),
        _ => Err(invalid_input(path, "must be a string or an array")),
    }
}

fn parse_properties(
    value: &Value,
    path: &Path,
    unknown: UnknownKeywords,
) -> Result<BTreeMap<String, Schema>, CoreError> {
    value
        .as_object()
        .ok_or_else(|| invalid_input(path, "must be an object"))?
        .iter()
        .map(|(name, property)| {
            Ok((
                name.clone(),
                parse_schema(property, &path.key(name), unknown)?,
            ))
        })
        .collect()
}

fn parse_required(value: &Value, path: &Path) -> Result<Vec<String>, CoreError> {
    value
        .as_array()
        .ok_or_else(|| invalid_input(path, "must be an array"))?
        .iter()
        .enumerate()
        .map(|(index, name)| {
            name.as_str()
                .map(str::to_owned)
                .ok_or_else(|| invalid_input(&path.index(index), "must be a string"))
        })
        .collect()
}

fn parse_enum(value: &Value, path: &Path) -> Result<Vec<Canonical>, CoreError> {
    let values = value
        .as_array()
        .ok_or_else(|| invalid_input(path, "must be an array"))?;
    Ok(values.iter().map(canonical::encode).collect())
}

fn parse_additional_properties(
    value: &Value,
    path: &Path,
    unknown: UnknownKeywords,
) -> Result<AdditionalProperties, CoreError> {
    match value {
        Value::Bool(true) => Ok(AdditionalProperties::Allowed),
        Value::Bool(false) => Ok(AdditionalProperties::Forbidden),
        Value::Object(_) => Ok(AdditionalProperties::Checked(Box::new(parse_schema(
            value, path, unknown,
        )?))),
        _ => Err(invalid_input(path, "must be a boolean or an object")),
    }
}

pub fn check_args(schema: &Schema, args: &Value) -> Result<(), String> {
    let root = Path::Root;
    check_value(schema, args, &root.key("arguments")).map_err(|error| error.message)
}

fn check_value(schema: &Schema, value: &Value, path: &Path) -> Result<(), CoreError> {
    if let Some(types) = &schema.types
        && !types.iter().any(|json_type| json_type.matches(value))
    {
        let names: Vec<&str> = types.iter().map(|json_type| json_type.name()).collect();
        return Err(invalid_input(
            path,
            &format!("must be {}", names.join(" or ")),
        ));
    }
    if let Some(allowed_values) = &schema.allowed_values
        && !allowed_values.contains(&canonical::encode(value))
    {
        return Err(invalid_input(path, "must be one of the enum values"));
    }
    match value {
        Value::Object(members) => check_members(schema, members, path),
        Value::Array(items) => match &schema.items {
            Some(item_schema) => items
                .iter()
                .enumerate()
                .try_for_each(|(index, item)| check_value(item_schema, item, &path.index(index))),
            None => Ok(()),
        },
        _ => Ok(()),
    }
}

fn check_members(
    schema: &Schema,
    members: &Map<String, Value>,
    path: &Path,
) -> Result<(), CoreError> {
    if let Some(missing) = schema
        .required
        .iter()
        .find(|name| !members.contains_key(name.as_str()))
    {
        return Err(invalid_input(&path.key(missing), "is required"));
    }
    members.iter().try_for_each(|(name, member)| {
        let member_path = path.key(name);
        match (schema.properties.get(name), &schema.additional_properties) {
            (Some(property), _) => check_value(property, member, &member_path),
            (None, AdditionalProperties::Allowed) => Ok(()),
            (None, AdditionalProperties::Forbidden) => {
                Err(invalid_input(&member_path, "is not allowed"))
            }
            (None, AdditionalProperties::Checked(extra)) => {
                check_value(extra, member, &member_path)
            }
        }
    })
}
