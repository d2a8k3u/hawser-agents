use std::collections::BTreeSet;

use serde_json::{Map, Value, json};

use crate::canonical::{self, Canonical};
use crate::protocol::{CoreError, Fields, Path, invalid_input};
use crate::schema::{Schema, check_external};

const EXPOSED_NAME_SEPARATOR: &str = "__";
const EXPOSED_NAME_MAX_LEN: usize = 64;
const TOOL_NAME_MAX_CHARS: usize = 128;
const DESCRIPTION_MAX_BYTES: usize = 16 * 1024;
const INPUT_SCHEMA_MAX_BYTES: usize = 64 * 1024;
const ANNOTATION: &str = "x-mcp-header";
const ANNOTATION_PLACE_RULE: &str = "must be on a property reached only through properties";
const ANNOTATION_TOKEN_RULE: &str = "must be a non-empty RFC 9110 token";
const ANNOTATION_TYPE_RULE: &str = "must be on a string, integer or boolean property";
const ANNOTATION_UNIQUE_RULE: &str = "must be case-insensitively unique";
const TOKEN_PUNCTUATION: &[u8] = b"!#$%&'*+-.^_`|~";
const NULL_TYPE: &str = "null";
const METHOD_HEADER: &str = "Mcp-Method";
const NAME_HEADER: &str = "Mcp-Name";
const PARAM_HEADER_PREFIX: &str = "Mcp-Param-";
const TOOLS_CALL_METHOD: &str = "tools/call";
const ARGUMENTS: &str = "arguments";
const MAX_SAFE_INTEGER: u64 = (1 << 53) - 1;
const VISIBLE_ASCII: std::ops::RangeInclusive<u8> = 0x20..=0x7E;
const BASE64_PREFIX: &str = "=?base64?";
const BASE64_SUFFIX: &str = "?=";
const BASE64_ALPHABET: &[u8; 64] =
    b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/";
const BASE64_PAD: char = '=';

pub struct Listing {
    pub tools: Vec<Canonical>,
    pub dropped: Vec<Dropped>,
}

pub struct Dropped {
    pub index: usize,
    pub tool: Option<String>,
    pub problem: String,
}

pub struct HeaderPlan {
    params: Vec<Param>,
}

struct Param {
    header: String,
    path: Vec<String>,
    kind: HeaderKind,
}

#[derive(Clone, Copy)]
enum HeaderKind {
    String,
    Integer,
    Boolean,
}

impl HeaderKind {
    fn from_name(name: &str) -> Option<HeaderKind> {
        match name {
            "string" => Some(HeaderKind::String),
            "integer" => Some(HeaderKind::Integer),
            "boolean" => Some(HeaderKind::Boolean),
            _ => None,
        }
    }

    fn of(schema: &Map<String, Value>) -> Option<HeaderKind> {
        match schema.get("type")? {
            Value::String(name) => HeaderKind::from_name(name),
            Value::Array(names) => match names.as_slice() {
                [Value::String(name)] => HeaderKind::from_name(name),
                [Value::String(first), Value::String(second)] if first == NULL_TYPE => {
                    HeaderKind::from_name(second)
                }
                [Value::String(first), Value::String(second)] if second == NULL_TYPE => {
                    HeaderKind::from_name(first)
                }
                _ => None,
            },
            _ => None,
        }
    }

    fn text(self, value: &Value) -> Result<String, &'static str> {
        match (self, value) {
            (HeaderKind::String, Value::String(text)) => Ok(header_value(text)),
            (HeaderKind::Integer, Value::Number(number)) => number
                .as_i64()
                .filter(|integer| integer.unsigned_abs() <= MAX_SAFE_INTEGER)
                .map(|integer| integer.to_string())
                .ok_or("must be an integer from -9007199254740991 to 9007199254740991"),
            (HeaderKind::Boolean, Value::Bool(flag)) => Ok(flag.to_string()),
            (HeaderKind::String, _) => Err("must be a string"),
            (HeaderKind::Integer, _) => Err("must be an integer"),
            (HeaderKind::Boolean, _) => Err("must be a boolean"),
        }
    }
}

impl Listing {
    pub fn to_canonical(&self) -> Canonical {
        let dropped: Vec<Value> = self
            .dropped
            .iter()
            .map(|dropped| {
                let mut entry = json!({"index": dropped.index, "problem": dropped.problem});
                if let Some(tool) = &dropped.tool {
                    entry["tool"] = Value::from(tool.as_str());
                }
                entry
            })
            .collect();
        canonical::object(&[
            (
                "dropped",
                canonical::encode(&Value::Array(dropped)).as_str(),
            ),
            ("tools", canonical::array_of(&self.tools).as_str()),
        ])
    }
}

pub fn normalize_tools(server: &str, tools: &[Value]) -> Listing {
    let root = Path::Root;
    let tools_path = root.key("tools");
    let mut listing = Listing {
        tools: Vec::new(),
        dropped: Vec::new(),
    };
    for (index, tool) in tools.iter().enumerate() {
        match listed_spec(server, tool, &tools_path.index(index)) {
            Ok(spec) => listing.tools.push(spec),
            Err(error) => listing.dropped.push(Dropped {
                index,
                tool: tool.get("name").and_then(Value::as_str).map(str::to_owned),
                problem: error.message,
            }),
        }
    }
    listing
}

fn listed_spec(server: &str, tool: &Value, path: &Path) -> Result<Canonical, CoreError> {
    let fields = Fields::of(tool, path)?;
    let name = fields.string("name")?;
    check_tool_name(name, &path.key("name"))?;
    let description = fields.optional_string("description")?.unwrap_or_default();
    check_description(description, &path.key("description"))?;
    let input_schema = fields.required("inputSchema")?;
    check_parameters(input_schema, &path.key("inputSchema"))?;
    Ok(canonical::encode(&json!({
        "description": description,
        "mcp": {"server": server, "tool": name},
        "parameters": input_schema,
    })))
}

pub(crate) fn check_tool_name(name: &str, path: &Path) -> Result<(), CoreError> {
    if (1..=TOOL_NAME_MAX_CHARS).contains(&name.chars().count()) {
        Ok(())
    } else {
        Err(invalid_input(
            path,
            &format!("must be 1 to {TOOL_NAME_MAX_CHARS} characters"),
        ))
    }
}

pub(crate) fn check_description(description: &str, path: &Path) -> Result<(), CoreError> {
    if description.len() <= DESCRIPTION_MAX_BYTES {
        Ok(())
    } else {
        Err(invalid_input(
            path,
            &format!("must be at most {DESCRIPTION_MAX_BYTES} bytes"),
        ))
    }
}

pub(crate) fn check_parameters(
    parameters: &Value,
    path: &Path,
) -> Result<(Schema, HeaderPlan), CoreError> {
    if canonical::encode(parameters).as_str().len() > INPUT_SCHEMA_MAX_BYTES {
        return Err(invalid_input(
            path,
            &format!("must be at most {INPUT_SCHEMA_MAX_BYTES} bytes"),
        ));
    }
    let schema = check_external(parameters, path)?;
    let plan = header_plan(parameters, path)?;
    Ok((schema, plan))
}

pub fn exposed_name(server: &str, tool: &str) -> Result<String, String> {
    let tool: String = tool
        .chars()
        .map(|char| match char {
            'A'..='Z' | 'a'..='z' | '0'..='9' | '_' | '-' => char,
            _ => '_',
        })
        .collect();
    let name = format!("{server}{EXPOSED_NAME_SEPARATOR}{tool}");
    if name.len() <= EXPOSED_NAME_MAX_LEN {
        Ok(name)
    } else {
        Err(format!(
            "maps to an exposed name longer than {EXPOSED_NAME_MAX_LEN} characters"
        ))
    }
}

pub(crate) fn exposed_server(exposed: &str) -> Option<&str> {
    exposed
        .split_once(EXPOSED_NAME_SEPARATOR)
        .filter(|(_, tool)| !tool.is_empty())
        .map(|(server, _)| server)
}

pub fn header_plan(input_schema: &Value, path: &Path) -> Result<HeaderPlan, CoreError> {
    let mut annotations = Annotations {
        params: Vec::new(),
        lowercase_names: BTreeSet::new(),
    };
    annotations.collect(input_schema, path, Some(&[]))?;
    Ok(HeaderPlan {
        params: annotations.params,
    })
}

struct Annotations {
    params: Vec<Param>,
    lowercase_names: BTreeSet<String>,
}

impl Annotations {
    fn collect(
        &mut self,
        node: &Value,
        path: &Path,
        route: Option<&[String]>,
    ) -> Result<(), CoreError> {
        match node {
            Value::Object(members) => {
                if let Some(annotation) = members.get(ANNOTATION) {
                    self.add(annotation, members, route, &path.key(ANNOTATION))?;
                }
                for (key, member) in members {
                    let member_path = path.key(key);
                    match (key.as_str(), member) {
                        (ANNOTATION, _) => {}
                        ("properties", Value::Object(properties)) => {
                            for (name, property) in properties {
                                let property_route =
                                    route.map(|route| [route, std::slice::from_ref(name)].concat());
                                self.collect(
                                    property,
                                    &member_path.key(name),
                                    property_route.as_deref(),
                                )?;
                            }
                        }
                        _ => self.collect(member, &member_path, None)?,
                    }
                }
                Ok(())
            }
            Value::Array(items) => items
                .iter()
                .enumerate()
                .try_for_each(|(index, item)| self.collect(item, &path.index(index), None)),
            _ => Ok(()),
        }
    }

    fn add(
        &mut self,
        annotation: &Value,
        schema: &Map<String, Value>,
        route: Option<&[String]>,
        path: &Path,
    ) -> Result<(), CoreError> {
        let route = route
            .filter(|route| !route.is_empty())
            .ok_or_else(|| invalid_input(path, ANNOTATION_PLACE_RULE))?;
        let name = annotation
            .as_str()
            .filter(|name| is_token(name))
            .ok_or_else(|| invalid_input(path, ANNOTATION_TOKEN_RULE))?;
        let kind =
            HeaderKind::of(schema).ok_or_else(|| invalid_input(path, ANNOTATION_TYPE_RULE))?;
        if !self.lowercase_names.insert(name.to_ascii_lowercase()) {
            return Err(invalid_input(path, ANNOTATION_UNIQUE_RULE));
        }
        self.params.push(Param {
            header: format!("{PARAM_HEADER_PREFIX}{name}"),
            path: route.to_vec(),
            kind,
        });
        Ok(())
    }
}

fn is_token(text: &str) -> bool {
    !text.is_empty()
        && text
            .bytes()
            .all(|byte| byte.is_ascii_alphanumeric() || TOKEN_PUNCTUATION.contains(&byte))
}

pub fn mcp_headers(
    tool: &str,
    parameters: &Value,
    arguments: &Value,
    path: &Path,
) -> Result<Canonical, CoreError> {
    check_tool_name(tool, &path.key("tool"))?;
    let plan = header_plan(parameters, &path.key("parameters"))?;
    let headers = header_object(&plan, tool, arguments)
        .map_err(|problem| invalid_input(&path.key(ARGUMENTS), &problem))?;
    Ok(canonical::encode(&json!({"headers": headers})))
}

pub(crate) fn header_object(
    plan: &HeaderPlan,
    tool: &str,
    arguments: &Value,
) -> Result<Map<String, Value>, String> {
    Ok(headers(plan, tool, arguments)?
        .into_iter()
        .map(|(name, value)| (name, Value::String(value)))
        .collect())
}

pub fn headers(
    plan: &HeaderPlan,
    tool: &str,
    arguments: &Value,
) -> Result<Vec<(String, String)>, String> {
    let mut headers = vec![
        (METHOD_HEADER.to_owned(), TOOLS_CALL_METHOD.to_owned()),
        (NAME_HEADER.to_owned(), header_value(tool)),
    ];
    for param in &plan.params {
        let value = param
            .path
            .iter()
            .try_fold(arguments, |value, key| value.as_object()?.get(key));
        let Some(value) = value.filter(|value| !value.is_null()) else {
            continue;
        };
        let text = param
            .kind
            .text(value)
            .map_err(|rule| format!("{ARGUMENTS}.{}: {rule}", param.path.join(".")))?;
        headers.push((param.header.clone(), text));
    }
    Ok(headers)
}

pub fn header_value(text: &str) -> String {
    if is_plain_header_value(text) {
        text.to_owned()
    } else {
        format!("{BASE64_PREFIX}{}{BASE64_SUFFIX}", base64(text.as_bytes()))
    }
}

fn is_plain_header_value(text: &str) -> bool {
    let visible_ascii = text.bytes().all(|byte| VISIBLE_ASCII.contains(&byte));
    let edge_space = text.starts_with(' ') || text.ends_with(' ');
    let sentinel_shaped = text.starts_with(BASE64_PREFIX) && text.ends_with(BASE64_SUFFIX);
    visible_ascii && !edge_space && !sentinel_shaped
}

fn base64(bytes: &[u8]) -> String {
    let mut encoded = String::with_capacity(bytes.len().div_ceil(3) * 4);
    for chunk in bytes.chunks(3) {
        let byte_at = |index: usize| u32::from(chunk.get(index).copied().unwrap_or(0));
        let group = (byte_at(0) << 16) | (byte_at(1) << 8) | byte_at(2);
        let encoded_chars = chunk.len() + 1;
        for (position, shift) in [18, 12, 6, 0].into_iter().enumerate() {
            if position < encoded_chars {
                let sextet = ((group >> shift) & 0x3F) as usize;
                encoded.push(char::from(BASE64_ALPHABET[sextet]));
            } else {
                encoded.push(BASE64_PAD);
            }
        }
    }
    encoded
}
