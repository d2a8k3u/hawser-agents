use serde_json::{Number, Value, json};

use crate::canonical;
use crate::protocol::{
    CoreError, Fields, MemoryOp, Path, Route, TokenRule, ToolSpec, first_duplicate, invalid_input,
};
use crate::tree;

pub(crate) const NAMESPACE_TOKEN: TokenRule = TokenRule::new(64, "._-");
const ITEM_ID_TOKEN: TokenRule = TokenRule::new(128, "._:-");
pub const TOOL_COUNT: usize = 2;
const WRITE_TOOL: &str = "memory_write";
const SEARCH_TOOL: &str = "memory_search";
const WRITE_DESCRIPTION: &str = "Store facts in long-term memory";
const SEARCH_DESCRIPTION: &str = "Search long-term memory";
const DUPLICATE_ITEM_ID: &str = "duplicate item id";
const MAX_ITEMS: usize = 100;
const MEMORY_TEXT_MAX_BYTES: usize = 16 * 1024;
const METADATA_MAX_BYTES: usize = 4 * 1024;
const MAX_K: u8 = 50;
const FILTER_VALUE_RULE: &str = "must be a string, number or boolean";
const OBJECT_RULE: &str = "must be an object";

#[derive(Debug, PartialEq, Eq)]
pub struct MemoryRef {
    pub name: String,
    pub namespace: String,
}

pub fn tool_specs() -> [ToolSpec; TOOL_COUNT] {
    let write_parameters = json!({
        "type": "object",
        "properties": {
            "items": {
                "type": "array",
                "minItems": 1,
                "maxItems": MAX_ITEMS,
                "items": {
                    "type": "object",
                    "properties": {
                        "id": {"type": "string", "pattern": ITEM_ID_TOKEN.pattern()},
                        "text": {"type": "string"},
                        "metadata": {"type": "object"},
                    },
                    "required": ["text"],
                    "additionalProperties": false,
                },
            },
        },
        "required": ["items"],
        "additionalProperties": false,
    });
    let search_parameters = json!({
        "type": "object",
        "properties": {
            "query": {"type": "string"},
            "k": {"type": "integer", "minimum": 1, "maximum": MAX_K},
            "filter": {"type": "object"},
        },
        "required": ["query"],
        "additionalProperties": false,
    });
    [
        tool_spec(
            WRITE_TOOL,
            WRITE_DESCRIPTION,
            write_parameters,
            MemoryOp::Write,
        ),
        tool_spec(
            SEARCH_TOOL,
            SEARCH_DESCRIPTION,
            search_parameters,
            MemoryOp::Search,
        ),
    ]
}

fn tool_spec(name: &str, description: &str, parameters: Value, op: MemoryOp) -> ToolSpec {
    ToolSpec {
        name: name.to_owned(),
        description: description.to_owned(),
        parameters: canonical::encode(&parameters),
        requires_approval: false,
        at_most_once: false,
        route: Route::Memory { op },
        redact: Vec::new(),
    }
}

pub fn default_item_id(key: &str, index: usize) -> String {
    format!("m{:032x}:{index}", tree::fnv1a_128(key.as_bytes()))
}

pub fn check_items(items: &Value, path: &Path) -> Result<(), CoreError> {
    let items = items
        .as_array()
        .filter(|items| (1..=MAX_ITEMS).contains(&items.len()))
        .ok_or_else(|| invalid_input(path, &format!("must hold 1 to {MAX_ITEMS} items")))?;
    for (index, item) in items.iter().enumerate() {
        check_item(item, &path.index(index))?;
    }
    let ids = items
        .iter()
        .enumerate()
        .filter_map(|(index, item)| Some((index, item.get("id")?.as_str()?)));
    match first_duplicate(ids) {
        Some(index) => Err(invalid_input(
            &path.index(index).key("id"),
            DUPLICATE_ITEM_ID,
        )),
        None => Ok(()),
    }
}

fn check_item(item: &Value, path: &Path) -> Result<(), CoreError> {
    let fields = Fields::of(item, path)?;
    fields.reject_unknown(&["id", "metadata", "text"])?;
    check_text(fields.string("text")?, &path.key("text"))?;
    if let Some(metadata) = fields.optional("metadata") {
        check_metadata(metadata, &path.key("metadata"))?;
    }
    match fields.optional_string("id")? {
        Some(id) if !ITEM_ID_TOKEN.accepts(id) => {
            Err(invalid_input(&path.key("id"), &ITEM_ID_TOKEN.rule()))
        }
        _ => Ok(()),
    }
}

fn check_text(text: &str, path: &Path) -> Result<(), CoreError> {
    if text.len() > MEMORY_TEXT_MAX_BYTES {
        return Err(invalid_input(
            path,
            &format!("must be at most {MEMORY_TEXT_MAX_BYTES} bytes"),
        ));
    }
    Ok(())
}

fn check_metadata(metadata: &Value, path: &Path) -> Result<(), CoreError> {
    if !metadata.is_object() {
        return Err(invalid_input(path, OBJECT_RULE));
    }
    if canonical::encode(metadata).as_str().len() > METADATA_MAX_BYTES {
        return Err(invalid_input(
            path,
            &format!("must be at most {METADATA_MAX_BYTES} bytes as canonical JSON"),
        ));
    }
    Ok(())
}

pub fn check_query(args: &Value, path: &Path) -> Result<(), CoreError> {
    let fields = Fields::of(args, path)?;
    check_text(fields.string("query")?, &path.key("query"))?;
    if let Some(k) = fields.optional("k")
        && !is_k(k)
    {
        return Err(invalid_input(
            &path.key("k"),
            &format!("must be an integer from 1 to {MAX_K}"),
        ));
    }
    match fields.optional("filter") {
        Some(filter) => check_filter(filter, &path.key("filter")),
        None => Ok(()),
    }
}

fn is_k(value: &Value) -> bool {
    value
        .as_number()
        .filter(|number| canonical::is_integer(number))
        .and_then(Number::as_f64)
        .is_some_and(|k| (1.0..=f64::from(MAX_K)).contains(&k))
}

fn check_filter(filter: &Value, path: &Path) -> Result<(), CoreError> {
    let members = filter
        .as_object()
        .ok_or_else(|| invalid_input(path, OBJECT_RULE))?;
    let nested = members
        .iter()
        .find(|(_, value)| !matches!(value, Value::String(_) | Value::Number(_) | Value::Bool(_)));
    match nested {
        Some((key, _)) => Err(invalid_input(&path.key(key), FILTER_VALUE_RULE)),
        None => Ok(()),
    }
}

pub(crate) fn item_ids(items: &Value, key: &str) -> Vec<String> {
    items
        .as_array()
        .unwrap_or_else(|| panic!("verdict checked that memory items are an array"))
        .iter()
        .enumerate()
        .map(
            |(index, item)| match item.get("id").and_then(Value::as_str) {
                Some(id) => id.to_owned(),
                None => default_item_id(key, index),
            },
        )
        .collect()
}

pub(crate) fn parse_memory_ref(value: &Value, path: &Path) -> Result<MemoryRef, CoreError> {
    let fields = Fields::of(value, path)?;
    fields.reject_unknown(&["name", "namespace"])?;
    Ok(MemoryRef {
        namespace: fields.token("namespace", &NAMESPACE_TOKEN)?.to_owned(),
        name: fields.non_empty_string("name")?.to_owned(),
    })
}
