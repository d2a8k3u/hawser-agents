use serde_json::{Value, json};

use crate::driver::{ToolCall, ToolOutcome};

pub const HISTORY_TOOL_OUTPUT_MIN_BYTES: usize = 16_384;

const RECORD_NOTE: &str = "he said \"hi\"\nline 2 café";
const RECORD_BASE_PRICE: f64 = 12.5;

pub fn fixture_tool(call: &ToolCall<'_>) -> ToolOutcome {
    match call.tool {
        "add" => add(call.arguments),
        "echo" => echo(call.arguments),
        "fail" => Err(fail_message(call.arguments)),
        other => Err(format!("no fixture tool named {other}")),
    }
}

fn add(arguments: &Value) -> ToolOutcome {
    let (Some(a), Some(b)) = (arguments["a"].as_i64(), arguments["b"].as_i64()) else {
        return Err("add: a and b must be integers".to_owned());
    };
    a.checked_add(b)
        .map(Value::from)
        .ok_or_else(|| "add: the sum is out of range".to_owned())
}

fn echo(arguments: &Value) -> ToolOutcome {
    arguments["text"]
        .as_str()
        .map(|text| json!({"text": text}))
        .ok_or_else(|| "echo: text must be a string".to_owned())
}

fn fail_message(arguments: &Value) -> String {
    arguments["message"]
        .as_str()
        .unwrap_or("fail: message must be a string")
        .to_owned()
}

pub fn records(min_bytes: usize) -> Value {
    let mut records = Vec::new();
    let mut encoded_bytes = 0;
    let mut id = 0;
    while encoded_bytes < min_bytes {
        let record = record(id);
        encoded_bytes += record.to_string().len() + 1;
        records.push(record);
        id += 1;
    }
    Value::Array(records)
}

fn record(id: u32) -> Value {
    json!({
        "id": id,
        "in_stock": id.is_multiple_of(2),
        "name": format!("item {id}"),
        "note": RECORD_NOTE,
        "price": RECORD_BASE_PRICE + f64::from(id),
        "tags": ["red", "large"],
    })
}
