use std::collections::BTreeMap;

use serde::Deserialize;
use serde_json::Value;

use crate::canonical::{self, Canonical};
use crate::codec::openai::{provider_error, tool_arguments};
use crate::codec::{
    Class, Decoded, Provider, Reply, RequestView, SUCCESS_STATUSES, Stop, Usage, failure,
    invalid_response, sanitize_code, text_of, tool_content,
};
use crate::history::{Message, Piece};
use crate::protocol::{ToolOutcome, ToolSpec};

pub const PATH: &str = "/responses";

const INCLUDE_ENCRYPTED_REASONING: &str = r#"["reasoning.encrypted_content"]"#;
const FUNCTION_TYPE: &str = "function";
const FUNCTION_CALL_TYPE: &str = "function_call";
const FUNCTION_CALL_OUTPUT_TYPE: &str = "function_call_output";
const REASONING_TYPE: &str = "reasoning";
const USER_ROLE: &str = "user";
const ASSISTANT_ROLE: &str = "assistant";
const STATUS_COMPLETED: &str = "completed";
const STATUS_INCOMPLETE: &str = "incomplete";
const STATUS_FAILED: &str = "failed";
const INCOMPLETE_MAX_OUTPUT_TOKENS: &str = "max_output_tokens";
const INCOMPLETE_CONTENT_FILTER: &str = "content_filter";
const SERVER_ERROR_CODE: &str = "server_error";
const RATE_LIMIT_CODE: &str = "rate_limit_exceeded";
const REFUSAL_CODES: [&str; 2] = ["bio_policy", "misalignment_policy_violation"];

pub fn encode(view: &RequestView) -> Canonical {
    let input: Vec<Canonical> = view
        .messages
        .iter()
        .flat_map(|message| input_items(message, &view.entry.model))
        .collect();
    let input = canonical::array_of(&input);
    let instructions =
        (!view.instructions.is_empty()).then(|| canonical::string(view.instructions));
    let max_output_tokens = view.entry.max_output_tokens.to_string();
    let model = canonical::string(&view.entry.model);
    let tools = (!view.tools.is_empty()).then(|| encode_tools(view.tools));
    canonical::sparse_object(&[
        ("include", Some(INCLUDE_ENCRYPTED_REASONING)),
        ("input", Some(input.as_str())),
        ("instructions", instructions.as_ref().map(Canonical::as_str)),
        ("max_output_tokens", Some(max_output_tokens.as_str())),
        ("model", Some(model.as_str())),
        ("store", Some("false")),
        ("stream", view.stream.then_some("true")),
        ("tools", tools.as_ref().map(Canonical::as_str)),
    ])
}

pub fn decode(
    model: &str,
    status: u16,
    headers: &BTreeMap<String, String>,
    body: &str,
    now_ms: u64,
) -> Decoded {
    if !SUCCESS_STATUSES.contains(&status) {
        return provider_error(status, headers, body, now_ms);
    }
    match serde_json::from_str(body) {
        Ok(response) => decode_response(model, status, response),
        Err(_) => invalid_response(status),
    }
}

pub(super) fn decode_response(model: &str, status: u16, response: Value) -> Decoded {
    let Ok(response) = serde_json::from_value::<WireResponse>(response) else {
        return invalid_response(status);
    };
    let usage = response.usage.map(|usage| Usage {
        input_tokens: usage.input_tokens,
        output_tokens: usage.output_tokens,
        estimated: false,
    });
    let stop = match response.status.as_str() {
        STATUS_COMPLETED => Stop::End,
        STATUS_INCOMPLETE => {
            let reason = response
                .incomplete_details
                .and_then(|details| details.reason);
            match reason.as_deref() {
                Some(INCOMPLETE_MAX_OUTPUT_TOKENS) => Stop::Truncated,
                Some(INCOMPLETE_CONTENT_FILTER) => {
                    return failure(Class::Refused, status, None, None, usage);
                }
                reason => {
                    let code = reason.and_then(sanitize_code);
                    return failure(Class::InvalidResponse, status, code, None, usage);
                }
            }
        }
        STATUS_FAILED => return failed(status, response.error.as_ref(), usage),
        _ => return failure(Class::InvalidResponse, status, None, None, usage),
    };
    let Some(parts) = output_parts(model, response.output) else {
        return invalid_response(status);
    };
    if parts.contains(&Part::Refusal) {
        return failure(Class::Refused, status, None, None, usage);
    }
    let parts = parts
        .into_iter()
        .filter_map(|part| match part {
            Part::Piece(piece) => Some(piece),
            Part::Refusal => None,
        })
        .collect();
    Decoded::Reply(Reply { parts, stop, usage })
}

fn input_items(message: &Message, model: &str) -> Vec<Canonical> {
    match message {
        Message::User { text, .. } => vec![role_message(USER_ROLE, text)],
        Message::Assistant { parts, .. } => assistant_items(parts, model),
        Message::Tool {
            call_id, outcome, ..
        } => vec![function_call_output(call_id, outcome)],
    }
}

fn assistant_items(parts: &[Piece], model: &str) -> Vec<Canonical> {
    let mut items = Vec::new();
    let mut text = String::new();
    for part in parts {
        let item = match part {
            Piece::Text(fragment) => {
                text.push_str(fragment);
                continue;
            }
            Piece::ToolCall {
                id,
                name,
                arguments,
            } => function_call(id, name, arguments),
            Piece::Opaque {
                provider: Provider::OpenAi,
                value,
            } => match own_reasoning(value, model) {
                Some(item) => item,
                None => continue,
            },
            Piece::Opaque { .. } => continue,
        };
        items.extend(assistant_text(&mut text));
        items.push(item);
    }
    items.extend(assistant_text(&mut text));
    items
}

fn assistant_text(text: &mut String) -> Option<Canonical> {
    let text = std::mem::take(text);
    (!text.is_empty()).then(|| role_message(ASSISTANT_ROLE, &text))
}

fn role_message(role: &str, text: &str) -> Canonical {
    canonical::object(&[
        ("content", canonical::string(text).as_str()),
        ("role", canonical::string(role).as_str()),
    ])
}

fn function_call(id: &str, name: &str, arguments: &Canonical) -> Canonical {
    canonical::object(&[
        ("arguments", canonical::string(&text_of(arguments)).as_str()),
        ("call_id", canonical::string(id).as_str()),
        ("name", canonical::string(name).as_str()),
        ("type", canonical::string(FUNCTION_CALL_TYPE).as_str()),
    ])
}

fn function_call_output(call_id: &str, outcome: &ToolOutcome) -> Canonical {
    canonical::object(&[
        ("call_id", canonical::string(call_id).as_str()),
        ("output", canonical::string(&tool_content(outcome)).as_str()),
        (
            "type",
            canonical::string(FUNCTION_CALL_OUTPUT_TYPE).as_str(),
        ),
    ])
}

fn own_reasoning(value: &Canonical, model: &str) -> Option<Canonical> {
    let reasoning = serde_json::from_str::<JournaledReasoning>(value.as_str()).ok()?;
    (reasoning.model == model).then(|| canonical::encode(&reasoning.item))
}

fn encode_tools(tools: &[&ToolSpec]) -> Canonical {
    let tools: Vec<Canonical> = tools
        .iter()
        .map(|tool| {
            canonical::object(&[
                ("description", canonical::string(&tool.description).as_str()),
                ("name", canonical::string(&tool.name).as_str()),
                ("parameters", tool.parameters.as_str()),
                ("strict", "false"),
                ("type", canonical::string(FUNCTION_TYPE).as_str()),
            ])
        })
        .collect();
    canonical::array_of(&tools)
}

pub(super) fn failed(status: u16, error: Option<&WireError>, usage: Option<Usage>) -> Decoded {
    let code = error.and_then(|error| error.code.as_deref());
    let class = match code {
        Some(SERVER_ERROR_CODE) => Class::ServerError,
        Some(RATE_LIMIT_CODE) => Class::RateLimited,
        Some(code) if REFUSAL_CODES.contains(&code) => Class::Refused,
        _ => Class::Rejected,
    };
    let text = error.and_then(|error| error.message.clone());
    failure(class, status, code.and_then(sanitize_code), text, usage)
}

#[derive(PartialEq)]
enum Part {
    Piece(Piece),
    Refusal,
}

fn output_parts(model: &str, output: Vec<Value>) -> Option<Vec<Part>> {
    let items = output
        .into_iter()
        .map(|item| item_parts(model, item))
        .collect::<Option<Vec<Vec<Part>>>>()?;
    Some(items.into_iter().flatten().collect())
}

fn item_parts(model: &str, item: Value) -> Option<Vec<Part>> {
    if item.get("type").and_then(Value::as_str) == Some(REASONING_TYPE) {
        return Some(vec![Part::Piece(reasoning_piece(model, &item))]);
    }
    let parts = match serde_json::from_value::<WireItem>(item).ok()? {
        WireItem::Message { content } => content
            .into_iter()
            .filter_map(|content| match content {
                WireContent::OutputText { text } => Some(Part::Piece(Piece::Text(text))),
                WireContent::Refusal {} => Some(Part::Refusal),
                WireContent::Other => None,
            })
            .collect(),
        WireItem::FunctionCall {
            arguments,
            call_id,
            name,
        } => vec![Part::Piece(Piece::ToolCall {
            id: call_id,
            name,
            arguments: tool_arguments(&arguments),
        })],
        WireItem::Other => Vec::new(),
    };
    Some(parts)
}

fn reasoning_piece(model: &str, item: &Value) -> Piece {
    Piece::Opaque {
        provider: Provider::OpenAi,
        value: canonical::object(&[
            ("item", canonical::encode(item).as_str()),
            ("model", canonical::string(model).as_str()),
        ]),
    }
}

#[derive(Deserialize)]
struct WireResponse {
    status: String,
    output: Vec<Value>,
    usage: Option<WireUsage>,
    error: Option<WireError>,
    incomplete_details: Option<WireIncompleteDetails>,
}

#[derive(Deserialize)]
struct WireUsage {
    input_tokens: u64,
    output_tokens: u64,
}

#[derive(Deserialize)]
pub(super) struct WireError {
    code: Option<String>,
    message: Option<String>,
}

#[derive(Deserialize)]
struct WireIncompleteDetails {
    reason: Option<String>,
}

#[derive(Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
enum WireItem {
    Message {
        content: Vec<WireContent>,
    },
    FunctionCall {
        arguments: String,
        call_id: String,
        name: String,
    },
    #[serde(other)]
    Other,
}

#[derive(Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
enum WireContent {
    OutputText {
        text: String,
    },
    Refusal {},
    #[serde(other)]
    Other,
}

#[derive(Deserialize)]
struct JournaledReasoning {
    item: Value,
    model: String,
}
