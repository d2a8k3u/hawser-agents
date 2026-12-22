use std::collections::BTreeMap;

use serde_json::Value;

use crate::canonical::{self, Canonical, EMPTY_OBJECT};
use crate::codec::{
    Class, Decoded, Failure, Provider, Reply, RequestView, STATUS_BAD_REQUEST,
    STATUS_TOO_MANY_REQUESTS, SUCCESS_STATUSES, Stop, Usage, classify_status, failure,
    invalid_response, is_tool, retry_after_ms, sanitize_code, tool_content,
};
use crate::history::{Message, Piece};
use crate::protocol::{ToolOutcome, ToolSpec};

pub const PATH: &str = "/v1/messages";
pub const HEADERS: &[(&str, &str)] = &[
    ("anthropic-version", "2026-10-21"),
    ("content-type", "application/json"),
];

const SPEND_LIMIT_CODE: &str = "enforced_spend_limit_reached";
const DETAILS_ERROR_CODE: &str = "/details/error_code";
const OVERLOADED_ERROR: &str = "overloaded_error";
const API_ERROR: &str = "api_error";
const RATE_LIMIT_ERROR: &str = "rate_limit_error";
const PROMPT_TOO_LONG_PREFIX: &str = "prompt is too long";
const REASONING_EXTRACTION_CATEGORY: &str = "reasoning_extraction";
const USER_ROLE: &str = "user";
const ASSISTANT_ROLE: &str = "assistant";

pub fn encode(view: &RequestView) -> Canonical {
    let max_tokens = view.entry.max_output_tokens.to_string();
    let messages = encode_messages(view.messages);
    let model = canonical::string(&view.entry.model);
    let system = (!view.instructions.is_empty()).then(|| canonical::string(view.instructions));
    let tools = (!view.tools.is_empty()).then(|| encode_tools(view.tools));
    let mut members = vec![
        ("max_tokens", max_tokens.as_str()),
        ("messages", messages.as_str()),
        ("model", model.as_str()),
    ];
    if view.stream {
        members.push(("stream", "true"));
    }
    if let Some(system) = &system {
        members.push(("system", system.as_str()));
    }
    if let Some(tools) = &tools {
        members.push(("tools", tools.as_str()));
    }
    canonical::object(&members)
}

pub fn decode(status: u16, headers: &BTreeMap<String, String>, body: &str, now_ms: u64) -> Decoded {
    if !SUCCESS_STATUSES.contains(&status) {
        return decode_error(status, headers, body, now_ms);
    }
    match serde_json::from_str(body) {
        Ok(reply) => decode_reply(status, &reply),
        Err(_) => invalid_response(status),
    }
}

pub(super) fn decode_reply(status: u16, reply: &Value) -> Decoded {
    decode_success(status, reply).unwrap_or_else(|| invalid_response(status))
}

pub(super) fn stream_error(
    status: u16,
    headers: &BTreeMap<String, String>,
    error: &Value,
    now_ms: u64,
) -> Decoded {
    let class = match error.get("type").and_then(Value::as_str) {
        Some(OVERLOADED_ERROR) => Class::Overloaded,
        Some(API_ERROR) => Class::ServerError,
        Some(RATE_LIMIT_ERROR) => Class::RateLimited,
        _ => Class::Rejected,
    };
    Decoded::Failure {
        failure: Failure {
            class,
            status: Some(status),
            code: error_code(error),
            retry_after_ms: retry_after_ms(headers, now_ms),
            usage: None,
        },
        text: error_message(error).map(str::to_owned),
    }
}

fn encode_messages(messages: &[Message]) -> Canonical {
    let turns: Vec<Canonical> = messages
        .chunk_by(|left, right| is_tool(left) && is_tool(right))
        .map(encode_turn)
        .collect();
    canonical::array_of(&turns)
}

fn encode_turn(turn: &[Message]) -> Canonical {
    match turn {
        [Message::User { text, .. }] => role_message(USER_ROLE, &[text_block(text)]),
        [Message::Assistant { parts, .. }] => {
            let blocks: Vec<Canonical> = parts.iter().filter_map(assistant_block).collect();
            role_message(ASSISTANT_ROLE, &blocks)
        }
        tool_messages => {
            let blocks: Vec<Canonical> = tool_messages.iter().map(tool_result_block).collect();
            role_message(USER_ROLE, &blocks)
        }
    }
}

fn role_message(role: &str, blocks: &[Canonical]) -> Canonical {
    canonical::object(&[
        ("content", canonical::array_of(blocks).as_str()),
        ("role", canonical::string(role).as_str()),
    ])
}

fn assistant_block(piece: &Piece) -> Option<Canonical> {
    match piece {
        Piece::Text(text) if text.is_empty() => None,
        Piece::Text(text) => Some(text_block(text)),
        Piece::ToolCall {
            id,
            name,
            arguments,
        } => {
            let input = if arguments.is_object() {
                arguments.as_str()
            } else {
                EMPTY_OBJECT
            };
            Some(canonical::object(&[
                ("id", canonical::string(id).as_str()),
                ("input", input),
                ("name", canonical::string(name).as_str()),
                ("type", canonical::string("tool_use").as_str()),
            ]))
        }
        Piece::Opaque {
            provider: Provider::Anthropic,
            value,
        } => Some(value.clone()),
        Piece::Opaque { .. } => None,
    }
}

fn tool_result_block(message: &Message) -> Canonical {
    let Message::Tool {
        call_id, outcome, ..
    } = message
    else {
        unreachable!("only consecutive tool messages share a turn");
    };
    let content = canonical::string(&tool_content(outcome));
    let tool_use_id = canonical::string(call_id);
    let kind = canonical::string("tool_result");
    match outcome {
        ToolOutcome::Output(_) => canonical::object(&[
            ("content", content.as_str()),
            ("tool_use_id", tool_use_id.as_str()),
            ("type", kind.as_str()),
        ]),
        ToolOutcome::Error { .. } => canonical::object(&[
            ("content", content.as_str()),
            ("is_error", "true"),
            ("tool_use_id", tool_use_id.as_str()),
            ("type", kind.as_str()),
        ]),
    }
}

fn text_block(text: &str) -> Canonical {
    canonical::object(&[
        ("text", canonical::string(text).as_str()),
        ("type", canonical::string("text").as_str()),
    ])
}

fn encode_tools(tools: &[&ToolSpec]) -> Canonical {
    let tools: Vec<Canonical> = tools
        .iter()
        .map(|tool| {
            canonical::object(&[
                ("description", canonical::string(&tool.description).as_str()),
                ("input_schema", tool.parameters.as_str()),
                ("name", canonical::string(&tool.name).as_str()),
            ])
        })
        .collect();
    canonical::array_of(&tools)
}

fn decode_success(status: u16, reply: &Value) -> Option<Decoded> {
    let usage = match reply.get("usage") {
        None | Some(Value::Null) => None,
        Some(usage) => Some(decode_usage(usage)?),
    };
    let stop = match reply.get("stop_reason")?.as_str()? {
        "end_turn" | "tool_use" | "stop_sequence" => Stop::End,
        "max_tokens" => Stop::Truncated,
        "model_context_window_exceeded" => {
            return Some(failure(Class::ContextOverflow, status, None, None, usage));
        }
        "refusal" => return Some(refusal(status, reply, usage)),
        _ => return None,
    };
    let parts = reply
        .get("content")?
        .as_array()?
        .iter()
        .map(decode_block)
        .collect::<Option<Vec<Piece>>>()?;
    Some(Decoded::Reply(Reply { parts, stop, usage }))
}

fn decode_usage(usage: &Value) -> Option<Usage> {
    let input_tokens = usage.get("input_tokens")?.as_u64()?;
    let output_tokens = usage.get("output_tokens")?.as_u64()?;
    let cache_read = optional_count(usage, "cache_read_input_tokens")?;
    let cache_creation = optional_count(usage, "cache_creation_input_tokens")?;
    Some(Usage {
        input_tokens: input_tokens
            .checked_add(cache_read)?
            .checked_add(cache_creation)?,
        output_tokens,
        estimated: false,
    })
}

fn optional_count(usage: &Value, field: &str) -> Option<u64> {
    match usage.get(field) {
        None | Some(Value::Null) => Some(0),
        Some(count) => count.as_u64(),
    }
}

fn refusal(status: u16, reply: &Value, usage: Option<Usage>) -> Decoded {
    let category = reply
        .pointer("/stop_details/category")
        .and_then(Value::as_str);
    let class = if category == Some(REASONING_EXTRACTION_CATEGORY) {
        Class::Rejected
    } else {
        Class::Refused
    };
    failure(class, status, category.and_then(sanitize_code), None, usage)
}

fn decode_block(block: &Value) -> Option<Piece> {
    let text_field = |name: &str| block.get(name)?.as_str().map(str::to_owned);
    match block.get("type")?.as_str()? {
        "text" => Some(Piece::Text(text_field("text")?)),
        "tool_use" => Some(Piece::ToolCall {
            id: text_field("id")?,
            name: text_field("name")?,
            arguments: canonical::encode(block.get("input")?),
        }),
        "thinking" | "redacted_thinking" => Some(Piece::Opaque {
            provider: Provider::Anthropic,
            value: canonical::encode(block),
        }),
        _ => None,
    }
}

fn decode_error(
    status: u16,
    headers: &BTreeMap<String, String>,
    body: &str,
    now_ms: u64,
) -> Decoded {
    let body: Option<Value> = serde_json::from_str(body).ok();
    let error = body.as_ref().and_then(|body| body.get("error"));
    let field = |pointer: &str| error?.pointer(pointer)?.as_str();
    let message = error.and_then(error_message);
    let prompt_too_long =
        message.is_some_and(|message| message.starts_with(PROMPT_TOO_LONG_PREFIX));
    let class = match status {
        STATUS_TOO_MANY_REQUESTS if field(DETAILS_ERROR_CODE) == Some(SPEND_LIMIT_CODE) => {
            Class::Rejected
        }
        STATUS_BAD_REQUEST if prompt_too_long => Class::ContextOverflow,
        _ => classify_status(status, headers),
    };
    Decoded::Failure {
        failure: Failure {
            class,
            status: Some(status),
            code: error.and_then(error_code),
            retry_after_ms: retry_after_ms(headers, now_ms),
            usage: None,
        },
        text: message.map(str::to_owned),
    }
}

fn error_message(error: &Value) -> Option<&str> {
    error.get("message")?.as_str()
}

fn error_code(error: &Value) -> Option<String> {
    let field = |pointer: &str| error.pointer(pointer)?.as_str();
    field(DETAILS_ERROR_CODE)
        .or(field("/type"))
        .and_then(sanitize_code)
}
