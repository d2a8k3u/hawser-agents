use std::collections::BTreeMap;

use serde::Deserialize;
use serde_json::Value;

use crate::canonical::{self, Canonical};
use crate::codec::{
    Class, Decoded, Failure, Reply, RequestView, STATUS_BAD_REQUEST, STATUS_TOO_MANY_REQUESTS,
    SUCCESS_STATUSES, Stop, Usage, classify_status, failure, invalid_response, retry_after_ms,
    sanitize_code, text_of, tool_content,
};
use crate::history::{Message, Piece};
use crate::protocol::{ToolOutcome, ToolSpec};
use crate::runtime::Api;

pub const PATH: &str = "/chat/completions";
pub(crate) const REASONING_EFFORT_NONE: &str = "none";

const FUNCTION_TYPE: &str = "function";
const INCLUDE_USAGE: &str = r#"{"include_usage":true}"#;
const FINISH_LENGTH: &str = "length";
const FINISH_CONTENT_FILTER: &str = "content_filter";
const BILLING_CODES: [&str; 2] = [
    "credit_balance_exhausted",
    "organization_usage_limit_exceeded",
];
const SPEND_LIMIT_CODE_SUFFIX: &str = "_spend_limit_exceeded";
const CONTEXT_LENGTH_CODE: &str = "context_length_exceeded";
const CONTEXT_LENGTH_PHRASE: &str = "context length";

#[derive(Clone, Copy, PartialEq, Eq)]
enum Dialect {
    OpenAi,
    Local,
}

impl Dialect {
    fn max_tokens_key(self) -> &'static str {
        match self {
            Dialect::OpenAi => "max_completion_tokens",
            Dialect::Local => "max_tokens",
        }
    }
}

pub fn encode(view: &RequestView) -> Canonical {
    encode_dialect(view, Dialect::OpenAi)
}

pub fn encode_local(view: &RequestView) -> Canonical {
    encode_dialect(view, Dialect::Local)
}

fn encode_dialect(view: &RequestView, dialect: Dialect) -> Canonical {
    let messages: Vec<Canonical> = system_message(view.instructions)
        .into_iter()
        .chain(view.messages.iter().map(message))
        .collect();
    let messages = canonical::array_of(&messages);
    let max_tokens = view.entry.max_output_tokens.to_string();
    let model = canonical::string(&view.entry.model);
    let reasoning_effort = canonical::string(REASONING_EFFORT_NONE);
    let tools: Vec<Canonical> = view.tools.iter().copied().map(tool).collect();
    let tools = canonical::array_of(&tools);

    let mut members = vec![
        (dialect.max_tokens_key(), max_tokens.as_str()),
        ("messages", messages.as_str()),
        ("model", model.as_str()),
    ];
    if dialect == Dialect::OpenAi && view.entry.api == Api::ChatEffortNone {
        members.push(("reasoning_effort", reasoning_effort.as_str()));
    }
    if view.stream {
        members.push(("stream", "true"));
        members.push(("stream_options", INCLUDE_USAGE));
    }
    if !view.tools.is_empty() {
        members.push(("tools", tools.as_str()));
    }
    canonical::object(&members)
}

pub fn decode(status: u16, headers: &BTreeMap<String, String>, body: &str, now_ms: u64) -> Decoded {
    if SUCCESS_STATUSES.contains(&status) {
        return decode_completion(status, body);
    }
    provider_error(status, headers, body, now_ms)
}

fn system_message(instructions: &str) -> Option<Canonical> {
    if instructions.is_empty() {
        return None;
    }
    Some(role_message("system", &canonical::string(instructions)))
}

fn message(message: &Message) -> Canonical {
    match message {
        Message::User { text, .. } => role_message("user", &canonical::string(text)),
        Message::Assistant { parts, .. } => assistant_message(parts),
        Message::Tool {
            call_id, outcome, ..
        } => tool_message(call_id, outcome),
    }
}

fn role_message(role: &str, content: &Canonical) -> Canonical {
    canonical::object(&[
        ("content", content.as_str()),
        ("role", canonical::string(role).as_str()),
    ])
}

fn assistant_message(parts: &[Piece]) -> Canonical {
    let text: String = parts
        .iter()
        .filter_map(|part| match part {
            Piece::Text(text) => Some(text.as_str()),
            _ => None,
        })
        .collect();
    let content = if text.is_empty() {
        canonical::encode(&serde_json::Value::Null)
    } else {
        canonical::string(&text)
    };
    let calls: Vec<Canonical> = parts
        .iter()
        .filter_map(|part| match part {
            Piece::ToolCall {
                id,
                name,
                arguments,
            } => Some(tool_call(id, name, arguments)),
            _ => None,
        })
        .collect();
    if calls.is_empty() {
        return role_message("assistant", &content);
    }
    canonical::object(&[
        ("content", content.as_str()),
        ("role", canonical::string("assistant").as_str()),
        ("tool_calls", canonical::array_of(&calls).as_str()),
    ])
}

fn tool_call(id: &str, name: &str, arguments: &Canonical) -> Canonical {
    let function = canonical::object(&[
        ("arguments", canonical::string(&text_of(arguments)).as_str()),
        ("name", canonical::string(name).as_str()),
    ]);
    canonical::object(&[
        ("function", function.as_str()),
        ("id", canonical::string(id).as_str()),
        ("type", canonical::string(FUNCTION_TYPE).as_str()),
    ])
}

fn tool_message(call_id: &str, outcome: &ToolOutcome) -> Canonical {
    canonical::object(&[
        (
            "content",
            canonical::string(&tool_content(outcome)).as_str(),
        ),
        ("role", canonical::string("tool").as_str()),
        ("tool_call_id", canonical::string(call_id).as_str()),
    ])
}

fn tool(spec: &ToolSpec) -> Canonical {
    let function = canonical::object(&[
        ("description", canonical::string(&spec.description).as_str()),
        ("name", canonical::string(&spec.name).as_str()),
        ("parameters", spec.parameters.as_str()),
    ]);
    canonical::object(&[
        ("function", function.as_str()),
        ("type", canonical::string(FUNCTION_TYPE).as_str()),
    ])
}

#[derive(Deserialize)]
struct Completion {
    choices: Vec<Choice>,
    usage: Option<WireUsage>,
}

#[derive(Deserialize)]
struct Choice {
    message: WireMessage,
    finish_reason: Option<String>,
}

#[derive(Deserialize)]
struct WireMessage {
    content: Option<String>,
    refusal: Option<String>,
    tool_calls: Option<Vec<WireToolCall>>,
}

#[derive(Deserialize)]
struct WireToolCall {
    id: String,
    #[serde(rename = "type")]
    kind: String,
    function: Option<WireFunction>,
}

#[derive(Deserialize)]
struct WireFunction {
    name: String,
    arguments: String,
}

#[derive(Deserialize)]
struct WireUsage {
    prompt_tokens: u64,
    completion_tokens: u64,
}

#[derive(Deserialize)]
struct ErrorBody {
    error: WireError,
}

#[derive(Deserialize)]
struct WireError {
    code: Option<String>,
    message: Option<String>,
}

fn decode_completion(status: u16, body: &str) -> Decoded {
    match serde_json::from_str::<Completion>(body) {
        Ok(completion) => decode_parsed(status, completion),
        Err(_) => invalid_response(status),
    }
}

pub(super) fn decode_reply(status: u16, reply: Value) -> Decoded {
    match serde_json::from_value::<Completion>(reply) {
        Ok(completion) => decode_parsed(status, completion),
        Err(_) => invalid_response(status),
    }
}

fn decode_parsed(status: u16, completion: Completion) -> Decoded {
    let usage = completion.usage.map(|usage| Usage {
        input_tokens: usage.prompt_tokens,
        output_tokens: usage.completion_tokens,
        estimated: false,
    });
    let Some(choice) = completion.choices.into_iter().next() else {
        return invalid_response(status);
    };
    let finish_reason = choice.finish_reason.as_deref();
    if finish_reason == Some(FINISH_CONTENT_FILTER) || choice.message.refusal.is_some() {
        return failure(Class::Refused, status, None, None, usage);
    }
    let stop = match finish_reason {
        Some(FINISH_LENGTH) => Stop::Truncated,
        _ => Stop::End,
    };
    match reply_parts(choice.message) {
        Some(parts) => Decoded::Reply(Reply { parts, stop, usage }),
        None => invalid_response(status),
    }
}

fn reply_parts(message: WireMessage) -> Option<Vec<Piece>> {
    let text = message
        .content
        .filter(|content| !content.is_empty())
        .map(Piece::Text);
    let calls = message
        .tool_calls
        .unwrap_or_default()
        .into_iter()
        .map(reply_tool_call)
        .collect::<Option<Vec<Piece>>>()?;
    Some(text.into_iter().chain(calls).collect())
}

fn reply_tool_call(call: WireToolCall) -> Option<Piece> {
    let function = call.function.filter(|_| call.kind == FUNCTION_TYPE)?;
    Some(Piece::ToolCall {
        id: call.id,
        name: function.name,
        arguments: tool_arguments(&function.arguments),
    })
}

pub(super) fn tool_arguments(text: &str) -> Canonical {
    match serde_json::from_str(text) {
        Ok(value) => canonical::encode(&value),
        Err(_) => canonical::string(text),
    }
}

pub(super) fn provider_error(
    status: u16,
    headers: &BTreeMap<String, String>,
    body: &str,
    now_ms: u64,
) -> Decoded {
    let error = serde_json::from_str::<ErrorBody>(body)
        .ok()
        .map(|body| body.error);
    let code = error.as_ref().and_then(|error| error.code.as_deref());
    let message = error.as_ref().and_then(|error| error.message.as_deref());
    Decoded::Failure {
        failure: Failure {
            class: error_class(status, headers, code, message),
            status: Some(status),
            code: code.and_then(sanitize_code),
            retry_after_ms: retry_after_ms(headers, now_ms),
            usage: None,
        },
        text: message.map(str::to_owned),
    }
}

fn error_class(
    status: u16,
    headers: &BTreeMap<String, String>,
    code: Option<&str>,
    message: Option<&str>,
) -> Class {
    if status == STATUS_TOO_MANY_REQUESTS && code.is_some_and(is_billing_code) {
        return Class::Rejected;
    }
    let context_overflow =
        code == Some(CONTEXT_LENGTH_CODE) || message.is_some_and(mentions_context_length);
    if status == STATUS_BAD_REQUEST && context_overflow {
        return Class::ContextOverflow;
    }
    classify_status(status, headers)
}

fn is_billing_code(code: &str) -> bool {
    BILLING_CODES.contains(&code) || code.ends_with(SPEND_LIMIT_CODE_SUFFIX)
}

fn mentions_context_length(message: &str) -> bool {
    message.to_ascii_lowercase().contains(CONTEXT_LENGTH_PHRASE)
}
