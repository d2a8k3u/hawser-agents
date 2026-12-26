use std::collections::BTreeMap;

use serde_json::Value;

use crate::canonical::{self, Canonical, EMPTY_OBJECT};
use crate::codec::{
    Class, Decoded, Failure, Provider, Reply, RequestView, SUCCESS_STATUSES, Stop, Usage,
    classify_status, failure, invalid_response, is_tool, present, retry_after_ms, sanitize_code,
};
use crate::history::{Message, Piece};
use crate::protocol::{ToolOutcome, ToolSpec};

const MODELS_PATH: &str = "/v1beta/models/";
const GENERATE_METHOD: &str = ":generateContent";
const STREAM_METHOD: &str = ":streamGenerateContent?alt=sse";
const CLIENT_CLOSED_REQUEST: u16 = 499;
const USER_ROLE: &str = "user";
const MODEL_ROLE: &str = "model";
const SIGNATURE_KEY: &str = "thoughtSignature";
const SKIP_SIGNATURE_VALIDATOR: &str = "skip_thought_signature_validator";
const FINISH_STOP: &str = "STOP";
const FINISH_MAX_TOKENS: &str = "MAX_TOKENS";
const FINISH_LANGUAGE: &str = "LANGUAGE";
const REFUSAL_REASONS: [&str; 6] = [
    "SAFETY",
    "RECITATION",
    "BLOCKLIST",
    "PROHIBITED_CONTENT",
    "SPII",
    "IMAGE_SAFETY",
];

pub fn path(model: &str, stream: bool) -> String {
    let method = if stream {
        STREAM_METHOD
    } else {
        GENERATE_METHOD
    };
    format!("{MODELS_PATH}{model}{method}")
}

pub fn encode(view: &RequestView) -> Canonical {
    let contents = encode_contents(view.messages);
    let max_output_tokens = view.entry.max_output_tokens.to_string();
    let generation_config = canonical::object(&[("maxOutputTokens", max_output_tokens.as_str())]);
    let system = (!view.instructions.is_empty()).then(|| {
        let text = text_part(view.instructions, None);
        canonical::object(&[("parts", canonical::array_of(&[text]).as_str())])
    });
    let tools = (!view.tools.is_empty()).then(|| encode_tools(view.tools));
    canonical::sparse_object(&[
        ("contents", Some(contents.as_str())),
        ("generationConfig", Some(generation_config.as_str())),
        ("systemInstruction", system.as_ref().map(Canonical::as_str)),
        ("tools", tools.as_ref().map(Canonical::as_str)),
    ])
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

fn encode_contents(messages: &[Message]) -> Canonical {
    let call_names: BTreeMap<&str, &str> = messages
        .iter()
        .filter_map(|message| match message {
            Message::Assistant { parts, .. } => Some(parts),
            _ => None,
        })
        .flatten()
        .filter_map(|piece| match piece {
            Piece::ToolCall { id, name, .. } => Some((id.as_str(), name.as_str())),
            _ => None,
        })
        .collect();
    let contents: Vec<Canonical> = messages
        .chunk_by(|left, right| is_tool(left) && is_tool(right))
        .map(|turn| encode_turn(turn, &call_names))
        .collect();
    canonical::array_of(&contents)
}

fn encode_turn(turn: &[Message], call_names: &BTreeMap<&str, &str>) -> Canonical {
    match turn {
        [Message::User { text, .. }] => content(USER_ROLE, &[text_part(text, None)]),
        [Message::Assistant { parts, .. }] => content(MODEL_ROLE, &model_parts(parts)),
        tool_messages => {
            let responses: Vec<Canonical> = tool_messages
                .iter()
                .map(|message| function_response(message, call_names))
                .collect();
            content(USER_ROLE, &responses)
        }
    }
}

fn content(role: &str, parts: &[Canonical]) -> Canonical {
    canonical::object(&[
        ("parts", canonical::array_of(parts).as_str()),
        ("role", canonical::string(role).as_str()),
    ])
}

struct WirePart<'a> {
    body: Body<'a>,
    signature: Option<Canonical>,
}

#[derive(Clone, Copy)]
enum Body<'a> {
    Text(&'a str),
    Call {
        id: &'a str,
        name: &'a str,
        arguments: &'a Canonical,
    },
    Thought(&'a Canonical),
}

fn model_parts(pieces: &[Piece]) -> Vec<Canonical> {
    let mut parts: Vec<WirePart> = Vec::with_capacity(pieces.len());
    for piece in pieces {
        let body = match piece {
            Piece::Text(text) => Body::Text(text),
            Piece::ToolCall {
                id,
                name,
                arguments,
            } => Body::Call {
                id,
                name,
                arguments,
            },
            Piece::Opaque {
                provider: Provider::Gemini,
                value,
            } => match carried_signature(value) {
                Some(signature) => {
                    fold_signature(&mut parts, signature);
                    continue;
                }
                None => Body::Thought(value),
            },
            Piece::Opaque { .. } => continue,
        };
        parts.push(WirePart {
            body,
            signature: None,
        });
    }
    if let Some(first_call) = parts
        .iter_mut()
        .find(|part| matches!(part.body, Body::Call { .. }))
    {
        first_call
            .signature
            .get_or_insert_with(|| canonical::string(SKIP_SIGNATURE_VALIDATOR));
    }
    parts.iter().filter_map(render_part).collect()
}

fn carried_signature(value: &Canonical) -> Option<Canonical> {
    let Value::Object(members) = value.to_value() else {
        return None;
    };
    match (members.len(), members.get(SIGNATURE_KEY)) {
        (1, Some(Value::String(signature))) => Some(canonical::string(signature)),
        _ => None,
    }
}

fn fold_signature(parts: &mut [WirePart], signature: Canonical) {
    if let Some(part) = parts.last_mut()
        && matches!(part.body, Body::Text(_) | Body::Call { .. })
    {
        part.signature = Some(signature);
    }
}

fn render_part(part: &WirePart) -> Option<Canonical> {
    let signature = part.signature.as_ref().map(Canonical::as_str);
    match part.body {
        Body::Text("") if signature.is_none() => None,
        Body::Text(text) => Some(text_part(text, signature)),
        Body::Call {
            id,
            name,
            arguments,
        } => {
            let args = if arguments.is_object() {
                arguments.as_str()
            } else {
                EMPTY_OBJECT
            };
            let function_call = canonical::object(&[
                ("args", args),
                ("id", canonical::string(id).as_str()),
                ("name", canonical::string(name).as_str()),
            ]);
            Some(canonical::sparse_object(&[
                ("functionCall", Some(function_call.as_str())),
                (SIGNATURE_KEY, signature),
            ]))
        }
        Body::Thought(value) => Some(value.clone()),
    }
}

fn text_part(text: &str, signature: Option<&str>) -> Canonical {
    canonical::sparse_object(&[
        ("text", Some(canonical::string(text).as_str())),
        (SIGNATURE_KEY, signature),
    ])
}

fn function_response(message: &Message, call_names: &BTreeMap<&str, &str>) -> Canonical {
    let Message::Tool {
        call_id, outcome, ..
    } = message
    else {
        unreachable!("only consecutive tool messages share a turn");
    };
    let name = call_names
        .get(call_id.as_str())
        .expect("a tool result follows the call it answers");
    let response = match outcome {
        ToolOutcome::Output(output) => canonical::object(&[("output", output.as_str())]),
        ToolOutcome::Error { message } => {
            canonical::object(&[("error", canonical::string(message).as_str())])
        }
    };
    let function_response = canonical::object(&[
        ("id", canonical::string(call_id).as_str()),
        ("name", canonical::string(name).as_str()),
        ("response", response.as_str()),
    ]);
    canonical::object(&[("functionResponse", function_response.as_str())])
}

fn encode_tools(tools: &[&ToolSpec]) -> Canonical {
    let declarations: Vec<Canonical> = tools
        .iter()
        .map(|tool| {
            canonical::object(&[
                ("description", canonical::string(&tool.description).as_str()),
                ("name", canonical::string(&tool.name).as_str()),
                ("parametersJsonSchema", tool.parameters.as_str()),
            ])
        })
        .collect();
    let tool = canonical::object(&[(
        "functionDeclarations",
        canonical::array_of(&declarations).as_str(),
    )]);
    canonical::array_of(&[tool])
}

fn decode_success(status: u16, reply: &Value) -> Option<Decoded> {
    let usage = match present(reply, "usageMetadata") {
        None => None,
        Some(metadata) => decode_usage(metadata)?,
    };
    if let Some(block_reason) =
        present(reply, "promptFeedback").and_then(|feedback| present(feedback, "blockReason"))
    {
        let code = sanitize_code(block_reason.as_str()?);
        return Some(failure(Class::Refused, status, code, None, usage));
    }
    let Some(candidate) = array_of(reply, "candidates")?.first() else {
        return Some(failure(Class::Refused, status, None, None, usage));
    };
    let parts = match present(candidate, "content") {
        None => &[][..],
        Some(content) => array_of(content, "parts")?,
    };
    let finish_reason = match present(candidate, "finishReason") {
        None => None,
        Some(reason) => Some(reason.as_str()?),
    };
    let calls_requested = parts.iter().any(|part| part.get("functionCall").is_some());
    let stop = match finish_reason {
        Some(FINISH_MAX_TOKENS) => Stop::Truncated,
        _ if calls_requested => Stop::End,
        Some(FINISH_STOP) => Stop::End,
        Some(reason) if REFUSAL_REASONS.contains(&reason) => {
            return Some(failure(
                Class::Refused,
                status,
                sanitize_code(reason),
                None,
                usage,
            ));
        }
        Some(FINISH_LANGUAGE) => {
            return Some(failure(
                Class::Rejected,
                status,
                sanitize_code(FINISH_LANGUAGE),
                None,
                usage,
            ));
        }
        _ => return None,
    };
    let parts = decode_parts(parts)?;
    Some(Decoded::Reply(Reply { parts, stop, usage }))
}

fn array_of<'a>(value: &'a Value, field: &str) -> Option<&'a [Value]> {
    match present(value, field) {
        None => Some(&[]),
        Some(items) => items.as_array().map(Vec::as_slice),
    }
}

fn decode_usage(metadata: &Value) -> Option<Option<Usage>> {
    let count = |field: &str| match present(metadata, field) {
        None => Some(None),
        Some(count) => count.as_u64().map(Some),
    };
    let prompt = count("promptTokenCount")?;
    let tool_use_prompt = count("toolUsePromptTokenCount")?.unwrap_or(0);
    let candidates = count("candidatesTokenCount")?.unwrap_or(0);
    let thoughts = count("thoughtsTokenCount")?.unwrap_or(0);
    let Some(prompt) = prompt else {
        return Some(None);
    };
    Some(Some(Usage {
        input_tokens: prompt.checked_add(tool_use_prompt)?,
        output_tokens: candidates.checked_add(thoughts)?,
        estimated: false,
    }))
}

fn decode_parts(parts: &[Value]) -> Option<Vec<Piece>> {
    let mut pieces = Vec::with_capacity(parts.len());
    for part in parts {
        let is_thought = match present(part, "thought") {
            None => false,
            Some(thought) => thought.as_bool()?,
        };
        if is_thought {
            pieces.push(gemini_opaque(canonical::encode(part)));
            continue;
        }
        if let Some(text) = present(part, "text") {
            push_text(&mut pieces, text.as_str()?);
        } else {
            pieces.push(decode_call(present(part, "functionCall")?)?);
        }
        if let Some(signature) = present(part, SIGNATURE_KEY) {
            let signature = canonical::string(signature.as_str()?);
            pieces.push(gemini_opaque(canonical::object(&[(
                SIGNATURE_KEY,
                signature.as_str(),
            )])));
        }
    }
    Some(pieces)
}

fn gemini_opaque(value: Canonical) -> Piece {
    Piece::Opaque {
        provider: Provider::Gemini,
        value,
    }
}

fn push_text(pieces: &mut Vec<Piece>, text: &str) {
    if text.is_empty() {
        return;
    }
    match pieces.last_mut() {
        Some(Piece::Text(previous)) => previous.push_str(text),
        _ => pieces.push(Piece::Text(text.to_owned())),
    }
}

pub(super) fn decode_call(call: &Value) -> Option<Piece> {
    let text_field = |name: &str| {
        present(call, name)?
            .as_str()
            .filter(|text| !text.is_empty())
            .map(str::to_owned)
    };
    let arguments = match present(call, "args") {
        None => canonical::object(&[]),
        Some(args) if args.is_object() => canonical::encode(args),
        Some(_) => return None,
    };
    Some(Piece::ToolCall {
        id: text_field("id")?,
        name: text_field("name")?,
        arguments,
    })
}

fn decode_error(
    status: u16,
    headers: &BTreeMap<String, String>,
    body: &str,
    now_ms: u64,
) -> Decoded {
    let error: Option<Value> = serde_json::from_str(body).ok();
    let field = |pointer: &str| error.as_ref()?.pointer(pointer)?.as_str();
    let code = field("/error/status").and_then(sanitize_code);
    let class = match status {
        CLIENT_CLOSED_REQUEST => Class::Connection,
        _ => classify_status(status, headers),
    };
    Decoded::Failure {
        failure: Failure {
            class,
            status: Some(status),
            code,
            retry_after_ms: retry_after_ms(headers, now_ms),
            usage: None,
        },
        text: field("/error/message").map(str::to_owned),
    }
}
