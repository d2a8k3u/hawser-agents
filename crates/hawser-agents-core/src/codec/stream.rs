use std::collections::BTreeMap;

use serde_json::{Map, Value, json};

use crate::codec::{Decoded, Provider, anthropic, gemini, invalid_response, openai, present};
use crate::runtime::ChainEntry;

const MAX_REPLY_BYTES: usize = 16 * 1024 * 1024;
const MAX_INDEXED_PARTS: u32 = 1024;
const OPENAI_DONE: &str = "[DONE]";
const ANTHROPIC_TEXT: &str = "text";

pub struct StreamDecoder {
    received_bytes: usize,
    reply: Option<StreamedReply>,
}

enum StreamedReply {
    OpenAi(OpenAiReply),
    Anthropic(AnthropicReply),
    Gemini(GeminiReply),
}

struct Malformed;

impl StreamDecoder {
    pub fn new(entry: &ChainEntry) -> StreamDecoder {
        let reply = match entry.provider {
            Provider::OpenAi | Provider::Local => StreamedReply::OpenAi(OpenAiReply::default()),
            Provider::Anthropic => StreamedReply::Anthropic(AnthropicReply::default()),
            Provider::Gemini => StreamedReply::Gemini(GeminiReply::default()),
        };
        StreamDecoder {
            received_bytes: 0,
            reply: Some(reply),
        }
    }

    pub fn push(&mut self, event: &str, data: &str) -> String {
        self.received_bytes = self.received_bytes.saturating_add(data.len());
        let accepted = match &mut self.reply {
            Some(reply) if self.received_bytes <= MAX_REPLY_BYTES => reply.accept(event, data),
            _ => Err(Malformed),
        };
        accepted.unwrap_or_else(|Malformed| {
            self.reply = None;
            String::new()
        })
    }

    pub fn finish(&self, status: u16, headers: &BTreeMap<String, String>, now_ms: u64) -> Decoded {
        match &self.reply {
            Some(reply) => reply.decode(status, headers, now_ms),
            None => invalid_response(status),
        }
    }
}

impl StreamedReply {
    fn accept(&mut self, event: &str, data: &str) -> Result<String, Malformed> {
        match self {
            StreamedReply::OpenAi(reply) => reply.accept(data),
            StreamedReply::Anthropic(reply) => reply.accept(event, data),
            StreamedReply::Gemini(reply) => reply.accept(data),
        }
    }

    fn decode(&self, status: u16, headers: &BTreeMap<String, String>, now_ms: u64) -> Decoded {
        match self {
            StreamedReply::OpenAi(reply) => reply.decode(status),
            StreamedReply::Anthropic(reply) => reply.decode(status, headers, now_ms),
            StreamedReply::Gemini(reply) => reply.decode(status),
        }
    }
}

#[derive(Default)]
struct OpenAiReply {
    chosen: bool,
    content: Option<String>,
    refusal: Option<String>,
    calls: BTreeMap<u32, OpenAiCall>,
    finish_reason: Option<Value>,
    usage: Option<Value>,
}

#[derive(Default)]
struct OpenAiCall {
    id: Option<String>,
    kind: Option<String>,
    name: Option<String>,
    arguments: Option<String>,
}

impl OpenAiReply {
    fn accept(&mut self, data: &str) -> Result<String, Malformed> {
        if data == OPENAI_DONE {
            return Ok(String::new());
        }
        let chunk = parse(data)?;
        if let Some(usage) = present(&chunk, "usage") {
            self.usage = Some(usage.clone());
        }
        let mut delta = String::new();
        for choice in items(&chunk, "choices")? {
            self.chosen = true;
            if let Some(reason) = present(choice, "finish_reason") {
                self.finish_reason = Some(reason.clone());
            }
            let Some(message) = present(choice, "delta") else {
                continue;
            };
            if let Some(text) = text_member(message, "content")? {
                append(&mut self.content, text);
                delta.push_str(text);
            }
            if let Some(text) = text_member(message, "refusal")? {
                append(&mut self.refusal, text);
            }
            for call in items(message, "tool_calls")? {
                indexed_slot(&mut self.calls, call)?.accept(call)?;
            }
        }
        Ok(delta)
    }

    fn decode(&self, status: u16) -> Decoded {
        let choices = if self.chosen {
            json!([{"finish_reason": self.finish_reason, "message": self.message()}])
        } else {
            json!([])
        };
        openai::decode_reply(status, json!({"choices": choices, "usage": self.usage}))
    }

    fn message(&self) -> Value {
        let mut message = json!({"content": self.content, "refusal": self.refusal});
        if !self.calls.is_empty() {
            message["tool_calls"] = self.calls.values().map(OpenAiCall::to_wire).collect();
        }
        message
    }
}

impl OpenAiCall {
    fn accept(&mut self, call: &Value) -> Result<(), Malformed> {
        if let Some(id) = text_member(call, "id")? {
            append(&mut self.id, id);
        }
        if let Some(kind) = text_member(call, "type")? {
            self.kind.get_or_insert_with(|| kind.to_owned());
        }
        let Some(function) = present(call, "function") else {
            return Ok(());
        };
        if let Some(name) = text_member(function, "name")? {
            append(&mut self.name, name);
        }
        if let Some(arguments) = text_member(function, "arguments")? {
            append(&mut self.arguments, arguments);
        }
        Ok(())
    }

    fn to_wire(&self) -> Value {
        let mut function = Map::new();
        insert_present(&mut function, "name", &self.name);
        insert_present(&mut function, "arguments", &self.arguments);
        let mut call = Map::new();
        insert_present(&mut call, "id", &self.id);
        insert_present(&mut call, "type", &self.kind);
        call.insert("function".to_owned(), Value::Object(function));
        Value::Object(call)
    }
}

#[derive(Default)]
struct AnthropicReply {
    message: Map<String, Value>,
    blocks: BTreeMap<u32, AnthropicBlock>,
    error: Option<Value>,
}

#[derive(Default)]
struct AnthropicBlock {
    value: Map<String, Value>,
    partial_json: Option<String>,
}

impl AnthropicReply {
    fn accept(&mut self, event: &str, data: &str) -> Result<String, Malformed> {
        match event {
            "message_start" => {
                self.message = object_member(&parse(data)?, "message")?.clone();
            }
            "content_block_start" => {
                let data = parse(data)?;
                let value = object_member(&data, "content_block")?.clone();
                *indexed_slot(&mut self.blocks, &data)? = AnthropicBlock {
                    value,
                    partial_json: None,
                };
            }
            "content_block_delta" => {
                let data = parse(data)?;
                let block = self.blocks.get_mut(&part_index(&data)?).ok_or(Malformed)?;
                return block.accept(present(&data, "delta").ok_or(Malformed)?);
            }
            "message_delta" => self.merge_delta(&parse(data)?)?,
            "error" => {
                self.error = Some(parse(data)?.get("error").cloned().unwrap_or(Value::Null));
            }
            _ => {}
        }
        Ok(String::new())
    }

    fn decode(&self, status: u16, headers: &BTreeMap<String, String>, now_ms: u64) -> Decoded {
        if let Some(error) = &self.error {
            return anthropic::stream_error(status, headers, error, now_ms);
        }
        let Ok(content) = self
            .blocks
            .values()
            .map(AnthropicBlock::to_wire)
            .collect::<Result<Vec<Value>, Malformed>>()
        else {
            return invalid_response(status);
        };
        let mut message = self.message.clone();
        message.insert("content".to_owned(), Value::Array(content));
        anthropic::decode_reply(status, &Value::Object(message))
    }

    fn merge_delta(&mut self, data: &Value) -> Result<(), Malformed> {
        for (key, value) in object_member(data, "delta")? {
            self.message.insert(key.clone(), value.clone());
        }
        let Some(usage) = present(data, "usage") else {
            return Ok(());
        };
        let usage = usage.as_object().ok_or(Malformed)?;
        let merged = self
            .message
            .entry("usage")
            .or_insert_with(|| Value::Object(Map::new()));
        let Value::Object(merged) = merged else {
            return Err(Malformed);
        };
        merged.extend(usage.clone());
        Ok(())
    }
}

impl AnthropicBlock {
    fn accept(&mut self, delta: &Value) -> Result<String, Malformed> {
        let field = match delta.get("type").and_then(Value::as_str) {
            Some("text_delta") => ANTHROPIC_TEXT,
            Some("thinking_delta") => "thinking",
            Some("signature_delta") => "signature",
            Some("input_json_delta") => {
                let piece = text_member(delta, "partial_json")?.ok_or(Malformed)?;
                append(&mut self.partial_json, piece);
                return Ok(String::new());
            }
            _ => return Ok(String::new()),
        };
        let piece = text_member(delta, field)?.ok_or(Malformed)?;
        let slot = self
            .value
            .entry(field)
            .or_insert_with(|| Value::String(String::new()));
        let Value::String(text) = slot else {
            return Err(Malformed);
        };
        text.push_str(piece);
        Ok(if field == ANTHROPIC_TEXT {
            piece.to_owned()
        } else {
            String::new()
        })
    }

    fn to_wire(&self) -> Result<Value, Malformed> {
        let mut block = self.value.clone();
        if let Some(input) = self.partial_json.as_deref().filter(|json| !json.is_empty()) {
            let input = serde_json::from_str(input).map_err(|_| Malformed)?;
            block.insert("input".to_owned(), input);
        }
        Ok(Value::Object(block))
    }
}

#[derive(Default)]
struct GeminiReply {
    candidate: bool,
    parts: Vec<Value>,
    finish_reason: Option<Value>,
    usage: Option<Value>,
    prompt_feedback: Option<Value>,
}

impl GeminiReply {
    fn accept(&mut self, data: &str) -> Result<String, Malformed> {
        let chunk = parse(data)?;
        if let Some(usage) = present(&chunk, "usageMetadata") {
            self.usage = Some(usage.clone());
        }
        if let Some(feedback) = present(&chunk, "promptFeedback") {
            self.prompt_feedback = Some(feedback.clone());
        }
        let Some(candidate) = items(&chunk, "candidates")?.first() else {
            return Ok(String::new());
        };
        self.candidate = true;
        if let Some(reason) = present(candidate, "finishReason") {
            self.finish_reason = Some(reason.clone());
        }
        let parts = match present(candidate, "content") {
            None => &[][..],
            Some(content) => items(content, "parts")?,
        };
        let mut delta = String::new();
        for part in parts {
            if let Some(text) = visible_text(part) {
                delta.push_str(text);
            }
            self.parts.push(part.clone());
        }
        Ok(delta)
    }

    fn decode(&self, status: u16) -> Decoded {
        let candidates = if self.candidate {
            json!([{
                "content": {"parts": self.parts, "role": "model"},
                "finishReason": self.finish_reason,
            }])
        } else {
            json!([])
        };
        gemini::decode_reply(
            status,
            &json!({
                "candidates": candidates,
                "promptFeedback": self.prompt_feedback,
                "usageMetadata": self.usage,
            }),
        )
    }
}

fn visible_text(part: &Value) -> Option<&str> {
    let thought = part.get("thought") == Some(&Value::Bool(true));
    present(part, "text")
        .and_then(Value::as_str)
        .filter(|_| !thought)
}

fn parse(data: &str) -> Result<Value, Malformed> {
    serde_json::from_str::<Value>(data)
        .ok()
        .filter(Value::is_object)
        .ok_or(Malformed)
}

fn items<'a>(value: &'a Value, field: &str) -> Result<&'a [Value], Malformed> {
    match present(value, field) {
        None => Ok(&[]),
        Some(items) => items.as_array().map(Vec::as_slice).ok_or(Malformed),
    }
}

fn text_member<'a>(value: &'a Value, field: &str) -> Result<Option<&'a str>, Malformed> {
    present(value, field)
        .map(|text| text.as_str().ok_or(Malformed))
        .transpose()
}

fn object_member<'a>(value: &'a Value, field: &str) -> Result<&'a Map<String, Value>, Malformed> {
    present(value, field)
        .and_then(Value::as_object)
        .ok_or(Malformed)
}

fn part_index(item: &Value) -> Result<u32, Malformed> {
    item.get("index")
        .and_then(Value::as_u64)
        .and_then(|index| u32::try_from(index).ok())
        .filter(|&index| index < MAX_INDEXED_PARTS)
        .ok_or(Malformed)
}

fn indexed_slot<'a, T: Default>(
    slots: &'a mut BTreeMap<u32, T>,
    item: &Value,
) -> Result<&'a mut T, Malformed> {
    Ok(slots.entry(part_index(item)?).or_default())
}

fn append(target: &mut Option<String>, text: &str) {
    target.get_or_insert_with(String::new).push_str(text);
}

fn insert_present(object: &mut Map<String, Value>, key: &str, value: &Option<String>) {
    if let Some(value) = value {
        object.insert(key.to_owned(), Value::String(value.clone()));
    }
}
