use std::collections::BTreeMap;
use std::collections::btree_map::Entry;

use serde_json::{Map, Value, json};

use crate::codec::{
    Class, Decoded, Provider, anthropic, failure, gemini, invalid_response, openai,
    openai_responses, present, text_of,
};
use crate::history::Piece;
use crate::runtime::{Api, ChainEntry};

const MAX_REPLY_BYTES: usize = 16 * 1024 * 1024;
const MAX_INDEXED_PARTS: u32 = 1024;
const OPENAI_DONE: &str = "[DONE]";
const ANTHROPIC_TEXT: &str = "text";
const ANTHROPIC_TOOL_USE: &str = "tool_use";
const RESPONSES_FUNCTION_CALL: &str = "function_call";

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum StreamItem {
    Text(String),
    ToolCallStart {
        index: u32,
        call_id: String,
        name: String,
    },
    ToolCallDelta {
        index: u32,
        arguments: String,
    },
    ToolCallEnd {
        index: u32,
    },
}

pub struct StreamDecoder {
    received_bytes: usize,
    reply: Option<StreamedReply>,
}

enum StreamedReply {
    OpenAi(OpenAiReply),
    Anthropic(AnthropicReply),
    Gemini(GeminiReply),
    Responses(ResponsesReply),
}

struct Malformed;

type Items = Result<Vec<StreamItem>, Malformed>;

impl StreamDecoder {
    pub fn new(entry: &ChainEntry) -> StreamDecoder {
        let reply = match (entry.provider, entry.api) {
            (Provider::OpenAi, Api::Responses) => {
                StreamedReply::Responses(ResponsesReply::new(&entry.model))
            }
            (Provider::OpenAi | Provider::Local, _) => {
                StreamedReply::OpenAi(OpenAiReply::default())
            }
            (Provider::Anthropic, _) => StreamedReply::Anthropic(AnthropicReply::default()),
            (Provider::Gemini, _) => StreamedReply::Gemini(GeminiReply::default()),
        };
        StreamDecoder {
            received_bytes: 0,
            reply: Some(reply),
        }
    }

    pub fn push(&mut self, event: &str, data: &str) -> Vec<StreamItem> {
        self.received_bytes = self.received_bytes.saturating_add(data.len());
        let accepted = match &mut self.reply {
            Some(reply) if self.received_bytes <= MAX_REPLY_BYTES => reply.accept(event, data),
            _ => Err(Malformed),
        };
        accepted.unwrap_or_else(|Malformed| {
            self.reply = None;
            Vec::new()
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
    fn accept(&mut self, event: &str, data: &str) -> Items {
        match self {
            StreamedReply::OpenAi(reply) => reply.accept(data),
            StreamedReply::Anthropic(reply) => reply.accept(event, data),
            StreamedReply::Gemini(reply) => reply.accept(data),
            StreamedReply::Responses(reply) => reply.accept(data),
        }
    }

    fn decode(&self, status: u16, headers: &BTreeMap<String, String>, now_ms: u64) -> Decoded {
        match self {
            StreamedReply::OpenAi(reply) => reply.decode(status),
            StreamedReply::Anthropic(reply) => reply.decode(status, headers, now_ms),
            StreamedReply::Gemini(reply) => reply.decode(status),
            StreamedReply::Responses(reply) => reply.decode(status),
        }
    }
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum CallState {
    Pending,
    Open,
    Ended,
}

struct TrackedCall {
    index: u32,
    state: CallState,
}

#[derive(Default)]
struct CallLifecycle {
    calls: BTreeMap<u32, TrackedCall>,
}

impl CallLifecycle {
    fn appear(&mut self, key: u32) -> Result<&mut TrackedCall, Malformed> {
        let index = u32::try_from(self.calls.len()).map_err(|_| Malformed)?;
        match self.calls.entry(key) {
            Entry::Occupied(call) => Ok(call.into_mut()),
            Entry::Vacant(slot) if index < MAX_INDEXED_PARTS => Ok(slot.insert(TrackedCall {
                index,
                state: CallState::Pending,
            })),
            Entry::Vacant(_) => Err(Malformed),
        }
    }

    fn state(&self, key: u32) -> Option<CallState> {
        self.calls.get(&key).map(|call| call.state)
    }

    fn start(&mut self, key: u32, call_id: &str, name: &str) -> Result<StreamItem, Malformed> {
        let call = self.appear(key)?;
        if call.state != CallState::Pending {
            return Err(Malformed);
        }
        call.state = CallState::Open;
        Ok(StreamItem::ToolCallStart {
            index: call.index,
            call_id: call_id.to_owned(),
            name: name.to_owned(),
        })
    }

    fn delta(&mut self, key: u32, arguments: &str) -> Result<Option<StreamItem>, Malformed> {
        let call = self.open(key)?;
        Ok((!arguments.is_empty()).then(|| StreamItem::ToolCallDelta {
            index: call.index,
            arguments: arguments.to_owned(),
        }))
    }

    fn end(&mut self, key: u32) -> Result<StreamItem, Malformed> {
        let call = self.open(key)?;
        call.state = CallState::Ended;
        Ok(StreamItem::ToolCallEnd { index: call.index })
    }

    fn open(&mut self, key: u32) -> Result<&mut TrackedCall, Malformed> {
        self.calls
            .get_mut(&key)
            .filter(|call| call.state == CallState::Open)
            .ok_or(Malformed)
    }

    fn next_key(&self) -> Result<u32, Malformed> {
        u32::try_from(self.calls.len()).map_err(|_| Malformed)
    }

    fn unended_in_index_order(&self) -> Vec<u32> {
        let mut unended: Vec<(u32, u32)> = self
            .calls
            .iter()
            .filter(|(_, call)| call.state != CallState::Ended)
            .map(|(&key, call)| (call.index, key))
            .collect();
        unended.sort_unstable();
        unended.into_iter().map(|(_, key)| key).collect()
    }
}

#[derive(Default)]
struct OpenAiReply {
    chosen: bool,
    content: Option<String>,
    refusal: Option<String>,
    calls: BTreeMap<u32, OpenAiCall>,
    lifecycle: CallLifecycle,
    calls_ended: bool,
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

struct ChatFragment<'a> {
    id: Option<&'a str>,
    kind: Option<&'a str>,
    name: Option<&'a str>,
    arguments: Option<&'a str>,
}

impl OpenAiReply {
    fn accept(&mut self, data: &str) -> Items {
        if data == OPENAI_DONE {
            return self.end_calls();
        }
        let chunk = parse(data)?;
        if let Some(usage) = present(&chunk, "usage") {
            self.usage = Some(usage.clone());
        }
        let mut emitted = Vec::new();
        for choice in items(&chunk, "choices")? {
            self.chosen = true;
            if let Some(message) = present(choice, "delta") {
                if let Some(text) = text_member(message, "content")? {
                    append(&mut self.content, text);
                    emitted.extend(text_item(text));
                }
                if let Some(text) = text_member(message, "refusal")? {
                    append(&mut self.refusal, text);
                }
                for call in items(message, "tool_calls")? {
                    emitted.extend(self.accept_call(call)?);
                }
            }
            if let Some(reason) = present(choice, "finish_reason") {
                self.finish_reason = Some(reason.clone());
                emitted.extend(self.end_calls()?);
            }
        }
        Ok(emitted)
    }

    fn accept_call(&mut self, call: &Value) -> Items {
        if self.calls_ended {
            return Err(Malformed);
        }
        let key = part_index(call, "index")?;
        let fragment = ChatFragment::parse(call)?;
        let started = self.lifecycle.appear(key)?.state != CallState::Pending;
        if started && fragment.names_the_call() {
            return Err(Malformed);
        }
        self.calls.entry(key).or_default().accept(&fragment);
        let Some(arguments) = fragment.arguments else {
            return Ok(Vec::new());
        };
        let mut emitted = Vec::new();
        if !started {
            emitted.push(self.start_call(key)?);
        }
        emitted.extend(self.lifecycle.delta(key, arguments)?);
        Ok(emitted)
    }

    fn start_call(&mut self, key: u32) -> Result<StreamItem, Malformed> {
        let call = self.calls.get(&key).ok_or(Malformed)?;
        let id = non_empty(&call.id).ok_or(Malformed)?;
        let name = non_empty(&call.name).ok_or(Malformed)?;
        self.lifecycle.start(key, id, name)
    }

    fn end_calls(&mut self) -> Items {
        if self.calls_ended {
            return Ok(Vec::new());
        }
        self.calls_ended = true;
        let mut emitted = Vec::new();
        for key in self.lifecycle.unended_in_index_order() {
            if self.lifecycle.state(key) == Some(CallState::Pending) {
                emitted.push(self.start_call(key)?);
            }
            emitted.push(self.lifecycle.end(key)?);
        }
        Ok(emitted)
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

impl<'a> ChatFragment<'a> {
    fn parse(call: &'a Value) -> Result<ChatFragment<'a>, Malformed> {
        let (name, arguments) = match present(call, "function") {
            None => (None, None),
            Some(function) => (
                text_member(function, "name")?,
                text_member(function, "arguments")?,
            ),
        };
        Ok(ChatFragment {
            id: text_member(call, "id")?,
            kind: text_member(call, "type")?,
            name,
            arguments,
        })
    }

    fn names_the_call(&self) -> bool {
        [self.id, self.name]
            .into_iter()
            .flatten()
            .any(|fragment| !fragment.is_empty())
    }
}

impl OpenAiCall {
    fn accept(&mut self, fragment: &ChatFragment) {
        if let Some(id) = fragment.id {
            append(&mut self.id, id);
        }
        if let Some(kind) = fragment.kind {
            self.kind.get_or_insert_with(|| kind.to_owned());
        }
        if let Some(name) = fragment.name {
            append(&mut self.name, name);
        }
        if let Some(arguments) = fragment.arguments {
            append(&mut self.arguments, arguments);
        }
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
    calls: CallLifecycle,
    error: Option<Value>,
}

struct AnthropicBlock {
    value: Map<String, Value>,
    partial_json: Option<String>,
    stopped: bool,
}

impl AnthropicReply {
    fn accept(&mut self, event: &str, data: &str) -> Items {
        match event {
            "message_start" => {
                self.message = object_member(&parse(data)?, "message")?.clone();
            }
            "content_block_start" => return self.start_block(&parse(data)?),
            "content_block_delta" => {
                let data = parse(data)?;
                let key = part_index(&data, "index")?;
                let block = live_block(&mut self.blocks, key)?;
                let delta = present(&data, "delta").ok_or(Malformed)?;
                let accepted = block.accept(delta)?;
                return match accepted {
                    BlockDelta::Text(text) => Ok(text_item(&text).into_iter().collect()),
                    BlockDelta::ToolInput(piece) if block.is_tool_use() => {
                        Ok(self.calls.delta(key, &piece)?.into_iter().collect())
                    }
                    BlockDelta::ToolInput(_) | BlockDelta::Silent => Ok(Vec::new()),
                };
            }
            "content_block_stop" => {
                let key = part_index(&parse(data)?, "index")?;
                let block = live_block(&mut self.blocks, key)?;
                block.stopped = true;
                if block.is_tool_use() {
                    return Ok(vec![self.calls.end(key)?]);
                }
            }
            "message_delta" => self.merge_delta(&parse(data)?)?,
            "error" => {
                self.error = Some(parse(data)?.get("error").cloned().unwrap_or(Value::Null));
            }
            _ => {}
        }
        Ok(Vec::new())
    }

    fn start_block(&mut self, data: &Value) -> Items {
        let key = part_index(data, "index")?;
        let Entry::Vacant(slot) = self.blocks.entry(key) else {
            return Err(Malformed);
        };
        let block = slot.insert(AnthropicBlock {
            value: object_member(data, "content_block")?.clone(),
            partial_json: None,
            stopped: false,
        });
        if !block.is_tool_use() {
            return Ok(Vec::new());
        }
        let content_block = &data["content_block"];
        let id = required_text(content_block, "id")?;
        let name = required_text(content_block, "name")?;
        Ok(vec![self.calls.start(key, id, name)?])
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

fn live_block(
    blocks: &mut BTreeMap<u32, AnthropicBlock>,
    key: u32,
) -> Result<&mut AnthropicBlock, Malformed> {
    blocks
        .get_mut(&key)
        .filter(|block| !block.stopped)
        .ok_or(Malformed)
}

enum BlockDelta {
    Text(String),
    ToolInput(String),
    Silent,
}

impl AnthropicBlock {
    fn is_tool_use(&self) -> bool {
        self.value.get("type").and_then(Value::as_str) == Some(ANTHROPIC_TOOL_USE)
    }

    fn accept(&mut self, delta: &Value) -> Result<BlockDelta, Malformed> {
        let field = match delta.get("type").and_then(Value::as_str) {
            Some("text_delta") => ANTHROPIC_TEXT,
            Some("thinking_delta") => "thinking",
            Some("signature_delta") => "signature",
            Some("input_json_delta") => {
                let piece = required_text(delta, "partial_json")?;
                append(&mut self.partial_json, piece);
                return Ok(BlockDelta::ToolInput(piece.to_owned()));
            }
            _ => return Ok(BlockDelta::Silent),
        };
        let piece = required_text(delta, field)?;
        let slot = self
            .value
            .entry(field)
            .or_insert_with(|| Value::String(String::new()));
        let Value::String(text) = slot else {
            return Err(Malformed);
        };
        text.push_str(piece);
        Ok(if field == ANTHROPIC_TEXT {
            BlockDelta::Text(piece.to_owned())
        } else {
            BlockDelta::Silent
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
    calls: CallLifecycle,
    finish_reason: Option<Value>,
    usage: Option<Value>,
    prompt_feedback: Option<Value>,
}

impl GeminiReply {
    fn accept(&mut self, data: &str) -> Items {
        let chunk = parse(data)?;
        if let Some(usage) = present(&chunk, "usageMetadata") {
            self.usage = Some(usage.clone());
        }
        if let Some(feedback) = present(&chunk, "promptFeedback") {
            self.prompt_feedback = Some(feedback.clone());
        }
        let Some(candidate) = items(&chunk, "candidates")?.first() else {
            return Ok(Vec::new());
        };
        self.candidate = true;
        if let Some(reason) = present(candidate, "finishReason") {
            self.finish_reason = Some(reason.clone());
        }
        let parts = match present(candidate, "content") {
            None => &[][..],
            Some(content) => items(content, "parts")?,
        };
        let mut emitted = Vec::new();
        for part in parts {
            if !is_thought(part) {
                match (present(part, "text"), present(part, "functionCall")) {
                    (Some(text), _) => emitted.extend(text.as_str().and_then(text_item)),
                    (None, Some(call)) => emitted.extend(self.accept_call(call)?),
                    (None, None) => {}
                }
            }
            self.parts.push(part.clone());
        }
        Ok(emitted)
    }

    fn accept_call(&mut self, call: &Value) -> Items {
        let Some(Piece::ToolCall {
            id,
            name,
            arguments,
        }) = gemini::decode_call(call)
        else {
            return Err(Malformed);
        };
        let key = self.calls.next_key()?;
        let start = self.calls.start(key, &id, &name)?;
        let delta = self.calls.delta(key, &text_of(&arguments))?;
        let end = self.calls.end(key)?;
        Ok([Some(start), delta, Some(end)]
            .into_iter()
            .flatten()
            .collect())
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

struct ResponsesReply {
    model: String,
    calls: CallLifecycle,
    response: Option<Value>,
    error: Option<openai_responses::WireError>,
}

impl ResponsesReply {
    fn new(model: &str) -> ResponsesReply {
        ResponsesReply {
            model: model.to_owned(),
            calls: CallLifecycle::default(),
            response: None,
            error: None,
        }
    }

    fn accept(&mut self, data: &str) -> Items {
        if data == OPENAI_DONE {
            return Ok(Vec::new());
        }
        let mut event = parse(data)?;
        let kind = required_text(&event, "type")?;
        let emitted = match kind {
            "response.output_text.delta" => text_item(required_text(&event, "delta")?)
                .into_iter()
                .collect(),
            "response.output_item.added" => match function_call(&event)? {
                None => Vec::new(),
                Some(call) => {
                    let key = part_index(&event, "output_index")?;
                    let id = required_text(call, "call_id")?;
                    let name = required_text(call, "name")?;
                    vec![self.calls.start(key, id, name)?]
                }
            },
            "response.function_call_arguments.delta" => {
                let key = part_index(&event, "output_index")?;
                let arguments = required_text(&event, "delta")?;
                self.calls.delta(key, arguments)?.into_iter().collect()
            }
            "response.output_item.done" => match function_call(&event)? {
                None => Vec::new(),
                Some(_) => vec![self.calls.end(part_index(&event, "output_index")?)?],
            },
            "response.completed" | "response.incomplete" | "response.failed" => {
                let response = event
                    .get_mut("response")
                    .filter(|response| response.is_object())
                    .ok_or(Malformed)?;
                self.response = Some(response.take());
                Vec::new()
            }
            "error" => {
                self.error = Some(serde_json::from_value(event).map_err(|_| Malformed)?);
                Vec::new()
            }
            _ => Vec::new(),
        };
        Ok(emitted)
    }

    fn decode(&self, status: u16) -> Decoded {
        if let Some(response) = &self.response {
            return openai_responses::decode_response(&self.model, status, response.clone());
        }
        if let Some(error) = &self.error {
            return openai_responses::failed(status, Some(error), None);
        }
        failure(Class::Connection, status, None, None, None)
    }
}

fn function_call(event: &Value) -> Result<Option<&Value>, Malformed> {
    let item = present(event, "item").ok_or(Malformed)?;
    let is_call = item.get("type").and_then(Value::as_str) == Some(RESPONSES_FUNCTION_CALL);
    Ok(is_call.then_some(item))
}

fn is_thought(part: &Value) -> bool {
    part.get("thought") == Some(&Value::Bool(true))
}

fn text_item(text: &str) -> Option<StreamItem> {
    (!text.is_empty()).then(|| StreamItem::Text(text.to_owned()))
}

fn non_empty(text: &Option<String>) -> Option<&str> {
    text.as_deref().filter(|text| !text.is_empty())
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

fn required_text<'a>(value: &'a Value, field: &str) -> Result<&'a str, Malformed> {
    text_member(value, field)?.ok_or(Malformed)
}

fn object_member<'a>(value: &'a Value, field: &str) -> Result<&'a Map<String, Value>, Malformed> {
    present(value, field)
        .and_then(Value::as_object)
        .ok_or(Malformed)
}

fn part_index(item: &Value, field: &str) -> Result<u32, Malformed> {
    item.get(field)
        .and_then(Value::as_u64)
        .and_then(|index| u32::try_from(index).ok())
        .filter(|&index| index < MAX_INDEXED_PARTS)
        .ok_or(Malformed)
}

fn append(target: &mut Option<String>, text: &str) {
    target.get_or_insert_with(String::new).push_str(text);
}

fn insert_present(object: &mut Map<String, Value>, key: &str, value: &Option<String>) {
    if let Some(value) = value {
        object.insert(key.to_owned(), Value::String(value.clone()));
    }
}
