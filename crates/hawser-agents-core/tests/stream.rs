use std::collections::BTreeMap;

use hawser_agents_core::Run;
use hawser_agents_core::codec::stream::{StreamDecoder, StreamItem};
use hawser_agents_core::codec::{self, Class, Decoded, Failure, Provider, Reply, Stop, Usage};
use hawser_agents_core::history::Piece;
use hawser_agents_core::runtime::{Api, ChainEntry};
use serde_json::{Value, json};

const NOW_MS: u64 = 1_765_362_000_000;
const OK: u16 = 200;
const MIB: usize = 1024 * 1024;
const MAX_REPLY_BYTES: usize = 16 * MIB;
const MAX_BATCH_BYTES: usize = MIB;
const MAX_BATCH_EVENTS: usize = 256;
const MAX_INDEXED_PARTS: u64 = 1024;
const CANARY: &str = "canary-plain-7f3a9c";
const REQUIRES_V1: &str = r#"type: requires "v":1"#;
const OPENAI_MODEL: &str = "gpt-5.5";
const ANTHROPIC_MODEL: &str = "claude-haiku-4-5";
const GEMINI_MODEL: &str = "gemini-3.5-flash";
const LOCAL_MODEL: &str = "local:llama3";
const RESPONSES_MODEL: &str = "gpt-6.2-sol";
const DONE: &str = "[DONE]";
const SSE_MESSAGE: &str = "message";
const CHAT: (Provider, Api) = (Provider::OpenAi, Api::ProviderDefault);
const LOCAL: (Provider, Api) = (Provider::Local, Api::ProviderDefault);
const ANTHROPIC: (Provider, Api) = (Provider::Anthropic, Api::ProviderDefault);
const GEMINI: (Provider, Api) = (Provider::Gemini, Api::ProviderDefault);
const RESPONSES: (Provider, Api) = (Provider::OpenAi, Api::Responses);

const EQUIVALENT_STREAMS: [((Provider, Api), &str, &str); 10] = [
    (CHAT, OPENAI_MODEL, "openai-stream-text"),
    (CHAT, OPENAI_MODEL, "openai-stream-tool-calls"),
    (ANTHROPIC, ANTHROPIC_MODEL, "anthropic-stream-text"),
    (ANTHROPIC, ANTHROPIC_MODEL, "anthropic-stream-tool-calls"),
    (GEMINI, GEMINI_MODEL, "gemini-stream-text"),
    (GEMINI, GEMINI_MODEL, "gemini-stream-tool-calls"),
    (LOCAL, LOCAL_MODEL, "local-stream-text"),
    (LOCAL, LOCAL_MODEL, "local-stream-tool-calls"),
    (RESPONSES, RESPONSES_MODEL, "openai-responses-stream-text"),
    (
        RESPONSES,
        RESPONSES_MODEL,
        "openai-responses-stream-tool-calls",
    ),
];

const TOOL_CALL_STREAMS: [((Provider, Api), &str); 5] = [
    (CHAT, "openai-stream-tool-calls"),
    (LOCAL, "local-stream-tool-calls"),
    (ANTHROPIC, "anthropic-stream-tool-calls"),
    (GEMINI, "gemini-stream-tool-calls"),
    (RESPONSES, "openai-responses-stream-tool-calls"),
];

struct Fixture {
    events: Vec<(String, String)>,
    twin: String,
}

fn fixture(name: &str) -> Fixture {
    let path = format!(
        "{}/../../conformance/governance/provider/{name}.sse.json",
        env!("CARGO_MANIFEST_DIR")
    );
    let text = std::fs::read_to_string(&path).unwrap_or_else(|error| panic!("{path}: {error}"));
    let document: Value = serde_json::from_str(&text).unwrap();
    let events = document["events"]
        .as_array()
        .unwrap()
        .iter()
        .map(|event| {
            (
                event["event"].as_str().unwrap().to_owned(),
                event["data"].as_str().unwrap().to_owned(),
            )
        })
        .collect();
    Fixture {
        events,
        twin: document["twin"].to_string(),
    }
}

fn codec_entry((provider, api): (Provider, Api)) -> ChainEntry {
    ChainEntry {
        model: String::new(),
        provider,
        context_window: 200_000,
        max_output_tokens: 1024,
        api,
    }
}

fn entry(provider: Provider) -> ChainEntry {
    codec_entry((provider, Api::ProviderDefault))
}

fn decode_items(entry: &ChainEntry, events: &[(String, String)]) -> (Vec<StreamItem>, Decoded) {
    let mut decoder = StreamDecoder::new(entry);
    let items = events
        .iter()
        .flat_map(|(event, data)| decoder.push(event, data))
        .collect();
    (items, decoder.finish(OK, &BTreeMap::new(), NOW_MS))
}

fn joined_text(items: &[StreamItem]) -> String {
    items
        .iter()
        .filter_map(|item| match item {
            StreamItem::Text(text) => Some(text.as_str()),
            _ => None,
        })
        .collect()
}

fn decode_stream(provider: Provider, events: &[(String, String)]) -> (String, Decoded) {
    let (items, decoded) = decode_items(&entry(provider), events);
    (joined_text(&items), decoded)
}

fn sse(events: &[(&str, Value)]) -> Vec<(String, String)> {
    events
        .iter()
        .map(|(event, data)| (event.to_string(), data.to_string()))
        .collect()
}

fn reply_text(decoded: &Decoded) -> String {
    let Decoded::Reply(reply) = decoded else {
        panic!("expected a reply, got {decoded:?}");
    };
    reply
        .parts
        .iter()
        .filter_map(|piece| match piece {
            Piece::Text(text) => Some(text.as_str()),
            _ => None,
        })
        .collect()
}

fn invalid_response() -> Decoded {
    Decoded::Failure {
        failure: Failure {
            class: Class::InvalidResponse,
            status: Some(OK),
            code: None,
            retry_after_ms: None,
            usage: None,
        },
        text: None,
    }
}

fn runtime(model: &str) -> Value {
    if model == LOCAL_MODEL {
        json!({"models": {LOCAL_MODEL: {"context_window": 8192, "max_output_tokens": 2048}}})
    } else {
        json!({})
    }
}

fn start(model: &str, session: Value) -> Value {
    json!({
        "type": "start",
        "v": 1,
        "run_id": "r1",
        "tenant": "acme",
        "agent": {
            "name": "a",
            "model": model,
            "instructions": "be brief",
            "tools": [{"name": "get_weather", "description": "Weather", "parameters": {"type": "object"}}],
            "runtime": runtime(model),
        },
        "input": "hi",
        "session": session,
    })
}

fn streamed(model: &str) -> Value {
    start(model, json!({"stream": true}))
}

fn handle(run: &mut Run, input: &Value) -> Value {
    serde_json::from_str(&run.handle_json(&serde_json::to_vec(input).unwrap())).unwrap()
}

fn send(run: &mut Run, input: &Value) -> Value {
    let doc = handle(run, input);
    doc.get("ok")
        .unwrap_or_else(|| panic!("input {input} rejected: {doc}"))
        .clone()
}

fn error(run: &mut Run, input: &Value) -> (String, String) {
    let doc = handle(run, input);
    let error = &doc["error"];
    let kind = error["kind"]
        .as_str()
        .unwrap_or_else(|| panic!("input {input} accepted: {doc}"));
    (
        kind.to_owned(),
        error["message"].as_str().unwrap().to_owned(),
    )
}

fn entry_texts(ok: &Value) -> Vec<String> {
    ok["entries"]
        .as_array()
        .unwrap()
        .iter()
        .map(|entry| entry.as_str().unwrap().to_owned())
        .collect()
}

fn model_effect(ok: &Value) -> &Value {
    ok["effects"]
        .as_array()
        .unwrap()
        .iter()
        .find(|effect| effect["type"] == "model_call")
        .unwrap_or_else(|| panic!("no model_call effect: {ok}"))
}

fn model_seq(ok: &Value) -> u64 {
    model_effect(ok)["seq"].as_u64().unwrap()
}

fn model_stream(effect: u64, events: &[(String, String)]) -> Value {
    let events: Vec<Value> = events
        .iter()
        .map(|(event, data)| json!({"event": event, "data": data}))
        .collect();
    json!({"type": "model_stream", "effect": effect, "events": events})
}

fn stream_end(effect: u64, status: u16) -> Value {
    json!({
        "type": "model_result",
        "effect": effect,
        "stream_end": {"status": status, "headers": {}},
        "now_ms": NOW_MS,
        "random": 0,
    })
}

fn http(effect: u64, body: &str) -> Value {
    json!({
        "type": "model_result",
        "effect": effect,
        "http": {"status": OK, "headers": {}, "body": body},
        "now_ms": NOW_MS,
        "random": 0,
    })
}

fn failure(effect: u64, class: &str) -> Value {
    json!({"type": "model_result", "effect": effect, "failure": class, "random": 0})
}

fn stream_item(item: &Value) -> StreamItem {
    let index = || u32::try_from(item["index"].as_u64().unwrap()).unwrap();
    let text = |key: &str| item[key].as_str().unwrap().to_owned();
    match item["type"].as_str().unwrap() {
        "text_delta" => StreamItem::Text(text("text")),
        "tool_call_start" => StreamItem::ToolCallStart {
            index: index(),
            call_id: text("call_id"),
            name: text("name"),
        },
        "tool_call_delta" => StreamItem::ToolCallDelta {
            index: index(),
            arguments: text("arguments"),
        },
        "tool_call_end" => StreamItem::ToolCallEnd { index: index() },
        other => panic!("unknown stream item type {other}: {item}"),
    }
}

fn doc_items(ok: &Value) -> Vec<StreamItem> {
    assert!(ok.get("delta").is_none(), "{ok}");
    let Some(items) = ok.get("stream") else {
        return Vec::new();
    };
    let items = items.as_array().unwrap();
    assert!(!items.is_empty(), "{ok}");
    items.iter().map(stream_item).collect()
}

struct Streamed {
    journal: Vec<String>,
    docs: Vec<Vec<StreamItem>>,
    last: Value,
}

impl Streamed {
    fn items(&self) -> Vec<StreamItem> {
        self.docs.concat()
    }
}

fn stream_reply(run: &mut Run, effect: u64, batches: &[&[(String, String)]]) -> Streamed {
    let mut docs = Vec::new();
    for batch in batches {
        let ok = send(run, &model_stream(effect, batch));
        assert_eq!(entry_texts(&ok), Vec::<String>::new(), "{ok}");
        docs.push(doc_items(&ok));
    }
    let last = send(run, &stream_end(effect, OK));
    docs.push(doc_items(&last));
    Streamed {
        journal: entry_texts(&last),
        docs,
        last,
    }
}

fn streamed_journal(model: &str, events: &[(String, String)]) -> Vec<String> {
    let mut run = Run::new();
    let started = send(&mut run, &streamed(model));
    let batches: Vec<&[(String, String)]> = events.chunks(2).collect();
    let reply = stream_reply(&mut run, model_seq(&started), &batches);
    [entry_texts(&started), reply.journal].concat()
}

fn http_journal(model: &str, body: &str) -> Vec<String> {
    let mut run = Run::new();
    let started = send(&mut run, &start(model, json!({"stream": false})));
    let replied = send(&mut run, &http(model_seq(&started), body));
    [entry_texts(&started), entry_texts(&replied)].concat()
}

#[test]
fn stream_equals_non_stream() {
    for (codec, model, name) in EQUIVALENT_STREAMS {
        let fixture = fixture(name);
        let entry = codec_entry(codec);
        let (items, decoded) = decode_items(&entry, &fixture.events);
        assert_eq!(
            decoded,
            codec::decode(&entry, OK, &BTreeMap::new(), &fixture.twin, NOW_MS),
            "{name}"
        );
        assert_eq!(joined_text(&items), reply_text(&decoded), "{name}");
        assert_eq!(
            streamed_journal(model, &fixture.events),
            http_journal(model, &fixture.twin),
            "{name}"
        );
    }
}

#[derive(Debug, PartialEq)]
struct StreamedCall {
    call_id: String,
    name: String,
    arguments: String,
    ended: bool,
}

fn streamed_calls(items: &[StreamItem]) -> Vec<StreamedCall> {
    let mut calls: Vec<StreamedCall> = Vec::new();
    for item in items {
        match item {
            StreamItem::Text(_) => {}
            StreamItem::ToolCallStart {
                index,
                call_id,
                name,
            } => {
                assert_eq!(*index as usize, calls.len(), "{items:?}");
                calls.push(StreamedCall {
                    call_id: call_id.clone(),
                    name: name.clone(),
                    arguments: String::new(),
                    ended: false,
                });
            }
            StreamItem::ToolCallDelta { index, arguments } => {
                let call = &mut calls[*index as usize];
                assert!(!call.ended, "{items:?}");
                call.arguments.push_str(arguments);
            }
            StreamItem::ToolCallEnd { index } => {
                let call = &mut calls[*index as usize];
                assert!(!call.ended, "{items:?}");
                call.ended = true;
            }
        }
    }
    calls
}

fn json_value(text: &str) -> Value {
    serde_json::from_str(text).unwrap_or_else(|error| panic!("{text}: {error}"))
}

type CallView = (String, String, Value);

fn reply_calls(decoded: &Decoded) -> Vec<CallView> {
    let Decoded::Reply(reply) = decoded else {
        panic!("expected a reply, got {decoded:?}");
    };
    reply
        .parts
        .iter()
        .filter_map(|piece| match piece {
            Piece::ToolCall {
                id,
                name,
                arguments,
            } => Some((id.clone(), name.clone(), json_value(arguments.as_str()))),
            _ => None,
        })
        .collect()
}

fn ended_calls(items: &[StreamItem]) -> Vec<CallView> {
    let calls = streamed_calls(items);
    assert!(calls.iter().all(|call| call.ended), "{items:?}");
    calls
        .into_iter()
        .map(|call| (call.call_id, call.name, json_value(&call.arguments)))
        .collect()
}

#[test]
fn stream_items_per_codec() {
    for (codec, name) in TOOL_CALL_STREAMS {
        let fixture = fixture(name);
        let (items, decoded) = decode_items(&codec_entry(codec), &fixture.events);
        let expected = reply_calls(&decoded);
        assert_eq!(expected.len(), 2, "{name}");
        assert_eq!(ended_calls(&items), expected, "{name}");
        assert_eq!(joined_text(&items), reply_text(&decoded), "{name}");
    }
}

#[test]
fn run_streams_tool_call_items() {
    let streams = [
        (CHAT, OPENAI_MODEL, "openai-stream-tool-calls"),
        (
            RESPONSES,
            RESPONSES_MODEL,
            "openai-responses-stream-tool-calls",
        ),
    ];
    for (codec, model, name) in streams {
        let fixture = fixture(name);
        let entry = codec_entry(codec);
        let decoded = codec::decode(&entry, OK, &BTreeMap::new(), &fixture.twin, NOW_MS);
        let mut run = Run::new();
        let effect = model_seq(&send(&mut run, &streamed(model)));
        let batches: Vec<&[(String, String)]> = fixture.events.chunks(2).collect();
        let items = stream_reply(&mut run, effect, &batches).items();
        let expected = reply_calls(&decoded);
        assert_eq!(expected.len(), 2, "{name}");
        assert_eq!(ended_calls(&items), expected, "{name}");
        assert_eq!(joined_text(&items), reply_text(&decoded), "{name}");
    }
}

#[test]
fn stream_usage_rules() {
    let text = fixture("openai-stream-text");
    let without_usage: Vec<(String, String)> = text
        .events
        .into_iter()
        .filter(|(_, data)| !data.contains("prompt_tokens"))
        .collect();
    let journal = streamed_journal(OPENAI_MODEL, &without_usage);
    let responded: Value = journal
        .iter()
        .map(|entry| serde_json::from_str::<Value>(entry).unwrap())
        .find(|entry| entry["type"] == "model_responded")
        .unwrap();
    assert_eq!(
        responded["response"]["usage"]["estimated"], true,
        "{responded}"
    );

    let anthropic = sse(&[
        (
            "message_start",
            json!({"type": "message_start", "message": {"content": [], "usage": {"input_tokens": 25, "cache_read_input_tokens": 5, "output_tokens": 1}}}),
        ),
        (
            "content_block_start",
            json!({"type": "content_block_start", "index": 0, "content_block": {"type": "text", "text": ""}}),
        ),
        (
            "content_block_delta",
            json!({"type": "content_block_delta", "index": 0, "delta": {"type": "text_delta", "text": "Hi"}}),
        ),
        (
            "message_delta",
            json!({"type": "message_delta", "delta": {}, "usage": {"output_tokens": 3}}),
        ),
        (
            "message_delta",
            json!({"type": "message_delta", "delta": {"stop_reason": "end_turn"}, "usage": {"output_tokens": 15}}),
        ),
    ]);
    let (_, decoded) = decode_stream(Provider::Anthropic, &anthropic);
    let Decoded::Reply(Reply { usage, .. }) = decoded else {
        panic!("expected a reply, got {decoded:?}");
    };
    assert_eq!(
        usage,
        Some(Usage {
            input_tokens: 30,
            output_tokens: 15,
            estimated: false,
        })
    );

    let (_, gemini) = decode_stream(Provider::Gemini, &fixture("gemini-stream-text").events);
    let Decoded::Reply(Reply { usage, .. }) = gemini else {
        panic!("expected a reply, got {gemini:?}");
    };
    assert_eq!(
        usage,
        Some(Usage {
            input_tokens: 12,
            output_tokens: 9,
            estimated: false,
        })
    );
}

#[test]
fn anthropic_stream_errors() {
    let rows = [
        (Some("overloaded_error"), Class::Overloaded),
        (Some("api_error"), Class::ServerError),
        (Some("rate_limit_error"), Class::RateLimited),
        (Some("invalid_request_error"), Class::Rejected),
        (None, Class::InvalidResponse),
    ];
    for (error_type, class) in rows {
        let mut events = vec![
            (
                "message_start",
                json!({"type": "message_start", "message": {"content": [], "usage": {"input_tokens": 9, "output_tokens": 1}}}),
            ),
            ("ping", json!({"type": "ping"})),
            (
                "content_block_start",
                json!({"type": "content_block_start", "index": 0, "content_block": {"type": "text", "text": ""}}),
            ),
            (
                "content_block_delta",
                json!({"type": "content_block_delta", "index": 0, "delta": {"type": "text_delta", "text": "Hi"}}),
            ),
            (
                "future_event",
                json!({"type": "future_event", "index": 7, "payload": "ignored"}),
            ),
            (
                "message_delta",
                json!({"type": "message_delta", "delta": {"stop_reason": "end_turn"}, "usage": {"output_tokens": 2}}),
            ),
        ];
        if let Some(error_type) = error_type {
            events.push((
                "error",
                json!({"type": "error", "error": {"type": error_type, "message": "stream failed"}}),
            ));
        }
        let (deltas, decoded) = decode_stream(Provider::Anthropic, &sse(&events));
        assert_eq!(deltas, "Hi", "{error_type:?}");
        let expected = match error_type {
            Some(error_type) => Decoded::Failure {
                failure: Failure {
                    class,
                    status: Some(OK),
                    code: Some(error_type.to_owned()),
                    retry_after_ms: None,
                    usage: None,
                },
                text: Some("stream failed".to_owned()),
            },
            None => Decoded::Reply(Reply {
                parts: vec![Piece::Text("Hi".to_owned())],
                stop: Stop::End,
                usage: Some(Usage {
                    input_tokens: 9,
                    output_tokens: 2,
                    estimated: false,
                }),
            }),
        };
        assert_eq!(decoded, expected, "{error_type:?}");
    }
}

#[test]
fn anthropic_thinking_signature_stream() {
    let fixture = fixture("anthropic-stream-thinking");
    let (deltas, decoded) = decode_stream(Provider::Anthropic, &fixture.events);
    assert_eq!(
        decoded,
        codec::decode(
            &entry(Provider::Anthropic),
            OK,
            &BTreeMap::new(),
            &fixture.twin,
            NOW_MS
        )
    );
    let Decoded::Reply(reply) = &decoded else {
        panic!("expected a reply, got {decoded:?}");
    };
    let opaque = reply
        .parts
        .iter()
        .filter(|piece| matches!(piece, Piece::Opaque { .. }))
        .count();
    assert_eq!(opaque, 2);
    assert_eq!(deltas, "Hi there.");
}

#[test]
fn gemini_stream_stop_rows() {
    let chunk = |parts: Value, finish: Option<&str>| {
        let mut candidate = json!({"content": {"parts": parts, "role": "model"}});
        if let Some(finish) = finish {
            candidate["finishReason"] = json!(finish);
        }
        json!({"candidates": [candidate], "usageMetadata": {"promptTokenCount": 4, "candidatesTokenCount": 2}})
    };
    let rows = [
        "STOP",
        "MAX_TOKENS",
        "SAFETY",
        "RECITATION",
        "LANGUAGE",
        "NEW_REASON",
    ];
    for reason in rows {
        let events = sse(&[
            (SSE_MESSAGE, chunk(json!([{"text": "Hi "}]), None)),
            (SSE_MESSAGE, chunk(json!([{"text": "there"}]), Some(reason))),
        ]);
        let twin = chunk(json!([{"text": "Hi "}, {"text": "there"}]), Some(reason));
        let (_, decoded) = decode_stream(Provider::Gemini, &events);
        assert_eq!(
            decoded,
            codec::decode(
                &entry(Provider::Gemini),
                OK,
                &BTreeMap::new(),
                &twin.to_string(),
                NOW_MS
            ),
            "{reason}"
        );
    }

    let (_, safety) = decode_stream(
        Provider::Gemini,
        &sse(&[(SSE_MESSAGE, chunk(json!([{"text": "Hi"}]), Some("SAFETY")))]),
    );
    let Decoded::Failure {
        failure: Failure { class, code, .. },
        ..
    } = safety
    else {
        panic!("expected a refusal, got {safety:?}");
    };
    assert_eq!((class, code.as_deref()), (Class::Refused, Some("SAFETY")));

    let blocked = json!({"promptFeedback": {"blockReason": "PROHIBITED_CONTENT"}, "usageMetadata": {"promptTokenCount": 4}});
    let (_, decoded) = decode_stream(Provider::Gemini, &sse(&[(SSE_MESSAGE, blocked.clone())]));
    assert_eq!(
        decoded,
        codec::decode(
            &entry(Provider::Gemini),
            OK,
            &BTreeMap::new(),
            &blocked.to_string(),
            NOW_MS
        )
    );
}

fn openai_call_chunk(index: u64) -> Value {
    json!({"choices": [{"index": 0, "delta": {"tool_calls": [{
        "index": index,
        "id": format!("call_{index}"),
        "type": "function",
        "function": {"name": "get_weather", "arguments": "{}"},
    }]}, "finish_reason": null}]})
}

fn openai_finish(reason: &str) -> Value {
    json!({"choices": [{"index": 0, "delta": {}, "finish_reason": reason}]})
}

fn openai_calls(indices: impl Iterator<Item = u64>) -> Vec<(String, String)> {
    let mut events: Vec<(&str, Value)> = indices
        .map(|index| (SSE_MESSAGE, openai_call_chunk(index)))
        .collect();
    events.push((SSE_MESSAGE, openai_finish("tool_calls")));
    sse(&events)
}

fn responses_event(kind: &str, members: Value) -> (String, String) {
    let mut data = json!({"type": kind, "sequence_number": 1});
    data.as_object_mut()
        .unwrap()
        .extend(members.as_object().unwrap().clone());
    (kind.to_owned(), data.to_string())
}

fn responses_function_call(index: u64) -> Value {
    json!({
        "arguments": "{}",
        "call_id": format!("call_{index}"),
        "id": format!("fc_{index}"),
        "name": "get_weather",
        "status": "completed",
        "type": "function_call",
    })
}

fn responses_call_added(index: u64) -> (String, String) {
    responses_event(
        "response.output_item.added",
        json!({"output_index": index, "item": responses_function_call(index)}),
    )
}

fn responses_call_delta(index: u64, arguments: &str) -> (String, String) {
    responses_event(
        "response.function_call_arguments.delta",
        json!({"output_index": index, "item_id": format!("fc_{index}"), "delta": arguments}),
    )
}

fn responses_call_done(index: u64) -> (String, String) {
    responses_event(
        "response.output_item.done",
        json!({"output_index": index, "item": responses_function_call(index)}),
    )
}

fn responses_text_delta(text: &str) -> (String, String) {
    responses_event(
        "response.output_text.delta",
        json!({"output_index": 0, "content_index": 0, "item_id": "msg_1", "delta": text}),
    )
}

fn responses_body(status: &str, output: Value, extra: Value) -> Value {
    let mut response = json!({
        "id": "resp_1",
        "object": "response",
        "status": status,
        "output": output,
        "usage": {"input_tokens": 40, "output_tokens": 12},
    });
    response
        .as_object_mut()
        .unwrap()
        .extend(extra.as_object().unwrap().clone());
    response
}

fn responses_terminal(kind: &str, response: Value) -> (String, String) {
    responses_event(kind, json!({"response": response}))
}

fn responses_calls(indices: impl Iterator<Item = u64> + Clone) -> Vec<(String, String)> {
    let mut events = Vec::new();
    for index in indices.clone() {
        events.push(responses_call_added(index));
        events.push(responses_call_delta(index, "{}"));
        events.push(responses_call_done(index));
    }
    let output: Vec<Value> = indices.map(responses_function_call).collect();
    events.push(responses_terminal(
        "response.completed",
        responses_body("completed", json!(output), json!({})),
    ));
    events
}

fn gemini_calls(indices: impl Iterator<Item = u64>) -> Vec<(String, String)> {
    let mut events: Vec<(&str, Value)> = indices
        .map(|index| {
            let call = json!({"functionCall": {"id": format!("fc_{index}"), "name": "get_weather", "args": {}}});
            (
                SSE_MESSAGE,
                json!({"candidates": [{"content": {"parts": [call], "role": "model"}}]}),
            )
        })
        .collect();
    events.push((
        SSE_MESSAGE,
        json!({"candidates": [{"content": {"parts": [], "role": "model"}, "finishReason": "STOP"}]}),
    ));
    sse(&events)
}

#[test]
fn index_bounds() {
    for index in [
        u64::from(u32::MAX),
        u64::from(u32::MAX) + 1,
        MAX_INDEXED_PARTS,
    ] {
        let (_, decoded) = decode_stream(Provider::OpenAi, &openai_calls([index].into_iter()));
        assert_eq!(decoded, invalid_response(), "openai index {index}");
    }
    let (_, last_slot) = decode_stream(
        Provider::OpenAi,
        &openai_calls([MAX_INDEXED_PARTS - 1].into_iter()),
    );
    assert!(matches!(last_slot, Decoded::Reply(_)), "{last_slot:?}");

    let anthropic = sse(&[(
        "content_block_start",
        json!({"type": "content_block_start", "index": u32::MAX, "content_block": {"type": "text", "text": ""}}),
    )]);
    assert_eq!(
        decode_stream(Provider::Anthropic, &anthropic).1,
        invalid_response()
    );

    let distinct_calls = [
        (CHAT, openai_calls(0..MAX_INDEXED_PARTS)),
        (RESPONSES, responses_calls(0..MAX_INDEXED_PARTS)),
        (GEMINI, gemini_calls(0..MAX_INDEXED_PARTS)),
    ];
    for (codec, events) in distinct_calls {
        let (items, distinct_1024) = decode_items(&codec_entry(codec), &events);
        let Decoded::Reply(reply) = &distinct_1024 else {
            panic!("{codec:?}: expected a reply, got {distinct_1024:?}");
        };
        assert_eq!(reply.parts.len(), 1024, "{codec:?}");
        let calls = streamed_calls(&items);
        assert_eq!(calls.len(), 1024, "{codec:?}");
        assert!(calls.iter().all(|call| call.ended), "{codec:?}");
        assert!(
            items.len() <= events.len() + 2 * calls.len(),
            "{codec:?}: {} items",
            items.len()
        );
    }
    let distinct_1025 = [
        (CHAT, openai_calls(0..=MAX_INDEXED_PARTS)),
        (RESPONSES, responses_calls(0..=MAX_INDEXED_PARTS)),
        (GEMINI, gemini_calls(0..=MAX_INDEXED_PARTS)),
    ];
    for (codec, events) in distinct_1025 {
        assert_eq!(
            decode_items(&codec_entry(codec), &events).1,
            invalid_response(),
            "{codec:?}"
        );
    }

    let finish = openai_finish("stop").to_string();
    let content_chunk = |content: &str| {
        json!({"choices": [{"index": 0, "delta": {"content": content}, "finish_reason": null}]})
            .to_string()
    };
    let padding = MAX_REPLY_BYTES - finish.len() - content_chunk("").len();
    let at_cap = content_chunk(&"a".repeat(padding));
    let over_cap = content_chunk(&"a".repeat(padding + 1));
    for (chunk, fits) in [(at_cap, true), (over_cap, false)] {
        let events = vec![
            (SSE_MESSAGE.to_owned(), chunk),
            (SSE_MESSAGE.to_owned(), finish.clone()),
        ];
        let (_, decoded) = decode_stream(Provider::OpenAi, &events);
        assert_eq!(matches!(decoded, Decoded::Reply(_)), fits, "fits {fits}");
        if !fits {
            assert_eq!(decoded, invalid_response());
        }
    }
}

#[test]
fn model_stream_limits() {
    let mut run = Run::new();
    let effect = model_seq(&send(&mut run, &streamed(OPENAI_MODEL)));
    let done = (SSE_MESSAGE.to_owned(), DONE.to_owned());
    let filled = |extra: usize| {
        let data = "x".repeat(MAX_BATCH_BYTES - SSE_MESSAGE.len() + extra);
        vec![(SSE_MESSAGE.to_owned(), data)]
    };
    let rows = [
        (vec![done.clone(); MAX_BATCH_EVENTS], None),
        (
            vec![done.clone(); MAX_BATCH_EVENTS + 1],
            Some("events: must hold at most 256 events"),
        ),
        (filled(0), None),
        (filled(1), Some("events: must hold at most 1048576 bytes")),
    ];
    for (events, rejection) in rows {
        let input = model_stream(effect, &events);
        match rejection {
            None => {
                send(&mut run, &input);
            }
            Some(message) => assert_eq!(
                error(&mut run, &input),
                ("invalid_input".to_owned(), message.to_owned())
            ),
        }
    }
    let batch = [done];
    assert_eq!(
        error(&mut run, &model_stream(effect + 1, &batch)).0,
        "unexpected_input"
    );
    assert_eq!(
        error(&mut run, &stream_end(effect, 500)),
        (
            "invalid_input".to_owned(),
            "stream_end.status: must be a 2xx status; send other replies as http".to_owned()
        )
    );

    let mut version_0 = Run::new();
    let mut version_0_start = streamed(OPENAI_MODEL);
    for version_1_member in ["v", "tenant", "session"] {
        version_0_start
            .as_object_mut()
            .unwrap()
            .remove(version_1_member);
    }
    let version_0_effect = model_seq(&send(&mut version_0, &version_0_start));
    assert_eq!(
        error(&mut version_0, &model_stream(version_0_effect, &batch)),
        ("invalid_input".to_owned(), REQUIRES_V1.to_owned())
    );

    let mut unstreamed = Run::new();
    let started = send(
        &mut unstreamed,
        &start(OPENAI_MODEL, json!({"stream": false})),
    );
    let effect = model_seq(&started);
    for input in [model_stream(effect, &batch), stream_end(effect, OK)] {
        assert_eq!(
            error(&mut unstreamed, &input).0,
            "unexpected_input",
            "{input}"
        );
    }
}

fn openai_text_chunk(text: &str) -> (String, String) {
    let chunk =
        json!({"choices": [{"index": 0, "delta": {"content": text}, "finish_reason": null}]});
    (SSE_MESSAGE.to_owned(), chunk.to_string())
}

#[test]
fn split_canary_two_events() {
    let mut run = Run::new();
    let session = json!({"secrets": {"user": {"plain": CANARY}}, "stream": true});
    let effect = model_seq(&send(&mut run, &start(OPENAI_MODEL, session)));
    let (head, tail) = CANARY.split_at(9);
    let first = [openai_text_chunk(&format!("say {head}"))];
    let second = [
        openai_text_chunk(&format!("{tail} and ")),
        openai_text_chunk("canary"),
        (SSE_MESSAGE.to_owned(), openai_finish("stop").to_string()),
    ];
    let reply = stream_reply(&mut run, effect, &[&first, &second]);
    for doc in &reply.docs {
        let text = joined_text(doc);
        assert!(!text.contains(CANARY), "{text}");
    }
    assert!(reply.journal.iter().all(|entry| !entry.contains(CANARY)));
    let output = reply.last["result"]["output"].as_str().unwrap();
    assert_eq!(output, "say [REDACTED:plain] and canary");
    assert_eq!(joined_text(&reply.items()), output);
}

#[test]
fn drop_discards_partial() {
    let mut run = Run::new();
    let started = send(&mut run, &streamed(OPENAI_MODEL));
    let first_call = model_seq(&started);
    let partial = [
        openai_text_chunk("Par"),
        openai_text_chunk("tial "),
        openai_text_chunk("draft"),
    ];
    let streamed_partial = send(&mut run, &model_stream(first_call, &partial));
    assert_eq!(
        doc_items(&streamed_partial),
        vec![StreamItem::Text("Partial draft".to_owned())]
    );
    let dropped = send(&mut run, &failure(first_call, "connection"));
    let retry = model_effect(&dropped);
    assert_eq!(retry["attempt"], 1, "{dropped}");
    let text = fixture("openai-stream-text");
    let batches: Vec<&[(String, String)]> = vec![&text.events];
    let reply = stream_reply(&mut run, model_seq(&dropped), &batches);
    let journal = [entry_texts(&started), entry_texts(&dropped), reply.journal].concat();
    assert!(
        journal.iter().all(|entry| !entry.contains("tial")),
        "{journal:?}"
    );
    assert_eq!(reply.last["result"]["output"], "Hello! How can I help?");
}

#[test]
fn stream_flag_effect_and_body() {
    let include_usage = json!({"include_usage": true});
    let rows = [
        (
            OPENAI_MODEL,
            json!(true),
            include_usage.clone(),
            "/chat/completions",
        ),
        (
            LOCAL_MODEL,
            json!(true),
            include_usage.clone(),
            "/chat/completions",
        ),
        (ANTHROPIC_MODEL, json!(true), Value::Null, "/v1/messages"),
        (
            GEMINI_MODEL,
            Value::Null,
            Value::Null,
            "/v1beta/models/gemini-3.5-flash:streamGenerateContent?alt=sse",
        ),
    ];
    for (model, stream, stream_options, path) in rows {
        let mut run = Run::new();
        let started = send(&mut run, &streamed(model));
        let effect = model_effect(&started);
        let request: Value = serde_json::from_str(effect["request"].as_str().unwrap()).unwrap();
        assert_eq!(effect["http"]["stream"], true, "{model}");
        assert_eq!(effect["http"]["path"], path, "{model}");
        assert_eq!(request["stream"], stream, "{model}");
        assert_eq!(request["stream_options"], stream_options, "{model}");

        let mut plain = Run::new();
        let started = send(&mut plain, &start(model, json!({"stream": false})));
        let effect = model_effect(&started);
        let request: Value = serde_json::from_str(effect["request"].as_str().unwrap()).unwrap();
        assert!(effect["http"].get("stream").is_none(), "{model}");
        assert!(request.get("stream").is_none(), "{model}");
        assert!(request.get("stream_options").is_none(), "{model}");
    }
}

fn stream_failure(
    class: Class,
    code: Option<&str>,
    text: Option<&str>,
    usage: Option<Usage>,
) -> Decoded {
    Decoded::Failure {
        failure: Failure {
            class,
            status: Some(OK),
            code: code.map(str::to_owned),
            retry_after_ms: None,
            usage,
        },
        text: text.map(str::to_owned),
    }
}

#[test]
fn responses_stream_terminal_events() {
    let text_output = json!([{
        "id": "msg_1",
        "type": "message",
        "role": "assistant",
        "status": "completed",
        "content": [{"type": "output_text", "text": "Hi", "annotations": []}],
    }]);
    let usage = Some(Usage {
        input_tokens: 40,
        output_tokens: 12,
        estimated: false,
    });
    let reply = |stop| {
        Decoded::Reply(Reply {
            parts: vec![Piece::Text("Hi".to_owned())],
            stop,
            usage,
        })
    };
    let rows = [
        (
            Some(responses_terminal(
                "response.completed",
                responses_body("completed", text_output.clone(), json!({})),
            )),
            reply(Stop::End),
        ),
        (
            Some(responses_terminal(
                "response.incomplete",
                responses_body(
                    "incomplete",
                    text_output.clone(),
                    json!({"incomplete_details": {"reason": "max_output_tokens"}}),
                ),
            )),
            reply(Stop::Truncated),
        ),
        (
            Some(responses_terminal(
                "response.failed",
                responses_body(
                    "failed",
                    json!([]),
                    json!({"error": {"code": "server_error", "message": "Server broke."}}),
                ),
            )),
            stream_failure(
                Class::ServerError,
                Some("server_error"),
                Some("Server broke."),
                usage,
            ),
        ),
        (
            Some(responses_event(
                "error",
                json!({"code": "rate_limit_exceeded", "message": "Slow down.", "param": null}),
            )),
            stream_failure(
                Class::RateLimited,
                Some("rate_limit_exceeded"),
                Some("Slow down."),
                None,
            ),
        ),
        (None, stream_failure(Class::Connection, None, None, None)),
    ];
    for (terminal, expected) in rows {
        let mut events = vec![responses_text_delta("Hi")];
        events.extend(terminal);
        let (items, decoded) = decode_items(&codec_entry(RESPONSES), &events);
        assert_eq!(items, vec![StreamItem::Text("Hi".to_owned())], "{events:?}");
        assert_eq!(decoded, expected, "{events:?}");
    }
}

fn chat_call(
    index: u64,
    id: Option<&str>,
    name: Option<&str>,
    arguments: Option<&str>,
) -> (String, String) {
    let mut function = json!({});
    if let Some(name) = name {
        function["name"] = json!(name);
    }
    if let Some(arguments) = arguments {
        function["arguments"] = json!(arguments);
    }
    let mut call = json!({"index": index, "function": function});
    if let Some(id) = id {
        call["id"] = json!(id);
        call["type"] = json!("function");
    }
    let chunk =
        json!({"choices": [{"index": 0, "delta": {"tool_calls": [call]}, "finish_reason": null}]});
    (SSE_MESSAGE.to_owned(), chunk.to_string())
}

fn chat_finish() -> (String, String) {
    (
        SSE_MESSAGE.to_owned(),
        openai_finish("tool_calls").to_string(),
    )
}

fn anthropic_event(kind: &str, members: Value) -> (String, String) {
    let mut data = json!({"type": kind});
    data.as_object_mut()
        .unwrap()
        .extend(members.as_object().unwrap().clone());
    (kind.to_owned(), data.to_string())
}

fn anthropic_tool_start(index: u64) -> (String, String) {
    anthropic_event(
        "content_block_start",
        json!({"index": index, "content_block": {"type": "tool_use", "id": "toolu_1", "name": "get_weather", "input": {}}}),
    )
}

fn anthropic_json_delta(index: u64) -> (String, String) {
    anthropic_event(
        "content_block_delta",
        json!({"index": index, "delta": {"type": "input_json_delta", "partial_json": "{}"}}),
    )
}

fn anthropic_stop(index: u64) -> (String, String) {
    anthropic_event("content_block_stop", json!({"index": index}))
}

#[test]
fn lifecycle_breaks_drop_the_reply() {
    let chat_started = || chat_call(0, Some("call_a"), Some("get_weather"), Some(""));
    let chat_breaks = || {
        vec![
            (
                "start twice",
                vec![chat_started(), chat_call(0, Some("call_b"), None, None)],
            ),
            (
                "delta before start",
                vec![chat_call(0, None, None, Some("{}"))],
            ),
            (
                "end before start",
                vec![chat_call(0, Some("call_a"), None, None), chat_finish()],
            ),
            (
                "delta after end",
                vec![
                    chat_started(),
                    chat_finish(),
                    chat_call(0, None, None, Some("{}")),
                ],
            ),
            (
                "start after end",
                vec![
                    chat_started(),
                    chat_finish(),
                    chat_call(1, Some("call_b"), Some("get_weather"), Some("")),
                ],
            ),
        ]
    };
    let chat_probe = vec![openai_text_chunk("after")];
    let anthropic_breaks = vec![
        (
            "start twice",
            vec![anthropic_tool_start(0), anthropic_tool_start(0)],
        ),
        ("delta before start", vec![anthropic_json_delta(0)]),
        ("end before start", vec![anthropic_stop(0)]),
        (
            "delta after end",
            vec![
                anthropic_tool_start(0),
                anthropic_stop(0),
                anthropic_json_delta(0),
            ],
        ),
        (
            "end twice",
            vec![
                anthropic_tool_start(0),
                anthropic_stop(0),
                anthropic_stop(0),
            ],
        ),
    ];
    let anthropic_probe = vec![
        anthropic_event(
            "content_block_start",
            json!({"index": 9, "content_block": {"type": "text", "text": ""}}),
        ),
        anthropic_event(
            "content_block_delta",
            json!({"index": 9, "delta": {"type": "text_delta", "text": "after"}}),
        ),
    ];
    let responses_breaks = vec![
        (
            "start twice",
            vec![responses_call_added(0), responses_call_added(0)],
        ),
        ("delta before start", vec![responses_call_delta(0, "{}")]),
        ("end before start", vec![responses_call_done(0)]),
        (
            "delta after end",
            vec![
                responses_call_added(0),
                responses_call_done(0),
                responses_call_delta(0, "{}"),
            ],
        ),
        (
            "end twice",
            vec![
                responses_call_added(0),
                responses_call_done(0),
                responses_call_done(0),
            ],
        ),
    ];
    let responses_probe = vec![
        responses_text_delta("after"),
        responses_terminal(
            "response.completed",
            responses_body("completed", json!([]), json!({})),
        ),
    ];
    let codecs = [
        (CHAT, chat_breaks(), chat_probe.clone()),
        (LOCAL, chat_breaks(), chat_probe),
        (ANTHROPIC, anthropic_breaks, anthropic_probe),
        (RESPONSES, responses_breaks, responses_probe),
    ];
    for (codec, breaks, probe) in codecs {
        for (label, events) in breaks {
            let mut decoder = StreamDecoder::new(&codec_entry(codec));
            let (breaking, before) = events.split_last().unwrap();
            for (event, data) in before {
                decoder.push(event, data);
            }
            let after: Vec<StreamItem> = std::iter::once(breaking)
                .chain(&probe)
                .flat_map(|(event, data)| decoder.push(event, data))
                .collect();
            assert_eq!(after, Vec::new(), "{codec:?} {label}");
            assert_eq!(
                decoder.finish(OK, &BTreeMap::new(), NOW_MS),
                invalid_response(),
                "{codec:?} {label}"
            );
        }
    }
}

#[test]
fn chat_start_waits_for_complete_id_and_name() {
    let oslo = r#"{"city":"Oslo"}"#;
    let split = [
        chat_call(0, Some("call_"), Some("get_"), None),
        chat_call(0, Some("a"), Some("weather"), None),
        chat_call(0, None, None, Some(oslo)),
        chat_finish(),
    ];
    let (items, decoded) = decode_items(&codec_entry(CHAT), &split);
    assert_eq!(
        items,
        vec![
            StreamItem::ToolCallStart {
                index: 0,
                call_id: "call_a".to_owned(),
                name: "get_weather".to_owned(),
            },
            StreamItem::ToolCallDelta {
                index: 0,
                arguments: oslo.to_owned(),
            },
            StreamItem::ToolCallEnd { index: 0 },
        ]
    );
    assert!(matches!(decoded, Decoded::Reply(_)), "{decoded:?}");

    let late_name = [
        chat_call(0, Some("call_a"), Some("get_weather"), Some("")),
        chat_call(0, None, Some("_v2"), None),
        chat_finish(),
    ];
    assert_eq!(
        decode_items(&codec_entry(CHAT), &late_name).1,
        invalid_response()
    );

    let without_arguments = [
        chat_call(0, Some("call_a"), Some("get_weather"), None),
        chat_finish(),
    ];
    assert_eq!(
        decode_items(&codec_entry(CHAT), &without_arguments).0,
        vec![
            StreamItem::ToolCallStart {
                index: 0,
                call_id: "call_a".to_owned(),
                name: "get_weather".to_owned(),
            },
            StreamItem::ToolCallEnd { index: 0 },
        ]
    );
}

#[test]
fn gemini_call_part_yields_start_delta_end() {
    let chunk = |parts: Value| {
        let chunk = json!({"candidates": [{"content": {"parts": parts, "role": "model"}, "finishReason": "STOP"}]});
        (SSE_MESSAGE.to_owned(), chunk.to_string())
    };
    let two_calls = chunk(json!([
        {"functionCall": {"id": "fc_oslo", "name": "get_weather", "args": {"city": "Oslo"}}},
        {"functionCall": {"id": "fc_now", "name": "get_time"}},
    ]));
    let (items, _) = decode_items(&codec_entry(GEMINI), &[two_calls]);
    assert_eq!(
        items,
        vec![
            StreamItem::ToolCallStart {
                index: 0,
                call_id: "fc_oslo".to_owned(),
                name: "get_weather".to_owned(),
            },
            StreamItem::ToolCallDelta {
                index: 0,
                arguments: r#"{"city":"Oslo"}"#.to_owned(),
            },
            StreamItem::ToolCallEnd { index: 0 },
            StreamItem::ToolCallStart {
                index: 1,
                call_id: "fc_now".to_owned(),
                name: "get_time".to_owned(),
            },
            StreamItem::ToolCallDelta {
                index: 1,
                arguments: "{}".to_owned(),
            },
            StreamItem::ToolCallEnd { index: 1 },
        ]
    );

    let missing_id = chunk(json!([{"functionCall": {"name": "get_weather", "args": {}}}]));
    assert_eq!(
        decode_items(&codec_entry(GEMINI), &[missing_id]),
        (Vec::new(), invalid_response())
    );
}

#[test]
fn responses_reasoning_and_unknown_events_emit_nothing() {
    let reasoning =
        json!({"id": "rs_1", "type": "reasoning", "summary": [], "encrypted_content": "enc-rs_1"});
    let summary = json!({"output_index": 0, "item_id": "rs_1", "summary_index": 0});
    let with = |extra: Value| {
        let mut members = summary.clone();
        members
            .as_object_mut()
            .unwrap()
            .extend(extra.as_object().unwrap().clone());
        members
    };
    let events = vec![
        responses_event(
            "response.output_item.added",
            json!({"output_index": 0, "item": reasoning}),
        ),
        responses_event(
            "response.reasoning_summary_part.added",
            with(json!({"part": {"type": "summary_text", "text": ""}})),
        ),
        responses_event(
            "response.reasoning_summary_text.delta",
            with(json!({"delta": "Thinking"})),
        ),
        responses_event(
            "response.reasoning_summary_text.done",
            with(json!({"text": "Thinking"})),
        ),
        responses_event(
            "response.output_item.done",
            json!({"output_index": 0, "item": reasoning}),
        ),
        responses_event("response.future_event", json!({"payload": {"index": 7}})),
        (SSE_MESSAGE.to_owned(), DONE.to_owned()),
        responses_terminal(
            "response.completed",
            responses_body("completed", json!([reasoning]), json!({})),
        ),
    ];
    let (items, decoded) = decode_items(&codec_entry(RESPONSES), &events);
    assert_eq!(items, Vec::new());
    let Decoded::Reply(reply) = &decoded else {
        panic!("expected a reply, got {decoded:?}");
    };
    assert!(
        matches!(
            reply.parts.as_slice(),
            [Piece::Opaque {
                provider: Provider::OpenAi,
                ..
            }]
        ),
        "{reply:?}"
    );
}

const SLASHED_SECRET: &str = "tok/7f3a9c-call";
const QUOTED_SECRET: &str = "can\"ary\\esc\n51b";
const SLASHED_PLACEHOLDER: &str = "[REDACTED:slashed]";
const ARGUMENT_PLACEHOLDER: &str = "[REDACTED:]";

fn secret_session() -> Value {
    json!({
        "secrets": {"user": {"slashed": SLASHED_SECRET, "quoted": QUOTED_SECRET}},
        "stream": true,
    })
}

fn start_with_secrets(run: &mut Run) -> u64 {
    model_seq(&send(run, &start(OPENAI_MODEL, secret_session())))
}

fn held_call(index: u64, call_id: &str) -> (String, String) {
    chat_call(
        index,
        Some(call_id),
        Some("get_weather"),
        Some(r#"{"k":"tok/7f"#),
    )
}

#[test]
fn streamed_call_parts_are_redacted() {
    let events = [
        chat_call(0, Some("tok/7f"), Some("get_tok/7"), None),
        chat_call(0, Some("3a9c-call"), Some("f3a9c-call"), None),
        chat_call(0, None, None, Some(r#"{"plain":"tok/7f"#)),
        chat_call(0, None, None, Some(r#"3a9c-call","solidus":"tok\/7f"#)),
        chat_call(0, None, None, Some(r#"3a9c-call","unicode":"\u00"#)),
        chat_call(
            0,
            None,
            None,
            Some(r#"74ok/7f3a9c-call","quoted":"can\"ar"#),
        ),
        chat_call(0, None, None, Some(r#"y\\esc\n51b"}"#)),
        chat_finish(),
    ];
    let mut run = Run::new();
    let effect = start_with_secrets(&mut run);
    let batches: Vec<&[(String, String)]> = events.chunks(1).collect();
    let items = stream_reply(&mut run, effect, &batches).items();
    assert_eq!(
        ended_calls(&items),
        vec![(
            SLASHED_PLACEHOLDER.to_owned(),
            format!("get_{SLASHED_PLACEHOLDER}"),
            json!({
                "plain": ARGUMENT_PLACEHOLDER,
                "solidus": ARGUMENT_PLACEHOLDER,
                "unicode": ARGUMENT_PLACEHOLDER,
                "quoted": ARGUMENT_PLACEHOLDER,
            }),
        )]
    );
}

#[test]
fn stream_end_tail_closes_open_calls() {
    let mut run = Run::new();
    let effect = start_with_secrets(&mut run);
    let batch = [
        openai_text_chunk("say tok/7"),
        held_call(0, "call_a"),
        held_call(1, "call_b"),
    ];
    let streamed = send(&mut run, &model_stream(effect, &batch));
    assert_eq!(
        streamed["stream"],
        json!([
            {"type": "text_delta", "text": "say "},
            {"type": "tool_call_start", "index": 0, "call_id": "call_a", "name": "get_weather"},
            {"type": "tool_call_delta", "index": 0, "arguments": r#"{"k":""#},
            {"type": "tool_call_start", "index": 1, "call_id": "call_b", "name": "get_weather"},
            {"type": "tool_call_delta", "index": 1, "arguments": r#"{"k":""#},
        ]),
        "{streamed}"
    );
    let ended = send(&mut run, &stream_end(effect, OK));
    assert_eq!(
        ended["stream"],
        json!([
            {"type": "text_delta", "text": "tok/7"},
            {"type": "tool_call_delta", "index": 0, "arguments": "tok/7f"},
            {"type": "tool_call_end", "index": 0},
            {"type": "tool_call_delta", "index": 1, "arguments": "tok/7f"},
            {"type": "tool_call_end", "index": 1},
        ]),
        "{ended}"
    );
}

#[test]
fn failure_mid_stream_closes_open_calls() {
    type Ending = fn(u64) -> Value;
    let endings: [(&str, Ending); 2] = [
        ("timeout", |effect| failure(effect, "timeout")),
        ("close", |_| json!({"type": "close"})),
    ];
    for (label, ending) in endings {
        let mut run = Run::new();
        let effect = start_with_secrets(&mut run);
        send(&mut run, &model_stream(effect, &[held_call(0, "call_a")]));
        let ended = send(&mut run, &ending(effect));
        assert_eq!(
            ended["stream"],
            json!([
                {"type": "tool_call_delta", "index": 0, "arguments": "tok/7f"},
                {"type": "tool_call_end", "index": 0},
            ]),
            "{label}: {ended}"
        );
    }
}

#[test]
fn lifecycle_break_mid_stream_fails_without_panic() {
    let mut run = Run::new();
    let effect = model_seq(&send(&mut run, &streamed(OPENAI_MODEL)));
    let start_twice = [
        chat_call(0, Some("call_a"), Some("get_weather"), Some("")),
        chat_call(0, Some("call_b"), None, None),
    ];
    send(&mut run, &model_stream(effect, &start_twice));
    let failed = send(&mut run, &stream_end(effect, OK));
    let entry: Value = serde_json::from_str(&entry_texts(&failed)[0]).unwrap();
    assert_eq!(
        (&entry["type"], &entry["class"]),
        (&json!("model_failed"), &json!("invalid_response")),
        "{failed}"
    );
    assert_eq!(
        doc_items(&failed),
        vec![StreamItem::ToolCallEnd { index: 0 }]
    );
    let continued = send(&mut run, &json!({"type": "continue"}));
    let text = fixture("openai-stream-text");
    let reply = stream_reply(&mut run, model_seq(&continued), &[&text.events]);
    assert_eq!(reply.last["result"]["output"], "Hello! How can I help?");
}

#[test]
fn retry_attempt_starts_with_no_open_calls() {
    let mut run = Run::new();
    let effect = model_seq(&send(&mut run, &streamed(OPENAI_MODEL)));
    let opened = [chat_call(0, Some("call_a"), Some("get_weather"), Some("{"))];
    send(&mut run, &model_stream(effect, &opened));
    let retried = send(&mut run, &failure(effect, "connection"));
    let retry_call = [
        chat_call(0, Some("call_b"), Some("get_weather"), Some("{}")),
        chat_finish(),
    ];
    let reply = stream_reply(&mut run, model_seq(&retried), &[&retry_call]);
    assert_eq!(
        reply.docs[0].first(),
        Some(&StreamItem::ToolCallStart {
            index: 0,
            call_id: "call_b".to_owned(),
            name: "get_weather".to_owned(),
        })
    );
    assert_eq!(
        ended_calls(&reply.items()),
        vec![("call_b".to_owned(), "get_weather".to_owned(), json!({}))]
    );
}

#[test]
fn one_doc_per_sse_batch() {
    const CALLS: u64 = 4;
    const ARGUMENT_LETTERS: usize = 28;
    const TEXT_CHUNK: &str = "word ";
    let mut calls = Vec::new();
    for index in 0..CALLS {
        let call_id = format!("call_{index}");
        calls.push(chat_call(
            index,
            Some(&call_id),
            Some("get_weather"),
            Some(r#"{"city":""#),
        ));
        calls.extend((0..ARGUMENT_LETTERS).map(|_| chat_call(index, None, None, Some("o"))));
        calls.push(chat_call(index, None, None, Some(r#""}"#)));
    }
    let text_chunks = MAX_BATCH_EVENTS - calls.len() - 1;
    let mut batch: Vec<(String, String)> =
        std::iter::repeat_n(openai_text_chunk(TEXT_CHUNK), text_chunks).collect();
    batch.extend(calls);
    batch.push(chat_finish());
    assert_eq!(batch.len(), MAX_BATCH_EVENTS);

    let mut run = Run::new();
    let effect = model_seq(&send(&mut run, &streamed(OPENAI_MODEL)));
    let items = doc_items(&send(&mut run, &model_stream(effect, &batch)));

    assert!(
        items.len() <= batch.len() + 2 * CALLS as usize,
        "{}",
        items.len()
    );
    assert_eq!(items[0], StreamItem::Text(TEXT_CHUNK.repeat(text_chunks)));
    assert_eq!(
        items
            .iter()
            .filter(|item| matches!(item, StreamItem::Text(_)))
            .count(),
        1
    );
    let city = "o".repeat(ARGUMENT_LETTERS);
    let expected: Vec<CallView> = (0..CALLS)
        .map(|index| {
            (
                format!("call_{index}"),
                "get_weather".to_owned(),
                json!({"city": city}),
            )
        })
        .collect();
    assert_eq!(ended_calls(&items), expected);
}
