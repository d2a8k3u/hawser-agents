use std::collections::BTreeMap;

use hawser_agents_core::Run;
use hawser_agents_core::codec::stream::StreamDecoder;
use hawser_agents_core::codec::{self, Class, Decoded, Failure, Provider, Reply, Usage};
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
const DONE: &str = "[DONE]";
const SSE_MESSAGE: &str = "message";

const EQUIVALENT_STREAMS: [(Provider, &str, &str); 8] = [
    (Provider::OpenAi, OPENAI_MODEL, "openai-stream-text"),
    (Provider::OpenAi, OPENAI_MODEL, "openai-stream-tool-calls"),
    (
        Provider::Anthropic,
        ANTHROPIC_MODEL,
        "anthropic-stream-text",
    ),
    (
        Provider::Anthropic,
        ANTHROPIC_MODEL,
        "anthropic-stream-tool-calls",
    ),
    (Provider::Gemini, GEMINI_MODEL, "gemini-stream-text"),
    (Provider::Gemini, GEMINI_MODEL, "gemini-stream-tool-calls"),
    (Provider::Local, LOCAL_MODEL, "local-stream-text"),
    (Provider::Local, LOCAL_MODEL, "local-stream-tool-calls"),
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

fn entry(provider: Provider) -> ChainEntry {
    ChainEntry {
        model: String::new(),
        provider,
        context_window: 200_000,
        max_output_tokens: 1024,
        api: Api::ProviderDefault,
    }
}

fn decode_stream(provider: Provider, events: &[(String, String)]) -> (String, Decoded) {
    let mut decoder = StreamDecoder::new(&entry(provider));
    let deltas = events
        .iter()
        .map(|(event, data)| decoder.push(event, data))
        .collect();
    (deltas, decoder.finish(OK, &BTreeMap::new(), NOW_MS))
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

struct Streamed {
    journal: Vec<String>,
    deltas: Vec<String>,
    last: Value,
}

fn stream_reply(run: &mut Run, effect: u64, batches: &[&[(String, String)]]) -> Streamed {
    let mut deltas = Vec::new();
    for batch in batches {
        let ok = send(run, &model_stream(effect, batch));
        assert_eq!(entry_texts(&ok), Vec::<String>::new(), "{ok}");
        deltas.push(ok["delta"].as_str().unwrap().to_owned());
    }
    let last = send(run, &stream_end(effect, OK));
    deltas.push(last["delta"].as_str().unwrap().to_owned());
    Streamed {
        journal: entry_texts(&last),
        deltas,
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
    for (provider, model, name) in EQUIVALENT_STREAMS {
        let fixture = fixture(name);
        let (deltas, decoded) = decode_stream(provider, &fixture.events);
        assert_eq!(
            decoded,
            codec::decode(
                &entry(provider),
                OK,
                &BTreeMap::new(),
                &fixture.twin,
                NOW_MS
            ),
            "{name}"
        );
        assert_eq!(deltas, reply_text(&decoded), "{name}");
        assert_eq!(
            streamed_journal(model, &fixture.events),
            http_journal(model, &fixture.twin),
            "{name}"
        );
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
                stop: hawser_agents_core::codec::Stop::End,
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

    let (_, distinct_1024) = decode_stream(Provider::OpenAi, &openai_calls(0..MAX_INDEXED_PARTS));
    let Decoded::Reply(reply) = &distinct_1024 else {
        panic!("expected a reply, got {distinct_1024:?}");
    };
    assert_eq!(reply.parts.len(), 1024);
    let (_, distinct_1025) = decode_stream(Provider::OpenAi, &openai_calls(0..=MAX_INDEXED_PARTS));
    assert_eq!(distinct_1025, invalid_response());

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
    for delta in &reply.deltas {
        assert!(!delta.contains(CANARY), "{delta}");
    }
    assert!(reply.journal.iter().all(|entry| !entry.contains(CANARY)));
    let output = reply.last["result"]["output"].as_str().unwrap();
    assert_eq!(output, "say [REDACTED:plain] and canary");
    assert_eq!(reply.deltas.concat(), output);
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
    assert_eq!(streamed_partial["delta"], "Partial draft");
    let dropped = send(
        &mut run,
        &json!({"type": "model_result", "effect": first_call, "failure": "connection", "random": 0}),
    );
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
