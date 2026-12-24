use std::collections::BTreeMap;

use hawser_agents_core::Run;
use hawser_agents_core::canonical;
use hawser_agents_core::codec::{
    self, Class, Decoded, Failure, Provider, Reply, RequestView, Stop, Usage, gemini,
};
use hawser_agents_core::history::{Message, Piece, handoff_seed};
use hawser_agents_core::protocol::{Route, ToolOutcome, ToolSpec};
use hawser_agents_core::runtime::{Api, ChainEntry};
use serde_json::{Value, json};

const NOW_MS: u64 = 1_765_362_000_000;
const MAX_OUTPUT_TOKENS: u64 = 1024;
const DUMMY_SIGNATURE: &str = "skip_thought_signature_validator";
const FUNCTION_CALLS_SIGNATURE: &str =
    "CuQBAdHtim9yNnX1c3pKbW1aT2V4ZkFQd0xuS3RqYlpGc0dRa2xZcE5mZ1dPaVh3";
const TEXT_SIGNATURE: &str = "EsYBCsMBAdHtim8zQ0FvYkR6VmJ5T3JxSWlGc2hQbXlUd0hKcGVnY1E";
const THOUGHT_REPLY_SIGNATURE: &str = "CtwBAdHtim9WcFhLb0pZTmRrRnhQUXJHdUVjVG1zU2JZbkx6";
const GEMINI_MODEL: &str = "gemini-3.5-flash";
const ANTHROPIC_MODEL: &str = "claude-haiku-4-5";
const OVERLOADED_BODY: &str = r#"{"error":{"message":"overloaded"}}"#;

macro_rules! fixture {
    ($dir:literal, $name:literal) => {
        include_str!(concat!(
            env!("CARGO_MANIFEST_DIR"),
            "/../../conformance/",
            $dir,
            "/provider/",
            $name
        ))
    };
}

fn entry() -> ChainEntry {
    ChainEntry {
        model: GEMINI_MODEL.to_owned(),
        provider: Provider::Gemini,
        context_window: 1_048_576,
        max_output_tokens: MAX_OUTPUT_TOKENS,
        api: Api::ProviderDefault,
    }
}

fn weather_tool() -> ToolSpec {
    ToolSpec {
        name: "weather".to_owned(),
        description: "Current weather".to_owned(),
        parameters: canonical::encode(&json!({
            "type": "object",
            "properties": {"city": {"type": "string"}},
            "required": ["city"],
        })),
        requires_approval: false,
        at_most_once: false,
        route: Route::Host,
        redact: Vec::new(),
    }
}

fn call(id: &str, city: &str) -> Piece {
    Piece::ToolCall {
        id: id.to_owned(),
        name: "weather".to_owned(),
        arguments: canonical::encode(&json!({"city": city})),
    }
}

fn carrier(signature: &str) -> Piece {
    Piece::Opaque {
        provider: Provider::Gemini,
        value: canonical::encode(&json!({"thoughtSignature": signature})),
    }
}

fn sunny(call_id: &str, seq: u64) -> Message {
    Message::tool(
        call_id.to_owned(),
        ToolOutcome::Output(canonical::string("sunny")),
        seq,
    )
}

fn encode(instructions: &str, tools: &[ToolSpec], messages: &[Message]) -> String {
    let tools: Vec<&ToolSpec> = tools.iter().collect();
    let entry = entry();
    let view = RequestView {
        entry: &entry,
        instructions,
        tools: &tools,
        messages,
        stream: false,
    };
    gemini::encode(&view).into()
}

fn decode(status: u16, body: &str) -> Decoded {
    gemini::decode(status, &BTreeMap::new(), body, NOW_MS)
}

fn usage(input_tokens: u64, output_tokens: u64) -> Option<Usage> {
    Some(Usage {
        input_tokens,
        output_tokens,
        estimated: false,
    })
}

fn reply(parts: Vec<Piece>, stop: Stop, usage: Option<Usage>) -> Decoded {
    Decoded::Reply(Reply { parts, stop, usage })
}

fn failure(class: Class, status: u16, code: Option<&str>, usage: Option<Usage>) -> Decoded {
    Decoded::Failure {
        failure: Failure {
            class,
            status: Some(status),
            code: code.map(str::to_owned),
            retry_after_ms: None,
            usage,
        },
        text: None,
    }
}

fn error(class: Class, status: u16, code: Option<&str>, text: Option<&str>) -> Decoded {
    Decoded::Failure {
        failure: Failure {
            class,
            status: Some(status),
            code: code.map(str::to_owned),
            retry_after_ms: None,
            usage: None,
        },
        text: text.map(str::to_owned),
    }
}

fn tool_call(id: &str, name: &str, arguments: Value) -> Piece {
    Piece::ToolCall {
        id: id.to_owned(),
        name: name.to_owned(),
        arguments: canonical::encode(&arguments),
    }
}

#[test]
fn gemini_request_bytes() {
    let messages = [
        Message::user("Weather?".to_owned(), 1),
        Message::assistant(
            vec![
                Piece::Text("Checking.".to_owned()),
                call("c1", "Oslo"),
                carrier("SIG1"),
                call("c2", "Rome"),
            ],
            2,
        ),
        Message::tool(
            "c1".to_owned(),
            ToolOutcome::Output(canonical::encode(&json!({"temp": 3}))),
            3,
        ),
        Message::tool(
            "c2".to_owned(),
            ToolOutcome::Error {
                message: "timeout".to_owned(),
            },
            4,
        ),
    ];

    let body = encode("Be brief.", &[weather_tool()], &messages);

    assert_eq!(
        body,
        concat!(
            r#"{"contents":["#,
            r#"{"parts":[{"text":"Weather?"}],"role":"user"},"#,
            r#"{"parts":[{"text":"Checking."},"#,
            r#"{"functionCall":{"args":{"city":"Oslo"},"id":"c1","name":"weather"},"thoughtSignature":"SIG1"},"#,
            r#"{"functionCall":{"args":{"city":"Rome"},"id":"c2","name":"weather"}}],"role":"model"},"#,
            r#"{"parts":["#,
            r#"{"functionResponse":{"id":"c1","name":"weather","response":{"output":{"temp":3}}}},"#,
            r#"{"functionResponse":{"id":"c2","name":"weather","response":{"error":"timeout"}}}],"role":"user"}],"#,
            r#""generationConfig":{"maxOutputTokens":1024},"#,
            r#""systemInstruction":{"parts":[{"text":"Be brief."}]},"#,
            r#""tools":[{"functionDeclarations":[{"description":"Current weather","name":"weather","#,
            r#""parametersJsonSchema":{"properties":{"city":{"type":"string"}},"required":["city"],"type":"object"}}]}]}"#,
        )
    );
    assert_eq!(
        encode("", &[], &[Message::user("Hi".to_owned(), 1)]),
        r#"{"contents":[{"parts":[{"text":"Hi"}],"role":"user"}],"generationConfig":{"maxOutputTokens":1024}}"#
    );
}

#[test]
fn seeded_zero_tool_request() {
    let seed = handoff_seed(&[
        Message::user("Weather?".to_owned(), 1),
        Message::assistant(vec![call("c1", "Oslo"), carrier("SIG1")], 2),
        Message::tool(
            "c1".to_owned(),
            ToolOutcome::Error {
                message: "timeout".to_owned(),
            },
            3,
        ),
    ]);

    let body = encode("", &[], &seed);

    assert_eq!(
        body,
        concat!(
            r#"{"contents":["#,
            r#"{"parts":[{"text":"Weather?"}],"role":"user"},"#,
            r#"{"parts":[{"text":"tool weather called with {\"city\":\"Oslo\"}"}],"role":"model"},"#,
            r#"{"parts":[{"text":"tool weather returned \"timeout\""}],"role":"user"}],"#,
            r#""generationConfig":{"maxOutputTokens":1024}}"#,
        )
    );
}

#[test]
fn gemini_path_and_headers() {
    assert_eq!(
        codec::path(&entry(), false),
        "/v1beta/models/gemini-3.5-flash:generateContent"
    );
    assert_eq!(
        codec::path(&entry(), true),
        "/v1beta/models/gemini-3.5-flash:streamGenerateContent?alt=sse"
    );
    assert_eq!(
        codec::headers(&entry()),
        [("content-type", "application/json")]
    );
}

#[test]
fn gemini_decode_pairs() {
    let cases = [
        (
            fixture!("governance", "gemini-text.json"),
            reply(
                vec![Piece::Text("Hello! How can I help you today?".to_owned())],
                Stop::End,
                usage(12, 9),
            ),
        ),
        (
            fixture!("governance", "gemini-function-calls.json"),
            reply(
                vec![
                    tool_call(
                        "8f2kq1zd",
                        "get_weather",
                        json!({"city": "Oslo", "unit": "celsius"}),
                    ),
                    carrier(FUNCTION_CALLS_SIGNATURE),
                    tool_call(
                        "3v9xw0hb",
                        "get_weather",
                        json!({"city": "Rome", "unit": "celsius"}),
                    ),
                ],
                Stop::End,
                usage(84, 154),
            ),
        ),
        (
            fixture!("governance", "gemini-signature.json"),
            reply(
                vec![
                    Piece::Text("It is 3 degrees in Oslo.".to_owned()),
                    carrier(TEXT_SIGNATURE),
                ],
                Stop::End,
                usage(160, 11),
            ),
        ),
        (
            fixture!("governance", "gemini-thought.json"),
            reply(
                vec![
                    Piece::Opaque {
                        provider: Provider::Gemini,
                        value: canonical::encode(&json!({
                            "text": "**Planning the lookup**\nThe user wants the weather in Oslo.",
                            "thought": true,
                        })),
                    },
                    Piece::Text("Let me check.".to_owned()),
                    tool_call("k2m7c4pa", "get_weather", json!({"city": "Oslo"})),
                    carrier(THOUGHT_REPLY_SIGNATURE),
                ],
                Stop::End,
                usage(70, 76),
            ),
        ),
        (
            fixture!("governance", "gemini-max-tokens.json"),
            reply(
                vec![Piece::Text("The three main causes are, first,".to_owned())],
                Stop::Truncated,
                usage(31, 8),
            ),
        ),
        (
            fixture!("governance", "gemini-safety.json"),
            failure(Class::Refused, 200, Some("SAFETY"), usage(27, 0)),
        ),
        (
            fixture!("governance", "gemini-recitation.json"),
            failure(Class::Refused, 200, Some("RECITATION"), usage(14, 9)),
        ),
        (
            fixture!("governance", "gemini-language.json"),
            failure(Class::Rejected, 200, Some("LANGUAGE"), usage(19, 0)),
        ),
        (
            fixture!("governance", "gemini-unknown-reason.json"),
            failure(Class::InvalidResponse, 200, None, None),
        ),
        (
            fixture!("governance", "gemini-block-reason.json"),
            failure(Class::Refused, 200, Some("PROHIBITED_CONTENT"), usage(8, 0)),
        ),
        (
            fixture!("governance", "gemini-no-candidates.json"),
            failure(Class::Refused, 200, None, usage(8, 0)),
        ),
        (
            fixture!("governance", "gemini-missing-id.json"),
            failure(Class::InvalidResponse, 200, None, None),
        ),
    ];
    for (body, expected) in cases {
        assert_eq!(decode(200, body), expected, "{body}");
    }
}

#[test]
fn gemini_stop_rules_for_calls_and_refusal_list() {
    let with_reason = |parts: Value, reason: &str| {
        json!({
            "candidates": [{"content": {"parts": parts, "role": "model"}, "finishReason": reason}],
            "usageMetadata": {"promptTokenCount": 5, "candidatesTokenCount": 2},
        })
        .to_string()
    };
    let call_part = json!([{"functionCall": {"name": "f", "args": {}, "id": "i1"}}]);
    let text_part = json!([{"text": "x"}]);
    let call_piece = || tool_call("i1", "f", json!({}));

    assert_eq!(
        decode(200, &with_reason(call_part.clone(), "OTHER")),
        reply(vec![call_piece()], Stop::End, usage(5, 2))
    );
    assert_eq!(
        decode(200, &with_reason(call_part, "MAX_TOKENS")),
        reply(vec![call_piece()], Stop::Truncated, usage(5, 2))
    );
    for reason in ["BLOCKLIST", "PROHIBITED_CONTENT", "SPII", "IMAGE_SAFETY"] {
        assert_eq!(
            decode(200, &with_reason(text_part.clone(), reason)),
            failure(Class::Refused, 200, Some(reason), usage(5, 2)),
            "{reason}"
        );
    }
}

#[test]
fn gemini_usage_sums() {
    let body = |usage: Value| {
        json!({
            "candidates": [{"content": {"parts": [{"text": "x"}], "role": "model"}, "finishReason": "STOP"}],
            "usageMetadata": usage,
        })
        .to_string()
    };
    let text = || vec![Piece::Text("x".to_owned())];
    let no_usage = r#"{"candidates":[{"content":{"parts":[{"text":"x"}],"role":"model"},"finishReason":"STOP"}]}"#;

    assert_eq!(
        decode(
            200,
            &body(json!({
                "promptTokenCount": 8,
                "toolUsePromptTokenCount": 398,
                "candidatesTokenCount": 62,
                "thoughtsTokenCount": 20,
                "totalTokenCount": 488,
            }))
        ),
        reply(text(), Stop::End, usage(406, 82))
    );
    assert_eq!(decode(200, no_usage), reply(text(), Stop::End, None));
    assert_eq!(
        decode(200, &body(json!({"candidatesTokenCount": 2}))),
        reply(text(), Stop::End, None)
    );
    assert_eq!(
        decode(
            200,
            &body(json!({"promptTokenCount": "8", "candidatesTokenCount": 2}))
        ),
        failure(Class::InvalidResponse, 200, None, None)
    );
}

#[test]
fn gemini_status_classes() {
    let error_body = |code: u16, status: &str| {
        json!({"error": {"code": code, "message": "m", "status": status}}).to_string()
    };
    let long_status = "X".repeat(65);
    let cases = [
        (
            429,
            fixture!("governance", "gemini-error-rate-limit.json").to_owned(),
            Class::RateLimited,
            Some("RESOURCE_EXHAUSTED"),
            Some("You exceeded your current quota, please check your plan and billing details."),
        ),
        (
            499,
            error_body(499, "CANCELLED"),
            Class::Connection,
            Some("CANCELLED"),
            Some("m"),
        ),
        (
            503,
            error_body(503, "UNAVAILABLE"),
            Class::Overloaded,
            Some("UNAVAILABLE"),
            Some("m"),
        ),
        (
            500,
            error_body(500, "INTERNAL"),
            Class::ServerError,
            Some("INTERNAL"),
            Some("m"),
        ),
        (
            408,
            error_body(408, "DEADLINE_EXCEEDED"),
            Class::Timeout,
            Some("DEADLINE_EXCEEDED"),
            Some("m"),
        ),
        (
            409,
            error_body(409, "ABORTED"),
            Class::Conflict,
            Some("ABORTED"),
            Some("m"),
        ),
        (
            400,
            r#"{"error":{"code":400,"message":"API key not valid","status":"INVALID_ARGUMENT"}}"#
                .to_owned(),
            Class::Rejected,
            Some("INVALID_ARGUMENT"),
            Some("API key not valid"),
        ),
        (
            400,
            error_body(400, &long_status),
            Class::Rejected,
            None,
            Some("m"),
        ),
        (
            502,
            "<html><body>Bad Gateway</body></html>".to_owned(),
            Class::ServerError,
            None,
            None,
        ),
    ];
    for (status, body, class, code, text) in cases {
        assert_eq!(
            decode(status, &body),
            error(class, status, code, text),
            "{status} {body}"
        );
    }
}

#[test]
fn error_without_string_message_has_no_text() {
    for body in [r#"{"error":{"type":"x"}}"#, r#"{"error":{"message":42}}"#] {
        assert_eq!(
            decode(400, body),
            error(Class::Rejected, 400, None, None),
            "{body}"
        );
    }
}

#[test]
fn gemini_trim_dummy_signature() {
    let messages = [
        Message::user("Weather in Oslo and Rome?".to_owned(), 1),
        Message::assistant(
            vec![
                Piece::Text("Checking.".to_owned()),
                call("c1", "Oslo"),
                call("c2", "Rome"),
            ],
            2,
        ),
        sunny("c1", 3),
        sunny("c2", 4),
        Message::assistant(vec![call("c3", "Paris"), carrier("REAL")], 5),
        sunny("c3", 6),
        Message::assistant(vec![Piece::Text("Noted.".to_owned())], 7),
        Message::user("And Bern?".to_owned(), 8),
        Message::assistant(
            vec![Piece::Text("Both sunny.".to_owned()), carrier("TEXT_SIG")],
            9,
        ),
    ];

    let body: Value = serde_json::from_str(&encode("", &[weather_tool()], &messages)).unwrap();

    let signatures: Vec<Vec<Option<&str>>> = body["contents"]
        .as_array()
        .unwrap()
        .iter()
        .filter(|content| content["role"] == "model")
        .map(|content| {
            content["parts"]
                .as_array()
                .unwrap()
                .iter()
                .map(|part| part.get("thoughtSignature").and_then(Value::as_str))
                .collect()
        })
        .collect();
    assert_eq!(
        signatures,
        [
            vec![None, Some(DUMMY_SIGNATURE), None],
            vec![Some("REAL")],
            vec![None],
            vec![Some("TEXT_SIG")],
        ]
    );
}

fn weather_tool_doc(name: &str) -> Value {
    json!({"name": name, "description": "Weather", "parameters": {"type": "object"}})
}

fn version_1_start(model: &str, fallback: &str, tool: &str) -> Value {
    json!({
        "type": "start",
        "v": 1,
        "run_id": "r1",
        "tenant": "acme",
        "agent": {
            "name": "a",
            "model": model,
            "instructions": "be brief",
            "tools": [weather_tool_doc(tool)],
            "runtime": {"fallback": [fallback], "retry": {"max_retries": 0}},
        },
        "input": "hi",
    })
}

fn send(run: &mut Run, input: &Value) -> Value {
    let doc: Value =
        serde_json::from_str(&run.handle_json(&serde_json::to_vec(input).unwrap())).unwrap();
    doc.get("ok")
        .unwrap_or_else(|| panic!("input {input} rejected: {doc}"))
        .clone()
}

fn effect_seqs(ok: &Value, kind: &str) -> Vec<u64> {
    ok["effects"]
        .as_array()
        .unwrap()
        .iter()
        .filter(|effect| effect["type"] == kind)
        .map(|effect| effect["seq"].as_u64().unwrap())
        .collect()
}

fn model_call(ok: &Value) -> &Value {
    let [effect] = ok["effects"].as_array().unwrap().as_slice() else {
        panic!("expected one effect, got {ok}");
    };
    assert_eq!(effect["type"], "model_call");
    effect
}

fn http(effect: u64, status: u16, body: &str) -> Value {
    json!({
        "type": "model_result",
        "effect": effect,
        "http": {"status": status, "headers": {}, "body": body},
        "now_ms": 0,
        "random": 0,
    })
}

fn fall_back_after_tool_step(start: &Value, first_reply: &str, failure_status: u16) -> Value {
    let mut run = Run::new();
    let started = send(&mut run, start);
    let first_call = model_call(&started)["seq"].as_u64().unwrap();
    let mut ok = send(&mut run, &http(first_call, 200, first_reply));
    for effect in effect_seqs(&ok.clone(), "tool_call") {
        ok = send(
            &mut run,
            &json!({"type": "tool_result", "effect": effect, "output": "3 C"}),
        );
    }
    let second_call = model_call(&ok)["seq"].as_u64().unwrap();
    send(
        &mut run,
        &http(second_call, failure_status, OVERLOADED_BODY),
    )
}

#[test]
fn foreign_opaque_skipped() {
    let into_gemini = fall_back_after_tool_step(
        &version_1_start(ANTHROPIC_MODEL, GEMINI_MODEL, "weather"),
        fixture!("providers", "anthropic-tool-use-thinking.json"),
        529,
    );
    let effect = model_call(&into_gemini);
    assert_eq!(effect["provider"], "gemini");
    assert_eq!(
        effect["http"]["path"],
        "/v1beta/models/gemini-3.5-flash:generateContent"
    );
    let request = effect["request"].as_str().unwrap();
    let request: Value = serde_json::from_str(request).unwrap();
    assert_eq!(
        request["contents"][1],
        json!({
            "parts": [{
                "functionCall": {
                    "args": {"city": "Prague", "unit": "celsius"},
                    "id": "toolu_01A09q90qw90lq917835lq9",
                    "name": "weather",
                },
                "thoughtSignature": DUMMY_SIGNATURE,
            }],
            "role": "model",
        })
    );

    let into_anthropic = fall_back_after_tool_step(
        &version_1_start(GEMINI_MODEL, ANTHROPIC_MODEL, "get_weather"),
        fixture!("governance", "gemini-function-calls.json"),
        503,
    );
    let effect = model_call(&into_anthropic);
    assert_eq!(effect["provider"], "anthropic");
    let request: Value = serde_json::from_str(effect["request"].as_str().unwrap()).unwrap();
    assert_eq!(
        request["messages"][1],
        json!({
            "content": [
                {"id": "8f2kq1zd", "input": {"city": "Oslo", "unit": "celsius"}, "name": "get_weather", "type": "tool_use"},
                {"id": "3v9xw0hb", "input": {"city": "Rome", "unit": "celsius"}, "name": "get_weather", "type": "tool_use"},
            ],
            "role": "assistant",
        })
    );
}

#[test]
fn local_decodes_openai_compatible_reply() {
    let local = ChainEntry {
        model: "llama3".to_owned(),
        provider: Provider::Local,
        ..entry()
    };
    assert_eq!(
        codec::decode(
            &local,
            200,
            &BTreeMap::new(),
            fixture!("governance", "local-tool-call.json"),
            NOW_MS
        ),
        reply(
            vec![tool_call("call_0", "get_weather", json!({"city": "Oslo"}))],
            Stop::End,
            usage(96, 21),
        )
    );
    assert_eq!(codec::path(&local, false), "/chat/completions");
    assert_eq!(
        codec::headers(&local),
        [("content-type", "application/json")]
    );
}
