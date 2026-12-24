use std::collections::BTreeMap;

use hawser_agents_core::Run;
use hawser_agents_core::canonical::{self, Canonical};
use hawser_agents_core::codec::stream::{StreamDecoder, StreamItem};
use hawser_agents_core::codec::{
    Class, Decoded, Failure, Provider, Reply, RequestView, Stop, Usage, openai_responses,
};
use hawser_agents_core::history::{History, Message, Piece};
use hawser_agents_core::protocol::{Route, ToolOutcome, ToolSpec};
use hawser_agents_core::runtime::{Api, ChainEntry};
use serde_json::{Value, json};

const NOW_MS: u64 = 1_765_362_000_000;
const MAX_OUTPUT_TOKENS: u64 = 1024;
const OK: u16 = 200;
const SOL: &str = "gpt-6.2-sol";
const TERRA: &str = "gpt-6.1-terra";

fn entry() -> ChainEntry {
    ChainEntry {
        model: SOL.to_owned(),
        provider: Provider::OpenAi,
        context_window: 1_050_000,
        max_output_tokens: MAX_OUTPUT_TOKENS,
        api: Api::Responses,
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

fn call(id: &str, arguments: Canonical) -> Piece {
    Piece::ToolCall {
        id: id.to_owned(),
        name: "weather".to_owned(),
        arguments,
    }
}

fn reasoning_item(id: &str) -> Value {
    json!({"encrypted_content": format!("enc-{id}"), "id": id, "summary": [], "type": "reasoning"})
}

fn reasoning(model: &str, id: &str) -> Piece {
    Piece::Opaque {
        provider: Provider::OpenAi,
        value: canonical::encode(&json!({"item": reasoning_item(id), "model": model})),
    }
}

fn encode_with(
    instructions: &str,
    tools: &[ToolSpec],
    messages: &[Message],
    stream: bool,
) -> String {
    let entry = entry();
    let tools: Vec<&ToolSpec> = tools.iter().collect();
    let view = RequestView {
        entry: &entry,
        instructions,
        tools: &tools,
        messages,
        stream,
    };
    openai_responses::encode(&view).into()
}

fn encode(messages: &[Message]) -> String {
    encode_with("", &[], messages, false)
}

fn decode(status: u16, body: &str) -> Decoded {
    openai_responses::decode(SOL, status, &BTreeMap::new(), body, NOW_MS)
}

fn response(status: &str, output: Value, extra: Value) -> String {
    let mut response = json!({
        "id": "resp_1",
        "object": "response",
        "model": "gpt-6.2-sol-2026-11-13",
        "status": status,
        "output": output,
        "usage": {
            "input_tokens": 40,
            "input_tokens_details": {"cached_tokens": 0},
            "output_tokens": 12,
            "output_tokens_details": {"reasoning_tokens": 8},
            "total_tokens": 52,
        },
    });
    response
        .as_object_mut()
        .unwrap()
        .extend(extra.as_object().unwrap().clone());
    response.to_string()
}

fn message_item(content: Value) -> Value {
    json!({"content": content, "id": "msg_1", "role": "assistant", "status": "completed", "type": "message"})
}

fn output_text(text: &str) -> Value {
    json!({"annotations": [], "text": text, "type": "output_text"})
}

fn function_call_item(call_id: &str, arguments: &str) -> Value {
    json!({"arguments": arguments, "call_id": call_id, "id": format!("fc_{call_id}"), "name": "weather", "status": "completed", "type": "function_call"})
}

fn usage() -> Option<Usage> {
    Some(Usage {
        input_tokens: 40,
        output_tokens: 12,
        estimated: false,
    })
}

fn failure(class: Class, code: Option<&str>, text: Option<&str>, usage: Option<Usage>) -> Decoded {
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
fn request_bytes_per_item_kind() {
    let messages = [
        Message::user("Weather?".to_owned(), 1),
        Message::assistant(
            vec![
                reasoning(SOL, "rs_1"),
                Piece::Text("Check".to_owned()),
                Piece::Text("ing.".to_owned()),
                call("c1", canonical::encode(&json!({"city": "Oslo"}))),
                call("c2", canonical::string("{city")),
            ],
            2,
        ),
        Message::tool(
            "c1".to_owned(),
            ToolOutcome::Output(canonical::string("sunny")),
            3,
        ),
        Message::tool(
            "c2".to_owned(),
            ToolOutcome::Error {
                message: "bad arguments".to_owned(),
            },
            4,
        ),
    ];

    assert_eq!(
        encode_with("Be brief.", &[weather_tool()], &messages, false),
        concat!(
            r#"{"include":["reasoning.encrypted_content"],"input":["#,
            r#"{"content":"Weather?","role":"user"},"#,
            r#"{"encrypted_content":"enc-rs_1","id":"rs_1","summary":[],"type":"reasoning"},"#,
            r#"{"content":"Checking.","role":"assistant"},"#,
            r#"{"arguments":"{\"city\":\"Oslo\"}","call_id":"c1","name":"weather","type":"function_call"},"#,
            r#"{"arguments":"{city","call_id":"c2","name":"weather","type":"function_call"},"#,
            r#"{"call_id":"c1","output":"sunny","type":"function_call_output"},"#,
            r#"{"call_id":"c2","output":"{\"error\":\"bad arguments\"}","type":"function_call_output"}],"#,
            r#""instructions":"Be brief.","max_output_tokens":1024,"model":"gpt-6.2-sol","store":false,"#,
            r#""tools":[{"description":"Current weather","name":"weather","#,
            r#""parameters":{"properties":{"city":{"type":"string"}},"required":["city"],"type":"object"},"#,
            r#""strict":false,"type":"function"}]}"#,
        )
    );
    assert_eq!(
        encode_with("", &[], &[Message::user("Hi".to_owned(), 1)], true),
        concat!(
            r#"{"include":["reasoning.encrypted_content"],"input":[{"content":"Hi","role":"user"}],"#,
            r#""max_output_tokens":1024,"model":"gpt-6.2-sol","store":false,"stream":true}"#,
        )
    );
}

#[test]
fn reasoning_resent_only_to_its_model() {
    let host_supplied = Piece::Opaque {
        provider: Provider::OpenAi,
        value: canonical::encode(&json!({"type": "reasoning"})),
    };
    let anthropic_thinking = Piece::Opaque {
        provider: Provider::Anthropic,
        value: canonical::encode(&json!({"type": "redacted_thinking", "data": "x"})),
    };
    let messages = [
        Message::user("Weather?".to_owned(), 1),
        Message::assistant(
            vec![
                reasoning(TERRA, "rs_terra"),
                host_supplied,
                anthropic_thinking,
                call("c1", canonical::encode(&json!({"city": "Oslo"}))),
            ],
            2,
        ),
    ];

    assert_eq!(
        encode(&messages),
        concat!(
            r#"{"include":["reasoning.encrypted_content"],"input":["#,
            r#"{"content":"Weather?","role":"user"},"#,
            r#"{"arguments":"{\"city\":\"Oslo\"}","call_id":"c1","name":"weather","type":"function_call"}],"#,
            r#""max_output_tokens":1024,"model":"gpt-6.2-sol","store":false}"#,
        )
    );
}

#[test]
fn decode_completed_reply() {
    let body = response(
        "completed",
        json!([
            reasoning_item("rs_1"),
            message_item(json!([output_text("Checking "), output_text("both.")])),
            function_call_item("call_a", r#"{"city": "Oslo"}"#),
            function_call_item("call_b", r#"{"city": "Rome""#),
            {"id": "ws_1", "status": "completed", "type": "web_search_call"},
        ]),
        json!({}),
    );

    assert_eq!(
        decode(OK, &body),
        Decoded::Reply(Reply {
            parts: vec![
                reasoning(SOL, "rs_1"),
                Piece::Text("Checking ".to_owned()),
                Piece::Text("both.".to_owned()),
                call("call_a", canonical::encode(&json!({"city": "Oslo"}))),
                call("call_b", canonical::string(r#"{"city": "Rome""#)),
            ],
            stop: Stop::End,
            usage: usage(),
        })
    );
}

#[test]
fn decode_status_table() {
    let text = || json!([message_item(json!([output_text("Partial")]))]);
    let parts = vec![Piece::Text("Partial".to_owned())];
    let incomplete = |reason: &str| {
        response(
            "incomplete",
            text(),
            json!({"incomplete_details": {"reason": reason}}),
        )
    };
    let failed = |code: &str| {
        response(
            "failed",
            json!([]),
            json!({"error": {"code": code, "message": "It failed."}}),
        )
    };
    let refusal = response(
        "completed",
        json!([message_item(
            json!([{"refusal": "I can't help.", "type": "refusal"}])
        )]),
        json!({}),
    );
    let mut no_status: Value =
        serde_json::from_str(&response("completed", text(), json!({}))).unwrap();
    no_status.as_object_mut().unwrap().remove("status");
    let long_reason = "r".repeat(65);
    let failed_text = Some("It failed.");

    let cases = [
        (
            response("completed", text(), json!({"usage": null})),
            Decoded::Reply(Reply {
                parts: parts.clone(),
                stop: Stop::End,
                usage: None,
            }),
        ),
        (
            incomplete("max_output_tokens"),
            Decoded::Reply(Reply {
                parts: parts.clone(),
                stop: Stop::Truncated,
                usage: usage(),
            }),
        ),
        (
            incomplete("content_filter"),
            failure(Class::Refused, None, None, usage()),
        ),
        (
            incomplete("max_messages"),
            failure(Class::InvalidResponse, Some("max_messages"), None, usage()),
        ),
        (
            incomplete(&long_reason),
            failure(Class::InvalidResponse, None, None, usage()),
        ),
        (
            incomplete("réason"),
            failure(Class::InvalidResponse, None, None, usage()),
        ),
        (
            failed("server_error"),
            failure(
                Class::ServerError,
                Some("server_error"),
                failed_text,
                usage(),
            ),
        ),
        (
            failed("rate_limit_exceeded"),
            failure(
                Class::RateLimited,
                Some("rate_limit_exceeded"),
                failed_text,
                usage(),
            ),
        ),
        (
            failed("bio_policy"),
            failure(Class::Refused, Some("bio_policy"), failed_text, usage()),
        ),
        (
            failed("misalignment_policy_violation"),
            failure(
                Class::Refused,
                Some("misalignment_policy_violation"),
                failed_text,
                usage(),
            ),
        ),
        (
            failed("invalid_prompt"),
            failure(
                Class::Rejected,
                Some("invalid_prompt"),
                failed_text,
                usage(),
            ),
        ),
        (
            response("in_progress", json!([]), json!({})),
            failure(Class::InvalidResponse, None, None, usage()),
        ),
        (
            response("queued", json!([]), json!({})),
            failure(Class::InvalidResponse, None, None, usage()),
        ),
        (
            response("cancelled", json!([]), json!({})),
            failure(Class::InvalidResponse, None, None, usage()),
        ),
        (
            no_status.to_string(),
            failure(Class::InvalidResponse, None, None, None),
        ),
        (
            "not json".to_owned(),
            failure(Class::InvalidResponse, None, None, None),
        ),
        (
            response(
                "completed",
                json!([{"type": "function_call", "name": "weather"}]),
                json!({}),
            ),
            failure(Class::InvalidResponse, None, None, None),
        ),
        (refusal, failure(Class::Refused, None, None, usage())),
    ];
    for (body, expected) in cases {
        assert_eq!(decode(OK, &body), expected, "{body}");
    }
}

#[test]
fn stream_error_maps_like_failed() {
    let long_code = "c".repeat(65);
    let codes = [
        Some("server_error"),
        Some("rate_limit_exceeded"),
        Some("bio_policy"),
        Some("misalignment_policy_violation"),
        Some("invalid_prompt"),
        Some(long_code.as_str()),
        None,
    ];
    for code in codes {
        let error = json!({"code": code, "message": "It failed."});
        let failed = response("failed", json!([]), json!({"error": error, "usage": null}));
        let event = json!({"type": "error", "code": code, "message": "It failed.", "param": null, "sequence_number": 3});
        let mut decoder = StreamDecoder::new(&entry());
        assert_eq!(
            decoder.push("error", &event.to_string()),
            Vec::<StreamItem>::new()
        );
        assert_eq!(
            decoder.finish(OK, &BTreeMap::new(), NOW_MS),
            decode(OK, &failed),
            "{code:?}"
        );
    }
}

#[test]
fn non_2xx_maps_like_chat() {
    let billing = r#"{"error":{"message":"Your credit balance is exhausted.","type":"insufficient_quota","param":null,"code":"credit_balance_exhausted"}}"#;
    let context = r#"{"error":{"message":"Your input exceeds the context window of this model.","type":"invalid_request_error","param":"input","code":"context_length_exceeded"}}"#;
    let overloaded =
        r#"{"error":{"message":"overloaded","type":"server_error","param":null,"code":null}}"#;
    let retry_after: BTreeMap<String, String> = [("retry-after".to_owned(), "2".to_owned())].into();
    let error = |class: Class, status: u16, code: Option<&str>, text: &str, retry_after_ms| {
        Decoded::Failure {
            failure: Failure {
                class,
                status: Some(status),
                code: code.map(str::to_owned),
                retry_after_ms,
                usage: None,
            },
            text: Some(text.to_owned()),
        }
    };

    assert_eq!(
        decode(429, billing),
        error(
            Class::Rejected,
            429,
            Some("credit_balance_exhausted"),
            "Your credit balance is exhausted.",
            None
        )
    );
    assert_eq!(
        decode(400, context),
        error(
            Class::ContextOverflow,
            400,
            Some("context_length_exceeded"),
            "Your input exceeds the context window of this model.",
            None
        )
    );
    assert_eq!(
        openai_responses::decode(SOL, 503, &retry_after, overloaded, NOW_MS),
        error(Class::Overloaded, 503, None, "overloaded", Some(2000))
    );
}

#[test]
fn trimmed_history_sends_no_reasoning() {
    let mut history = History::default();
    history.push(Message::user("Weather?".to_owned(), 1));
    history.push(Message::assistant(
        vec![
            reasoning(SOL, "rs_1"),
            call("c1", canonical::encode(&json!({"city": "Oslo"}))),
        ],
        2,
    ));
    history.push(Message::tool(
        "c1".to_owned(),
        ToolOutcome::Output(canonical::string("sunny")),
        3,
    ));
    history.push(Message::assistant(
        vec![reasoning(SOL, "rs_2"), Piece::Text("Sunny.".to_owned())],
        4,
    ));

    history.trim_oldest_groups(0);

    assert!(
        !encode(history.messages()).contains(r#""type":"reasoning""#),
        "{}",
        encode(history.messages())
    );
}

fn run_weather_tool() -> Value {
    json!({
        "name": "weather",
        "description": "Current weather",
        "parameters": {"type": "object", "properties": {"city": {"type": "string"}}, "required": ["city"]},
    })
}

fn send(run: &mut Run, input: &Value) -> Value {
    let doc: Value =
        serde_json::from_str(&run.handle_json(&serde_json::to_vec(input).unwrap())).unwrap();
    doc.get("ok")
        .unwrap_or_else(|| panic!("input {input} rejected: {doc}"))
        .clone()
}

fn only_effect(ok: &Value, kind: &str) -> Value {
    let [effect] = ok["effects"].as_array().unwrap().as_slice() else {
        panic!("expected one effect, got {ok}");
    };
    assert_eq!(effect["type"], kind, "{ok}");
    effect.clone()
}

fn http(effect: &Value, status: u16, body: &str) -> Value {
    json!({
        "type": "model_result",
        "effect": effect["seq"],
        "http": {"status": status, "headers": {}, "body": body},
        "now_ms": 0,
        "random": 0,
    })
}

#[test]
fn fallback_request_drops_reasoning_of_other_model() {
    let mut run = Run::new();
    let started = send(
        &mut run,
        &json!({
            "type": "start",
            "run_id": "r1",
            "agent": {
                "name": "a",
                "model": SOL,
                "instructions": "",
                "tools": [run_weather_tool()],
                "runtime": {"fallback": [TERRA]},
            },
            "input": "Weather in Oslo?",
        }),
    );
    let first_reply = response(
        "completed",
        json!([
            reasoning_item("rs_1"),
            function_call_item("call_a", r#"{"city":"Oslo"}"#)
        ]),
        json!({}),
    );
    let tool_call = only_effect(
        &send(
            &mut run,
            &http(&only_effect(&started, "model_call"), OK, &first_reply),
        ),
        "tool_call",
    );
    let mut model_call = only_effect(
        &send(
            &mut run,
            &json!({"type": "tool_result", "effect": tool_call["seq"], "output": "sunny"}),
        ),
        "model_call",
    );
    let sol_request = model_call["request"].as_str().unwrap().to_owned();
    for _ in 0..4 {
        let overloaded = r#"{"error":{"message":"overloaded"}}"#;
        model_call = only_effect(
            &send(&mut run, &http(&model_call, 503, overloaded)),
            "model_call",
        );
    }

    assert!(
        sol_request.contains(r#""id":"rs_1","summary":[],"type":"reasoning""#),
        "{sol_request}"
    );
    assert_eq!(model_call["model"], TERRA);
    let terra_request: Value =
        serde_json::from_str(model_call["request"].as_str().unwrap()).unwrap();
    assert_eq!(
        terra_request["input"],
        json!([
            {"content": "Weather in Oslo?", "role": "user"},
            {"arguments": r#"{"city":"Oslo"}"#, "call_id": "call_a", "name": "weather", "type": "function_call"},
            {"call_id": "call_a", "output": "sunny", "type": "function_call_output"},
        ])
    );
}
