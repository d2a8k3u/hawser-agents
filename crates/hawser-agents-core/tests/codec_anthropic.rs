use std::collections::BTreeMap;

use hawser_agents_core::canonical::{self, Canonical};
use hawser_agents_core::codec::{
    Class, Decoded, Failure, Provider, Reply, RequestView, Stop, Usage, anthropic,
};
use hawser_agents_core::history::{Message, Piece, handoff_seed};
use hawser_agents_core::protocol::{Route, ToolOutcome, ToolSpec};
use hawser_agents_core::runtime::{Api, ChainEntry};
use serde_json::{Value, json};

const NOW_MS: u64 = 1_765_362_000_000;
const MAX_OUTPUT_TOKENS: u64 = 1024;
const OK: u16 = 200;

macro_rules! fixture {
    ($name:literal) => {
        include_str!(concat!(
            env!("CARGO_MANIFEST_DIR"),
            "/../../conformance/providers/provider/",
            $name
        ))
    };
}

fn entry() -> ChainEntry {
    ChainEntry {
        model: "claude-haiku-5-5".to_owned(),
        provider: Provider::Anthropic,
        context_window: 200_000,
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

fn call(id: &str, arguments: Canonical) -> Piece {
    Piece::ToolCall {
        id: id.to_owned(),
        name: "weather".to_owned(),
        arguments,
    }
}

fn city_call(id: &str, city: &str) -> Piece {
    call(id, canonical::encode(&json!({"city": city})))
}

fn output(value: Value) -> ToolOutcome {
    ToolOutcome::Output(canonical::encode(&value))
}

fn encode(instructions: &str, tools: &[ToolSpec], messages: &[Message]) -> String {
    let entry = entry();
    let tools: Vec<&ToolSpec> = tools.iter().collect();
    anthropic::encode(&RequestView {
        entry: &entry,
        instructions,
        tools: &tools,
        messages,
        stream: false,
    })
    .into()
}

fn encoded_messages(instructions: &str, tools: &[ToolSpec], messages: &[Message]) -> Value {
    let request: Value = serde_json::from_str(&encode(instructions, tools, messages))
        .expect("an encoded request is JSON");
    request["messages"].clone()
}

fn headers(pairs: &[(&str, &str)]) -> BTreeMap<String, String> {
    pairs
        .iter()
        .map(|(name, value)| (name.to_string(), value.to_string()))
        .collect()
}

fn decode_ok(body: &str) -> Decoded {
    anthropic::decode(OK, &BTreeMap::new(), body, NOW_MS)
}

fn reply(decoded: Decoded) -> Reply {
    match decoded {
        Decoded::Reply(reply) => reply,
        other => panic!("expected a reply, got {other:?}"),
    }
}

fn usage(input_tokens: u64, output_tokens: u64) -> Option<Usage> {
    Some(Usage {
        input_tokens,
        output_tokens,
        estimated: false,
    })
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

#[test]
fn seeded_zero_tool_request() {
    let seed = handoff_seed(&[
        Message::user("Weather in Prague?".to_owned(), 0),
        Message::assistant(vec![city_call("toolu_1", "Prague")], 2),
        Message::tool("toolu_1".to_owned(), output(json!({"temp": 18})), 4),
    ]);

    let request = encode("", &[], &seed);

    assert!(!request.contains("tool_use"), "{request}");
    assert!(!request.contains("tool_result"), "{request}");
    assert!(!request.contains(r#""tools""#), "{request}");
    assert_eq!(
        encoded_messages("", &[], &seed).as_array().map(Vec::len),
        Some(3)
    );
}

#[test]
fn encode_minimal_text_history() {
    let request = encode("", &[], &[Message::user("Hi".to_owned(), 0)]);

    assert_eq!(
        request,
        concat!(
            r#"{"max_tokens":1024,"messages":["#,
            r#"{"content":[{"text":"Hi","type":"text"}],"role":"user"}"#,
            r#"],"model":"claude-haiku-5-5"}"#,
        )
    );
    assert_eq!(anthropic::PATH, "/v1/messages");
    assert!(anthropic::HEADERS.contains(&("anthropic-version", "2026-10-21")));
}

#[test]
fn encode_system_tools_and_assistant_turn() {
    let messages = [
        Message::user("Weather in Prague?".to_owned(), 0),
        Message::assistant(
            vec![
                Piece::Text(String::new()),
                Piece::Text("Sure.".to_owned()),
                city_call("toolu_1", "Prague"),
            ],
            2,
        ),
        Message::tool("toolu_1".to_owned(), output(json!({"temp": 18})), 4),
    ];

    let request = encode("Be brief.", &[weather_tool()], &messages);

    assert_eq!(
        request,
        concat!(
            r#"{"max_tokens":1024,"messages":["#,
            r#"{"content":[{"text":"Weather in Prague?","type":"text"}],"role":"user"},"#,
            r#"{"content":[{"text":"Sure.","type":"text"},"#,
            r#"{"id":"toolu_1","input":{"city":"Prague"},"name":"weather","type":"tool_use"}],"role":"assistant"},"#,
            r#"{"content":[{"content":"{\"temp\":18}","tool_use_id":"toolu_1","type":"tool_result"}],"role":"user"}"#,
            r#"],"model":"claude-haiku-5-5","system":"Be brief.","tools":["#,
            r#"{"description":"Current weather","input_schema":{"properties":{"city":{"type":"string"}},"required":["city"],"type":"object"},"name":"weather"}"#,
            r#"]}"#,
        )
    );
}

#[test]
fn encode_fan_in_tool_results_one_user_message() {
    let messages = [
        Message::user("Compare".to_owned(), 0),
        Message::assistant(vec![city_call("a", "Prague"), city_call("b", "Brno")], 2),
        Message::tool("a".to_owned(), output(json!(18)), 4),
        Message::tool(
            "b".to_owned(),
            ToolOutcome::Error {
                message: "boom".to_owned(),
            },
            5,
        ),
    ];

    let encoded = encoded_messages("", &[weather_tool()], &messages);

    assert_eq!(encoded.as_array().map(Vec::len), Some(3));
    assert_eq!(
        encoded[2],
        json!({
            "role": "user",
            "content": [
                {"type": "tool_result", "tool_use_id": "a", "content": "18"},
                {"type": "tool_result", "tool_use_id": "b", "content": "{\"error\":\"boom\"}", "is_error": true},
            ],
        })
    );
}

#[test]
fn encode_non_object_arguments_as_empty_input() {
    let messages = [
        Message::user("Go".to_owned(), 0),
        Message::assistant(vec![call("a", canonical::encode(&json!("x")))], 2),
    ];

    let encoded = encoded_messages("", &[weather_tool()], &messages);

    assert_eq!(encoded[1]["content"][0]["input"], json!({}));
}

#[test]
fn thinking_round_trip_verbatim() {
    let body = fixture!("anthropic-tool-use-thinking.json");
    let reply_blocks: Value = serde_json::from_str(body).expect("fixture is JSON");
    let reply_blocks = canonical::encode(&reply_blocks["content"].clone());
    let parts = reply(decode_ok(body)).parts;
    let messages = [
        Message::user("Weather in Prague?".to_owned(), 0),
        Message::assistant(parts, 2),
        Message::tool(
            "toolu_01A09q90qw90lq917835lq9".to_owned(),
            output(json!(18)),
            4,
        ),
    ];

    let request = encode("", &[weather_tool()], &messages);

    let assistant = format!(
        r#"{{"content":{},"role":"assistant"}}"#,
        reply_blocks.as_str()
    );
    assert!(request.contains(&assistant), "{request}");
}

#[test]
fn decode_text_reply_usage_includes_cache() {
    assert_eq!(
        decode_ok(fixture!("anthropic-text.json")),
        Decoded::Reply(Reply {
            parts: vec![Piece::Text(
                "It is 18 degrees and sunny in Prague.".to_owned()
            )],
            stop: Stop::End,
            usage: usage(4521, 14),
        })
    );
}

#[test]
fn decode_two_tool_uses() {
    assert_eq!(
        decode_ok(fixture!("anthropic-two-tool-uses.json")),
        Decoded::Reply(Reply {
            parts: vec![
                Piece::Text("Checking both cities.".to_owned()),
                city_call("toolu_01Prague", "Prague"),
                city_call("toolu_01Brno", "Brno"),
            ],
            stop: Stop::End,
            usage: usage(640, 97),
        })
    );
}

#[test]
fn decode_max_tokens_truncated() {
    assert_eq!(
        decode_ok(fixture!("anthropic-max-tokens.json")),
        Decoded::Reply(Reply {
            parts: vec![Piece::Text(
                "The forecast for the next ten days begins with".to_owned()
            )],
            stop: Stop::Truncated,
            usage: usage(300, 1024),
        })
    );
}

#[test]
fn decode_window_exceeded_is_context_overflow_with_usage() {
    assert_eq!(
        decode_ok(fixture!("anthropic-window-exceeded.json")),
        failure(Class::ContextOverflow, OK, None, usage(199_000, 1000))
    );
}

#[test]
fn decode_refusal_category_and_null() {
    let cases = [
        (
            fixture!("anthropic-refusal.json"),
            failure(Class::Refused, OK, Some("cyber"), usage(412, 0)),
        ),
        (
            fixture!("anthropic-refusal-null-category.json"),
            failure(Class::Refused, OK, None, usage(388, 0)),
        ),
    ];
    for (body, expected) in cases {
        assert_eq!(decode_ok(body), expected, "{body}");
    }
}

#[test]
fn decode_reasoning_extraction_is_rejected() {
    assert_eq!(
        decode_ok(fixture!("anthropic-refusal-reasoning-extraction.json")),
        failure(
            Class::Rejected,
            OK,
            Some("reasoning_extraction"),
            usage(256, 0)
        )
    );
}

#[test]
fn decode_pause_turn_and_unknown_block_invalid() {
    for body in [
        fixture!("anthropic-pause-turn.json"),
        fixture!("anthropic-unknown-block.json"),
    ] {
        assert_eq!(
            decode_ok(body),
            failure(Class::InvalidResponse, OK, None, None),
            "{body}"
        );
    }
}

#[test]
fn decode_malformed_bodies_invalid() {
    let cases = [
        "<html>not json</html>",
        "[]",
        r#"{"stop_reason":"end_turn"}"#,
        r#"{"content":[],"usage":{"input_tokens":1,"output_tokens":2}}"#,
        r#"{"content":[{"text":"x"}],"stop_reason":"end_turn"}"#,
        r#"{"content":[{"type":"text","text":7}],"stop_reason":"end_turn"}"#,
        r#"{"content":[{"type":"tool_use","name":"weather","input":{}}],"stop_reason":"tool_use"}"#,
        r#"{"content":[],"stop_reason":"end_turn","usage":{"input_tokens":"1","output_tokens":2}}"#,
        r#"{"content":[],"stop_reason":"end_turn","usage":{"input_tokens":18446744073709551615,"cache_read_input_tokens":1,"output_tokens":0}}"#,
    ];
    for body in cases {
        assert_eq!(
            decode_ok(body),
            failure(Class::InvalidResponse, OK, None, None),
            "{body}"
        );
    }
}

#[test]
fn decode_missing_usage_is_none() {
    assert_eq!(
        decode_ok(fixture!("anthropic-no-usage.json")),
        Decoded::Reply(Reply {
            parts: vec![Piece::Text("Hello from a compatible server.".to_owned())],
            stop: Stop::End,
            usage: None,
        })
    );
}

#[test]
fn classify_spend_limit_vs_rate_limit() {
    let spend_limit = anthropic::decode(
        429,
        &headers(&[("x-should-retry", "true")]),
        fixture!("anthropic-error-spend-limit.json"),
        NOW_MS,
    );
    let rate_limit = anthropic::decode(
        429,
        &headers(&[("retry-after", "2")]),
        fixture!("anthropic-error-rate-limit.json"),
        NOW_MS,
    );

    assert_eq!(
        spend_limit,
        error(
            Class::Rejected,
            429,
            Some("enforced_spend_limit_reached"),
            Some(
                "Your organization has reached its spend limit. Raise the limit in the Console to continue."
            ),
        )
    );
    assert_eq!(
        rate_limit,
        Decoded::Failure {
            failure: Failure {
                class: Class::RateLimited,
                status: Some(429),
                code: Some("rate_limit_error".to_owned()),
                retry_after_ms: Some(2000),
                usage: None,
            },
            text: Some(
                "This request would exceed the rate limit for your organization of 50 requests per minute."
                    .to_owned()
            ),
        }
    );
}

#[test]
fn error_without_string_message_has_no_text() {
    let cases = [
        (
            r#"{"error":{"type":"x"}}"#,
            error(Class::Rejected, 400, Some("x"), None),
        ),
        (
            r#"{"error":{"message":42}}"#,
            error(Class::Rejected, 400, None, None),
        ),
    ];
    for (body, expected) in cases {
        assert_eq!(
            anthropic::decode(400, &BTreeMap::new(), body, NOW_MS),
            expected,
            "{body}"
        );
    }
}

#[test]
fn classify_prompt_too_long_and_overloaded() {
    let other_bad_request = r#"{"type":"error","error":{"type":"invalid_request_error","message":"messages: roles must alternate"}}"#;
    let cases = [
        (
            400,
            fixture!("anthropic-error-prompt-too-long.json"),
            error(
                Class::ContextOverflow,
                400,
                Some("invalid_request_error"),
                Some("prompt is too long: 214003 tokens > 200000 maximum"),
            ),
        ),
        (
            400,
            other_bad_request,
            error(
                Class::Rejected,
                400,
                Some("invalid_request_error"),
                Some("messages: roles must alternate"),
            ),
        ),
        (
            529,
            fixture!("anthropic-error-overloaded.json"),
            error(
                Class::Overloaded,
                529,
                Some("overloaded_error"),
                Some("Overloaded"),
            ),
        ),
        (
            401,
            fixture!("anthropic-error-authentication.json"),
            error(
                Class::Rejected,
                401,
                Some("authentication_error"),
                Some("invalid x-api-key"),
            ),
        ),
        (
            502,
            "<html>bad gateway</html>",
            error(Class::ServerError, 502, None, None),
        ),
    ];
    let should_retry = headers(&[("x-should-retry", "true")]);
    for (status, body, expected) in cases {
        assert_eq!(
            anthropic::decode(status, &should_retry, body, NOW_MS),
            expected,
            "{status} {body}"
        );
    }
}
