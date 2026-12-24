use std::collections::BTreeMap;

use hawser_agents_core::canonical::{self, Canonical};
use hawser_agents_core::codec::{
    self, Class, Decoded, Failure, Provider, Reply, RequestView, Stop, Usage, openai,
};
use hawser_agents_core::history::{Message, Piece, handoff_seed};
use hawser_agents_core::protocol::{Route, ToolOutcome, ToolSpec};
use hawser_agents_core::runtime::{Api, ChainEntry};
use serde_json::json;

const NOW_MS: u64 = 1_765_362_000_000;
const MAX_OUTPUT_TOKENS: u64 = 1024;

macro_rules! fixture {
    ($name:literal) => {
        include_str!(concat!(
            env!("CARGO_MANIFEST_DIR"),
            "/../../conformance/providers/provider/",
            $name
        ))
    };
}

fn entry(api: Api) -> ChainEntry {
    ChainEntry {
        model: "gpt-5.5".to_owned(),
        provider: Provider::OpenAi,
        context_window: 400_000,
        max_output_tokens: MAX_OUTPUT_TOKENS,
        api,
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

fn encode(
    entry: &ChainEntry,
    instructions: &str,
    tools: &[ToolSpec],
    messages: &[Message],
) -> String {
    let tools: Vec<&ToolSpec> = tools.iter().collect();
    let view = RequestView {
        entry,
        instructions,
        tools: &tools,
        messages,
        stream: false,
    };
    openai::encode(&view).into()
}

fn headers(pairs: &[(&str, &str)]) -> BTreeMap<String, String> {
    pairs
        .iter()
        .map(|(name, value)| (name.to_string(), value.to_string()))
        .collect()
}

fn decode(status: u16, body: &str) -> Decoded {
    openai::decode(status, &BTreeMap::new(), body, NOW_MS)
}

fn usage(input_tokens: u64, output_tokens: u64) -> Option<Usage> {
    Some(Usage {
        input_tokens,
        output_tokens,
        estimated: false,
    })
}

fn failure(class: Class, status: u16, code: Option<&str>) -> Decoded {
    Decoded::Failure {
        failure: Failure {
            class,
            status: Some(status),
            code: code.map(str::to_owned),
            retry_after_ms: None,
            usage: None,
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
fn encode_minimal_text_history() {
    let messages = [Message::user("Hi".to_owned(), 1)];

    let body = encode(&entry(Api::ProviderDefault), "", &[], &messages);

    assert_eq!(
        body,
        r#"{"max_completion_tokens":1024,"messages":[{"content":"Hi","role":"user"}],"model":"gpt-5.5"}"#
    );
}

#[test]
fn seeded_zero_tool_request() {
    let seed = handoff_seed(&[
        Message::user("Weather?".to_owned(), 1),
        Message::assistant(
            vec![
                Piece::Text("Checking.".to_owned()),
                call("c1", canonical::encode(&json!({"city": "Oslo"}))),
            ],
            2,
        ),
        Message::tool(
            "c1".to_owned(),
            ToolOutcome::Output(canonical::string("sunny")),
            3,
        ),
    ]);

    let body = encode(&entry(Api::ProviderDefault), "", &[], &seed);

    assert_eq!(
        body,
        concat!(
            r#"{"max_completion_tokens":1024,"messages":["#,
            r#"{"content":"Weather?","role":"user"},"#,
            r#"{"content":"Checking.\ntool weather called with {\"city\":\"Oslo\"}","role":"assistant"},"#,
            r#"{"content":"tool weather returned \"sunny\"","role":"user"}"#,
            r#"],"model":"gpt-5.5"}"#,
        )
    );
}

#[test]
fn encode_tool_round_trip() {
    let messages = [
        Message::user("Weather?".to_owned(), 1),
        Message::assistant(
            vec![
                Piece::Text("Checking.".to_owned()),
                call("c1", canonical::encode(&json!({"city": "Oslo"}))),
                Piece::Opaque {
                    provider: Provider::Anthropic,
                    value: canonical::encode(&json!({"type": "redacted_thinking", "data": "x"})),
                },
                call("c2", canonical::encode(&json!({"city": "Rome"}))),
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
                message: "timeout".to_owned(),
            },
            4,
        ),
    ];

    let body = encode(
        &entry(Api::ProviderDefault),
        "Be brief.",
        &[weather_tool()],
        &messages,
    );

    assert_eq!(
        body,
        concat!(
            r#"{"max_completion_tokens":1024,"messages":["#,
            r#"{"content":"Be brief.","role":"system"},"#,
            r#"{"content":"Weather?","role":"user"},"#,
            r#"{"content":"Checking.","role":"assistant","tool_calls":["#,
            r#"{"function":{"arguments":"{\"city\":\"Oslo\"}","name":"weather"},"id":"c1","type":"function"},"#,
            r#"{"function":{"arguments":"{\"city\":\"Rome\"}","name":"weather"},"id":"c2","type":"function"}]},"#,
            r#"{"content":"sunny","role":"tool","tool_call_id":"c1"},"#,
            r#"{"content":"{\"error\":\"timeout\"}","role":"tool","tool_call_id":"c2"}],"#,
            r#""model":"gpt-5.5","tools":[{"function":{"description":"Current weather","name":"weather","#,
            r#""parameters":{"properties":{"city":{"type":"string"}},"required":["city"],"type":"object"}},"#,
            r#""type":"function"}]}"#,
        )
    );
}

#[test]
fn encode_reasoning_effort_iff_entry_flag() {
    let messages = [Message::user("Hi".to_owned(), 1)];
    let tools = [weather_tool()];
    let tools_json = concat!(
        r#""tools":[{"function":{"description":"Current weather","name":"weather","#,
        r#""parameters":{"properties":{"city":{"type":"string"}},"required":["city"],"type":"object"}},"#,
        r#""type":"function"}]}"#,
    );
    let head = r#"{"max_completion_tokens":1024,"messages":[{"content":"Hi","role":"user"}],"model":"gpt-5.5","#;

    assert_eq!(
        encode(&entry(Api::ChatEffortNone), "", &tools, &messages),
        format!(r#"{head}"reasoning_effort":"none",{tools_json}"#)
    );
    assert_eq!(
        encode(&entry(Api::ProviderDefault), "", &tools, &messages),
        format!("{head}{tools_json}")
    );
}

#[test]
fn local_request_bytes() {
    let messages = [Message::user("Hi".to_owned(), 1)];
    let tools = [weather_tool()];
    let tools: Vec<&ToolSpec> = tools.iter().collect();
    let local = ChainEntry {
        model: "llama3".to_owned(),
        provider: Provider::Local,
        ..entry(Api::ChatEffortNone)
    };
    let view = RequestView {
        entry: &local,
        instructions: "Be brief.",
        tools: &tools,
        messages: &messages,
        stream: false,
    };

    let body: String = codec::encode(&view).into();

    assert_eq!(
        body,
        concat!(
            r#"{"max_tokens":1024,"messages":[{"content":"Be brief.","role":"system"},{"content":"Hi","role":"user"}],"#,
            r#""model":"llama3","tools":[{"function":{"description":"Current weather","name":"weather","#,
            r#""parameters":{"properties":{"city":{"type":"string"}},"required":["city"],"type":"object"}},"#,
            r#""type":"function"}]}"#,
        )
    );
}

#[test]
fn encode_unparseable_arguments_resent_verbatim() {
    let messages = [
        Message::user("Weather?".to_owned(), 1),
        Message::assistant(vec![call("c1", canonical::string("{a:1"))], 2),
    ];

    let body = encode(&entry(Api::ProviderDefault), "", &[], &messages);

    assert_eq!(
        body,
        concat!(
            r#"{"max_completion_tokens":1024,"messages":[{"content":"Weather?","role":"user"},"#,
            r#"{"content":null,"role":"assistant","tool_calls":["#,
            r#"{"function":{"arguments":"{a:1","name":"weather"},"id":"c1","type":"function"}]}],"#,
            r#""model":"gpt-5.5"}"#,
        )
    );
}

#[test]
fn decode_text_reply() {
    assert_eq!(
        decode(200, fixture!("openai-text.json")),
        Decoded::Reply(Reply {
            parts: vec![Piece::Text("Hello! How can I help you today?".to_owned())],
            stop: Stop::End,
            usage: usage(19, 10),
        })
    );
}

#[test]
fn decode_two_tool_calls() {
    assert_eq!(
        decode(200, fixture!("openai-tool-calls.json")),
        Decoded::Reply(Reply {
            parts: vec![
                Piece::ToolCall {
                    id: "call_3kVq9TzW1mP0aXc7Lb2Ny5Rd".to_owned(),
                    name: "get_weather".to_owned(),
                    arguments: canonical::encode(&json!({"city": "Oslo", "unit": "celsius"})),
                },
                Piece::ToolCall {
                    id: "call_8hJr4QsE6nY2cFu1Gk0Mw7Tb".to_owned(),
                    name: "get_weather".to_owned(),
                    arguments: canonical::encode(&json!({"city": "Rome", "unit": "celsius"})),
                },
            ],
            stop: Stop::End,
            usage: usage(82, 54),
        })
    );
}

#[test]
fn decode_unparseable_arguments_kept_as_string() {
    assert_eq!(
        decode(200, fixture!("openai-bad-arguments.json")),
        Decoded::Reply(Reply {
            parts: vec![Piece::ToolCall {
                id: "call_5nTq2WxR7pL1bZc4Jm8Kv0Hy".to_owned(),
                name: "get_weather".to_owned(),
                arguments: canonical::string(r#"{"city": "Oslo""#),
            }],
            stop: Stop::End,
            usage: usage(82, 17),
        })
    );
}

#[test]
fn decode_length_is_truncated() {
    assert_eq!(
        decode(200, fixture!("openai-length.json")),
        Decoded::Reply(Reply {
            parts: vec![Piece::Text("The three main causes are, first,".to_owned())],
            stop: Stop::Truncated,
            usage: usage(31, 8),
        })
    );
}

#[test]
fn decode_refusals_are_refused_with_usage() {
    let cases = [
        (fixture!("openai-content-filter.json"), usage(27, 3)),
        (fixture!("openai-refusal.json"), usage(24, 11)),
    ];
    for (body, usage) in cases {
        assert_eq!(
            decode(200, body),
            Decoded::Failure {
                failure: Failure {
                    class: Class::Refused,
                    status: Some(200),
                    code: None,
                    retry_after_ms: None,
                    usage,
                },
                text: None,
            }
        );
    }
}

#[test]
fn decode_missing_usage_and_null_finish_reason() {
    assert_eq!(
        decode(200, fixture!("openai-no-usage.json")),
        Decoded::Reply(Reply {
            parts: vec![Piece::Text("Done.".to_owned())],
            stop: Stop::End,
            usage: None,
        })
    );
}

#[test]
fn decode_invalid_bodies() {
    let custom_tool_call = r#"{"choices":[{"message":{"content":null,"tool_calls":[{"id":"c1","type":"custom","custom":{"name":"x","input":"y"}}]},"finish_reason":"tool_calls"}],"usage":{"prompt_tokens":5,"completion_tokens":2}}"#;
    let cases = [
        "not json",
        "{}",
        r#"{"choices":[]}"#,
        r#"{"choices":[{"finish_reason":"stop"}]}"#,
        custom_tool_call,
        r#"{"choices":[{"message":{"content":5},"finish_reason":"stop"}]}"#,
        r#"{"choices":[{"message":{"content":"x","tool_calls":[{"id":"c1","type":"function","function":{"name":"f","arguments":{}}}]},"finish_reason":"stop"}]}"#,
        r#"{"choices":[{"message":{"content":"x"},"finish_reason":"stop"}],"usage":{"prompt_tokens":"5","completion_tokens":2}}"#,
    ];
    for body in cases {
        assert_eq!(
            decode(200, body),
            failure(Class::InvalidResponse, 200, None),
            "{body}"
        );
    }
}

#[test]
fn classify_429_billing_vs_rate_limit() {
    let retry_after = headers(&[("retry-after", "2")]);

    assert_eq!(
        openai::decode(
            429,
            &retry_after,
            fixture!("openai-error-quota.json"),
            NOW_MS
        ),
        Decoded::Failure {
            failure: Failure {
                class: Class::Rejected,
                status: Some(429),
                code: Some("credit_balance_exhausted".to_owned()),
                retry_after_ms: Some(2000),
                usage: None,
            },
            text: Some(
                "Your credit balance is exhausted. Add credits to continue using the API."
                    .to_owned()
            ),
        }
    );
    assert_eq!(
        openai::decode(
            429,
            &retry_after,
            fixture!("openai-error-rate-limit.json"),
            NOW_MS
        ),
        Decoded::Failure {
            failure: Failure {
                class: Class::RateLimited,
                status: Some(429),
                code: Some("rate_limit_exceeded".to_owned()),
                retry_after_ms: Some(2000),
                usage: None,
            },
            text: Some(
                "Rate limit reached for gpt-5.5 on requests per min (RPM): Limit 500, Used 500, Requested 1. Please try again in 2s."
                    .to_owned()
            ),
        }
    );
    let spend_limit = r#"{"error":{"message":"m","type":"insufficient_quota","param":null,"code":"project_spend_limit_exceeded"}}"#;
    assert_eq!(
        decode(429, spend_limit),
        error(
            Class::Rejected,
            429,
            Some("project_spend_limit_exceeded"),
            Some("m")
        )
    );
}

#[test]
fn billing_402_message_becomes_text() {
    let billing = r#"{"error":{"message":"Insufficient balance","code":"insufficient_quota"}}"#;
    assert_eq!(
        decode(402, billing),
        error(
            Class::Rejected,
            402,
            Some("insufficient_quota"),
            Some("Insufficient balance")
        )
    );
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
fn classify_context_overflow_by_code_and_by_message() {
    let context_window = "Your input exceeds the context window of this model. Please adjust your input and try again.";
    assert_eq!(
        decode(400, fixture!("openai-error-context-code.json")),
        error(
            Class::ContextOverflow,
            400,
            Some("context_length_exceeded"),
            Some(context_window)
        )
    );
    assert_eq!(
        decode(400, fixture!("openai-error-context-message.json")),
        error(
            Class::ContextOverflow,
            400,
            None,
            Some(
                "This model's maximum context length is 400000 tokens. However, your messages resulted in 412337 tokens. Please reduce the length of the messages."
            )
        )
    );
    let shouting = r#"{"error":{"message":"Maximum CONTEXT LENGTH exceeded","type":"invalid_request_error","param":null,"code":null}}"#;
    assert_eq!(
        openai::decode(
            400,
            &headers(&[("x-should-retry", "false")]),
            shouting,
            NOW_MS
        ),
        error(
            Class::ContextOverflow,
            400,
            None,
            Some("Maximum CONTEXT LENGTH exceeded")
        )
    );
    let other = r#"{"error":{"message":"Invalid value for 'model'.","type":"invalid_request_error","param":"model","code":"invalid_value"}}"#;
    assert_eq!(
        decode(400, other),
        error(
            Class::Rejected,
            400,
            Some("invalid_value"),
            Some("Invalid value for 'model'.")
        )
    );
    assert_eq!(
        decode(413, fixture!("openai-error-context-code.json")),
        error(
            Class::Rejected,
            413,
            Some("context_length_exceeded"),
            Some(context_window)
        )
    );
}

#[test]
fn classify_shared_statuses() {
    let long_code = "x".repeat(65);
    let long_code_body = format!(
        r#"{{"error":{{"message":"m","type":"server_error","param":null,"code":"{long_code}"}}}}"#
    );
    let cases = [
        (
            401,
            r#"{"error":{"message":"m","type":"invalid_request_error","param":null,"code":"invalid_api_key"}}"#,
            Class::Rejected,
            Some("invalid_api_key"),
            Some("m"),
        ),
        (302, "", Class::Rejected, None, None),
        (
            503,
            r#"{"error":{"message":"m","type":"server_error","param":null,"code":null}}"#,
            Class::Overloaded,
            None,
            Some("m"),
        ),
        (
            500,
            long_code_body.as_str(),
            Class::ServerError,
            None,
            Some("m"),
        ),
        (
            502,
            "<html><body>Bad Gateway</body></html>",
            Class::ServerError,
            None,
            None,
        ),
    ];
    for (status, body, class, code, text) in cases {
        assert_eq!(
            decode(status, body),
            error(class, status, code, text),
            "{status}"
        );
    }
}
