use std::collections::BTreeMap;

use hawser_agents_core::canonical;
use hawser_agents_core::codec::{
    Class, Provider, classify_status, retry_after_ms, sanitize_code, tool_content,
};
use hawser_agents_core::history::{Message, Piece};
use hawser_agents_core::protocol::ToolOutcome;
use serde_json::json;

const NOW_MS: u64 = 784_111_774_000;

fn headers(pairs: &[(&str, &str)]) -> BTreeMap<String, String> {
    pairs
        .iter()
        .map(|(name, value)| (name.to_string(), value.to_string()))
        .collect()
}

#[test]
fn retry_after_ms_header_wins() {
    let headers = headers(&[("retry-after-ms", "1500.7"), ("retry-after", "9")]);
    assert_eq!(retry_after_ms(&headers, NOW_MS), Some(1500));
}

#[test]
fn retry_after_seconds() {
    let headers = headers(&[("retry-after", "2")]);
    assert_eq!(retry_after_ms(&headers, NOW_MS), Some(2000));
}

#[test]
fn retry_after_http_date() {
    let cases = [
        ("Sun, 06 Nov 1994 08:49:37 GMT", Some(3000)),
        ("Sun, 06 Nov 1994 08:49:33 GMT", Some(0)),
        ("Tue, 29 Feb 2000 00:00:00 GMT", Some(167_670_626_000)),
        ("Thu, 01 Jan 1970 00:00:00 GMT", Some(0)),
        ("soon", None),
        ("Sunday, 06-Nov-94 08:49:37 GMT", None),
    ];
    for (value, expected) in cases {
        let headers = headers(&[("retry-after", value)]);
        assert_eq!(retry_after_ms(&headers, NOW_MS), expected, "{value}");
    }
}

#[test]
fn status_table_shared_rows() {
    let cases = [
        (429, Class::RateLimited),
        (503, Class::Overloaded),
        (529, Class::Overloaded),
        (500, Class::ServerError),
        (502, Class::ServerError),
        (504, Class::ServerError),
        (599, Class::ServerError),
        (408, Class::Timeout),
        (409, Class::Conflict),
        (400, Class::Rejected),
        (302, Class::Rejected),
    ];
    for (status, class) in cases {
        assert_eq!(classify_status(status, &BTreeMap::new()), class, "{status}");
    }
}

#[test]
fn should_retry_header_overrides() {
    let cases = [
        (503, "false", Class::Rejected),
        (400, "true", Class::Rejected),
        (503, "true", Class::Overloaded),
    ];
    for (status, should_retry, class) in cases {
        let headers = headers(&[("x-should-retry", should_retry)]);
        assert_eq!(
            classify_status(status, &headers),
            class,
            "{status} {should_retry}"
        );
    }
}

#[test]
fn sanitize_code_limits() {
    let longest = "a".repeat(64);
    let cases = [
        (longest.as_str(), Some(longest.clone())),
        (&"a".repeat(65), None),
        ("", None),
        ("rate_limit\u{e9}", None),
        ("line\nbreak", None),
    ];
    for (code, expected) in cases {
        assert_eq!(sanitize_code(code), expected, "{code:?}");
    }
}

#[test]
fn tool_content_forms() {
    let cases = [
        (ToolOutcome::Output(canonical::encode(&json!("hi"))), "hi"),
        (
            ToolOutcome::Output(canonical::encode(&json!({"b": 1, "a": 2}))),
            r#"{"a":2,"b":1}"#,
        ),
        (
            ToolOutcome::Error {
                message: "x".to_string(),
            },
            r#"{"error":"x"}"#,
        ),
    ];
    for (outcome, expected) in cases {
        assert_eq!(tool_content(&outcome), expected);
    }
}

#[test]
fn history_sizes_match_neutral_bytes() {
    let cases = [
        (
            Message::user("hi".to_string(), 0),
            r#"{"content":[{"text":"hi","type":"text"}],"role":"user"}"#,
        ),
        (
            Message::assistant(
                vec![
                    Piece::Opaque {
                        provider: Provider::Anthropic,
                        value: canonical::encode(
                            &json!({"type": "thinking", "thinking": "t", "signature": "s"}),
                        ),
                    },
                    Piece::Text("ok".to_string()),
                    Piece::ToolCall {
                        id: "c1".to_string(),
                        name: "add".to_string(),
                        arguments: canonical::encode(&json!({"b": 2, "a": 1})),
                    },
                ],
                2,
            ),
            concat!(
                r#"{"content":["#,
                r#"{"provider":"anthropic","type":"opaque","value":{"signature":"s","thinking":"t","type":"thinking"}},"#,
                r#"{"text":"ok","type":"text"},"#,
                r#"{"arguments":{"a":1,"b":2},"id":"c1","name":"add","type":"tool_call"}"#,
                r#"],"role":"assistant"}"#,
            ),
        ),
        (
            Message::tool(
                "c1".to_string(),
                ToolOutcome::Output(canonical::encode(&json!(3))),
                4,
            ),
            r#"{"call_id":"c1","output":3,"role":"tool"}"#,
        ),
        (
            Message::tool(
                "c2".to_string(),
                ToolOutcome::Error {
                    message: "boom".to_string(),
                },
                5,
            ),
            r#"{"call_id":"c2","error":"boom","role":"tool"}"#,
        ),
    ];
    for (message, neutral) in cases {
        assert_eq!(message.neutral().as_str(), neutral);
        assert_eq!(message.bytes(), neutral.len() as u64);
    }
}
