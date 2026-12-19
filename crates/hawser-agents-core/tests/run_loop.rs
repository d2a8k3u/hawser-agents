use hawser_agents_core::{Run, canonical};
use serde_json::{Value, json};

fn json_string(text: &str) -> String {
    serde_json::to_string(text).unwrap()
}

struct Output {
    entries: Vec<String>,
    effects: Vec<Value>,
    status: String,
}

impl Output {
    fn request(&self) -> Value {
        let [effect] = self.effects.as_slice() else {
            panic!("expected exactly one effect, got {:?}", self.effects);
        };
        assert_eq!(effect["type"], "model_call");
        serde_json::from_str(effect["request"].as_str().unwrap()).unwrap()
    }

    fn last_message(&self) -> Value {
        let request = self.request();
        request["messages"]
            .as_array()
            .unwrap()
            .last()
            .unwrap()
            .clone()
    }
}

fn send(run: &mut Run, input: &Value) -> Output {
    let doc = run.handle_json(&serde_json::to_vec(input).unwrap());
    let doc: Value = serde_json::from_str(&doc).unwrap();
    let ok = doc
        .get("ok")
        .unwrap_or_else(|| panic!("input {input} rejected: {doc}"));
    Output {
        entries: ok["entries"]
            .as_array()
            .unwrap()
            .iter()
            .map(|entry| entry.as_str().unwrap().to_owned())
            .collect(),
        effects: ok["effects"].as_array().unwrap().clone(),
        status: ok["status"].as_str().unwrap().to_owned(),
    }
}

fn started() -> (Run, Output) {
    let mut run = Run::new();
    let output = send(
        &mut run,
        &json!({
            "type": "start",
            "run_id": "r1",
            "agent": {
                "name": "a",
                "model": "m",
                "instructions": "be brief",
                "tools": [
                    {"name": "add", "description": "Add", "parameters": {"type": "object"}},
                    {"name": "echo", "description": "Echo", "parameters": {"type": "object"}},
                    {
                        "name": "delete",
                        "description": "Delete",
                        "parameters": {"type": "object"},
                        "requires_approval": true,
                    },
                ],
            },
            "input": "hi",
        }),
    );
    (run, output)
}

fn model_result(effect: u64, content: Value) -> Value {
    json!({"type": "model_result", "effect": effect, "response": {"content": content}})
}

fn text(text: &str) -> Value {
    json!({"type": "text", "text": text})
}

fn tool_call(id: &str, name: &str, arguments: Value) -> Value {
    json!({"type": "tool_call", "id": id, "name": name, "arguments": arguments})
}

fn tool_output(effect: u64, output: Value) -> Value {
    json!({"type": "tool_result", "effect": effect, "output": output})
}

#[test]
fn start_emits_run_started_and_model_call() {
    let start = json!({
        "type": "start",
        "run_id": "r1",
        "agent": {
            "name": "a",
            "model": "m",
            "instructions": "be brief",
            "tools": [{"name": "add", "description": "Add", "parameters": {"type": "object"}}],
        },
        "input": "hi",
    });
    let run_started = r#"{"agent":{"instructions":"be brief","model":"m","name":"a","tools":[{"description":"Add","name":"add","parameters":{"type":"object"}}]},"input":"hi","run_id":"r1","seq":0,"type":"run_started","v":0}"#;
    let model_called = r#"{"seq":1,"type":"model_called","v":0}"#;
    let request = r#"{"instructions":"be brief","messages":[{"content":[{"text":"hi","type":"text"}],"role":"user"}],"model":"m","tools":[{"description":"Add","name":"add","parameters":{"type":"object"}}]}"#;
    let expected = format!(
        r#"{{"ok":{{"effects":[{{"key":"r1/1","request":{},"seq":1,"type":"model_call"}}],"entries":[{},{}],"status":"running"}}}}"#,
        json_string(request),
        json_string(run_started),
        json_string(model_called),
    );

    let doc = Run::new().handle_json(&serde_json::to_vec(&start).unwrap());

    assert_eq!(doc, expected);
}

#[test]
fn answer_completes_with_text_parts_concatenated() {
    let (mut run, _) = started();

    let output = send(&mut run, &model_result(1, json!([text("Hel"), text("lo")])));

    assert_eq!(
        output.entries,
        [
            r#"{"effect":1,"response":{"content":[{"text":"Hel","type":"text"},{"text":"lo","type":"text"}]},"seq":2,"type":"model_responded","v":0}"#,
            r#"{"output":"Hello","seq":3,"type":"run_completed","v":0}"#,
        ]
    );
    assert_eq!(output.effects, Vec::<Value>::new());
    assert_eq!(output.status, "completed");
}

#[test]
fn empty_content_completes_with_empty_output() {
    let (mut run, _) = started();

    let output = send(&mut run, &model_result(1, json!([])));

    assert_eq!(
        output.entries[1],
        r#"{"output":"","seq":3,"type":"run_completed","v":0}"#
    );
    assert_eq!(output.status, "completed");
}

fn three_tool_calls() -> Value {
    json!([
        tool_call("c1", "add", json!({"b": 2.0, "a": 1})),
        tool_call("c2", "echo", json!({"text": "x"})),
        tool_call("c3", "add", json!({"a": 3, "b": 4})),
    ])
}

#[test]
fn tool_calls_fan_out_in_part_order_with_unique_keys() {
    let (mut run, _) = started();

    let output = send(&mut run, &model_result(1, three_tool_calls()));

    assert_eq!(
        output.entries[1..],
        [
            r#"{"call_id":"c1","seq":3,"tool":"add","type":"tool_called","v":0}"#,
            r#"{"call_id":"c2","seq":4,"tool":"echo","type":"tool_called","v":0}"#,
            r#"{"call_id":"c3","seq":5,"tool":"add","type":"tool_called","v":0}"#,
        ]
    );
    assert_eq!(
        output.effects,
        [
            json!({"arguments": {"a": 1, "b": 2}, "call_id": "c1", "key": "r1/3", "seq": 3, "tool": "add", "type": "tool_call"}),
            json!({"arguments": {"text": "x"}, "call_id": "c2", "key": "r1/4", "seq": 4, "tool": "echo", "type": "tool_call"}),
            json!({"arguments": {"a": 3, "b": 4}, "call_id": "c3", "key": "r1/5", "seq": 5, "tool": "add", "type": "tool_call"}),
        ]
    );
    assert_eq!(output.status, "running");
}

#[test]
fn model_call_waits_for_all_results_and_orders_tool_messages_by_call() {
    let (mut run, _) = started();
    send(&mut run, &model_result(1, three_tool_calls()));

    let fifth = send(&mut run, &tool_output(5, json!(5)));
    let third = send(&mut run, &tool_output(3, json!(3)));
    let last = send(&mut run, &tool_output(4, json!("x")));

    for (output, effect, seq) in [(&fifth, 5, 6), (&third, 3, 7)] {
        assert_eq!(
            output.entries,
            [format!(
                r#"{{"effect":{effect},"output":{effect},"seq":{seq},"type":"tool_returned","v":0}}"#
            )]
        );
        assert_eq!(output.effects, Vec::<Value>::new());
        assert_eq!(output.status, "running");
    }
    assert_eq!(
        last.entries,
        [
            r#"{"effect":4,"output":"x","seq":8,"type":"tool_returned","v":0}"#,
            r#"{"seq":9,"type":"model_called","v":0}"#,
        ]
    );
    assert_eq!(last.effects[0]["key"], "r1/9");
    assert_eq!(last.effects[0]["seq"], 9);
    assert_eq!(
        last.request()["messages"],
        json!([
            {"content": [{"text": "hi", "type": "text"}], "role": "user"},
            {
                "content": [
                    tool_call("c1", "add", json!({"a": 1, "b": 2})),
                    tool_call("c2", "echo", json!({"text": "x"})),
                    tool_call("c3", "add", json!({"a": 3, "b": 4})),
                ],
                "role": "assistant",
            },
            {"call_id": "c1", "output": 3, "role": "tool"},
            {"call_id": "c2", "output": "x", "role": "tool"},
            {"call_id": "c3", "output": 5, "role": "tool"},
        ])
    );
    assert_eq!(last.status, "running");
}

#[test]
fn tool_error_becomes_error_tool_message() {
    let (mut run, _) = started();
    send(
        &mut run,
        &model_result(1, json!([tool_call("c1", "echo", json!({}))])),
    );

    let output = send(
        &mut run,
        &json!({"type": "tool_result", "effect": 3, "error": {"message": "boom"}}),
    );

    assert_eq!(
        output.entries[0],
        r#"{"effect":3,"error":{"message":"boom"},"seq":4,"type":"tool_returned","v":0}"#
    );
    assert_eq!(
        output.last_message(),
        json!({"call_id": "c1", "error": "boom", "role": "tool"})
    );
}

fn assert_resolved_without_effect(output: &Output, error: &str) {
    assert_eq!(
        output.entries[1..],
        [r#"{"seq":3,"type":"model_called","v":0}"#]
    );
    assert_eq!(output.effects[0]["key"], "r1/3");
    assert_eq!(
        output.last_message(),
        json!({"call_id": "c1", "error": error, "role": "tool"})
    );
    assert_eq!(output.status, "running");
}

#[test]
fn unknown_tool_resolves_with_error_message() {
    let (mut run, _) = started();

    let output = send(
        &mut run,
        &model_result(1, json!([tool_call("c1", "nope", json!({}))])),
    );

    assert_resolved_without_effect(&output, "Unknown tool: nope");
}

#[test]
fn non_object_arguments_resolve_with_error_message() {
    for tool in ["echo", "delete"] {
        for arguments in [json!("x"), json!([1]), json!(null)] {
            let (mut run, _) = started();

            let output = send(
                &mut run,
                &model_result(1, json!([tool_call("c1", tool, arguments)])),
            );

            assert_resolved_without_effect(
                &output,
                "Invalid tool arguments: expected a JSON object",
            );
        }
    }
}

fn approval(effect: u64, approved: bool, reason: Option<&str>) -> Value {
    let mut input = json!({"type": "approval", "effect": effect, "approved": approved});
    if let Some(reason) = reason {
        input["reason"] = json!(reason);
    }
    input
}

fn awaiting_delete_approval() -> (Run, Output) {
    let (mut run, _) = started();
    let output = send(
        &mut run,
        &model_result(1, json!([tool_call("c1", "delete", json!({"path": "a"}))])),
    );
    (run, output)
}

#[test]
fn approval_suspends_then_approved_runs_tool() {
    let (mut run, requested) = awaiting_delete_approval();

    let approved = send(&mut run, &approval(3, true, None));

    assert_eq!(
        requested.entries[1..],
        [r#"{"call_id":"c1","seq":3,"tool":"delete","type":"approval_requested","v":0}"#]
    );
    assert_eq!(
        requested.effects,
        [
            json!({"arguments": {"path": "a"}, "call_id": "c1", "key": "r1/3", "seq": 3, "tool": "delete", "type": "approval_request"})
        ]
    );
    assert_eq!(requested.status, "suspended");
    assert_eq!(
        approved.entries,
        [
            r#"{"approved":true,"effect":3,"seq":4,"type":"approval_decided","v":0}"#,
            r#"{"call_id":"c1","seq":5,"tool":"delete","type":"tool_called","v":0}"#,
        ]
    );
    assert_eq!(
        approved.effects,
        [
            json!({"arguments": {"path": "a"}, "call_id": "c1", "key": "r1/5", "seq": 5, "tool": "delete", "type": "tool_call"})
        ]
    );
    assert_eq!(approved.status, "running");
}

#[test]
fn denial_resolves_with_reason_or_plain_message() {
    let cases = [
        (
            Some("too risky"),
            r#"{"approved":false,"effect":3,"reason":"too risky","seq":4,"type":"approval_decided","v":0}"#,
            "Tool call denied: too risky",
        ),
        (
            None,
            r#"{"approved":false,"effect":3,"seq":4,"type":"approval_decided","v":0}"#,
            "Tool call denied",
        ),
    ];

    for (reason, decided, message) in cases {
        let (mut run, _) = awaiting_delete_approval();

        let denied = send(&mut run, &approval(3, false, reason));

        assert_eq!(
            denied.entries,
            [decided, r#"{"seq":5,"type":"model_called","v":0}"#]
        );
        assert_eq!(
            denied.last_message(),
            json!({"call_id": "c1", "error": message, "role": "tool"})
        );
    }
}

#[test]
fn fan_in_with_mixed_approval_and_plain_calls() {
    let (mut run, _) = started();

    let fanned_out = send(
        &mut run,
        &model_result(
            1,
            json!([
                tool_call("c1", "echo", json!({"text": "x"})),
                tool_call("c2", "delete", json!({"path": "a"})),
            ]),
        ),
    );
    let tool_returned = send(&mut run, &tool_output(3, json!("x")));
    let denied = send(&mut run, &approval(4, false, None));

    assert_eq!(fanned_out.status, "running");
    assert_eq!(tool_returned.effects, Vec::<Value>::new());
    assert_eq!(tool_returned.status, "suspended");
    assert_eq!(
        denied.entries[1..],
        [r#"{"seq":7,"type":"model_called","v":0}"#]
    );
    assert_eq!(denied.effects[0]["type"], "model_call");
    assert_eq!(denied.status, "running");
}

#[test]
fn interleaved_text_and_tool_calls_keep_order_in_next_request() {
    let (mut run, _) = started();
    send(
        &mut run,
        &model_result(
            1,
            json!([
                text("first"),
                tool_call("c1", "echo", json!({"text": "x"})),
                text("second"),
                tool_call("c2", "echo", json!({"text": "y"})),
            ]),
        ),
    );
    send(&mut run, &tool_output(3, json!("x")));

    let output = send(&mut run, &tool_output(4, json!("y")));

    let request = output.request();
    let assistant_content = serde_json::to_string(&request["messages"][1]["content"]).unwrap();
    assert_eq!(
        assistant_content,
        r#"[{"text":"first","type":"text"},{"arguments":{"text":"x"},"id":"c1","name":"echo","type":"tool_call"},{"text":"second","type":"text"},{"arguments":{"text":"y"},"id":"c2","name":"echo","type":"tool_call"}]"#
    );
}

fn assert_canonical(text: &str) {
    let value: Value = serde_json::from_str(text).unwrap();
    assert_eq!(canonical::encode(&value).as_str(), text);
}

#[test]
fn every_entry_and_request_is_canonical() {
    let mut run = Run::new();
    let tools = json!([
        {"parameters": {"z": 1.0, "a": "é\u{1}"}, "name": "echo", "description": "say \"x\""},
        {"requires_approval": true, "parameters": {}, "name": "delete", "description": ""},
    ]);
    let inputs = [
        json!({"input": "line\nbreak ✓", "run_id": "r.1:x", "type": "start", "agent": {"tools": tools, "name": "a", "model": "m", "instructions": "\t"}}),
        model_result(
            1,
            json!([
                {"text": "a\"b", "type": "text"},
                {"name": "echo", "id": "c1", "type": "tool_call", "arguments": {"b": 1.0, "a": [2.0, -0.0]}},
                {"name": "delete", "id": "c2", "type": "tool_call", "arguments": {"p": 1e300}},
                {"name": "delete", "id": "c3", "type": "tool_call", "arguments": {"p": 0.5}},
                {"name": "nope", "id": "c4", "type": "tool_call", "arguments": {}},
                {"name": "echo", "id": "c5", "type": "tool_call", "arguments": 1},
            ]),
        ),
        approval(4, false, Some("not \"now\"")),
        approval(5, true, None),
        json!({"type": "tool_result", "effect": 3, "output": {"y": 2.0, "x": [1.0, {"d": null, "c": true}]}}),
        json!({"type": "tool_result", "effect": 8, "error": {"message": "bad ✗"}}),
        model_result(11, json!([text("done"), text(" ✓")])),
    ];
    let mut checked_requests = 0;

    for input in &inputs {
        let output = send(&mut run, input);
        for entry in &output.entries {
            assert_canonical(entry);
        }
        for effect in &output.effects {
            if let Some(request) = effect["request"].as_str() {
                assert_canonical(request);
                checked_requests += 1;
            }
        }
    }

    assert_eq!(checked_requests, 2);
}
