use hawser_agents_core::Run;
use serde_json::{Value, json};

fn bytes(input: &Value) -> Vec<u8> {
    serde_json::to_vec(input).unwrap()
}

fn start() -> Vec<u8> {
    bytes(&json!({
        "type": "start",
        "run_id": "r1",
        "agent": {
            "name": "a",
            "model": "m",
            "instructions": "",
            "tools": [
                {"name": "echo", "description": "", "parameters": {}},
                {"name": "delete", "description": "", "parameters": {}, "requires_approval": true},
            ],
        },
        "input": "hi",
    }))
}

fn model_result(effect: u64, content: Value) -> Vec<u8> {
    bytes(&json!({"type": "model_result", "effect": effect, "response": {"content": content}}))
}

fn answer() -> Vec<u8> {
    model_result(1, json!([{"type": "text", "text": "done"}]))
}

fn fan_out() -> Vec<u8> {
    model_result(
        1,
        json!([
            {"type": "tool_call", "id": "c1", "name": "echo", "arguments": {}},
            {"type": "tool_call", "id": "c2", "name": "delete", "arguments": {}},
        ]),
    )
}

const ECHO_EFFECT: u64 = 3;
const DELETE_APPROVAL_EFFECT: u64 = 4;

fn tool_result(effect: u64) -> Vec<u8> {
    bytes(&json!({"type": "tool_result", "effect": effect, "output": "ok"}))
}

fn approval(effect: u64) -> Vec<u8> {
    bytes(&json!({"type": "approval", "effect": effect, "approved": true}))
}

fn handle_all(run: &mut Run, inputs: &[Vec<u8>]) {
    for input in inputs {
        let doc = run.handle_json(input);
        assert!(doc.starts_with(r#"{"ok":"#), "setup input rejected: {doc}");
    }
}

fn error_kind(doc: &str) -> String {
    let doc: Value = serde_json::from_str(doc).unwrap();
    doc["error"]["kind"].as_str().unwrap_or_default().to_owned()
}

#[test]
fn rejected_inputs_leave_state_unchanged() {
    let cases = [
        (
            "start twice",
            vec![start()],
            start(),
            answer(),
            "unexpected_input",
        ),
        (
            "model_result before start",
            vec![],
            answer(),
            start(),
            "unexpected_input",
        ),
        (
            "tool_result for the model effect",
            vec![start()],
            tool_result(1),
            answer(),
            "unexpected_input",
        ),
        (
            "model_result for an effect that is not outstanding",
            vec![start()],
            model_result(2, json!([])),
            answer(),
            "unexpected_input",
        ),
        (
            "unknown effect",
            vec![start(), fan_out()],
            tool_result(99),
            tool_result(ECHO_EFFECT),
            "unexpected_input",
        ),
        (
            "second tool_result for the same effect",
            vec![start(), fan_out(), tool_result(ECHO_EFFECT)],
            tool_result(ECHO_EFFECT),
            approval(DELETE_APPROVAL_EFFECT),
            "unexpected_input",
        ),
        (
            "approval for a tool_call effect",
            vec![start(), fan_out()],
            approval(ECHO_EFFECT),
            tool_result(ECHO_EFFECT),
            "unexpected_input",
        ),
        (
            "tool_result for an approval_request effect",
            vec![start(), fan_out()],
            tool_result(DELETE_APPROVAL_EFFECT),
            approval(DELETE_APPROVAL_EFFECT),
            "unexpected_input",
        ),
        (
            "unparseable input mid-run",
            vec![start(), fan_out()],
            b"{".to_vec(),
            tool_result(ECHO_EFFECT),
            "invalid_json",
        ),
        (
            "unknown field mid-run",
            vec![start()],
            bytes(
                &json!({"type": "model_result", "effect": 1, "response": {"content": []}, "extra": 1}),
            ),
            answer(),
            "invalid_input",
        ),
    ];

    for (case, setup, rejected, next, kind) in cases {
        let mut untouched = Run::new();
        handle_all(&mut untouched, &setup);
        let expected = untouched.handle_json(&next);
        let mut run = Run::new();
        handle_all(&mut run, &setup);

        let rejection = run.handle_json(&rejected);
        let after_rejection = run.handle_json(&next);

        assert_eq!(error_kind(&rejection), kind, "{case}: {rejection}");
        assert!(expected.starts_with(r#"{"ok":"#), "{case}: {expected}");
        assert_eq!(after_rejection, expected, "{case}");
    }
}

#[test]
fn every_input_after_completion_is_unexpected() {
    let mut run = Run::new();
    handle_all(&mut run, &[start(), answer()]);

    for input in [
        start(),
        answer(),
        tool_result(ECHO_EFFECT),
        approval(ECHO_EFFECT),
    ] {
        let doc = run.handle_json(&input);

        assert_eq!(error_kind(&doc), "unexpected_input", "{doc}");
    }
}
