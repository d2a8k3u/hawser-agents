use hawser_agents_core::Run;
use serde_json::{Value, json};

fn start() -> Value {
    json!({
        "type": "start",
        "v": 1,
        "run_id": "r1",
        "tenant": "acme",
        "agent": {
            "name": "a",
            "model": "gpt-5.5",
            "instructions": "be brief",
            "tools": [
                {"name": "add", "description": "Add", "parameters": {"type": "object"}},
                {
                    "name": "delete",
                    "description": "Delete",
                    "parameters": {"type": "object"},
                    "requires_approval": true,
                },
            ],
            "runtime": {"retry": {"max_retries": 0}},
        },
        "input": "hi",
    })
}

fn handle(run: &mut Run, input: &Value) -> Value {
    let doc = run.handle_json(&serde_json::to_vec(input).unwrap());
    serde_json::from_str(&doc).unwrap()
}

fn send(run: &mut Run, input: &Value) -> Value {
    let doc = handle(run, input);
    doc.get("ok")
        .unwrap_or_else(|| panic!("input {input} rejected: {doc}"))
        .clone()
}

fn entry_texts(ok: &Value) -> Vec<String> {
    ok["entries"]
        .as_array()
        .unwrap()
        .iter()
        .map(|entry| entry.as_str().unwrap().to_owned())
        .collect()
}

fn model_effect(ok: &Value) -> u64 {
    let [effect] = ok["effects"].as_array().unwrap().as_slice() else {
        panic!("expected one effect, got {ok}");
    };
    assert_eq!(effect["type"], "model_call", "{ok}");
    effect["seq"].as_u64().unwrap()
}

fn tool_call(effect: u64, tool: &str) -> Value {
    json!({
        "type": "model_result",
        "effect": effect,
        "response": {"content": [
            {"type": "tool_call", "id": "c1", "name": tool, "arguments": {}},
        ]},
    })
}

fn answer(effect: u64) -> Value {
    json!({
        "type": "model_result",
        "effect": effect,
        "response": {"content": [{"type": "text", "text": "done"}]},
    })
}

fn timeout(effect: u64) -> Value {
    json!({"type": "model_result", "effect": effect, "failure": "timeout", "random": 0})
}

struct Recorded {
    run: Run,
    journal: Vec<String>,
    last: Value,
}

type ModelReply = fn(u64) -> Value;

fn record(reply: ModelReply) -> Recorded {
    let mut run = Run::new();
    let started = send(&mut run, &start());
    let last = send(&mut run, &reply(model_effect(&started)));
    let mut journal = entry_texts(&started);
    journal.extend(entry_texts(&last));
    Recorded { run, journal, last }
}

#[test]
fn close_from_each_non_terminal_phase() {
    let phases: [(&str, ModelReply, &str); 3] = [
        (
            "outstanding tool",
            |effect| tool_call(effect, "add"),
            "running",
        ),
        (
            "awaiting approval",
            |effect| tool_call(effect, "delete"),
            "suspended",
        ),
        ("halted", timeout, "suspended"),
    ];
    for (phase, reply, status) in phases {
        let Recorded {
            mut run,
            mut journal,
            last,
        } = record(reply);
        assert_eq!(last["status"], status, "{phase}");
        let next_seq = journal.len();

        let closed = send(&mut run, &json!({"type": "close", "actor": "ops-7"}));

        assert_eq!(
            entry_texts(&closed),
            [
                format!(r#"{{"actor":"ops-7","seq":{next_seq},"type":"close_requested","v":1}}"#),
                format!(
                    r#"{{"reason":"closed","seq":{},"type":"run_stopped","v":1}}"#,
                    next_seq + 1
                ),
            ],
            "{phase}"
        );
        assert_eq!(closed["effects"], json!([]), "{phase}");
        assert_eq!(closed["status"], "stopped", "{phase}");
        assert_eq!(closed["result"]["reason"], "closed", "{phase}");
        journal.extend(entry_texts(&closed));
        let resumed = send(
            &mut Run::new(),
            &json!({"type": "resume", "v": 1, "journal": journal}),
        );
        assert_eq!(resumed["status"], "stopped", "{phase}");
        assert_eq!(resumed["effects"], json!([]), "{phase}");
    }
}

#[test]
fn close_terminal_is_unexpected() {
    let Recorded { run: completed, .. } = record(answer);
    let Recorded {
        run: mut stopped, ..
    } = record(timeout);
    send(&mut stopped, &json!({"type": "close"}));

    for mut run in [completed, stopped] {
        let doc = handle(&mut run, &json!({"type": "close"}));

        assert_eq!(doc["error"]["kind"], "unexpected_input", "{doc}");
        assert!(doc.get("ok").is_none(), "{doc}");
    }
}
