use hawser_agents_core::Run;
use hawser_agents_core::tree::child_run_id;
use serde_json::{Value, json};

const RUN_ID: &str = "r1";
const FIRST_MODEL_CALL: u64 = 1;
const MAX_CHILDREN_IN_FLIGHT: usize = 16;

fn agent(name: &str, tools: Value, as_tools: Value, allowed: &[&str]) -> Value {
    let allow: Vec<Value> = allowed.iter().map(|tool| json!({"tool": tool})).collect();
    json!({
        "name": name,
        "model": "gpt-5.5",
        "instructions": "be brief",
        "tools": tools,
        "runtime": {},
        "as_tools": as_tools,
        "permissions": {"allow": allow, "deny": []},
    })
}

fn start() -> Value {
    let lookup = json!({
        "name": "lookup",
        "description": "Lookup",
        "parameters": {"type": "object"},
        "redact": ["/ssn"],
    });
    let ask_helper = json!({
        "agent": "helper",
        "name": "ask_helper",
        "description": "Ask",
        "parameters": {"type": "object"},
    });
    json!({
        "type": "start",
        "v": 2,
        "run_id": RUN_ID,
        "tenant": "acme",
        "agent": agent("lead", json!([lookup]), json!([ask_helper]), &["lookup", "ask_helper"]),
        "agents": {"helper": agent("helper", json!([]), json!([]), &[])},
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

fn entries(ok: &Value) -> Vec<Value> {
    entry_texts(ok)
        .iter()
        .map(|entry| serde_json::from_str(entry).unwrap())
        .collect()
}

fn types(ok: &Value) -> Vec<String> {
    entries(ok)
        .iter()
        .map(|entry| entry["type"].as_str().unwrap().to_owned())
        .collect()
}

fn effects_of(ok: &Value, effect_type: &str) -> Vec<Value> {
    ok["effects"]
        .as_array()
        .unwrap()
        .iter()
        .filter(|effect| effect["type"] == effect_type)
        .cloned()
        .collect()
}

fn tool_call(id: &str, tool: &str) -> Value {
    json!({"type": "tool_call", "id": id, "name": tool, "arguments": {}})
}

fn reply(content: Vec<Value>) -> Value {
    json!({"type": "model_result", "effect": FIRST_MODEL_CALL, "response": {"content": content}})
}

fn closed(effect: u64) -> Value {
    json!({
        "type": "child_result",
        "effect": effect,
        "status": "stopped",
        "code": "closed",
        "spent": {"model_calls": 1, "steps": 0, "tokens": 5, "tools": {}},
    })
}

fn resume(journal: &[String]) -> Value {
    json!({"type": "resume", "v": 2, "journal": journal})
}

struct Recording {
    journal: Vec<String>,
    input_seqs: Vec<usize>,
    outputs: Vec<Value>,
}

fn record(inputs: &[Value]) -> Recording {
    let mut run = Run::new();
    let mut recording = Recording {
        journal: Vec::new(),
        input_seqs: Vec::new(),
        outputs: Vec::new(),
    };
    for input in inputs {
        let ok = send(&mut run, input);
        recording.input_seqs.push(recording.journal.len());
        recording.journal.extend(entry_texts(&ok));
        recording.outputs.push(ok);
    }
    recording
}

fn assert_every_prefix_resumes_to_the_same_journal(inputs: &[Value], recording: &Recording) {
    for cut in 1..=recording.journal.len() {
        let mut run = Run::new();
        let mut journal = recording.journal[..cut].to_vec();

        journal.extend(entry_texts(&send(&mut run, &resume(&journal))));
        for (input, &seq) in inputs.iter().zip(&recording.input_seqs) {
            if seq >= cut {
                journal.extend(entry_texts(&send(&mut run, input)));
            }
        }

        assert_eq!(journal, recording.journal, "cut after {cut} entries");
    }
}

fn close_child(seq: u64, child_run: u64) -> Value {
    json!({
        "run_id": child_run_id(RUN_ID, child_run),
        "seq": seq,
        "type": "close_child",
    })
}

fn journaled_close_child(seq: u64, child_run: u64) -> Value {
    let mut entry = close_child(seq, child_run);
    entry["effect"] = json!(child_run);
    entry["v"] = json!(2);
    entry
}

#[test]
fn close_with_two_live_children() {
    let inputs = [
        start(),
        reply(vec![
            tool_call("c1", "ask_helper"),
            tool_call("c2", "ask_helper"),
        ]),
        json!({"type": "close"}),
        closed(3),
        closed(4),
    ];

    let recording = record(&inputs);

    let [_, called, closing, first_closed, stopped] = recording.outputs.as_slice() else {
        panic!("five inputs give five outputs");
    };
    assert_eq!(effects_of(called, "child_run").len(), 2);
    assert_eq!(
        entries(closing),
        [
            json!({"seq": 5, "type": "close_requested", "v": 2}),
            journaled_close_child(6, 3),
            journaled_close_child(7, 4),
        ]
    );
    assert_eq!(
        closing["effects"],
        json!([close_child(6, 3), close_child(7, 4)])
    );
    assert_eq!(closing["status"], "running");
    assert_eq!(types(first_closed), ["child_returned"]);
    assert_eq!(first_closed["effects"], json!([]));
    assert_eq!(first_closed["status"], "running");
    assert_eq!(types(stopped), ["child_returned", "run_stopped"]);
    assert_eq!(entries(stopped)[1]["reason"], "closed");
    assert_eq!(stopped["status"], "stopped");
    assert_eq!(stopped["result"]["reason"], "closed");
    assert_eq!(
        stopped["result"]["children"]
            .as_array()
            .unwrap()
            .iter()
            .map(|child| &child["status"])
            .collect::<Vec<_>>(),
        ["stopped", "stopped"]
    );
    assert_every_prefix_resumes_to_the_same_journal(&inputs, &recording);

    let while_closing = recording.input_seqs[3];
    let mut resumed_run = Run::new();
    let resumed = send(
        &mut resumed_run,
        &resume(&recording.journal[..while_closing]),
    );
    assert_eq!(
        resumed["effects"],
        json!([
            called["effects"][0],
            called["effects"][1],
            close_child(6, 3),
            close_child(7, 4),
        ])
    );
    let again = handle(&mut resumed_run, &json!({"type": "close"}));
    assert_eq!(again["error"]["kind"], "unexpected_input", "{again}");
    let lookup_result = handle(
        &mut resumed_run,
        &json!({"type": "tool_result", "effect": 3, "output": "late"}),
    );
    assert_eq!(lookup_result["error"]["kind"], "unexpected_input");
}

#[test]
fn stop_with_two_live_children() {
    let inputs = [
        start(),
        reply(vec![
            tool_call("c0", "lookup"),
            tool_call("c1", "ask_helper"),
            tool_call("c2", "ask_helper"),
        ]),
        json!({"type": "tool_result", "effect": 3, "output": ["not an object"]}),
        closed(5),
        closed(4),
    ];

    let recording = record(&inputs);

    let [_, called, closing, first_closed, stopped] = recording.outputs.as_slice() else {
        panic!("five inputs give five outputs");
    };
    assert_eq!(effects_of(called, "tool_call").len(), 1);
    assert_eq!(effects_of(called, "child_run").len(), 2);
    assert_eq!(
        types(closing),
        ["redaction_failed", "close_child", "close_child"]
    );
    assert_eq!(
        closing["effects"],
        json!([close_child(7, 4), close_child(8, 5)])
    );
    assert_eq!(closing["status"], "running");
    assert!(closing["result"].get("reason").is_none(), "{closing}");
    assert_eq!(types(first_closed), ["child_returned"]);
    assert_eq!(
        entries(stopped)[1],
        json!({
            "reason": "redaction_failed",
            "seq": 11,
            "tool": "lookup",
            "type": "run_stopped",
            "v": 2,
        })
    );
    assert_eq!(stopped["status"], "stopped");
    assert_every_prefix_resumes_to_the_same_journal(&inputs, &recording);
}

#[test]
fn close_with_a_suspended_child_waits_for_it() {
    let suspended = json!({
        "type": "child_result",
        "effect": 3,
        "status": "suspended",
        "approvals": [{"run_id": child_run_id(RUN_ID, 3), "call_id": "x"}],
        "spent": {"model_calls": 1, "steps": 0, "tokens": 5, "tools": {}},
    });
    let inputs = [
        start(),
        reply(vec![tool_call("c1", "ask_helper")]),
        suspended,
        json!({"type": "close"}),
        closed(3),
    ];

    let recording = record(&inputs);

    let [_, _, waiting, closing, stopped] = recording.outputs.as_slice() else {
        panic!("five inputs give five outputs");
    };
    assert_eq!(waiting["status"], "suspended");
    assert_eq!(types(closing), ["close_requested", "close_child"]);
    assert_eq!(closing["effects"], json!([close_child(6, 3)]));
    assert_eq!(closing["status"], "running");
    assert_eq!(types(stopped), ["child_returned", "run_stopped"]);
    assert_eq!(stopped["result"]["children"][0]["status"], "stopped");
    assert_every_prefix_resumes_to_the_same_journal(&inputs, &recording);
}

#[test]
fn queued_children_are_dropped_on_close() {
    let calls: Vec<Value> = (0..=MAX_CHILDREN_IN_FLIGHT)
        .map(|call| tool_call(&format!("c{call}"), "ask_helper"))
        .collect();
    let mut run = Run::new();
    send(&mut run, &start());
    let called = send(&mut run, &reply(calls));
    let live: Vec<u64> = effects_of(&called, "child_run")
        .iter()
        .map(|effect| effect["seq"].as_u64().unwrap())
        .collect();

    let closing = send(&mut run, &json!({"type": "close"}));

    assert_eq!(
        effects_of(&closing, "close_child").len(),
        MAX_CHILDREN_IN_FLIGHT
    );
    let mut last = closing;
    for effect in live {
        assert_eq!(last["status"], "running");
        last = send(&mut run, &closed(effect));
    }
    assert_eq!(last["status"], "stopped");
    assert_eq!(
        last["result"]["children"].as_array().unwrap().len(),
        MAX_CHILDREN_IN_FLIGHT
    );
}
