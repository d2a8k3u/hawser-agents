use hawser_agents_core::Run;
use hawser_agents_core::tree::child_run_id;
use serde_json::{Map, Value, json};

const MODEL: &str = "gpt-5.5";
const RUN_ID: &str = "r1";
const FIRST_MODEL_CALL: u64 = 1;
const FIRST_DECISION: u64 = 3;

fn as_tool(target: &str) -> Value {
    json!({
        "agent": target,
        "name": format!("ask_{target}"),
        "description": "Ask",
        "parameters": {"type": "object"},
    })
}

fn agent(name: &str, targets: &[&str], runtime: Value) -> Value {
    let allow: Vec<Value> = targets
        .iter()
        .map(|target| json!({"tool": format!("ask_{target}")}))
        .collect();
    let as_tools: Vec<Value> = targets.iter().map(|target| as_tool(target)).collect();
    json!({
        "name": name,
        "model": MODEL,
        "instructions": "be brief",
        "tools": [],
        "runtime": runtime,
        "as_tools": as_tools,
        "permissions": {"allow": allow, "deny": []},
    })
}

fn tree_start(root: Value, agents: &[Value]) -> Value {
    let agents: Map<String, Value> = agents
        .iter()
        .map(|agent| (agent["name"].as_str().unwrap().to_owned(), agent.clone()))
        .collect();
    json!({
        "type": "start",
        "v": 2,
        "run_id": RUN_ID,
        "tenant": "acme",
        "agent": root,
        "agents": agents,
        "input": "hi",
    })
}

fn lead_and_helper(lead_runtime: Value) -> Value {
    tree_start(
        agent("lead", &["helper"], lead_runtime),
        &[agent("helper", &[], json!({}))],
    )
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

fn effect_types(ok: &Value) -> Vec<String> {
    ok["effects"]
        .as_array()
        .unwrap()
        .iter()
        .map(|effect| effect["type"].as_str().unwrap().to_owned())
        .collect()
}

fn tool_call(id: &str, tool: &str, arguments: Value) -> Value {
    json!({"type": "tool_call", "id": id, "name": tool, "arguments": arguments})
}

fn reply(effect: u64, content: Value) -> Value {
    json!({"type": "model_result", "effect": effect, "response": {"content": content}})
}

fn ask_helper(call_id: &str) -> Value {
    tool_call(call_id, "ask_helper", json!({"input": "summarize"}))
}

#[test]
fn as_tool_call_emits_child_run() {
    let mut run = Run::new();
    let started = send(&mut run, &lead_and_helper(json!({})));
    let journaled_helper = entries(&started)[0]["agents"]["helper"].clone();

    let called = send(
        &mut run,
        &reply(FIRST_MODEL_CALL, json!([ask_helper("c1")])),
    );

    let child = child_run_id(RUN_ID, FIRST_DECISION);
    assert_eq!(types(&called), ["model_responded", "child_started"]);
    assert_eq!(
        entries(&called)[1],
        json!({
            "agent": "helper",
            "call_id": "c1",
            "effect": FIRST_DECISION,
            "mode": "tool",
            "run_id": child,
            "seq": FIRST_DECISION,
            "type": "child_started",
            "v": 2,
        })
    );
    let child_start = json!({
        "agent": journaled_helper,
        "agents": {},
        "input": "summarize",
        "lineage": {
            "budget": {"model_calls": 49, "steps": 24, "tool_calls_per_tool": 20},
            "depth": 1,
            "effect": FIRST_DECISION,
            "hops": 0,
            "parent": RUN_ID,
        },
        "run_id": child,
        "tenant": "acme",
        "type": "start",
        "v": 2,
    });
    assert_eq!(
        called["effects"],
        json!([{
            "call_id": "c1",
            "key": format!("acme/{RUN_ID}/{FIRST_DECISION}"),
            "mode": "tool",
            "run_id": child,
            "seq": FIRST_DECISION,
            "start": child_start,
            "type": "child_run",
        }])
    );
    assert_eq!(called["status"], "running");
    assert!(called["result"].get("spent").is_none(), "{called}");
    assert_eq!(
        called["result"]["children"],
        json!([{
            "agent": "helper",
            "approvals": [],
            "effect": FIRST_DECISION,
            "mode": "tool",
            "run_id": child,
            "status": "running",
        }])
    );

    let child_started = send(&mut Run::new(), &called["effects"][0]["start"]);

    assert_eq!(
        entries(&child_started)[0]["lineage"],
        child_start["lineage"]
    );
    assert_eq!(effect_types(&child_started), ["model_call"]);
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

fn resume(journal: &[String]) -> Value {
    json!({"type": "resume", "v": 2, "journal": journal})
}

fn request(ok: &Value) -> Value {
    let effect = ok["effects"]
        .as_array()
        .unwrap()
        .iter()
        .find(|effect| effect["type"] == "model_call")
        .unwrap_or_else(|| panic!("no model call: {ok}"));
    serde_json::from_str(effect["request"].as_str().unwrap()).unwrap()
}

fn tool_messages(ok: &Value) -> Vec<String> {
    request(ok)["messages"]
        .as_array()
        .unwrap()
        .iter()
        .filter(|message| message["role"] == "tool")
        .map(|message| message["content"].as_str().unwrap().to_owned())
        .collect()
}

#[test]
fn share_refusal_unjournaled() {
    let mut run = Run::new();
    let start = lead_and_helper(json!({"budgets": {"model_calls": 2}}));
    let started = send(&mut run, &start);
    let three_calls = reply(
        FIRST_MODEL_CALL,
        json!([ask_helper("c1"), ask_helper("c2"), ask_helper("c3")]),
    );

    let refused = send(&mut run, &three_calls);

    assert_eq!(types(&refused), ["model_responded", "model_called"]);
    assert_eq!(effect_types(&refused), ["model_call"]);
    assert_eq!(
        tool_messages(&refused),
        [r#"{"error":"budget_model_calls"}"#; 3]
    );
    assert!(refused["result"].get("children").is_none(), "{refused}");

    let journal = [entry_texts(&started), entry_texts(&refused)].concat();
    let resumed = send(&mut Run::new(), &resume(&journal));
    assert_eq!(resumed["entries"], json!([]));
    assert_eq!(resumed["effects"], refused["effects"]);
    let cut_after_reply = send(&mut Run::new(), &resume(&journal[..journal.len() - 1]));
    assert_eq!(entry_texts(&cut_after_reply), journal[journal.len() - 1..]);
}

#[test]
fn child_budget_min_of_own_and_allotment() {
    let mut child = tree_start(
        json!({
            "name": "helper",
            "model": MODEL,
            "instructions": "be brief",
            "tools": [{"name": "add", "description": "Add", "parameters": {"type": "object"}}],
            "runtime": {"budgets": {"model_calls": 50}},
        }),
        &[],
    );
    child["run_id"] = json!(child_run_id(RUN_ID, FIRST_DECISION));
    child["lineage"] = json!({
        "parent": RUN_ID,
        "effect": FIRST_DECISION,
        "depth": 1,
        "hops": 0,
        "budget": {"model_calls": 3, "steps": 10, "tool_calls_per_tool": 5},
    });
    let mut run = Run::new();
    let mut last = send(&mut run, &child);
    let mut model_calls = 1;

    while last["status"] == "running" {
        let model_call = last["effects"][0]["seq"].as_u64().unwrap();
        let add = reply(model_call, json!([tool_call("c", "add", json!({}))]));
        let tool_call = send(&mut run, &add)["effects"][0]["seq"].as_u64().unwrap();
        last = send(
            &mut run,
            &json!({"type": "tool_result", "effect": tool_call, "output": "3"}),
        );
        model_calls += effect_types(&last).len();
    }

    assert_eq!(model_calls, 3);
    assert_eq!(last["status"], "stopped");
    assert_eq!(last["result"]["reason"], "budget_model_calls");
    let usage = &last["result"]["usage"];
    let tokens = usage["input_tokens"].as_u64().unwrap() + usage["output_tokens"].as_u64().unwrap();
    assert!(tokens > 0, "{last}");
    assert_eq!(
        last["result"]["spent"],
        json!({"model_calls": 3, "steps": 3, "tokens": tokens, "tools": {"add": 3}})
    );
}

#[test]
fn grandchild_start_extends_the_lineage() {
    let mut child = lead_and_helper(json!({}));
    let run_id = child_run_id("r0", 9);
    child["run_id"] = json!(run_id);
    child["memory_namespace"] = json!("user-1");
    child["lineage"] = json!({
        "parent": "r0",
        "effect": 9,
        "depth": 1,
        "hops": 2,
        "budget": {"model_calls": 10, "steps": 10, "tool_calls_per_tool": 5},
    });
    let mut run = Run::new();
    send(&mut run, &child);

    let called = send(
        &mut run,
        &reply(FIRST_MODEL_CALL, json!([ask_helper("c1")])),
    );

    let grandchild = &called["effects"][0]["start"];
    assert_eq!(
        grandchild["lineage"],
        json!({
            "budget": {"model_calls": 9, "steps": 9, "tool_calls_per_tool": 5},
            "depth": 2,
            "effect": FIRST_DECISION,
            "hops": 2,
            "parent": run_id,
        })
    );
    assert_eq!(grandchild["memory_namespace"], "user-1");
    assert_eq!(called["result"]["spent"]["model_calls"], 1);
}

#[test]
fn resume_reemits_outstanding_child_run() {
    let mut run = Run::new();
    let started = send(&mut run, &lead_and_helper(json!({})));
    let called = send(
        &mut run,
        &reply(FIRST_MODEL_CALL, json!([ask_helper("c1")])),
    );
    let journal = [entry_texts(&started), entry_texts(&called)].concat();

    let resumed = send(&mut Run::new(), &resume(&journal));

    assert_eq!(effect_types(&resumed), ["child_run"]);
    assert_eq!(resumed["effects"], called["effects"]);
    assert_eq!(resumed["entries"], json!([]));
    assert_eq!(resumed["result"]["children"], called["result"]["children"]);
}

fn spent(model_calls: u64, steps: u64, tokens: u64) -> Value {
    json!({"model_calls": model_calls, "steps": steps, "tokens": tokens, "tools": {"add": 2}})
}

const TOOL_NAME_MAX_LEN: usize = 64;
const MAX_SPENT_TOOLS: usize = 1024;

fn spent_on_tools(names: impl IntoIterator<Item = String>) -> Value {
    let tools: Map<String, Value> = names.into_iter().map(|name| (name, json!(1))).collect();
    json!({"model_calls": 1, "steps": 1, "tokens": 1, "tools": tools})
}

fn numbered_tools(count: usize, name_len: usize) -> impl Iterator<Item = String> {
    (0..count).map(move |index| format!("{index:0name_len$}"))
}

fn child_result(effect: u64, status: &str, members: Value) -> Value {
    let mut result = json!({"type": "child_result", "effect": effect, "status": status});
    result
        .as_object_mut()
        .unwrap()
        .extend(members.as_object().unwrap().clone());
    result
}

fn completed(effect: u64, output: &str) -> Value {
    child_result(
        effect,
        "completed",
        json!({"output": output, "spent": spent(2, 1, 30)}),
    )
}

fn child_run_effects(ok: &Value) -> Vec<u64> {
    ok["effects"]
        .as_array()
        .unwrap()
        .iter()
        .filter(|effect| effect["type"] == "child_run")
        .map(|effect| effect["seq"].as_u64().unwrap())
        .collect()
}

fn awaiting_child(lead_runtime: Value) -> (Run, Vec<String>) {
    let mut run = Run::new();
    let started = send(&mut run, &lead_and_helper(lead_runtime));
    let called = send(
        &mut run,
        &reply(FIRST_MODEL_CALL, json!([ask_helper("c1")])),
    );
    assert_eq!(child_run_effects(&called), [FIRST_DECISION]);
    let journal = [entry_texts(&started), entry_texts(&called)].concat();
    (run, journal)
}

#[test]
fn child_outcome_maps_to_the_tool_message() {
    let cases = [
        (
            "completed",
            json!({"output": "42", "spent": spent(2, 1, 30)}),
            "42",
        ),
        (
            "stopped",
            json!({"code": "budget_steps", "spent": spent(2, 1, 30)}),
            r#"{"error":"budget_steps"}"#,
        ),
        (
            "refused",
            json!({"code": "tenant_run_cap"}),
            r#"{"error":"tenant_run_cap"}"#,
        ),
        (
            "stopped",
            json!({"code": "closed", "spent": spent(2, 1, 30), "handed_off_to": ["c-0f", "c-1a"]}),
            r#"{"error":"closed"}"#,
        ),
    ];
    for (status, members, tool_message) in cases {
        let (mut run, _) = awaiting_child(json!({}));

        let returned = send(
            &mut run,
            &child_result(FIRST_DECISION, status, members.clone()),
        );

        let mut journaled = members;
        if status != "refused" {
            journaled["spent"] = json!({"model_calls": 2, "steps": 1, "tokens": 30});
        }
        journaled["effect"] = json!(FIRST_DECISION);
        journaled["status"] = json!(status);
        journaled["seq"] = json!(FIRST_DECISION + 1);
        journaled["type"] = json!("child_returned");
        journaled["v"] = json!(2);
        assert_eq!(entries(&returned)[0], journaled, "{status}");
        let event = &returned["events"][0];
        assert_eq!(event["status"], status);
        assert!(event.get("output").is_none(), "{event}");
        assert_eq!(types(&returned), ["child_returned", "model_called"]);
        assert_eq!(tool_messages(&returned), [tool_message], "{status}");
        assert_eq!(returned["result"]["children"][0]["status"], status);
        let (kind, message) = error(&mut run, &completed(FIRST_DECISION, "again"));
        assert_eq!(kind, "unexpected_input", "{message}");
    }
}

#[test]
fn malformed_child_result_is_invalid_input() {
    let spent = spent(1, 1, 1);
    let malformed = [
        child_result(FIRST_DECISION, "completed", json!({"output": "42"})),
        child_result(FIRST_DECISION, "completed", json!({"spent": spent})),
        child_result(
            FIRST_DECISION,
            "completed",
            json!({"output": {"text": "42"}, "spent": spent}),
        ),
        child_result(FIRST_DECISION, "stopped", json!({"spent": spent})),
        child_result(FIRST_DECISION, "stopped", json!({"code": "closed"})),
        child_result(
            FIRST_DECISION,
            "refused",
            json!({"code": "child_conflict", "spent": spent}),
        ),
        child_result(FIRST_DECISION, "suspended", json!({"spent": spent})),
        child_result(FIRST_DECISION, "suspended", json!({"approvals": []})),
        child_result(
            FIRST_DECISION,
            "suspended",
            json!({"approvals": [{"run_id": "c-1"}], "spent": spent}),
        ),
        child_result(FIRST_DECISION, "paused", json!({})),
        child_result(
            FIRST_DECISION,
            "completed",
            json!({"output": "42", "spent": {"model_calls": 1, "steps": 1, "tokens": -1, "tools": {}}}),
        ),
    ];
    for input in malformed {
        let (mut run, _) = awaiting_child(json!({}));

        let (kind, message) = error(&mut run, &input);

        assert_eq!(kind, "invalid_input", "{input}: {message}");
    }
    let (mut run, _) = awaiting_child(json!({}));
    let (kind, message) = error(&mut run, &completed(FIRST_DECISION + 1, "42"));
    assert_eq!(kind, "unexpected_input");
    assert_eq!(message, "effect: 4 is not an outstanding child_run effect");
}

#[test]
fn spent_tools_beyond_the_bounds_are_invalid_input() {
    let too_long = "0".repeat(TOOL_NAME_MAX_LEN + 1);
    let cases = [
        (
            spent_on_tools([too_long.clone()]),
            format!("spent.tools.{too_long}: must be 1 to 64 characters of A-Z a-z 0-9 _ -"),
        ),
        (
            spent_on_tools(["not a tool".to_owned()]),
            "spent.tools.not a tool: must be 1 to 64 characters of A-Z a-z 0-9 _ -".to_owned(),
        ),
        (
            spent_on_tools(numbered_tools(MAX_SPENT_TOOLS + 1, 4)),
            "spent.tools: must hold at most 1024 tools".to_owned(),
        ),
    ];
    let expected: Vec<(String, String)> = cases
        .iter()
        .map(|(_, message)| ("invalid_input".to_owned(), message.clone()))
        .collect();

    let rejections: Vec<(String, String)> = cases
        .iter()
        .map(|(spent, _)| {
            let (mut run, _) = awaiting_child(json!({}));
            let doc = handle(
                &mut run,
                &child_result(
                    FIRST_DECISION,
                    "suspended",
                    json!({"approvals": [], "spent": spent}),
                ),
            );
            let field = |name: &str| doc["error"][name].as_str().unwrap_or("accepted").to_owned();
            (field("kind"), field("message"))
        })
        .collect();

    assert_eq!(rejections, expected);
}

#[test]
fn spent_tools_at_the_bounds_are_accepted_and_left_out_of_the_journal() {
    let longest_name = numbered_tools(1, TOOL_NAME_MAX_LEN);
    let most_tools = numbered_tools(MAX_SPENT_TOOLS, 4);
    for spent in [spent_on_tools(longest_name), spent_on_tools(most_tools)] {
        let (mut run, _) = awaiting_child(json!({}));

        let returned = send(
            &mut run,
            &child_result(
                FIRST_DECISION,
                "completed",
                json!({"output": "42", "spent": spent}),
            ),
        );

        assert_eq!(
            entries(&returned)[0]["spent"],
            json!({"model_calls": 1, "steps": 1, "tokens": 1})
        );
    }
}

#[test]
fn suspended_keeps_effect_outstanding() {
    let (mut run, mut journal) = awaiting_child(json!({}));
    let child = child_run_id(RUN_ID, FIRST_DECISION);
    let approvals = json!([{"run_id": child, "call_id": "x"}]);

    let suspended = send(
        &mut run,
        &child_result(
            FIRST_DECISION,
            "suspended",
            json!({"approvals": approvals, "spent": spent(1, 1, 10)}),
        ),
    );

    assert_eq!(suspended["status"], "suspended");
    assert_eq!(suspended["effects"], json!([]));
    assert_eq!(
        entries(&suspended),
        [json!({
            "approvals": approvals,
            "effect": FIRST_DECISION,
            "seq": FIRST_DECISION + 1,
            "type": "child_suspended",
            "v": 2,
        })]
    );
    let suspended_child = &suspended["result"]["children"][0];
    assert_eq!(suspended_child["status"], "suspended");
    assert_eq!(suspended_child["approvals"], approvals);

    journal.extend(entry_texts(&suspended));
    let resumed = send(&mut Run::new(), &resume(&journal));
    assert_eq!(resumed["status"], "suspended");
    assert_eq!(child_run_effects(&resumed), [FIRST_DECISION]);
    assert_eq!(resumed["result"], suspended["result"]);

    let continued = send(&mut run, &completed(FIRST_DECISION, "42"));

    assert_eq!(types(&continued), ["child_returned", "model_called"]);
    assert_eq!(continued["status"], "running");
    let returned_child = &continued["result"]["children"][0];
    assert_eq!(returned_child["status"], "completed");
    assert_eq!(returned_child["approvals"], json!([]));
}

#[test]
fn admission_caps_at_16() {
    let mut run = Run::new();
    let started = send(&mut run, &lead_and_helper(json!({})));
    let calls: Vec<Value> = (0..17)
        .map(|call| ask_helper(&format!("c{call}")))
        .collect();

    let called = send(&mut run, &reply(FIRST_MODEL_CALL, json!(calls)));

    let first_batch = child_run_effects(&called);
    assert_eq!(first_batch.len(), 16);
    assert_eq!(called["effects"].as_array().unwrap().len(), 16);
    assert_eq!(
        called["effects"][0]["start"]["lineage"]["budget"],
        json!({"model_calls": 3, "steps": 1, "tool_calls_per_tool": 1})
    );

    let returned = send(&mut run, &completed(first_batch[0], "42"));

    assert_eq!(types(&returned), ["child_returned", "child_started"]);
    assert_eq!(effect_types(&returned), ["child_run"]);
    assert_eq!(returned["effects"][0]["call_id"], "c16");
    assert_eq!(
        returned["effects"][0]["start"]["lineage"]["budget"],
        json!({"model_calls": 2, "steps": 8, "tool_calls_per_tool": 5})
    );
    let journal = [
        entry_texts(&started),
        entry_texts(&called),
        entry_texts(&returned),
    ]
    .concat();
    let resumed = send(&mut Run::new(), &resume(&journal));
    assert_eq!(child_run_effects(&resumed).len(), 16);
    assert_eq!(resumed["result"], returned["result"]);
}

#[test]
fn admission_caps_at_the_agents_max_children() {
    let max_children = 3;
    let mut lead = agent("lead", &["helper"], json!({}));
    lead["max_children"] = json!(max_children);
    let mut run = Run::new();
    let started = send(
        &mut run,
        &tree_start(lead, &[agent("helper", &[], json!({}))]),
    );
    let calls: Vec<Value> = (0..=max_children)
        .map(|call| ask_helper(&format!("c{call}")))
        .collect();

    let called = send(&mut run, &reply(FIRST_MODEL_CALL, json!(calls)));
    let first_batch = child_run_effects(&called);
    let returned = send(&mut run, &completed(first_batch[0], "42"));

    assert_eq!(first_batch.len(), max_children);
    assert_eq!(types(&returned), ["child_returned", "child_started"]);
    assert_eq!(
        returned["effects"][0]["call_id"],
        format!("c{max_children}")
    );
    let journal = [entry_texts(&started), entry_texts(&called)].concat();
    let resumed = send(&mut Run::new(), &resume(&journal));
    assert_eq!(child_run_effects(&resumed).len(), max_children);
}

#[test]
fn spent_counts_against_parent() {
    let (mut run, _) = awaiting_child(json!({"budgets": {"model_calls": 10}}));
    let spent_eight = child_result(
        FIRST_DECISION,
        "completed",
        json!({"output": "42", "spent": spent(8, 3, 100)}),
    );
    let tenth_call = send(&mut run, &spent_eight)["effects"][0]["seq"]
        .as_u64()
        .unwrap();

    let stopped = send(&mut run, &reply(tenth_call, json!([ask_helper("c2")])));

    assert_eq!(types(&stopped), ["model_responded", "run_stopped"]);
    assert_eq!(stopped["result"]["reason"], "budget_model_calls");
    assert_eq!(stopped["effects"], json!([]));
}

#[test]
fn child_output_redacted_before_journal() {
    const SECRET: &str = "canary-plain-7f3a9c";
    let cases = [
        (
            "completed",
            json!({"output": format!("key {SECRET}"), "spent": spent(1, 1, 1)}),
        ),
        (
            "stopped",
            json!({"code": format!("failed {SECRET}"), "spent": spent(1, 1, 1)}),
        ),
        ("refused", json!({"code": format!("failed {SECRET}")})),
    ];
    for (status, members) in cases {
        let mut start = lead_and_helper(json!({}));
        start["agent"]["as_tools"][0]["description"] = json!(format!("Ask {SECRET}"));
        start["session"] = json!({"secrets": {"user": {"plain": SECRET}}, "capture_content": true});
        let mut run = Run::new();
        let started = send(&mut run, &start);
        send(
            &mut run,
            &reply(FIRST_MODEL_CALL, json!([ask_helper("c1")])),
        );

        let returned = send(&mut run, &child_result(FIRST_DECISION, status, members));

        assert_eq!(
            request(&started)["tools"][0]["function"]["description"],
            "Ask [REDACTED:plain]"
        );
        assert!(!started.to_string().contains(SECRET), "{started}");
        assert!(
            !returned.to_string().contains(SECRET),
            "{status}: {returned}"
        );
        assert!(
            entry_texts(&returned)[0].contains("[REDACTED:plain]"),
            "{status}: {returned}"
        );
    }
}

#[test]
fn parent_journal_overhead_bounded() {
    const MAX_OVERHEAD_BYTES: usize = 1024;
    let (mut run, journal) = awaiting_child(json!({}));
    let child_started = journal.last().unwrap();

    let thirty_tools = spent_on_tools(numbered_tools(30, 24));

    let returned = send(
        &mut run,
        &child_result(
            FIRST_DECISION,
            "completed",
            json!({"output": "", "spent": thirty_tools}),
        ),
    );

    let child_returned = &entry_texts(&returned)[0];
    assert!(
        child_started.len() + child_returned.len() <= MAX_OVERHEAD_BYTES,
        "{child_started} {child_returned}"
    );
}

fn lead_with_listed_tools(count: usize) -> Value {
    let listed: Vec<Value> = numbered_tools(count, 4)
        .map(|name| json!({"name": name, "description": "Code", "parameters": {"type": "object"}}))
        .collect();
    let mut start = lead_and_helper(json!({}));
    start["agent"]["tools"] = json!(listed);
    start
}

#[test]
fn declared_tools_and_as_tools_together_are_capped() {
    const MAX_DECLARED_TOOLS: usize = 1024;
    const AS_TOOLS: usize = 1;

    let at_cap = handle(
        &mut Run::new(),
        &lead_with_listed_tools(MAX_DECLARED_TOOLS - AS_TOOLS),
    );
    let (kind, message) = error(
        &mut Run::new(),
        &lead_with_listed_tools(MAX_DECLARED_TOOLS - AS_TOOLS + 1),
    );

    assert!(at_cap.get("ok").is_some(), "{at_cap}");
    assert_eq!(kind, "invalid_input");
    assert_eq!(
        message,
        "agent.as_tools: must hold at most 1024 tools together with tools"
    );
}

#[test]
fn blank_child_input_is_rejected_before_a_child_starts() {
    let mut run = Run::new();
    send(&mut run, &lead_and_helper(json!({})));
    let blank = tool_call("c1", "ask_helper", json!({"input": " \n"}));

    let rejected = send(&mut run, &reply(FIRST_MODEL_CALL, json!([blank])));

    assert_eq!(types(&rejected), ["model_responded", "model_called"]);
    assert_eq!(
        tool_messages(&rejected),
        [r#"{"error":"Invalid tool arguments: input must not be blank"}"#]
    );
}

#[test]
fn as_tool_name_of_a_listed_tool_is_rejected() {
    let mut colliding = lead_and_helper(json!({}));
    colliding["agent"]["tools"] = json!([
        {"name": "ask_helper", "description": "Code", "parameters": {"type": "object"}},
    ]);

    let (kind, message) = error(&mut Run::new(), &colliding);

    assert_eq!(kind, "invalid_input");
    assert_eq!(message, "agent.as_tools[0].name: duplicate tool name");
}

#[test]
fn as_tool_call_without_a_grant_is_denied() {
    let mut ungranted = lead_and_helper(json!({}));
    ungranted["agent"]
        .as_object_mut()
        .unwrap()
        .remove("permissions");
    let mut run = Run::new();
    send(&mut run, &ungranted);

    let called = send(
        &mut run,
        &reply(FIRST_MODEL_CALL, json!([ask_helper("c1")])),
    );

    assert_eq!(
        types(&called),
        ["model_responded", "tool_denied", "model_called"]
    );
    assert_eq!(effect_types(&called), ["model_call"]);
    assert!(called["result"].get("children").is_none(), "{called}");
}
