use hawser_agents_core::Run;
use hawser_agents_core::canonical;
use hawser_agents_core::permissions::{Permit, offered, parse_permissions, permit};
use hawser_agents_core::protocol::{McpTool, MemoryOp, Mode, Path, Route, ToolSpec};
use serde_json::{Value, json};

const SERVER: &str = "docs";
const MODEL: &str = "gpt-5.5";
const NOT_PERMITTED_RESULT: &str = r#"{"error":"Tool call not permitted"}"#;
const MAX_RULES: usize = 256;
const REQUIRES_V1: &str = r#"requires "v":1"#;
const FIRST_MODEL_CALL: u64 = 1;
const FIRST_DECISION: u64 = 3;
const MCP_DESCRIPTION_BYTES: usize = 16 * 1024;

fn code_tool(name: &str) -> Value {
    json!({"name": name, "description": "Code", "parameters": {"type": "object"}})
}

fn approval_tool(name: &str) -> Value {
    json!({
        "name": name,
        "description": "Code",
        "parameters": {"type": "object"},
        "requires_approval": true,
    })
}

fn mcp_tool(tool: &str, description: &str) -> Value {
    json!({
        "mcp": {"server": SERVER, "tool": tool},
        "description": description,
        "parameters": {"type": "object"},
    })
}

fn tools() -> Vec<Value> {
    vec![
        code_tool("add"),
        mcp_tool("search", "Find"),
        code_tool("echo"),
        approval_tool("delete"),
    ]
}

fn start_with(tools: Vec<Value>, permissions: Option<Value>, runtime: Value) -> Value {
    let mut start = json!({
        "type": "start",
        "v": 1,
        "run_id": "r1",
        "tenant": "acme",
        "agent": {
            "name": "a",
            "model": MODEL,
            "instructions": "be brief",
            "tools": tools,
            "runtime": runtime,
            "mcp_servers": [SERVER, "wiki"],
        },
        "input": "hi",
    });
    if let Some(permissions) = permissions {
        start["agent"]["permissions"] = permissions;
    }
    start
}

fn start(permissions: Option<Value>) -> Value {
    start_with(tools(), permissions, json!({}))
}

fn without_mcp_servers(mut start: Value) -> Value {
    start["agent"]
        .as_object_mut()
        .unwrap()
        .remove("mcp_servers");
    start
}

fn as_version_0(mut start: Value) -> Value {
    for version_1_key in ["v", "tenant"] {
        start.as_object_mut().unwrap().remove(version_1_key);
    }
    start
}

fn rules(allow: Value, deny: Value) -> Option<Value> {
    Some(json!({"allow": allow, "deny": deny}))
}

fn handle(run: &mut Run, input: &Value) -> (String, Value) {
    let doc = run.handle_json(&serde_json::to_vec(input).unwrap());
    let parsed = serde_json::from_str(&doc).unwrap();
    (doc, parsed)
}

fn send(run: &mut Run, input: &Value) -> Value {
    let (doc, parsed) = handle(run, input);
    parsed
        .get("ok")
        .unwrap_or_else(|| panic!("input rejected: {doc}"))
        .clone()
}

fn error(run: &mut Run, input: &Value) -> (String, String) {
    let (doc, parsed) = handle(run, input);
    let error = &parsed["error"];
    let kind = error["kind"]
        .as_str()
        .unwrap_or_else(|| panic!("input accepted: {doc}"));
    (
        kind.to_owned(),
        error["message"].as_str().unwrap().to_owned(),
    )
}

fn start_error(input: &Value) -> String {
    let (kind, message) = error(&mut Run::new(), input);
    assert_eq!(kind, "invalid_input", "{message}");
    message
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

fn request_text(ok: &Value) -> String {
    let effect = ok["effects"]
        .as_array()
        .unwrap()
        .iter()
        .find(|effect| effect["type"] == "model_call")
        .unwrap_or_else(|| panic!("no model call: {ok}"));
    effect["request"].as_str().unwrap().to_owned()
}

fn request(ok: &Value) -> Value {
    serde_json::from_str(&request_text(ok)).unwrap()
}

fn offered_names(ok: &Value) -> Vec<String> {
    let request = request(ok);
    let Some(tools) = request.get("tools") else {
        return Vec::new();
    };
    tools
        .as_array()
        .unwrap()
        .iter()
        .map(|tool| tool["function"]["name"].as_str().unwrap().to_owned())
        .collect()
}

fn last_tool_message(ok: &Value) -> String {
    let messages = request(ok)["messages"].as_array().unwrap().clone();
    let last = messages.last().unwrap();
    assert_eq!(last["role"], "tool", "{ok}");
    last["content"].as_str().unwrap().to_owned()
}

fn tool_call(id: &str, tool: &str, arguments: Value) -> Value {
    json!({"type": "tool_call", "id": id, "name": tool, "arguments": arguments})
}

fn reply(effect: u64, content: Value) -> Value {
    json!({"type": "model_result", "effect": effect, "response": {"content": content}})
}

fn answer(effect: u64) -> Value {
    reply(effect, json!([{"type": "text", "text": "done"}]))
}

fn call_once(start: Value, tool: &str, arguments: Value) -> Value {
    let mut run = Run::new();
    send(&mut run, &start);
    send(
        &mut run,
        &reply(FIRST_MODEL_CALL, json!([tool_call("c1", tool, arguments)])),
    )
}

fn denied(call_id: &str, seq: u64, tool: &str, rule: Option<&str>) -> Value {
    let mut entry = json!({"call_id": call_id, "seq": seq, "tool": tool, "type": "tool_denied"});
    if let Some(rule) = rule {
        entry["rule"] = json!(rule);
    }
    entry
}

fn journaled(mut event: Value) -> Value {
    event["v"] = json!(1);
    event
}

fn assert_granted(ok: &Value, tool: &str) {
    assert_eq!(types(ok), ["model_responded", "tool_called"], "{ok}");
    assert_eq!(effect_types(ok), ["tool_call"], "{ok}");
    assert_eq!(ok["effects"][0]["tool"], tool, "{ok}");
}

fn assert_denied(ok: &Value, tool: &str, rule: Option<&str>) {
    let decision = denied("c1", FIRST_DECISION, tool, rule);
    assert_eq!(
        types(ok),
        ["model_responded", "tool_denied", "model_called"],
        "{ok}"
    );
    assert_eq!(entries(ok)[1], journaled(decision.clone()), "{ok}");
    assert_eq!(ok["events"][1], decision, "{ok}");
    assert_eq!(effect_types(ok), ["model_call"], "{ok}");
    assert_eq!(last_tool_message(ok), NOT_PERMITTED_RESULT, "{ok}");
    assert_eq!(ok["status"], "running", "{ok}");
}

#[test]
fn allow_exact_tool() {
    let permissions = || rules(json!([{"tool": "add"}]), json!([]));

    let granted = call_once(start(permissions()), "add", json!({}));
    assert_granted(&granted, "add");

    let other_tool = call_once(start(permissions()), "echo", json!({}));
    assert_denied(&other_tool, "echo", None);
}

#[test]
fn allow_server_wildcard() {
    let granted = call_once(
        start(rules(json!([{"tool": "docs/*"}]), json!([]))),
        "docs__search",
        json!({}),
    );
    assert_granted(&granted, "docs__search");

    let code_tool_outside_server = call_once(
        start(rules(json!([{"tool": "docs/*"}]), json!([]))),
        "add",
        json!({}),
    );
    assert_denied(&code_tool_outside_server, "add", None);

    let other_server = call_once(
        start(rules(json!([{"tool": "wiki/*"}]), json!([]))),
        "docs__search",
        json!({}),
    );
    assert_denied(&other_server, "docs__search", None);

    let denied_server = call_once(
        start(rules(
            json!([{"tool": "docs__search"}]),
            json!([{"tool": "docs/*"}]),
        )),
        "docs__search",
        json!({}),
    );
    assert_denied(&denied_server, "docs__search", Some("deny[0]"));
}

#[test]
fn args_constraint_allows_and_denies() {
    let only = |value: u64| json!({"properties": {"a": {"enum": [value]}}, "required": ["a"]});
    let allow_one = || rules(json!([{"tool": "add", "args": only(1)}]), json!([]));
    let deny_two = || {
        rules(
            json!([{"tool": "add"}]),
            json!([{"tool": "add", "args": only(2)}]),
        )
    };

    assert_granted(
        &call_once(start(allow_one()), "add", json!({"a": 1})),
        "add",
    );
    assert_denied(
        &call_once(start(allow_one()), "add", json!({"a": 2})),
        "add",
        None,
    );
    assert_denied(
        &call_once(start(deny_two()), "add", json!({"a": 2})),
        "add",
        Some("deny[0]"),
    );
    assert_granted(&call_once(start(deny_two()), "add", json!({"a": 1})), "add");
}

#[test]
fn deny_beats_allow() {
    let permissions = rules(
        json!([{"tool": "add"}]),
        json!([{"tool": "echo"}, {"tool": "add"}]),
    );

    let ok = call_once(start(permissions), "add", json!({}));

    assert_denied(&ok, "add", Some("deny[1]"));
    assert_eq!(
        entry_texts(&ok)[1],
        r#"{"call_id":"c1","rule":"deny[1]","seq":3,"tool":"add","type":"tool_denied","v":1}"#
    );
}

#[test]
fn absent_permissions_code_tool_granted_mcp_denied() {
    assert_granted(&call_once(start(None), "add", json!({})), "add");

    let mcp_call = call_once(start(None), "docs__search", json!({}));
    assert_denied(&mcp_call, "docs__search", None);
}

#[test]
fn ungranted_with_requires_approval_denied_no_pause() {
    let ungranted = call_once(
        start(rules(json!([{"tool": "add"}]), json!([]))),
        "delete",
        json!({}),
    );
    assert_denied(&ungranted, "delete", None);

    let granted = call_once(
        start(rules(json!([{"tool": "delete"}]), json!([]))),
        "delete",
        json!({}),
    );
    assert_eq!(types(&granted), ["model_responded", "approval_requested"]);
    assert_eq!(effect_types(&granted), ["approval_request"]);
    assert_eq!(granted["status"], "suspended");
}

#[test]
fn offered_per_case() {
    let constrained = json!({"properties": {"a": {"enum": [2]}}, "required": ["a"]});
    let cases: [(&str, Option<Value>, &[&str]); 6] = [
        ("absent grants code tools", None, &["add", "echo", "delete"]),
        (
            "allow subset in agent order",
            rules(json!([{"tool": "echo"}, {"tool": "add"}]), json!([])),
            &["add", "echo"],
        ),
        (
            "server wildcard",
            rules(json!([{"tool": "docs/*"}]), json!([])),
            &["docs__search"],
        ),
        (
            "arg-less deny shadows",
            rules(
                json!([{"tool": "docs/*"}, {"tool": "add"}]),
                json!([{"tool": "add"}]),
            ),
            &["docs__search"],
        ),
        (
            "args deny keeps the offer",
            rules(
                json!([{"tool": "add"}]),
                json!([{"tool": "add", "args": constrained}]),
            ),
            &["add"],
        ),
        ("nothing allowed", rules(json!([]), json!([])), &[]),
    ];

    for (case, permissions, expected) in cases {
        let started = send(&mut Run::new(), &start(permissions));

        assert_eq!(offered_names(&started), expected, "{case}");
    }
}

#[test]
fn hidden_tool_call_denied() {
    let mut strict_search = mcp_tool("search", "Find");
    strict_search["parameters"] = json!({
        "type": "object",
        "properties": {"q": {"type": "string"}},
        "required": ["q"],
    });
    let begin = || {
        start_with(
            vec![code_tool("add"), strict_search.clone()],
            rules(json!([{"tool": "add"}]), json!([])),
            json!({}),
        )
    };
    let started = send(&mut Run::new(), &begin());
    assert_eq!(offered_names(&started), ["add"]);
    assert!(!request_text(&started).contains("docs__search"));

    let schema_violating_call = call_once(begin(), "docs__search", json!({"q": 5}));

    assert_denied(&schema_violating_call, "docs__search", None);
}

#[test]
fn deny_target_missing_fails_start() {
    let renamed_tools = vec![code_tool("add"), mcp_tool("find", "Find")];
    let cases = [
        (
            "unknown tool",
            start(rules(json!([]), json!([{"tool": "nope"}]))),
            "agent.permissions.deny[0].tool: must name a tool of the agent",
        ),
        (
            "unknown server",
            start(rules(
                json!([]),
                json!([{"tool": "add"}, {"tool": "intranet/*"}]),
            )),
            "agent.permissions.deny[1].tool: must name an agent.mcp_servers entry",
        ),
        (
            "renamed tool",
            start_with(
                renamed_tools,
                rules(json!([]), json!([{"tool": "docs__search"}])),
                json!({}),
            ),
            "agent.permissions.deny[0].tool: must name a tool of the agent",
        ),
    ];
    for (case, input, expected) in cases {
        assert_eq!(start_error(&input), expected, "{case}");
    }

    let allow_naming_nothing = rules(json!([{"tool": "nope"}, {"tool": "intranet/*"}]), json!([]));
    let started = send(&mut Run::new(), &start(allow_naming_nothing.clone()));
    assert_eq!(offered_names(&started), Vec::<String>::new());
    assert_denied(
        &call_once(start(allow_naming_nothing), "add", json!({})),
        "add",
        None,
    );
}

#[test]
fn denied_not_in_tool_cap_but_counts_step() {
    let mut run = Run::new();
    send(
        &mut run,
        &start_with(
            tools(),
            rules(json!([{"tool": "add"}]), json!([])),
            json!({"budgets": {"tool_calls_per_tool": 1, "steps": 1}}),
        ),
    );

    let ok = send(
        &mut run,
        &reply(
            FIRST_MODEL_CALL,
            json!([
                tool_call("c1", "echo", json!({})),
                tool_call("c2", "echo", json!({})),
            ]),
        ),
    );

    assert_eq!(
        entries(&ok)[1..],
        [
            journaled(denied("c1", 3, "echo", None)),
            journaled(denied("c2", 4, "echo", None)),
            json!({"reason": "budget_steps", "seq": 5, "type": "run_stopped", "v": 1}),
        ]
    );
    assert!(effect_types(&ok).is_empty(), "{ok}");
}

fn governed_run() -> Vec<Value> {
    vec![
        start(rules(
            json!([{"tool": "add"}, {"tool": "echo"}]),
            json!([{"tool": "echo"}]),
        )),
        reply(
            FIRST_MODEL_CALL,
            json!([
                tool_call("c1", "echo", json!({})),
                tool_call("c2", "add", json!({})),
            ]),
        ),
        json!({"type": "tool_result", "effect": 4, "output": "3"}),
        answer(6),
    ]
}

fn record(inputs: &[Value]) -> (Vec<String>, Vec<usize>) {
    let mut run = Run::new();
    let mut journal = Vec::new();
    let mut input_seqs = Vec::new();
    for input in inputs {
        input_seqs.push(journal.len());
        journal.extend(entry_texts(&send(&mut run, input)));
    }
    (journal, input_seqs)
}

fn resume(journal: &[String]) -> Value {
    json!({"type": "resume", "v": 1, "journal": journal})
}

#[test]
fn replay_and_resume_use_journaled_grants() {
    let inputs = governed_run();
    let (original, input_seqs) = record(&inputs);
    let recorded_types: Vec<Value> = original
        .iter()
        .map(|entry| serde_json::from_str::<Value>(entry).unwrap()["type"].clone())
        .collect();
    assert_eq!(
        recorded_types,
        [
            "run_started",
            "model_called",
            "model_responded",
            "tool_denied",
            "tool_called",
            "tool_returned",
            "model_called",
            "model_responded",
            "run_completed",
        ]
    );

    for cut in 1..=original.len() {
        let mut run = Run::new();
        let mut journal = original[..cut].to_vec();

        journal.extend(entry_texts(&send(&mut run, &resume(&journal))));
        for (input, &seq) in inputs.iter().zip(&input_seqs) {
            if seq >= cut {
                journal.extend(entry_texts(&send(&mut run, input)));
            }
        }

        assert_eq!(journal, original, "cut after {cut} entries");
    }

    let mut regranted = original.clone();
    regranted[0] = regranted[0].replace(r#""deny":[{"tool":"echo"}]"#, r#""deny":[]"#);
    assert_ne!(regranted[0], original[0]);
    let (kind, message) = error(&mut Run::new(), &resume(&regranted));
    assert_eq!(kind, "non_determinism", "{message}");
    assert!(message.starts_with("journal[3]: "), "{message}");
}

#[test]
fn no_permissions_no_mcp_keeps_version_0_request_bytes() {
    let agent_tools = vec![code_tool("add"), approval_tool("delete")];
    let version_1 = without_mcp_servers(start_with(agent_tools, None, json!({})));
    let version_0 = as_version_0(version_1.clone());

    let version_1_started = send(&mut Run::new(), &version_1);
    let version_0_started = send(&mut Run::new(), &version_0);

    assert_eq!(
        request_text(&version_1_started),
        request_text(&version_0_started)
    );
    assert_eq!(offered_names(&version_1_started), ["add", "delete"]);
}

#[test]
fn hidden_tools_cost_no_window() {
    let description = "d".repeat(MCP_DESCRIPTION_BYTES);
    let agent_tools = vec![
        code_tool("add"),
        mcp_tool("search", &description),
        mcp_tool("fetch", &description),
    ];
    let small_window = json!({
        "models": {MODEL: {"context_window": 2000, "max_output_tokens": 1}},
        "trim_margin_pct": 0,
    });
    let mut run = Run::new();

    let started = send(&mut run, &start_with(agent_tools, None, small_window));

    assert_eq!(
        types(&started),
        ["run_started", "model_called"],
        "{started}"
    );
    assert_eq!(offered_names(&started), ["add"]);
    let completed = send(&mut run, &answer(FIRST_MODEL_CALL));
    assert_eq!(completed["status"], "completed");
}

fn rule_list_of(count: usize) -> Value {
    Value::Array(vec![json!({"tool": "add"}); count])
}

#[test]
fn rule_limits() {
    let at_limit = start(rules(rule_list_of(MAX_RULES), json!([])));
    send(&mut Run::new(), &at_limit);

    let cases = [
        (
            rules(rule_list_of(MAX_RULES + 1), json!([])),
            "agent.permissions.allow: must hold at most 256 rules",
        ),
        (
            rules(json!([]), rule_list_of(MAX_RULES + 1)),
            "agent.permissions.deny: must hold at most 256 rules",
        ),
        (Some(json!([])), "agent.permissions: must be an object"),
        (
            Some(json!({"allow": []})),
            "agent.permissions.deny: is required",
        ),
        (
            Some(json!({"deny": []})),
            "agent.permissions.allow: is required",
        ),
        (
            Some(json!({"allow": [], "deny": [], "ask": []})),
            "agent.permissions.ask: unknown field",
        ),
        (
            rules(json!({}), json!([])),
            "agent.permissions.allow: must be an array",
        ),
        (
            rules(json!([{"tool": "add"}, {"tool": 1}]), json!([])),
            "agent.permissions.allow[1].tool: must be a string",
        ),
        (
            rules(json!([{"tool": "add", "arguments": {}}]), json!([])),
            "agent.permissions.allow[0].arguments: unknown field",
        ),
        (
            rules(json!([{"tool": "has space"}]), json!([])),
            "agent.permissions.allow[0].tool: must be a tool name or {server}/*",
        ),
        (
            rules(json!([{"tool": "/*"}]), json!([])),
            "agent.permissions.allow[0].tool: must be a tool name or {server}/*",
        ),
        (
            rules(json!([{"tool": "docs/search"}]), json!([])),
            "agent.permissions.allow[0].tool: must be a tool name or {server}/*",
        ),
        (
            rules(json!([{"tool": "*"}]), json!([])),
            "agent.permissions.allow[0].tool: must be a tool name or {server}/*",
        ),
        (
            rules(json!([]), json!([{"tool": "add", "args": {"minimum": 1}}])),
            "agent.permissions.deny[0].args.minimum: unsupported schema keyword",
        ),
        (
            rules(json!([{"tool": "add", "args": true}]), json!([])),
            "agent.permissions.allow[0].args: must be an object",
        ),
    ];
    for (permissions, expected) in cases {
        assert_eq!(start_error(&start(permissions)), expected);
    }

    let version_0 = as_version_0(without_mcp_servers(start_with(
        vec![code_tool("add")],
        rules(json!([{"tool": "add"}]), json!([])),
        json!({}),
    )));
    assert_eq!(
        start_error(&version_0),
        format!("agent.permissions: {REQUIRES_V1}")
    );
}

fn spec(name: &str, route: Route) -> ToolSpec {
    ToolSpec {
        name: name.to_owned(),
        description: "Spec".to_owned(),
        parameters: canonical::encode(&json!({"type": "object"})),
        requires_approval: false,
        at_most_once: false,
        route,
        redact: Vec::new(),
    }
}

fn child(agent: &str, mode: Mode) -> Route {
    Route::Child {
        agent: agent.to_owned(),
        mode,
    }
}

#[test]
fn absent_per_route() {
    let arguments = json!({});
    let mcp = Route::Mcp(McpTool {
        server: SERVER.to_owned(),
        tool: "search".to_owned(),
    });
    let not_host = [
        spec("docs__search", mcp),
        spec("researcher", child("researcher", Mode::Tool)),
        spec("handoff__billing", child("billing", Mode::Handoff)),
        spec(
            "memory_write",
            Route::Memory {
                op: MemoryOp::Write,
            },
        ),
    ];

    let host = spec("add", Route::Host);
    assert_eq!(permit(None, &host, &arguments), Permit::Granted);
    assert!(offered(None, &host));
    for tool in &not_host {
        assert_eq!(
            permit(None, tool, &arguments),
            Permit::Denied { rule: None },
            "{tool:?}"
        );
        assert!(!offered(None, tool), "{tool:?}");
    }
}

#[test]
fn server_wildcard_never_names_child_or_memory() {
    let arguments = json!({});
    let server = "x";
    let permissions = parse_permissions(
        &json!({"allow": [{"tool": format!("{server}/*")}], "deny": []}),
        &Path::Root,
    )
    .unwrap();
    let named_after_server = [
        spec(server, child(server, Mode::Tool)),
        spec(server, child(server, Mode::Step)),
        spec(
            server,
            Route::Memory {
                op: MemoryOp::Search,
            },
        ),
    ];

    for tool in &named_after_server {
        assert_eq!(
            permit(Some(&permissions), tool, &arguments),
            Permit::Denied { rule: None },
            "{tool:?}"
        );
        assert!(!offered(Some(&permissions), tool), "{tool:?}");
    }
}
