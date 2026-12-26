use std::collections::BTreeMap;

use hawser_agents_core::call_json;
use hawser_agents_core::canonical::{self, Canonical};
use hawser_agents_core::protocol::{
    Agent, AgentStart, Approval, CoreError, ErrorKind, Input, ModelResult, Part, Route, Session,
    Start, StartBody, ToolOutcome, ToolResult, ToolSpec, parse_input,
};
use hawser_agents_core::tree::TreeCaps;
use serde_json::{Value, json};

fn agent_start(input: Input) -> AgentStart {
    match input {
        Input::Start(start) => match start.body {
            StartBody::Agent(body) => *body,
            StartBody::Workflow(_) => panic!("expected an agent start"),
        },
        other => panic!("expected a start input, got {other:?}"),
    }
}

fn start_doc() -> Value {
    json!({
        "type": "start",
        "run_id": "run-1",
        "agent": {
            "name": "helper",
            "model": "model-a",
            "instructions": "Be brief.",
            "tools": [{
                "name": "lookup",
                "description": "Looks things up",
                "parameters": {"type": "object"},
            }],
        },
        "input": "hello",
    })
}

fn bytes(doc: &Value) -> Vec<u8> {
    serde_json::to_vec(doc).unwrap()
}

fn error_of(input: &[u8]) -> CoreError {
    parse_input(input).expect_err("input must be rejected")
}

#[test]
fn rejects_unparseable_as_invalid_json() {
    let cases: [&[u8]; 4] = [b"{", b"nul", &[0xff], b"\"\xff\""];

    for input in cases {
        assert_eq!(
            error_of(input).kind,
            ErrorKind::InvalidJson,
            "input {input:?}"
        );
    }
}

#[test]
fn nesting_boundary() {
    let containers_above_parameters = 4;
    let start_with_depth = |depth: usize| {
        let arrays = depth - containers_above_parameters - 1;
        let parameters = format!(r#"{{"a":{}{}}}"#, "[".repeat(arrays), "]".repeat(arrays));
        format!(
            r#"{{"type":"start","run_id":"r","input":"","agent":{{"name":"n","model":"m","instructions":"","tools":[{{"name":"t","description":"d","parameters":{parameters}}}]}}}}"#
        )
    };

    assert!(parse_input(start_with_depth(127).as_bytes()).is_ok());
    assert_eq!(
        error_of(start_with_depth(128).as_bytes()).kind,
        ErrorKind::InvalidJson
    );
}

#[test]
fn truncated_inputs_never_panic() {
    let document = bytes(&start_doc());

    assert!(parse_input(&document).is_ok());
    for length in 0..document.len() {
        assert_eq!(
            error_of(&document[..length]).kind,
            ErrorKind::InvalidJson,
            "prefix of {length} bytes"
        );
    }
}

fn parsed(doc: &Value) -> Input {
    parse_input(&bytes(doc)).expect("input must be accepted")
}

fn canonical_text(text: &str) -> Canonical {
    canonical::encode(&serde_json::from_str(text).unwrap())
}

#[test]
fn accepts_every_v0_input() {
    let start = json!({
        "type": "start",
        "run_id": "run-1",
        "agent": {
            "name": "helper",
            "model": "model-a",
            "instructions": "",
            "tools": [
                {"name": "lookup", "description": "Looks up", "parameters": {}, "requires_approval": false},
                {"name": "pay", "description": "Pays", "parameters": {}, "requires_approval": true},
                {"name": "echo", "description": "Echoes", "parameters": {}},
            ],
        },
        "input": "hello",
    });
    let expected_agent_start = AgentStart {
        agent: Agent {
            name: "helper".to_owned(),
            model: "model-a".to_owned(),
            instructions: String::new(),
            tools: vec![
                ToolSpec {
                    name: "lookup".to_owned(),
                    description: "Looks up".to_owned(),
                    parameters: canonical_text("{}"),
                    requires_approval: false,
                    at_most_once: false,
                    route: Route::Host,
                    redact: Vec::new(),
                },
                ToolSpec {
                    name: "pay".to_owned(),
                    description: "Pays".to_owned(),
                    parameters: canonical_text("{}"),
                    requires_approval: true,
                    at_most_once: false,
                    route: Route::Host,
                    redact: Vec::new(),
                },
                ToolSpec {
                    name: "echo".to_owned(),
                    description: "Echoes".to_owned(),
                    parameters: canonical_text("{}"),
                    requires_approval: false,
                    at_most_once: false,
                    route: Route::Host,
                    redact: Vec::new(),
                },
            ],
            mcp_servers: Vec::new(),
            permissions: None,
            as_tools: Vec::new(),
            handoffs: Vec::new(),
            memory: None,
            caps: TreeCaps::FIXED,
        },
        agent_json: canonical_text(
            r#"{"instructions":"","model":"model-a","name":"helper","tools":[{"description":"Looks up","name":"lookup","parameters":{},"requires_approval":false},{"description":"Pays","name":"pay","parameters":{},"requires_approval":true},{"description":"Echoes","name":"echo","parameters":{}}]}"#,
        ),
        lineage: None,
        input: "hello".to_owned(),
        seed: None,
        runtime: None,
    };
    let expected_start = Input::Start(Box::new(Start {
        version: 0,
        run_id: "run-1".to_owned(),
        tenant: None,
        body: StartBody::Agent(Box::new(expected_agent_start)),
        agents: BTreeMap::new(),
        agents_json: None,
        agent_budgets: BTreeMap::new(),
        memory_namespace: None,
        session: Session::default(),
    }));
    let start_without_tools = json!({
        "type": "start",
        "run_id": "r",
        "agent": {"name": "n", "model": "m", "instructions": "i", "tools": []},
        "input": "",
    });
    let model_result = json!({
        "type": "model_result",
        "effect": 1,
        "response": {"content": [
            {"type": "text", "text": "Let me check."},
            {"type": "tool_call", "id": "c1", "name": "lookup", "arguments": "x"},
            {"type": "tool_call", "id": "c2", "name": "lookup", "arguments": [1]},
            {"type": "tool_call", "id": "c3", "name": "lookup", "arguments": null},
        ]},
    });

    assert_eq!(parsed(&start), expected_start);
    assert!(
        agent_start(parsed(&start_without_tools))
            .agent
            .tools
            .is_empty()
    );
    assert_eq!(
        parsed(&json!({"type": "model_result", "effect": 1, "response": {"content": []}})),
        Input::ModelResult(ModelResult {
            effect: 1,
            content_json: canonical_text("[]"),
            parts: vec![],
        })
    );
    assert_eq!(
        parsed(&model_result),
        Input::ModelResult(ModelResult {
            effect: 1,
            content_json: canonical_text(
                r#"[{"text":"Let me check.","type":"text"},{"arguments":"x","id":"c1","name":"lookup","type":"tool_call"},{"arguments":[1],"id":"c2","name":"lookup","type":"tool_call"},{"arguments":null,"id":"c3","name":"lookup","type":"tool_call"}]"#,
            ),
            parts: vec![
                Part::Text {
                    text: "Let me check.".to_owned()
                },
                Part::ToolCall {
                    id: "c1".to_owned(),
                    name: "lookup".to_owned(),
                    arguments: canonical_text(r#""x""#)
                },
                Part::ToolCall {
                    id: "c2".to_owned(),
                    name: "lookup".to_owned(),
                    arguments: canonical_text("[1]")
                },
                Part::ToolCall {
                    id: "c3".to_owned(),
                    name: "lookup".to_owned(),
                    arguments: canonical_text("null")
                },
            ],
        })
    );
    assert_eq!(
        parsed(&json!({"type": "tool_result", "effect": 2, "output": {"rows": 3}})),
        Input::ToolResult(ToolResult {
            effect: 2,
            outcome: ToolOutcome::Output(canonical_text(r#"{"rows":3}"#))
        })
    );
    assert_eq!(
        parsed(&json!({"type": "tool_result", "effect": 2, "error": {"message": "timed out"}})),
        Input::ToolResult(ToolResult {
            effect: 2,
            outcome: ToolOutcome::Error {
                message: "timed out".to_owned()
            }
        })
    );
    assert_eq!(
        parsed(
            &json!({"type": "approval", "effect": 3, "approved": false, "reason": "too costly"})
        ),
        Input::Approval(Approval {
            effect: 3,
            approved: false,
            reason: Some("too costly".to_owned()),
            actor: None
        })
    );
    assert_eq!(
        parsed(&json!({"type": "approval", "effect": 3, "approved": true})),
        Input::Approval(Approval {
            effect: 3,
            approved: true,
            reason: None,
            actor: None
        })
    );
}

#[test]
fn normalizes_free_form_payloads_at_parse() {
    let payload = json!({"b": 1.0, "a": 2});
    let normalized = r#"{"a":2,"b":1}"#;
    let mut start = start_doc();
    start["agent"]["tools"][0]["parameters"] = payload.clone();
    let model_result = json!({
        "type": "model_result",
        "effect": 1,
        "response": {"content": [{"type": "tool_call", "id": "c1", "name": "lookup", "arguments": payload}]},
    });
    let tool_result = json!({"type": "tool_result", "effect": 2, "output": payload});

    let start = agent_start(parsed(&start));
    assert_eq!(start.agent.tools[0].parameters.as_str(), normalized);
    assert!(
        start
            .agent_json
            .as_str()
            .contains(&format!(r#""parameters":{normalized}"#))
    );
    let Input::ModelResult(result) = parsed(&model_result) else {
        panic!("expected model_result")
    };
    assert!(
        matches!(&result.parts[0], Part::ToolCall { arguments, .. } if arguments.as_str() == normalized)
    );
    assert!(
        result
            .content_json
            .as_str()
            .contains(&format!(r#""arguments":{normalized}"#))
    );
    let Input::ToolResult(ToolResult {
        outcome: ToolOutcome::Output(output),
        ..
    }) = parsed(&tool_result)
    else {
        panic!("expected tool_result output")
    };
    assert_eq!(output.as_str(), normalized);
}

fn assert_invalid_input(cases: &[(Value, &str)]) {
    for (doc, field) in cases {
        let error = error_of(&bytes(doc));

        assert_eq!(error.kind, ErrorKind::InvalidInput, "doc {doc}");
        assert!(
            error.message.contains(field),
            "message {:?} must name {field}",
            error.message
        );
    }
}

fn with_tools(tools: Value) -> Value {
    let mut doc = start_doc();
    doc["agent"]["tools"] = tools;
    doc
}

fn tool(name: &str) -> Value {
    json!({"name": name, "description": "d", "parameters": {}})
}

fn with_parts(parts: Value) -> Value {
    json!({"type": "model_result", "effect": 1, "response": {"content": parts}})
}

#[test]
fn rejects_shape_errors_as_invalid_input() {
    let mut unknown_field = start_doc();
    unknown_field["extra"] = json!(1);
    let mut unknown_agent_field = start_doc();
    unknown_agent_field["agent"]["temperature"] = json!(1);
    let mut missing_field = start_doc();
    missing_field.as_object_mut().unwrap().remove("run_id");

    assert_invalid_input(&[
        (json!({"type": "stop"}), "type"),
        (
            json!({"type": "resume", "journal": ["{}", 1]}),
            "journal[1]",
        ),
        (json!([]), "document"),
        (unknown_field, "extra"),
        (unknown_agent_field, "agent.temperature"),
        (missing_field, "run_id"),
        (
            json!({"type": "approval", "effect": "1", "approved": true}),
            "effect",
        ),
        (
            json!({"type": "approval", "effect": -1, "approved": true}),
            "effect",
        ),
        (
            json!({"type": "approval", "effect": 1, "approved": true, "note": "x"}),
            "note",
        ),
        (
            with_parts(json!([{"type": "image", "url": "u"}])),
            "response.content[0].type",
        ),
        (
            with_parts(json!([{"type": "text", "text": "t", "cache": true}])),
            "response.content[0].cache",
        ),
        (
            json!({"type": "model_result", "effect": 1, "response": {"content": [], "finish_reason": "stop"}}),
            "response.finish_reason",
        ),
        (
            json!({"type": "tool_result", "effect": 1, "output": 1, "error": {"message": "m"}}),
            "output, error",
        ),
        (json!({"type": "tool_result", "effect": 1}), "output, error"),
        (
            json!({"type": "tool_result", "effect": 1, "error": {"message": "m", "code": 7}}),
            "error.code",
        ),
        (
            with_tools(json!([{"name": "t", "description": "d"}])),
            "agent.tools[0].parameters",
        ),
    ]);
}

#[test]
fn rejects_rule_violations_as_invalid_input() {
    let with_run_id = |run_id: &str| {
        let mut doc = start_doc();
        doc["run_id"] = json!(run_id);
        doc
    };
    let with_agent_field = |field: &str, value: &str| {
        let mut doc = start_doc();
        doc["agent"][field] = json!(value);
        doc
    };
    let tool_with_parameters = |parameters: Value| {
        with_tools(json!([{"name": "t", "description": "d", "parameters": parameters}]))
    };

    assert_invalid_input(&[
        (with_run_id(""), "run_id"),
        (with_run_id(&"r".repeat(129)), "run_id"),
        (with_run_id("a b"), "run_id"),
        (with_agent_field("name", ""), "agent.name"),
        (with_agent_field("model", ""), "agent.model"),
        (
            with_tools(json!([tool(&"t".repeat(65))])),
            "agent.tools[0].name",
        ),
        (with_tools(json!([tool("a.b")])), "agent.tools[0].name"),
        (
            with_tools(json!([tool("a"), tool("b"), tool("a")])),
            "agent.tools[2].name",
        ),
        (tool_with_parameters(json!([])), "agent.tools[0].parameters"),
        (
            with_parts(json!([{"type": "tool_call", "id": "", "name": "t", "arguments": {}}])),
            "response.content[0].id",
        ),
        (
            with_parts(json!([
                {"type": "tool_call", "id": "c1", "name": "t", "arguments": {}},
                {"type": "text", "text": "between"},
                {"type": "tool_call", "id": "c1", "name": "t", "arguments": {}},
            ])),
            "response.content[2].id",
        ),
    ]);

    let longest_run_id = "Az09._:-".repeat(16);
    let longest_tool_name = "Az09_-".repeat(10) + "abcd";
    assert!(parse_input(&bytes(&with_run_id(&longest_run_id))).is_ok());
    assert!(parse_input(&bytes(&with_tools(json!([tool(&longest_tool_name)])))).is_ok());
}

fn v1_start_with(code_tool: Value, mcp_tool: Value) -> Value {
    let mut doc = with_tools(json!([code_tool, mcp_tool]));
    doc["v"] = json!(1);
    doc["tenant"] = json!("acme");
    doc["agent"]["model"] = json!("gpt-5.5");
    doc["agent"]["runtime"] = json!({});
    doc["agent"]["mcp_servers"] = json!(["docs"]);
    doc
}

fn mcp_tool() -> Value {
    json!({
        "mcp": {"server": "docs", "tool": "search"},
        "description": "d",
        "parameters": {"type": "object"},
    })
}

fn at_most_once(mut tool: Value, member: Value) -> Value {
    tool["at_most_once"] = member;
    tool
}

#[test]
fn at_most_once_member_is_a_v1_boolean() {
    let not_a_boolean = [json!("yes"), json!(1), Value::Null];
    for member in not_a_boolean {
        let code = v1_start_with(at_most_once(tool("pay"), member.clone()), mcp_tool());
        let mcp = v1_start_with(tool("pay"), at_most_once(mcp_tool(), member.clone()));

        assert_eq!(
            error_of(&bytes(&code)).message,
            "agent.tools[0].at_most_once: must be a boolean",
            "{member}"
        );
        assert_eq!(
            error_of(&bytes(&mcp)).message,
            "agent.tools[1].at_most_once: must be a boolean",
            "{member}"
        );
    }

    let v0 = with_tools(json!([at_most_once(tool("pay"), json!(true))]));
    assert_eq!(
        error_of(&bytes(&v0)).message,
        r#"agent.tools[0].at_most_once: requires "v":1"#
    );

    let accepted = |doc: &Value| -> Vec<bool> {
        agent_start(parsed(doc))
            .agent
            .tools
            .iter()
            .map(|tool| tool.at_most_once)
            .collect()
    };
    for member in [true, false] {
        let doc = v1_start_with(
            at_most_once(tool("pay"), json!(member)),
            at_most_once(mcp_tool(), json!(member)),
        );
        assert_eq!(accepted(&doc), [member, member]);
    }
    assert_eq!(
        accepted(&v1_start_with(tool("pay"), mcp_tool())),
        [false, false]
    );
}

#[test]
fn tool_docs_without_at_most_once_keep_their_bytes() {
    let tools = r#"[{"description":"d","name":"pay","parameters":{}},{"description":"d","mcp":{"server":"docs","tool":"search"},"parameters":{"type":"object"}}]"#;
    let agent = agent_start(parsed(&v1_start_with(tool("pay"), mcp_tool())));
    let workflow = parsed(&json!({
        "type": "start",
        "v": 2,
        "run_id": "wf-1",
        "tenant": "acme",
        "input": {},
        "workflow": {
            "name": "flow",
            "steps": [{"kind": "tool", "id": "charge", "tool": "pay", "input": "/input"}],
        },
        "agents": {},
        "tools": [tool("pay"), mcp_tool()],
        "mcp_servers": ["docs"],
    }));

    let agent_json = agent.agent_json.as_str();
    assert!(
        agent_json.ends_with(&format!(r#","tools":{tools}}}"#)),
        "{agent_json}"
    );
    let Input::Start(start) = workflow else {
        panic!("expected a start input, got {workflow:?}");
    };
    let StartBody::Workflow(workflow) = start.body else {
        panic!("expected a workflow start");
    };
    assert_eq!(workflow.tools_json.as_str(), tools);
}

#[test]
fn error_message_never_echoes_payload() {
    let mut doc = start_doc();
    doc["run_id"] = json!("s3cr3t value");

    let error = error_of(&bytes(&doc));

    assert_eq!(error.kind, ErrorKind::InvalidInput);
    assert!(
        error.message.contains("run_id"),
        "message {:?}",
        error.message
    );
    assert!(
        !error.message.contains("s3cr3t"),
        "message {:?}",
        error.message
    );
}

#[test]
fn error_doc_shape() {
    let without_seq = CoreError {
        kind: ErrorKind::InvalidInput,
        message: "run_id: \"quoted\"".to_owned(),
        seq: None,
    };
    let with_seq = CoreError {
        kind: ErrorKind::NonDeterminism,
        message: "entry differs".to_owned(),
        seq: Some(3),
    };

    assert_eq!(
        without_seq.to_doc(),
        r#"{"error":{"kind":"invalid_input","message":"run_id: \"quoted\""}}"#
    );
    assert_eq!(
        with_seq.to_doc(),
        r#"{"error":{"kind":"non_determinism","message":"entry differs","seq":3}}"#
    );
}

#[test]
fn call_json_memory() {
    let call = |document: Value| call_json(&bytes(&document));
    let ok = r#"{"ok":{}}"#;

    assert_eq!(
        call(json!({"type": "memory_items", "items": [{"text": "likes tea"}]})),
        ok
    );
    assert_eq!(
        call(json!({"type": "check_namespace", "namespace": "u1"})),
        ok
    );
    assert_eq!(
        call(json!({"type": "check_namespace", "namespace": "a/b"})),
        r#"{"error":{"kind":"invalid_input","message":"namespace: must be 1 to 64 characters of A-Z a-z 0-9 . _ -"}}"#
    );
    assert_eq!(
        call(json!({"type": "memory_query", "query": "tea", "tenant": "other"})),
        r#"{"error":{"kind":"invalid_input","message":"tenant: unknown field"}}"#
    );
}
