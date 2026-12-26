use hawser_agents_core::Run;
use hawser_agents_core::canonical::{self, Canonical};
use hawser_agents_core::codec::Provider;
use hawser_agents_core::genai;
use hawser_agents_core::history::{Message, Piece};
use hawser_agents_core::protocol::ToolOutcome;
use serde_json::{Value, json};

fn parsed(canonical: &Canonical) -> Value {
    serde_json::from_str(canonical.as_str()).unwrap()
}

fn tool_call(id: &str, name: &str, arguments: Value) -> Piece {
    Piece::ToolCall {
        id: id.to_owned(),
        name: name.to_owned(),
        arguments: canonical::encode(&arguments),
    }
}

fn opaque() -> Piece {
    Piece::Opaque {
        provider: Provider::OpenAi,
        value: canonical::encode(&json!({"encrypted_content": "cipher"})),
    }
}

const OPENAI_MODEL: &str = "gpt-5.5";

fn weather_tool() -> Value {
    json!({
        "name": "weather",
        "description": "Weather by city",
        "parameters": {"type": "object", "properties": {"city": {"type": "string"}}},
    })
}

fn start(tools: Vec<Value>, capture_content: bool) -> Value {
    json!({
        "type": "start",
        "v": 1,
        "run_id": "r1",
        "tenant": "acme",
        "agent": {
            "name": "a",
            "model": OPENAI_MODEL,
            "instructions": "be brief",
            "tools": tools,
            "runtime": {},
        },
        "input": "hi",
        "session": {"capture_content": capture_content},
    })
}

fn handle(run: &mut Run, input: &Value) -> String {
    run.handle_json(&serde_json::to_vec(input).unwrap())
}

fn ok(doc: &str) -> Value {
    let doc: Value = serde_json::from_str(doc).unwrap();
    doc.get("ok")
        .unwrap_or_else(|| panic!("input rejected: {doc}"))
        .clone()
}

fn send(run: &mut Run, input: &Value) -> Value {
    ok(&handle(run, input))
}

fn effect_of<'a>(ok: &'a Value, effect_type: &str) -> &'a Value {
    ok["effects"]
        .as_array()
        .unwrap()
        .iter()
        .find(|effect| effect["type"] == effect_type)
        .unwrap_or_else(|| panic!("no {effect_type} effect: {ok}"))
}

fn seq(effect: &Value) -> u64 {
    effect["seq"].as_u64().unwrap()
}

fn response(effect: u64, content: Value) -> Value {
    json!({"type": "model_result", "effect": effect, "response": {"content": content}})
}

fn tool_output(effect: u64, output: Value) -> Value {
    json!({"type": "tool_result", "effect": effect, "output": output})
}

fn call_part(id: &str, name: &str, arguments: Value) -> Value {
    json!({"type": "tool_call", "id": id, "name": name, "arguments": arguments})
}

struct ToolRound {
    started: String,
    responded: String,
    returned: String,
}

fn tool_round(capture_content: bool) -> ToolRound {
    let mut run = Run::new();
    let started = handle(&mut run, &start(vec![weather_tool()], capture_content));
    let model_effect = seq(effect_of(&ok(&started), "model_call"));
    let responded = handle(
        &mut run,
        &response(
            model_effect,
            json!([call_part("c1", "weather", json!({"city": "Oslo"}))]),
        ),
    );
    let tool_effect = seq(effect_of(&ok(&responded), "tool_call"));
    let returned = handle(&mut run, &tool_output(tool_effect, json!({"t": 18})));
    ToolRound {
        started,
        responded,
        returned,
    }
}

#[test]
fn model_effect_carries_gen_ai_input_iff_capture() {
    let round = tool_round(true);

    let effect = effect_of(&ok(&round.returned), "model_call").clone();

    assert_eq!(
        effect["gen_ai_input"],
        json!([
            {"parts": [{"content": "hi", "type": "text"}], "role": "user"},
            {"parts": [{"arguments": {"city": "Oslo"}, "id": "c1", "name": "weather", "type": "tool_call"}], "role": "assistant"},
            {"parts": [{"id": "c1", "response": {"t": 18}, "type": "tool_call_response"}], "role": "tool"},
        ])
    );
    let request: Value = serde_json::from_str(effect["request"].as_str().unwrap()).unwrap();
    assert_eq!(request["messages"].as_array().unwrap().len(), 4);
}

fn raw_effects(doc: &str) -> &str {
    let effects = doc
        .strip_prefix(r#"{"ok":{"effects":"#)
        .unwrap_or_else(|| panic!("{doc}"));
    let end = effects.find(r#","entries":"#).unwrap();
    &effects[..end]
}

fn without_gen_ai_members(doc: &str) -> String {
    let effect = model_effect(&ok(doc));
    let members = format!(
        r#""gen_ai_input":{},"gen_ai_tools":{},"#,
        canonical::encode(&effect["gen_ai_input"]).as_str(),
        canonical::encode(&effect["gen_ai_tools"]).as_str(),
    );
    let effects = raw_effects(doc);
    assert!(effects.contains(&members), "{effects}");
    effects.replacen(&members, "", 1)
}

#[test]
fn capture_off_effect_doc_byte_identical() {
    let captured = tool_round(true);
    let plain = tool_round(false);

    for (with_content, without_content) in [
        (&captured.started, &plain.started),
        (&captured.returned, &plain.returned),
    ] {
        assert!(!without_content.contains("gen_ai_"), "{without_content}");
        assert_eq!(
            without_gen_ai_members(with_content),
            raw_effects(without_content)
        );
    }
}

#[test]
fn responded_event_carries_gen_ai_output_iff_capture() {
    let captured = ok(&tool_round(true).responded);
    let plain = ok(&tool_round(false).responded);

    assert_eq!(captured["events"][0]["type"], "model_responded");
    assert_eq!(
        captured["events"][0]["gen_ai_output"],
        json!([{
            "parts": [{"arguments": {"city": "Oslo"}, "id": "c1", "name": "weather", "type": "tool_call"}],
            "role": "assistant",
        }])
    );
    assert_eq!(plain["events"][0]["type"], "model_responded");
    assert!(plain["events"][0].get("gen_ai_output").is_none(), "{plain}");
}

#[test]
fn journal_entry_unchanged_by_capture() {
    let captured = tool_round(true);
    let plain = tool_round(false);

    for (with_content, without_content) in [
        (&captured.started, &plain.started),
        (&captured.responded, &plain.responded),
        (&captured.returned, &plain.returned),
    ] {
        let entries = &ok(with_content)["entries"];
        assert_eq!(*entries, ok(without_content)["entries"]);
        assert!(!entries.to_string().contains("gen_ai_"), "{entries}");
    }
}

const SECRET: &str = "sk-genai-0123456789";
const PLACEHOLDER: &str = "[REDACTED:key]";

#[test]
fn secrets_absent_from_gen_ai_members() {
    let mut run = Run::new();
    let mut started = start(vec![weather_tool()], true);
    started["input"] = json!(format!("use {SECRET}"));
    started["session"]["secrets"] = json!({"user": {"key": SECRET}});
    let started = send(&mut run, &started);
    let responded = send(
        &mut run,
        &response(
            seq(&model_effect(&started)),
            json!([
                {"type": "text", "text": format!("I see {SECRET}")},
                call_part("c1", "weather", json!({"city": "Oslo"})),
                call_part("c2", "weather", json!({"city": "Rome"})),
            ]),
        ),
    );
    let tool_effects: Vec<u64> = responded["effects"]
        .as_array()
        .unwrap()
        .iter()
        .map(seq)
        .collect();
    send(
        &mut run,
        &tool_output(tool_effects[0], json!({"v": SECRET})),
    );
    let returned = send(
        &mut run,
        &json!({
            "type": "tool_result",
            "effect": tool_effects[1],
            "error": {"message": format!("failed {SECRET}")},
        }),
    );

    let gen_ai_output = responded["events"][0]["gen_ai_output"].to_string();
    let gen_ai_input = model_effect(&returned)["gen_ai_input"].to_string();
    assert!(gen_ai_output.contains(PLACEHOLDER), "{gen_ai_output}");
    assert_eq!(
        gen_ai_input.matches(PLACEHOLDER).count(),
        4,
        "{gen_ai_input}"
    );
    for member in [&gen_ai_output, &gen_ai_input] {
        assert!(!member.contains(SECRET), "{member}");
    }
}

const RESPONSES_MODEL: &str = "gpt-6.2-sol";
const CIPHER: &str = "enc-cipher-rs_1";

fn http(effect: u64, body: &Value) -> Value {
    json!({
        "type": "model_result",
        "effect": effect,
        "http": {"status": 200, "headers": {}, "body": body.to_string()},
        "now_ms": 0,
        "random": 0,
    })
}

#[test]
fn reasoning_ciphertext_absent() {
    let mut run = Run::new();
    let mut started = start(vec![weather_tool()], true);
    started["agent"]["model"] = json!(RESPONSES_MODEL);
    let started = send(&mut run, &started);
    let body = json!({
        "id": "resp_1",
        "object": "response",
        "status": "completed",
        "output": [
            {"encrypted_content": CIPHER, "id": "rs_1", "summary": [], "type": "reasoning"},
            {"arguments": r#"{"city":"Oslo"}"#, "call_id": "c1", "id": "fc_c1", "name": "weather", "status": "completed", "type": "function_call"},
        ],
        "usage": {"input_tokens": 40, "output_tokens": 12},
    });
    let responded = send(&mut run, &http(seq(&model_effect(&started)), &body));
    let returned = send(
        &mut run,
        &tool_output(seq(effect_of(&responded, "tool_call")), json!({"t": 18})),
    );

    let second_call = model_effect(&returned);
    assert!(
        second_call["request"].as_str().unwrap().contains(CIPHER),
        "{second_call}"
    );
    let gen_ai_output = &responded["events"][0]["gen_ai_output"];
    assert_eq!(
        *gen_ai_output,
        json!([{
            "parts": [{"arguments": {"city": "Oslo"}, "id": "c1", "name": "weather", "type": "tool_call"}],
            "role": "assistant",
        }])
    );
    let gen_ai_input = second_call["gen_ai_input"].to_string();
    for member in [&gen_ai_output.to_string(), &gen_ai_input] {
        assert!(!member.contains(CIPHER), "{member}");
        assert!(!member.contains("opaque"), "{member}");
    }
}

fn code_tool(name: &str) -> Value {
    json!({"name": name, "description": format!("Run {name}"), "parameters": {"type": "object"}})
}

fn plain_agent(name: &str, tools: Vec<Value>) -> Value {
    json!({
        "name": name,
        "model": OPENAI_MODEL,
        "instructions": "be brief",
        "tools": tools,
        "runtime": {},
    })
}

fn allowing(mut agent: Value, allow: &[&str], deny: &[&str]) -> Value {
    let rules =
        |tools: &[&str]| -> Vec<Value> { tools.iter().map(|tool| json!({"tool": tool})).collect() };
    agent["permissions"] = json!({"allow": rules(allow), "deny": rules(deny)});
    agent
}

fn tree_start(root: Value, agents: &[Value]) -> Value {
    let agents: serde_json::Map<String, Value> = agents
        .iter()
        .map(|agent| (agent["name"].as_str().unwrap().to_owned(), agent.clone()))
        .collect();
    json!({
        "type": "start",
        "v": 2,
        "run_id": "r1",
        "tenant": "acme",
        "agent": root,
        "agents": agents,
        "input": "hi",
        "session": {"capture_content": true},
    })
}

fn model_effect(ok: &Value) -> Value {
    effect_of(ok, "model_call").clone()
}

fn request_tool_definitions(effect: &Value) -> Value {
    let request: Value = serde_json::from_str(effect["request"].as_str().unwrap()).unwrap();
    let definitions: Vec<Value> = request["tools"]
        .as_array()
        .unwrap_or(&Vec::new())
        .iter()
        .map(|tool| {
            let function = &tool["function"];
            json!({
                "description": function["description"],
                "name": function["name"],
                "parameters": function["parameters"],
                "type": "function",
            })
        })
        .collect();
    Value::Array(definitions)
}

fn names(definitions: &Value) -> Vec<&str> {
    definitions
        .as_array()
        .unwrap()
        .iter()
        .map(|definition| definition["name"].as_str().unwrap())
        .collect()
}

#[test]
fn tool_definitions_exact_per_kind() {
    let mut root = plain_agent(
        "lead",
        vec![
            weather_tool(),
            json!({
                "mcp": {"server": "srv", "tool": "a.b"},
                "description": "Find docs",
                "parameters": {"type": "object", "properties": {"q": {"type": "string"}}},
            }),
        ],
    );
    root["mcp_servers"] = json!(["srv"]);
    root["as_tools"] = json!([{
        "agent": "helper",
        "name": "ask_helper",
        "description": "Ask the helper",
        "parameters": {"type": "object"},
    }]);
    root["handoffs"] = json!(["billing"]);
    root["memory"] = json!({"name": "notes", "namespace": "default"});
    let root = allowing(
        root,
        &[
            "weather",
            "srv/*",
            "ask_helper",
            "handoff__billing",
            "memory_write",
            "memory_search",
        ],
        &[],
    );
    let started = send(
        &mut Run::new(),
        &tree_start(
            root,
            &[
                plain_agent("helper", vec![]),
                plain_agent("billing", vec![]),
            ],
        ),
    );

    let effect = model_effect(&started);

    let definitions = &effect["gen_ai_tools"];
    assert_eq!(
        names(definitions),
        [
            "weather",
            "srv__a_b",
            "ask_helper",
            "handoff__billing",
            "memory_write",
            "memory_search",
        ]
    );
    assert_eq!(
        definitions[0],
        json!({
            "description": "Weather by city",
            "name": "weather",
            "parameters": {"type": "object", "properties": {"city": {"type": "string"}}},
            "type": "function",
        })
    );
    assert_eq!(
        definitions[1],
        json!({
            "description": "Find docs",
            "name": "srv__a_b",
            "parameters": {"type": "object", "properties": {"q": {"type": "string"}}},
            "type": "function",
        })
    );
    assert_eq!(
        definitions[2],
        json!({
            "description": "Ask the helper",
            "name": "ask_helper",
            "parameters": {"type": "object"},
            "type": "function",
        })
    );
    assert_eq!(*definitions, request_tool_definitions(&effect));
}

#[test]
fn permission_denied_tool_absent_from_definitions() {
    let agent = allowing(
        plain_agent("a", vec![code_tool("add"), code_tool("drop")]),
        &["add", "drop"],
        &["drop"],
    );
    let started = send(&mut Run::new(), &tree_start(agent, &[]));

    let effect = model_effect(&started);

    assert_eq!(
        effect["gen_ai_tools"],
        json!([{
            "description": "Run add",
            "name": "add",
            "parameters": {"type": "object"},
            "type": "function",
        }])
    );
    assert_eq!(effect["gen_ai_tools"], request_tool_definitions(&effect));
}

#[test]
fn no_offered_tools_gives_empty_definitions() {
    let started = send(&mut Run::new(), &tree_start(plain_agent("a", vec![]), &[]));

    assert_eq!(model_effect(&started)["gen_ai_tools"], json!([]));
}

#[test]
fn definitions_follow_handoff_target() {
    let mut lead = plain_agent("lead", vec![code_tool("add")]);
    lead["handoffs"] = json!(["billing"]);
    let lead = allowing(lead, &["add", "handoff__billing"], &[]);
    let billing = plain_agent("billing", vec![code_tool("refund")]);
    let mut run = Run::new();
    let started = send(&mut run, &tree_start(lead, &[billing]));
    let handed = send(
        &mut run,
        &response(
            seq(&model_effect(&started)),
            json!([call_part("h1", "handoff__billing", json!({}))]),
        ),
    );
    let mut target_start = effect_of(&handed, "child_run")["start"].clone();
    target_start["session"] = json!({"capture_content": true});

    let target = send(&mut Run::new(), &target_start);

    assert_eq!(
        names(&model_effect(&started)["gen_ai_tools"]),
        ["add", "handoff__billing"]
    );
    assert_eq!(
        model_effect(&target)["gen_ai_tools"],
        json!([{
            "description": "Run refund",
            "name": "refund",
            "parameters": {"type": "object"},
            "type": "function",
        }])
    );
}

#[test]
fn input_user_message_is_text_part() {
    let messages = [Message::user("hi".to_owned(), 0)];

    assert_eq!(
        genai::input_messages(&messages).as_str(),
        r#"[{"parts":[{"content":"hi","type":"text"}],"role":"user"}]"#
    );
}

#[test]
fn input_assistant_text_and_tool_call_parts() {
    let messages = [Message::assistant(
        vec![
            Piece::Text("checking".to_owned()),
            tool_call("c1", "weather", json!({"city": "Oslo"})),
        ],
        1,
    )];

    assert_eq!(
        genai::input_messages(&messages).as_str(),
        concat!(
            r#"[{"parts":[{"content":"checking","type":"text"},"#,
            r#"{"arguments":{"city":"Oslo"},"id":"c1","name":"weather","type":"tool_call"}],"#,
            r#""role":"assistant"}]"#
        )
    );
}

#[test]
fn input_tool_output_and_error_responses() {
    let messages = [
        Message::tool(
            "c1".to_owned(),
            ToolOutcome::Output(canonical::encode(&json!({"t": 18}))),
            2,
        ),
        Message::tool(
            "c2".to_owned(),
            ToolOutcome::Output(canonical::string("plain")),
            3,
        ),
        Message::tool(
            "c3".to_owned(),
            ToolOutcome::Error {
                message: "boom".to_owned(),
            },
            4,
        ),
    ];

    assert_eq!(
        parsed(&genai::input_messages(&messages)),
        json!([
            {"parts": [{"id": "c1", "response": {"t": 18}, "type": "tool_call_response"}], "role": "tool"},
            {"parts": [{"id": "c2", "response": "plain", "type": "tool_call_response"}], "role": "tool"},
            {"parts": [{"id": "c3", "response": {"error": "boom"}, "type": "tool_call_response"}], "role": "tool"},
        ])
    );
}

#[test]
fn opaque_parts_omitted_message_kept() {
    let messages = [
        Message::assistant(vec![opaque(), Piece::Text("done".to_owned())], 1),
        Message::assistant(vec![opaque()], 2),
    ];

    assert_eq!(
        parsed(&genai::input_messages(&messages)),
        json!([
            {"parts": [{"content": "done", "type": "text"}], "role": "assistant"},
            {"parts": [], "role": "assistant"},
        ])
    );
}

#[test]
fn output_is_one_assistant_message_without_finish_reason() {
    let parts = [
        Piece::Text("sunny".to_owned()),
        tool_call("c9", "log", json!({})),
    ];

    assert_eq!(
        genai::output_messages(&parts).as_str(),
        concat!(
            r#"[{"parts":[{"content":"sunny","type":"text"},"#,
            r#"{"arguments":{},"id":"c9","name":"log","type":"tool_call"}],"role":"assistant"}]"#
        )
    );
}
