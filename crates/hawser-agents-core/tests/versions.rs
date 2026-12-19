use hawser_agents_core::{Run, call_json, protocol};
use serde_json::{Value, json};

const TENANT: &str = "acme";
const USER_SECRET: &str = "user-secret-value-0001";
const PROVIDER_SECRET: &str = "provider-secret-value-0002";
const MCP_SECRET: &str = "mcp-secret-value-0003";
const MIN_SECRET_BYTES: usize = 8;
const MAX_SECRET_BYTES: usize = 8 * 1024;
const MAX_SECRET_VALUES: usize = 128;
const MAX_TENANT_LEN: usize = 128;
const MAX_ACTOR_CHARS: usize = 256;
const REQUIRES_V1: &str = r#"requires "v":1"#;

fn tools() -> Value {
    json!([
        {"name": "add", "description": "Add", "parameters": {"type": "object"}},
        {
            "name": "delete",
            "description": "Delete",
            "parameters": {"type": "object"},
            "requires_approval": true,
        },
    ])
}

fn session() -> Value {
    json!({
        "secrets": {
            "user": {"github": USER_SECRET},
            "providers": {"openai": PROVIDER_SECRET},
            "mcp": {"docs": MCP_SECRET},
        },
        "stream": false,
        "capture_content": true,
    })
}

fn version_1_start() -> Value {
    json!({
        "type": "start",
        "v": 1,
        "run_id": "r1",
        "tenant": TENANT,
        "agent": {
            "name": "a",
            "model": "gpt-5.5",
            "instructions": "be brief",
            "tools": tools(),
            "runtime": {},
        },
        "input": "hi",
        "session": session(),
    })
}

fn version_0_start() -> Value {
    json!({
        "type": "start",
        "run_id": "r1",
        "agent": {"name": "a", "model": "m", "instructions": "be brief", "tools": tools()},
        "input": "hi",
    })
}

fn with(mut document: Value, key: &str, value: Value) -> Value {
    document[key] = value;
    document
}

fn without(mut document: Value, key: &str) -> Value {
    document.as_object_mut().unwrap().remove(key);
    document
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
        .unwrap_or_else(|| panic!("input {input} rejected: {doc}"))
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

fn only_effect(ok: &Value, effect_type: &str) -> u64 {
    let [effect] = ok["effects"].as_array().unwrap().as_slice() else {
        panic!("expected one effect, got {ok}");
    };
    assert_eq!(effect["type"], effect_type, "{ok}");
    effect["seq"].as_u64().unwrap()
}

fn call(effect: u64, tool: &str) -> Value {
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

fn approval(effect: u64, actor: Option<&str>) -> Value {
    let approval = json!({"type": "approval", "effect": effect, "approved": true});
    match actor {
        Some(actor) => with(approval, "actor", json!(actor)),
        None => approval,
    }
}

fn resume(journal: &[String], version: Option<u64>) -> Value {
    let resume = json!({"type": "resume", "journal": journal});
    match version {
        Some(version) => with(resume, "v", json!(version)),
        None => resume,
    }
}

struct Driven {
    run: Run,
    journal: Vec<String>,
    last: Value,
}

fn drive(start: Value, inputs: impl Fn(&Value) -> Vec<Value>) -> Driven {
    let mut run = Run::new();
    let mut last = send(&mut run, &start);
    let mut journal = entry_texts(&last);
    for input in inputs(&last) {
        last = send(&mut run, &input);
        journal.extend(entry_texts(&last));
    }
    Driven { run, journal, last }
}

fn awaiting_approval(start: Value) -> (Driven, u64) {
    let driven = drive(start, |started| {
        vec![call(only_effect(started, "model_call"), "delete")]
    });
    let effect = only_effect(&driven.last, "approval_request");
    (driven, effect)
}

#[test]
fn v1_entries_carry_v1() {
    let Driven { journal, last, .. } = drive(version_1_start(), |_| Vec::new());

    let entries: Vec<Value> = journal
        .iter()
        .map(|entry| serde_json::from_str(entry).unwrap())
        .collect();
    assert!(entries.iter().all(|entry| entry["v"] == 1), "{journal:?}");
    assert_eq!(entries[0]["type"], "run_started");
    assert_eq!(entries[0]["tenant"], TENANT);
    assert!(entries[0].get("session").is_none(), "{}", journal[0]);
    let doc = last.to_string();
    for secret in [USER_SECRET, PROVIDER_SECRET, MCP_SECRET] {
        assert!(!doc.contains(secret), "{doc}");
    }
}

#[test]
fn session_values_stay_out_of_debug_output() {
    let input = protocol::parse_input(&serde_json::to_vec(&version_1_start()).unwrap());

    let debug = format!("{input:?}");
    assert!(debug.contains("github"), "{debug}");
    for secret in [USER_SECRET, PROVIDER_SECRET, MCP_SECRET] {
        assert!(!debug.contains(secret), "{debug}");
    }
}

#[test]
fn version_0_with_version_1_key_rejected() {
    let (awaiting, effect) = awaiting_approval(version_0_start());
    let started = drive(version_0_start(), |_| Vec::new()).run;
    let cases = [
        (
            Run::new(),
            with(version_0_start(), "tenant", json!(TENANT)),
            "tenant",
        ),
        (
            Run::new(),
            with(version_0_start(), "session", session()),
            "session",
        ),
        (
            Run::new(),
            with(resume(&[], None), "session", session()),
            "session",
        ),
        (awaiting.run, approval(effect, Some("ops-7")), "actor"),
        (started, json!({"type": "close"}), "type"),
    ];
    for (mut run, rejected, key) in cases {
        let (kind, message) = error(&mut run, &rejected);

        assert_eq!(kind, "invalid_input", "{rejected}");
        assert_eq!(message, format!("{key}: {REQUIRES_V1}"), "{rejected}");
    }
}

#[test]
fn version_1_requires_tenant_and_runtime() {
    let mut no_runtime = version_1_start();
    no_runtime["agent"]
        .as_object_mut()
        .unwrap()
        .remove("runtime");
    let cases = [
        (without(version_1_start(), "tenant"), "tenant: is required"),
        (no_runtime, "agent.runtime: is required"),
    ];
    for (start, expected) in cases {
        let (kind, message) = error(&mut Run::new(), &start);

        assert_eq!(
            (kind.as_str(), message.as_str()),
            ("invalid_input", expected)
        );
    }
}

#[test]
fn tenant_rules() {
    for tenant in ["", &"a".repeat(MAX_TENANT_LEN + 1), "a/b", "a b"] {
        let (kind, message) = error(
            &mut Run::new(),
            &with(version_1_start(), "tenant", json!(tenant)),
        );

        assert_eq!(kind, "invalid_input", "{tenant:?}");
        assert!(message.starts_with("tenant: "), "{tenant:?}: {message}");
    }
    let longest = format!("a.B_9-x{}", "y".repeat(MAX_TENANT_LEN - 7));

    let ok = send(
        &mut Run::new(),
        &with(version_1_start(), "tenant", json!(longest)),
    );

    assert_eq!(entries(&ok)[0]["tenant"], longest);
}

fn with_secrets(secrets: Value) -> Value {
    with(
        version_1_start(),
        "session",
        json!({"secrets": secrets, "stream": false, "capture_content": false}),
    )
}

#[test]
fn session_bounds() {
    let short = "s".repeat(MIN_SECRET_BYTES - 1);
    let long = "l".repeat(MAX_SECRET_BYTES + 1);
    let user_secrets = |count: usize| -> serde_json::Map<String, Value> {
        (0..count)
            .map(|index| (format!("k{index}"), json!(format!("value-{index:04}"))))
            .collect()
    };
    let many = user_secrets(MAX_SECRET_VALUES + 1);
    let rejected = [
        (
            json!({"user": {"k": short}}),
            "session.secrets.user.k",
            short.clone(),
        ),
        (
            json!({"user": {"k": long}}),
            "session.secrets.user.k",
            long.clone(),
        ),
        (
            json!({"user": many}),
            "session.secrets",
            "value-0128".to_owned(),
        ),
        (
            json!({"user": {"bad key": USER_SECRET}}),
            "session.secrets.user.bad key",
            USER_SECRET.to_owned(),
        ),
        (
            json!({"providers": {"nope": PROVIDER_SECRET}}),
            "session.secrets.providers.nope",
            PROVIDER_SECRET.to_owned(),
        ),
        (
            json!({"mcp": {"a_b": MCP_SECRET}}),
            "session.secrets.mcp.a_b",
            MCP_SECRET.to_owned(),
        ),
    ];
    for (secrets, path, value) in rejected {
        let (kind, message) = error(&mut Run::new(), &with_secrets(secrets));

        assert_eq!(kind, "invalid_input", "{path}");
        assert!(
            message.starts_with(&format!("{path}: ")),
            "{path}: {message}"
        );
        assert!(!message.contains(&value), "{path}: {message}");
    }
    let bounds = json!({"user": {
        "shortest": "s".repeat(MIN_SECRET_BYTES),
        "longest": "l".repeat(MAX_SECRET_BYTES),
    }});

    send(&mut Run::new(), &with_secrets(bounds));
    send(
        &mut Run::new(),
        &with_secrets(json!({"user": user_secrets(MAX_SECRET_VALUES)})),
    );
}

#[test]
fn session_secrets_held_under_placeholder_names() {
    let input = protocol::parse_input(&serde_json::to_vec(&version_1_start()).unwrap()).unwrap();
    let protocol::Input::Start(start) = input else {
        panic!("expected a start input");
    };

    assert_eq!(
        start.session.secrets,
        [
            ("github".to_owned(), USER_SECRET.to_owned()),
            ("mcp.docs.bearer".to_owned(), MCP_SECRET.to_owned()),
            (
                "providers.openai.api_key".to_owned(),
                PROVIDER_SECRET.to_owned()
            ),
        ]
    );
}

fn awaiting_tool(start: Value) -> (Driven, u64) {
    let driven = drive(start, |started| {
        vec![call(only_effect(started, "model_call"), "add")]
    });
    let effect = only_effect(&driven.last, "tool_call");
    (driven, effect)
}

#[test]
fn v1_tool_keys_scoped_by_tenant() {
    for tenant in [TENANT, "globex"] {
        let (Driven { journal, last, .. }, effect) =
            awaiting_tool(with(version_1_start(), "tenant", json!(tenant)));
        let expected = format!("{tenant}/r1/{effect}");

        let resumed = send(&mut Run::new(), &resume(&journal, Some(1)));

        assert_eq!(last["effects"][0]["key"], expected);
        assert_eq!(resumed["effects"][0]["key"], expected);
    }
    let (Driven { last, .. }, effect) = awaiting_tool(version_0_start());
    assert_eq!(last["effects"][0]["key"], format!("r1/{effect}"));
}

#[test]
fn mixed_v_is_invalid_journal() {
    let mut journal = drive(version_1_start(), |_| Vec::new()).journal;
    journal[1] = journal[1].replace(r#""v":1"#, r#""v":0"#);

    let (kind, message) = error(&mut Run::new(), &resume(&journal, None));

    assert_eq!(kind, "invalid_journal");
    assert!(message.starts_with("journal[1]: "), "{message}");
}

#[test]
fn resume_v1_on_version_0_in_flight_is_journal_incompatible() {
    let in_flight = awaiting_approval(version_0_start()).0.journal;
    let completed = drive(version_0_start(), |started| {
        vec![answer(only_effect(started, "model_call"))]
    })
    .journal;

    let (kind, _) = error(&mut Run::new(), &resume(&in_flight, Some(1)));
    assert_eq!(kind, "journal_incompatible");
    assert_eq!(
        send(&mut Run::new(), &resume(&in_flight, None))["status"],
        "suspended"
    );
    assert_eq!(
        send(&mut Run::new(), &resume(&completed, Some(1)))["status"],
        "completed"
    );
}

#[test]
fn actor_journaled_and_bounded() {
    let (
        Driven {
            mut run,
            mut journal,
            ..
        },
        effect,
    ) = awaiting_approval(version_1_start());
    for actor in [&"a".repeat(MAX_ACTOR_CHARS + 1), "ops\n7"] {
        let (kind, message) = error(&mut run, &approval(effect, Some(actor)));

        assert_eq!(kind, "invalid_input", "{actor:?}");
        assert!(message.starts_with("actor: "), "{actor:?}: {message}");
    }
    let longest = "é".repeat(MAX_ACTOR_CHARS);

    let decided = send(&mut run, &approval(effect, Some(&longest)));

    assert_eq!(entries(&decided)[0]["type"], "approval_decided");
    assert_eq!(entries(&decided)[0]["actor"], longest);
    journal.extend(entry_texts(&decided));
    let resumed = send(&mut Run::new(), &resume(&journal, Some(1)));
    assert_eq!(resumed["status"], "running");
}

#[test]
fn call_json_check_tenant() {
    let check = |document: Value| call_json(&serde_json::to_vec(&document).unwrap());
    assert_eq!(
        check(json!({"type": "check_tenant", "tenant": "a"})),
        r#"{"ok":{}}"#
    );
    let rejected = [
        (
            json!({"type": "check_tenant", "tenant": "a/b"}),
            "tenant: must",
        ),
        (json!({"type": "check_tenant"}), "tenant: is required"),
        (
            json!({"type": "check_tenant", "tenant": 5}),
            "tenant: must be a string",
        ),
        (json!({"type": "bogus"}), "type: "),
    ];
    for (document, prefix) in rejected {
        let doc: Value = serde_json::from_str(&check(document.clone())).unwrap();

        assert_eq!(doc["error"]["kind"], "invalid_input", "{document}");
        let message = doc["error"]["message"].as_str().unwrap();
        assert!(message.starts_with(prefix), "{document}: {message}");
    }
    let malformed: Value = serde_json::from_str(&call_json(b"{")).unwrap();
    assert_eq!(malformed["error"]["kind"], "invalid_json");
}

fn version_2_child_start() -> Value {
    let mut root = version_1_start()["agent"].clone();
    root["as_tools"] = json!([{
        "agent": "helper",
        "name": "ask_helper",
        "description": "Ask",
        "parameters": {"type": "object"},
    }]);
    root["handoffs"] = json!(["helper"]);
    let mut helper = version_1_start()["agent"].clone();
    helper["name"] = json!("helper");
    helper["memory"] = json!({"name": "notes", "namespace": "default"});
    let mut start = with(version_1_start(), "v", json!(2));
    start["agent"] = root;
    start["run_id"] = json!("c-0123456789abcdef0123456789abcdef");
    start["agents"] = json!({"helper": helper});
    start["lineage"] = json!({
        "parent": "r0",
        "effect": 7,
        "depth": 1,
        "hops": 0,
        "budget": {"model_calls": 10, "steps": 5, "tool_calls_per_tool": 4},
    });
    start["memory_namespace"] = json!("u1");
    start
}

#[test]
fn version_2_run_started_round_trip() {
    let (Driven { journal, .. }, effect) = awaiting_approval(version_2_child_start());

    let run_started = &entries_of(&journal)[0];
    assert_eq!(run_started["v"], 2);
    assert_eq!(
        run_started["agents"]["helper"]["memory"]["namespace"],
        "default"
    );
    assert_eq!(
        run_started["agents"]["helper"]["runtime"]["budgets"]["steps"],
        25
    );
    assert_eq!(run_started["lineage"]["budget"]["model_calls"], 10);
    assert_eq!(run_started["memory_namespace"], "u1");

    let resumed = send(&mut Run::new(), &resume(&journal, Some(2)));

    assert_eq!(resumed["status"], "suspended");
    assert_eq!(resumed["effects"][0]["seq"], effect);
    let version_1_run_started = &entries_of(&drive(version_1_start(), |_| Vec::new()).journal)[0];
    for version_2_key in ["agents", "lineage", "memory_namespace"] {
        assert!(
            version_1_run_started.get(version_2_key).is_none(),
            "{version_1_run_started}"
        );
    }
}

fn entries_of(journal: &[String]) -> Vec<Value> {
    journal
        .iter()
        .map(|entry| serde_json::from_str(entry).unwrap())
        .collect()
}
