use hawser_agents_core::Run;
use serde_json::{Map, Value, json};

const REQUIRES_V2: &str = r#"requires "v":2"#;
const NAMESPACE_MAX_LEN: usize = 64;
const AGENT_NAME_MAX_LEN: usize = 48;
const RESERVED_RUN_ID: &str = "run_id: reserved_run_id: the c- prefix is reserved for child runs";
const USER_SECRET: &str = "user-secret-value-0001";

fn agent(name: &str) -> Value {
    json!({
        "name": name,
        "model": "gpt-5.5",
        "instructions": "be brief",
        "tools": [],
        "runtime": {},
    })
}

fn caller_of(name: &str, target: &str) -> Value {
    let mut caller = agent(name);
    caller["as_tools"] = json!([{
        "agent": target,
        "name": format!("ask_{target}"),
        "description": "Ask",
        "parameters": {"type": "object"},
    }]);
    caller
}

fn with_memory(mut agent: Value, namespace: &str) -> Value {
    agent["memory"] = json!({"name": "notes", "namespace": namespace});
    agent
}

fn version_1_start() -> Value {
    json!({
        "type": "start",
        "v": 1,
        "run_id": "r1",
        "tenant": "acme",
        "agent": agent("a"),
        "input": "hi",
    })
}

fn version_2_start(root: Value, agents: &[Value]) -> Value {
    let agents: Map<String, Value> = agents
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
    })
}

fn tree() -> Value {
    version_2_start(caller_of("a", "b"), &[agent("b")])
}

fn lineage(depth: u64, hops: u64) -> Value {
    json!({
        "parent": "r0",
        "effect": 4,
        "depth": depth,
        "hops": hops,
        "budget": {"model_calls": 5, "steps": 5, "tool_calls_per_tool": 5, "tokens": 900},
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

fn handle(start: &Value) -> (String, Value) {
    let doc = Run::new().handle_json(&serde_json::to_vec(start).unwrap());
    let parsed = serde_json::from_str(&doc).unwrap();
    (doc, parsed)
}

fn rejected(start: &Value) -> (String, String) {
    let (doc, parsed) = handle(start);
    assert!(parsed.get("ok").is_none(), "start accepted: {doc}");
    (
        parsed["error"]["kind"].as_str().unwrap().to_owned(),
        parsed["error"]["message"].as_str().unwrap().to_owned(),
    )
}

fn invalid(start: &Value) -> String {
    let (kind, message) = rejected(start);
    assert_eq!(kind, "invalid_input", "{message}");
    message
}

fn accepted(start: &Value) -> Value {
    let (doc, parsed) = handle(start);
    parsed
        .get("ok")
        .unwrap_or_else(|| panic!("start rejected: {doc}"))
        .clone()
}

#[test]
fn reserved_run_id() {
    let version_0 = json!({
        "type": "start",
        "run_id": "c-x",
        "agent": {"name": "a", "model": "m", "instructions": "", "tools": []},
        "input": "hi",
    });
    for start in [
        version_0,
        with(version_1_start(), "run_id", json!("c-x")),
        with(tree(), "run_id", json!("c-x")),
    ] {
        assert_eq!(invalid(&start), RESERVED_RUN_ID, "{start}");
    }

    let child = with(
        with(tree(), "run_id", json!("c-x")),
        "lineage",
        lineage(1, 0),
    );

    accepted(&child);
    accepted(&with(version_1_start(), "run_id", json!("cx-1")));
}

#[test]
fn memory_requires_tenant() {
    let start = version_2_start(caller_of("a", "b"), &[with_memory(agent("b"), "default")]);

    assert_eq!(
        invalid(&without(start.clone(), "tenant")),
        "tenant: memory_requires_tenant: agents.b.memory needs a tenant"
    );
    accepted(&start);
    assert_eq!(invalid(&without(tree(), "tenant")), "tenant: is required");
}

#[test]
fn memory_namespace_invalid() {
    let longest = format!("a.B_9-{}", "x".repeat(NAMESPACE_MAX_LEN - 6));
    for namespace in ["a/b", &format!("{longest}x"), ""] {
        let message = invalid(&with(tree(), "memory_namespace", json!(namespace)));
        assert!(
            message.starts_with("memory_namespace: "),
            "{namespace:?}: {message}"
        );

        let in_ref = version_2_start(caller_of("a", "b"), &[with_memory(agent("b"), namespace)]);
        let message = invalid(&in_ref);
        assert!(
            message.starts_with("agents.b.memory.namespace: "),
            "{namespace:?}: {message}"
        );
    }

    let accepted_start = version_2_start(caller_of("a", "b"), &[with_memory(agent("b"), &longest)]);
    accepted(&with(accepted_start, "memory_namespace", json!(longest)));
}

#[test]
fn version_2_keys_need_v2() {
    let mut cases: Vec<(Value, String)> = [
        ("agents", json!({})),
        ("lineage", lineage(1, 0)),
        ("memory_namespace", json!("u1")),
    ]
    .into_iter()
    .map(|(key, value)| (with(version_1_start(), key, value), key.to_owned()))
    .collect();
    for (key, value) in [
        ("as_tools", json!([])),
        ("handoffs", json!([])),
        ("memory", json!({"name": "notes", "namespace": "default"})),
    ] {
        let mut start = version_1_start();
        start["agent"][key] = value;
        cases.push((start, format!("agent.{key}")));
    }
    for (start, key) in cases {
        assert_eq!(invalid(&start), format!("{key}: {REQUIRES_V2}"));
    }
}

#[test]
fn agent_name_rules_version_2() {
    let longest = format!("a_B-{}", "9".repeat(AGENT_NAME_MAX_LEN - 4));
    let mut renamed = agent("b");
    renamed["name"] = json!("c");
    let mut root_entry = caller_of("a", "b");
    root_entry["instructions"] = json!("be verbose");
    let cases = [
        (version_2_start(agent("a b"), &[]), "agent.name: "),
        (
            version_2_start(agent(&format!("{longest}x")), &[]),
            "agent.name: ",
        ),
        (
            version_2_start(caller_of("a", "b"), &[agent("b"), agent("x y")]),
            "agents.x y.name: ",
        ),
        (
            with(tree(), "agents", json!({"b": renamed})),
            "agents.b.name: must equal its agents key",
        ),
        (
            version_2_start(caller_of("a", "b"), &[root_entry, agent("b")]),
            "agents.a: must equal agent",
        ),
    ];
    for (start, expected) in cases {
        let message = invalid(&start);
        assert!(message.starts_with(expected), "{expected}: {message}");
    }

    accepted(&version_2_start(caller_of(&longest, "b"), &[agent("b")]));
    let root = caller_of("a", "b");
    accepted(&version_2_start(root.clone(), &[root, agent("b")]));
    let mut version_1_spaced = version_1_start();
    version_1_spaced["agent"]["name"] = json!("a b");
    accepted(&version_1_spaced);
}

#[test]
fn lineage_bounds() {
    let child = |depth, hops| {
        with(
            with(tree(), "run_id", json!("c-1")),
            "lineage",
            lineage(depth, hops),
        )
    };
    let cases = [
        (child(6, 0), "lineage.depth: must be at most 5"),
        (child(0, 9), "lineage.hops: must be at most 8"),
    ];
    for (start, expected) in cases {
        assert_eq!(invalid(&start), expected);
    }

    let deepest = version_2_start(agent("a"), &[]);
    accepted(&with(
        with(deepest, "run_id", json!("c-1")),
        "lineage",
        lineage(5, 8),
    ));
}

#[test]
fn tree_texts_masked_in_run_started() {
    let mut caller = caller_of("a", "b");
    caller["as_tools"][0]["description"] = json!(format!("Ask with {USER_SECRET}"));
    let mut child = agent("b");
    child["instructions"] = json!(format!("use {USER_SECRET}"));
    child["tools"] = json!([{
        "name": "lookup",
        "description": format!("Looks up {USER_SECRET}"),
        "parameters": {"type": "object"},
    }]);
    let start = with(
        version_2_start(caller, &[child]),
        "session",
        json!({"secrets": {"user": {"github": USER_SECRET}}, "stream": false, "capture_content": false}),
    );

    let ok = accepted(&start);

    let run_started = ok["entries"][0].as_str().unwrap();
    assert!(!run_started.contains(USER_SECRET), "{run_started}");
    let entry: Value = serde_json::from_str(run_started).unwrap();
    assert!(
        entry["agents"]["b"]["instructions"]
            .as_str()
            .unwrap()
            .starts_with("use ")
    );
}
