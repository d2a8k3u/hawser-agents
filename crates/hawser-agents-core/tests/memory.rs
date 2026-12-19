use hawser_agents_core::tree::fnv1a_128;
use hawser_agents_core::{Run, call_json, memory};
use serde_json::{Value, json};

const MAX_ITEM_INDEX: usize = 99;
const MAX_DEFAULT_ID_LEN: usize = 37;
const TEXT_MAX_BYTES: usize = 16 * 1024;
const QUERY_MAX_BYTES: usize = 16 * 1024;
const METADATA_MAX_BYTES: usize = 4 * 1024;
const MAX_ITEMS: usize = 100;
const MAX_ID_LEN: usize = 128;
const MAX_K: u64 = 50;
const MAX_TOOLS: usize = 1024;
const MEMORY_TOOLS: usize = 2;
const ID_RULE: &str = "must be 1 to 128 characters of A-Z a-z 0-9 . _ : -";
const MODEL: &str = "gpt-5.5";
const RUN_ID: &str = "r1";
const TENANT: &str = "acme";
const FIRST_MODEL_CALL: u64 = 1;
const FIRST_DECISION: u64 = 3;
const NOT_PERMITTED_RESULT: &str = r#"{"error":"Tool call not permitted"}"#;

fn agent(permissions: Option<Value>) -> Value {
    let mut agent = json!({
        "name": "lead",
        "model": MODEL,
        "instructions": "be brief",
        "tools": [],
        "runtime": {},
        "memory": {"name": "notes", "namespace": "default"},
    });
    if let Some(permissions) = permissions {
        agent["permissions"] = permissions;
    }
    agent
}

fn allowing(tools: &[&str]) -> Option<Value> {
    let allow: Vec<Value> = tools.iter().map(|tool| json!({"tool": tool})).collect();
    Some(json!({"allow": allow, "deny": []}))
}

fn start(agent: Value) -> Value {
    json!({
        "type": "start",
        "v": 2,
        "run_id": RUN_ID,
        "tenant": TENANT,
        "agent": agent,
        "input": "remember this",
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

fn entries(ok: &Value) -> Vec<Value> {
    ok["entries"]
        .as_array()
        .unwrap()
        .iter()
        .map(|entry| serde_json::from_str(entry.as_str().unwrap()).unwrap())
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

fn request(ok: &Value) -> Value {
    let effect = ok["effects"]
        .as_array()
        .unwrap()
        .iter()
        .find(|effect| effect["type"] == "model_call")
        .unwrap_or_else(|| panic!("no model call: {ok}"));
    serde_json::from_str(effect["request"].as_str().unwrap()).unwrap()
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

fn call_once(start: &Value, tool: &str, arguments: Value) -> Value {
    let mut run = Run::new();
    send(&mut run, start);
    send(
        &mut run,
        &reply(FIRST_MODEL_CALL, json!([tool_call("c1", tool, arguments)])),
    )
}

fn write_arguments() -> Value {
    json!({"items": [{"text": "likes tea"}]})
}

#[test]
fn denied_without_permissions() {
    let start = start(agent(None));
    let mut run = Run::new();
    let started = send(&mut run, &start);
    assert!(offered_names(&started).is_empty(), "{started}");

    let ok = call_once(&start, "memory_write", write_arguments());

    assert_eq!(
        types(&ok),
        ["model_responded", "tool_denied", "model_called"],
        "{ok}"
    );
    assert_eq!(entries(&ok)[1]["seq"], FIRST_DECISION, "{ok}");
    assert_eq!(effect_types(&ok), ["model_call"], "{ok}");
    assert_eq!(last_tool_message(&ok), NOT_PERMITTED_RESULT, "{ok}");
}

fn granted_start() -> Value {
    start(agent(allowing(&["memory_write", "memory_search"])))
}

fn tool_effect(ok: &Value) -> Value {
    assert_eq!(types(ok), ["model_responded", "tool_called"], "{ok}");
    assert_eq!(effect_types(ok), ["tool_call"], "{ok}");
    ok["effects"][0].clone()
}

#[test]
fn granted_write_effect() {
    let mut run = Run::new();
    let started = send(&mut run, &granted_start());
    assert_eq!(
        offered_names(&started),
        ["memory_write", "memory_search"],
        "{started}"
    );
    let arguments =
        json!({"items": [{"id": "tea", "text": "likes tea"}, {"text": "lives in Brno"}]});

    let effect = tool_effect(&call_once(
        &granted_start(),
        "memory_write",
        arguments.clone(),
    ));

    let key = format!("{TENANT}/{RUN_ID}/{FIRST_DECISION}");
    assert_eq!(effect["key"], key, "{effect}");
    assert_eq!(effect["arguments"], arguments, "{effect}");
    assert_eq!(
        effect["memory"],
        json!({
            "ids": ["tea", memory::default_item_id(&key, 1)],
            "name": "notes",
            "namespace": "default",
            "op": "write",
        }),
        "{effect}"
    );
}

#[test]
fn granted_search_effect() {
    let effect = tool_effect(&call_once(
        &granted_start(),
        "memory_search",
        json!({"query": "drinks"}),
    ));

    assert_eq!(
        effect["memory"],
        json!({"name": "notes", "namespace": "default", "op": "search"}),
        "{effect}"
    );
}

#[test]
fn namespace_override() {
    let mut start = granted_start();
    start["memory_namespace"] = json!("u1");

    for (tool, arguments) in [
        ("memory_write", write_arguments()),
        ("memory_search", json!({"query": "drinks"})),
    ] {
        let effect = tool_effect(&call_once(&start, tool, arguments));
        assert_eq!(effect["memory"]["namespace"], "u1", "{effect}");
    }
}

fn call(document: &Value) -> Value {
    serde_json::from_str(&call_json(&serde_json::to_vec(document).unwrap())).unwrap()
}

fn verdict_of(document: &Value) -> Result<(), String> {
    let answer = call(document);
    match answer.get("ok") {
        Some(ok) => {
            assert_eq!(*ok, json!({}), "{answer}");
            Ok(())
        }
        None => {
            assert_eq!(answer["error"]["kind"], "invalid_input", "{answer}");
            Err(answer["error"]["message"].as_str().unwrap().to_owned())
        }
    }
}

fn items_of(items: Value) -> Value {
    json!({"type": "memory_items", "items": items})
}

fn texts(count: usize) -> Value {
    let items: Vec<Value> = (0..count).map(|_| json!({"text": "fact"})).collect();
    Value::Array(items)
}

fn metadata_of_canonical_len(len: usize) -> Value {
    let wrapper_len = r#"{"k":""}"#.len();
    json!({"k": "x".repeat(len - wrapper_len)})
}

fn query_of(mut query: Value) -> Value {
    query["type"] = json!("memory_query");
    query
}

#[test]
fn limits_at_cap_and_over() {
    let text_rule = "must be at most 16384 bytes";
    let cases = [
        (
            items_of(json!([{"text": "x".repeat(TEXT_MAX_BYTES)}])),
            Ok(()),
        ),
        (
            items_of(json!([{"text": "é".repeat(TEXT_MAX_BYTES / 2 + 1)}])),
            Err(format!("items[0].text: {text_rule}")),
        ),
        (
            items_of(
                json!([{"text": "a", "metadata": metadata_of_canonical_len(METADATA_MAX_BYTES)}]),
            ),
            Ok(()),
        ),
        (
            items_of(
                json!([{"text": "a", "metadata": metadata_of_canonical_len(METADATA_MAX_BYTES + 1)}]),
            ),
            Err("items[0].metadata: must be at most 4096 bytes as canonical JSON".to_owned()),
        ),
        (items_of(texts(MAX_ITEMS)), Ok(())),
        (
            items_of(texts(MAX_ITEMS + 1)),
            Err("items: must hold 1 to 100 items".to_owned()),
        ),
        (
            items_of(texts(0)),
            Err("items: must hold 1 to 100 items".to_owned()),
        ),
        (
            items_of(json!([{"id": "i".repeat(MAX_ID_LEN), "text": "a"}])),
            Ok(()),
        ),
        (
            items_of(json!([{"id": "i".repeat(MAX_ID_LEN + 1), "text": "a"}])),
            Err(format!("items[0].id: {ID_RULE}")),
        ),
        (
            items_of(json!([{"id": "a/b", "text": "a"}])),
            Err(format!("items[0].id: {ID_RULE}")),
        ),
        (
            items_of(json!([{"text": "a", "tenant": "other"}])),
            Err("items[0].tenant: unknown field".to_owned()),
        ),
        (
            query_of(json!({"query": "x".repeat(QUERY_MAX_BYTES), "k": MAX_K})),
            Ok(()),
        ),
        (
            query_of(json!({"query": "x".repeat(QUERY_MAX_BYTES + 1)})),
            Err(format!("query: {text_rule}")),
        ),
        (
            query_of(json!({"query": "tea", "k": MAX_K + 1})),
            Err("k: must be an integer from 1 to 50".to_owned()),
        ),
        (
            query_of(json!({"query": "tea", "k": 0})),
            Err("k: must be an integer from 1 to 50".to_owned()),
        ),
    ];
    for (row, (document, expected)) in cases.into_iter().enumerate() {
        assert_eq!(verdict_of(&document), expected, "row {row}");
    }
}

#[test]
fn duplicate_ids_rejected() {
    let duplicated = items_of(json!([{"id": "a", "text": "x"}, {"id": "a", "text": "y"}]));

    assert_eq!(
        verdict_of(&duplicated),
        Err("items[1].id: duplicate item id".to_owned())
    );
}

#[test]
fn filter_must_be_flat() {
    let flat = query_of(json!({"query": "tea", "filter": {"a": "x", "b": 1, "c": true}}));
    let nested = query_of(json!({"query": "tea", "filter": {"a": {"b": 1}}}));

    assert_eq!(verdict_of(&flat), Ok(()));
    assert_eq!(
        verdict_of(&nested),
        Err("filter.a: must be a string, number or boolean".to_owned())
    );
}

fn resume(journal: &[String]) -> Value {
    json!({"type": "resume", "v": 2, "journal": journal})
}

fn entry_texts(ok: &Value) -> Vec<String> {
    ok["entries"]
        .as_array()
        .unwrap()
        .iter()
        .map(|entry| entry.as_str().unwrap().to_owned())
        .collect()
}

#[test]
fn default_item_id_shape() {
    let key = "acme/r1/3";
    let hash = format!("{:032x}", fnv1a_128(key.as_bytes()));
    let last = memory::default_item_id(key, MAX_ITEM_INDEX);
    assert_eq!(last, format!("m{hash}:{MAX_ITEM_INDEX}"));
    assert!(last.len() <= MAX_DEFAULT_ID_LEN, "{last}");
    assert_eq!(
        verdict_of(&items_of(json!([{"id": last, "text": "a"}]))),
        Ok(())
    );
    assert_ne!(
        memory::default_item_id(key, 0),
        memory::default_item_id(key, 1)
    );

    let mut run = Run::new();
    let started = send(&mut run, &granted_start());
    let written = send(
        &mut run,
        &reply(
            FIRST_MODEL_CALL,
            json!([tool_call(
                "c1",
                "memory_write",
                json!({"items": [{"text": "a"}, {"text": "b"}]})
            )]),
        ),
    );
    let journal: Vec<String> = [entry_texts(&started), entry_texts(&written)].concat();
    let resumed = send(&mut Run::new(), &resume(&journal));

    let ids = &tool_effect(&written)["memory"]["ids"];
    assert_eq!(
        *ids,
        json!([
            memory::default_item_id(key, 0),
            memory::default_item_id(key, 1)
        ])
    );
    assert_eq!(resumed["effects"][0]["memory"]["ids"], *ids, "{resumed}");
}

fn rejection(ok: &Value) -> String {
    assert_eq!(types(ok), ["model_responded", "model_called"], "{ok}");
    assert_eq!(effect_types(ok), ["model_call"], "{ok}");
    let message: Value = serde_json::from_str(&last_tool_message(ok)).unwrap();
    message["error"].as_str().unwrap().to_owned()
}

fn start_error(start: &Value) -> String {
    let doc = handle(&mut Run::new(), start);
    assert_eq!(doc["error"]["kind"], "invalid_input", "{doc}");
    doc["error"]["message"].as_str().unwrap().to_owned()
}

fn host_tools(names: impl IntoIterator<Item = String>) -> Value {
    names
        .into_iter()
        .map(|name| json!({"name": name, "description": "d", "parameters": {"type": "object"}}))
        .collect()
}

#[test]
fn memory_tool_names_join_duplicate_check() {
    let mut listed = agent(allowing(&["memory_search"]));
    listed["tools"] = host_tools(["memory_search".to_owned()]);

    assert_eq!(
        start_error(&start(listed)),
        "agent.memory: duplicate tool name"
    );
}

#[test]
fn memory_tools_count_toward_tool_cap() {
    let with_listed = |count: usize| {
        let mut agent = agent(None);
        agent["tools"] = host_tools((0..count).map(|index| format!("t{index}")));
        start(agent)
    };

    send(&mut Run::new(), &with_listed(MAX_TOOLS - MEMORY_TOOLS));
    assert_eq!(
        start_error(&with_listed(MAX_TOOLS - MEMORY_TOOLS + 1)),
        "agent.memory: adds 2 tools past the limit of 1024 tools"
    );
}

#[test]
fn secret_in_memory_description_stays_out_of_listed_tools() {
    let mut start = granted_start();
    start["session"] = json!({"secrets": {"user": {"word": "long-term"}}});

    let started = send(&mut Run::new(), &start);

    let run_started = &entries(&started)[0];
    assert_eq!(run_started["agent"]["tools"], json!([]), "{run_started}");
    let descriptions: Vec<Value> = request(&started)["tools"]
        .as_array()
        .unwrap()
        .iter()
        .map(|tool| tool["function"]["description"].clone())
        .collect();
    assert_eq!(
        descriptions,
        [
            "Store facts in [REDACTED:word] memory",
            "Search [REDACTED:word] memory"
        ]
    );
}

#[test]
fn over_limit_calls_rejected_without_effect() {
    let oversized_text = "s".repeat(TEXT_MAX_BYTES + 1);
    let write = call_once(
        &granted_start(),
        "memory_write",
        json!({"items": [{"text": oversized_text}]}),
    );
    let search = call_once(
        &granted_start(),
        "memory_search",
        json!({"query": "tea", "k": MAX_K + 1}),
    );

    assert_eq!(
        rejection(&write),
        "Invalid tool arguments: arguments.items[0].text: must be at most 16384 bytes"
    );
    assert_eq!(
        rejection(&search),
        "Invalid tool arguments: arguments.k: must be an integer from 1 to 50"
    );
}

#[test]
fn tenant_in_arguments_rejected() {
    let ok = call_once(
        &granted_start(),
        "memory_search",
        json!({"query": "drinks", "tenant": "other"}),
    );

    assert_eq!(
        rejection(&ok),
        "Invalid tool arguments: arguments.tenant: is not allowed"
    );
}
