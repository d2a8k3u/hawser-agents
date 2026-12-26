use hawser_agents_core::Run;
use serde_json::{Value, json};

const RESOLVED_DEFAULTS_FOR_HAIKU_4_5: &str = r#"{"budgets":{"model_calls":50,"steps":25,"tool_calls_per_tool":20},"chain":[{"context_window":200000,"max_output_tokens":8192,"model":"claude-haiku-4-5","provider":"anthropic"}],"retry":{"base_ms":500,"cap_ms":30000,"max_retries":3},"trim_margin_pct":15}"#;

fn tool(name: &str, parameters: Value) -> Value {
    json!({"name": name, "description": "d", "parameters": parameters})
}

fn lookup_tool() -> Value {
    tool("lookup", json!({"type": "object"}))
}

fn start_with(model: &str, tools: Vec<Value>, runtime: Value, input: &str) -> Value {
    json!({
        "type": "start",
        "run_id": "r1",
        "agent": {
            "name": "a",
            "model": model,
            "instructions": "",
            "tools": tools,
            "runtime": runtime,
        },
        "input": input,
    })
}

fn start(model: &str, tools: Vec<Value>, runtime: Value) -> Value {
    start_with(model, tools, runtime, "hi")
}

fn handle(doc: &Value) -> Value {
    let reply = Run::new().handle_json(&serde_json::to_vec(doc).unwrap());
    serde_json::from_str(&reply).unwrap()
}

fn entries(doc: &Value) -> Vec<String> {
    let reply = handle(doc);
    reply["ok"]["entries"]
        .as_array()
        .unwrap_or_else(|| panic!("start rejected: {reply}"))
        .iter()
        .map(|entry| entry.as_str().unwrap().to_owned())
        .collect()
}

fn run_started(doc: &Value) -> String {
    entries(doc).swap_remove(0)
}

fn resolved_runtime(doc: &Value) -> Value {
    let entry: Value = serde_json::from_str(&run_started(doc)).unwrap();
    entry["agent"]["runtime"].clone()
}

fn chain(doc: &Value) -> Vec<Value> {
    resolved_runtime(doc)["chain"].as_array().unwrap().clone()
}

fn invalid_input_message(doc: &Value) -> String {
    let reply = handle(doc);
    assert_eq!(
        reply["error"]["kind"], "invalid_input",
        "expected invalid_input for {doc}, got {reply}"
    );
    reply["error"]["message"].as_str().unwrap().to_owned()
}

fn assert_rejected_at(doc: &Value, path: &str) {
    let message = invalid_input_message(doc);
    assert!(
        message.starts_with(&format!("{path}: ")),
        "message {message:?} does not name {path}"
    );
}

#[test]
fn routes_prefix_and_bare_names() {
    let runtime = json!({
        "fallback": ["gpt-5.5", "o3", "claude-sonnet-4-5", "anthropic:x"],
        "models": {
            "openai:my-model": {"context_window": 100000},
            "o3": {"context_window": 200000},
            "anthropic:x": {"context_window": 50000},
        },
    });

    let routed: Vec<(String, String)> = chain(&start("openai:my-model", vec![], runtime))
        .iter()
        .map(|entry| {
            (
                entry["provider"].as_str().unwrap().to_owned(),
                entry["model"].as_str().unwrap().to_owned(),
            )
        })
        .collect();

    let expected = [
        ("openai", "my-model"),
        ("openai", "gpt-5.5"),
        ("openai", "o3"),
        ("anthropic", "claude-sonnet-4-5"),
        ("anthropic", "x"),
    ]
    .map(|(provider, model)| (provider.to_owned(), model.to_owned()));
    assert_eq!(routed, expected);
}

#[test]
fn unresolvable_model_is_invalid_input() {
    let window = |model: &str| json!({"models": {model: {"context_window": 100000}}});

    for model in ["llama-3", "omega", "openai:"] {
        let message = invalid_input_message(&start(model, vec![], window(model)));
        assert_eq!(
            message, "agent.model: cannot resolve provider; use provider:name",
            "model {model}"
        );
    }
    assert_rejected_at(
        &start(
            "gpt-5.5",
            vec![],
            json!({"fallback": ["llama-3"], "models": {"llama-3": {"context_window": 100000}}}),
        ),
        "agent.runtime.fallback[0]",
    );
}

#[test]
fn window_table_longest_key_and_family() {
    let window_of = |model: &str| {
        let [entry] = chain(&start(model, vec![], json!({}))).try_into().unwrap();
        (
            entry["context_window"].as_u64().unwrap(),
            entry["max_output_tokens"].as_u64().unwrap(),
        )
    };

    assert_eq!(window_of("claude-opus-4-5-20251101"), (200_000, 8_192));
    assert_eq!(window_of("claude-opus-5-5"), (1_000_000, 8_192));
    assert_eq!(window_of("anthropic:claude-opus-4-7"), (1_000_000, 8_192));
    assert_rejected_at(&start("claude-opus-50", vec![], json!({})), "agent.model");
}

#[test]
fn openai_rows_exact_or_dated_only() {
    let [entry] = chain(&start("gpt-5.5-2026-01-01", vec![], json!({})))
        .try_into()
        .unwrap();
    assert_eq!(entry["context_window"], 1_050_000);

    for model in [
        "gpt-5.5-pro",
        "gpt-6",
        "gpt-5.5-2026-1-01",
        "gpt-5.5-2026-01-0x",
    ] {
        let message = invalid_input_message(&start(model, vec![], json!({})));
        assert!(
            message.starts_with("agent.model: unknown context window"),
            "model {model}: {message}"
        );
    }
}

#[test]
fn defaults_fill_resolved_form() {
    let runtime = resolved_runtime(&start("claude-haiku-4-5", vec![], json!({})));

    assert_eq!(
        serde_json::to_string(&runtime).unwrap(),
        RESOLVED_DEFAULTS_FOR_HAIKU_4_5
    );
}

#[test]
fn reasoning_effort_only_with_tools() {
    let head_of = |model: &str, tools: Vec<Value>, runtime: Value| {
        chain(&start(model, tools, runtime)).swap_remove(0)
    };
    let custom_window = json!({"models": {"openai:custom": {"context_window": 100000}}});

    assert_eq!(
        head_of("gpt-5.5", vec![lookup_tool()], json!({}))["reasoning_effort"],
        "none"
    );
    assert_eq!(
        head_of("gpt-5.5", vec![], json!({})).get("reasoning_effort"),
        None
    );
    assert_eq!(
        head_of("openai:custom", vec![lookup_tool()], custom_window).get("reasoning_effort"),
        None
    );
}

const RESPONSES_TOOLS_MODELS: [&str; 6] = [
    "gpt-6-astra",
    "gpt-6.1-sol",
    "gpt-6.1-terra",
    "gpt-6.2-astra",
    "gpt-6.2-sol",
    "gpt-6.2-sol-2026-11-13",
];

fn model_call_path(doc: &Value) -> String {
    let reply = handle(doc);
    let effects = reply["ok"]["effects"]
        .as_array()
        .unwrap_or_else(|| panic!("start rejected: {reply}"));
    let [effect] = effects.as_slice() else {
        panic!("expected one effect, got {reply}");
    };
    assert_eq!(effect["type"], "model_call");
    effect["http"]["path"].as_str().unwrap().to_owned()
}

#[test]
fn responses_rows_with_tools_route_to_responses() {
    for model in RESPONSES_TOOLS_MODELS {
        let doc = start(model, vec![lookup_tool()], json!({}));
        let [head] = chain(&doc).try_into().unwrap();

        assert_eq!(head["api"], "responses", "{model}");
        assert_eq!(head.get("reasoning_effort"), None, "{model}");
        assert_eq!(model_call_path(&doc), "/responses", "{model}");
    }
}

#[test]
fn responses_rows_without_tools_stay_on_chat() {
    for model in RESPONSES_TOOLS_MODELS {
        let doc = start(model, vec![], json!({}));
        let [head] = chain(&doc).try_into().unwrap();

        assert_eq!(head.get("api"), None, "{model}");
        assert_eq!(model_call_path(&doc), "/chat/completions", "{model}");
    }
}

#[test]
fn chat_effort_rows_unchanged() {
    for model in ["gpt-5.5", "gpt-6-luna"] {
        let [head] = chain(&start(model, vec![lookup_tool()], json!({})))
            .try_into()
            .unwrap();

        assert_eq!(head["reasoning_effort"], "none", "{model}");
        assert_eq!(head.get("api"), None, "{model}");
    }
}

fn resolved_head(head: Value) -> Value {
    json!({
        "budgets": {"model_calls": 50, "steps": 25, "tool_calls_per_tool": 20},
        "chain": [head],
        "retry": {"base_ms": 500, "cap_ms": 30000, "max_retries": 3},
        "trim_margin_pct": 15,
    })
}

#[test]
fn chain_api_parse_rejects() {
    let sol = |extra: Value| {
        let mut head = json!({"context_window": 1050000, "max_output_tokens": 8192, "model": "gpt-6.2-sol", "provider": "openai"});
        head.as_object_mut()
            .unwrap()
            .extend(extra.as_object().unwrap().clone());
        start("gpt-6.2-sol", vec![lookup_tool()], resolved_head(head))
    };
    let anthropic_responses = start(
        "claude-haiku-4-5",
        vec![lookup_tool()],
        resolved_head(
            json!({"api": "responses", "context_window": 200000, "max_output_tokens": 8192, "model": "claude-haiku-4-5", "provider": "anthropic"}),
        ),
    );

    let cases = [
        (
            sol(json!({"api": "chat"})),
            "agent.runtime.chain[0].api: must be responses",
        ),
        (
            anthropic_responses,
            "agent.runtime.chain[0].api: needs provider openai",
        ),
        (
            sol(json!({"api": "responses", "reasoning_effort": "none"})),
            "agent.runtime.chain[0].reasoning_effort: is not used with api responses",
        ),
    ];
    for (doc, message) in cases {
        assert_eq!(invalid_input_message(&doc), message, "{doc}");
    }
}

#[test]
fn resolved_responses_entry_round_trips() {
    let first = start(
        "gpt-6.2-sol",
        vec![lookup_tool()],
        json!({"fallback": ["gpt-6.1-terra"]}),
    );
    let resolved = resolved_runtime(&first);
    assert_eq!(resolved["chain"][1]["api"], "responses");

    let second = start("gpt-6.2-sol", vec![lookup_tool()], resolved);
    assert_eq!(run_started(&second), run_started(&first));

    let resume = json!({"type": "resume", "journal": entries(&first)});
    assert!(handle(&resume).get("ok").is_some(), "{}", handle(&resume));
}

#[test]
fn resolved_form_is_idempotent() {
    let input_form = json!({
        "budgets": {"steps": 3, "tokens": 1000},
        "fallback": ["anthropic:claude-haiku-5"],
        "models": {"gpt-5.5": {"max_output_tokens": 4096}},
        "retry": {"max_retries": 0},
        "trim_margin_pct": 0,
    });
    let first = start("gpt-5.5", vec![lookup_tool()], input_form);
    let resolved = resolved_runtime(&first);
    assert_eq!(resolved["budgets"]["steps"], 3);
    assert_eq!(resolved["budgets"]["tokens"], 1000);
    assert_eq!(resolved["chain"][0]["max_output_tokens"], 4096);
    assert_eq!(resolved["retry"]["max_retries"], 0);
    assert_eq!(resolved["trim_margin_pct"], 0);

    let second = start("gpt-5.5", vec![lookup_tool()], resolved);
    assert_eq!(run_started(&second), run_started(&first));

    let resume = json!({"type": "resume", "journal": entries(&first)});
    assert!(handle(&resume).get("ok").is_some(), "{}", handle(&resume));

    let astra_chain = json!({
        "budgets": {"model_calls": 50, "steps": 25, "tool_calls_per_tool": 20},
        "chain": [{"context_window": 1050000, "max_output_tokens": 8192, "model": "gpt-6-astra", "provider": "openai"}],
        "retry": {"base_ms": 500, "cap_ms": 30000, "max_retries": 3},
        "trim_margin_pct": 15,
    });
    assert_eq!(
        chain(&start("gpt-6-astra", vec![lookup_tool()], astra_chain)).len(),
        1
    );
}

#[test]
fn resolved_form_forbids_fallback_and_models() {
    let resolved: Value = serde_json::from_str(RESOLVED_DEFAULTS_FOR_HAIKU_4_5).unwrap();
    let with = |key: &str, value: Value| {
        let mut runtime = resolved.clone();
        runtime[key] = value;
        start("claude-haiku-4-5", vec![], runtime)
    };
    let without = |key: &str| {
        let mut runtime = resolved.clone();
        runtime.as_object_mut().unwrap().remove(key);
        start("claude-haiku-4-5", vec![], runtime)
    };
    let with_head = |member: &str, value: Value| {
        let mut runtime = resolved.clone();
        runtime["chain"][0][member] = value;
        start("claude-haiku-4-5", vec![], runtime)
    };

    let cases = [
        (with("fallback", json!([])), "agent.runtime.fallback"),
        (with("models", json!({})), "agent.runtime.models"),
        (without("retry"), "agent.runtime.retry"),
        (without("trim_margin_pct"), "agent.runtime.trim_margin_pct"),
        (
            with_head("model", json!("claude-haiku-5")),
            "agent.runtime.chain[0].model",
        ),
        (
            with_head("provider", json!("openai")),
            "agent.runtime.chain[0].provider",
        ),
        (
            with_head("reasoning_effort", json!("low")),
            "agent.runtime.chain[0].reasoning_effort",
        ),
        (with("chain", json!([])), "agent.runtime.chain"),
    ];
    for (doc, path) in cases {
        assert_rejected_at(&doc, path);
    }
}

#[test]
fn runtime_bounds_rejected() {
    let haiku = |runtime: Value| start("claude-haiku-4-5", vec![], runtime);
    let custom = |model_settings: Value| {
        start(
            "anthropic:custom",
            vec![],
            json!({"models": {"anthropic:custom": model_settings}}),
        )
    };

    let rejected = [
        (
            haiku(json!({"budgets": {"steps": 0}})),
            "agent.runtime.budgets.steps",
        ),
        (
            haiku(json!({"budgets": {"model_calls": 0}})),
            "agent.runtime.budgets.model_calls",
        ),
        (
            haiku(json!({"budgets": {"tool_calls_per_tool": 0}})),
            "agent.runtime.budgets.tool_calls_per_tool",
        ),
        (
            haiku(json!({"budgets": {"tokens": 0}})),
            "agent.runtime.budgets.tokens",
        ),
        (
            haiku(json!({"retry": {"base_ms": 0}})),
            "agent.runtime.retry.base_ms",
        ),
        (
            haiku(json!({"retry": {"base_ms": 500, "cap_ms": 499}})),
            "agent.runtime.retry.cap_ms",
        ),
        (
            haiku(json!({"trim_margin_pct": 100})),
            "agent.runtime.trim_margin_pct",
        ),
        (
            haiku(json!({"fallback": [""]})),
            "agent.runtime.fallback[0]",
        ),
        (
            haiku(json!({"budgets": {"steps": -1}})),
            "agent.runtime.budgets.steps",
        ),
        (haiku(json!({"chain_typo": []})), "agent.runtime.chain_typo"),
        (
            custom(json!({"context_window": 4096, "max_output_tokens": 4096})),
            "agent.runtime.models.anthropic:custom",
        ),
        (
            custom(json!({"context_window": 100000, "max_output_tokens": 0})),
            "agent.runtime.models.anthropic:custom.max_output_tokens",
        ),
        (
            custom(json!({"context_window": 100000, "timeout_s": 5})),
            "agent.runtime.models.anthropic:custom.timeout_s",
        ),
    ];
    for (doc, path) in rejected {
        assert_rejected_at(&doc, path);
    }

    let accepted = [
        haiku(json!({"retry": {"base_ms": 1, "cap_ms": 1}})),
        haiku(
            json!({"budgets": {"steps": 1, "model_calls": 1, "tool_calls_per_tool": 1, "tokens": 1}}),
        ),
        haiku(json!({"trim_margin_pct": 99})),
        custom(json!({"context_window": 4097, "max_output_tokens": 4096})),
    ];
    for doc in accepted {
        assert_eq!(chain(&doc).len(), 1, "{doc}");
    }
}

#[test]
fn runtime_start_rules() {
    let haiku =
        |tools: Vec<Value>, input: &str| start_with("claude-haiku-4-5", tools, json!({}), input);
    let nested_enum = |depth: usize| {
        let arrays = depth - 1;
        let text = format!(r#"{{"enum":{}{}}}"#, "[".repeat(arrays), "]".repeat(arrays));
        serde_json::from_str::<Value>(&text).unwrap()
    };
    let name_of_length = |length: usize| "n".repeat(length);

    assert_eq!(
        invalid_input_message(&haiku(vec![], " \n\t")),
        "input: must not be blank"
    );
    assert_rejected_at(
        &haiku(vec![tool(&name_of_length(65), json!({}))], "hi"),
        "agent.tools[0].name",
    );
    assert_rejected_at(
        &haiku(vec![tool("a.b", json!({}))], "hi"),
        "agent.tools[0].name",
    );
    assert_eq!(
        invalid_input_message(&haiku(vec![tool("t", nested_enum(65))], "hi")),
        "agent.tools[0].parameters: exceeds 64 nesting levels"
    );
    assert_eq!(
        invalid_input_message(&haiku(vec![tool("t", json!({"oneOf": []}))], "hi")),
        "agent.tools[0].parameters.oneOf: unsupported schema keyword"
    );
    let accepted = haiku(
        vec![
            tool(&name_of_length(64), json!({})),
            tool("t", nested_enum(64)),
        ],
        "hi",
    );
    assert_eq!(chain(&accepted).len(), 1);

    let mut v0 = haiku(
        vec![tool("t", nested_enum(65)), tool("u", json!({"oneOf": []}))],
        " ",
    );
    v0["agent"].as_object_mut().unwrap().remove("runtime");
    assert_eq!(entries(&v0).len(), 2);
}

fn version_1(mut doc: Value) -> Value {
    doc["v"] = json!(1);
    doc["tenant"] = json!("acme");
    doc
}

#[test]
fn routing_table() {
    let routed = |doc: &Value| -> Vec<(String, String, u64, u64)> {
        chain(doc)
            .iter()
            .map(|entry| {
                (
                    entry["provider"].as_str().unwrap().to_owned(),
                    entry["model"].as_str().unwrap().to_owned(),
                    entry["context_window"].as_u64().unwrap(),
                    entry["max_output_tokens"].as_u64().unwrap(),
                )
            })
            .collect()
    };
    let longest_id = "a".repeat(64);
    let prefixed_longest_id = format!("gemini:{longest_id}");
    let runtime = json!({
        "fallback": ["gemini:gemini-3.5-flash", "gemini-4-carbon", "local:llama3", prefixed_longest_id],
        "models": {
            "local:llama3": {"context_window": 8192, "max_output_tokens": 2048},
            prefixed_longest_id.as_str(): {"context_window": 100000},
        },
    });

    let expected = [
        ("gemini", "gemini-3.5-flash", 1_048_576, 8_192),
        ("gemini", "gemini-3.5-flash", 1_048_576, 8_192),
        ("gemini", "gemini-4-carbon", 1_048_576, 8_192),
        ("local", "llama3", 8_192, 2_048),
        ("gemini", longest_id.as_str(), 100_000, 8_192),
    ]
    .map(|(provider, model, window, output)| {
        (provider.to_owned(), model.to_owned(), window, output)
    });
    assert_eq!(
        routed(&version_1(start("gemini-3.5-flash", vec![], runtime))),
        expected
    );

    let with_window = |model: &str| json!({"models": {model: {"context_window": 100000}}});
    let too_long_id = format!("gemini:{}", "a".repeat(65));
    let rejected = [
        (
            version_1(start("local:x", vec![], json!({}))),
            "agent.model: unknown context window; set context_window in agent.runtime.models",
        ),
        (
            version_1(start("gemini-3.5-flash-001", vec![], json!({}))),
            "agent.model: unknown context window; set context_window in agent.runtime.models",
        ),
        (
            version_1(start(
                "gemini-4-live-x",
                vec![],
                with_window("gemini-4-live-x"),
            )),
            "agent.model: model is available on the Live API only, a realtime audio session; the SDK calls models one request at a time",
        ),
        (
            version_1(start("gemini:Bad_Id", vec![], with_window("gemini:Bad_Id"))),
            "agent.model: Gemini model id must be 1 to 64 characters of a-z 0-9 . -",
        ),
        (
            version_1(start(&too_long_id, vec![], with_window(&too_long_id))),
            "agent.model: Gemini model id must be 1 to 64 characters of a-z 0-9 . -",
        ),
        (
            start("gemini-3.5-flash", vec![], json!({})),
            r#"agent.model: requires "v":1"#,
        ),
        (
            start(
                "claude-haiku-4-5",
                vec![],
                json!({"fallback": ["local:llama3"], "models": {"local:llama3": {"context_window": 100000}}}),
            ),
            r#"agent.runtime.fallback[0]: requires "v":1"#,
        ),
    ];
    for (doc, message) in rejected {
        assert_eq!(invalid_input_message(&doc), message, "{doc}");
    }

    let resolved_with = |model: &str| {
        json!({
            "budgets": {"model_calls": 50, "steps": 25, "tool_calls_per_tool": 20},
            "chain": [{"context_window": 1048576, "max_output_tokens": 8192, "model": model, "provider": "gemini"}],
            "retry": {"base_ms": 500, "cap_ms": 30000, "max_retries": 3},
            "trim_margin_pct": 15,
        })
    };
    assert_eq!(
        chain(&version_1(start(
            "gemini-3.5-flash",
            vec![],
            resolved_with("gemini-3.5-flash")
        )))
        .len(),
        1
    );
    assert_rejected_at(
        &version_1(start("gemini:a/b", vec![], resolved_with("a/b"))),
        "agent.runtime.chain[0].model",
    );
    assert_rejected_at(
        &start(
            "gemini-3.5-flash",
            vec![],
            resolved_with("gemini-3.5-flash"),
        ),
        "agent.runtime.chain[0].provider",
    );
}

#[test]
fn run_started_journals_resolved_runtime() {
    let doc = start(
        "claude-haiku-4-5",
        vec![],
        json!({"fallback": [], "models": {"claude-haiku-4-5": {}}}),
    );

    let expected = format!(
        r#"{{"agent":{{"instructions":"","model":"claude-haiku-4-5","name":"a","runtime":{RESOLVED_DEFAULTS_FOR_HAIKU_4_5},"tools":[]}},"input":"hi","run_id":"r1","seq":0,"type":"run_started","v":0}}"#
    );
    assert_eq!(run_started(&doc), expected);
}
