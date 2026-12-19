use std::collections::BTreeSet;
use std::fs;
use std::path::PathBuf;
use std::process::Command;

use hawser_agents_core::agent_file::{self, FILE_KEYS, FILE_KEYS_V2, Format, SCHEMA_VERSIONS};
use hawser_agents_core::call_json;
use hawser_agents_core::protocol::{CoreError, ErrorKind};
use serde_json::{Value, json};

const HOST_TOOLS: [&str; 2] = ["lookup_order", "search_docs"];
const HOST_SERVERS: [&str; 1] = ["docs"];
const HOST_MEMORIES: [&str; 1] = ["notes"];
const FORMATS: [Format; 2] = [Format::Json, Format::Yaml];
const MODEL: &str = "anthropic:claude-sonnet-5";
const SYSTEM_YAML: &str = r#"
schema_version: 2
name: router
model: anthropic:claude-sonnet-5
instructions: Route the request.
as_tools:
  - agent: researcher
    description: Research a question
handoffs: [billing]
agents:
  researcher:
    model: anthropic:claude-sonnet-5
    tools: [search_docs]
    memory:
      name: notes
      namespace: research
  billing:
    model: openai:gpt-5.5
    tools: [lookup_order]
    as_tools:
      - agent: researcher
        name: ask_research
        description: Ask research
        parameters:
          type: object
          properties:
            question: {type: string}
          required: [question]
          additionalProperties: false
    handoffs: [router]
"#;
const TEXT_MAX_BYTES: usize = 1024 * 1024;
const DEPTH_MAX: usize = 64;
const DEPTH_ABOVE_ARGS: usize = 4;
const DEPTH_ABOVE_SUB_AGENT_ARGS: usize = 6;
const SCHEMA_FILE_PREFIX: &str = "agent-file-v";
const SCHEMA_FILE_SUFFIX: &str = ".schema.json";

fn repo_path(relative: &str) -> PathBuf {
    PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("../..")
        .join(relative)
}

fn read_repo_file(relative: &str) -> String {
    fs::read_to_string(repo_path(relative)).unwrap()
}

fn load(format: Format, text: &str) -> String {
    agent_file::load(format, text, &HOST_TOOLS, &HOST_SERVERS, &HOST_MEMORIES)
        .unwrap_or_else(|error| panic!("{format:?} rejected: {}", error.message))
        .as_str()
        .to_owned()
}

fn failure(format: Format, text: &str) -> CoreError {
    agent_file::load(format, text, &HOST_TOOLS, &HOST_SERVERS, &HOST_MEMORIES).expect_err("loaded")
}

fn rejection(format: Format, text: &str) -> String {
    let error = failure(format, text);
    assert_eq!(error.kind, ErrorKind::InvalidInput, "{}", error.message);
    error.message
}

fn assert_failures(cases: &[(&str, Value, ErrorKind, &str)]) {
    for (case, file, kind, expected) in cases {
        let text = serde_json::to_string(file).unwrap();
        for format in FORMATS {
            let error = failure(format, &text);
            assert_eq!(
                (error.kind, error.message.as_str()),
                (*kind, *expected),
                "{case} {format:?}"
            );
        }
    }
}

fn minimal() -> Value {
    json!({"schema_version": 1, "name": "helper", "model": MODEL})
}

fn system() -> Value {
    json!({
        "schema_version": 2,
        "name": "router",
        "model": MODEL,
        "instructions": "Route the request.",
        "as_tools": [{"agent": "researcher", "description": "Research a question"}],
        "handoffs": ["billing"],
        "agents": {
            "researcher": {
                "model": MODEL,
                "tools": ["search_docs"],
                "memory": {"name": "notes", "namespace": "research"},
            },
            "billing": {
                "model": "openai:gpt-5.5",
                "tools": ["lookup_order"],
                "as_tools": [{
                    "agent": "researcher",
                    "name": "ask_research",
                    "description": "Ask research",
                    "parameters": {
                        "type": "object",
                        "properties": {"question": {"type": "string"}},
                        "required": ["question"],
                        "additionalProperties": false,
                    },
                }],
                "handoffs": ["router"],
            },
        },
    })
}

fn system_with(pointer: &str, value: Value) -> Value {
    let mut file = system();
    if let Some(slot) = file.pointer_mut(pointer) {
        *slot = value;
        return file;
    }
    let (parent, key) = pointer.rsplit_once('/').unwrap();
    file.pointer_mut(parent).unwrap()[key] = value;
    file
}

fn sub_agent(extra: Value) -> Value {
    let mut agent = json!({"model": MODEL});
    agent
        .as_object_mut()
        .unwrap()
        .extend(extra.as_object().unwrap().clone());
    agent
}

fn workflow_file(workflow: Value) -> Value {
    json!({
        "schema_version": 2,
        "agents": {"writer": sub_agent(json!({}))},
        "workflows": {"w": workflow},
    })
}

fn as_tool_chain(length: usize) -> Value {
    let agents: serde_json::Map<String, Value> = (1..=length)
        .map(|link| {
            let as_tools = if link < length {
                json!([{"agent": format!("a{}", link + 1), "description": "next"}])
            } else {
                json!([])
            };
            (format!("a{link}"), sub_agent(json!({"as_tools": as_tools})))
        })
        .collect();
    Value::Object(agents)
}

fn with(key: &str, value: Value) -> Value {
    let mut file = minimal();
    file[key] = value;
    file
}

fn without_schema_version_value(mut file: Value) -> Value {
    file.as_object_mut().unwrap().remove("schema_version");
    file
}

fn without_schema_version(file: Value) -> String {
    serde_json::to_string(&without_schema_version_value(file)).unwrap()
}

fn nested_items_schema(depth: usize) -> Value {
    (1..depth).fold(json!({}), |inner, _| json!({ "items": inner }))
}

fn with_args_depth(depth: usize) -> Value {
    let args = nested_items_schema(depth - DEPTH_ABOVE_ARGS);
    with(
        "permissions",
        json!({"allow": [{"tool": "search_docs", "args": args}], "deny": []}),
    )
}

fn sized(bytes: usize) -> String {
    let overhead = serde_json::to_string(&with("instructions", json!("")))
        .unwrap()
        .len();
    serde_json::to_string(&with("instructions", json!("a".repeat(bytes - overhead)))).unwrap()
}

#[test]
fn json_yaml_same_doc() {
    let json_text = read_repo_file("conformance/governance/agents/full.json");
    let yaml_text = read_repo_file("conformance/governance/agents/full.yaml");
    let expected = without_schema_version(serde_json::from_str(&json_text).unwrap());

    let from_json = load(Format::Json, &json_text);
    let from_yaml = load(Format::Yaml, &yaml_text);

    assert_eq!(from_json, expected);
    assert_eq!(from_yaml, from_json);
}

#[test]
fn every_key_round_trips() {
    let cases = [
        ("fallback", json!(["openai:gpt-5.5"])),
        ("instructions", json!("Answer briefly.")),
        ("tools", json!(["search_docs"])),
        (
            "permissions",
            json!({"allow": [{"tool": "search_docs"}, {"tool": "docs/*"}], "deny": []}),
        ),
        ("budgets", json!({"steps": 5, "tokens": 1000})),
        (
            "retry",
            json!({"base_ms": 100, "cap_ms": 1000, "max_retries": 2}),
        ),
        ("trim_margin_pct", json!(20)),
        (
            "models",
            json!({"anthropic:claude-sonnet-5": {"max_output_tokens": 4096}}),
        ),
        ("mcp_servers", json!(["docs"])),
    ];
    for (key, value) in cases {
        let file = with(key, value);
        let text = serde_json::to_string(&file).unwrap();
        for format in FORMATS {
            assert_eq!(
                load(format, &text),
                without_schema_version(file.clone()),
                "{key} {format:?}"
            );
        }
    }
}

#[test]
fn fr18_errors() {
    let args_path = format!("permissions.allow[0].args{}", ".items".repeat(60));
    let too_deep = serde_json::to_string(&with_args_depth(DEPTH_MAX + 1)).unwrap();
    let yaml_duplicate = "schema_version: 1\nname: a\nmodel: anthropic:claude-sonnet-5\nname: b\n";
    let json_duplicate =
        r#"{"schema_version":1,"name":"a","model":"anthropic:claude-sonnet-5","name":"b"}"#;
    let text_of = |file: Value| serde_json::to_string(&file).unwrap();
    let cases = [
        (
            "version 3",
            Format::Json,
            text_of(with("schema_version", json!(3))),
            "schema_version: unsupported version; supported: 1, 2".to_owned(),
        ),
        (
            "unknown key",
            Format::Json,
            text_of(with("color", json!("blue"))),
            "color: unknown field".to_owned(),
        ),
        (
            "url",
            Format::Json,
            text_of(with("url", json!("https://example.com/mcp"))),
            "url: unknown field".to_owned(),
        ),
        (
            "bearer_env",
            Format::Json,
            text_of(with("bearer_env", json!("DOCS_TOKEN"))),
            "bearer_env: unknown field".to_owned(),
        ),
        (
            "api_key",
            Format::Json,
            text_of(with("api_key", json!("placeholder"))),
            "api_key: unknown field".to_owned(),
        ),
        (
            "missing tool",
            Format::Json,
            text_of(with("tools", json!(["search_docs", "drop_tables"]))),
            "tools[1]: must name a host tool".to_owned(),
        ),
        (
            "missing server",
            Format::Json,
            text_of(with("mcp_servers", json!(["files"]))),
            "mcp_servers[0]: must name a host MCP server".to_owned(),
        ),
        (
            "duplicate key json",
            Format::Json,
            json_duplicate.to_owned(),
            "name: duplicate key".to_owned(),
        ),
        (
            "duplicate key yaml",
            Format::Yaml,
            yaml_duplicate.to_owned(),
            "name: duplicate key".to_owned(),
        ),
        (
            "1 MiB + 1",
            Format::Json,
            sized(TEXT_MAX_BYTES + 1),
            "document: must be at most 1048576 bytes".to_owned(),
        ),
        (
            "depth 65 json",
            Format::Json,
            too_deep.clone(),
            format!("{args_path}: exceeds 64 nesting levels"),
        ),
        (
            "depth 65 yaml",
            Format::Yaml,
            too_deep,
            format!("{args_path}: exceeds 64 nesting levels"),
        ),
    ];
    for (case, format, text, expected) in cases {
        let message = rejection(format, &text);
        assert!(message.starts_with(&expected), "{case}: {message}");
    }
    let deepest_allowed = serde_json::to_string(&with_args_depth(DEPTH_MAX)).unwrap();
    for format in FORMATS {
        load(format, &deepest_allowed);
    }
    load(Format::Json, &sized(TEXT_MAX_BYTES));
}

#[test]
fn invalid_runtime_named_at_file_key() {
    let text = serde_json::to_string(&with("budgets", json!({"steps": 0}))).unwrap();

    for format in FORMATS {
        assert_eq!(
            rejection(format, &text),
            "budgets.steps: must be at least 1",
            "{format:?}"
        );
    }
}

#[test]
fn call_json_loads_agent_file() {
    let yaml_text = read_repo_file("conformance/governance/agents/full.yaml");
    let call = |format: &str, text: &str| -> Value {
        let input = json!({
            "type": "load_agent_file",
            "format": format,
            "text": text,
            "tools": HOST_TOOLS,
            "mcp_servers": HOST_SERVERS,
        });
        serde_json::from_str(&call_json(&serde_json::to_vec(&input).unwrap())).unwrap()
    };
    let expected: Value = serde_json::from_str(&load(Format::Yaml, &yaml_text)).unwrap();

    assert_eq!(
        call("yaml", &yaml_text),
        json!({"ok": {"agent_file": expected}})
    );
    assert_eq!(
        call("toml", &yaml_text),
        json!({"error": {"kind": "invalid_input", "message": "format: must be json or yaml"}})
    );
    let with_memories = json!({
        "type": "load_agent_file",
        "format": "yaml",
        "text": SYSTEM_YAML,
        "tools": HOST_TOOLS,
        "mcp_servers": HOST_SERVERS,
        "memories": HOST_MEMORIES,
    });
    let answer: Value =
        serde_json::from_str(&call_json(&serde_json::to_vec(&with_memories).unwrap())).unwrap();
    assert_eq!(
        answer,
        json!({"ok": {"agent_file": without_schema_version_value(system())}})
    );
    assert_eq!(
        call("yaml", SYSTEM_YAML),
        json!({"error": {
            "kind": "invalid_input",
            "message": "agents.researcher.memory.name: must name a host memory",
        }})
    );
}

#[test]
fn schema_files_match_supported_versions() {
    let schema_versions: BTreeSet<u64> = fs::read_dir(repo_path("schemas"))
        .unwrap()
        .filter_map(|entry| {
            let name = entry.unwrap().file_name().into_string().unwrap();
            name.strip_prefix(SCHEMA_FILE_PREFIX)?
                .strip_suffix(SCHEMA_FILE_SUFFIX)
                .map(|version| version.parse().unwrap())
        })
        .collect();

    assert_eq!(schema_versions, BTreeSet::from(SCHEMA_VERSIONS));
    for version in SCHEMA_VERSIONS {
        assert_eq!(
            schema(version)["properties"]["schema_version"]["const"],
            version
        );
    }
    let keys_by_version = [(1, &FILE_KEYS[..]), (2, &FILE_KEYS_V2[..])];
    for (version, keys) in keys_by_version {
        let schema = schema(version);
        let properties: BTreeSet<&str> = schema["properties"]
            .as_object()
            .unwrap()
            .keys()
            .map(String::as_str)
            .collect();
        assert_eq!(
            properties,
            keys.iter().copied().collect(),
            "version {version}"
        );
    }
}

fn schema(version: u64) -> Value {
    serde_json::from_str(&read_repo_file(&format!(
        "schemas/{SCHEMA_FILE_PREFIX}{version}{SCHEMA_FILE_SUFFIX}"
    )))
    .unwrap()
}

#[test]
fn v2_multi_agent_loads() {
    let expected = without_schema_version(system());

    let from_json = load(Format::Json, &serde_json::to_string(&system()).unwrap());
    let from_yaml = load(Format::Yaml, SYSTEM_YAML);

    assert_eq!(from_json, expected);
    assert_eq!(from_yaml, from_json);
}

#[test]
fn v2_workflow_only_loads() {
    let file = workflow_file(json!({
        "mcp_servers": ["docs"],
        "steps": [
            {"kind": "agent", "id": "draft", "agent": "writer", "input": "/input"},
            {"kind": "tool", "id": "search", "tool": "docs__search", "input": "/steps/draft"},
            {"kind": "tool", "id": "order", "tool": "lookup_order", "input": "/input"},
        ],
    }));
    let text = serde_json::to_string(&file).unwrap();

    for format in FORMATS {
        assert_eq!(
            load(format, &text),
            without_schema_version(file.clone()),
            "{format:?}"
        );
    }
    let no_system = "document: must define an agent or a workflow";
    assert_failures(&[
        (
            "nothing",
            json!({"schema_version": 2}),
            ErrorKind::InvalidInput,
            no_system,
        ),
        (
            "empty workflows",
            json!({"schema_version": 2, "workflows": {}}),
            ErrorKind::InvalidInput,
            no_system,
        ),
        (
            "agents only",
            json!({"schema_version": 2, "agents": {"writer": sub_agent(json!({}))}}),
            ErrorKind::InvalidInput,
            no_system,
        ),
    ]);
}

#[test]
fn v2_names() {
    let name_rule = "must be 1 to 48 characters of A-Z a-z 0-9 _ -";
    let mut bad_agent_key = system();
    bad_agent_key["agents"]["bad name"] = sub_agent(json!({}));
    let mut bad_workflow_key = workflow_file(json!({}));
    bad_workflow_key["workflows"] = json!({"bad name": {"steps": []}});
    assert_failures(&[
        (
            "root name",
            system_with("/name", json!("router one")),
            ErrorKind::InvalidInput,
            &format!("name: {name_rule}"),
        ),
        (
            "agents key",
            bad_agent_key,
            ErrorKind::InvalidInput,
            &format!("agents.bad name: {name_rule}"),
        ),
        (
            "root repeated",
            system_with("/agents/router", sub_agent(json!({}))),
            ErrorKind::InvalidInput,
            "agents.router: must not repeat the root agent name",
        ),
        (
            "name inside agent",
            system_with("/agents/billing/name", json!("billing")),
            ErrorKind::InvalidInput,
            "agents.billing.name: unknown field",
        ),
        (
            "workflows key",
            bad_workflow_key,
            ErrorKind::InvalidInput,
            &format!("workflows.bad name: {name_rule}"),
        ),
    ]);
}

#[test]
fn missing_reference() {
    assert_failures(&[
        (
            "root as_tool",
            system_with("/as_tools/0/agent", json!("ghost")),
            ErrorKind::InvalidInput,
            "as_tools[0].agent: must name an agents entry",
        ),
        (
            "root handoff",
            system_with("/handoffs/0", json!("ghost")),
            ErrorKind::InvalidInput,
            "handoffs[0]: must name an agents entry",
        ),
        (
            "sub-agent as_tool",
            system_with("/agents/billing/as_tools/0/agent", json!("ghost")),
            ErrorKind::InvalidInput,
            "agents.billing.as_tools[0].agent: must name an agents entry",
        ),
    ]);
}

#[test]
fn cycle_in_file() {
    let too_deep = json!({
        "schema_version": 2,
        "name": "router",
        "model": MODEL,
        "as_tools": [{"agent": "a1", "description": "first"}],
        "agents": as_tool_chain(6),
    });
    let step_through = |chain: usize| {
        let mut file = workflow_file(json!({
            "steps": [{"kind": "agent", "id": "s", "agent": "a1", "input": "/input"}],
        }));
        file["agents"] = as_tool_chain(chain);
        file
    };
    let mut unreferenced_loop = workflow_file(json!({
        "steps": [{"kind": "agent", "id": "s", "agent": "writer", "input": "/input"}],
    }));
    unreferenced_loop["agents"]["x"] =
        sub_agent(json!({"as_tools": [{"agent": "y", "description": "loop"}]}));
    unreferenced_loop["agents"]["y"] =
        sub_agent(json!({"as_tools": [{"agent": "x", "description": "loop"}]}));
    assert_failures(&[
        (
            "agents no root or step reaches",
            unreferenced_loop,
            ErrorKind::AgentCycle,
            "agents.y.as_tools[0].agent: as-tool cycle x > y > x",
        ),
        (
            "two sub-agents",
            system_with(
                "/agents/researcher/as_tools",
                json!([{"agent": "billing", "description": "loop"}]),
            ),
            ErrorKind::AgentCycle,
            "agents.billing.as_tools[0].agent: as-tool cycle researcher > billing > researcher",
        ),
        (
            "root to itself",
            system_with("/as_tools/0/agent", json!("router")),
            ErrorKind::AgentCycle,
            "as_tools[0].agent: as-tool cycle router > router",
        ),
        (
            "root chain",
            too_deep,
            ErrorKind::InvalidInput,
            "document: agent_depth_limit: depth 0 plus an as-tool chain of 6 exceeds 5",
        ),
        (
            "step chain",
            step_through(6),
            ErrorKind::InvalidInput,
            "agents.a1: agent_depth_limit: depth 1 plus an as-tool chain of 5 exceeds 5",
        ),
    ]);
    load(
        Format::Json,
        &serde_json::to_string(&step_through(5)).unwrap(),
    );
}

#[test]
fn tree_caps_per_agent() {
    let mut capped = system_with("/max_children", json!(4));
    capped["agents"]["billing"]["max_hops"] = json!(2);
    for format in FORMATS {
        assert_eq!(
            load(format, &serde_json::to_string(&capped).unwrap()),
            without_schema_version(capped.clone()),
            "{format:?}"
        );
    }
    assert_failures(&[
        (
            "root max_children",
            system_with("/max_children", json!(17)),
            ErrorKind::InvalidInput,
            "max_children: must be 1 to 16",
        ),
        (
            "sub-agent max_hops",
            system_with("/agents/billing/max_hops", json!(0)),
            ErrorKind::InvalidInput,
            "agents.billing.max_hops: must be 1 to 8",
        ),
        (
            "v1",
            json!({"schema_version": 1, "name": "helper", "model": MODEL, "max_hops": 2}),
            ErrorKind::InvalidInput,
            "max_hops: unknown field",
        ),
    ]);
}

#[test]
fn memory_binding() {
    assert_failures(&[
        (
            "unbound",
            system_with("/agents/researcher/memory/name", json!("vault")),
            ErrorKind::InvalidInput,
            "agents.researcher.memory.name: must name a host memory",
        ),
        (
            "dsn",
            system_with("/agents/researcher/memory/dsn", json!("placeholder")),
            ErrorKind::InvalidInput,
            "agents.researcher.memory.dsn: unknown field",
        ),
        (
            "namespace",
            system_with("/agents/researcher/memory/namespace", json!("a b")),
            ErrorKind::InvalidInput,
            "agents.researcher.memory.namespace: must be 1 to 64 characters of A-Z a-z 0-9 . _ -",
        ),
    ]);
    let default_namespace = system_with("/agents/researcher/memory", json!({"name": "notes"}));
    load(
        Format::Json,
        &serde_json::to_string(&default_namespace).unwrap(),
    );
}

#[test]
fn workflow_errors_keep_path() {
    let step = |step: Value| json!({"mcp_servers": ["docs"], "steps": [step]});
    let tool_step =
        |tool: &str| json!({"kind": "tool", "id": "s", "tool": tool, "input": "/input"});
    let mut unbound_server = workflow_file(step(tool_step("files__read")));
    unbound_server["workflows"]["w"]["mcp_servers"] = json!(["files"]);
    let mut named_inside = workflow_file(step(tool_step("lookup_order")));
    named_inside["workflows"]["w"]["name"] = json!("w");
    assert_failures(&[
        (
            "unknown step agent",
            workflow_file(step(
                json!({"kind": "agent", "id": "s", "agent": "ghost", "input": "/input"}),
            )),
            ErrorKind::InvalidWorkflow,
            "workflows.w.steps[0].agent: must name an agents entry",
        ),
        (
            "unlisted server",
            workflow_file(step(tool_step("files__read"))),
            ErrorKind::InvalidWorkflow,
            "workflows.w.steps[0].tool: must name a tool of the workflow",
        ),
        (
            "listed server, tool no host can expose",
            workflow_file(step(tool_step("docs__read file"))),
            ErrorKind::InvalidWorkflow,
            "workflows.w.steps[0].tool: must name a tool of the workflow",
        ),
        (
            "unbound server",
            unbound_server,
            ErrorKind::InvalidInput,
            "workflows.w.mcp_servers[0]: must name a host MCP server",
        ),
        (
            "name inside workflow",
            named_inside,
            ErrorKind::InvalidWorkflow,
            "workflows.w.name: unknown field",
        ),
    ]);
}

#[test]
fn size_and_nesting_limits() {
    let instructions_overhead = serde_json::to_string(&system_with("/instructions", json!("")))
        .unwrap()
        .len();
    let oversized = system_with(
        "/instructions",
        json!("a".repeat(TEXT_MAX_BYTES + 1 - instructions_overhead)),
    );
    let args = nested_items_schema(DEPTH_MAX + 1 - DEPTH_ABOVE_SUB_AGENT_ARGS);
    let too_deep = system_with(
        "/agents/researcher/permissions",
        json!({"allow": [{"tool": "search_docs", "args": args}], "deny": []}),
    );
    let args_path = format!(
        "agents.researcher.permissions.allow[0].args{}",
        ".items".repeat(DEPTH_MAX - DEPTH_ABOVE_SUB_AGENT_ARGS)
    );

    assert_eq!(
        rejection(Format::Json, &serde_json::to_string(&oversized).unwrap()),
        "document: must be at most 1048576 bytes"
    );
    let message = rejection(Format::Yaml, &serde_json::to_string(&too_deep).unwrap());
    assert!(
        message.starts_with(&format!("{args_path}: exceeds 64 nesting levels")),
        "{message}"
    );
}

#[test]
fn schema_artifact_checked() {
    let script = repo_path("scripts/check-schemas.sh");
    let passes = |schemas: Option<&std::path::Path>| {
        let mut command = Command::new(&script);
        command.args(schemas);
        command.output().unwrap().status.success()
    };
    let copy = std::env::temp_dir().join(format!("hawser-agents-schemas-{}", std::process::id()));
    fs::create_dir_all(&copy).unwrap();
    for entry in fs::read_dir(repo_path("schemas")).unwrap() {
        let entry = entry.unwrap();
        fs::copy(entry.path(), copy.join(entry.file_name())).unwrap();
    }
    let copied_passes = passes(Some(&copy));
    let v2 = copy.join("agent-file-v2.schema.json");
    let mut bytes = fs::read(&v2).unwrap();
    bytes.push(b'\n');
    fs::write(&v2, bytes).unwrap();
    let changed_passes = passes(Some(&copy));
    fs::remove_dir_all(&copy).unwrap();

    assert!(passes(None));
    assert!(copied_passes);
    assert!(!changed_passes);
}
