use std::collections::BTreeMap;
use std::fs;

use hawser_agents_host_rust::{
    AgentFile, Scenario, composition_goldens, conformance_dir, drive, drive_tree, fixture_tool,
    governance_golden_path,
};
use serde_json::{Value, json};

const NAME: &str = "agent_file";
const NOT_FROM_THE_FILE: &str = "not from the file";
const COMPOSITION_FILE_SCENARIOS: [(&str, [(&str, &str); 2]); 2] = [
    (
        "agent_file_multi",
        [("yaml", "agents/multi.yaml"), ("json", "agents/multi.json")],
    ),
    (
        "agent_file_workflow",
        [
            ("json", "agents/workflow.json"),
            ("yaml", "agents/workflow.yaml"),
        ],
    ),
];

fn tree_goldens(scenario: &Scenario) -> BTreeMap<String, String> {
    drive_tree(scenario, fixture_tool)
        .unwrap_or_else(|error| panic!("{}: {error}", scenario.name))
        .goldens()
}

fn without_its_system(start: &Value) -> Value {
    let mut start = start.clone();
    let members = start.as_object_mut().unwrap();
    if let Some(agent) = members.get_mut("agent") {
        agent["instructions"] = json!(NOT_FROM_THE_FILE);
    }
    if let Some(workflow) = members.get_mut("workflow") {
        workflow["steps"] = json!([]);
    }
    for agent in members["agents"].as_object_mut().unwrap().values_mut() {
        agent["instructions"] = json!(NOT_FROM_THE_FILE);
    }
    start
}

#[test]
fn agent_file_journals_equal_their_code_built_twins() {
    for (name, files) in COMPOSITION_FILE_SCENARIOS {
        let from_file = Scenario::load_composition(name).unwrap_or_else(|error| panic!("{error}"));
        let goldens =
            composition_goldens(name).unwrap_or_else(|error| panic!("goldens {name}: {error}"));
        let mut code_built = from_file.clone();
        code_built.agent_file = None;
        let mut file_only = from_file.clone();
        file_only.start = without_its_system(&from_file.start);

        assert_eq!(tree_goldens(&code_built), goldens, "{name} built in code");
        assert_eq!(
            tree_goldens(&file_only),
            goldens,
            "{name} built from the file"
        );
        for (format, path) in files {
            let mut other_format = file_only.clone();
            other_format.agent_file = Some(AgentFile {
                format: format.to_owned(),
                text: fs::read_to_string(conformance_dir().join("composition").join(path)).unwrap(),
                workflow: from_file.agent_file.as_ref().unwrap().workflow.clone(),
            });

            assert_eq!(tree_goldens(&other_format), goldens, "{name} from {path}");
        }
    }
}

fn code_tool(name: &str, description: &str, property: &str) -> serde_json::Value {
    json!({
        "name": name,
        "description": description,
        "parameters": {
            "type": "object",
            "properties": {property: {"type": "string"}},
            "required": [property],
        },
        "requires_approval": false,
    })
}

#[test]
fn agent_file_golden_equals_code_built() {
    let from_file = Scenario::load_governance(NAME).unwrap_or_else(|error| panic!("{error}"));
    let golden = fs::read_to_string(governance_golden_path(NAME)).unwrap();
    let mut code_built = from_file.clone();
    code_built.agent_file = None;
    code_built.start["agent"] = json!({
        "name": "support-agent",
        "model": "anthropic:claude-sonnet-5",
        "instructions": "Answer support questions from the docs.\nCite the page you used.",
        "tools": [
            code_tool("lookup_order", "Look up an order by id", "order_id"),
            code_tool("search_docs", "Search the help center", "query"),
            {
                "mcp": {"server": "docs", "tool": "search"},
                "description": "Search the documentation",
                "parameters": {
                    "type": "object",
                    "properties": {"query": {"type": "string"}},
                    "required": ["query"],
                },
            },
        ],
        "runtime": {
            "budgets": {"model_calls": 20, "steps": 10, "tool_calls_per_tool": 5, "tokens": 200_000},
            "fallback": ["openai:gpt-5.5"],
            "models": {"openai:gpt-5.5": {"context_window": 400_000, "max_output_tokens": 16_000}},
            "retry": {"base_ms": 250, "cap_ms": 8_000, "max_retries": 2},
            "trim_margin_pct": 20,
        },
        "permissions": {
            "allow": [
                {"tool": "search_docs"},
                {
                    "tool": "lookup_order",
                    "args": {
                        "type": "object",
                        "properties": {"order_id": {"type": "string"}},
                        "required": ["order_id"],
                    },
                },
                {"tool": "docs/*"},
            ],
            "deny": [{
                "tool": "lookup_order",
                "args": {"type": "object", "properties": {"order_id": {"enum": ["internal"]}}},
            }],
        },
        "mcp_servers": ["docs"],
    });

    let built = drive(&code_built, fixture_tool).unwrap_or_else(|error| panic!("{error}"));

    assert_eq!(built.golden(), golden);
}
