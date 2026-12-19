use std::collections::BTreeMap;

use hawser_agents_core::canonical;
use hawser_agents_core::permissions::parse_permissions;
use hawser_agents_core::protocol::{Agent, CoreError, ErrorKind, Path};
use hawser_agents_core::redact::Pointer;
use hawser_agents_core::runtime::{Budgets, PAYLOAD_DEPTH_MAX};
use hawser_agents_core::schema::check_schema;
use hawser_agents_core::tree::TreeCaps;
use hawser_agents_core::workflow::{Case, OnFailure, StepDef, WorkflowDef, parse_workflow};
use serde_json::{Value, json};

const WORKFLOW: Path = Path::Key(&Path::Root, "workflow");
const DEFAULT_BUDGETS: Budgets = Budgets {
    model_calls: 50,
    steps: 25,
    tool_calls_per_tool: 20,
    tokens: None,
};

fn agent(name: &str) -> Agent {
    Agent {
        name: name.to_owned(),
        model: "model-a".to_owned(),
        instructions: String::new(),
        tools: Vec::new(),
        mcp_servers: Vec::new(),
        permissions: None,
        as_tools: Vec::new(),
        handoffs: Vec::new(),
        memory: None,
        caps: TreeCaps::FIXED,
    }
}

fn parse(definition: &Value) -> Result<WorkflowDef, CoreError> {
    let agents = BTreeMap::from([
        ("writer".to_owned(), agent("writer")),
        ("critic".to_owned(), agent("critic")),
    ]);
    let tools = ["lookup".to_owned()];
    parse_workflow(definition, &WORKFLOW, &agents, &tools)
}

fn accepted(definition: &Value) -> WorkflowDef {
    parse(definition).unwrap_or_else(|error| panic!("{definition}: {error:?}"))
}

fn assert_rejected_at(definition: &Value, path: &str) {
    let error = parse(definition).expect_err("definition must be rejected");
    assert_eq!(
        (error.kind, error.kind.wire_name()),
        (ErrorKind::InvalidWorkflow, "invalid_workflow"),
        "{error:?}"
    );
    assert!(
        error.message.starts_with(&format!("{path}: ")),
        "expected path {path}, got {:?}",
        error.message
    );
}

fn workflow_of(steps: Value) -> Value {
    json!({"name": "review", "steps": steps})
}

fn agent_step(id: &str) -> Value {
    json!({"kind": "agent", "id": id, "agent": "writer", "input": "/input"})
}

fn tool_step(id: &str) -> Value {
    json!({"kind": "tool", "id": id, "tool": "lookup", "input": "/input"})
}

fn pointer(text: &str) -> Pointer {
    Pointer::parse(text).unwrap()
}

fn schema(value: Value) -> (hawser_agents_core::schema::Schema, canonical::Canonical) {
    let checked = check_schema(&value, &Path::Root).unwrap();
    (checked, canonical::encode(&value))
}

#[test]
fn parses_each_kind() {
    let definition = workflow_of(json!([
        agent_step("draft"),
        {"kind": "tool", "id": "look", "tool": "lookup", "input": "/steps/draft", "output": "/found"},
        {
            "kind": "branch",
            "id": "route",
            "cases": [
                {"when": {"type": "string"}, "at": "/found", "steps": [agent_step("polish")]},
                {"when": {"type": "object"}, "steps": []},
            ],
            "default": [tool_step("fallback")],
        },
        {"kind": "parallel", "id": "fan", "steps": [agent_step("left"), tool_step("right")]},
        {"kind": "for_each", "id": "each", "items": "/input/items", "step": agent_step("item")},
    ]));
    let agent_def = |id: &str| StepDef::Agent {
        id: id.to_owned(),
        agent: "writer".to_owned(),
        input: pointer("/input"),
        output: pointer(&format!("/steps/{id}")),
    };
    let tool_def = |id: &str| StepDef::Tool {
        id: id.to_owned(),
        tool: "lookup".to_owned(),
        input: pointer("/input"),
        output: pointer(&format!("/steps/{id}")),
    };
    let (string_schema, string_text) = schema(json!({"type": "string"}));
    let (object_schema, object_text) = schema(json!({"type": "object"}));
    let expected = WorkflowDef {
        name: "review".to_owned(),
        steps: vec![
            agent_def("draft"),
            StepDef::Tool {
                id: "look".to_owned(),
                tool: "lookup".to_owned(),
                input: pointer("/steps/draft"),
                output: pointer("/found"),
            },
            StepDef::Branch {
                id: "route".to_owned(),
                cases: vec![
                    Case {
                        when: string_schema,
                        when_json: string_text,
                        at: pointer("/found"),
                        steps: vec![agent_def("polish")],
                    },
                    Case {
                        when: object_schema,
                        when_json: object_text,
                        at: pointer(""),
                        steps: Vec::new(),
                    },
                ],
                default: vec![tool_def("fallback")],
            },
            StepDef::Parallel {
                id: "fan".to_owned(),
                steps: vec![agent_def("left"), tool_def("right")],
                output: pointer("/steps/fan"),
            },
            StepDef::ForEach {
                id: "each".to_owned(),
                items: pointer("/input/items"),
                step: Box::new(agent_def("item")),
                output: pointer("/steps/each"),
            },
        ],
        max_concurrency: 8,
        on_failure: OnFailure::FailFast,
        output: None,
        budgets: DEFAULT_BUDGETS,
        permissions: None,
    };

    assert_eq!(accepted(&definition), expected);
}

#[test]
fn explicit_settings_override_defaults() {
    let definition = json!({
        "name": "review",
        "steps": [agent_step("draft")],
        "max_concurrency": 3,
        "on_failure": "collect",
        "output": "/steps/draft",
        "budgets": {"model_calls": 5},
    });

    let parsed = accepted(&definition);

    assert_eq!(
        (
            parsed.max_concurrency,
            parsed.on_failure,
            parsed.output,
            parsed.budgets
        ),
        (
            3,
            OnFailure::Collect,
            Some(pointer("/steps/draft")),
            Budgets {
                model_calls: 5,
                ..DEFAULT_BUDGETS
            }
        )
    );
}

#[test]
fn unknown_agent_and_tool() {
    let ghost_agent = json!({"kind": "agent", "id": "b", "agent": "ghost", "input": "/input"});
    let ghost_tool = json!({"kind": "tool", "id": "b", "tool": "ghost", "input": "/input"});

    assert_rejected_at(
        &workflow_of(json!([agent_step("a"), ghost_agent])),
        "workflow.steps[1].agent",
    );
    assert_rejected_at(
        &workflow_of(json!([agent_step("a"), ghost_tool])),
        "workflow.steps[1].tool",
    );
}

#[test]
fn step_count_100_ok_101_err() {
    let parallel_of = |children: usize| {
        let steps: Vec<Value> = (0..children).map(|i| tool_step(&format!("s{i}"))).collect();
        workflow_of(json!([{"kind": "parallel", "id": "fan", "steps": steps}]))
    };

    accepted(&parallel_of(99));
    assert_rejected_at(&parallel_of(100), "workflow.steps[0].steps[99]");
}

#[test]
fn nesting_4_ok_5_err() {
    let wrap = |level: usize, inner: Value| match level % 4 {
        0 => json!({"kind": "parallel", "id": format!("p{level}"), "steps": [inner]}),
        1 => json!({
            "kind": "branch",
            "id": format!("b{level}"),
            "cases": [{"when": {}, "steps": [inner]}],
            "default": [],
        }),
        2 => {
            json!({"kind": "for_each", "id": format!("f{level}"), "items": "/input", "step": inner})
        }
        _ => json!({"kind": "parallel", "id": format!("q{level}"), "steps": [inner]}),
    };
    let nested = |containers: usize| {
        let step = (0..containers)
            .rev()
            .fold(agent_step("leaf"), |inner, level| wrap(level, inner));
        workflow_of(json!([step]))
    };

    accepted(&nested(4));
    assert_rejected_at(
        &nested(5),
        "workflow.steps[0].steps[0].cases[0].steps[0].step.steps[0]",
    );
}

#[test]
fn duplicate_step_id() {
    let definition = workflow_of(json!([{
        "kind": "branch",
        "id": "route",
        "cases": [
            {"when": {"type": "string"}, "steps": [agent_step("x")]},
            {"when": {"type": "object"}, "steps": [agent_step("x")]},
        ],
        "default": [],
    }]));

    assert_rejected_at(&definition, "workflow.steps[0].cases[1].steps[0].id");
}

#[test]
fn bad_pointer() {
    let missing_slash = json!({"kind": "agent", "id": "a", "agent": "writer", "input": "input"});
    let wildcard = json!({"kind": "agent", "id": "a", "agent": "writer", "input": "/input", "output": "/steps/*"});

    assert_rejected_at(
        &workflow_of(json!([missing_slash])),
        "workflow.steps[0].input",
    );
    assert_rejected_at(&workflow_of(json!([wildcard])), "workflow.steps[0].output");
}

#[test]
fn pointer_segments_limited_to_the_payload_depth() {
    let pointer_of = |segments: usize| "/a".repeat(segments);
    let writing_at = |segments: usize| {
        workflow_of(json!([{
            "kind": "agent",
            "id": "a",
            "agent": "writer",
            "input": "/input",
            "output": pointer_of(segments),
        }]))
    };

    accepted(&writing_at(PAYLOAD_DEPTH_MAX));
    assert_rejected_at(
        &writing_at(PAYLOAD_DEPTH_MAX + 1),
        "workflow.steps[0].output",
    );
}

#[test]
fn branch_default_mandatory() {
    let branch = |default: Option<Value>| {
        let mut step = json!({
            "kind": "branch",
            "id": "route",
            "cases": [{"when": {"type": "string"}, "steps": [agent_step("a")]}],
        });
        if let Some(default) = default {
            step["default"] = default;
        }
        workflow_of(json!([step]))
    };

    assert_rejected_at(&branch(None), "workflow.steps[0].default");
    accepted(&branch(Some(json!([]))));
}

#[test]
fn when_schema_checked() {
    let definition = workflow_of(json!([{
        "kind": "branch",
        "id": "route",
        "cases": [{"when": {"type": "nope"}, "steps": []}],
        "default": [],
    }]));

    assert_rejected_at(&definition, "workflow.steps[0].cases[0].when.type");
}

#[test]
fn max_concurrency_bounds() {
    let with_cap =
        |cap: u64| json!({"name": "review", "steps": [agent_step("a")], "max_concurrency": cap});

    for rejected in [0, 65] {
        assert_rejected_at(&with_cap(rejected), "workflow.max_concurrency");
    }
    for allowed in [1_u8, 64] {
        assert_eq!(accepted(&with_cap(allowed.into())).max_concurrency, allowed);
    }
}

#[test]
fn unknown_key_rejected() {
    let step_with_retry =
        json!({"kind": "agent", "id": "a", "agent": "writer", "input": "/input", "retry": 1});
    let definition_with_retry = json!({"name": "review", "steps": [agent_step("a")], "retry": 1});

    assert_rejected_at(
        &workflow_of(json!([step_with_retry])),
        "workflow.steps[0].retry",
    );
    assert_rejected_at(&definition_with_retry, "workflow.retry");
}

#[test]
fn rejects_malformed_definition() {
    let cases = [
        (
            json!({"name": "bad name", "steps": [agent_step("a")]}),
            "workflow.name",
        ),
        (workflow_of(json!([])), "workflow.steps"),
        (
            workflow_of(json!([agent_step("a/b")])),
            "workflow.steps[0].id",
        ),
        (
            workflow_of(json!([{"kind": "loop", "id": "a"}])),
            "workflow.steps[0].kind",
        ),
    ];

    for (definition, path) in cases {
        assert_rejected_at(&definition, path);
    }
}

#[test]
fn permissions_parsed_and_deny_targets_checked() {
    let with_permissions = |permissions: Value| json!({"name": "review", "steps": [tool_step("a")], "permissions": permissions});
    let granted = json!({"allow": [{"tool": "lookup"}], "deny": [{"tool": "lookup", "args": {"type": "object", "required": ["id"]}}]});

    assert_rejected_at(
        &with_permissions(json!({"allow": [], "deny": [{"tool": "ghost"}]})),
        "workflow.permissions.deny[0].tool",
    );
    assert_eq!(
        accepted(&with_permissions(granted.clone())).permissions,
        Some(Box::new(parse_permissions(&granted, &Path::Root).unwrap()))
    );
}
