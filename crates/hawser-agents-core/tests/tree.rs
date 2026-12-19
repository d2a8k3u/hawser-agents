use hawser_agents_core::Run;
use hawser_agents_core::canonical;
use hawser_agents_core::policy::{StopReason, Used};
use hawser_agents_core::runtime::Budgets;
use hawser_agents_core::tree::{
    Allotment, ChildStart, Member, Members, child_input, child_run_id, child_start, fnv1a_128,
    share,
};
use serde_json::{Map, Value, json};

const FNV1A_128_OFFSET_BASIS: u128 = 0x6c62_272e_07bb_0142_62b8_2175_6295_c58d;
const FNV1A_128_OF_A: u128 = 0xd228_cb69_6f1a_8caf_7891_2b70_4e4a_8964;
const RUN_ID_MAX_LEN: usize = 128;
const CHILD_ID_HEX_DIGITS: usize = 32;
const MAX_DEPTH: usize = 5;

#[test]
fn child_run_id_stable_and_charset() {
    assert_eq!(fnv1a_128(b""), FNV1A_128_OFFSET_BASIS);
    assert_eq!(fnv1a_128(b"a"), FNV1A_128_OF_A);

    let id = child_run_id("p", 1);

    assert_eq!(id, child_run_id("p", 1));
    let hex = id.strip_prefix("c-").expect("child ids start with c-");
    assert_eq!(hex.len(), CHILD_ID_HEX_DIGITS, "{id}");
    assert!(
        hex.bytes()
            .all(|byte| byte.is_ascii_digit() || (b'a'..=b'f').contains(&byte)),
        "{id}"
    );
    assert!(id.len() <= RUN_ID_MAX_LEN);
    let longest_parent = "p".repeat(RUN_ID_MAX_LEN);
    assert_eq!(
        child_run_id(&longest_parent, u64::MAX).len(),
        id.len(),
        "the id length does not grow with the parent id"
    );
    assert_ne!(child_run_id("p", 1), child_run_id("p", 10));
    assert_ne!(child_run_id("p", 10), child_run_id("p1", 0));
    assert_ne!(child_run_id("p", 1), child_run_id("p1", 0));
}

fn budgets(model_calls: u64, steps: u64, tokens: Option<u64>) -> Budgets {
    Budgets {
        model_calls,
        steps,
        tool_calls_per_tool: 20,
        tokens,
    }
}

fn used(model_calls: u64, steps: u64, tokens: u64) -> Used {
    Used {
        steps,
        model_calls,
        tokens,
    }
}

fn reserved(model_calls: u64, steps: u64, tokens: Option<u64>) -> Allotment {
    Allotment {
        model_calls,
        steps,
        tool_calls_per_tool: 0,
        tokens,
    }
}

#[test]
fn share_per_kind() {
    let parent = budgets(10, 6, None);
    let spent = used(2, 1, 0);
    let held = reserved(2, 1, None);
    let starting = 3;

    let shared = share(&parent, &spent, &held, starting, &budgets(50, 25, None)).unwrap();

    assert_eq!(
        (shared.model_calls, shared.steps, shared.tokens),
        (2, 1, None)
    );
    assert_eq!(shared.tool_calls_per_tool, 6);

    let own_smaller = share(&parent, &spent, &held, starting, &budgets(1, 1, None)).unwrap();

    assert_eq!((own_smaller.model_calls, own_smaller.steps), (1, 1));

    let held_by_siblings = Allotment {
        model_calls: 2,
        steps: 3,
        tool_calls_per_tool: 5,
        tokens: None,
    };
    let after_reservations = share(
        &budgets(12, 9, None),
        &spent,
        &held_by_siblings,
        starting,
        &budgets(50, 25, None),
    )
    .unwrap();

    assert_eq!(
        (
            after_reservations.model_calls,
            after_reservations.steps,
            after_reservations.tool_calls_per_tool
        ),
        (2, 1, 5)
    );

    let token_cases = [
        (Some(100), used(0, 0, 10), Some(30), None, Some(20)),
        (Some(100), used(0, 0, 10), Some(30), Some(5), Some(5)),
        (None, used(0, 0, 10), None, Some(7), Some(7)),
    ];
    for (parent_tokens, spent, held_tokens, own_tokens, expected) in token_cases {
        let shared = share(
            &budgets(10, 6, parent_tokens),
            &spent,
            &reserved(0, 0, held_tokens),
            starting,
            &budgets(50, 25, own_tokens),
        )
        .unwrap();

        assert_eq!(shared.tokens, expected, "{parent_tokens:?} {own_tokens:?}");
    }
}

#[test]
fn share_refuses_zero() {
    let starting = 3;
    let own = budgets(50, 25, None);
    let cases = [
        (budgets(4, 6, None), StopReason::BudgetModelCalls),
        (budgets(10, 4, None), StopReason::BudgetSteps),
        (budgets(1, 1, None), StopReason::BudgetModelCalls),
    ];
    for (parent, refusal) in cases {
        let refused = share(
            &parent,
            &used(2, 2, 0),
            &reserved(0, 0, None),
            starting,
            &own,
        );

        assert_eq!(refused, Err(refusal), "{parent:?}");
    }
}

fn agent(name: &str, as_tools: &[&str], handoffs: &[&str]) -> Value {
    let as_tools: Vec<Value> = as_tools
        .iter()
        .map(|target| {
            json!({
                "agent": target,
                "name": format!("ask_{target}"),
                "description": "Ask",
                "parameters": {"type": "object"},
            })
        })
        .collect();
    json!({
        "name": name,
        "model": "gpt-5.5",
        "instructions": "be brief",
        "tools": [],
        "runtime": {},
        "as_tools": as_tools,
        "handoffs": handoffs,
    })
}

fn tree_start(root: Value, agents: &[Value]) -> Value {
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

fn rejected(start: &Value) -> (String, String) {
    let doc = Run::new().handle_json(&serde_json::to_vec(start).unwrap());
    let parsed: Value = serde_json::from_str(&doc).unwrap();
    assert!(parsed.get("ok").is_none(), "start accepted: {doc}");
    let error = &parsed["error"];
    (
        error["kind"].as_str().unwrap().to_owned(),
        error["message"].as_str().unwrap().to_owned(),
    )
}

fn accepted(start: &Value) {
    let doc = Run::new().handle_json(&serde_json::to_vec(start).unwrap());
    let parsed: Value = serde_json::from_str(&doc).unwrap();
    assert!(parsed.get("ok").is_some(), "start rejected: {doc}");
}

#[test]
fn cycle_self() {
    let looping = agent("a", &["a"], &[]);

    let (kind, message) = rejected(&tree_start(looping.clone(), &[looping]));

    assert_eq!(kind, "agent_cycle");
    assert_eq!(message, "agents.a.as_tools[0].agent: as-tool cycle a > a");
}

#[test]
fn cycle_three_agents() {
    let a = agent("a", &["b"], &[]);
    let agents = [a.clone(), agent("b", &["c"], &[]), agent("c", &["a"], &[])];

    let (kind, message) = rejected(&tree_start(a, &agents));

    assert_eq!(kind, "agent_cycle");
    assert_eq!(
        message,
        "agents.c.as_tools[0].agent: as-tool cycle a > b > c > a"
    );
}

#[test]
fn handoff_loop_is_no_cycle() {
    let a = agent("a", &[], &["b"]);
    let agents = [a.clone(), agent("b", &[], &["a"])];

    accepted(&tree_start(a, &agents));
}

#[test]
fn per_agent_tree_limits_accept_1_to_the_fixed_cap() {
    let children_rule = "must be 1 to 16";
    let hops_rule = "must be 1 to 8";
    let root_children = format!("agent.max_children: {children_rule}");
    let root_hops = format!("agent.max_hops: {hops_rule}");
    let sub_agent_hops = format!("agents.b.max_hops: {hops_rule}");
    let cases = [
        ("/agent", "max_children", json!(1), None),
        ("/agent", "max_children", json!(16), None),
        ("/agent", "max_hops", json!(1), None),
        ("/agent", "max_hops", json!(8), None),
        ("/agent", "max_children", json!(0), Some(&root_children)),
        ("/agent", "max_children", json!(17), Some(&root_children)),
        ("/agent", "max_hops", json!(9), Some(&root_hops)),
        ("/agent", "max_hops", json!("8"), Some(&root_hops)),
        ("/agents/b", "max_hops", json!(0), Some(&sub_agent_hops)),
    ];
    for (owner, key, value, expected) in cases {
        let mut start = tree_start(agent("a", &["b"], &[]), &[agent("b", &[], &[])]);
        start.pointer_mut(owner).unwrap()[key] = value.clone();

        match expected {
            None => accepted(&start),
            Some(message) => assert_eq!(
                rejected(&start),
                ("invalid_input".to_owned(), message.clone()),
                "{owner} {key} {value}"
            ),
        }
    }
}

fn chain(edges: usize) -> Value {
    let names: Vec<String> = (0..=edges).map(|level| format!("a{level}")).collect();
    let agents: Vec<Value> = names
        .iter()
        .enumerate()
        .skip(1)
        .map(|(level, name)| match names.get(level + 1) {
            Some(next) => agent(name, &[next], &[]),
            None => agent(name, &[], &[]),
        })
        .collect();
    tree_start(agent(&names[0], &[&names[1]], &[]), &agents)
}

#[test]
fn depth_five_ok_six_err() {
    accepted(&chain(MAX_DEPTH));

    let (kind, message) = rejected(&chain(MAX_DEPTH + 1));

    assert_eq!(kind, "invalid_input");
    assert!(message.contains("agent_depth_limit"), "{message}");
}

#[test]
fn depth_counts_lineage_depth() {
    let mut start = chain(MAX_DEPTH - 1);
    start["run_id"] = json!("c-0123");
    start["lineage"] = json!({
        "parent": "r0",
        "effect": 3,
        "depth": 2,
        "hops": 0,
        "budget": {"model_calls": 5, "steps": 5, "tool_calls_per_tool": 5},
    });

    let (kind, message) = rejected(&start);

    assert_eq!(kind, "invalid_input");
    assert!(message.contains("agent_depth_limit"), "{message}");
}

fn member(name: &str, reaches: &[&str]) -> (String, Member) {
    let member = Member {
        definition: canonical::encode(&json!({"name": name})),
        budgets: budgets(50, 25, None),
        reaches: reaches.iter().map(|&reached| reached.to_owned()).collect(),
    };
    (name.to_owned(), member)
}

#[test]
fn child_start_doc_carries_only_the_reachable_agents() {
    let members: Members = [
        member("writer", &["editor", "checker"]),
        member("editor", &["writer"]),
        member("checker", &[]),
        member("unrelated", &["writer"]),
    ]
    .into();
    let parent = "c-0123";
    let effect = 7;

    let start = child_start(
        &members,
        &ChildStart {
            parent,
            tenant: Some("acme"),
            memory_namespace: Some("user-1"),
            effect,
            depth: 3,
            hops: 2,
            agent: "writer",
            input: "draft it",
            seed: None,
            allotment: Allotment {
                model_calls: 3,
                steps: 2,
                tool_calls_per_tool: 1,
                tokens: Some(9),
            },
        },
    );

    let golden = concat!(
        r#"{"agent":{"name":"writer"},"#,
        r#""agents":{"checker":{"name":"checker"},"editor":{"name":"editor"},"writer":{"name":"writer"}},"#,
        r#""input":"draft it","#,
        r#""lineage":{"budget":{"model_calls":3,"steps":2,"tokens":9,"tool_calls_per_tool":1},"#,
        r#""depth":3,"effect":7,"hops":2,"parent":"c-0123"},"#,
        r#""memory_namespace":"user-1","run_id":"CHILD_RUN_ID","tenant":"acme","type":"start","v":2}"#,
    );
    assert_eq!(
        start.as_str(),
        golden.replace("CHILD_RUN_ID", &child_run_id(parent, effect))
    );
}

#[test]
fn child_input_is_the_input_string_or_the_arguments_text() {
    let cases = [
        (json!({"input": "summarize"}), "summarize"),
        (
            json!({"input": "summarize", "tone": "dry"}),
            r#"{"input":"summarize","tone":"dry"}"#,
        ),
        (json!({"input": 3}), r#"{"input":3}"#),
        (json!({"question": "why"}), r#"{"question":"why"}"#),
        (json!({}), "{}"),
    ];
    for (arguments, input) in cases {
        assert_eq!(child_input(&canonical::encode(&arguments)), input);
    }
}

#[test]
fn unknown_as_tool_and_handoff_name() {
    let cases = [
        (
            tree_start(agent("a", &["ghost"], &[]), &[]),
            "agent.as_tools[0].agent: must name an agents entry",
        ),
        (
            tree_start(agent("a", &["b"], &[]), &[agent("b", &[], &["ghost"])]),
            "agents.b.handoffs[0]: must name an agents entry",
        ),
    ];
    for (start, expected) in cases {
        let (kind, message) = rejected(&start);

        assert_eq!(
            (kind.as_str(), message.as_str()),
            ("invalid_input", expected)
        );
    }
}
