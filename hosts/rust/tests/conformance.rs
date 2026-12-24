use std::collections::{BTreeMap, BTreeSet};
use std::fs;
use std::path::Path;
use std::sync::{Condvar, Mutex};
use std::time::Duration;

use hawser_agents_core::Run;
use hawser_agents_host_rust::{
    Close, DriveError, GOVERNED_MODEL_RESULT_FIXTURE, GOVERNED_START_FIXTURE,
    GOVERNED_TOOL_RESULT_FIXTURE, HistorySetup, ModelEntry, NextInput, ProviderCodec, Reason,
    Scenario, ScenarioError, Suite, ToolCall, TreeDrive, bench_fixture, bless, check, child_start,
    composition_goldens, conformance_dir, drift_golden_path, drive, drive_tree, fixture_tool,
    golden_path, governance_golden_path, governed_step_model_result, is_golden,
    providers_golden_path, records, tree_step, tree_tool_result, workflow_step,
};
use serde_json::{Value, json};

const CONCURRENT_TOOLS: usize = 3;
const RENDEZVOUS_TIMEOUT: Duration = Duration::from_secs(5);
const INTERRUPTED: &str = "Tool call interrupted: the run stopped before its result was recorded. This tool runs at most once, so it was not run again and may or may not have taken effect.";

fn names(suite: Suite) -> Vec<String> {
    suite
        .scenario_names()
        .unwrap_or_else(|error| panic!("{error}"))
}

fn suite_scenarios(suite: Suite) -> Vec<Scenario> {
    Scenario::load_suite(suite).unwrap_or_else(|error| panic!("{error}"))
}

fn scenario(name: &str) -> Scenario {
    Scenario::load(name).unwrap_or_else(|error| panic!("{error}"))
}

fn golden(name: &str) -> String {
    fs::read_to_string(golden_path(name)).unwrap_or_else(|error| panic!("golden {name}: {error}"))
}

fn providers_scenario(name: &str) -> Scenario {
    Scenario::load_providers(name).unwrap_or_else(|error| panic!("{error}"))
}

fn assert_drives_to(scenario: &Scenario, golden_path: &Path) {
    let name = &scenario.name;
    let golden = fs::read_to_string(golden_path)
        .unwrap_or_else(|error| panic!("golden {}: {error}", golden_path.display()));
    let drive = drive(scenario, fixture_tool).unwrap_or_else(|error| panic!("{name}: {error}"));

    assert_eq!(check(scenario, &drive), Vec::new(), "{name}");
    assert_eq!(drive.golden(), golden, "{name}");
}

fn assert_matches_golden(name: &str) {
    assert_drives_to(&scenario(name), &golden_path(name));
}

#[test]
fn providers_scenarios_match_goldens() {
    for name in names(Suite::Providers) {
        assert_drives_to(&providers_scenario(&name), &providers_golden_path(&name));
    }
}

fn governance_scenario(name: &str) -> Scenario {
    Scenario::load_governance(name).unwrap_or_else(|error| panic!("{error}"))
}

#[test]
fn governance_scenarios_match_goldens() {
    for name in names(Suite::Governance) {
        assert_drives_to(&governance_scenario(&name), &governance_golden_path(&name));
    }
}

fn composition_scenario(name: &str) -> Scenario {
    Scenario::load_composition(name).unwrap_or_else(|error| panic!("{error}"))
}

fn drive_composition(scenario: &Scenario) -> TreeDrive {
    drive_tree(scenario, fixture_tool).unwrap_or_else(|error| panic!("{}: {error}", scenario.name))
}

fn composition_run_entries(name: &str) -> BTreeMap<String, Vec<Value>> {
    composition_goldens(name)
        .unwrap_or_else(|error| panic!("goldens {name}: {error}"))
        .into_iter()
        .map(|(run_id, golden)| {
            let entries = golden
                .lines()
                .map(|line| serde_json::from_str(line).unwrap())
                .collect();
            (run_id, entries)
        })
        .collect()
}

fn journal_entries(journal: &[String]) -> Vec<Value> {
    journal
        .iter()
        .map(|entry| serde_json::from_str(entry).unwrap())
        .collect()
}

#[test]
fn composition_scenarios_match_goldens() {
    for name in names(Suite::Composition) {
        let scenario = composition_scenario(&name);
        let tree = drive_composition(&scenario);

        assert_eq!(check(&scenario, &tree.outcome), Vec::new(), "{name}");
        assert_eq!(
            Ok(tree.goldens()),
            composition_goldens(&name).map_err(|error| error.to_string()),
            "{name}"
        );
    }
}

#[test]
fn parallel_cap_starts_sixteen_children_before_the_first_returns() {
    let name = "as_tool_parallel_cap";
    let tree = drive_composition(&composition_scenario(name));
    let runs = composition_run_entries(name);
    let children: Vec<&str> = runs[name]
        .iter()
        .filter_map(|entry| entry["type"].as_str())
        .filter(|kind| ["child_started", "child_returned"].contains(kind))
        .collect();

    assert_eq!(tree.peak_children_in_flight, 16);
    assert_eq!(runs.len(), 18);
    assert_eq!(
        children
            .iter()
            .filter(|kind| **kind == "child_started")
            .count(),
        17
    );
    assert_eq!(
        children.iter().position(|kind| *kind == "child_returned"),
        Some(16)
    );
}

#[test]
fn child_crash_resume_journals_equal_the_uninterrupted_run() {
    let crashing = composition_scenario("child_crash_resume");
    let mut uninterrupted = crashing.clone();
    uninterrupted.crash_after_entries.clear();

    let crashed = drive_composition(&crashing);
    let clean = drive_composition(&uninterrupted);

    assert_eq!(crashed.crashes, 1);
    assert_eq!(clean.crashes, 0);
    assert_eq!(crashed.goldens(), clean.goldens());
    assert_eq!(crashed.outcome.invocations["call_add"].len(), 1);
}

#[test]
fn child_approval_suspends_the_root_until_approved() {
    let mut pending = composition_scenario("child_approval");
    pending.approvals.clear();

    let tree = drive_composition(&pending);

    let root = journal_entries(&tree.runs["child_approval"]);
    let suspended = root.last().unwrap();
    assert_eq!(tree.outcome.status, "suspended");
    assert_eq!(suspended["type"], "child_suspended");
    let child = suspended["approvals"][0]["run_id"].as_str().unwrap();
    assert_eq!(
        suspended["approvals"],
        json!([{"call_id": "call_add", "run_id": child}])
    );
    assert!(tree.outcome.invocations.is_empty());
    let approved = &composition_run_entries("child_approval")["child_approval"];
    let kinds: Vec<&str> = approved
        .iter()
        .filter_map(|entry| entry["type"].as_str())
        .filter(|kind| kind.starts_with("child_"))
        .collect();
    assert_eq!(
        kinds,
        ["child_started", "child_suspended", "child_returned"]
    );
}

#[test]
fn close_stops_a_child_awaiting_approval() {
    let mut closing = composition_scenario("child_approval");
    closing.approvals.clear();
    closing.close = Some(Close {
        actor: Some("ops-7".to_owned()),
    });

    let tree = drive_composition(&closing);

    let root = journal_entries(&tree.runs["child_approval"]);
    let child_id = root
        .iter()
        .find(|entry| entry["type"] == "child_started")
        .and_then(|entry| entry["run_id"].as_str())
        .unwrap();
    let child = journal_entries(&tree.runs[child_id]);
    let returned = root
        .iter()
        .find(|entry| entry["type"] == "child_returned")
        .unwrap();
    assert_eq!(tree.outcome.status, "stopped");
    assert_eq!(tree.outcome.reason().as_deref(), Some("closed"));
    assert!(root.iter().any(|entry| entry["type"] == "close_child"));
    assert_eq!(returned["code"], "closed");
    assert_eq!(child.last().unwrap()["type"], "run_stopped");
    assert_eq!(child.last().unwrap()["reason"], "closed");
    assert!(tree.outcome.invocations.is_empty());
}

#[test]
fn handoff_limit_stops_the_ninth_source() {
    let runs = composition_run_entries("handoff_limit");
    let stopped: Vec<&Vec<Value>> = runs
        .values()
        .filter(|entries| entries.last().unwrap()["type"] == "run_stopped")
        .collect();

    assert_eq!(runs.len(), 9);
    assert_eq!(stopped.len(), 1);
    assert_eq!(stopped[0].last().unwrap()["reason"], "handoff_limit");
    assert_eq!(stopped[0][0]["lineage"]["hops"], 8);
}

fn entry_kinds(entries: &[Value]) -> Vec<&str> {
    entries
        .iter()
        .filter_map(|entry| entry["type"].as_str())
        .collect()
}

#[test]
fn fail_fast_closes_the_live_step_child_and_stops() {
    let name = "wf_fail_fast";
    let tree = drive_composition(&composition_scenario(name));

    let root = journal_entries(&tree.runs[name]);
    assert_eq!(
        entry_kinds(&root),
        [
            "run_started",
            "tool_called",
            "step_started",
            "child_started",
            "step_started",
            "tool_returned",
            "close_child",
            "child_returned",
            "run_stopped",
        ]
    );
    assert_eq!(root[7]["code"], "closed");
    assert_eq!(tree.outcome.reason().as_deref(), Some("step_failed"));
}

#[test]
fn workflow_parallel_holds_its_cap_and_fans_in_by_index() {
    let name = "wf_parallel_cap";
    let scenario = composition_scenario(name);
    let tree = drive_composition(&scenario);

    let root = journal_entries(&tree.runs[name]);
    let started_before_first_return = root
        .iter()
        .take_while(|entry| entry["type"] != "child_returned")
        .filter(|entry| entry["type"] == "child_started")
        .count();
    assert_eq!(tree.peak_children_in_flight, 2);
    assert_eq!(started_before_first_return, 2);
    assert_eq!(scenario.start["workflow"]["max_concurrency"], 2);
}

#[test]
fn workflow_tool_step_without_grant_is_denied_without_a_call() {
    let name = "wf_tool_step_denied";
    let tree = drive_composition(&composition_scenario(name));

    let root = journal_entries(&tree.runs[name]);
    let denied: Vec<&Value> = entries_of_type(&root, "tool_denied")
        .into_iter()
        .map(|denial| &denial["call_id"])
        .collect();
    assert_eq!(denied, [&json!("find")]);
    assert!(tree.outcome.invocations.is_empty());
    assert_eq!(tree.outcome.reason().as_deref(), Some("step_failed"));
}

fn tool_outputs(name: &str) -> Vec<Value> {
    composition_run_entries(name)[name]
        .iter()
        .filter(|entry| entry["type"] == "tool_returned")
        .map(|entry| entry["output"].clone())
        .collect()
}

#[test]
fn memory_search_sees_only_its_tenant_and_namespace() {
    for name in ["memory_tenant", "memory_namespace_per_run"] {
        assert!(!composition_scenario(name).memory_hits.is_empty(), "{name}");
        assert_eq!(tool_outputs(name), [json!({"hits": []})], "{name}");
    }
    let [written, searched] = tool_outputs("memory_write_search").try_into().unwrap();
    assert_eq!(written["ids"][0], "tea");
    assert_eq!(written["ids"].as_array().unwrap().len(), 2);
    assert_eq!(
        searched,
        json!({"hits": [{"id": "tea", "metadata": {"source": "chat"}, "score": 0.92, "text": "likes green tea"}]})
    );
}

#[test]
fn memory_without_grant_is_denied() {
    let root = &composition_run_entries("memory_denied")["memory_denied"];
    let denied: Vec<&Value> = entries_of_type(root, "tool_denied")
        .into_iter()
        .map(|denial| &denial["call_id"])
        .collect();

    assert_eq!(denied, [&json!("call_write")]);
    assert!(entries_of_type(root, "tool_returned").is_empty());
}

fn governance_golden_entries(name: &str) -> Vec<Value> {
    fs::read_to_string(governance_golden_path(name))
        .unwrap_or_else(|error| panic!("golden {name}: {error}"))
        .lines()
        .map(|line| serde_json::from_str(line).unwrap())
        .collect()
}

fn entries_of_type<'e>(entries: &'e [Value], entry_type: &str) -> Vec<&'e Value> {
    entries
        .iter()
        .filter(|entry| entry["type"] == entry_type)
        .collect()
}

#[test]
fn permission_goldens_journal_denials_with_rule_ids() {
    let cases = [
        ("permission_allow_exact", "call_echo", None),
        ("permission_server_wildcard", "call_add", None),
        ("permission_args", "call_add_zero", Some("deny[0]")),
        ("permission_deny_over_allow", "call_echo", Some("deny[0]")),
        ("permission_mcp_default_deny", "call_search", None),
        ("permission_offered", "call_add", None),
    ];
    for (name, call_id, rule) in cases {
        let entries = governance_golden_entries(name);
        let denials: Vec<(&str, Option<&str>)> = entries_of_type(&entries, "tool_denied")
            .into_iter()
            .map(|denial| (denial["call_id"].as_str().unwrap(), denial["rule"].as_str()))
            .collect();

        assert_eq!(denials, [(call_id, rule)], "{name}");
    }
}

#[test]
fn goldens_journal_actors() {
    let close_run = governance_golden_entries("close_run");
    let approval_actor = governance_golden_entries("approval_actor");

    assert_eq!(
        close_run[close_run.len() - 2..],
        [
            json!({"actor": "ops-7", "seq": close_run.len() - 2, "type": "close_requested", "v": 1}),
            json!({"reason": "closed", "seq": close_run.len() - 1, "type": "run_stopped", "v": 1}),
        ]
    );
    let actors: Vec<&Value> = entries_of_type(&approval_actor, "approval_decided")
        .into_iter()
        .map(|decision| &decision["actor"])
        .collect();
    assert_eq!(actors, [&json!("ops-12"), &json!("ops-7")]);
}

fn session_secrets(scenario: &Scenario) -> Vec<String> {
    let Some(groups) = scenario
        .session
        .as_ref()
        .and_then(|session| session["secrets"].as_object())
    else {
        return Vec::new();
    };
    groups
        .values()
        .flat_map(|group| group.as_object().unwrap().values())
        .map(|secret| secret.as_str().unwrap().to_owned())
        .collect()
}

#[test]
fn goldens_hold_placeholders_and_no_canary() {
    let marked: [(&str, &[&str], &[&str]); 3] = [
        (
            "redaction_secret",
            &[
                "[REDACTED:api_token]",
                "[REDACTED:providers.openai.api_key]",
            ],
            &[],
        ),
        (
            "redaction_marked",
            &["[REDACTED:/ssn]", "[REDACTED:/cards/*/number]"],
            &["000-12-3456", "4000000000000002"],
        ),
        ("redaction_mark_failure", &[], &["000-12-3456"]),
    ];
    for (name, placeholders, marked_values) in marked {
        let golden = fs::read_to_string(governance_golden_path(name)).unwrap();
        for placeholder in placeholders {
            assert!(golden.contains(placeholder), "{name}: {placeholder}");
        }
        for value in marked_values {
            assert!(!golden.contains(value), "{name}: {value}");
        }
    }
    assert!(!session_secrets(&governance_scenario("redaction_secret")).is_empty());
    for name in names(Suite::Governance) {
        let golden = fs::read_to_string(governance_golden_path(&name)).unwrap();
        for canary in session_secrets(&governance_scenario(&name)) {
            assert!(!golden.contains(&canary), "{name}: {canary}");
        }
    }
}

fn encoded_forms(vector: &str) -> Vec<String> {
    let path = conformance_dir().join("governance/secret-forms.json");
    let vectors: Vec<Value> = serde_json::from_str(&fs::read_to_string(&path).unwrap()).unwrap();
    let vector = vectors
        .iter()
        .find(|candidate| candidate["name"] == vector)
        .unwrap_or_else(|| panic!("no vector named {vector}"));
    vector["forms"]
        .as_array()
        .unwrap()
        .iter()
        .map(|form| form.as_str().unwrap().to_owned())
        .collect()
}

#[test]
fn redaction_forms_golden_and_deltas_hold_no_encoded_secret() {
    let name = "redaction_forms";
    let golden = fs::read_to_string(governance_golden_path(name)).unwrap();
    let deltas = drive(&governance_scenario(name), fixture_tool)
        .unwrap_or_else(|error| panic!("{name}: {error}"))
        .deltas
        .concat();

    for (site, text) in [("golden", &golden), ("deltas", &deltas)] {
        for (secret, vector) in [("api_token", "ascii"), ("db_password", "percent_reserved")] {
            let placeholder = format!("[REDACTED:{secret}]");
            assert!(text.contains(&placeholder), "{site}: {placeholder}");
            for (index, form) in encoded_forms(vector).iter().enumerate() {
                assert!(!text.contains(form), "{site}: {vector} form {index}");
            }
        }
    }
}

const STREAM_TWINS: [(&str, [&str; 2]); 4] = [
    (
        "stream_openai",
        ["openai-stream-tool-calls", "openai-stream-canary"],
    ),
    (
        "stream_anthropic",
        ["anthropic-stream-tool-calls", "anthropic-stream-canary"],
    ),
    (
        "stream_gemini",
        ["gemini-stream-tool-calls", "gemini-stream-canary"],
    ),
    (
        "stream_local",
        ["local-stream-tool-calls", "local-stream-canary"],
    ),
];
const STREAM_PLACEHOLDER: &str = "[REDACTED:api_token]";

fn sse_fixture(name: &str) -> Value {
    let path = conformance_dir().join(format!("governance/provider/{name}.sse.json"));
    serde_json::from_str(&fs::read_to_string(&path).unwrap()).unwrap()
}

fn non_stream_twin(streamed: &Scenario, fixtures: [&str; 2]) -> Scenario {
    let mut twin = streamed.clone();
    twin.session.as_mut().unwrap()["stream"] = json!(false);
    twin.model = streamed
        .model
        .iter()
        .zip(fixtures)
        .map(|(entry, fixture)| {
            let ModelEntry::Stream {
                batches,
                status,
                headers,
                now_ms,
                random,
            } = entry
            else {
                panic!("{}: every model entry streams", streamed.name);
            };
            let fixture = sse_fixture(fixture);
            let events: Vec<&Value> = batches
                .iter()
                .flat_map(|batch| batch.as_array().unwrap())
                .collect();
            assert_eq!(
                events,
                fixture["events"].as_array().unwrap().iter().collect::<Vec<_>>(),
                "{}",
                streamed.name
            );
            ModelEntry::Http {
                http: json!({"status": status, "headers": headers, "body": fixture["twin"].to_string()}),
                now_ms: *now_ms,
                random: *random,
            }
        })
        .collect();
    twin
}

#[test]
fn stream_golden_equals_non_stream_twin() {
    for (name, fixtures) in STREAM_TWINS {
        let streamed = governance_scenario(name);
        let [canary] = session_secrets(&streamed).try_into().unwrap();
        let twin = non_stream_twin(&streamed, fixtures);
        let golden = fs::read_to_string(governance_golden_path(name)).unwrap();

        let twin_drive = drive(&twin, fixture_tool).unwrap_or_else(|error| panic!("{error}"));
        let stream_drive = drive(&streamed, fixture_tool).unwrap_or_else(|error| panic!("{error}"));
        let deltas = stream_drive.deltas.concat();

        assert_eq!(twin_drive.golden(), golden, "{name}");
        assert_eq!(stream_drive.golden(), golden, "{name}");
        assert!(deltas.contains(STREAM_PLACEHOLDER), "{name}: {deltas}");
        assert!(!deltas.contains(&canary), "{name}: {deltas}");
        for batch in &streamed.model[1].stream_inputs(0) {
            for event in batch["events"].as_array().unwrap() {
                assert!(!event["data"].as_str().unwrap().contains(&canary), "{name}");
            }
        }
    }
}

const GEMINI_DUMMY_SIGNATURE: &str = "skip_thought_signature_validator";

fn entry_seq(entry: &Value) -> u64 {
    entry["seq"].as_u64().unwrap()
}

fn requests_by_model_call(name: &str) -> Vec<(Value, Value)> {
    let drive = drive(&governance_scenario(name), fixture_tool)
        .unwrap_or_else(|error| panic!("{name}: {error}"));
    let entries = governance_golden_entries(name);
    let called = entries_of_type(&entries, "model_called");
    assert_eq!(called.len(), drive.model_requests.len(), "{name}");
    called
        .into_iter()
        .cloned()
        .zip(&drive.model_requests)
        .map(|(entry, request)| (entry, serde_json::from_str(request).unwrap()))
        .collect()
}

fn content_parts(request: &Value) -> impl Iterator<Item = (usize, &Vec<Value>)> {
    request["contents"]
        .as_array()
        .unwrap()
        .iter()
        .enumerate()
        .map(|(index, content)| (index, content["parts"].as_array().unwrap()))
}

fn dummy_signatures(request: &Value) -> Vec<(usize, usize)> {
    content_parts(request)
        .flat_map(|(content, parts)| {
            parts
                .iter()
                .enumerate()
                .filter(|(_, part)| part["thoughtSignature"] == GEMINI_DUMMY_SIGNATURE)
                .map(move |(part, _)| (content, part))
        })
        .collect()
}

fn first_function_calls(request: &Value) -> Vec<(usize, usize)> {
    content_parts(request)
        .filter_map(|(content, parts)| {
            parts
                .iter()
                .position(|part| part.get("functionCall").is_some())
                .map(|part| (content, part))
        })
        .collect()
}

#[test]
fn gemini_trim_signature_sends_dummy_only_on_first_function_call() {
    let name = "gemini_trim_signature";
    let entries = governance_golden_entries(name);
    let [trimmed] = entries_of_type(&entries, "history_trimmed")[..] else {
        panic!("{name} trims once");
    };
    let tool_calls_after_trim = entries[entry_seq(trimmed) as usize..]
        .iter()
        .filter(|entry| entry["type"] == "tool_called")
        .count();
    assert!(tool_calls_after_trim >= 1, "{tool_calls_after_trim}");

    let mut dummies_after_trim = 0;
    for (called, request) in requests_by_model_call(name) {
        let dummies = dummy_signatures(&request);
        let first_calls = first_function_calls(&request);
        for dummy in &dummies {
            assert!(first_calls.contains(dummy), "{dummy:?} in {request}");
        }
        for &(content, part) in &first_calls {
            assert!(
                request["contents"][content]["parts"][part]["thoughtSignature"].is_string(),
                "contents[{content}].parts[{part}] in {request}"
            );
        }
        if entry_seq(&called) > entry_seq(trimmed) {
            dummies_after_trim += dummies.len();
        }
    }
    assert!(dummies_after_trim >= 1);
}

#[test]
fn gemini_retry_fallback_sends_no_foreign_opaque_to_gemini() {
    let foreign_signature = "sig-anthropic-foreign-7c1e";
    let requests = requests_by_model_call("gemini_retry_fallback");
    let models: Vec<&str> = requests
        .iter()
        .map(|(called, _)| called["model"].as_str().unwrap())
        .collect();
    let attempts: Vec<u64> = requests
        .iter()
        .map(|(called, _)| called["attempt"].as_u64().unwrap())
        .collect();
    let (_, retried) = &requests[1];
    let (_, gemini) = &requests[3];

    assert_eq!(
        models,
        [
            "claude-haiku-4-5",
            "claude-haiku-4-5",
            "claude-haiku-4-5",
            "gemini-3.5-flash"
        ]
    );
    assert_eq!(attempts, [0, 0, 1, 0]);
    assert!(retried.to_string().contains(foreign_signature), "{retried}");
    assert!(!gemini.to_string().contains(foreign_signature), "{gemini}");
    assert!(gemini.to_string().contains("functionResponse"), "{gemini}");
}

fn effects_after_first_reply(scenario: &Scenario) -> (Vec<Value>, Vec<Value>) {
    let mut run = Run::new();
    let started = ok_doc(&mut run, scenario.start.to_string().as_bytes());
    let model_call = &started["effects"][0];
    let reply = scenario.model[0].model_result(model_call["seq"].as_u64().unwrap());
    let replied = ok_doc(&mut run, reply.to_string().as_bytes());
    (
        started["effects"].as_array().unwrap().clone(),
        replied["effects"].as_array().unwrap().clone(),
    )
}

#[test]
fn permission_offered_request_lists_only_offered_tools() {
    let (started, _) = effects_after_first_reply(&governance_scenario("permission_offered"));
    let request: Value = serde_json::from_str(started[0]["request"].as_str().unwrap()).unwrap();
    let offered: Vec<&Value> = request["tools"]
        .as_array()
        .unwrap()
        .iter()
        .map(|tool| &tool["function"]["name"])
        .collect();

    assert_eq!(offered, [&json!("echo")]);
}

#[test]
fn mcp_call_carries_headers_and_resolves_only_through_tool_outputs() {
    let scenario = governance_scenario("mcp_tools");
    let (_, replied) = effects_after_first_reply(&scenario);
    let mut unscripted = scenario.clone();
    unscripted.tool_outputs.clear();

    assert_eq!(
        replied[0]["mcp"],
        json!({
            "server": "docs",
            "tool": "search",
            "headers": {"Mcp-Method": "tools/call", "Mcp-Name": "search", "Mcp-Param-Region": "eu-west"},
        })
    );
    assert_eq!(
        drive(&unscripted, fixture_tool).unwrap_err(),
        DriveError::Scenario(
            "tool_outputs.call_search is missing for MCP tool docs__search".to_owned()
        )
    );
}

#[test]
fn check_reports_status_and_reason_mismatches() {
    let scenario = providers_scenario("rejected_401");
    let drive = drive(&scenario, fixture_tool).unwrap();
    let mut expects_completion = scenario.clone();
    expects_completion.expect.status = "completed".to_owned();
    let mut expects_other_reason = scenario.clone();
    expects_other_reason.expect.reason = Some("models_exhausted".to_owned());

    for (expected, field) in [
        (expects_completion, "expect.status"),
        (expects_other_reason, "expect.reason"),
    ] {
        let fields: Vec<String> = check(&expected, &drive)
            .into_iter()
            .map(|mismatch| mismatch.field)
            .collect();

        assert_eq!(fields, [field]);
    }
}

fn ok_doc(run: &mut Run, input: &[u8]) -> Value {
    let doc = run.handle_json(input);
    let parsed: Value = serde_json::from_str(&doc).unwrap();
    assert!(parsed.get("ok").is_some(), "{doc}");
    parsed["ok"].clone()
}

fn count(doc: &Value, field: &str) -> usize {
    doc[field].as_array().unwrap().len()
}

struct Rendezvous {
    arrived: Mutex<usize>,
    everyone: Condvar,
}

impl Rendezvous {
    fn all_arrive_within(&self, timeout: Duration) -> bool {
        let mut arrived = self.arrived.lock().unwrap();
        *arrived += 1;
        self.everyone.notify_all();
        let (_arrived, wait) = self
            .everyone
            .wait_timeout_while(arrived, timeout, |arrived| *arrived < CONCURRENT_TOOLS)
            .unwrap();
        !wait.timed_out()
    }
}

#[test]
fn crash_resume_reinvokes_tool_with_same_key() {
    let crashed = drive(&scenario("crash_resume"), fixture_tool).unwrap();
    let uninterrupted = drive(&scenario("one_tool"), fixture_tool).unwrap();
    let expected_journal: Vec<String> = uninterrupted
        .journal
        .iter()
        .map(|entry| entry.replace(r#""run_id":"one_tool""#, r#""run_id":"crash_resume""#))
        .collect();

    assert_eq!(
        crashed.invocations,
        BTreeMap::from([("call_1".to_owned(), vec!["crash_resume/3".to_owned(); 2])])
    );
    assert_eq!(crashed.journal, expected_journal);
}

#[test]
fn crash_resume_reports_an_at_most_once_tool_to_the_model_instead_of_reinvoking_it() {
    let crashed = drive(&scenario("crash_resume_at_most_once"), fixture_tool).unwrap();

    let from_the_call: Vec<Value> = journal_entries(&crashed.journal)
        .into_iter()
        .skip_while(|entry| entry["type"] != "tool_called")
        .take(3)
        .collect();
    assert_eq!(
        crashed.invocations,
        BTreeMap::from([(
            "call_1".to_owned(),
            vec!["acme/crash_resume_at_most_once/3".to_owned()]
        )])
    );
    assert_eq!(
        from_the_call,
        [
            json!({"call_id": "call_1", "seq": 3, "tool": "add", "type": "tool_called", "v": 1}),
            json!({"effect": 3, "error": {"message": INTERRUPTED}, "seq": 4, "type": "tool_returned", "v": 1}),
            json!({"attempt": 0, "model": "gpt-5.5", "seq": 5, "type": "model_called", "v": 1}),
        ]
    );
}

#[test]
fn parallel_tools_run_concurrently() {
    let rendezvous = Rendezvous {
        arrived: Mutex::new(0),
        everyone: Condvar::new(),
    };
    let meeting_tool = |call: &ToolCall<'_>| {
        if rendezvous.all_arrive_within(RENDEZVOUS_TIMEOUT) {
            fixture_tool(call)
        } else {
            Err("tools did not run concurrently".to_owned())
        }
    };

    let drive = drive(&scenario("parallel_tools"), meeting_tool).unwrap();

    assert_eq!(drive.golden(), golden("parallel_tools"));
}

#[test]
fn bless_refuses_on_failed_expectation() {
    let mut scenarios = suite_scenarios(Suite::Core);
    let crash_resume = scenarios
        .iter_mut()
        .find(|scenario| scenario.name == "crash_resume")
        .unwrap();
    crash_resume.expect.output = Some("not what the model said".to_owned());

    let Err(refusals) = bless(&scenarios) else {
        panic!("bless must refuse a failed expectation");
    };

    assert_eq!(refusals.len(), 1, "{refusals:?}");
    assert_eq!(refusals[0].scenario, "crash_resume");
    assert!(
        matches!(&refusals[0].reason, Reason::Mismatch(mismatch) if mismatch.field == "expect.output"),
        "{refusals:?}"
    );
}

#[test]
fn history_request_fixtures_send_one_mib_provider_request() {
    for codec in ProviderCodec::ALL {
        let setup = HistorySetup::load_provider(codec);
        let mut run = setup.ready_run();

        let doc = ok_doc(&mut run, setup.last_tool_result());

        let [effect] = doc["effects"].as_array().unwrap().as_slice() else {
            panic!("{codec:?}: expected one effect");
        };
        assert_eq!(effect["type"], "model_call", "{codec:?}");
        let request = effect["request"].as_str().unwrap();
        assert!(request.len() >= 1_048_576, "{codec:?}: {}", request.len());
    }
}

#[test]
fn bless_writes_core_providers_and_governance_goldens_idempotent() {
    let scenarios = [
        suite_scenarios(Suite::Core),
        suite_scenarios(Suite::Providers),
        suite_scenarios(Suite::Governance),
    ]
    .concat();

    let blessed = bless(&scenarios).unwrap_or_else(|refusals| panic!("{refusals:?}"));

    let goldens_in = |dir: &Path| {
        blessed
            .iter()
            .filter(|file| file.path.starts_with(dir))
            .count()
    };
    for suite in [Suite::Core, Suite::Providers, Suite::Governance] {
        assert_eq!(
            goldens_in(&suite.golden_relative_dir()),
            names(suite).len(),
            "{suite:?}"
        );
    }
    for file in &blessed {
        let path = conformance_dir().join(&file.path);
        let committed =
            fs::read_to_string(&path).unwrap_or_else(|error| panic!("{}: {error}", path.display()));
        assert_eq!(file.contents, committed, "{}", file.path.display());
    }
}

#[test]
fn bless_writes_drift_goldens_idempotent() {
    let scenarios = suite_scenarios(Suite::Drift);

    let blessed = bless(&scenarios).unwrap_or_else(|refusals| panic!("{refusals:?}"));

    let drift_goldens: Vec<_> = blessed
        .iter()
        .filter(|file| file.path.starts_with(Suite::Drift.golden_relative_dir()))
        .collect();
    assert_eq!(drift_goldens.len(), scenarios.len());
    for file in drift_goldens {
        let path = conformance_dir().join(&file.path);
        let committed =
            fs::read_to_string(&path).unwrap_or_else(|error| panic!("{}: {error}", path.display()));
        assert_eq!(file.contents, committed, "{}", file.path.display());
    }
}

#[test]
fn drift_goldens_start_with_the_pinned_run_started() {
    for scenario in suite_scenarios(Suite::Drift) {
        let name = &scenario.name;
        let golden = fs::read_to_string(drift_golden_path(name))
            .unwrap_or_else(|error| panic!("{name}: {error}"));
        let golden: Vec<&str> = golden.lines().collect();
        let start = serde_json::to_vec(&scenario.start).unwrap();
        let pinned = ok_doc(&mut Run::new(), &start);
        let mut recorded = scenario.clone();
        recorded.start["agent"]["runtime"] = scenario.recorded_runtime.clone().unwrap();
        let recorded =
            drive(&recorded, fixture_tool).unwrap_or_else(|error| panic!("{name}: {error}"));

        assert_eq!(json!(golden[0]), pinned["entries"][0], "{name}");
        assert_eq!(golden[1..], recorded.journal[1..], "{name}");
    }
}

#[test]
fn records_reach_min_bytes_minimally() {
    let records = records(16_384);
    let record_bytes: Vec<usize> = records
        .as_array()
        .unwrap()
        .iter()
        .map(|record| serde_json::to_string(record).unwrap().len() + 1)
        .collect();
    let total: usize = record_bytes.iter().sum();
    let text = records.to_string();

    assert!(total >= 16_384, "{total}");
    assert!(total - record_bytes.last().unwrap() < 16_384, "{total}");
    for fragment in [
        r#"\""#,
        r#"\n"#,
        "é",
        "13.5",
        "true",
        "false",
        r#"["red","large"]"#,
    ] {
        assert!(text.contains(fragment), "{fragment}");
    }
}

#[test]
fn every_scenario_has_goldens_and_every_golden_a_scenario() {
    for suite in Suite::ALL {
        let goldens_dir = suite.golden_relative_dir();
        let goldens: BTreeSet<String> = fs::read_dir(conformance_dir().join(&goldens_dir))
            .unwrap()
            .map(|entry| entry.unwrap().path())
            .filter(|path| path.is_dir() || is_golden(&goldens_dir.join(path.file_name().unwrap())))
            .map(|path| path.file_stem().unwrap().to_string_lossy().into_owned())
            .collect();
        let scenarios: BTreeSet<String> = suite.scenario_names().unwrap().into_iter().collect();

        assert_eq!(scenarios, goldens, "{suite:?}");
    }
}

#[test]
fn goldens_are_one_entry_per_line_with_trailing_newline() {
    let paths = [
        Suite::Core,
        Suite::Providers,
        Suite::Governance,
        Suite::Drift,
    ]
    .into_iter()
    .flat_map(|suite| {
        names(suite)
            .into_iter()
            .map(move |name| conformance_dir().join(suite.golden_relative_path(&name)))
    });
    for path in paths {
        let name = path.display();
        let golden = fs::read_to_string(&path).unwrap_or_else(|error| panic!("{name}: {error}"));
        let lines: Vec<&str> = golden.split_terminator('\n').collect();

        assert!(golden.ends_with('\n'), "{name}");
        for (seq, line) in lines.iter().enumerate() {
            let entry: Value =
                serde_json::from_str(line).unwrap_or_else(|error| panic!("{name}[{seq}]: {error}"));
            assert_eq!(entry["seq"], json!(seq), "{name}[{seq}]");
        }
    }
}

#[test]
fn bench_fixtures_drive_core_as_specified() {
    let mut plain = Run::new();
    let started = ok_doc(&mut plain, &bench_fixture("start.json"));
    let run_started: Value = serde_json::from_str(started["entries"][0].as_str().unwrap()).unwrap();
    let tool_names: Vec<&Value> = run_started["agent"]["tools"]
        .as_array()
        .unwrap()
        .iter()
        .map(|tool| &tool["name"])
        .collect();

    assert_eq!(count(&started, "effects"), 1);
    assert_eq!(started["effects"][0]["type"], "model_call");
    assert_eq!(run_started["input"], "a".repeat(4_096));
    assert_eq!(tool_names, [&json!("add"), &json!("echo"), &json!("fail")]);

    let step = ok_doc(&mut plain, &bench_fixture("step-model-result.json"));

    assert_eq!(count(&step, "entries"), 11);
    assert_eq!(count(&step, "effects"), 10);
    for (index, effect) in step["effects"].as_array().unwrap().iter().enumerate() {
        assert_eq!(effect["call_id"], format!("s{index}"));
        assert_eq!(effect["arguments"], json!({"text": "c".repeat(400)}));
    }

    let mut history = Run::new();
    ok_doc(&mut history, &bench_fixture("history-start.json"));
    let echo_calls: Vec<Value> = (0..64)
        .map(|index| {
            json!({"type": "tool_call", "id": format!("c{index}"), "name": "echo", "arguments": {"text": "x"}})
        })
        .collect();
    let model_result =
        json!({"type": "model_result", "effect": 1, "response": {"content": echo_calls}});
    let fanned_out = ok_doc(&mut history, model_result.to_string().as_bytes());
    let tool_output: Value =
        serde_json::from_slice(&bench_fixture("history-tool-output.json")).unwrap();
    let last_result = fanned_out["effects"]
        .as_array()
        .unwrap()
        .iter()
        .map(|effect| {
            let tool_result =
                json!({"type": "tool_result", "effect": effect["seq"], "output": tool_output});
            ok_doc(&mut history, tool_result.to_string().as_bytes())
        })
        .last()
        .unwrap();
    let request = last_result["effects"][0]["request"].as_str().unwrap();

    assert_eq!(count(&fanned_out, "effects"), 64);
    assert!(request.len() >= 1_048_576, "{}", request.len());
}

#[test]
fn governed_start_fixture_starts_the_plain_start_with_50_rules_and_100_secrets() {
    let plain: Value = serde_json::from_slice(&bench_fixture("start.json")).unwrap();
    let governed_start_bytes = bench_fixture(GOVERNED_START_FIXTURE);
    let governed_start: Value = serde_json::from_slice(&governed_start_bytes).unwrap();
    let rules = &governed_start["agent"]["permissions"];

    let started = ok_doc(&mut Run::new(), &governed_start_bytes);

    assert_eq!(count(rules, "allow") + count(rules, "deny"), 50);
    assert_eq!(secret_values(&governed_start).len(), 100);
    assert_eq!(governed_start["input"], plain["input"]);
    assert_eq!(governed_start["agent"]["tools"], plain["agent"]["tools"]);
    assert_eq!(count(&started, "effects"), 1);
    assert_eq!(started["effects"][0]["type"], "model_call");
}

#[test]
fn governed_tool_result_fixtures_return_4_kib_prose_and_call_the_model_again() {
    let start: Value = serde_json::from_slice(&bench_fixture(GOVERNED_START_FIXTURE)).unwrap();
    let tool_result: Value =
        serde_json::from_slice(&bench_fixture(GOVERNED_TOOL_RESULT_FIXTURE)).unwrap();
    let secrets = secret_values(&start);
    let output = tool_result["output"].as_str().unwrap();
    let secret_prefix_candidates = output
        .as_bytes()
        .windows(2)
        .filter(|pair| {
            secrets
                .iter()
                .any(|secret| secret.as_bytes().starts_with(pair))
        })
        .count();
    let mut run = Run::new();
    ok_doc(&mut run, &bench_fixture(GOVERNED_START_FIXTURE));

    let called = ok_doc(&mut run, &bench_fixture(GOVERNED_MODEL_RESULT_FIXTURE));
    let returned = ok_doc(&mut run, &bench_fixture(GOVERNED_TOOL_RESULT_FIXTURE));

    assert_eq!(output.len(), 4_096);
    assert_eq!(secret_prefix_candidates, 121);
    assert!(secrets.iter().all(|secret| !output.contains(secret)));
    assert_eq!(count(&called, "effects"), 1);
    assert_eq!(called["effects"][0]["type"], "tool_call");
    assert_eq!(called["effects"][0]["seq"], tool_result["effect"]);
    assert!(entry_types(&returned).contains(&"tool_returned".to_owned()));
    assert_eq!(effect_types(&returned), ["model_call"]);
}

#[test]
fn governed_step_grants_each_call_only_by_the_last_allow_rule_of_its_tool() {
    let start_bytes = bench_fixture(GOVERNED_START_FIXTURE);
    let start: Value = serde_json::from_slice(&start_bytes).unwrap();
    let permissions = &start["agent"]["permissions"];
    let mut run = Run::new();
    ok_doc(&mut run, &start_bytes);

    let step = ok_doc(&mut run, &governed_step_model_result());

    assert_eq!(effect_types(&step), ["tool_call"; 10]);
    for effect in step["effects"].as_array().unwrap() {
        let tool = effect["tool"].as_str().unwrap();
        let arguments: Value = match &effect["arguments"] {
            Value::String(text) => serde_json::from_str(text).unwrap(),
            other => other.clone(),
        };
        let allow = rules_of(&permissions["allow"], tool);
        let deny = rules_of(&permissions["deny"], tool);
        let admitting: Vec<usize> = allow
            .iter()
            .enumerate()
            .filter(|(_, rule)| rule_admits(rule, &arguments))
            .map(|(index, _)| index)
            .collect();

        assert_eq!(admitting, [allow.len() - 1], "{tool} {arguments}");
        assert!(!deny.is_empty(), "{tool}");
        assert!(!deny.iter().any(|rule| rule_admits(rule, &arguments)));
    }
}

#[test]
fn governed_history_setup_grants_64_calls_and_requests_at_least_1_mib() {
    let setup = HistorySetup::load_governed();
    let mut run = setup.ready_run();

    let doc = ok_doc(&mut run, setup.last_tool_result());

    assert_eq!(effect_types(&doc), ["model_call"]);
    assert!(doc["effects"][0]["request"].as_str().unwrap().len() >= 1_048_576);
}

fn ready(next: &NextInput) -> Run {
    let mut run = Run::new();
    for earlier in &next.setup {
        ok_doc(&mut run, earlier);
    }
    run
}

fn decoded(bytes: &[u8]) -> Value {
    serde_json::from_slice(bytes).unwrap()
}

fn chain_depth(agents: &Value, from: &str) -> usize {
    match agents[from]["as_tools"].as_array().map(Vec::as_slice) {
        Some([next]) => 1 + chain_depth(agents, next["agent"].as_str().unwrap()),
        _ => 1,
    }
}

#[test]
fn child_start_starts_a_child_holding_twenty_reachable_agents() {
    let child = child_start();
    let start = decoded(&child.input);

    let started = ok_doc(&mut ready(&child), &child.input);

    assert!(child.setup.is_empty());
    assert_eq!(start["lineage"]["depth"], 1);
    assert_eq!(start["agents"].as_object().unwrap().len(), 20);
    assert_eq!(secret_values(&start).len(), 100);
    assert_eq!(effect_types(&started), ["model_call"]);
}

#[test]
fn tree_inputs_load_a_depth_four_tree_beside_the_governed_rules() {
    let governed_start: Value =
        serde_json::from_slice(&bench_fixture(GOVERNED_START_FIXTURE)).unwrap();
    for (next, expected) in [
        (tree_tool_result(), vec!["model_call"]),
        (tree_step(), vec!["tool_call"; 10]),
    ] {
        let start = decoded(&next.setup[0]);

        let doc = ok_doc(&mut ready(&next), &next.input);

        assert_eq!(chain_depth(&start["agents"], "a1"), 4);
        assert_eq!(start["agent"]["as_tools"][0]["agent"], "a1");
        assert_eq!(
            count(&start["agent"]["permissions"], "allow"),
            count(&governed_start["agent"]["permissions"], "allow") + 1
        );
        assert_eq!(secret_values(&start).len(), 100);
        assert_eq!(effect_types(&doc), expected);
    }
    let setup = HistorySetup::load_tree();
    let mut run = setup.ready_run();

    let doc = ok_doc(&mut run, setup.last_tool_result());

    assert_eq!(effect_types(&doc), ["model_call"]);
    assert!(doc["effects"][0]["request"].as_str().unwrap().len() >= 1_048_576);
}

#[test]
fn workflow_step_answers_the_49th_of_50_steps_with_the_next_call() {
    let next = workflow_step();
    let start = decoded(&next.setup[0]);

    let doc = ok_doc(&mut ready(&next), &next.input);

    assert_eq!(count(&start["workflow"], "steps"), 50);
    assert_eq!(chain_depth(&start["agents"], "a1"), 4);
    assert_eq!(next.setup.len(), 49);
    assert_eq!(effect_types(&doc), ["tool_call"]);
    assert_eq!(doc["effects"][0]["call_id"], "s49");
}

fn secret_values(start: &Value) -> Vec<String> {
    start["session"]["secrets"]
        .as_object()
        .unwrap()
        .values()
        .flat_map(|group| group.as_object().unwrap().values())
        .map(|secret| secret.as_str().unwrap().to_owned())
        .collect()
}

fn entry_types(doc: &Value) -> Vec<String> {
    doc["entries"]
        .as_array()
        .unwrap()
        .iter()
        .map(|entry| {
            let entry: Value = serde_json::from_str(entry.as_str().unwrap()).unwrap();
            entry["type"].as_str().unwrap().to_owned()
        })
        .collect()
}

fn effect_types(doc: &Value) -> Vec<&str> {
    doc["effects"]
        .as_array()
        .unwrap()
        .iter()
        .map(|effect| effect["type"].as_str().unwrap())
        .collect()
}

fn rules_of<'r>(rules: &'r Value, tool: &str) -> Vec<&'r Value> {
    rules
        .as_array()
        .unwrap()
        .iter()
        .filter(|rule| rule["tool"] == tool)
        .collect()
}

fn rule_admits(rule: &Value, arguments: &Value) -> bool {
    rule["args"]["properties"]
        .as_object()
        .unwrap()
        .iter()
        .all(|(parameter, schema)| {
            schema["enum"]
                .as_array()
                .unwrap()
                .contains(&arguments[parameter])
        })
}

fn providers_scenario_text(edit: impl FnOnce(&mut Value)) -> String {
    let mut scenario = json!({
        "start": {"type": "start", "run_id": "r", "agent": {"name": "a", "model": "gpt-5.5", "instructions": "", "tools": [], "runtime": {}}, "input": "hi"},
        "model": [
            {"http": {"status": 200, "headers": {"retry-after": "1"}, "body_file": "openai-text.json"}},
            {"failure": "timeout"},
            {"content": [{"type": "text", "text": "hi"}]},
        ],
        "random": 7,
        "now_ms": 9,
        "expect": {"status": "completed", "output": "hi", "tool_invocations": {}},
    });
    edit(&mut scenario);
    scenario.to_string()
}

#[test]
fn providers_scenario_parse_rejects_unknown_and_both_bodies() {
    let parsed = Scenario::parse_providers("valid", &providers_scenario_text(|_| {}))
        .unwrap_or_else(|error| panic!("{error}"));
    let openai_text =
        fs::read_to_string(conformance_dir().join("providers/provider/openai-text.json")).unwrap();
    let model_results: Vec<Value> = parsed
        .model
        .iter()
        .map(|entry| entry.model_result(4))
        .collect();

    assert_eq!(
        model_results,
        [
            json!({"type": "model_result", "effect": 4, "http": {"status": 200, "headers": {"retry-after": "1"}, "body": openai_text}, "now_ms": 9, "random": 7}),
            json!({"type": "model_result", "effect": 4, "failure": "timeout", "random": 7}),
            json!({"type": "model_result", "effect": 4, "response": {"content": [{"type": "text", "text": "hi"}]}}),
        ]
    );

    let cases = [
        (
            "/model/0/http/body",
            Some(json!("{}")),
            "exactly one of body and body_file",
        ),
        (
            "/model/0/http/body_file",
            None,
            "exactly one of body and body_file",
        ),
        (
            "/model/0/http/trailers",
            Some(json!({})),
            "model[0].http.trailers is not a known field",
        ),
        (
            "/model/1/http",
            Some(json!({"status": 200})),
            "model[1].failure is not a known field",
        ),
        (
            "/model/0/http/body_file",
            Some(json!("../x.json")),
            "model[0].http.body_file must be a file name",
        ),
        (
            "/seed",
            Some(json!(1)),
            "scenario.seed is not a known field",
        ),
        ("/now_ms", None, "scenario.now_ms is required"),
        (
            "/random",
            Some(json!(4_294_967_296_u64)),
            "random must be a u32",
        ),
        ("/expect/status", None, "expect.status is required"),
        (
            "/expect/status",
            Some(json!("stopped")),
            "expect.output only for completed",
        ),
        ("/expect/output", None, "expect.output is required"),
    ];
    for (pointer, replacement, problem) in cases {
        let case = format!("{pointer} = {replacement:?}");
        let (parent, key) = pointer.rsplit_once('/').unwrap();
        let edit = |scenario: &mut Value| {
            let parent = scenario
                .pointer_mut(parent)
                .unwrap()
                .as_object_mut()
                .unwrap();
            match replacement {
                Some(value) => parent.insert(key.to_owned(), value),
                None => parent.remove(key),
            };
        };
        let Err(error) = Scenario::parse_providers("invalid", &providers_scenario_text(edit))
        else {
            panic!("{case}: accepted");
        };

        assert!(error.to_string().contains(problem), "{case}: {error}");
    }
}

fn drift_scenario_text(edit: impl FnOnce(&mut Value)) -> String {
    let mut scenario = json!({
        "start": {"type": "start", "v": 1, "run_id": "r", "tenant": "acme", "agent": {"name": "a", "model": "gpt-5.5", "instructions": "", "tools": [], "runtime": {"retry": {"base_ms": 100}}}, "input": "hi"},
        "recorded_runtime": {"retry": {"base_ms": 1000}},
        "model": [{"content": [{"type": "text", "text": "hi"}]}],
        "random": 7,
        "now_ms": 9,
        "expect": {"status": "completed", "output": "hi", "tool_invocations": {}},
    });
    edit(&mut scenario);
    scenario.to_string()
}

#[test]
fn drift_scenario_requires_recorded_runtime_and_other_suites_refuse_it() {
    type Parse = fn(&str, &str) -> Result<Scenario, ScenarioError>;
    let parsed = Scenario::parse_drift("valid", &drift_scenario_text(|_| {}))
        .unwrap_or_else(|error| panic!("{error}"));

    assert_eq!(
        parsed.recorded_runtime,
        Some(json!({"retry": {"base_ms": 1000}}))
    );

    let cases: [(Parse, String, &str); 3] = [
        (
            Scenario::parse_drift,
            drift_scenario_text(|scenario| {
                scenario.as_object_mut().unwrap().remove("recorded_runtime");
            }),
            "scenario.recorded_runtime is required",
        ),
        (
            Scenario::parse_drift,
            drift_scenario_text(|scenario| scenario["recorded_runtime"] = json!([])),
            "recorded_runtime must be an object",
        ),
        (
            Scenario::parse_providers,
            providers_scenario_text(|scenario| scenario["recorded_runtime"] = json!({})),
            "scenario.recorded_runtime is not a known field",
        ),
    ];
    for (parse, text, problem) in cases {
        let Err(error) = parse("invalid", &text) else {
            panic!("{problem}: accepted");
        };

        assert!(error.to_string().contains(problem), "{problem}: {error}");
    }
}

fn governance_scenario_text(edit: impl FnOnce(&mut Value)) -> String {
    let mut scenario = json!({
        "start": {"type": "start", "v": 1, "run_id": "r", "tenant": "acme", "agent": {"name": "a", "model": "gpt-5.5", "instructions": "", "tools": [], "runtime": {}}, "input": "hi"},
        "model": [
            {"content": [{"type": "text", "text": "hi"}]},
            {"stream": {
                "batches": [[{"event": "message", "data": "a"}], [{"event": "message", "data": "b"}, {"event": "message", "data": "[DONE]"}]],
                "status": 200,
                "headers": {"content-type": "text/event-stream"},
            }},
        ],
        "random": 3,
        "now_ms": 5,
        "agent_file": {"format": "yaml", "path": "agents/full.yaml"},
        "session": {"secrets": {"user": {"token": "canary-token-1"}}},
        "tool_outputs": {"c1": {"output": {"n": 1}}, "c2": {"error": "boom"}},
        "approvals": {"c3": {"approved": true, "actor": "ops-7"}},
        "close": {"actor": "ops-7"},
        "expect": {"status": "completed", "output": "hi", "tool_invocations": {}},
    });
    edit(&mut scenario);
    scenario.to_string()
}

#[test]
fn governance_scenario_parse_reads_journal_version_1_fields_and_rejects_malformed() {
    let parsed = Scenario::parse_governance("valid", &governance_scenario_text(|_| {}))
        .unwrap_or_else(|error| panic!("{error}"));

    assert_eq!(
        parsed.session,
        Some(json!({"secrets": {"user": {"token": "canary-token-1"}}}))
    );
    assert_eq!(
        parsed.tool_outputs,
        BTreeMap::from([
            ("c1".to_owned(), Ok(json!({"n": 1}))),
            ("c2".to_owned(), Err("boom".to_owned())),
        ])
    );
    assert_eq!(parsed.approvals["c3"].actor.as_deref(), Some("ops-7"));
    assert_eq!(
        parsed.close.and_then(|close| close.actor).as_deref(),
        Some("ops-7")
    );
    let agent_file = parsed.agent_file.unwrap();
    assert_eq!(agent_file.format, "yaml");
    assert_eq!(
        agent_file.text,
        fs::read_to_string(conformance_dir().join("governance/agents/full.yaml")).unwrap()
    );
    let stream = &parsed.model[1];
    assert_eq!(
        stream.stream_inputs(4),
        [
            json!({"type": "model_stream", "effect": 4, "events": [{"event": "message", "data": "a"}]}),
            json!({"type": "model_stream", "effect": 4, "events": [{"event": "message", "data": "b"}, {"event": "message", "data": "[DONE]"}]}),
        ]
    );
    assert_eq!(
        stream.model_result(4),
        json!({"type": "model_result", "effect": 4, "stream_end": {"status": 200, "headers": {"content-type": "text/event-stream"}}, "now_ms": 5, "random": 3})
    );
    assert_eq!(parsed.model[0].stream_inputs(4), Vec::<Value>::new());

    let cases = [
        ("/start/v", None, "start.v must be 1"),
        (
            "/model/1/stream/batches/1/0/data",
            None,
            "model[1].stream.batches[1][0].data is required",
        ),
        (
            "/model/1/stream/batches/0/0/event",
            Some(json!(1)),
            "model[1].stream.batches[0][0].event must be a string",
        ),
        (
            "/model/1/stream/batches/0/0/id",
            Some(json!("7")),
            "model[1].stream.batches[0][0].id is not a known field",
        ),
        (
            "/model/1/stream/batches",
            Some(json!({})),
            "model[1].stream.batches must be an array",
        ),
        (
            "/model/1/stream/status",
            None,
            "model[1].stream.status is required",
        ),
        (
            "/model/1/stream/body",
            Some(json!("")),
            "model[1].stream.body is not a known field",
        ),
        (
            "/agent_file/format",
            Some(json!("toml")),
            "agent_file.format must be json or yaml",
        ),
        (
            "/agent_file/path",
            Some(json!("agents/../../providers/scenarios/trim.json")),
            "agent_file.path must be agents/{file}",
        ),
        (
            "/agent_file/path",
            Some(json!("agents/missing.yaml")),
            "cannot read",
        ),
        ("/start/v", Some(json!(0)), "start.v must be 1"),
        (
            "/tool_outputs/c1/error",
            Some(json!("x")),
            "tool_outputs.c1 needs exactly one of output and error",
        ),
        (
            "/tool_outputs/c2/error",
            None,
            "tool_outputs.c2 needs exactly one of output and error",
        ),
        (
            "/tool_outputs/c2/error",
            Some(json!(5)),
            "tool_outputs.c2.error must be a string",
        ),
        ("/close/at", Some(json!(1)), "close.at is not a known field"),
        (
            "/approvals/c3/actor",
            Some(json!(7)),
            "approvals.c3.actor must be a string",
        ),
        ("/session", Some(json!("x")), "session must be an object"),
    ];
    for (pointer, replacement, problem) in cases {
        let case = format!("{pointer} = {replacement:?}");
        let (parent, key) = pointer.rsplit_once('/').unwrap();
        let edit = |scenario: &mut Value| {
            let parent = scenario
                .pointer_mut(parent)
                .unwrap()
                .as_object_mut()
                .unwrap();
            match replacement {
                Some(value) => parent.insert(key.to_owned(), value),
                None => parent.remove(key),
            };
        };
        let Err(error) = Scenario::parse_governance("invalid", &governance_scenario_text(edit))
        else {
            panic!("{case}: accepted");
        };

        assert!(error.to_string().contains(problem), "{case}: {error}");
    }
}

#[test]
fn scenario_answer_matches_golden() {
    assert_matches_golden("answer");
}

#[test]
fn scenario_one_tool_matches_golden() {
    assert_matches_golden("one_tool");
}

#[test]
fn scenario_parallel_tools_matches_golden() {
    assert_matches_golden("parallel_tools");
}

#[test]
fn scenario_tool_error_matches_golden() {
    assert_matches_golden("tool_error");
}

#[test]
fn scenario_approve_matches_golden() {
    assert_matches_golden("approve");
}

#[test]
fn scenario_deny_matches_golden() {
    assert_matches_golden("deny");
}

#[test]
fn scenario_crash_resume_matches_golden() {
    assert_matches_golden("crash_resume");
}

#[test]
fn scenario_crash_resume_at_most_once_matches_golden() {
    assert_matches_golden("crash_resume_at_most_once");
}
