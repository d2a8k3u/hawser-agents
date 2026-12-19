use std::fs;
use std::path::Path;

use hawser_agents_host_rust::{
    DriveError, Scenario, Suite, composition_goldens, drive_resumed, drive_tree, drive_tree_from,
    fixture_tool, golden_path, governance_golden_path, providers_golden_path,
};
use serde_json::{Value, json};

const EFFECT_ENTRY_TYPES: [&str; 3] = ["model_called", "tool_called", "approval_requested"];

fn names(suite: Suite) -> Vec<String> {
    suite
        .scenario_names()
        .unwrap_or_else(|error| panic!("{error}"))
}

fn entries_at(path: &Path) -> Vec<String> {
    fs::read_to_string(path)
        .unwrap_or_else(|error| panic!("golden {}: {error}", path.display()))
        .lines()
        .map(str::to_owned)
        .collect()
}

fn golden_entries(name: &str) -> Vec<String> {
    entries_at(&golden_path(name))
}

fn scenario(name: &str) -> Scenario {
    Scenario::load(name).unwrap_or_else(|error| panic!("{error}"))
}

fn core_error(result: Result<impl std::fmt::Debug, DriveError>) -> (String, Option<u64>) {
    match result {
        Err(DriveError::Core { kind, seq, .. }) => (kind, seq),
        other => panic!("expected a core error, got {other:?}"),
    }
}

#[test]
fn replay_every_prefix_matches_golden() {
    for name in names(Suite::Core) {
        let scenario = scenario(&name);
        let golden = golden_entries(&name);
        for prefix_len in 1..=golden.len() {
            let drive = drive_resumed(&scenario, &golden[..prefix_len], fixture_tool)
                .unwrap_or_else(|error| panic!("{name}[..{prefix_len}]: {error}"));

            assert_eq!(drive.journal, golden, "{name}[..{prefix_len}]");
        }
    }
}

#[test]
fn providers_replay_every_prefix_matches_golden() {
    for name in names(Suite::Providers) {
        let scenario = Scenario::load_providers(&name).unwrap_or_else(|error| panic!("{error}"));
        let golden = entries_at(&providers_golden_path(&name));
        for prefix_len in 1..=golden.len() {
            let drive = drive_resumed(&scenario, &golden[..prefix_len], fixture_tool)
                .unwrap_or_else(|error| panic!("{name}[..{prefix_len}]: {error}"));

            assert_eq!(drive.journal, golden, "{name}[..{prefix_len}]");
        }
    }
}

#[test]
fn providers_tampered_entry_is_non_determinism() {
    let mut journal = entries_at(&providers_golden_path("retry_after"));
    let (seq, mut retry) = journal
        .iter()
        .enumerate()
        .find_map(|(seq, entry)| {
            let parsed: Value = serde_json::from_str(entry).unwrap();
            parsed.get("delay_ms").is_some().then_some((seq, parsed))
        })
        .expect("retry_after golden has a delayed model_called");
    retry["delay_ms"] = json!(retry["delay_ms"].as_u64().unwrap() + 1);
    journal[seq] = retry.to_string();

    let result = drive_resumed(
        &Scenario::load_providers("retry_after").unwrap(),
        &journal,
        fixture_tool,
    );

    assert_eq!(
        core_error(result),
        ("non_determinism".to_owned(), Some(seq as u64))
    );
}

#[test]
fn governance_replay_every_prefix_matches_golden() {
    for name in names(Suite::Governance) {
        let scenario = Scenario::load_governance(&name).unwrap_or_else(|error| panic!("{error}"));
        let golden = entries_at(&governance_golden_path(&name));
        for prefix_len in 1..=golden.len() {
            let drive = drive_resumed(&scenario, &golden[..prefix_len], fixture_tool)
                .unwrap_or_else(|error| panic!("{name}[..{prefix_len}]: {error}"));

            assert_eq!(drive.journal, golden, "{name}[..{prefix_len}]");
        }
    }
}

#[test]
fn governance_tampered_entry_is_non_determinism() {
    let name = "permission_deny_over_allow";
    let mut journal = entries_at(&governance_golden_path(name));
    let seq = journal
        .iter()
        .position(|entry| entry.contains(r#""rule":"deny[0]""#))
        .expect("the golden journals a denial by deny[0]");
    journal[seq] = journal[seq].replace("deny[0]", "deny[1]");

    let result = drive_resumed(
        &Scenario::load_governance(name).unwrap(),
        &journal,
        fixture_tool,
    );

    assert_eq!(
        core_error(result),
        ("non_determinism".to_owned(), Some(seq as u64))
    );
}

#[test]
fn composition_replay_every_prefix_matches_golden() {
    for name in names(Suite::Composition) {
        let scenario = Scenario::load_composition(&name).unwrap_or_else(|error| panic!("{error}"));
        let goldens =
            composition_goldens(&name).unwrap_or_else(|error| panic!("goldens {name}: {error}"));
        let recorded =
            drive_tree(&scenario, fixture_tool).unwrap_or_else(|error| panic!("{name}: {error}"));
        for entries in 1..=recorded.appended.len() {
            let resumed = drive_tree_from(&scenario, &recorded, entries, fixture_tool)
                .unwrap_or_else(|error| panic!("{name}[..{entries}]: {error}"));

            assert_eq!(resumed.goldens(), goldens, "{name}[..{entries}]");
        }
    }
}

#[test]
fn composition_tampered_entry_is_non_determinism() {
    let name = "as_tool";
    let scenario = Scenario::load_composition(name).unwrap();
    let mut recorded = drive_tree(&scenario, fixture_tool).unwrap();
    let root = recorded.runs.get_mut(name).unwrap();
    let seq = root
        .iter()
        .position(|entry| entry.contains(r#""type":"child_started""#))
        .expect("the as_tool root journals child_started");
    root[seq] = root[seq].replace("call_ask", "call_other");

    let result = drive_tree_from(&scenario, &recorded, recorded.appended.len(), fixture_tool);

    assert_eq!(
        core_error(result),
        ("non_determinism".to_owned(), Some(seq as u64))
    );
}

#[test]
fn resume_empty_journal_is_invalid_journal() {
    let result = drive_resumed(&scenario("answer"), &[], fixture_tool);

    assert_eq!(core_error(result), ("invalid_journal".to_owned(), Some(0)));
}

#[test]
fn tampered_golden_entry_is_non_determinism_with_seq() {
    for name in names(Suite::Core) {
        let mut journal = golden_entries(&name);
        let (seq, entry) = journal
            .iter()
            .enumerate()
            .find_map(|(seq, entry)| {
                let parsed: Value = serde_json::from_str(entry).unwrap();
                let is_effect = EFFECT_ENTRY_TYPES
                    .iter()
                    .any(|kind| parsed["type"] == *kind);
                is_effect.then_some((seq, parsed))
            })
            .unwrap_or_else(|| panic!("{name} has no effect entry"));
        journal[seq] = serde_json::to_string_pretty(&entry).unwrap();

        let result = drive_resumed(&scenario(&name), &journal, fixture_tool);

        assert_eq!(
            core_error(result),
            ("non_determinism".to_owned(), Some(seq as u64)),
            "{name}"
        );
    }
}
