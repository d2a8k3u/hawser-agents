use std::collections::{BTreeMap, BTreeSet};
use std::fs;
use std::panic::{AssertUnwindSafe, catch_unwind};
use std::path::{Path, PathBuf};

use hawser_agents_host_rust::{
    DriveError, Scenario, Suite, conformance_dir, drift_golden_path, drive_resumed, drive_tree,
    drive_tree_from, fixture_tool, providers_golden_path,
};
use serde_json::Value;

const TAMPER_TABLE: &str = "drift/tamper.json";
const SWAP_SEQS: usize = 2;
const BUDGET_SCENARIO_PREFIX: &str = "budget_";
const INVALID_JOURNAL: &str = "invalid_journal";
const BUDGET_STOP_REASONS: [&str; 3] = ["budget_steps", "budget_model_calls", "budget_tokens"];
const CONTEXT_STOP_REASON: &str = "context_too_large";

const DECISION_TYPES: [&str; 13] = [
    "model_called",
    "tool_called",
    "run_completed",
    "approval_requested",
    "tool_denied",
    "history_trimmed",
    "run_suspended",
    "run_stopped",
    "step_started",
    "branch_taken",
    "handed_off",
    "close_child",
    "child_started",
];

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
enum MutationKind {
    ChangedInput,
    EntryType,
    Order,
    EffectId,
    CallId,
}

const MUTATION_KINDS: [MutationKind; 5] = [
    MutationKind::ChangedInput,
    MutationKind::EntryType,
    MutationKind::Order,
    MutationKind::EffectId,
    MutationKind::CallId,
];

struct Row {
    golden: String,
    replace: BTreeMap<usize, String>,
    error: (String, u64),
}

struct GoldenRef {
    suite: Suite,
    scenario: String,
    run: Option<String>,
}

impl GoldenRef {
    fn parse(golden: &str) -> GoldenRef {
        let mut parts = golden.split('/');
        let suite = match parts.next() {
            Some("core") => Suite::Core,
            Some("providers") => Suite::Providers,
            Some("governance") => Suite::Governance,
            Some("composition") => Suite::Composition,
            Some("drift") => Suite::Drift,
            other => panic!("{golden}: unknown suite {other:?}"),
        };
        let scenario = parts
            .next()
            .unwrap_or_else(|| panic!("{golden}: no scenario"))
            .to_owned();
        let run = parts.next().map(str::to_owned);
        assert!(parts.next().is_none(), "{golden}: too many parts");
        assert_eq!(
            run.is_some(),
            suite == Suite::Composition,
            "{golden}: composition rows name a run, other rows do not"
        );
        GoldenRef {
            suite,
            scenario,
            run,
        }
    }

    fn scenario(&self) -> Scenario {
        let name = &self.scenario;
        match self.suite {
            Suite::Core => Scenario::load(name),
            Suite::Providers => Scenario::load_providers(name),
            Suite::Governance => Scenario::load_governance(name),
            Suite::Composition => Scenario::load_composition(name),
            Suite::Drift => Scenario::load_drift(name),
        }
        .unwrap_or_else(|error| panic!("{error}"))
    }

    fn path(&self) -> PathBuf {
        let relative = match &self.run {
            Some(run) => self.suite.run_golden_relative_path(&self.scenario, run),
            None => self.suite.golden_relative_path(&self.scenario),
        };
        conformance_dir().join(relative)
    }
}

fn entries_at(path: &Path) -> Vec<String> {
    fs::read_to_string(path)
        .unwrap_or_else(|error| panic!("golden {}: {error}", path.display()))
        .lines()
        .map(str::to_owned)
        .collect()
}

fn parse_entry(text: &str) -> Value {
    serde_json::from_str(text).unwrap_or_else(|error| panic!("entry {text}: {error}"))
}

fn tamper_rows() -> Vec<Row> {
    let path = conformance_dir().join(TAMPER_TABLE);
    let text =
        fs::read_to_string(&path).unwrap_or_else(|error| panic!("{}: {error}", path.display()));
    let table: Value =
        serde_json::from_str(&text).unwrap_or_else(|error| panic!("{}: {error}", path.display()));
    table
        .as_array()
        .unwrap_or_else(|| panic!("{TAMPER_TABLE} is not an array"))
        .iter()
        .enumerate()
        .map(|(index, row)| parse_row(index, row))
        .collect()
}

fn parse_row(index: usize, row: &Value) -> Row {
    let at = format!("{TAMPER_TABLE} row {index}");
    let golden = row["golden"]
        .as_str()
        .unwrap_or_else(|| panic!("{at}: golden is not a string"))
        .to_owned();
    let replace = row["replace"]
        .as_object()
        .unwrap_or_else(|| panic!("{at}: replace is not an object"))
        .iter()
        .map(|(seq, entry)| {
            let seq = seq
                .parse()
                .unwrap_or_else(|error| panic!("{at}: seq {seq}: {error}"));
            let entry = entry
                .as_str()
                .unwrap_or_else(|| panic!("{at}: entry {seq} is not a string"));
            (seq, entry.to_owned())
        })
        .collect();
    let (Some(kind), Some(seq)) = (row["error"][0].as_str(), row["error"][1].as_u64()) else {
        panic!("{at}: error is not [kind, seq]");
    };
    Row {
        golden,
        replace,
        error: (kind.to_owned(), seq),
    }
}

fn tamper(journal: &mut [String], replace: &BTreeMap<usize, String>, golden: &str) {
    for (&seq, entry) in replace {
        let slot = journal
            .get_mut(seq)
            .unwrap_or_else(|| panic!("{golden} has no entry at seq {seq}"));
        slot.clone_from(entry);
    }
}

fn resume_tampered(row: &Row) -> Result<(), DriveError> {
    let golden = GoldenRef::parse(&row.golden);
    let scenario = golden.scenario();
    match &golden.run {
        None => {
            let mut journal = entries_at(&golden.path());
            tamper(&mut journal, &row.replace, &row.golden);
            drive_resumed(&scenario, &journal, fixture_tool).map(drop)
        }
        Some(run) => {
            let mut recorded = drive_tree(&scenario, fixture_tool)?;
            let journal = recorded
                .runs
                .get_mut(run)
                .unwrap_or_else(|| panic!("{}: the recorded tree has no run {run}", row.golden));
            tamper(journal, &row.replace, &row.golden);
            drive_tree_from(&scenario, &recorded, recorded.appended.len(), fixture_tool).map(drop)
        }
    }
}

fn row_failure(index: usize, row: &Row) -> Option<String> {
    let at = format!("row {index} {}", row.golden);
    let (expected_kind, expected_seq) = &row.error;
    let expected = format!("{expected_kind} at seq {expected_seq}");
    match catch_unwind(AssertUnwindSafe(|| resume_tampered(row))) {
        Err(_) => Some(format!("{at}: panicked, expected {expected}")),
        Ok(Ok(())) => Some(format!("{at}: resumed, expected {expected}")),
        Ok(Err(DriveError::Core { kind, seq, .. }))
            if kind == *expected_kind && seq == Some(*expected_seq) =>
        {
            None
        }
        Ok(Err(error)) => Some(format!("{at}: {error}, expected {expected}")),
    }
}

#[test]
fn every_tamper_row_fails_with_its_kind_and_seq() {
    let rows = tamper_rows();
    assert!(!rows.is_empty(), "{TAMPER_TABLE} has no row");

    let failures: Vec<String> = rows
        .iter()
        .enumerate()
        .filter_map(|(index, row)| row_failure(index, row))
        .collect();

    assert!(failures.is_empty(), "{}", failures.join("\n"));
}

struct Mutation {
    error: (String, u64),
    seq: u64,
    swap: bool,
    pinned: Value,
    before: Value,
    after: Value,
}

impl Mutation {
    fn kind(&self) -> MutationKind {
        if self.swap {
            MutationKind::Order
        } else if self.before["type"] != self.after["type"] {
            MutationKind::EntryType
        } else if self.before["effect"] != self.after["effect"] {
            MutationKind::EffectId
        } else if self.before["call_id"] != self.after["call_id"] {
            MutationKind::CallId
        } else {
            MutationKind::ChangedInput
        }
    }

    fn rewrites(&self, entry_type: &str) -> bool {
        self.before["type"] == entry_type && self.after["type"] == entry_type
    }

    fn before_number(&self, field: &str) -> Option<u64> {
        self.before[field].as_u64()
    }

    fn after_number(&self, field: &str) -> Option<u64> {
        self.after[field].as_u64()
    }

    fn pinned_retry(&self, field: &str) -> Option<u64> {
        self.pinned["agent"]["runtime"]["retry"][field].as_u64()
    }

    fn pinned_chain_has(&self, model: &Value) -> bool {
        self.pinned["agent"]["runtime"]["chain"]
            .as_array()
            .is_some_and(|chain| chain.iter().any(|entry| entry["model"] == *model))
    }

    fn pinned_case_count(&self, step: &Value) -> Option<u64> {
        self.pinned["workflow"]["steps"]
            .as_array()?
            .iter()
            .find(|candidate| candidate["id"] == *step)?["cases"]
            .as_array()
            .map(|cases| cases.len() as u64)
    }

    fn changes_only_version(&self) -> bool {
        let mut before = self.before.clone();
        before["v"] = self.after["v"].clone();
        self.before["v"] != self.after["v"] && before == self.after
    }
}

fn mutations(rows: &[Row]) -> Vec<Mutation> {
    rows.iter()
        .flat_map(|row| {
            let journal = entries_at(&GoldenRef::parse(&row.golden).path());
            let pinned = parse_entry(&journal[0]);
            row.replace
                .iter()
                .map(|(&seq, entry)| Mutation {
                    error: row.error.clone(),
                    seq: seq as u64,
                    swap: row.replace.len() == SWAP_SEQS,
                    pinned: pinned.clone(),
                    before: parse_entry(&journal[seq]),
                    after: parse_entry(entry),
                })
                .collect::<Vec<_>>()
        })
        .collect()
}

fn known_reasons() -> BTreeSet<String> {
    Suite::ALL
        .into_iter()
        .flat_map(|suite| Scenario::load_suite(suite).unwrap_or_else(|error| panic!("{error}")))
        .filter_map(|scenario| scenario.expect.reason)
        .collect()
}

fn unknown_reason(mutation: &Mutation, entry_type: &str, known: &BTreeSet<String>) -> bool {
    mutation.after["type"] == entry_type
        && mutation.after["reason"]
            .as_str()
            .is_some_and(|reason| !known.contains(reason))
}

fn is_budget_stop(entry: &Value) -> bool {
    entry["type"] == "run_stopped"
        && entry["reason"]
            .as_str()
            .is_some_and(|reason| BUDGET_STOP_REASONS.contains(&reason))
}

fn exceeds(value: Option<u64>, limit: Option<u64>) -> bool {
    matches!((value, limit), (Some(value), Some(limit)) if value > limit)
}

type Bound<'a> = (&'static str, &'a dyn Fn(&Mutation) -> bool);

#[test]
fn tamper_table_covers_every_decision_type_and_mutation_kind() {
    let mutations = mutations(&tamper_rows());
    let known = known_reasons();

    let covered_types: BTreeSet<&str> = mutations
        .iter()
        .filter_map(|mutation| mutation.before["type"].as_str())
        .collect();
    let missing_types: Vec<&str> = DECISION_TYPES
        .into_iter()
        .filter(|entry_type| !covered_types.contains(entry_type))
        .collect();
    let covered_kinds: BTreeSet<MutationKind> = mutations.iter().map(Mutation::kind).collect();
    let missing_kinds: Vec<MutationKind> = MUTATION_KINDS
        .into_iter()
        .filter(|kind| !covered_kinds.contains(kind))
        .collect();
    let bounds: [Bound<'_>; 20] = [
        ("model_called after a budget is spent", &|m| {
            is_budget_stop(&m.before) && m.after["type"] == "model_called"
        }),
        (
            "run_stopped context_too_large after a budget is spent",
            &|m| is_budget_stop(&m.before) && m.after["reason"] == CONTEXT_STOP_REASON,
        ),
        (
            "run_stopped budget reason in place of context_too_large",
            &|m| m.before["reason"] == CONTEXT_STOP_REASON && is_budget_stop(&m.after),
        ),
        ("history_trimmed and model_called swapped", &|m| {
            m.swap && m.before["type"] == "history_trimmed" && m.after["type"] == "model_called"
        }),
        ("history_trimmed dropped shrunk", &|m| {
            m.rewrites("history_trimmed")
                && exceeds(m.before_number("dropped"), m.after_number("dropped"))
        }),
        ("history_trimmed dropped beyond the history", &|m| {
            m.rewrites("history_trimmed") && exceeds(m.after_number("dropped"), Some(m.seq))
        }),
        ("history_trimmed from_seq one late", &|m| {
            m.rewrites("history_trimmed")
                && m.after_number("from_seq") == m.before_number("from_seq").map(|seq| seq + 1)
        }),
        ("history_trimmed from_seq one early", &|m| {
            m.rewrites("history_trimmed")
                && m.after_number("from_seq").map(|seq| seq + 1) == m.before_number("from_seq")
        }),
        ("model_called model outside the pinned chain", &|m| {
            m.rewrites("model_called") && !m.pinned_chain_has(&m.after["model"])
        }),
        ("model_called attempt past max_retries", &|m| {
            m.rewrites("model_called")
                && exceeds(m.after_number("attempt"), m.pinned_retry("max_retries"))
        }),
        ("model_called attempt skips one retry", &|m| {
            m.rewrites("model_called")
                && m.before_number("attempt") >= Some(1)
                && m.after_number("attempt") == m.before_number("attempt").map(|n| n + 1)
        }),
        ("fallback model_called with delay_ms", &|m| {
            m.rewrites("model_called")
                && m.before_number("attempt") == Some(0)
                && m.before.get("delay_ms").is_none()
                && m.after.get("delay_ms").is_some()
        }),
        ("model_called delay_ms past cap_ms", &|m| {
            m.rewrites("model_called")
                && exceeds(m.after_number("delay_ms"), m.pinned_retry("cap_ms"))
        }),
        ("run_started pins max_retries 0", &|m| {
            m.rewrites("run_started")
                && m.after["agent"]["runtime"]["retry"]["max_retries"] == 0
                && m.pinned_retry("max_retries") > Some(0)
        }),
        ("run_stopped budget_tokens without a token budget", &|m| {
            m.before["type"] != "run_stopped"
                && m.after["type"] == "run_stopped"
                && m.after["reason"] == "budget_tokens"
                && m.pinned["agent"]["runtime"]["budgets"]["tokens"].is_null()
        }),
        ("run_stopped unknown reason", &|m| {
            unknown_reason(m, "run_stopped", &known)
        }),
        ("run_suspended unknown reason", &|m| {
            unknown_reason(m, "run_suspended", &known)
        }),
        ("branch_taken case out of range", &|m| {
            m.rewrites("branch_taken")
                && exceeds(
                    m.after_number("case"),
                    m.pinned_case_count(&m.after["step"]),
                )
        }),
        ("child_started effect changed", &|m| {
            m.rewrites("child_started") && m.before["effect"] != m.after["effect"]
        }),
        ("entry with an unknown v is invalid_journal", &|m| {
            m.changes_only_version() && m.error == (INVALID_JOURNAL.to_owned(), m.seq)
        }),
    ];
    let missing_bounds: Vec<&str> = bounds
        .iter()
        .filter(|(_, holds)| !mutations.iter().any(holds))
        .map(|(bound, _)| *bound)
        .collect();

    assert!(missing_types.is_empty(), "no row for {missing_types:?}");
    assert!(missing_kinds.is_empty(), "no row for {missing_kinds:?}");
    assert!(missing_bounds.is_empty(), "no row for {missing_bounds:?}");
}

fn names(suite: Suite) -> Vec<String> {
    suite
        .scenario_names()
        .unwrap_or_else(|error| panic!("{error}"))
}

#[test]
fn resume_twice_from_every_prefix_is_identical() {
    let drift = names(Suite::Drift).into_iter().map(|name| {
        let scenario = Scenario::load_drift(&name).unwrap_or_else(|error| panic!("{error}"));
        (
            format!("drift/{name}"),
            scenario,
            entries_at(&drift_golden_path(&name)),
        )
    });
    let budgets = names(Suite::Providers)
        .into_iter()
        .filter(|name| name.starts_with(BUDGET_SCENARIO_PREFIX))
        .map(|name| {
            let scenario =
                Scenario::load_providers(&name).unwrap_or_else(|error| panic!("{error}"));
            (
                format!("providers/{name}"),
                scenario,
                entries_at(&providers_golden_path(&name)),
            )
        });
    let goldens: Vec<_> = drift.chain(budgets).collect();
    assert!(
        goldens
            .iter()
            .any(|(golden, ..)| golden.starts_with("providers/")),
        "no budget golden"
    );

    for (golden, scenario, journal) in &goldens {
        for prefix_len in 1..=journal.len() {
            let at = format!("{golden}[..{prefix_len}]");
            let resume = || {
                drive_resumed(scenario, &journal[..prefix_len], fixture_tool)
                    .unwrap_or_else(|error| panic!("{at}: {error}"))
                    .journal
            };

            assert_eq!(resume(), resume(), "{at}");
        }
    }
}
