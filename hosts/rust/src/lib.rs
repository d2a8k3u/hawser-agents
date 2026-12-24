mod agent_file;
mod bench;
mod bless;
mod counting;
mod driver;
mod expect;
mod golden_lock;
mod scenario;
mod tools;
mod tree;

use std::collections::BTreeMap;
use std::fs;
use std::io;
use std::path::{Path, PathBuf};

pub use bench::{
    ANTHROPIC_HISTORY_REQUEST_P99_MS, BUDGET_SCALE_VAR, CHILD_START_P99_US,
    GOVERNED_HISTORY_REQUEST_P99_MS, GOVERNED_MODEL_RESULT_FIXTURE, GOVERNED_START_FIXTURE,
    GOVERNED_START_P99_US, GOVERNED_STEP_P99_US, GOVERNED_TOOL_RESULT_FIXTURE,
    GOVERNED_TOOL_RESULT_P99_US, HISTORY_REQUEST_P99_MS, HistorySetup,
    LARGE_REDACTION_PAYLOAD_BYTES, LargeRedaction, Latencies, NextInput,
    OPENAI_HISTORY_REQUEST_P99_MS, OPENAI_RESPONSES_HISTORY_REQUEST_P99_MS, ProviderCodec,
    REDACT_HEX_PAYLOAD_P99_US, REDACT_LARGE_PAYLOAD_P99_US, START_P99_US, STEP_P99_US,
    STREAM_BATCH_1EVENT_P99_US, STREAM_BATCH_64KIB_P99_US, STREAM_BATCH_BYTES,
    STREAM_BATCH_FIXTURE, TREE_HISTORY_REQUEST_P99_MS, TREE_STEP_P99_US, TREE_TOOL_RESULT_P99_US,
    WORKFLOW_STEP_P99_US, YAML_BOMB_PARSE_P99_MS, YamlBomb, bench_fixture, budget_scale,
    child_start, governed_step_model_result, large_hex_redaction, large_redaction, over_budget,
    p99, resume_input, resume_journal, stream_batch, stream_event, tree_step, tree_tool_result,
    workflow_step, yaml_bombs,
};
pub use bless::{Blessed, Reason, Refusal, bless, commit_blessing};
pub use counting::CountingAllocator;
pub use driver::{Drive, DriveError, ToolCall, ToolOutcome, drive, drive_resumed};
pub use expect::{Mismatch, check};
pub use golden_lock::{GOLDEN_LOCK_FILE, GoldenLock, LockProblem, Locked, is_golden};
pub use scenario::{
    AgentFile, Approval, Close, Expectation, MemoryQuery, ModelEntry, Scenario, ScenarioError,
    Suite,
};
pub use tools::{HISTORY_TOOL_OUTPUT_MIN_BYTES, fixture_tool, records};
pub use tree::{Replies, TreeDrive, drive_tree, drive_tree_from};

pub const HISTORY_TOOL_OUTPUT_PATH: &str = "bench/history-tool-output.json";

pub fn conformance_dir() -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR")).join("../../conformance")
}

pub fn golden_path(scenario: &str) -> PathBuf {
    conformance_dir().join(Suite::Core.golden_relative_path(scenario))
}

pub fn providers_golden_path(scenario: &str) -> PathBuf {
    conformance_dir().join(Suite::Providers.golden_relative_path(scenario))
}

pub fn governance_golden_path(scenario: &str) -> PathBuf {
    conformance_dir().join(Suite::Governance.golden_relative_path(scenario))
}

pub fn drift_golden_path(scenario: &str) -> PathBuf {
    conformance_dir().join(Suite::Drift.golden_relative_path(scenario))
}

pub fn composition_golden_dir(scenario: &str) -> PathBuf {
    conformance_dir().join(Suite::Composition.run_golden_relative_dir(scenario))
}

pub fn composition_goldens(scenario: &str) -> io::Result<BTreeMap<String, String>> {
    let mut goldens = BTreeMap::new();
    for file in fs::read_dir(composition_golden_dir(scenario))? {
        let path = file?.path();
        let run_golden = path
            .extension()
            .is_some_and(|extension| extension == "jsonl");
        let name = if run_golden {
            path.file_stem()
        } else {
            path.file_name()
        };
        let name = name.map_or_else(String::new, |name| name.to_string_lossy().into_owned());
        goldens.insert(name, fs::read_to_string(&path)?);
    }
    Ok(goldens)
}
