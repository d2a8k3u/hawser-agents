use std::fs;

use hawser_agents_host_rust::{Scenario, Suite, drift_golden_path, drive_resumed, fixture_tool};

fn drift_golden(name: &str) -> Vec<String> {
    let path = drift_golden_path(name);
    fs::read_to_string(&path)
        .unwrap_or_else(|error| panic!("golden {}: {error}", path.display()))
        .lines()
        .map(str::to_owned)
        .collect()
}

#[test]
fn drift_golden_resumes_from_every_prefix() {
    let names = Suite::Drift
        .scenario_names()
        .unwrap_or_else(|error| panic!("{error}"));
    assert!(!names.is_empty(), "the drift suite has no scenario");
    for name in names {
        let scenario = Scenario::load_drift(&name).unwrap_or_else(|error| panic!("{error}"));
        let golden = drift_golden(&name);
        for prefix_len in 1..=golden.len() {
            let at = format!("drift/{name}[..{prefix_len}]");
            let drive = drive_resumed(&scenario, &golden[..prefix_len], fixture_tool)
                .unwrap_or_else(|error| panic!("{at}: {error}"));

            assert_eq!(drive.journal[..prefix_len], golden[..prefix_len], "{at}");
            assert_eq!(drive.status, scenario.expect.status, "{at}: status");
            assert_eq!(drive.output(), scenario.expect.output, "{at}: output");
            assert_eq!(drive.reason(), scenario.expect.reason, "{at}: reason");
            if prefix_len == golden.len() {
                assert_eq!(drive.journal, golden, "{at}");
            }
            let again = drive_resumed(&scenario, &drive.journal, fixture_tool)
                .unwrap_or_else(|error| panic!("{at} resumed again: {error}"));
            assert_eq!(
                again.journal, drive.journal,
                "{at}: resuming again appended"
            );
        }
    }
}
