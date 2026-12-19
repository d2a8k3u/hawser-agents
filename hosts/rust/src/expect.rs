use std::collections::BTreeMap;
use std::fmt;

use crate::driver::Drive;
use crate::scenario::Scenario;

#[derive(Clone, Debug, PartialEq)]
pub struct Mismatch {
    pub field: String,
    pub expected: String,
    pub actual: String,
}

impl fmt::Display for Mismatch {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            formatter,
            "{}: expected {}, got {}",
            self.field, self.expected, self.actual
        )
    }
}

pub fn check(scenario: &Scenario, drive: &Drive) -> Vec<Mismatch> {
    let expect = &scenario.expect;
    let mut mismatches = Vec::new();
    if drive.status != expect.status {
        mismatches.push(Mismatch {
            field: "expect.status".to_owned(),
            expected: format!("{:?}", expect.status),
            actual: format!("{:?}", drive.status),
        });
    }
    let reason = drive.reason();
    if reason != expect.reason {
        mismatches.push(Mismatch {
            field: "expect.reason".to_owned(),
            expected: format!("{:?}", expect.reason),
            actual: format!("{reason:?}"),
        });
    }
    let output = drive.output();
    if output != expect.output {
        mismatches.push(Mismatch {
            field: "expect.output".to_owned(),
            expected: format!("{:?}", expect.output),
            actual: format!("{output:?}"),
        });
    }
    let invocation_counts: BTreeMap<String, usize> = drive
        .invocations
        .iter()
        .map(|(call_id, keys)| (call_id.clone(), keys.len()))
        .collect();
    if invocation_counts != expect.tool_invocations {
        mismatches.push(Mismatch {
            field: "expect.tool_invocations".to_owned(),
            expected: format!("{:?}", expect.tool_invocations),
            actual: format!("{invocation_counts:?}"),
        });
    }
    for (call_id, keys) in &drive.invocations {
        if keys.windows(2).any(|pair| pair[0] != pair[1]) {
            mismatches.push(Mismatch {
                field: format!("invocations.{call_id}.key"),
                expected: "one key per effect".to_owned(),
                actual: format!("{keys:?}"),
            });
        }
    }
    mismatches
}
