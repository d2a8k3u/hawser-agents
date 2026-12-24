use std::path::{Path, PathBuf};
use std::{fmt, fs, io};

use crate::HISTORY_TOOL_OUTPUT_PATH;
use crate::bench::{
    BENCH_DIR, ProviderCodec, STREAM_BATCH_FIXTURE, governed_fixtures, stream_batch_fixture,
    tree_fixtures,
};
use crate::driver::{Drive, DriveError, drive, drive_drift};
use crate::expect::{Mismatch, check};
use crate::golden_lock::{GOLDEN_LOCK_FILE, GoldenLock};
use crate::scenario::{Scenario, Suite};
use crate::tools::{HISTORY_TOOL_OUTPUT_MIN_BYTES, fixture_tool, records};
use crate::tree::drive_tree;

#[derive(Debug)]
pub struct Blessed {
    pub path: PathBuf,
    pub contents: String,
}

#[derive(Debug)]
pub struct Refusal {
    pub scenario: String,
    pub reason: Reason,
}

#[derive(Debug)]
pub enum Reason {
    Drive(DriveError),
    Mismatch(Mismatch),
}

impl fmt::Display for Refusal {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match &self.reason {
            Reason::Drive(error) => write!(formatter, "{}: {error}", self.scenario),
            Reason::Mismatch(mismatch) => write!(formatter, "{}: {mismatch}", self.scenario),
        }
    }
}

pub fn bless(scenarios: &[Scenario]) -> Result<Vec<Blessed>, Vec<Refusal>> {
    let mut blessed = Vec::new();
    let mut refusals = Vec::new();
    for scenario in scenarios {
        let refuse = |reason| Refusal {
            scenario: scenario.name.clone(),
            reason,
        };
        match goldens(scenario) {
            Err(error) => refusals.push(refuse(Reason::Drive(error))),
            Ok((drive, files)) => {
                let mismatches = check(scenario, &drive);
                if mismatches.is_empty() {
                    blessed.extend(files);
                }
                refusals.extend(mismatches.into_iter().map(Reason::Mismatch).map(refuse));
            }
        }
    }
    if !refusals.is_empty() {
        return Err(refusals);
    }
    blessed.push(Blessed {
        path: PathBuf::from(HISTORY_TOOL_OUTPUT_PATH),
        contents: format!("{}\n", records(HISTORY_TOOL_OUTPUT_MIN_BYTES)),
    });
    blessed.extend(ProviderCodec::ALL.map(|codec| Blessed {
        path: Path::new(BENCH_DIR).join(codec.fixture_name()),
        contents: format!("{:#}\n", codec.fixture()),
    }));
    blessed.extend(
        governed_fixtures()
            .into_iter()
            .chain(tree_fixtures())
            .chain([(STREAM_BATCH_FIXTURE, stream_batch_fixture())])
            .map(|(name, fixture)| Blessed {
                path: Path::new(BENCH_DIR).join(name),
                contents: format!("{fixture:#}\n"),
            }),
    );
    Ok(blessed)
}

pub fn commit_blessing(root: &Path, files: &[Blessed], lock: &GoldenLock) -> Result<(), String> {
    let lock_path = root.join(GOLDEN_LOCK_FILE);
    fs::write(&lock_path, lock.render())
        .map_err(|error| format!("cannot write {}: {error}", lock_path.display()))?;
    for file in files {
        write_blessed(root, file)
            .map_err(|error| format!("cannot write {}: {error}", file.path.display()))?;
    }
    Ok(())
}

fn write_blessed(root: &Path, file: &Blessed) -> io::Result<()> {
    let path = root.join(&file.path);
    if let Some(parent) = path.parent() {
        fs::create_dir_all(parent)?;
    }
    fs::write(path, &file.contents)
}

fn goldens(scenario: &Scenario) -> Result<(Drive, Vec<Blessed>), DriveError> {
    if scenario.suite != Suite::Composition {
        let drive = match scenario.suite {
            Suite::Drift => drive_drift(scenario, fixture_tool)?,
            _ => drive(scenario, fixture_tool)?,
        };
        let golden = Blessed {
            path: scenario.suite.golden_relative_path(&scenario.name),
            contents: drive.golden(),
        };
        return Ok((drive, vec![golden]));
    }
    let tree = drive_tree(scenario, fixture_tool)?;
    let files = tree
        .goldens()
        .into_iter()
        .map(|(run_id, contents)| Blessed {
            path: scenario
                .suite
                .run_golden_relative_path(&scenario.name, &run_id),
            contents,
        })
        .collect();
    Ok((tree.outcome, files))
}
