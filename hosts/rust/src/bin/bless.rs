use std::collections::BTreeMap;
use std::fs;
use std::io;
use std::path::Path;
use std::process::ExitCode;

use hawser_agents_host_rust::{
    Blessed, GOLDEN_LOCK_FILE, GoldenLock, LockProblem, Scenario, Suite, bless, conformance_dir,
    is_golden,
};

const REFUSED: &str = "bless refused: no file written";
const CHANGED_HINT: &str = "a changed golden stops unfinished runs of earlier releases from \
                            resuming; to change one on purpose, delete its line from \
                            conformance/golden-lock.txt and bless again";

fn main() -> ExitCode {
    match bless_conformance() {
        Ok(()) => ExitCode::SUCCESS,
        Err(message) => {
            eprintln!("{message}");
            ExitCode::FAILURE
        }
    }
}

fn bless_conformance() -> Result<(), String> {
    let scenarios = Suite::ALL
        .into_iter()
        .map(Scenario::load_suite)
        .collect::<Result<Vec<_>, _>>()
        .map_err(|error| error.to_string())?
        .concat();
    let blessed = bless(&scenarios)
        .map_err(|refusals| refusal(refusals.iter().map(ToString::to_string).collect()))?;
    let root = conformance_dir();
    let lock_path = root.join(GOLDEN_LOCK_FILE);
    let text = fs::read_to_string(&lock_path)
        .map_err(|error| format!("cannot read {}: {error}", lock_path.display()))?;
    let committed = GoldenLock::parse(&text).map_err(|problem| problem.to_string())?;
    let relocked = committed
        .with_new_goldens(&goldens(&blessed))
        .map_err(|problems| lock_refusal(&problems))?;
    for file in &blessed {
        write(&root, file)
            .map_err(|error| format!("cannot write {}: {error}", file.path.display()))?;
    }
    fs::write(&lock_path, relocked.render())
        .map_err(|error| format!("cannot write {}: {error}", lock_path.display()))
}

fn goldens(blessed: &[Blessed]) -> BTreeMap<String, String> {
    blessed
        .iter()
        .filter(|file| is_golden(&file.path))
        .map(|file| {
            (
                file.path.to_string_lossy().into_owned(),
                file.contents.clone(),
            )
        })
        .collect()
}

fn lock_refusal(problems: &[LockProblem]) -> String {
    let mut lines: Vec<String> = problems.iter().map(ToString::to_string).collect();
    if problems
        .iter()
        .any(|problem| matches!(problem, LockProblem::Changed { .. }))
    {
        lines.push(CHANGED_HINT.to_owned());
    }
    refusal(lines)
}

fn refusal(mut lines: Vec<String>) -> String {
    lines.push(REFUSED.to_owned());
    lines.join("\n")
}

fn write(root: &Path, file: &Blessed) -> io::Result<()> {
    let path = root.join(&file.path);
    if let Some(parent) = path.parent() {
        fs::create_dir_all(parent)?;
    }
    fs::write(path, &file.contents)
}
