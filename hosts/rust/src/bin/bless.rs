use std::fs;
use std::io;
use std::path::Path;
use std::process::ExitCode;

use hawser_agents_host_rust::{Blessed, Scenario, bless, conformance_dir};

fn main() -> ExitCode {
    let suites = [
        Scenario::load_all(),
        Scenario::load_all_providers(),
        Scenario::load_all_governance(),
        Scenario::load_all_composition(),
    ];
    let scenarios = match suites.into_iter().collect::<Result<Vec<_>, _>>() {
        Ok(suites) => suites.concat(),
        Err(error) => {
            eprintln!("{error}");
            return ExitCode::FAILURE;
        }
    };
    let blessed = match bless(&scenarios) {
        Ok(blessed) => blessed,
        Err(refusals) => {
            for refusal in refusals {
                eprintln!("{refusal}");
            }
            eprintln!("bless refused: no file written");
            return ExitCode::FAILURE;
        }
    };
    let root = conformance_dir();
    for file in &blessed {
        if let Err(error) = write(&root, file) {
            eprintln!("cannot write {}: {error}", file.path.display());
            return ExitCode::FAILURE;
        }
    }
    ExitCode::SUCCESS
}

fn write(root: &Path, file: &Blessed) -> io::Result<()> {
    let path = root.join(&file.path);
    if let Some(parent) = path.parent() {
        fs::create_dir_all(parent)?;
    }
    fs::write(path, &file.contents)
}
