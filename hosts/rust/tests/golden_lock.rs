use std::collections::BTreeMap;
use std::fs;
use std::path::Path;

use hawser_agents_host_rust::{
    GOLDEN_LOCK_FILE, GoldenLock, LockProblem, Locked, conformance_dir, is_golden,
};

const FIRST: &str = "{\"v\":1,\"seq\":0}\n";
const FIRST_DIGEST: &str = "99bd40a0f3b12ac132a903c9ec2c7dccb97beb80626a49a9d5eecde7f1ecf0ac";
const FIRST_CHANGED: &str = "{\"v\":1,\"seq\":1}\n";
const FIRST_CHANGED_DIGEST: &str =
    "add61e3804755e255c2ca68e3a1ce4a852d21357a8c487d98fd335a01a1f443d";
const SECOND: &str = "{\"v\":2,\"seq\":0}\n";
const SECOND_DIGEST: &str = "08cad0a568eab772eee75857582f8ef821cfae6924f3819eddab64914552bc31";
const UNVERSIONED: &str = "{\"seq\":0}\n";

fn lock(text: &str) -> GoldenLock {
    GoldenLock::parse(text).unwrap_or_else(|problem| panic!("{problem}"))
}

fn goldens(files: &[(&str, &str)]) -> BTreeMap<String, String> {
    files
        .iter()
        .map(|(path, contents)| ((*path).to_owned(), (*contents).to_owned()))
        .collect()
}

fn locked(version: u64, digest: &str) -> Locked {
    Locked {
        version,
        digest: digest.to_owned(),
    }
}

fn golden_files(root: &Path) -> BTreeMap<String, String> {
    let mut files = BTreeMap::new();
    let mut dirs = vec![root.to_path_buf()];
    while let Some(dir) = dirs.pop() {
        for entry in fs::read_dir(&dir).unwrap() {
            let path = entry.unwrap().path();
            if path.is_dir() {
                dirs.push(path);
                continue;
            }
            let relative = path.strip_prefix(root).unwrap();
            if is_golden(relative) {
                let contents = fs::read_to_string(&path).unwrap();
                files.insert(relative.to_string_lossy().into_owned(), contents);
            }
        }
    }
    files
}

#[test]
fn with_new_goldens_locks_a_new_golden_and_keeps_the_locked_ones() {
    let committed = lock(&format!(
        "1 {FIRST_DIGEST} conformance/core/golden/first.jsonl\n"
    ));

    let relocked = committed
        .with_new_goldens(&goldens(&[
            ("core/golden/first.jsonl", FIRST),
            ("core/golden/second.jsonl", SECOND),
        ]))
        .unwrap_or_else(|problems| panic!("{problems:?}"));

    assert_eq!(
        relocked.render(),
        format!(
            "1 {FIRST_DIGEST} conformance/core/golden/first.jsonl\n\
             2 {SECOND_DIGEST} conformance/core/golden/second.jsonl\n"
        )
    );
}

#[test]
fn with_new_goldens_refuses_goldens_it_cannot_lock() {
    let committed = lock(&format!(
        "1 {FIRST_DIGEST} conformance/core/golden/first.jsonl\n"
    ));

    let refused = committed.with_new_goldens(&goldens(&[
        ("core/golden/first.jsonl", FIRST_CHANGED),
        ("core/golden/second.jsonl", SECOND),
        ("core/golden/third.jsonl", UNVERSIONED),
        ("core/golden/with space.jsonl", SECOND),
    ]));

    assert_eq!(
        refused,
        Err(vec![
            LockProblem::Changed {
                path: "core/golden/first.jsonl".to_owned(),
                locked: locked(1, FIRST_DIGEST),
                found: locked(1, FIRST_CHANGED_DIGEST),
            },
            LockProblem::Unversioned {
                path: "core/golden/third.jsonl".to_owned(),
            },
            LockProblem::Unlockable {
                path: "core/golden/with space.jsonl".to_owned(),
            },
        ])
    );
}

#[test]
fn check_reports_changed_unlocked_and_missing_goldens() {
    let committed = lock(&format!(
        "1 {FIRST_DIGEST} conformance/core/golden/first.jsonl\n\
         1 {FIRST_DIGEST} conformance/core/golden/gone.jsonl\n\
         2 {SECOND_DIGEST} conformance/core/golden/second.jsonl\n"
    ));

    let problems = committed.check(&goldens(&[
        ("core/golden/first.jsonl", FIRST_CHANGED),
        ("core/golden/new.jsonl", SECOND),
        ("core/golden/second.jsonl", SECOND),
    ]));

    assert_eq!(
        problems,
        vec![
            LockProblem::Changed {
                path: "core/golden/first.jsonl".to_owned(),
                locked: locked(1, FIRST_DIGEST),
                found: locked(1, FIRST_CHANGED_DIGEST),
            },
            LockProblem::Unlocked {
                path: "core/golden/new.jsonl".to_owned(),
            },
            LockProblem::Missing {
                path: "core/golden/gone.jsonl".to_owned(),
            },
        ]
    );
}

#[test]
fn parse_rejects_a_line_that_is_not_version_digest_path() {
    for (text, line) in [
        (format!("1 {FIRST_DIGEST}\n"), 1),
        (
            format!(
                "1 {FIRST_DIGEST} conformance/core/golden/a.jsonl\n\
                 v1 {FIRST_DIGEST} conformance/core/golden/b.jsonl\n"
            ),
            2,
        ),
        (format!("1 {FIRST_DIGEST} core/golden/a.jsonl\n"), 1),
        (
            format!("1 {} conformance/core/golden/a.jsonl\n", &FIRST_DIGEST[1..]),
            1,
        ),
        (
            format!(
                "1 {} conformance/core/golden/a.jsonl\n",
                FIRST_DIGEST.to_uppercase()
            ),
            1,
        ),
    ] {
        let parsed = GoldenLock::parse(&text);

        assert!(
            matches!(parsed, Err(LockProblem::Malformed { line: found, .. }) if found == line),
            "{text:?}: {parsed:?}"
        );
    }
}

#[test]
fn committed_goldens_match_the_golden_lock() {
    let root = conformance_dir();
    let text = fs::read_to_string(root.join(GOLDEN_LOCK_FILE)).unwrap();
    let committed = lock(&text);

    assert_eq!(committed.check(&golden_files(&root)), Vec::new());
    assert_eq!(committed.render(), text);
}
