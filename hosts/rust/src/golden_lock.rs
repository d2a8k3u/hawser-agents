use std::collections::BTreeMap;
use std::fmt;
use std::path::{Component, Path};

use serde_json::Value;
use sha2::{Digest, Sha256};

use crate::scenario::{GOLDEN_EXTENSION, GOLDENS_DIR};

pub const GOLDEN_LOCK_FILE: &str = "golden-lock.txt";
const LOCKED_PATH_PREFIX: &str = "conformance/";
const SHA256_HEX_LEN: usize = 64;

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Locked {
    pub version: u64,
    pub digest: String,
}

impl Locked {
    fn of(contents: &str) -> Option<Locked> {
        let first_entry: Value = serde_json::from_str(contents.lines().next()?).ok()?;
        let version = first_entry.get("v")?.as_u64()?;
        let digest = Sha256::digest(contents.as_bytes())
            .iter()
            .map(|byte| format!("{byte:02x}"))
            .collect();
        Some(Locked { version, digest })
    }
}

impl fmt::Display for Locked {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(formatter, "{} {}", self.version, self.digest)
    }
}

#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct GoldenLock {
    goldens: BTreeMap<String, Locked>,
}

#[derive(Debug, PartialEq, Eq)]
pub enum LockProblem {
    Malformed {
        line: usize,
        text: String,
    },
    Unversioned {
        path: String,
    },
    Unlockable {
        path: String,
    },
    Unlocked {
        path: String,
    },
    Changed {
        path: String,
        locked: Locked,
        found: Locked,
    },
    Missing {
        path: String,
    },
}

impl fmt::Display for LockProblem {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            LockProblem::Malformed { line, text } => write!(
                formatter,
                "{GOLDEN_LOCK_FILE} line {line} is not \"VERSION SHA256 {LOCKED_PATH_PREFIX}PATH\": {text}"
            ),
            LockProblem::Unversioned { path } => write!(
                formatter,
                "golden {path}: the first line is not JSON with a numeric \"v\""
            ),
            LockProblem::Unlockable { path } => write!(
                formatter,
                "golden {path}: {GOLDEN_LOCK_FILE} cannot hold a path with whitespace; rename the scenario"
            ),
            LockProblem::Unlocked { path } => {
                write!(formatter, "golden {path} is not in {GOLDEN_LOCK_FILE}")
            }
            LockProblem::Changed {
                path,
                locked,
                found,
            } => write!(
                formatter,
                "golden {path} changed: locked {locked}, found {found}"
            ),
            LockProblem::Missing { path } => {
                write!(formatter, "golden {path} is locked but missing")
            }
        }
    }
}

enum Comparison {
    Same,
    New(Locked),
    Problem(LockProblem),
}

impl GoldenLock {
    pub fn parse(text: &str) -> Result<GoldenLock, LockProblem> {
        let mut goldens = BTreeMap::new();
        for (index, line) in text.lines().enumerate() {
            let malformed = || LockProblem::Malformed {
                line: index + 1,
                text: line.to_owned(),
            };
            let fields: Vec<&str> = line.split_whitespace().collect();
            let [version, digest, path] = fields.as_slice() else {
                return Err(malformed());
            };
            let version = version.parse().map_err(|_| malformed())?;
            if !is_sha256_hex(digest) {
                return Err(malformed());
            }
            let path = path
                .strip_prefix(LOCKED_PATH_PREFIX)
                .ok_or_else(malformed)?;
            let digest = (*digest).to_owned();
            goldens.insert(path.to_owned(), Locked { version, digest });
        }
        Ok(GoldenLock { goldens })
    }

    pub fn render(&self) -> String {
        self.goldens
            .iter()
            .map(|(path, locked)| format!("{locked} {LOCKED_PATH_PREFIX}{path}\n"))
            .collect()
    }

    pub fn check(&self, goldens: &BTreeMap<String, String>) -> Vec<LockProblem> {
        let mut problems: Vec<LockProblem> = goldens
            .iter()
            .filter_map(|(path, contents)| match self.compare(path, contents) {
                Comparison::Same => None,
                Comparison::New(_) => Some(LockProblem::Unlocked { path: path.clone() }),
                Comparison::Problem(problem) => Some(problem),
            })
            .collect();
        problems.extend(
            self.goldens
                .keys()
                .filter(|path| !goldens.contains_key(*path))
                .map(|path| LockProblem::Missing { path: path.clone() }),
        );
        problems
    }

    pub fn with_new_goldens(
        &self,
        goldens: &BTreeMap<String, String>,
    ) -> Result<GoldenLock, Vec<LockProblem>> {
        let mut relocked = self.clone();
        let mut problems = Vec::new();
        for (path, contents) in goldens {
            match self.compare(path, contents) {
                Comparison::Same => {}
                Comparison::New(locked) => {
                    relocked.goldens.insert(path.clone(), locked);
                }
                Comparison::Problem(problem) => problems.push(problem),
            }
        }
        if problems.is_empty() {
            Ok(relocked)
        } else {
            Err(problems)
        }
    }

    fn compare(&self, path: &str, contents: &str) -> Comparison {
        if path.contains(char::is_whitespace) {
            return Comparison::Problem(LockProblem::Unlockable {
                path: path.to_owned(),
            });
        }
        let Some(found) = Locked::of(contents) else {
            return Comparison::Problem(LockProblem::Unversioned {
                path: path.to_owned(),
            });
        };
        match self.goldens.get(path) {
            None => Comparison::New(found),
            Some(locked) if *locked == found => Comparison::Same,
            Some(locked) => Comparison::Problem(LockProblem::Changed {
                path: path.to_owned(),
                locked: locked.clone(),
                found,
            }),
        }
    }
}

fn is_sha256_hex(digest: &str) -> bool {
    digest.len() == SHA256_HEX_LEN
        && digest
            .bytes()
            .all(|byte| matches!(byte, b'0'..=b'9' | b'a'..=b'f'))
}

pub fn is_golden(path: &Path) -> bool {
    let in_goldens_dir = path.parent().is_some_and(|dir| {
        dir.components()
            .any(|component| component == Component::Normal(GOLDENS_DIR.as_ref()))
    });
    in_goldens_dir
        && path
            .extension()
            .is_some_and(|extension| extension == GOLDEN_EXTENSION)
}
