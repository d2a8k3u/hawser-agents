use std::collections::BTreeMap;
use std::fs::{self, OpenOptions, Permissions};
use std::io;
use std::os::unix::fs::PermissionsExt;
use std::path::{Path, PathBuf};
use std::time::{SystemTime, UNIX_EPOCH};
use std::{env, process, thread};

use hawser_agents_host_rust::{Blessed, GOLDEN_LOCK_FILE, GoldenLock, commit_blessing};

const COMMITTED_GOLDEN: &str = "core/golden/first.jsonl";
const NEW_GOLDEN: &str = "core/golden/second.jsonl";
const GOLDEN_CONTENTS: &str = "{\"v\":1,\"seq\":0}\n";
const READ_ONLY_FILE_MODE: u32 = 0o444;
const WRITABLE_FILE_MODE: u32 = 0o644;
const READ_ONLY_DIR_MODE: u32 = 0o555;
const WRITABLE_DIR_MODE: u32 = 0o755;
const NEEDS_NON_ROOT: &str = "test needs a non-root user";

struct Fixture {
    root: PathBuf,
    committed_lock: String,
    lock: GoldenLock,
}

impl Fixture {
    fn new(test: &str) -> Fixture {
        let nanos = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_nanos();
        let root = env::temp_dir().join(format!("bless-commit-{}-{nanos}-{test}", process::id()));
        let committed = GoldenLock::default()
            .with_new_goldens(&goldens(&[COMMITTED_GOLDEN]))
            .unwrap_or_else(|problems| panic!("{problems:?}"));
        let lock = committed
            .with_new_goldens(&goldens(&[COMMITTED_GOLDEN, NEW_GOLDEN]))
            .unwrap_or_else(|problems| panic!("{problems:?}"));
        let fixture = Fixture {
            root,
            committed_lock: committed.render(),
            lock,
        };
        fs::create_dir_all(fixture.goldens_dir()).unwrap();
        fs::write(fixture.root.join(COMMITTED_GOLDEN), GOLDEN_CONTENTS).unwrap();
        fs::write(fixture.lock_path(), &fixture.committed_lock).unwrap();
        fixture
    }

    fn lock_path(&self) -> PathBuf {
        self.root.join(GOLDEN_LOCK_FILE)
    }

    fn goldens_dir(&self) -> PathBuf {
        self.root
            .join(Path::new(COMMITTED_GOLDEN).parent().unwrap())
    }

    fn read(&self, relative: &str) -> String {
        fs::read_to_string(self.root.join(relative)).unwrap()
    }

    fn commit(&self) -> Result<(), String> {
        let new_golden = Blessed {
            path: PathBuf::from(NEW_GOLDEN),
            contents: GOLDEN_CONTENTS.to_owned(),
        };
        commit_blessing(&self.root, &[new_golden], &self.lock)
    }

    fn make_lock_read_only(&self) {
        set_mode(&self.lock_path(), READ_ONLY_FILE_MODE).unwrap();
        let opened = OpenOptions::new().write(true).open(self.lock_path());
        assert!(opened.is_err(), "{NEEDS_NON_ROOT}");
    }

    fn make_goldens_dir_read_only(&self) {
        set_mode(&self.goldens_dir(), READ_ONLY_DIR_MODE).unwrap();
        let created = fs::write(self.goldens_dir().join("probe"), "");
        assert!(created.is_err(), "{NEEDS_NON_ROOT}");
    }

    fn restore_modes(&self) -> io::Result<()> {
        set_mode(&self.lock_path(), WRITABLE_FILE_MODE)?;
        set_mode(&self.goldens_dir(), WRITABLE_DIR_MODE)
    }
}

impl Drop for Fixture {
    fn drop(&mut self) {
        let cleaned = self
            .restore_modes()
            .and_then(|()| fs::remove_dir_all(&self.root));
        if let Err(error) = cleaned
            && !thread::panicking()
        {
            panic!("cannot clean up {}: {error}", self.root.display());
        }
    }
}

fn set_mode(path: &Path, mode: u32) -> io::Result<()> {
    fs::set_permissions(path, Permissions::from_mode(mode))
}

fn goldens(paths: &[&str]) -> BTreeMap<String, String> {
    paths
        .iter()
        .map(|path| ((*path).to_owned(), GOLDEN_CONTENTS.to_owned()))
        .collect()
}

#[test]
fn lock_write_failure_changes_no_file() {
    let fixture = Fixture::new("lock-write-failure");
    fixture.make_lock_read_only();

    let error = fixture.commit().unwrap_err();

    let lock_failure = format!("cannot write {}: ", fixture.lock_path().display());
    assert!(error.starts_with(&lock_failure), "{error}");
    assert_eq!(fixture.read(GOLDEN_LOCK_FILE), fixture.committed_lock);
    assert!(matches!(
        fixture.root.join(NEW_GOLDEN).try_exists(),
        Ok(false)
    ));
    assert_eq!(fixture.read(COMMITTED_GOLDEN), GOLDEN_CONTENTS);
}

#[test]
fn rerun_after_repair_writes_lock_then_goldens() {
    let fixture = Fixture::new("rerun-after-repair");
    fixture.make_lock_read_only();
    fixture.commit().unwrap_err();
    fixture.restore_modes().unwrap();

    fixture.commit().unwrap();

    assert_eq!(fixture.read(GOLDEN_LOCK_FILE), fixture.lock.render());
    assert_eq!(fixture.read(NEW_GOLDEN), GOLDEN_CONTENTS);
}

#[test]
fn golden_write_failure_after_lock_is_an_error_naming_the_golden() {
    let fixture = Fixture::new("golden-write-failure");
    fixture.make_goldens_dir_read_only();

    let error = fixture.commit().unwrap_err();

    assert!(
        error.starts_with(&format!("cannot write {NEW_GOLDEN}: ")),
        "{error}"
    );
    assert_eq!(fixture.read(GOLDEN_LOCK_FILE), fixture.lock.render());
}
