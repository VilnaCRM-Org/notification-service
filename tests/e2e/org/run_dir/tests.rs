//! Tests of the run directory the runner reads (story 3.1). Only the target `org_harness` includes this file.

use std::fs;
use std::io;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU32, Ordering};

use crate::run_dir::current;

fn base() -> PathBuf {
    static NEXT: AtomicU32 = AtomicU32::new(0);
    let base = Path::new(env!("CARGO_TARGET_TMPDIR")).join(format!(
        "run-dir-{}-{}",
        std::process::id(),
        NEXT.fetch_add(1, Ordering::Relaxed)
    ));
    drop(fs::remove_dir_all(&base));
    fs::create_dir_all(base.join("run")).expect("a base");
    base
}

#[test]
fn current_names_the_directory_that_the_file_records() {
    let base = base();
    let run = base.join("run/20261207T120000Z-1");
    fs::create_dir_all(&run).expect("a run");
    fs::write(base.join("current"), format!("{}\n", run.display())).expect("recorded");
    assert_eq!(current(&base).expect("a run"), run);
}

#[test]
fn current_fails_without_the_file_and_for_a_directory_that_is_gone() {
    let base = base();
    assert!(current(&base).is_err());
    let run = base.join("run/20261207T120000Z-1");
    fs::create_dir_all(&run).expect("a run");
    fs::write(base.join("current"), format!("{}\n", run.display())).expect("recorded");
    fs::remove_dir_all(&run).expect("removed");
    assert_eq!(
        current(&base).expect_err("gone").kind(),
        io::ErrorKind::NotFound
    );
}
