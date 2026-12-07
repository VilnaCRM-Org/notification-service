//! Tests of the run directory (story 3.1). Only the target `org_harness` includes this file.

use std::fs;
use std::io;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU32, Ordering};

use crate::run_dir::{KEEP, create, current, prune, run_name, select_old};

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

fn names(values: &[&str]) -> Vec<String> {
    values.iter().map(|value| (*value).to_owned()).collect()
}

#[test]
fn the_name_is_the_stamp_and_the_pid() {
    assert_eq!(run_name("20261207T120000Z", 42), "20261207T120000Z-42");
}

#[test]
fn a_new_run_gets_its_own_directory_with_the_subdirectories_and_is_recorded() {
    let base = base();
    let first = create(&base, "20261207T120000Z", 1).expect("a run");
    let second = create(&base, "20261207T120100Z", 1).expect("a second run");
    assert_ne!(first, second);
    assert!(first.ends_with("run/20261207T120000Z-1"));
    for dir in [&first, &second] {
        assert!(dir.join("kafka-tls").is_dir());
        assert!(dir.join("kafka-ca").is_dir());
        assert!(dir.join("endpoints").is_dir());
    }
    assert_eq!(current(&base).expect("current"), second);
    assert!(
        !second.join("kafka-tls").join("ca.pem").exists(),
        "a new run starts without the authority of an earlier one"
    );
}

#[test]
fn a_directory_that_exists_is_never_reused() {
    let base = base();
    create(&base, "20261207T120000Z", 1).expect("a run");
    let error = create(&base, "20261207T120000Z", 1).expect_err("a second run of the same name");
    assert_eq!(error.kind(), io::ErrorKind::AlreadyExists);
}

#[test]
fn current_fails_without_the_file_and_for_a_directory_that_is_gone() {
    let base = base();
    assert!(current(&base).is_err());
    let run = create(&base, "20261207T120000Z", 1).expect("a run");
    fs::remove_dir_all(&run).expect("removed");
    assert_eq!(
        current(&base).expect_err("gone").kind(),
        io::ErrorKind::NotFound
    );
}

#[test]
fn the_selection_keeps_the_newest_three_on_both_sides_of_the_bound() {
    assert_eq!(KEEP, 3);
    assert_eq!(select_old(names(&[]), KEEP), Vec::<String>::new());
    assert_eq!(select_old(names(&["a", "b"]), KEEP), Vec::<String>::new());
    assert_eq!(
        select_old(names(&["a", "b", "c"]), KEEP),
        Vec::<String>::new()
    );
    assert_eq!(select_old(names(&["d", "b", "a", "c"]), KEEP), ["a"]);
    assert_eq!(
        select_old(names(&["e", "d", "c", "b", "a"]), KEEP),
        ["a", "b"]
    );
    assert_eq!(select_old(names(&["a", "b"]), 0), ["a", "b"]);
}

#[test]
fn prune_removes_the_old_directories_and_keeps_the_newest() {
    let base = base();
    for stamp in ["1", "2", "3", "4", "5"] {
        create(&base, stamp, 1).expect("a run");
    }
    let warnings = prune(&base, KEEP, |path| fs::remove_dir_all(path)).expect("prune");
    assert_eq!(warnings, Vec::new());
    let mut left: Vec<String> = fs::read_dir(base.join("run"))
        .expect("run")
        .map(|entry| {
            entry
                .expect("entry")
                .file_name()
                .to_string_lossy()
                .into_owned()
        })
        .collect();
    left.sort_unstable();
    assert_eq!(left, ["3-1", "4-1", "5-1"]);
}

#[test]
fn a_directory_that_cannot_be_removed_is_a_warning_and_the_others_are_removed() {
    let base = base();
    for stamp in ["1", "2", "3", "4", "5"] {
        create(&base, stamp, 1).expect("a run");
    }
    let stuck = base.join("run/1-1");
    let warnings = prune(&base, KEEP, |path| {
        if path == stuck {
            Err(io::Error::new(
                io::ErrorKind::PermissionDenied,
                "owned by root",
            ))
        } else {
            fs::remove_dir_all(path)
        }
    })
    .expect("prune");
    assert_eq!(warnings.len(), 1);
    assert_eq!(warnings[0].path, stuck);
    assert!(warnings[0].to_string().contains("owned by root"));
    assert!(stuck.is_dir());
    assert!(!base.join("run/2-1").exists());
}

#[test]
fn prune_ignores_files_and_fails_without_the_run_directory() {
    let base = base();
    fs::write(base.join("run/stray"), "x").expect("a file");
    assert_eq!(prune(&base, 0, |_path| Ok(())).expect("prune"), Vec::new());
    fs::remove_dir_all(base.join("run")).expect("removed");
    assert!(prune(&base, KEEP, |_path| Ok(())).is_err());
}
