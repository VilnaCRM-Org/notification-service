//! Tests of the guard (story 3.3b): the state of a dependency and the lag of the lock, from a fake `Gh` and from a
//! fake `gh` script. No test touches the network.

use std::collections::{BTreeMap, BTreeSet};
use std::fs;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU32, Ordering};
use std::sync::{Mutex, PoisonError};

use crate::pending::Register;
use crate::report::guard::{Gh, GhCli, Source, State, repository_of, run, state_of};
use crate::report::lock;

/// A `Gh` that answers from a table and remembers what it was asked.
struct Fake {
    answers: Vec<(&'static str, Result<&'static str, &'static str>)>,
    asked: Mutex<Vec<String>>,
}

impl Fake {
    fn new(answers: &[(&'static str, Result<&'static str, &'static str>)]) -> Self {
        Self {
            answers: answers.to_vec(),
            asked: Mutex::new(Vec::new()),
        }
    }

    fn asked(&self) -> Vec<String> {
        self.asked
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .clone()
    }
}

impl Gh for Fake {
    fn api(&self, path: &str, jq: &str) -> impl Future<Output = Result<String, String>> + Send {
        self.asked
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .push(format!("{path} {jq}"));
        std::future::ready(
            self.answers
                .iter()
                .find(|(suffix, _)| path.ends_with(suffix))
                .map_or_else(
                    || Err(format!("no answer for {path}")),
                    |(_, answer)| answer.map(str::to_owned).map_err(str::to_owned),
                ),
        )
    }
}

fn register() -> Register {
    Register::standard().expect("the register of the repository")
}

fn waiting(ids: &[&str]) -> BTreeSet<String> {
    ids.iter().map(|id| (*id).to_owned()).collect()
}

fn gateway_source() -> Source {
    Source {
        name: "gateway".to_owned(),
        repository: "VilnaCRM-Org/api-gateway-service".to_owned(),
        commit: "834205141fd91bdaffbca08249cbf7bd361e2a0b".to_owned(),
    }
}

#[tokio::test]
async fn a_merged_pull_request_warns_that_the_dependency_is_resolved() {
    let fake = Fake::new(&[("pulls/57", Ok("merged"))]);
    let guard = run(&fake, &register(), &waiting(&["PR-57"]), &[]).await;
    let flip = register().get("PR-57").expect("PR-57").flip.clone();
    assert_eq!(guard.warnings.len(), 1);
    assert!(
        guard.warnings[0].contains(&format!("dependency resolved, remove the tag {flip}")),
        "{:?}",
        guard.warnings
    );
    assert!(
        guard.warnings[0].starts_with("PR-57 (VilnaCRM-Org/notification-service#57) is merged")
    );
    assert_eq!(guard.resolved("PR-57"), Some(true));
    assert_eq!(
        fake.asked(),
        [
            "repos/VilnaCRM-Org/notification-service/pulls/57 if .merged then \"merged\" elif .state == \"closed\" then \"not_planned\" else .state end"
        ]
    );
}

#[tokio::test]
async fn a_closed_issue_warns_and_an_open_one_does_not() {
    let fake = Fake::new(&[("issues/396", Ok("closed")), ("issues/61", Ok("open"))]);
    let guard = run(&fake, &register(), &waiting(&["XR-4", "XR-6"]), &[]).await;
    assert_eq!(guard.warnings.len(), 1);
    assert!(guard.warnings[0].starts_with(
        "XR-4 (VilnaCRM-Org/core-service#396) is closed: dependency resolved, remove the tag "
    ));
    assert_eq!(guard.resolved("XR-4"), Some(true));
    assert_eq!(guard.resolved("XR-6"), Some(false));
    assert_eq!(guard.states["XR-6"], State::Open);
}

#[tokio::test]
async fn a_question_that_fails_is_a_warning_and_never_a_failure() {
    let fake = Fake::new(&[("pulls/57", Err("gh: HTTP 502"))]);
    let guard = run(&fake, &register(), &waiting(&["PR-57"]), &[]).await;
    assert_eq!(guard.warnings.len(), 1);
    assert!(
        guard.warnings[0].contains("state unknown (gh: HTTP 502)"),
        "{:?}",
        guard.warnings
    );
    assert_eq!(guard.resolved("PR-57"), None);
}

#[tokio::test]
async fn an_unexpected_answer_is_state_unknown() {
    let fake = Fake::new(&[("pulls/57", Ok("draft"))]);
    let guard = run(&fake, &register(), &waiting(&["PR-57"]), &[]).await;
    assert!(guard.warnings[0].contains("state unknown (unexpected answer `draft`)"));
}

#[tokio::test]
async fn an_external_item_that_nobody_filed_is_not_asked_about() {
    let fake = Fake::new(&[]);
    let entry = register().get("XR-1").expect("XR-1").clone();
    assert_eq!(state_of(&fake, &entry).await, State::NotFiled);
    let guard = run(&fake, &register(), &waiting(&["XR-1", "XR-2"]), &[]).await;
    assert!(guard.warnings.is_empty(), "{:?}", guard.warnings);
    assert!(fake.asked().is_empty(), "no call for an item with number 0");
    assert_eq!(guard.resolved("XR-1"), None);
}

#[tokio::test]
async fn a_dependency_that_nothing_waits_on_is_not_asked_about() {
    let fake = Fake::new(&[("pulls/57", Ok("merged"))]);
    let guard = run(&fake, &register(), &waiting(&[]), &[]).await;
    assert!(guard.warnings.is_empty() && guard.states.is_empty());
    assert_eq!(fake.asked(), Vec::<String>::new());
}

#[tokio::test]
async fn pull_request_57_is_merged_and_the_guard_handles_a_merged_entry() {
    // PR #57 (issue #24) merged on 2026-12-07: nothing waits on it any more, so the real run asks nothing about it.
    // The case that the guard must handle is a scenario that still carries the tag after the merge.
    let fake = Fake::new(&[("pulls/57", Ok("merged"))]);
    let tagged = crate::pending::not_started(
        &[crate::pending::Found {
            file: "06_s6_revocation.feature".to_owned(),
            line: 3,
            name: "A revoked user's stream closes".to_owned(),
            tags: vec![
                "org".into(),
                "S6".into(),
                "pending".into(),
                "dep_PR_57".into(),
            ],
        }],
        &register(),
        None,
    );
    let guard = run(&fake, &register(), &crate::report::waiting_on(&tagged), &[]).await;
    assert_eq!(guard.states["PR-57"], State::Merged);
    assert!(guard.warnings[0].contains("dependency resolved, remove the tag"));
}

#[tokio::test]
async fn the_lag_of_each_source_is_a_line_and_a_failure_is_a_warning() {
    let other = Source {
        name: "other".to_owned(),
        repository: "VilnaCRM-Org/other".to_owned(),
        commit: "a".repeat(40),
    };
    let fake = Fake::new(&[(
        "834205141fd91bdaffbca08249cbf7bd361e2a0b...main",
        Ok("12\n"),
    )]);
    let guard = run(
        &fake,
        &register(),
        &waiting(&[]),
        &[gateway_source(), other],
    )
    .await;
    assert_eq!(
        guard.lag,
        ["lock is 12 commits behind VilnaCRM-Org/api-gateway-service main"]
    );
    assert_eq!(guard.warnings.len(), 1);
    assert!(guard.warnings[0].starts_with("lag unknown for VilnaCRM-Org/other: "));
    assert_eq!(
        fake.asked()[0],
        format!(
            "repos/VilnaCRM-Org/api-gateway-service/compare/{}...main .ahead_by",
            gateway_source().commit
        )
    );
}

#[tokio::test]
async fn a_lag_that_is_not_a_number_is_a_warning() {
    let fake = Fake::new(&[("...main", Ok("many"))]);
    let guard = run(&fake, &register(), &waiting(&[]), &[gateway_source()]).await;
    assert_eq!(guard.lag, Vec::<String>::new());
    assert!(guard.warnings[0].contains("unexpected answer `many`"));
}

fn script_directory() -> PathBuf {
    static NEXT: AtomicU32 = AtomicU32::new(0);
    let dir = Path::new(env!("CARGO_TARGET_TMPDIR")).join(format!(
        "gh-{}-{}",
        std::process::id(),
        NEXT.fetch_add(1, Ordering::Relaxed)
    ));
    drop(fs::remove_dir_all(&dir));
    fs::create_dir_all(&dir).expect("a directory");
    dir
}

fn fake_gh(body: &str) -> PathBuf {
    use std::os::unix::fs::PermissionsExt as _;
    let path = script_directory().join("gh");
    fs::write(&path, format!("#!/bin/sh\n{body}\n")).expect("a script");
    fs::set_permissions(&path, fs::Permissions::from_mode(0o755)).expect("executable");
    path
}

#[tokio::test]
async fn the_real_command_is_called_with_api_the_path_and_jq() {
    let program = fake_gh(
        "[ \"$1\" = api ] && [ \"$3\" = --jq ] || exit 9\ncase \"$2\" in\n  */pulls/57) echo merged ;;\n  */issues/396) echo closed ;;\n  *) exit 3 ;;\nesac",
    );
    let guard = run(
        &GhCli::new(&program),
        &register(),
        &waiting(&["PR-57", "XR-4", "XR-6"]),
        &[],
    )
    .await;
    assert_eq!(guard.states["PR-57"], State::Merged);
    assert_eq!(guard.states["XR-4"], State::Closed);
    assert!(matches!(&guard.states["XR-6"], State::Unknown(reason) if reason.contains("failed")));
    assert_eq!(guard.warnings.len(), 3);
}

#[tokio::test]
async fn a_command_that_fails_and_a_path_without_gh_both_give_state_unknown() {
    let failing = fake_gh("echo 'gh: Bad credentials (HTTP 401)' >&2\nexit 1");
    let guard = run(
        &GhCli::new(&failing),
        &register(),
        &waiting(&["PR-57"]),
        &[],
    )
    .await;
    assert!(
        guard.warnings[0].contains("state unknown"),
        "{:?}",
        guard.warnings
    );
    assert!(guard.warnings[0].contains("Bad credentials"));
    let missing = script_directory().join("no-such-gh");
    let guard = run(
        &GhCli::new(&missing),
        &register(),
        &waiting(&["PR-57"]),
        &[gateway_source()],
    )
    .await;
    assert!(
        guard
            .warnings
            .iter()
            .any(|w| w.contains("state unknown") && w.contains("could not run"))
    );
    assert!(
        guard
            .warnings
            .iter()
            .any(|w| w.starts_with("lag unknown for "))
    );
}

#[test]
fn the_repository_comes_from_a_git_url() {
    for (url, expected) in [
        (
            "https://github.com/VilnaCRM-Org/api-gateway-service.git",
            Some("VilnaCRM-Org/api-gateway-service"),
        ),
        (
            "https://github.com/VilnaCRM-Org/api-gateway-service",
            Some("VilnaCRM-Org/api-gateway-service"),
        ),
        (
            "git@github.com:VilnaCRM-Org/user-service.git",
            Some("VilnaCRM-Org/user-service"),
        ),
        ("self", None),
        ("https://github.com/only-owner", None),
        ("https://github.com/a/b/c", None),
    ] {
        assert_eq!(repository_of(url).as_deref(), expected, "{url}");
    }
}

#[test]
fn the_lock_gives_the_pins_the_sources_and_the_override_of_the_weekly_leg() {
    let text = fs::read_to_string(Path::new(env!("CARGO_MANIFEST_DIR")).join("org/images.lock"))
        .expect("the lock");
    let none = BTreeMap::new();
    let locked = lock::read(&text, &none).expect("the lock parses");
    assert_eq!(
        locked.sources.len(),
        1,
        "the service is the checkout, not a source"
    );
    assert_eq!(
        locked.sources[0].repository,
        "VilnaCRM-Org/api-gateway-service"
    );
    assert_eq!(locked.entries["service"], "self");
    assert!(locked.entries["gateway"].ends_with(&format!("@{}", locked.sources[0].commit)));
    assert!(!locked.heads);
    let heads = lock::read(
        &text,
        &BTreeMap::from([("gateway".to_owned(), "b".repeat(40))]),
    )
    .expect("an override");
    assert!(
        heads.heads,
        "a commit that differs from the lock's is the heads leg"
    );
    assert_eq!(heads.sources[0].commit, "b".repeat(40));
    let same = lock::read(
        &text,
        &BTreeMap::from([("gateway".to_owned(), locked.sources[0].commit.clone())]),
    )
    .expect("same");
    assert!(!same.heads, "the lock's own commit is not drift");
    assert!(lock::read("[[", &none).is_err());
}

#[tokio::test]
async fn an_issue_closed_as_not_planned_is_not_resolved_and_the_question_asks_for_the_reason() {
    let fake = Fake::new(&[("issues/396", Ok("not_planned"))]);
    let guard = run(&fake, &register(), &waiting(&["XR-4"]), &[]).await;
    assert_eq!(guard.states["XR-4"], State::NotPlanned);
    assert_eq!(guard.resolved("XR-4"), Some(false));
    assert_eq!(guard.warnings.len(), 1);
    assert!(
        guard.warnings[0].contains("closed as not planned")
            && !guard.warnings[0].contains("dependency resolved"),
        "{:?}",
        guard.warnings
    );
    assert!(
        fake.asked()[0].contains("state_reason"),
        "{:?}",
        fake.asked()
    );
}

#[tokio::test]
async fn a_pull_request_closed_without_a_merge_is_not_resolved() {
    let fake = Fake::new(&[("pulls/57", Ok("not_planned"))]);
    let guard = run(&fake, &register(), &waiting(&["PR-57"]), &[]).await;
    assert_eq!(guard.resolved("PR-57"), Some(false));
}
