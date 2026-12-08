//! Tests of the pending register, the effective tags, the filter and the feature order (story 3.3a). Only the
//! target `org_harness` includes this file.

use std::fs;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU32, Ordering};
use std::sync::{Mutex, PoisonError};

use clap::Parser as _;
use cucumber::gherkin::tagexpr::TagOperation;
use cucumber::writer::Stats as _;
use cucumber::{World as _, given};

use crate::pending::{
    Found, Kind, NotStarted, Register, check, check_directory, check_order, dependency_tag,
    expression, feature_files, filter, not_started, refuse_overrides, runs, scan, scan_text,
};

fn org() -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR")).join("org")
}

fn directory(files: &[(&str, &str)]) -> PathBuf {
    static NEXT: AtomicU32 = AtomicU32::new(0);
    let dir = Path::new(env!("CARGO_TARGET_TMPDIR")).join(format!(
        "pending-{}-{}",
        std::process::id(),
        NEXT.fetch_add(1, Ordering::Relaxed)
    ));
    drop(fs::remove_dir_all(&dir));
    fs::create_dir_all(&dir).expect("a directory");
    for (name, text) in files {
        fs::write(dir.join(name), text).expect("a feature file");
    }
    dir
}

fn tags(values: &[&str]) -> Vec<String> {
    values.iter().map(|value| (*value).to_owned()).collect()
}

fn lookup_none(_: &str) -> Option<String> {
    None
}

fn expression_of(text: &str) -> TagOperation {
    text.parse().expect("a tag expression")
}

const ENTRY: &str = r#"
[XR-9]
kind = "external"
repository = "VilnaCRM-Org/user-service"
number = 0
title = "a title"
blocks = ["S2"]
flip = "remove the tags"
proposal = "cross-repo-dependencies.md#xr-9"
"#;

fn problems_of(text: &str) -> String {
    Register::parse(text)
        .expect_err("a refused register")
        .join("\n")
}

#[test]
fn the_register_has_every_entry_with_its_blocks() {
    let register = Register::standard().expect("the register");
    let blocks = |id: &str| register.get(id).expect(id).blocks.clone();
    assert_eq!(
        register.ids().collect::<Vec<_>>(),
        [
            "PR-57", "XR-1", "XR-2", "XR-3", "XR-4", "XR-5", "XR-6", "XR-7", "XR-8"
        ]
    );
    assert_eq!(blocks("XR-1"), ["S2"]);
    assert_eq!(blocks("XR-2"), ["S2b"]);
    assert_eq!(blocks("XR-3"), ["S2"]);
    assert_eq!(blocks("XR-4"), ["S4"]);
    assert_eq!(blocks("XR-6"), ["S8"]);
    assert_eq!(blocks("PR-57"), ["S6"]);
    for id in ["XR-5", "XR-7", "XR-8"] {
        assert!(blocks(id)[0].starts_with("part:"), "{id} blocks a part");
    }
    let pull = register.get("PR-57").expect("PR-57");
    assert_eq!(pull.kind, Kind::PullRequest);
    assert_eq!(pull.number, 57);
    assert_eq!(pull.repository, "VilnaCRM-Org/notification-service");
    assert_eq!(register.get("XR-4").expect("XR-4").number, 396);
}

#[test]
fn pull_request_57_is_merged_so_no_scenario_of_the_suite_waits_on_it() {
    // PR #57 (issue #24) was merged on 2026-12-07. The entry stays in the register as the record of the flip, and the
    // flip is done: no scenario carries `@dep_PR_57`. A scenario that did would be reported pending, and the guard of
    // the report would warn that its dependency is resolved.
    let register = Register::standard().expect("the register");
    assert!(
        register
            .get("PR-57")
            .expect("PR-57")
            .flip
            .starts_with("merged on 2026-12-07")
    );
    let scenarios = scan(&org().join("features")).expect("the features");
    let waiting: Vec<&Found> = scenarios
        .iter()
        .filter(|found| found.tags.iter().any(|tag| tag == &dependency_tag("PR-57")))
        .collect();
    assert!(waiting.is_empty(), "{waiting:?}");
}

#[test]
fn every_proposal_anchor_is_a_heading_of_the_dependency_document() {
    let path = org().join("../../../specs/25-org-e2e-suite/cross-repo-dependencies.md");
    // A missing document is a failure: a test that returns silently proves nothing (N3 of the FR/NFR gate).
    let document =
        fs::read_to_string(&path).unwrap_or_else(|error| panic!("{}: {error}", path.display()));
    let register = Register::standard().expect("the register");
    for id in register.ids().filter(|id| id.starts_with("XR-")) {
        let heading = format!("\n## {id}\n");
        assert!(document.contains(&heading), "{id} has a heading");
    }
}

#[test]
fn the_dependency_tag_writes_the_hyphen_as_an_underscore() {
    assert_eq!(dependency_tag("XR-4"), "dep_XR_4");
    assert_eq!(dependency_tag("PR-57"), "dep_PR_57");
    let register = Register::standard().expect("the register");
    let (id, entry) = register.by_tag("dep_XR_2").expect("XR-2");
    assert_eq!((id, entry.number), ("XR-2", 0));
    assert!(register.by_tag("dep_XR_9").is_none());
    assert!(register.by_tag("XR_2").is_none());
}

#[test]
fn a_well_formed_entry_is_accepted_and_the_checks_name_every_fault() {
    assert!(Register::parse(ENTRY).is_ok());
    for (from, to, expected) in [
        ("[XR-9]", "[XR-x]", "the id is XR-<n> or PR-<n>"),
        ("blocks = [\"S2\"]", "blocks = []", "blocks no scenario"),
        (
            "blocks = [\"S2\"]",
            "blocks = [\"scenario 2\"]",
            "neither S<n> nor part:<name>",
        ),
        ("blocks = [\"S2\"]", "blocks = [\"S2bb\"]", "neither S<n>"),
        ("blocks = [\"S2\"]", "blocks = [\"part:\"]", "neither S<n>"),
        ("title = \"a title\"", "title = \" \"", "title is empty"),
        ("flip = \"remove the tags\"", "flip = \"\"", "flip is empty"),
        ("#xr-9", "#xr-1", "the proposal is the anchor"),
        (
            "kind = \"external\"",
            "kind = \"issue\"",
            "an owner/name repository and a number",
        ),
        ("kind = \"external\"", "kind = \"hotel\"", "unknown variant"),
        ("number = 0", "", "missing field `number`"),
        ("number = 0", "number = 0\nsurprise = 1", "unknown field"),
    ] {
        let text = ENTRY.replace(from, to);
        assert!(
            problems_of(&text).contains(expected),
            "{from} -> {to}: {}",
            problems_of(&text)
        );
    }
}

#[test]
fn a_pull_request_entry_is_that_pull_request_and_has_no_proposal() {
    let pull = r#"
[PR-7]
kind = "pull_request"
repository = "VilnaCRM-Org/notification-service"
number = 7
title = "a pull request"
blocks = ["S6"]
flip = "remove the tags"
proposal = "none: a pull request of this repository"
"#;
    assert!(Register::parse(pull).is_ok());
    assert!(problems_of(&pull.replace("number = 7", "number = 8")).contains("is the pull request"));
    assert!(
        problems_of(&pull.replace("\"pull_request\"", "\"issue\"")).contains("is the pull request")
    );
    assert!(
        problems_of(&pull.replace("none: a pull", "cross-repo-dependencies.md#pr-7 a pull"))
            .contains("has no proposal")
    );
}

#[test]
fn the_effective_tags_are_the_feature_the_rule_and_the_scenario_in_that_order() {
    let text = "\
# a comment
@org @feature_tag # trailing
Feature: A feature
  @plain
  Scenario: Before any rule
    Given a step

  @rule_tag
  Rule: A rule
    @S3 @own
    Scenario: Inside the rule
      Given a step
      \"\"\"
      @not_a_tag
      Scenario: not a scenario
      \"\"\"

    Example: The second keyword
      Given a step

  Rule: Another rule
    Scenario: Without tags of its own
      Given a step
";
    let found = scan_text("f.feature", text).expect("a scan");
    let at = |index: usize| {
        (
            found[index].line,
            found[index].name.as_str(),
            found[index].tags.clone(),
        )
    };
    assert_eq!(found.len(), 4);
    assert_eq!(
        at(0),
        (5, "Before any rule", tags(&["org", "feature_tag", "plain"]))
    );
    assert_eq!(
        at(1),
        (
            11,
            "Inside the rule",
            tags(&["org", "feature_tag", "rule_tag", "S3", "own"])
        )
    );
    assert_eq!(
        at(2),
        (
            18,
            "The second keyword",
            tags(&["org", "feature_tag", "rule_tag"])
        )
    );
    assert_eq!(
        at(3),
        (22, "Without tags of its own", tags(&["org", "feature_tag"]))
    );
}

#[test]
fn the_scanner_refuses_an_outline_and_a_tag_line_that_leads_nowhere() {
    let outline = "Feature: F\n  Scenario Outline: O\n    Given a step\n";
    assert!(
        scan_text("f.feature", outline)
            .expect_err("an outline")
            .contains("f.feature:2")
    );
    let dangling = "Feature: F\n  Scenario: S\n    @orphan\n    Given a step\n";
    assert!(
        scan_text("f.feature", dangling)
            .expect_err("a dangling tag")
            .contains("f.feature:4")
    );
}

#[test]
fn a_pending_scenario_never_runs_and_the_expression_selects_the_rest() {
    assert!(runs(&tags(&["org", "S1"]), None));
    assert!(!runs(&tags(&["org", "S1", "pending", "dep_XR_4"]), None));
    let only_one = expression_of("@S1");
    assert!(runs(&tags(&["org", "S1"]), Some(&only_one)));
    assert!(!runs(&tags(&["org", "S2"]), Some(&only_one)));
    assert!(!runs(&tags(&["S1", "pending"]), Some(&only_one)));
    let safe = expression_of("@S1 and not @destructive");
    assert!(runs(&tags(&["S1"]), Some(&safe)));
    assert!(!runs(&tags(&["S1", "destructive"]), Some(&safe)));
    assert!(!runs(&tags(&["S7"]), Some(&safe)));
}

#[test]
fn the_expression_comes_from_the_variable_and_a_malformed_one_fails_as_the_harness() {
    assert!(expression(lookup_none).expect("no expression").is_none());
    let with =
        |text: &'static str| move |name: &str| (name == "ORG_E2E_TAGS").then(|| text.to_owned());
    assert!(expression(with("@S1")).expect("an expression").is_some());
    assert!(
        expression(with("@S1 and not @destructive"))
            .expect("an expression")
            .is_some()
    );
    for malformed in ["@S1 @S2", "(@S1", "and", "@S1 and"] {
        let error = expression(with(malformed)).expect_err(malformed);
        assert!(
            error.starts_with("harness: ORG_E2E_TAGS is not a tag expression"),
            "{error}"
        );
    }
}

#[test]
fn the_options_that_replace_the_filter_are_refused() {
    let args = |values: &[&str]| {
        values
            .iter()
            .map(|value| (*value).to_owned())
            .collect::<Vec<_>>()
    };
    assert!(refuse_overrides(args(&["e2e_org"]), lookup_none).is_ok());
    assert!(refuse_overrides(args(&["e2e_org", "--", "--tags", "@S1"]), lookup_none).is_ok());
    for refused in [
        &["e2e_org", "--tags", "@S1"][..],
        &["e2e_org", "--tags=@S1"],
        &["e2e_org", "-t", "@S1"],
        &["e2e_org", "-t@S1"],
        &["e2e_org", "--name", "x"],
        &["e2e_org", "--name=x"],
        &["e2e_org", "-n", "x"],
        &["e2e_org", "--scenario-name", "x"],
    ] {
        let error = refuse_overrides(args(refused), lookup_none).expect_err("a refusal");
        assert!(error.starts_with("harness: "), "{error}");
        assert!(error.contains("ORG_E2E_TAGS"), "{error}");
    }
    let variable = |name: &str| (name == "CUCUMBER_FILTER_TAGS").then(|| "@S1".to_owned());
    assert!(
        refuse_overrides(args(&["e2e_org"]), variable)
            .expect_err("a refusal")
            .contains("CUCUMBER_FILTER_TAGS")
    );
}

#[derive(Debug, Default, cucumber::World)]
struct Probe;

static STARTED: Mutex<Vec<String>> = Mutex::new(Vec::new());

#[given(expr = "the scenario {string} starts")]
fn starts(_: &mut Probe, marker: String) {
    STARTED
        .lock()
        .unwrap_or_else(PoisonError::into_inner)
        .push(marker);
}

fn started(marker: &str) -> bool {
    STARTED
        .lock()
        .unwrap_or_else(PoisonError::into_inner)
        .iter()
        .any(|seen| seen == marker)
}

/// A feature with a pending scenario, one that inherits `@pending` from its rule, and plain ones.
fn probe_feature(prefix: &str) -> String {
    format!(
        "\
@org
Feature: Probe
  @S1
  Scenario: One
    Given the scenario \"{prefix}-one\" starts

  @S2 @pending @dep_XR_4
  Scenario: Two
    Given the scenario \"{prefix}-two\" starts

  @pending @dep_XR_2
  Rule: Waiting
    @S3
    Scenario: Three
      Given the scenario \"{prefix}-three\" starts

  Rule: Running
    @S4 @destructive
    Scenario: Four
      Given the scenario \"{prefix}-four\" starts
"
    )
}

#[tokio::test]
async fn the_runner_drops_pending_scenarios_before_they_start_and_counts_no_skipped_step() {
    let dir = directory(&[("01_probe.feature", &probe_feature("all"))]);
    let writer = Probe::cucumber()
        .with_default_cli()
        .fail_on_skipped_with(|_, _, _| true)
        .filter_run(dir, filter(None))
        .await;
    assert!(started("all-one") && started("all-four"));
    assert!(!started("all-two"), "a scenario tagged @pending is dropped");
    assert!(
        !started("all-three"),
        "a scenario of a rule tagged @pending is dropped"
    );
    assert_eq!(writer.passed_steps(), 2);
    assert_eq!(writer.skipped_steps(), 0);
    assert!(!writer.execution_has_failed());
}

#[tokio::test]
async fn a_feature_level_pending_tag_drops_every_scenario_of_the_feature() {
    let text = probe_feature("whole").replacen("@org\n", "@org @pending @dep_PR_57\n", 1);
    let dir = directory(&[("01_probe.feature", &text)]);
    let writer = Probe::cucumber()
        .with_default_cli()
        .filter_run(dir, filter(None))
        .await;
    for name in ["one", "two", "three", "four"] {
        assert!(!started(&format!("whole-{name}")), "{name} is dropped");
    }
    assert_eq!(
        writer.passed_steps() + writer.skipped_steps() + writer.failed_steps(),
        0
    );
}

#[tokio::test]
async fn the_expression_of_the_environment_variable_selects_scenarios_in_the_runner() {
    for (marker, text, expected) in [
        ("s1", "@S1", &["one"][..]),
        ("notdestr", "@org and not @destructive", &["one"]),
        ("every", "@org", &["one", "four"]),
        ("rule", "@S4", &["four"]),
    ] {
        let dir = directory(&[("01_probe.feature", &probe_feature(marker))]);
        Probe::cucumber()
            .with_default_cli()
            .filter_run(dir, filter(Some(expression_of(text))))
            .await;
        for name in ["one", "two", "three", "four"] {
            assert_eq!(
                started(&format!("{marker}-{name}")),
                expected.contains(&name),
                "{text}: {name}"
            );
        }
    }
}

#[tokio::test]
async fn the_options_of_cucumber_would_start_a_pending_scenario_and_the_runner_builds_none() {
    let dir = directory(&[("01_probe.feature", &probe_feature("opts"))]);
    let hazard = cucumber::cli::Opts::<_, _, _, cucumber::cli::Empty>::try_parse_from([
        "e2e_org", "--tags", "@S2",
    ])
    .expect("the options of cucumber");
    Probe::cucumber()
        .with_cli(hazard)
        .filter_run(dir.clone(), filter(None))
        .await;
    assert!(
        started("opts-two"),
        "--tags replaces the closure, which is why the runner refuses it"
    );

    let dir = directory(&[("01_probe.feature", &probe_feature("keep"))]);
    Probe::cucumber()
        .with_default_cli()
        .filter_run(dir, filter(None))
        .await;
    assert!(
        !started("keep-two"),
        "the options the runner builds keep the filter"
    );
}

fn found(file: &str, line: usize, tag_list: &[&str]) -> Found {
    Found {
        file: file.to_owned(),
        line,
        name: format!("scenario {line}"),
        tags: tags(tag_list),
    }
}

#[test]
fn the_scenarios_that_were_not_started_are_pending_with_their_dependency_or_filtered() {
    let register = Register::standard().expect("the register");
    let scenarios = [
        found("a", 1, &["org", "S1"]),
        found("a", 5, &["org", "S2", "pending", "dep_XR_1", "dep_XR_3"]),
        found("b", 1, &["org", "S3"]),
        found("c", 1, &["org", "S6", "pending", "dep_PR_57"]),
    ];
    let one = expression_of("@S1");
    let listed = not_started(&scenarios, &register, Some(&one));
    let status = |index: usize| (listed[index].0.file.clone(), listed[index].1.clone());
    assert_eq!(listed.len(), 3);
    assert_eq!(
        status(0),
        (
            "a".to_owned(),
            NotStarted::Pending {
                dependencies: vec!["XR-1".to_owned(), "XR-3".to_owned()]
            }
        )
    );
    assert_eq!(status(1), ("b".to_owned(), NotStarted::Filtered));
    assert_eq!(
        status(2),
        (
            "c".to_owned(),
            NotStarted::Pending {
                dependencies: vec!["PR-57".to_owned()]
            }
        )
    );
    assert_eq!(not_started(&scenarios, &register, None).len(), 2);
}

#[test]
fn the_tag_check_names_an_unknown_dependency_a_bare_pending_and_a_missing_scenario_tag() {
    let register = Register::standard().expect("the register");
    let good = [found("a", 1, &["org", "S2b", "pending", "dep_XR_2"])];
    assert_eq!(check(&register, &good), Vec::<String>::new());
    let report = check(
        &register,
        &[
            found("a", 1, &["org", "S1", "pending", "dep_XR_9"]),
            found("a", 2, &["org", "S1", "pending"]),
            found("a", 3, &["S1"]),
            found("a", 4, &["org", "slow"]),
        ],
    )
    .join("\n");
    assert!(
        report.contains("a:1 (scenario 1): @dep_XR_9 is not an id of pending.toml"),
        "{report}"
    );
    assert!(
        report.contains("a:1 (scenario 1): @pending without a @dep_<id> tag"),
        "{report}"
    );
    assert!(
        report.contains("a:2 (scenario 2): @pending without a @dep_<id> tag"),
        "{report}"
    );
    assert!(report.contains("a:3 (scenario 3): no @org tag"), "{report}");
    assert!(
        report.contains("a:4 (scenario 4): no @S<n> tag"),
        "{report}"
    );
}

const PLAIN: &str = "@org @S1\nFeature: F\n  Scenario: S\n    Given a step\n";
const DESTRUCTIVE: &str = "@org @S7 @destructive\nFeature: F\n  Scenario: S\n    Given a step\n";
const INNER: &str = "@org\nFeature: F\n  @S7 @destructive\n  Scenario: S\n    Given a step\n";

#[test]
fn the_destructive_feature_must_be_the_last_in_the_sorted_order() {
    let ordered = directory(&[
        ("01_a.feature", PLAIN),
        ("08_b.feature", PLAIN),
        ("99_s7.feature", DESTRUCTIVE),
    ]);
    assert_eq!(
        check_order(&ordered).expect("an order"),
        Vec::<String>::new()
    );
    let names: Vec<String> = feature_files(&ordered)
        .expect("files")
        .iter()
        .map(|path| {
            path.file_name()
                .expect("a name")
                .to_string_lossy()
                .into_owned()
        })
        .collect();
    assert_eq!(names, ["01_a.feature", "08_b.feature", "99_s7.feature"]);

    let early = directory(&[("05_s7.feature", INNER), ("06_b.feature", PLAIN)]);
    assert!(
        check_order(&early).expect("an order")[0]
            .contains("05_s7.feature: a @destructive feature runs last")
    );
    let two = directory(&[("98_s7.feature", DESTRUCTIVE), ("99_x.feature", INNER)]);
    assert_eq!(check_order(&two).expect("an order").len(), 2);
    let none = directory(&[("01_a.feature", PLAIN)]);
    assert_eq!(check_order(&none).expect("an order"), Vec::<String>::new());
}

#[test]
fn a_feature_file_without_an_order_prefix_is_refused() {
    let bad = directory(&[("s1.feature", PLAIN), ("1_s2.feature", PLAIN)]);
    let problems = check_order(&bad).expect("an order");
    assert_eq!(problems.len(), 2, "{problems:?}");
}

#[test]
fn the_features_of_the_repository_pass_the_whole_check() {
    check_directory(&org()).expect("the register, the tags and the order");
    let scenarios = scan(&org().join("features")).expect("a scan");
    assert_ne!(scenarios.len(), 0);
    for scenario in &scenarios {
        assert!(
            scenario.tags.iter().any(|tag| tag == "org"),
            "{}: @org",
            scenario.name
        );
        assert!(
            scenario
                .tags
                .iter()
                .any(|tag| crate::pending::is_scenario_tag(tag)),
            "{}: @S<n>",
            scenario.name
        );
    }
}

#[test]
fn the_flip_of_the_real_producer_runs_the_profile_that_starts_it() {
    // `COMPOSE_PROFILES=real-producers` starts nothing: the file of the profile is added only under
    // `ORG_E2E_REAL_PRODUCERS=1` (`scripts/e2e-org.sh`), as `docs/org-e2e.md` says (B4 of the QA of #25).
    let register = Register::standard().expect("the register");
    for id in ["XR-1", "XR-3"] {
        let flip = &register.get(id).expect("the entry").flip;
        assert!(!flip.contains("COMPOSE_PROFILES"), "{id}: {flip}");
    }
    assert!(
        register
            .get("XR-1")
            .expect("XR-1")
            .flip
            .contains("ORG_E2E_REAL_PRODUCERS=1")
    );
    let flip = &register.get("XR-1").expect("XR-1").flip;
    assert!(
        flip.contains("own password") && flip.contains("cap_drop ALL"),
        "{flip}"
    );
}
