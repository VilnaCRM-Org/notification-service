//! Tests of the collector (story 3.3b): the outcome of a started scenario comes from the `ScenarioFinished` value of
//! the `after` hook, and the failing step from the writer. The runner tests use the real cucumber runner over a
//! probe world and temporary feature files.

use std::fs;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::{AtomicU32, Ordering};

use cucumber::event::{ScenarioFinished, StepError};
use cucumber::writer::{Basic, Normalize, Tee};
use cucumber::{World as _, WriterExt as _, given, then};

use crate::pending::{self, Register};
use crate::report::collect::{Collector, Extras, Problem, payload_text, problem_of};
use crate::report::guard::Guard;
use crate::report::redact::Redactor;
use crate::report::render::markdown;
use crate::report::{Inputs, Outage, Run, Started, Status, build};
use cucumber::gherkin::tagexpr::TagOperation;

#[test]
fn a_passed_scenario_has_no_problem() {
    assert_eq!(problem_of(&ScenarioFinished::StepPassed), None);
}

#[test]
fn a_skipped_step_fails_the_run_with_the_harness_as_component() {
    let problem = problem_of(&ScenarioFinished::StepSkipped).expect("a problem");
    assert!(problem.message.starts_with("harness: a step was skipped"));
    assert_eq!(problem.place, None);
}

#[test]
fn a_failed_step_carries_the_text_of_its_panic() {
    let payloads: [(Arc<dyn std::any::Any + Send>, &str); 3] = [
        (Arc::new("gateway: refused".to_owned()), "gateway: refused"),
        (Arc::new("a str payload"), "a str payload"),
        (Arc::new(42_u32), "a panic with a payload that is not text"),
    ];
    for (payload, expected) in payloads {
        let finished = ScenarioFinished::StepFailed(None, None, StepError::Panic(payload));
        assert_eq!(
            problem_of(&finished),
            Some(Problem {
                message: expected.to_owned(),
                place: None
            })
        );
    }
    let missing = problem_of(&ScenarioFinished::StepFailed(
        None,
        None,
        StepError::NotFound,
    ))
    .expect("a problem");
    assert_eq!(missing.message, "harness: Step doesn't match any function");
}

#[test]
fn a_failed_before_hook_is_a_failure_of_the_hook() {
    let finished =
        ScenarioFinished::BeforeHookFailed(Arc::new("iam: the token script failed".to_owned()));
    let problem = problem_of(&finished).expect("a problem");
    assert_eq!(problem.message, "iam: the token script failed");
    assert_eq!(problem.place, Some("before hook"));
    assert_eq!(payload_text(&"x"), "x");
}

#[derive(Debug, Default, cucumber::World)]
struct Rig {
    label: Option<String>,
}

#[given(expr = "a step that passes")]
fn passes(world: &mut Rig) {
    world.label = Some("stand-in".to_owned());
}

#[then(expr = "the step fails with {string}")]
fn fails(_: &mut Rig, message: String) {
    let text = message.replace("\\n", "\n");
    drop(message);
    panic!("{text}");
}

fn directory(files: &[(&str, &str)]) -> PathBuf {
    static NEXT: AtomicU32 = AtomicU32::new(0);
    let dir = Path::new(env!("CARGO_TARGET_TMPDIR")).join(format!(
        "collect-{}-{}",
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

const FEATURE: &str = "\
@org
Feature: Rig
  @S1
  Scenario: Passes
    Given a step that passes

  @S2
  Scenario: Fails in its second step
    Given a step that passes
    Then the step fails with \"gateway: refused\\nexpected: 200\\nactual: 403\"
    And a step that passes

  @S3
  Scenario: Has no definition
    Given nothing defines this step

  @S4
  Scenario: Hook fails
    Given a step that passes
";

#[expect(
    clippy::future_not_send,
    reason = "the stream of events of the cucumber runner is not Send; the tests run it on their own thread"
)]
async fn run(
    dir: &Path,
    collector: &Collector,
    fail_hook_of: &'static str,
    expression: Option<TagOperation>,
) {
    let (before, after) = (collector.clone(), collector.clone());
    Rig::cucumber()
        .max_concurrent_scenarios(1)
        .with_writer(Tee::new(
            Basic::stdout::<Rig>().summarized(),
            Normalize::new(collector.writer()),
        ))
        .with_default_cli()
        .before(move |_feature, _rule, scenario, _world| {
            before.begin();
            let fail = scenario.name == fail_hook_of;
            Box::pin(async move {
                assert!(!fail, "iam: the hook of the rig failed");
            })
        })
        .after(move |feature, _rule, scenario, finished, world| {
            let extras = Extras {
                producer: world.as_deref().and_then(|rig| rig.label.clone()),
                outage: (scenario.name == "Passes").then_some(Outage {
                    window: 1,
                    recovery: 2,
                    peak_proof_age: 3,
                    bound: 4,
                }),
                notes: (scenario.name == "Passes")
                    .then(|| "a line".to_owned())
                    .into_iter()
                    .collect(),
            };
            after.end(feature, scenario, finished, extras);
            Box::pin(async {})
        })
        .filter_run(dir, pending::filter(expression))
        .await;
}

fn by_line(started: &[Started], line: usize) -> &Started {
    started
        .iter()
        .find(|entry| entry.line == line)
        .expect("a scenario")
}

#[tokio::test]
async fn the_outcome_of_every_started_scenario_comes_from_the_after_hook_and_the_step_from_the_writer()
 {
    let dir = directory(&[("01_rig.feature", FEATURE)]);
    let collector = Collector::new();
    run(&dir, &collector, "Hook fails", None).await;
    let started = collector.started();
    assert_eq!(started.len(), 4, "{started:?}");
    let passes = by_line(&started, 4);
    assert_eq!(passes.file, "01_rig.feature");
    assert!(passes.failure.is_none());
    assert_eq!(passes.producer.as_deref(), Some("stand-in"));
    assert_eq!(passes.outage.map(|outage| outage.recovery), Some(2));
    assert_eq!(passes.notes, ["a line"]);
    let failed = by_line(&started, 8).failure.as_ref().expect("a failure");
    assert_eq!(failed.component, "gateway");
    assert_eq!(
        failed.step,
        "Then the step fails with \"gateway: refused\\nexpected: 200\\nactual: 403\""
    );
    assert_eq!(
        (failed.expected.as_str(), failed.actual.as_str()),
        ("200", "403")
    );
    let skipped = by_line(&started, 14).failure.as_ref().expect("a failure");
    assert_eq!(skipped.component, "harness");
    assert_eq!(skipped.step, "Given nothing defines this step");
    assert!(skipped.actual.contains("a step was skipped"));
    let hook = by_line(&started, 18).failure.as_ref().expect("a failure");
    assert_eq!(hook.component, "iam");
    assert_eq!(hook.step, "before hook");
    assert_eq!(collector.parse_errors(), Vec::<String>::new());
}

#[tokio::test]
async fn a_feature_file_that_does_not_parse_is_recorded() {
    let dir = directory(&[
        (
            "01_bad.feature",
            "Feature: Bad\n  Scenario Outline: x\n    Given a step that passes\n  Examples:\n    | a |\n  Not gherkin at all\n",
        ),
        ("02_rig.feature", FEATURE),
    ]);
    let collector = Collector::new();
    run(&dir, &collector, "none", None).await;
    assert_ne!(collector.parse_errors(), Vec::<String>::new());
}

#[tokio::test]
async fn a_collector_with_no_scenario_has_nothing() {
    let collector = Collector::new();
    assert!(collector.started().is_empty() && collector.parse_errors().is_empty());
}

#[tokio::test]
async fn a_selection_runs_only_its_scenarios_and_the_report_says_skipped_filtered_for_the_others() {
    let dir = directory(&[("01_rig.feature", FEATURE)]);
    let collector = Collector::new();
    let expression: TagOperation = "@S1".parse().expect("an expression");
    run(&dir, &collector, "none", Some(expression.clone())).await;
    let started = collector.started();
    assert_eq!(started.len(), 1, "only scenario 1 started");
    let found = pending::scan(&dir).expect("the features");
    let register = Register::standard().expect("the register");
    let dropped = pending::not_started(&found, &register, Some(&expression));
    let report = build(&Inputs {
        run: Run::default(),
        register: &register,
        found: &found,
        started: &started,
        not_started: &dropped,
        checks: Vec::new(),
        guard: Guard::default(),
        logs: &std::collections::BTreeMap::new(),
        redactor: &Redactor::default(),
    });
    let statuses: Vec<Status> = report
        .scenarios
        .iter()
        .map(|scenario| scenario.status)
        .collect();
    assert_eq!(
        statuses,
        [
            Status::Passed,
            Status::Skipped,
            Status::Skipped,
            Status::Skipped
        ]
    );
    assert!(!report.failed(), "a filtered scenario never fails the run");
    let text = markdown(&report);
    assert!(text.contains("| S1 | Passes | passed |"), "{text}");
    for name in [
        "Fails in its second step",
        "Has no definition",
        "Hook fails",
    ] {
        assert!(
            text.contains(&format!("| {name} | skipped (filtered) |")),
            "{name}: {text}"
        );
    }
}
