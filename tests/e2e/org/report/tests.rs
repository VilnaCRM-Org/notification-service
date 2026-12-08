//! Tests of the report (story 3.3b): the build, the redaction, the JSON schema of D15, the markdown, the exit status,
//! the selection check and the step summary.

use std::collections::BTreeMap;
use std::fs;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU32, Ordering};

use crate::attribution::GatewayOutage;
use crate::pending::{Found, Register, not_started, runs};
use crate::report::guard::{Guard, State};
use crate::report::redact::{DATA, Redactor, SECRET, TOKEN, UUID};
use crate::report::render::{annotations, json, markdown, status_text, write};
use crate::report::{
    ATTRIBUTION_LINES, Check, EXCERPT_LINES, Failure, Inputs, Outage, Report, Started, Status,
    build, check_of, failure_of, log_service, reattribute, reattribute_gateway, selection_check,
    split_component, tail, waiting_on,
};

const PASSWORD: &str = "s3cr3t-scram-password-of-the-run";
const USER: &str = "0194f0aa-1b2c-7d3e-8f40-5a6b7c8d9e0f";

fn token() -> String {
    format!(
        "{}.{}.{}",
        "eyJhbGciOiJSUzI1NiJ9", "eyJzdWIiOiJvcmctYWRtaW4ifQ", "c2lnbmF0dXJl"
    )
}

fn found(file: &str, line: usize, name: &str, tags: &[&str]) -> Found {
    Found {
        file: file.to_owned(),
        line,
        name: name.to_owned(),
        tags: tags.iter().map(|tag| (*tag).to_owned()).collect(),
    }
}

/// S1 passes, S2 fails, S4 is pending on XR-4, S7 passes with an outage, S3 is outside the expression.
fn scenarios() -> Vec<Found> {
    vec![
        found("01_s1.feature", 4, "Broadcast", &["org", "S1"]),
        found("02_s2.feature", 4, "Owner only", &["org", "S2"]),
        found("03_s3.feature", 4, "Forged", &["org", "S3"]),
        found(
            "04_s4.feature",
            4,
            "Core service",
            &["org", "S4", "pending", "dep_XR_4"],
        ),
        found("99_s7.feature", 4, "Outage", &["org", "S7", "destructive"]),
    ]
}

fn failure() -> Failure {
    let mut failure = failure_of(
        &format!(
            "notification-service: a frame did not arrive\nexpected: event e1 for {USER}\nactual: {} nothing",
            token()
        ),
        "Then each client receives the event",
    );
    failure.log_excerpt = String::new();
    failure
}

const WINDOW_FROM: &str = "2026-12-08T13:48:00Z";
const WINDOW_TO: &str = "2026-12-08T13:48:10Z";

fn window(from: &str, to: &str) -> crate::report::Window {
    crate::report::Window {
        from: from.parse().expect("a time"),
        to: to.parse().expect("a time"),
    }
}

/// A line of the log of the service at `second` past 13:48:00.
fn service_line(second: u32, message: &str) -> String {
    format!(
        "notification-service-1  | {{\"timestamp\":\"2026-12-08T13:48:{second:02}.250000Z\",\"level\":\"WARN\",\"message\":\"{message}\"}}"
    )
}

fn started() -> Vec<Started> {
    let quick = |file: &str, line: usize| Started {
        file: file.to_owned(),
        line,
        failure: None,
        producer: Some("stand-in".to_owned()),
        outage: None,
        notes: Vec::new(),
        duration_ms: 1_250,
        window: Some(window(WINDOW_FROM, WINDOW_TO)),
        renamed_from: None,
    };
    vec![
        quick("01_s1.feature", 4),
        Started {
            failure: Some(failure()),
            ..quick("02_s2.feature", 4)
        },
        Started {
            producer: None,
            outage: Some(Outage {
                window: 10_000,
                recovery: 340,
                peak_proof_age: 10_550,
                bound: 30_000,
            }),
            ..quick("99_s7.feature", 4)
        },
    ]
}

fn log(lines: usize) -> String {
    (1..=lines)
        .map(|number| {
            format!(
                "line {number} {} {USER} {{\"data\":{{\"message\":\"hello\"}}}} {PASSWORD}",
                token()
            )
        })
        .collect::<Vec<_>>()
        .join("\n")
}

fn report_with(checks: Vec<Check>, guard: Guard, logs: &BTreeMap<String, String>) -> Report {
    report_from(&started(), checks, guard, logs)
}

fn report_from(
    started: &[Started],
    checks: Vec<Check>,
    guard: Guard,
    logs: &BTreeMap<String, String>,
) -> Report {
    let register = Register::standard().expect("the register");
    let found = scenarios();
    let expression = Some("not @S3".parse().expect("an expression"));
    let dropped = not_started(&found, &register, expression.as_ref());
    let mut run = crate::report::Run {
        commit: "abc123".to_owned(),
        head: None,
        started: "2026-12-07T10:00:00Z".to_owned(),
        duration_ms: 65_000,
        leg: "lock".to_owned(),
        pins: BTreeMap::from([("gateway".to_owned(), "https://x/gw.git@834205".to_owned())]),
        images: BTreeMap::from([("service".to_owned(), "notification-org-e2e:abc".to_owned())]),
        image_ids: BTreeMap::from([("service".to_owned(), "sha256:0123".to_owned())]),
        third_party: BTreeMap::from([(
            "kafka-tls".to_owned(),
            "apache/kafka:4.0.0@sha256:abcd".to_owned(),
        )]),
        selection: Some("not @S3".to_owned()),
    };
    run.duration_ms = 65_000;
    build(&Inputs {
        run,
        register: &register,
        found: &found,
        started,
        not_started: &dropped,
        checks,
        guard,
        logs,
        redactor: &Redactor::new([PASSWORD.to_owned()]),
    })
}

fn report() -> Report {
    let logs = BTreeMap::from([("notification-service".to_owned(), log(70))]);
    report_with(Vec::new(), Guard::default(), &logs)
}

#[test]
fn the_report_lists_every_scenario_in_run_order_with_its_status() {
    let report = report();
    let seen: Vec<(&str, Status)> = report
        .scenarios
        .iter()
        .map(|s| (s.id.as_str(), s.status))
        .collect();
    assert_eq!(
        seen,
        [
            ("S1", Status::Passed),
            ("S2", Status::Failed),
            ("S3", Status::Skipped),
            ("S4", Status::Pending),
            ("S7", Status::Passed),
        ]
    );
    assert_eq!(report.scenarios[2].reason.as_deref(), Some("filtered"));
    assert_eq!(report.scenarios[3].dependencies, ["XR-4"]);
    assert_eq!(report.scenarios[0].producer.as_deref(), Some("stand-in"));
    assert_eq!(report.scenarios[4].producer, None);
    assert_eq!(report.count(Status::Passed), 2);
    assert_eq!(report.count(Status::Failed), 1);
    assert_eq!(report.count(Status::Pending), 1);
    assert_eq!(report.count(Status::Skipped), 1);
}

#[test]
fn a_scenario_that_was_selected_and_never_finished_is_a_failure_of_the_harness() {
    let register = Register::standard().expect("the register");
    let found = scenarios();
    let report = build(&Inputs {
        run: crate::report::Run::default(),
        register: &register,
        found: &found,
        started: &[],
        not_started: &not_started(&found, &register, None),
        checks: Vec::new(),
        guard: Guard::default(),
        logs: &BTreeMap::new(),
        redactor: &Redactor::default(),
    });
    let lost: Vec<&str> = report
        .scenarios
        .iter()
        .filter(|scenario| scenario.status == Status::Failed)
        .map(|scenario| scenario.id.as_str())
        .collect();
    assert_eq!(
        lost,
        ["S1", "S2", "S3", "S7"],
        "the pending one is not lost"
    );
    assert_eq!(
        report.scenarios[0]
            .failure
            .as_ref()
            .expect("a failure")
            .component,
        "harness"
    );
    assert!(report.failed());
}

#[test]
fn the_excerpt_is_the_last_sixty_lines_of_the_log_of_the_component_with_every_pattern_redacted() {
    let report = report();
    let failure = report.scenarios[1].failure.as_ref().expect("a failure");
    let lines: Vec<&str> = failure.log_excerpt.lines().collect();
    assert_eq!(lines.len(), EXCERPT_LINES);
    assert!(lines[0].starts_with("line 11 "), "{}", lines[0]);
    assert!(lines[59].starts_with("line 70 "));
    assert_eq!(
        lines[59],
        format!("line 70 {TOKEN} {UUID} {{{DATA}}} {SECRET}")
    );
    assert_eq!(failure.component, "notification-service");
    assert_eq!(failure.step, "Then each client receives the event");
    assert!(failure.actual.contains(TOKEN) && !failure.actual.contains("eyJ"));
    assert!(
        failure.expected.contains(USER),
        "an expected id stays readable in a field"
    );
}

#[test]
fn a_log_of_exactly_sixty_lines_is_kept_whole_and_a_shorter_one_too() {
    assert_eq!(tail(&log(60)).lines().count(), 60);
    assert!(tail(&log(60)).starts_with("line 1 "));
    assert_eq!(tail(&log(61)).lines().count(), 60);
    assert!(tail(&log(61)).starts_with("line 2 "));
    assert_eq!(tail(&log(3)).lines().count(), 3);
    assert_eq!(tail(""), "");
}

#[test]
fn a_failure_without_a_log_has_an_empty_excerpt() {
    let report = report_with(Vec::new(), Guard::default(), &BTreeMap::new());
    assert_eq!(
        report.scenarios[1]
            .failure
            .as_ref()
            .expect("a failure")
            .log_excerpt,
        ""
    );
}

#[test]
fn the_component_is_the_prefix_of_the_message_and_the_harness_otherwise() {
    for component in crate::report::COMPONENTS {
        assert_eq!(
            split_component(&format!("{component}: text")),
            (component, "text")
        );
    }
    assert_eq!(
        split_component("no component here"),
        ("harness", "no component here")
    );
    assert_eq!(
        split_component("gatewayish: text"),
        ("harness", "gatewayish: text")
    );
    assert_eq!(split_component("  gateway:text"), ("gateway", "text"));
    assert_eq!(
        check_of("iam: seed failed"),
        Check {
            component: "iam".to_owned(),
            what: "seed failed".to_owned()
        }
    );
    assert_eq!(check_of("pin check: floating").component, "harness");
}

#[test]
fn the_failure_carries_a_component_a_step_an_expected_and_an_actual_value() {
    let failure = failure_of(
        "gateway: the open was refused\nexpected: 200\nactual: 403 forbidden",
        "When A opens",
    );
    assert_eq!(
        failure,
        Failure {
            component: "gateway".to_owned(),
            step: "When A opens".to_owned(),
            expected: "200".to_owned(),
            actual: "403 forbidden".to_owned(),
            log_excerpt: String::new(),
        }
    );
    let assertion = failure_of(
        "assertion `left == right` failed\n  left: 1\n right: 2",
        "Then x",
    );
    assert_eq!(
        (assertion.expected.as_str(), assertion.actual.as_str()),
        ("2", "1")
    );
    assert_eq!(assertion.component, "harness");
    let named = failure_of(
        "assertion `left == right` failed: notification-service: a frame of another event arrived\n  left: Some(\"a\")\n right: Some(\"b\")",
        "Then x",
    );
    assert_eq!(named.component, "notification-service");
    assert_eq!(
        (named.expected.as_str(), named.actual.as_str()),
        ("b", "a (a frame of another event arrived)")
    );
    let not_equal = failure_of(
        "assertion `left != right` failed: gateway: same\n  left: 1\n right: 1",
        "Then x",
    );
    assert_eq!(
        (not_equal.component.as_str(), not_equal.actual.as_str()),
        ("gateway", "1 (same)")
    );
    let plain = failure_of("kafka: no record", "Then y");
    assert_eq!(
        (plain.expected.as_str(), plain.actual.as_str()),
        ("", "no record")
    );
}

#[test]
fn the_component_of_a_log_is_the_service_that_tells_most_about_it() {
    for (component, service) in [
        ("kafka", Some("kafka-tls")),
        ("notification-service", Some("notification-service")),
        ("gateway", Some("iam-gateway")),
        ("iam", Some("iam-control")),
        ("valkey", Some("valkey-1")),
        ("client", None),
        ("harness", None),
    ] {
        assert_eq!(log_service(component), service, "{component}");
    }
}

#[test]
fn report_json_has_the_schema_of_d15() {
    let guard = Guard {
        states: BTreeMap::from([("XR-4".to_owned(), State::Merged)]),
        warnings: vec!["XR-4 is merged".to_owned()],
        lag: vec!["lock is 3 commits behind VilnaCRM-Org/api-gateway-service main".to_owned()],
    };
    let logs = BTreeMap::new();
    let text = json(&report_with(Vec::new(), guard, &logs)).expect("json");
    assert!(text.ends_with("}\n"));
    let value: serde_json::Value = serde_json::from_str(&text).expect("valid json");
    for key in [
        "commit",
        "started",
        "duration_ms",
        "pins",
        "images",
        "image_ids",
        "third_party",
    ] {
        assert!(value["run"].get(key).is_some(), "run.{key}");
    }
    let first = &value["scenarios"][0];
    for key in ["id", "name", "status", "producer", "duration_ms", "failure"] {
        assert!(first.get(key).is_some(), "scenarios[].{key}");
    }
    assert_eq!(value["scenarios"][0]["status"], "passed");
    assert_eq!(value["scenarios"][1]["status"], "failed");
    assert_eq!(value["scenarios"][2]["status"], "skipped");
    assert_eq!(value["scenarios"][3]["status"], "pending");
    let failure = &value["scenarios"][1]["failure"];
    for key in ["component", "step", "expected", "actual", "log_excerpt"] {
        assert!(failure.get(key).is_some(), "failure.{key}");
    }
    let pending = &value["pending"][0];
    assert_eq!(pending["id"], "S4");
    assert_eq!(pending["dependency"], "XR-4");
    assert_eq!(pending["resolved"], true);
    assert!(
        pending["flip"]
            .as_str()
            .expect("flip")
            .contains("@dep_XR_4")
    );
    assert_eq!(value["warnings"][0], "XR-4 is merged");
    assert_eq!(value["scenarios"][4]["outage"]["window_ms"], 10_000);
}

#[test]
fn report_json_and_markdown_contain_no_token_secret_or_data_member() {
    let report = report();
    for text in [json(&report).expect("json"), markdown(&report)] {
        assert!(!text.contains("eyJ"), "a token");
        assert!(!text.contains(PASSWORD), "the password");
        assert!(
            !text.contains("\"message\":\"hello\"") && !text.contains("hello"),
            "a data member"
        );
    }
}

#[test]
fn report_md_shows_the_table_a_section_per_failure_the_pins_and_the_producer_label() {
    let text = markdown(&report());
    assert!(
        text.contains("| S1 | Broadcast | passed | producer=stand-in | 1.250 s |  |"),
        "{text}"
    );
    assert!(text.contains(
        "| S2 | Owner only | failed | producer=stand-in | 1.250 s | notification-service |"
    ));
    assert!(text.contains("| S3 | Forged | skipped (filtered) |"));
    assert!(text.contains("| S4 | Core service | pending (XR-4) |"));
    assert!(
        text.contains("| S7 | Outage | passed |  | 1.250 s |  |"),
        "no label where the stand-in was not used"
    );
    assert_eq!(
        text.matches("### S2: Owner only").count(),
        1,
        "one section per failure"
    );
    assert!(text.contains("- step: Then each client receives the event"));
    assert!(text.contains("- pin gateway: `https://x/gw.git@834205`"));
    assert!(text.contains("- image service: `notification-org-e2e:abc`"));
    assert!(text.contains("- 2 passed, 1 failed, 1 pending, 1 skipped"));
    assert!(text.contains("selection `ORG_E2E_TAGS=not @S3`"));
}

#[test]
fn report_md_shows_w_r_and_the_peak_proof_age_for_scenario_7() {
    let text = markdown(&report());
    assert!(text.contains("### S7 outage: Outage"));
    assert!(text.contains("- W (the pause of the broker): 10.000 s"));
    assert!(text.contains("- R (recovery of the proof after the unpause): 0.340 s"));
    assert!(text.contains("- peak proof age: 10.550 s (the bound of the gateway: 30.000 s)"));
    assert_eq!(text.matches("## Outage").count(), 1);
}

#[test]
fn report_md_lists_the_observations_of_a_scenario_and_the_json_keeps_them() {
    let mut observed = started();
    observed[0].notes = vec!["the streams ended by the service".to_owned()];
    let logs = BTreeMap::new();
    let mut report = report_with(Vec::new(), Guard::default(), &logs);
    let plain = markdown(&report);
    assert!(!plain.contains("## Observations"));
    report.scenarios[0].notes.clone_from(&observed[0].notes);
    let text = markdown(&report);
    assert!(text.contains("## Observations\n"), "{text}");
    assert!(
        text.contains("- S1: the streams ended by the service"),
        "{text}"
    );
    let json = serde_json::to_string(&report.scenarios[0]).expect("json");
    assert!(
        json.contains("\"notes\":[\"the streams ended by the service\"]"),
        "{json}"
    );
    let other = serde_json::to_string(&report.scenarios[1]).expect("json");
    assert!(!other.contains("notes"), "{other}");
}

#[test]
fn report_md_names_the_dependency_of_a_pending_scenario_with_its_link_and_flip() {
    let text = markdown(&report());
    assert!(text.contains("- S4 waits on XR-4 ([feat: Kafka publisher"));
    assert!(text.contains("(https://github.com/VilnaCRM-Org/core-service/issues/396)"));
    assert!(text.contains("flip: remove @pending @dep_XR_4 from scenario 4"));
}

#[test]
fn the_status_words_of_the_table() {
    let report = report();
    let words: Vec<String> = report.scenarios.iter().map(status_text).collect();
    assert_eq!(
        words,
        [
            "passed",
            "failed",
            "skipped (filtered)",
            "pending (XR-4)",
            "passed"
        ]
    );
}

#[test]
fn report_md_lists_warnings_lag_and_failed_checks() {
    let guard = Guard {
        warnings: vec!["PR-57: state unknown (no gh)".to_owned()],
        lag: vec!["lock is 0 commits behind VilnaCRM-Org/api-gateway-service main".to_owned()],
        ..Guard::default()
    };
    let checks = vec![check_of("contract: a type is not registered")];
    let text = markdown(&report_with(checks, guard, &BTreeMap::new()));
    assert!(text.contains("- lock is 0 commits behind VilnaCRM-Org/api-gateway-service main"));
    assert!(text.contains("- warning: PR-57: state unknown (no gh)"));
    assert!(text.contains("## Failed checks"));
    assert!(text.contains("- `contract`: a type is not registered"));
}

#[test]
fn the_exit_status_is_failure_exactly_when_a_scenario_or_a_check_failed() {
    let clean = |statuses: &[Status]| {
        let mut report = report();
        report.scenarios.truncate(statuses.len());
        for (scenario, status) in report.scenarios.iter_mut().zip(statuses) {
            scenario.status = *status;
        }
        report.checks.clear();
        report
    };
    assert!(!clean(&[Status::Passed, Status::Passed]).failed());
    assert!(
        !clean(&[Status::Passed, Status::Pending, Status::Skipped]).failed(),
        "pending and skipped never fail"
    );
    assert!(clean(&[Status::Passed, Status::Failed]).failed());
    assert!(clean(&[Status::Failed]).failed());
    assert!(
        !clean(&[]).failed(),
        "an empty report passes: the selection check is what catches an empty run"
    );
    let mut report = clean(&[Status::Passed]);
    report.checks.push(check_of("contract: a pin check failed"));
    assert!(
        report.failed(),
        "a failed check fails a run whose scenarios passed"
    );
    let pin = report_with(
        vec![check_of("harness: pin check: floating tag")],
        Guard::default(),
        &BTreeMap::new(),
    );
    assert!(pin.failed());
}

#[test]
fn a_selection_that_matches_nothing_is_a_failure_of_the_harness_and_never_a_silent_green() {
    let found = scenarios();
    let expression = "@S9".parse().expect("an expression");
    let selected = found
        .iter()
        .filter(|scenario| runs(&scenario.tags, Some(&expression)))
        .count();
    assert_eq!(selected, 0);
    let check = selection_check(Some("@S9"), selected, None).expect("a failed check");
    assert_eq!(check.component, "harness");
    assert!(
        check
            .what
            .contains("ORG_E2E_TAGS=`@S9` selects no scenario"),
        "{}",
        check.what
    );
    let all_pending = "@S4".parse().expect("an expression");
    let pending_only = found
        .iter()
        .filter(|scenario| runs(&scenario.tags, Some(&all_pending)))
        .count();
    assert!(
        selection_check(Some("@S4"), pending_only, None).is_some(),
        "a pending scenario does not run"
    );
    assert!(selection_check(Some("@S1"), 1, None).is_none());
    assert!(
        selection_check(None, 0, None).is_none(),
        "no expression: every scenario may be pending"
    );
}

#[test]
fn a_run_that_finished_fewer_scenarios_than_it_selected_is_a_failure_of_the_harness() {
    for (selected, finished) in [(3, 2), (3, 0), (1, 4)] {
        let check = selection_check(None, selected, Some(finished)).expect("a failed check");
        assert_eq!(check.component, "harness");
        assert!(check.what.contains(&format!(
            "selected {selected} scenarios and finished {finished}"
        )));
    }
    assert!(selection_check(None, 3, Some(3)).is_none());
    assert!(selection_check(Some("@org"), 3, Some(3)).is_none());
}

#[test]
fn the_dependencies_that_a_pending_scenario_waits_on_come_from_the_classification() {
    let register = Register::standard().expect("the register");
    let dropped = not_started(&scenarios(), &register, None);
    assert_eq!(
        waiting_on(&dropped).into_iter().collect::<Vec<_>>(),
        ["XR-4"]
    );
    let filtered = not_started(
        &scenarios(),
        &register,
        Some(&"@S1".parse().expect("expression")),
    );
    assert_eq!(
        waiting_on(&filtered).len(),
        1,
        "a pending scenario outside the expression is still pending"
    );
}

fn directory() -> PathBuf {
    static NEXT: AtomicU32 = AtomicU32::new(0);
    let dir = Path::new(env!("CARGO_TARGET_TMPDIR")).join(format!(
        "report-{}-{}",
        std::process::id(),
        NEXT.fetch_add(1, Ordering::Relaxed)
    ));
    drop(fs::remove_dir_all(&dir));
    dir
}

#[test]
fn the_markdown_is_appended_to_the_step_summary_and_nothing_else_is() {
    let dir = directory();
    let summary = dir.join("summary.md");
    fs::create_dir_all(&dir).expect("a directory");
    fs::write(&summary, "# an earlier step\n").expect("a summary");
    let report = report();
    let written = write(&report, &dir.join("out"), Some(&summary)).expect("written");
    let markdown = markdown(&report);
    assert_eq!(fs::read_to_string(&written).expect("report.md"), markdown);
    assert_eq!(
        fs::read_to_string(&summary).expect("summary"),
        format!("# an earlier step\n{markdown}"),
        "appended, with the earlier content kept and nothing added"
    );
    write(&report, &dir.join("out"), Some(&summary)).expect("a second run");
    assert_eq!(
        fs::read_to_string(&summary)
            .expect("summary")
            .matches("# org-e2e report")
            .count(),
        2
    );
    let json: serde_json::Value = serde_json::from_str(
        &fs::read_to_string(dir.join("out/report.json")).expect("report.json"),
    )
    .expect("json");
    assert_eq!(json["run"]["commit"], "abc123");
    let mut names: Vec<String> = fs::read_dir(dir.join("out"))
        .expect("dir")
        .map(|e| e.expect("entry").file_name().to_string_lossy().into_owned())
        .collect();
    names.sort();
    assert_eq!(names, ["report.json", "report.md"]);
}

#[test]
fn without_a_step_summary_only_the_two_files_are_written_and_an_unwritable_target_is_an_error() {
    let dir = directory();
    write(&report(), &dir, None).expect("written");
    assert!(dir.join("report.md").is_file() && dir.join("report.json").is_file());
    let file = dir.join("report.md");
    let error = write(&report(), &file.join("below-a-file"), None).expect_err("an error");
    assert!(error.starts_with("harness: "), "{error}");
    let bad_summary =
        write(&report(), &dir, Some(&dir.join("missing/summary.md"))).expect_err("an error");
    assert!(bad_summary.starts_with("harness: "), "{bad_summary}");
}

#[test]
fn a_note_is_redacted_like_a_failure_before_it_reaches_the_report() {
    let mut observed = started();
    observed[0].notes = vec![format!(
        "the token was {} and the password {PASSWORD}",
        token()
    )];
    let report = report_from(&observed, Vec::new(), Guard::default(), &BTreeMap::new());
    let note = &report.scenarios[0].notes[0];
    assert!(note.contains(TOKEN) && note.contains(SECRET), "{note}");
    assert!(!note.contains(PASSWORD) && !note.contains("eyJ"), "{note}");
    for text in [markdown(&report), json(&report).expect("json")] {
        assert!(
            !text.contains(PASSWORD) && !text.contains("eyJhbGci"),
            "{text}"
        );
    }
}

#[test]
fn a_note_is_one_escaped_line_of_markdown() {
    let mut report = report();
    report.scenarios[0].notes = vec!["a | b\nc `d` [e](f) *g*".to_owned()];
    let text = markdown(&report);
    let line = text
        .lines()
        .find(|line| line.starts_with("- S1:"))
        .expect("the note of S1");
    assert_eq!(line, "- S1: a \\| b c \\`d\\` \\[e\\](f) \\*g\\*", "{text}");
}

/// ESC-2 (B23): the selection line and the failed checks are escaped as the failure fields are.
/// RPT-11 (B25): no debug forms in the values of a failure.
#[test]
fn the_values_of_a_failure_carry_no_debug_quotes_or_repeated_component() {
    let failure = failure_of(
        "assertion `left == right` failed: gateway: the handshake from the CRM origin\n  left: \"notification-service: WebSocket ws://x: answered 502 Bad Gateway\"\n right: \"101\"",
        "Then x",
    );
    assert_eq!(failure.expected, "101");
    // The value names another component than the failure: its own attribution stays (N1).
    assert_eq!(
        failure.actual,
        "notification-service: WebSocket ws://x: answered 502 Bad Gateway (the handshake from the CRM origin)"
    );
    // The failure's own component repeated in the value goes, asserted or not (N1, B25r).
    let own = failure_of(
        "assertion `left == right` failed: gateway: the handshake\n  left: \"gateway: answered 502\"\n right: \"gateway: 101\"",
        "Then x",
    );
    assert_eq!(
        (own.expected.as_str(), own.actual.as_str()),
        ("101", "answered 502 (the handshake)")
    );
    let doubled = failure_of(
        "notification-service: notification-service: GET /api/events/status: the connection failed",
        "Given x",
    );
    assert_eq!(
        doubled.actual,
        "GET /api/events/status: the connection failed"
    );
    let other = failure_of("gateway: notification-service: GET /x: refused", "Given x");
    assert_eq!(other.actual, "notification-service: GET /x: refused");
    assert_eq!(crate::clients::close_code_text(Some(1008)), "1008");
    assert_eq!(crate::clients::close_code_text(None), "none");
}

#[test]
fn the_selection_and_the_failed_checks_cannot_inject_markup() {
    let mut report = report();
    report.run.selection = Some("@S1 and `</details>`".to_owned());
    report.checks = vec![check_of("contract: line one\n  <b>two</b> | `x` _y_")];
    let text = markdown(&report);
    let selection = text
        .lines()
        .find(|line| line.starts_with("- selection"))
        .expect("the selection line");
    assert_eq!(
        selection,
        "- selection `` ORG_E2E_TAGS=@S1 and `</details>` ``"
    );
    let failed = text
        .lines()
        .skip_while(|line| *line != "## Failed checks")
        .nth(2)
        .expect("the check line");
    assert!(
        failed.contains("line one \\<b\\>two\\</b\\> \\| \\`x\\` \\_y\\_"),
        "{failed}"
    );
    assert!(!text.contains("\n  <b>"), "{text}");
}

#[test]
fn a_dependency_that_is_not_filed_is_text_and_not_a_link() {
    let mut report = report();
    report.pending[0].link = format!("https://github.com/Org/repo{}", crate::report::NOT_FILED);
    let text = markdown(&report);
    let line = text
        .lines()
        .find(|line| line.contains("waits on"))
        .expect("the pending line");
    assert!(
        line.contains(&format!(
            "({} (https://github.com/Org/repo (not filed)))",
            report.pending[0].title
        )),
        "{line}"
    );
    assert!(!line.contains("]("), "{line}");
}

#[test]
fn a_fault_of_the_service_that_its_log_explains_is_named_after_the_store_or_the_broker() {
    let logs = |text: &str| BTreeMap::from([("notification-service".to_owned(), text.to_owned())]);
    let inside = |message: &str| service_line(5, message);
    let component = |run: &[Started]| {
        run.iter()
            .filter_map(|scenario| scenario.failure.as_ref())
            .map(|failure| failure.component.clone())
            .collect::<Vec<_>>()
    };
    let mut run = started();
    assert!(reattribute(
        &mut run,
        &logs(&format!(
            "{}\n{}",
            inside("history database call failed"),
            inside("history kafka call failed")
        ))
    ));
    assert_eq!(component(&run), ["valkey"]);
    assert_eq!(
        run.iter()
            .find_map(|scenario| scenario.renamed_from.as_deref()),
        Some("notification-service")
    );
    let mut run = started();
    assert!(reattribute(
        &mut run,
        &logs(&inside("history kafka call failed"))
    ));
    assert_eq!(component(&run), ["kafka"]);
    let mut run = started();
    assert!(!reattribute(&mut run, &logs(&inside("request completed"))));
    assert!(!reattribute(&mut run, &BTreeMap::new()));
    assert_eq!(component(&run), ["notification-service"]);
}

/// ATTR-7: the outage of scenario 7 leaves broker warnings in the tail of the log of the service, after the failure of
/// an earlier scenario. They must not rename that failure.
#[test]
fn a_broker_warning_after_the_failed_scenario_does_not_rename_its_failure() {
    let log = format!(
        "{}\n{}\n{}",
        service_line(2, "request completed"),
        service_line(30, "history kafka call failed"),
        service_line(31, "event tail failed")
    );
    let mut run = started();
    let logs = BTreeMap::from([("notification-service".to_owned(), log)]);
    assert!(!reattribute(&mut run, &logs));
    assert_eq!(
        run[1]
            .failure
            .as_ref()
            .map(|failure| failure.component.as_str()),
        Some("notification-service")
    );
    assert_eq!(run[1].renamed_from, None);
}

/// ATTR-8: a connection that the service refused or reset is the service's, even when a broker warning of the same
/// window is in its log (it was restarting).
#[test]
fn a_refused_or_reset_connection_to_the_service_is_never_renamed() {
    let log = service_line(5, "event tail failed");
    let logs = BTreeMap::from([("notification-service".to_owned(), log)]);
    for actual in [
        "notification-service: GET /api/events/status: the connection failed: Connection reset by peer (os error 104)",
        "notification-service: GET /x: the connection failed: Connection refused (os error 111)",
    ] {
        let mut run = started();
        run[1].failure = Some(failure_of(actual, "Given a step"));
        assert!(!reattribute(&mut run, &logs), "{actual}");
        assert_eq!(
            run[1]
                .failure
                .as_ref()
                .map(|failure| failure.component.as_str()),
            Some("notification-service"),
            "{actual}"
        );
    }
}

/// ATTR-12 (B24): in a full run the scenario's own warnings are older than the last `EXCERPT_LINES` lines of the log.
/// The whole log renames the failure, and the excerpt still holds only the tail.
#[test]
fn a_store_warning_older_than_the_excerpt_tail_still_renames_the_failure() {
    let mut lines = vec![service_line(5, "history database call failed")];
    lines.extend((0..200).map(|_| service_line(40, "request completed")));
    let log = lines.join("\n");
    const { assert!(ATTRIBUTION_LINES > EXCERPT_LINES) };
    let mut run = started();
    let logs = BTreeMap::from([("notification-service".to_owned(), log.clone())]);
    // The tail alone, as before the fix, finds nothing.
    let tail_only = BTreeMap::from([("notification-service".to_owned(), tail(&log))]);
    assert!(!reattribute(&mut started(), &tail_only));
    assert!(reattribute(&mut run, &logs));
    assert_eq!(
        run[1]
            .failure
            .as_ref()
            .map(|failure| failure.component.as_str()),
        Some("valkey")
    );
    let mut logs = logs;
    logs.insert("valkey".to_owned(), "valkey-1  | down".to_owned());
    let report = report_from(&run, Vec::new(), Guard::default(), &logs);
    let excerpt = &report.scenarios[1]
        .failure
        .as_ref()
        .expect("a failure")
        .log_excerpt;
    assert!(
        excerpt.contains("--- notification-service ---"),
        "{excerpt}"
    );
    assert!(
        excerpt.matches("request completed").count() <= EXCERPT_LINES,
        "{excerpt}"
    );
}

#[test]
fn a_scenario_with_no_window_is_never_renamed() {
    let log = service_line(5, "event tail failed");
    let logs = BTreeMap::from([("notification-service".to_owned(), log)]);
    let mut run = started();
    run[1].window = None;
    assert!(!reattribute(&mut run, &logs));
}

#[test]
fn a_renamed_failure_keeps_the_log_of_the_service_in_its_excerpt() {
    let mut run = started();
    let logs = BTreeMap::from([
        ("kafka".to_owned(), "kafka-tls-1  | broker line".to_owned()),
        (
            "notification-service".to_owned(),
            service_line(5, "event tail failed"),
        ),
    ]);
    assert!(reattribute(&mut run, &logs));
    let report = report_from(&run, Vec::new(), Guard::default(), &logs);
    let failure = report.scenarios[1].failure.as_ref().expect("a failure");
    assert_eq!(failure.component, "kafka");
    let excerpt = &failure.log_excerpt;
    assert!(excerpt.contains("broker line"), "{excerpt}");
    assert!(
        excerpt.contains("--- notification-service ---"),
        "{excerpt}"
    );
    assert!(excerpt.contains("event tail failed"), "{excerpt}");
}

#[test]
fn a_multi_line_actual_stays_in_its_list_item_and_a_log_cannot_close_the_fence() {
    let mut run = started();
    let failure = run[1].failure.as_mut().expect("a failure");
    failure.actual = "first\n# not a heading".to_owned();
    let logs = BTreeMap::from([(
        "notification-service".to_owned(),
        "a line\n```\n## inside".to_owned(),
    )]);
    let text = markdown(&report_from(&run, Vec::new(), Guard::default(), &logs));
    assert!(text.contains("- actual: first \\# not a heading"), "{text}");
    assert!(text.contains("\n````text\n"), "{text}");
    assert!(text.contains("\n````\n"), "{text}");
}

#[test]
fn the_header_lists_the_image_ids_and_the_third_party_digests() {
    let text = markdown(&report());
    assert!(
        text.contains("- image service: `notification-org-e2e:abc` (id `sha256:0123`)"),
        "{text}"
    );
    assert!(
        text.contains("- third-party kafka-tls: `apache/kafka:4.0.0@sha256:abcd`"),
        "{text}"
    );
}

#[test]
fn a_failure_is_an_error_annotation_titled_with_its_component_and_scenario() {
    let mut report = report();
    report
        .checks
        .push(check_of("pin check: floating, 100%\nsecond line"));
    let lines = annotations(&report, &Redactor::new([PASSWORD.to_owned()]));
    assert_eq!(lines.len(), 2, "{lines:?}");
    assert!(
        lines[0].starts_with("::error title=org-e2e notification-service S2::"),
        "{lines:?}"
    );
    assert!(lines[0].contains("Owner only"), "{lines:?}");
    assert_eq!(
        lines[1],
        "::error title=org-e2e harness check::pin check: floating, 100%25"
    );
    assert!(lines.iter().all(|line| !line.contains('\n')));
}

#[test]
fn a_green_report_has_no_annotation_and_the_password_is_not_in_one() {
    let mut green = report();
    for scenario in &mut green.scenarios {
        scenario.failure = None;
    }
    assert_eq!(
        annotations(&green, &Redactor::new([PASSWORD.to_owned()])).len(),
        0
    );
    let mut leak = report();
    leak.checks.push(check_of(&format!(
        "harness: the password {PASSWORD} leaked"
    )));
    let lines = annotations(&leak, &Redactor::new([PASSWORD.to_owned()]));
    assert!(
        lines.iter().all(|line| !line.contains(PASSWORD)),
        "{lines:?}"
    );
}

#[test]
fn the_header_names_the_head_of_the_branch_when_the_commit_is_a_merge() {
    let mut report = report();
    assert!(!markdown(&report).contains("- head "));
    report.run.head = Some("abcdef0".to_owned());
    assert!(
        markdown(&report).contains("- head `abcdef0`"),
        "{}",
        markdown(&report)
    );
}

/// B28: a problem document in an asserted value names the same component as when a client opens a stream.
#[test]
fn the_same_stale_refusal_has_one_name_in_an_asserted_and_in_an_opened_step() {
    let stale = r#"{"type":"/problems/iam_stale","status":503}"#;
    let asserted = failure_of(
        &format!(
            "assertion `left == right` failed: gateway: the gateway answers 401\n  left: 503 ({stale})\n right: 401"
        ),
        "Then the gateway answers 401",
    );
    assert_eq!(asserted.component, "kafka");
    let propagating = failure_of(
        r#"gateway: answered 503: {"type":"/problems/iam_propagating"}"#,
        "Then x",
    );
    assert_eq!(propagating.component, "iam");
    // Another problem type, or none, stays the gateway's; so does a failure of another component.
    let other = failure_of(
        r#"gateway: answered 503: {"type":"/problems/other"}"#,
        "Then x",
    );
    assert_eq!(other.component, "gateway");
    let bare = failure_of("gateway: answered 503 with no body", "Then x");
    assert_eq!(bare.component, "gateway");
    let service = failure_of(
        &format!("notification-service: answered 503: {stale}"),
        "Then x",
    );
    assert_eq!(service.component, "notification-service");
}

fn lost_stream(component: &str, text: &str) -> Vec<Started> {
    let mut run = started();
    run[1].failure = Some(failure_of(&format!("{component}: {text}"), "Then x"));
    run
}

fn component_of_second(run: &[Started]) -> &str {
    run[1]
        .failure
        .as_ref()
        .map_or("", |failure| failure.component.as_str())
}

fn at(second: u32) -> jiff::Timestamp {
    format!("2026-12-08T13:48:{second:02}Z")
        .parse()
        .expect("a time")
}

fn run_start() -> jiff::Timestamp {
    "2026-12-08T13:40:00Z".parse().expect("a time")
}

fn gateway(status: &str, started: u32, finished: Option<u32>) -> crate::stack::GatewayState {
    crate::stack::GatewayState {
        status: status.to_owned(),
        started_at: Some(at(started)),
        finished_at: finished.map(at),
    }
}

/// A gateway that was started before the run and exited at `second` of the window.
fn exited_at(second: u32) -> Option<GatewayOutage> {
    GatewayOutage::of(
        &crate::stack::GatewayState {
            started_at: Some("2026-12-08T13:39:00Z".parse().expect("a time")),
            ..gateway("exited", 0, Some(second))
        },
        run_start(),
    )
}

/// B27: a gateway that is gone ends the streams of the clients; the service ran on.
#[test]
fn a_stream_lost_while_the_gateway_is_gone_is_the_gateways() {
    for text in [
        "A/SSE received more than the one broadcast: the stream ended (close code none, clean false) where nothing was due",
        "WebSocket x: the connection failed: Connection reset without closing handshake",
        "the connection ended with no close frame",
    ] {
        let mut run = lost_stream("notification-service", text);
        assert!(
            reattribute_gateway(&mut run, exited_at(5).as_ref()),
            "{text}"
        );
        assert_eq!(component_of_second(&run), "gateway", "{text}");
        assert_eq!(run[1].renamed_from.as_deref(), Some("notification-service"));
    }
}

#[test]
fn a_stream_lost_while_the_gateway_runs_stays_the_services() {
    let mut run = lost_stream(
        "notification-service",
        "the stream ended (close code none, clean false)",
    );
    assert!(!reattribute_gateway(&mut run, None));
    // A gateway that started before the run and runs on has no outage.
    let calm = GatewayOutage::of(
        &gateway("running", 0, None),
        "2026-12-08T13:48:30Z".parse().expect("a time"),
    );
    assert_eq!(calm, None);
    assert!(!reattribute_gateway(&mut run, calm.as_ref()));
    assert_eq!(component_of_second(&run), "notification-service");
    assert_eq!(run[1].renamed_from, None);
}

/// N2: a gateway that died after the window of the scenario does not rename it.
#[test]
fn a_gateway_that_died_after_the_window_does_not_rename_a_lost_stream() {
    let mut run = lost_stream(
        "notification-service",
        "the stream ended (close code none, clean false)",
    );
    // The window is 0-10 s (+2 s slack): a death at 13 s is later, at 12 s it still counts.
    assert!(!reattribute_gateway(&mut run, exited_at(13).as_ref()));
    assert_eq!(component_of_second(&run), "notification-service");
    assert!(reattribute_gateway(&mut run, exited_at(12).as_ref()));
    assert_eq!(component_of_second(&run), "gateway");
}

#[test]
fn a_failure_that_is_no_lost_stream_is_not_renamed_for_a_gone_gateway() {
    let mut run = lost_stream("notification-service", "event e1 did not arrive within 5s");
    assert!(!reattribute_gateway(&mut run, exited_at(5).as_ref()));
    assert_eq!(component_of_second(&run), "notification-service");
    let mut run = lost_stream("kafka", "the stream ended");
    assert!(!reattribute_gateway(&mut run, exited_at(5).as_ref()));
    assert_eq!(component_of_second(&run), "kafka");
}

/// B27r: a gateway that was killed and started again (or restarted) ended the streams, and its warm-up answers
/// `iam_stale` for the proof that its Kafka reader has not yet made: both are the gateway's.
#[test]
fn a_restarted_gateway_names_its_lost_streams_and_its_warm_up_answers() {
    let stale = r#"answered 503: {"type":"/problems/iam_stale"}"#;
    // Killed at 4 s, started again at 5 s (the window is 0-10 s).
    let restarted = GatewayOutage::of(&gateway("running", 5, Some(4)), run_start());
    assert!(restarted.is_some());
    let mut run = lost_stream(
        "notification-service",
        "the stream ended (close code none, clean false)",
    );
    assert!(reattribute_gateway(&mut run, restarted.as_ref()));
    assert_eq!(component_of_second(&run), "gateway");
    let mut run = lost_stream("kafka", stale);
    assert!(reattribute_gateway(&mut run, restarted.as_ref()));
    assert_eq!(component_of_second(&run), "gateway");
    assert_eq!(run[1].renamed_from.as_deref(), Some("kafka"));
    // A restart long before the window (the warm-up is over) leaves an `iam_stale` answer to Kafka.
    let early = GatewayOutage::of(
        &crate::stack::GatewayState {
            started_at: Some("2026-12-08T13:41:00Z".parse().expect("a time")),
            finished_at: Some("2026-12-08T13:40:59Z".parse().expect("a time")),
            ..gateway("running", 0, None)
        },
        run_start(),
    );
    let mut run = lost_stream("kafka", stale);
    assert!(!reattribute_gateway(&mut run, early.as_ref()));
    assert_eq!(component_of_second(&run), "kafka");
    // An answer of another kind stays Kafka's even in the warm-up.
    let mut run = lost_stream("kafka", "the broker did not answer");
    assert!(!reattribute_gateway(&mut run, restarted.as_ref()));
    // A scenario with no known window is never renamed.
    let mut run = lost_stream("notification-service", "the stream ended");
    run[1].window = None;
    assert!(!reattribute_gateway(&mut run, restarted.as_ref()));
}

/// B26: a rate-limited store warning stands for the fault since the previous line of its message.
#[test]
fn a_rate_limited_store_warning_covers_the_window_before_it() {
    let at = |second: u32, suppressed: &str| {
        format!(
            "notification-service-1  | {{\"timestamp\":\"2026-12-08T13:48:{second:02}.250000Z\",\"fields\":{{\"message\":\"history database call failed\"{suppressed}}}}}"
        )
    };
    // The window is 13:48:00-10; the warnings are at 3 and, after a gap of dropped ones, at 13 with 7 suppressed.
    let logs = |text: String| BTreeMap::from([("notification-service".to_owned(), text)]);
    let mut run = started();
    let log = format!("{}\n{}", at(3, ""), at(13, ",\"suppressed\":7"));
    assert!(reattribute(&mut run, &logs(log)));
    assert_eq!(component_of_second(&run), "valkey");
    // Without the counter the later line is outside the window (and 3 s is inside: renamed by the first line).
    let mut run = started();
    run[1].window = Some(window("2026-12-08T13:48:05Z", "2026-12-08T13:48:08Z"));
    assert!(!reattribute(
        &mut run,
        &logs(format!("{}\n{}", at(3, ""), at(13, "")))
    ));
    // With it, the stretch 3-13 covers the window 5-8.
    assert!(reattribute(
        &mut run,
        &logs(format!("{}\n{}", at(3, ""), at(13, ",\"suppressed\":7")))
    ));
    assert_eq!(component_of_second(&run), "valkey");
}

/// B14 stays: the warnings of a later scenario do not reach an earlier one through the counter.
#[test]
fn a_rate_limited_warning_of_a_later_scenario_does_not_reach_an_earlier_one() {
    let log = "notification-service-1  | {\"timestamp\":\"2026-12-08T13:48:40.250000Z\",\"fields\":{\"message\":\"history kafka call failed\",\"suppressed\":3}}".to_owned();
    let mut run = started();
    let logs = BTreeMap::from([("notification-service".to_owned(), log)]);
    assert!(!reattribute(&mut run, &logs));
    assert_eq!(component_of_second(&run), "notification-service");
}

/// A stop (`false`) or a start of the gateway container at a time of the day `13:HH:SS` of the test date.
fn event(started: bool, time: &str) -> crate::stack::GatewayEvent {
    crate::stack::GatewayEvent {
        started,
        at: format!("2026-12-08T{time}Z").parse().expect("a time"),
    }
}

/// B27r2: a gateway stopped and started twice has two outages; a window in either one is renamed, one between them
/// is not.
#[test]
fn a_gateway_restarted_twice_names_the_streams_and_warm_ups_of_both_outages() {
    let stale = r#"answered 503: {"type":"/problems/iam_stale"}"#;
    let lost = "the stream ended (close code none, clean false)";
    // Down 13:48:04, up 13:48:05; down and up again at 13:50:00-01. The window of the second scenario is
    // 13:48:00-10 (+2 s slack); the warm-up of the first start ends at 13:48:35.
    let current = crate::stack::GatewayState {
        status: "running".to_owned(),
        started_at: "2026-12-08T13:50:01Z".parse().ok(),
        finished_at: "2026-12-08T13:50:00Z".parse().ok(),
    };
    let events = [
        event(false, "13:48:04"),
        event(true, "13:48:05"),
        event(false, "13:50:00"),
        event(true, "13:50:01"),
    ];
    let outage = GatewayOutage::from_events(&events, &current, run_start());
    assert!(outage.is_some());
    // The inspect alone sees only the second outage: the first scenario would stay with the service.
    let mut run = lost_stream("notification-service", lost);
    assert!(!reattribute_gateway(
        &mut run,
        GatewayOutage::of(&current, run_start()).as_ref()
    ));
    assert!(reattribute_gateway(&mut run, outage.as_ref()));
    assert_eq!(component_of_second(&run), "gateway");
    let mut run = lost_stream("kafka", stale);
    assert!(reattribute_gateway(&mut run, outage.as_ref()));
    assert_eq!(component_of_second(&run), "gateway");
    // A window between the outages is renamed by neither.
    for (what, component) in [(lost, "notification-service"), (stale, "kafka")] {
        let mut run = lost_stream(component, what);
        run[1].window = Some(window("2026-12-08T13:49:00Z", "2026-12-08T13:49:10Z"));
        assert!(!reattribute_gateway(&mut run, outage.as_ref()), "{what}");
        assert_eq!(component_of_second(&run), component);
    }
    // A window in the second outage is renamed.
    let mut run = lost_stream("notification-service", lost);
    run[1].window = Some(window("2026-12-08T13:50:00Z", "2026-12-08T13:50:10Z"));
    assert!(reattribute_gateway(&mut run, outage.as_ref()));
}

#[test]
fn the_outages_of_the_events_end_open_when_the_last_event_is_a_stop_or_the_container_is_gone() {
    let running = gateway("running", 5, Some(4));
    let stopped = crate::stack::GatewayState {
        status: "exited".to_owned(),
        started_at: None,
        finished_at: "2026-12-08T13:50:00Z".parse().ok(),
    };
    let lost = "the stream ended (close code none, clean false)";
    // The last event is a stop: open from there, though inspect says running (a race).
    let outage = GatewayOutage::from_events(
        &[
            event(false, "13:48:04"),
            event(true, "13:48:05"),
            event(false, "13:50:00"),
        ],
        &running,
        run_start(),
    );
    let mut run = lost_stream("notification-service", lost);
    run[1].window = Some(window("2026-12-08T13:50:00Z", "2026-12-08T13:50:10Z"));
    assert!(reattribute_gateway(&mut run, outage.as_ref()));
    // No event, the container exited: open from its finish.
    let outage = GatewayOutage::from_events(&[], &stopped, run_start());
    let mut run = lost_stream("notification-service", lost);
    run[1].window = Some(window("2026-12-08T13:50:00Z", "2026-12-08T13:50:10Z"));
    assert!(reattribute_gateway(&mut run, outage.as_ref()));
    // Events before the run, and a gateway that kept running, are no outage.
    let before = [event(false, "13:48:00"), event(true, "13:48:01")];
    // Started before the run, never stopped since.
    let calm = crate::stack::GatewayState {
        status: "running".to_owned(),
        started_at: "2026-12-08T13:39:00Z".parse().ok(),
        finished_at: None,
    };
    let early = [event(false, "13:30:00"), event(true, "13:30:01")];
    assert_eq!(GatewayOutage::from_events(&early, &calm, run_start()), None);
    assert!(GatewayOutage::from_events(&before, &calm, run_start()).is_some());
}

/// B31: the live subscription keeps the first outage that a replay of a busy daemon (only the last 256 events) lost.
#[test]
fn the_first_outage_of_the_live_events_is_found_though_the_replay_lost_it() {
    let lost = "the stream ended (close code none, clean false)";
    let current = gateway("running", 5, Some(4));
    let current = crate::stack::GatewayState {
        started_at: "2026-12-08T13:50:01Z".parse().ok(),
        finished_at: "2026-12-08T13:50:00Z".parse().ok(),
        ..current
    };
    let live = [
        event(false, "13:48:04"),
        event(true, "13:48:05"),
        event(false, "13:50:00"),
        event(true, "13:50:01"),
    ];
    let replay = &live[2..];
    let first = window("2026-12-08T13:48:00Z", "2026-12-08T13:48:10Z");
    let mut run = lost_stream("notification-service", lost);
    run[1].window = Some(first);
    let from_replay = GatewayOutage::from_events(replay, &current, run_start());
    assert!(!reattribute_gateway(&mut run, from_replay.as_ref()));
    let from_live = GatewayOutage::from_events(&live, &current, run_start());
    assert!(reattribute_gateway(&mut run, from_live.as_ref()));
    assert_eq!(component_of_second(&run), "gateway");
}

/// B31: the state of the container is merged in, so that a start the stream missed still gives an outage.
#[test]
fn a_start_that_the_live_events_missed_is_found_from_the_state_of_the_container() {
    let lost = "the stream ended (close code none, clean false)";
    let current = crate::stack::GatewayState {
        status: "running".to_owned(),
        started_at: "2026-12-08T13:50:01Z".parse().ok(),
        finished_at: "2026-12-08T13:50:00Z".parse().ok(),
    };
    let mut run = lost_stream("notification-service", lost);
    run[1].window = Some(window("2026-12-08T13:50:00Z", "2026-12-08T13:50:10Z"));
    // No event at all, and only the stop of the outage: both still show it.
    for events in [vec![], vec![event(false, "13:50:00")]] {
        let outage = GatewayOutage::from_events(&events, &current, run_start());
        let mut run = run.clone();
        assert!(reattribute_gateway(&mut run, outage.as_ref()));
    }
    // A start that the events did show is not counted twice, and a calm gateway is no outage.
    let seen = [event(false, "13:50:00"), event(true, "13:50:01")];
    assert!(GatewayOutage::from_events(&seen, &current, run_start()).is_some());
    assert_eq!(
        GatewayOutage::from_events(
            &[],
            &crate::stack::GatewayState {
                status: "running".to_owned(),
                started_at: "2026-12-08T13:39:00Z".parse().ok(),
                finished_at: None,
            },
            run_start()
        ),
        None
    );
}
