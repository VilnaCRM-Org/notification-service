//! The report of a run: its data, its rendering and the exit status (story 3.3b, D15).
//!
//! The report is data first: `Report` serializes to `report.json`, and `report.md` is rendered from the same value.
//! A started scenario takes its outcome from the `ScenarioFinished` value of the `after` hook (`collect`); a scenario
//! that the run did not start is `pending` with the register entry it waits on or `skipped (filtered)`
//! (`pending::not_started`). The guard (`guard`) adds the warnings about dependencies that are resolved and the lag
//! of the lock. The exit status is 1 when a scenario failed, when a check (pin, contract, harness) failed, or when the
//! selection of the run started nothing that it should have started.

pub(crate) mod collect;
pub(crate) mod guard;
pub(crate) mod lock;
pub(crate) mod redact;
pub(crate) mod render;

use std::collections::{BTreeMap, BTreeSet};

use serde::Serialize;

use crate::attribution::GatewayOutage;
use crate::pending::{Entry, Found, NotStarted, Register};

/// The components that a failure can name (D15).
pub(crate) const COMPONENTS: [&str; 10] = [
    "kafka",
    "notification-service",
    "gateway",
    "iam",
    "producer",
    "recorder",
    "valkey",
    "client",
    "contract",
    "harness",
];
/// How many lines of a component's log an excerpt keeps.
pub(crate) const EXCERPT_LINES: usize = 60;
/// How many lines of a component's log are fetched (the whole of a run is far less): `reattribute` reads the lines
/// that lie in the window of the failed scenario, which are not in the last `EXCERPT_LINES` of a full run.
pub(crate) const ATTRIBUTION_LINES: usize = 20_000;
/// The reason of a scenario that the tag expression left out.
pub(crate) const FILTERED: &str = "filtered";

/// What happened to a scenario.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(rename_all = "lowercase")]
pub(crate) enum Status {
    Passed,
    Failed,
    Pending,
    Skipped,
}

/// Where a failure happened and what was expected.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub(crate) struct Failure {
    pub(crate) component: String,
    pub(crate) step: String,
    pub(crate) expected: String,
    pub(crate) actual: String,
    pub(crate) log_excerpt: String,
}

/// The numbers of scenario 7 (D12): the outage W, the recovery R and the peak age of the gateway's proof.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
pub(crate) struct Outage {
    /// W, in milliseconds.
    #[serde(rename = "window_ms")]
    pub(crate) window: u64,
    /// R, in milliseconds.
    #[serde(rename = "recovery_ms")]
    pub(crate) recovery: u64,
    /// The peak age of the gateway's proof, in milliseconds.
    #[serde(rename = "peak_proof_age_ms")]
    pub(crate) peak_proof_age: u64,
    /// The bound that the gateway fences itself at, in milliseconds.
    #[serde(rename = "bound_ms")]
    pub(crate) bound: u64,
}

/// One scenario of the run, started or not.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub(crate) struct ScenarioReport {
    pub(crate) id: String,
    pub(crate) name: String,
    pub(crate) at: String,
    pub(crate) status: Status,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(crate) reason: Option<String>,
    pub(crate) producer: Option<String>,
    pub(crate) duration_ms: u64,
    pub(crate) dependencies: Vec<String>,
    pub(crate) failure: Option<Failure>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(crate) outage: Option<Outage>,
    #[serde(skip_serializing_if = "Vec::is_empty")]
    pub(crate) notes: Vec<String>,
}

/// A scenario that waits on a register entry.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub(crate) struct PendingItem {
    pub(crate) id: String,
    pub(crate) dependency: String,
    pub(crate) title: String,
    pub(crate) link: String,
    pub(crate) flip: String,
    pub(crate) resolved: Option<bool>,
}

/// A check that failed before or after the scenarios: a pin, the contract, the harness.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub(crate) struct Check {
    pub(crate) component: String,
    pub(crate) what: String,
}

/// The run itself: the commit, the time, the pins and the images.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize)]
pub(crate) struct Run {
    pub(crate) commit: String,
    /// The head of the branch under test, when `commit` is a merge commit of a pull request (`ORG_E2E_HEAD_SHA`).
    pub(crate) head: Option<String>,
    pub(crate) started: String,
    pub(crate) duration_ms: u64,
    pub(crate) leg: String,
    pub(crate) pins: BTreeMap<String, String>,
    pub(crate) images: BTreeMap<String, String>,
    /// The id (`sha256:...`) of each first-party image that the run started, by component.
    pub(crate) image_ids: BTreeMap<String, String>,
    /// The pinned reference of each third-party image of the compose files, by service.
    pub(crate) third_party: BTreeMap<String, String>,
    pub(crate) selection: Option<String>,
}

/// The whole report.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub(crate) struct Report {
    pub(crate) run: Run,
    pub(crate) scenarios: Vec<ScenarioReport>,
    pub(crate) pending: Vec<PendingItem>,
    pub(crate) checks: Vec<Check>,
    pub(crate) warnings: Vec<String>,
    pub(crate) lag: Vec<String>,
}

/// `Some("101")` as `101`: the debug form of an option or of a string is not for a reader. The quotes of a debug string
/// go (with the escapes of `\"`), and so does a leading `component: ` that repeats the failure's own `component`; a
/// prefix that names another component is the value's own attribution and stays.
fn unwrap_option(value: &str, component: &str) -> String {
    let value = value
        .strip_prefix("Some(")
        .and_then(|rest| rest.strip_suffix(')'))
        .unwrap_or(value);
    let value = value
        .strip_prefix('"')
        .and_then(|rest| rest.strip_suffix('"'))
        .map_or_else(|| value.to_owned(), |inner| inner.replace("\\\"", "\""));
    strip_own_prefix(&value, component).to_owned()
}

/// `text` without a leading `component: ` that names `component` itself.
fn strip_own_prefix<'a>(text: &'a str, component: &str) -> &'a str {
    text.trim_start()
        .strip_prefix(component)
        .and_then(|rest| rest.strip_prefix(':'))
        .map_or(text, str::trim_start)
}

/// `text` on one line.
fn flat(text: &str) -> String {
    text.split_whitespace().collect::<Vec<_>>().join(" ")
}

/// The component that a message names with a prefix `component: `, and the rest. A message with no known component
/// belongs to the `harness`.
pub(crate) fn split_component(message: &str) -> (&'static str, &str) {
    let trimmed = message.trim_start();
    for component in COMPONENTS {
        if let Some(rest) = trimmed
            .strip_prefix(component)
            .and_then(|rest| rest.strip_prefix(':'))
        {
            return (component, rest.trim_start());
        }
    }
    ("harness", trimmed)
}

/// A failed check from a message with a component prefix.
pub(crate) fn check_of(message: &str) -> Check {
    let (component, what) = split_component(message);
    Check {
        component: component.to_owned(),
        what: what.to_owned(),
    }
}

/// The value after `label:` on a line of `message` (case does not matter), and the message without that line.
fn labelled(message: &str, labels: &[&str]) -> (Option<String>, String) {
    let mut found = None;
    let mut rest = Vec::new();
    for line in message.lines() {
        let trimmed = line.trim();
        let hit = labels.iter().find_map(|label| {
            let head = trimmed.get(..label.len())?;
            let tail = trimmed.get(label.len()..)?.strip_prefix(':')?;
            head.eq_ignore_ascii_case(label)
                .then(|| tail.trim().to_owned())
        });
        match (hit, &found) {
            (Some(value), None) => found = Some(value),
            _ => rest.push(line),
        }
    }
    (found, rest.join("\n").trim().to_owned())
}

/// The message of an `assert_eq!` or `assert_ne!` panic without its lead: ``assertion `left == right` failed: gateway:
/// refused`` becomes `gateway: refused`, so that the component the author wrote is the prefix again.
fn strip_assertion(message: &str) -> String {
    let (first, rest) = message.split_once('\n').unwrap_or((message, ""));
    let custom = first
        .strip_prefix("assertion `")
        .and_then(|after| after.split_once("` failed"))
        .map(|(_, tail)| tail.strip_prefix(": ").unwrap_or(tail).trim());
    custom.map_or_else(
        || message.to_owned(),
        |lead| format!("{lead}\n{rest}").trim_start().to_owned(),
    )
}

/// A failure from the text of a panic, the step that raised it and the log of its component. The text starts with the
/// component (`gateway: ...`); an `expected:` and an `actual:` line (or the `left:` and `right:` lines of
/// `assert_eq!`, the first argument being the observed value) give the two values.
pub(crate) fn failure_of(message: &str, step: &str) -> Failure {
    let message = strip_assertion(message);
    let (component, text) = split_component(&message);
    // The text of an `assert_eq!` has no `actual:` label; what the author wrote before the values says what was asked.
    let asserted = text
        .lines()
        .any(|line| line.trim_start().starts_with("left:"));
    let (expected, text) = labelled(text, &["expected", "right"]);
    let (actual, text) = labelled(&text, &["actual", "left"]);
    let actual = match actual {
        Some(value) if asserted && !text.is_empty() => {
            format!("{} ({})", unwrap_option(&value, component), flat(&text))
        }
        Some(value) => unwrap_option(&value, component),
        None => strip_own_prefix(&text, component).to_owned(),
    };
    // The same refusal of the gateway has one name wherever it is asserted (B28): a problem document that tells what
    // the gateway waits on (`iam_stale`: the broker) names that component, as it does when a client opens a stream.
    let component = if component == "gateway" && actual.contains("/problems/") {
        crate::attribution::of_refusal(&actual, false).unwrap_or(component)
    } else {
        component
    };
    Failure {
        component: component.to_owned(),
        step: step.to_owned(),
        expected: expected.map_or_else(String::new, |value| unwrap_option(&value, component)),
        actual,
        log_excerpt: String::new(),
    }
}

/// The compose service whose log tells most about a component.
pub(crate) fn log_service(component: &str) -> Option<&'static str> {
    match component {
        "kafka" => Some("kafka-tls"),
        "notification-service" => Some("notification-service"),
        "gateway" => Some("iam-gateway"),
        "iam" => Some("iam-control"),
        "valkey" => Some("valkey-1"),
        _ => None,
    }
}

/// Renames the failures of `notification-service` that its own log explains: a failed call to the history store is
/// `valkey`, a failed call to the broker is `kafka` (`attribution::of_service_log`). Only the lines of the log that
/// were written while the scenario ran count (a later scenario, such as the outage of the broker, leaves its own
/// warnings in the tail), and a connection that the service refused or reset is the service's whatever its log says.
/// A failure of a scenario with no known window is never renamed. Returns whether a failure changed.
pub(crate) fn reattribute(started: &mut [Started], logs: &BTreeMap<String, String>) -> bool {
    let Some(log) = logs.get("notification-service") else {
        return false;
    };
    let mut changed = false;
    for scenario in started.iter_mut() {
        let (Some(failure), Some(window)) = (scenario.failure.as_mut(), scenario.window) else {
            continue;
        };
        if failure.component != "notification-service"
            || crate::attribution::service_refused(&failure.actual)
        {
            continue;
        }
        let within = crate::attribution::lines_within(log, window.from, window.to);
        if let Some(component) = crate::attribution::of_service_log(&within) {
            scenario.renamed_from = Some(std::mem::replace(
                &mut failure.component,
                component.to_owned(),
            ));
            changed = true;
        }
    }
    changed
}

/// Renames to `gateway` the failures that the absence of the gateway explains, by the interval in which its
/// container was gone (`outage`, read from `docker inspect`; B27, B27r): a failure of `notification-service` that lost
/// an open stream while the interval overlaps its scenario window, and an `iam_stale` answer (named `kafka`) of a
/// scenario that ran in the warm-up after a restart. A failure of a window outside the interval stays, whatever
/// became of the gateway later, and so does one of a scenario with no known window. Returns whether a failure
/// changed.
pub(crate) fn reattribute_gateway(started: &mut [Started], outage: Option<&GatewayOutage>) -> bool {
    let Some(outage) = outage else {
        return false;
    };
    let mut changed = false;
    for scenario in started.iter_mut() {
        let (Some(failure), Some(window)) = (scenario.failure.as_mut(), scenario.window) else {
            continue;
        };
        let window = (window.from, window.to);
        let gateways = match failure.component.as_str() {
            "notification-service" => {
                crate::attribution::is_stream_loss(&failure.actual)
                    && outage.ends_streams_of(window)
            }
            "kafka" => failure.actual.contains("/problems/iam_stale") && outage.warms_up_in(window),
            _ => false,
        };
        if gateways {
            scenario.renamed_from = Some(std::mem::replace(
                &mut failure.component,
                "gateway".to_owned(),
            ));
            changed = true;
        }
    }
    changed
}

/// The last `EXCERPT_LINES` lines of `log`.
pub(crate) fn tail(log: &str) -> String {
    let lines: Vec<&str> = log.lines().collect();
    let from = lines.len().saturating_sub(EXCERPT_LINES);
    lines.get(from..).unwrap_or(&[]).join("\n")
}

/// The outcome of a started scenario, with what the world knew when it ended.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct Started {
    pub(crate) file: String,
    pub(crate) line: usize,
    pub(crate) failure: Option<Failure>,
    pub(crate) producer: Option<String>,
    pub(crate) outage: Option<Outage>,
    /// What the scenario observed that a reader of the report wants to know (which line closed a stream).
    pub(crate) notes: Vec<String>,
    pub(crate) duration_ms: u64,
    /// When the scenario ran (wall clock), so that a log line is read only for the scenario it belongs to.
    pub(crate) window: Option<Window>,
    /// The component that the failure had before `reattribute` renamed it (its log stays in the excerpt).
    pub(crate) renamed_from: Option<String>,
}

/// The wall-clock interval of a scenario.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct Window {
    pub(crate) from: jiff::Timestamp,
    pub(crate) to: jiff::Timestamp,
}

/// What `build` needs besides the scenarios.
pub(crate) struct Inputs<'a> {
    pub(crate) run: Run,
    pub(crate) register: &'a Register,
    pub(crate) found: &'a [Found],
    pub(crate) started: &'a [Started],
    pub(crate) not_started: &'a [(Found, NotStarted)],
    pub(crate) checks: Vec<Check>,
    pub(crate) guard: guard::Guard,
    pub(crate) logs: &'a BTreeMap<String, String>,
    pub(crate) redactor: &'a redact::Redactor,
}

/// The scenario tag `S<n>` of a scenario, or its file and line.
fn identity(found: &Found) -> String {
    found
        .tags
        .iter()
        .find(|tag| crate::pending::is_scenario_tag(tag))
        .cloned()
        .unwrap_or_else(|| format!("{}:{}", found.file, found.line))
}

/// What the link of a dependency that is not filed yet (number 0) ends with: the report shows it as text, not as a link.
pub(crate) const NOT_FILED: &str = " (not filed)";

fn link_of(entry: &Entry) -> String {
    let path = match entry.kind {
        crate::pending::Kind::PullRequest => "pull",
        crate::pending::Kind::Issue | crate::pending::Kind::External => "issues",
    };
    if entry.number == 0 {
        format!("https://github.com/{}{NOT_FILED}", entry.repository)
    } else {
        format!(
            "https://github.com/{}/{path}/{}",
            entry.repository, entry.number
        )
    }
}

fn scenario_base(found: &Found, status: Status) -> ScenarioReport {
    ScenarioReport {
        id: identity(found),
        name: found.name.clone(),
        at: format!("{}:{}", found.file, found.line),
        status,
        reason: None,
        producer: None,
        duration_ms: 0,
        dependencies: Vec::new(),
        failure: None,
        outage: None,
        notes: Vec::new(),
    }
}

fn started_report(found: &Found, started: &Started, inputs: &Inputs<'_>) -> ScenarioReport {
    let failure = started.failure.clone().map(|mut failure| {
        let mut excerpt = inputs
            .logs
            .get(&failure.component)
            .map_or_else(String::new, |log| inputs.redactor.excerpt(&tail(log)));
        // A failure renamed after the log of the service keeps that log beside the log of the new component.
        if let Some(log) = started
            .renamed_from
            .as_ref()
            .and_then(|from| inputs.logs.get(from))
        {
            excerpt.push_str("\n--- ");
            excerpt.push_str(started.renamed_from.as_deref().unwrap_or_default());
            excerpt.push_str(" ---\n");
            excerpt.push_str(&inputs.redactor.excerpt(&tail(log)));
        }
        failure.log_excerpt = excerpt;
        failure.step = inputs.redactor.text(&failure.step);
        failure.expected = inputs.redactor.text(&failure.expected);
        failure.actual = inputs.redactor.text(&failure.actual);
        failure
    });
    ScenarioReport {
        status: if failure.is_some() {
            Status::Failed
        } else {
            Status::Passed
        },
        producer: started.producer.clone(),
        duration_ms: started.duration_ms,
        failure,
        outage: started.outage,
        // A note is free text of a step: it is redacted like the fields of a failure.
        notes: started
            .notes
            .iter()
            .map(|note| inputs.redactor.text(note))
            .collect(),
        ..scenario_base(found, Status::Passed)
    }
}

fn not_started_report(found: &Found, kind: &NotStarted) -> ScenarioReport {
    match kind {
        NotStarted::Pending { dependencies } => ScenarioReport {
            dependencies: dependencies.clone(),
            ..scenario_base(found, Status::Pending)
        },
        NotStarted::Filtered => ScenarioReport {
            reason: Some(FILTERED.to_owned()),
            ..scenario_base(found, Status::Skipped)
        },
    }
}

/// Every scenario in the order of the run: started ones with their outcome, the others as pending or filtered.
fn scenarios(inputs: &Inputs<'_>) -> Vec<ScenarioReport> {
    inputs
        .found
        .iter()
        .map(|found| {
            let started = inputs
                .started
                .iter()
                .find(|started| started.file == found.file && started.line == found.line);
            let dropped = inputs
                .not_started
                .iter()
                .find(|(other, _)| other.file == found.file && other.line == found.line);
            match (started, dropped) {
                (Some(started), _) => started_report(found, started, inputs),
                (None, Some((_, kind))) => not_started_report(found, kind),
                (None, None) => ScenarioReport {
                    failure: Some(Failure {
                        component: "harness".to_owned(),
                        step: "the run".to_owned(),
                        expected: "the scenario starts and finishes".to_owned(),
                        actual: "the scenario never finished".to_owned(),
                        log_excerpt: String::new(),
                    }),
                    ..scenario_base(found, Status::Failed)
                },
            }
        })
        .collect()
}

/// One item for every dependency of every pending scenario.
fn pending_items(scenarios: &[ScenarioReport], inputs: &Inputs<'_>) -> Vec<PendingItem> {
    let mut items = Vec::new();
    for scenario in scenarios.iter().filter(|s| s.status == Status::Pending) {
        for id in &scenario.dependencies {
            let Some(entry) = inputs.register.get(id) else {
                continue;
            };
            items.push(PendingItem {
                id: scenario.id.clone(),
                dependency: id.clone(),
                title: entry.title.clone(),
                link: link_of(entry),
                flip: entry.flip.clone(),
                resolved: inputs.guard.resolved(id),
            });
        }
    }
    items
}

/// The dependencies that the pending scenarios of a classification wait on.
pub(crate) fn waiting_on(not_started: &[(Found, NotStarted)]) -> BTreeSet<String> {
    not_started
        .iter()
        .filter_map(|(_, kind)| match kind {
            NotStarted::Pending { dependencies } => Some(dependencies.iter().cloned()),
            NotStarted::Filtered => None,
        })
        .flatten()
        .collect()
}

/// Builds the report.
pub(crate) fn build(inputs: &Inputs<'_>) -> Report {
    let scenarios = scenarios(inputs);
    let pending = pending_items(&scenarios, inputs);
    let checks = inputs
        .checks
        .iter()
        .map(|check| Check {
            component: check.component.clone(),
            what: inputs.redactor.text(&check.what),
        })
        .collect();
    Report {
        run: inputs.run.clone(),
        scenarios,
        pending,
        checks,
        warnings: inputs.guard.warnings.clone(),
        lag: inputs.guard.lag.clone(),
    }
}

impl Report {
    /// Whether the run failed: a failed scenario or a failed check. Pending and filtered scenarios do not count.
    pub(crate) fn failed(&self) -> bool {
        !self.checks.is_empty()
            || self
                .scenarios
                .iter()
                .any(|scenario| scenario.status == Status::Failed)
    }

    /// The number of scenarios with `status`.
    pub(crate) fn count(&self, status: Status) -> usize {
        self.scenarios
            .iter()
            .filter(|scenario| scenario.status == status)
            .count()
    }
}

/// The check that a selection must start something: a tag expression that matches no scenario, or a run that
/// finished fewer scenarios than it selected, is never a silent green.
pub(crate) fn selection_check(
    expression: Option<&str>,
    selected: usize,
    finished: Option<usize>,
) -> Option<Check> {
    let what = match (expression, selected, finished) {
        (Some(text), 0, _) => format!(
            "ORG_E2E_TAGS=`{text}` selects no scenario that can run: every scenario is pending or outside the expression"
        ),
        (_, selected, Some(finished)) if finished != selected => format!(
            "the run selected {selected} scenarios and finished {finished}: a scenario never started or a feature file did not parse"
        ),
        _ => return None,
    };
    Some(Check {
        component: "harness".to_owned(),
        what,
    })
}
