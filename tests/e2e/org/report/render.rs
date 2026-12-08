//! `report.json` and `report.md` from a `Report` (story 3.3b, D15).

use std::io::Write as _;
use std::path::{Path, PathBuf};

use super::{Failure, Outage, Report, ScenarioReport, Status};

/// `report.json`: the report as pretty JSON with a trailing newline.
pub(crate) fn json(report: &Report) -> Result<String, String> {
    serde_json::to_string_pretty(report)
        .map(|text| format!("{text}\n"))
        .map_err(|error| format!("harness: report.json: {error}"))
}

/// The word of a status in the table: a filtered scenario is `skipped (filtered)`, a pending one names its entry.
pub(crate) fn status_text(scenario: &ScenarioReport) -> String {
    match (scenario.status, &scenario.reason) {
        (Status::Passed, _) => "passed".to_owned(),
        (Status::Failed, _) => "failed".to_owned(),
        (Status::Skipped, Some(reason)) => format!("skipped ({reason})"),
        (Status::Skipped, None) => "skipped".to_owned(),
        (Status::Pending, _) => format!("pending ({})", scenario.dependencies.join(", ")),
    }
}

fn cell(text: &str) -> String {
    text.replace('|', "\\|").replace('\n', " ")
}

/// `text` as the text of one list item: lines joined by a space, and the characters that Markdown reads escaped.
fn line_of(text: &str) -> String {
    let flat = text.split_whitespace().collect::<Vec<_>>().join(" ");
    let mut out = String::with_capacity(flat.len());
    for character in flat.chars() {
        if matches!(
            character,
            '\\' | '`' | '|' | '*' | '_' | '[' | ']' | '<' | '>' | '#'
        ) {
            out.push('\\');
        }
        out.push(character);
    }
    out
}

/// `text` as one inline code span: the line is flattened and the delimiter is longer than any run of backticks inside
/// it, so nothing in it can close the span (a tag expression may hold backticks or HTML).
fn code_span(text: &str) -> String {
    let flat = text.split_whitespace().collect::<Vec<_>>().join(" ");
    let longest = flat
        .split(|character| character != '`')
        .map(str::len)
        .max()
        .unwrap_or(0);
    let delimiter = "`".repeat(longest.saturating_add(1));
    // A space inside keeps a backtick at an edge from merging with the delimiter.
    let pad = if flat.starts_with('`') || flat.ends_with('`') {
        " "
    } else {
        ""
    };
    format!("{delimiter}{pad}{flat}{pad}{delimiter}")
}

fn seconds(millis: u64) -> String {
    format!("{}.{:03} s", millis / 1000, millis % 1000)
}

/// The lines of the markdown.
#[derive(Default)]
struct Doc(Vec<String>);

impl Doc {
    fn line(&mut self, text: impl Into<String>) {
        self.0.push(text.into());
    }

    fn text(&self) -> String {
        format!("{}\n", self.0.join("\n"))
    }
}

fn header(report: &Report, doc: &mut Doc) {
    let run = &report.run;
    doc.line("# org-e2e report\n");
    doc.line(format!(
        "- commit `{}`, started {}, duration {}, pins `{}`",
        run.commit,
        run.started,
        seconds(run.duration_ms),
        run.leg
    ));
    if let Some(head) = &run.head {
        doc.line(format!("- head `{head}` (the branch of the pull request)"));
    }
    if let Some(selection) = &run.selection {
        doc.line(format!(
            "- selection {}",
            code_span(&format!("ORG_E2E_TAGS={selection}"))
        ));
    }
    doc.line(format!(
        "- {} passed, {} failed, {} pending, {} skipped",
        report.count(Status::Passed),
        report.count(Status::Failed),
        report.count(Status::Pending),
        report.count(Status::Skipped)
    ));
    for (name, pin) in &run.pins {
        doc.line(format!("- pin {name}: `{pin}`"));
    }
    for (name, image) in &run.images {
        match run.image_ids.get(name) {
            Some(id) => doc.line(format!("- image {name}: `{image}` (id `{id}`)")),
            None => doc.line(format!("- image {name}: `{image}`")),
        }
    }
    for (service, image) in &run.third_party {
        doc.line(format!("- third-party {service}: `{image}`"));
    }
}

fn row(scenario: &ScenarioReport) -> String {
    let component = scenario
        .failure
        .as_ref()
        .map_or("", |failure| failure.component.as_str());
    let producer = scenario
        .producer
        .as_ref()
        .map_or_else(String::new, |label| format!("producer={label}"));
    format!(
        "| {} | {} | {} | {} | {} | {component} |",
        cell(&scenario.id),
        cell(&scenario.name),
        cell(&status_text(scenario)),
        cell(&producer),
        seconds(scenario.duration_ms),
    )
}

fn table(report: &Report, doc: &mut Doc) {
    doc.line("\n| Scenario | Name | Status | Producer | Duration | Component |");
    doc.line("| --- | --- | --- | --- | --- | --- |");
    for scenario in &report.scenarios {
        doc.line(row(scenario));
    }
}

fn failure_section(scenario: &ScenarioReport, failure: &Failure, doc: &mut Doc) {
    doc.line(format!(
        "\n### {}: {} ({})\n",
        scenario.id, scenario.name, failure.component
    ));
    doc.line(format!("- component: `{}`", failure.component));
    doc.line(format!("- step: {}", line_of(&failure.step)));
    if !failure.expected.is_empty() {
        doc.line(format!("- expected: {}", line_of(&failure.expected)));
    }
    doc.line(format!("- actual: {}", line_of(&failure.actual)));
    if failure.log_excerpt.is_empty() {
        doc.line("- log: none for this component");
    } else {
        // A fence longer than any run of backticks in the excerpt, so that a log line cannot close it.
        let longest = failure
            .log_excerpt
            .split(|character| character != '`')
            .map(str::len)
            .max()
            .unwrap_or(0);
        let fence = "`".repeat(longest.max(2).saturating_add(1));
        doc.line(format!("\n{fence}text\n{}\n{fence}", failure.log_excerpt));
    }
}

fn outage_section(scenario: &ScenarioReport, outage: &Outage, doc: &mut Doc) {
    doc.line(format!("\n### {} outage: {}\n", scenario.id, scenario.name));
    doc.line(format!(
        "- W (the pause of the broker): {}",
        seconds(outage.window)
    ));
    doc.line(format!(
        "- R (recovery of the proof after the unpause): {}",
        seconds(outage.recovery)
    ));
    doc.line(format!(
        "- peak proof age: {} (the bound of the gateway: {})",
        seconds(outage.peak_proof_age),
        seconds(outage.bound)
    ));
}

fn observations(report: &Report, doc: &mut Doc) {
    let observed: Vec<_> = report
        .scenarios
        .iter()
        .filter(|scenario| !scenario.notes.is_empty())
        .collect();
    if !observed.is_empty() {
        doc.line("\n## Observations");
    }
    for scenario in observed {
        for note in &scenario.notes {
            // One line of Markdown: a newline would end the item and a bare `|` or backtick would change its shape.
            doc.line(format!("- {}: {}", scenario.id, line_of(note)));
        }
    }
}

fn details(report: &Report, doc: &mut Doc) {
    let failures: Vec<_> = report
        .scenarios
        .iter()
        .filter_map(|scenario| scenario.failure.as_ref().map(|failure| (scenario, failure)))
        .collect();
    if !failures.is_empty() {
        doc.line("\n## Failures");
    }
    for (scenario, failure) in failures {
        failure_section(scenario, failure, doc);
    }
    let outages: Vec<_> = report
        .scenarios
        .iter()
        .filter_map(|scenario| scenario.outage.as_ref().map(|outage| (scenario, outage)))
        .collect();
    if !outages.is_empty() {
        doc.line("\n## Outage");
    }
    for (scenario, outage) in outages {
        outage_section(scenario, outage, doc);
    }
    observations(report, doc);
}

fn notes(report: &Report, doc: &mut Doc) {
    if !report.checks.is_empty() {
        doc.line("\n## Failed checks\n");
    }
    for check in &report.checks {
        doc.line(format!("- `{}`: {}", check.component, line_of(&check.what)));
    }
    if !report.pending.is_empty() {
        doc.line("\n## Pending\n");
    }
    for item in &report.pending {
        // An entry that is not filed has no address to link to: its title is plain text and the repository follows.
        let what = if item.link.ends_with(crate::report::NOT_FILED) {
            format!("{} ({})", item.title, item.link)
        } else {
            format!("[{}]({})", item.title, item.link)
        };
        doc.line(format!(
            "- {} waits on {} ({what}); flip: {}",
            item.id, item.dependency, item.flip
        ));
    }
    if !report.warnings.is_empty() || !report.lag.is_empty() {
        doc.line("\n## Guard\n");
    }
    for line in &report.lag {
        doc.line(format!("- {line}"));
    }
    for warning in &report.warnings {
        doc.line(format!("- warning: {warning}"));
    }
}

/// `report.md`: the header, the table, a section per failure, the outage of scenario 7, the checks, the pending list
/// and the warnings.
pub(crate) fn markdown(report: &Report) -> String {
    let mut doc = Doc::default();
    header(report, &mut doc);
    table(report, &mut doc);
    details(report, &mut doc);
    notes(report, &mut doc);
    doc.text()
}

/// The longest message of an annotation.
const ANNOTATION_MESSAGE: usize = 300;

/// A workflow command value: `%`, a carriage return and a line feed are escaped, and in a property also `:` and `,`.
fn escaped(text: &str, property: bool) -> String {
    let mut out = String::new();
    for character in text.chars() {
        match character {
            '%' => out.push_str("%25"),
            '\r' => out.push_str("%0D"),
            '\n' => out.push_str("%0A"),
            ':' if property => out.push_str("%3A"),
            ',' if property => out.push_str("%2C"),
            other => out.push(other),
        }
    }
    out
}

/// One `::error title=<component> <scenario>::<what>` workflow command for every failed scenario and failed check,
/// so that the failing component and scenario are in the title of the annotation (FR-19). The text is redacted and
/// cut to its first line.
pub(crate) fn annotations(report: &Report, redactor: &super::redact::Redactor) -> Vec<String> {
    let message = |text: &str| -> String {
        let redacted = redactor.text(text);
        let line = redacted.lines().next().unwrap_or_default();
        escaped(
            &line.chars().take(ANNOTATION_MESSAGE).collect::<String>(),
            false,
        )
    };
    let mut lines = Vec::new();
    for scenario in &report.scenarios {
        if let Some(failure) = &scenario.failure {
            let title = escaped(
                &format!("org-e2e {} {}", failure.component, scenario.id),
                true,
            );
            lines.push(format!(
                "::error title={title}::{}: {}",
                message(&scenario.name),
                message(&format!("{} ({})", failure.actual, failure.step))
            ));
        }
    }
    for check in &report.checks {
        let title = escaped(&format!("org-e2e {} check", check.component), true);
        lines.push(format!("::error title={title}::{}", message(&check.what)));
    }
    lines
}

/// Writes `report.json` and `report.md` into `directory`, and appends the markdown, and nothing else, to the file of
/// the step summary when there is one (`$GITHUB_STEP_SUMMARY`). Returns the path of `report.md`.
pub(crate) fn write(
    report: &Report,
    directory: &Path,
    summary: Option<&Path>,
) -> Result<PathBuf, String> {
    std::fs::create_dir_all(directory)
        .map_err(|error| format!("harness: {}: {error}", directory.display()))?;
    let text = markdown(report);
    for (name, content) in [("report.json", json(report)?), ("report.md", text.clone())] {
        std::fs::write(directory.join(name), content)
            .map_err(|error| format!("harness: {name}: {error}"))?;
    }
    if let Some(path) = summary {
        let mut file = std::fs::OpenOptions::new()
            .create(true)
            .append(true)
            .open(path)
            .map_err(|error| format!("harness: {}: {error}", path.display()))?;
        file.write_all(text.as_bytes())
            .map_err(|error| format!("harness: {}: {error}", path.display()))?;
    }
    Ok(directory.join("report.md"))
}
