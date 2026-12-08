//! The pending register and the tag filter of the runner (story 3.3a).
//!
//! A scenario that waits on another repository carries the tags `@pending @dep_<id>`, the id of its entry in
//! `pending.toml` with `-` written `_`. The runner drops such a scenario before it starts (cucumber's `filter_run`),
//! so a pending scenario is never mistaken for a green one and never counts as a skipped step. The same closure
//! applies `ORG_E2E_TAGS`. Cucumber's own `--tags` and `--name` options replace that closure, so the runner refuses
//! them (`refuse_overrides`) and builds its options without reading the command line.
//!
//! The effective tags of a scenario are the tags of its feature, of its rule and of the scenario itself, in that
//! order, as cucumber chains them. `scan` reads the feature files with a line scanner that does the same, so the
//! report (story 3.3b) can list the scenarios that a run did not start.

use std::collections::BTreeMap;
use std::fs;
use std::path::{Path, PathBuf};

use cucumber::gherkin::tagexpr::TagOperation;
use cucumber::gherkin::{Feature, Rule, Scenario};
use cucumber::tag::Ext as _;
use serde::Deserialize;

/// The register, read at compile time so that the runner and the tests share one copy.
pub(crate) const REGISTER: &str = include_str!("pending.toml");
/// The environment variable that holds the tag expression of a run.
pub(crate) const TAGS_VARIABLE: &str = "ORG_E2E_TAGS";
/// The tag of a scenario that waits on another repository.
pub(crate) const PENDING: &str = "pending";
/// The tag of a scenario that stops a component of the stack.
pub(crate) const DESTRUCTIVE: &str = "destructive";
/// The environment variable through which cucumber would take a tag expression of its own.
const CUCUMBER_TAGS: &str = "CUCUMBER_FILTER_TAGS";

/// What an entry of the register is.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "snake_case")]
pub(crate) enum Kind {
    PullRequest,
    Issue,
    External,
}

/// One dependency on another repository.
#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct Entry {
    pub(crate) kind: Kind,
    pub(crate) repository: String,
    pub(crate) number: u64,
    pub(crate) title: String,
    pub(crate) blocks: Vec<String>,
    pub(crate) flip: String,
    pub(crate) proposal: String,
}

/// The entries of `pending.toml` by id.
#[derive(Debug, Default)]
pub(crate) struct Register {
    entries: BTreeMap<String, Entry>,
}

/// The tag that marks a dependency: the id with `-` written `_`, because a tag with a hyphen is fine for gherkin but
/// the tag-expression parser reads punctuation as grouping.
pub(crate) fn dependency_tag(id: &str) -> String {
    format!("dep_{}", id.replace('-', "_"))
}

fn digits(text: &str) -> bool {
    !text.is_empty() && text.bytes().all(|byte| byte.is_ascii_digit())
}

/// `XR-<n>` or `PR-<n>`.
fn id_is_valid(id: &str) -> bool {
    id.strip_prefix("XR-")
        .or_else(|| id.strip_prefix("PR-"))
        .is_some_and(digits)
}

/// A scenario id (`S2`, `S2b`) or a named part of the suite (`part:stand-in-producer`).
fn block_is_valid(block: &str) -> bool {
    if let Some(name) = block.strip_prefix("part:") {
        return !name.is_empty() && name.bytes().all(|b| b.is_ascii_lowercase() || b == b'-');
    }
    block.strip_prefix('S').is_some_and(|rest| {
        let number = rest.trim_end_matches(|c: char| c.is_ascii_lowercase());
        digits(number)
            && rest
                .strip_prefix(number)
                .is_some_and(|suffix| suffix.len() <= 1)
    })
}

/// The scenario tag `S<n>` with an optional letter for a leg.
pub(crate) fn is_scenario_tag(tag: &str) -> bool {
    block_is_valid(tag) && !tag.starts_with("part:")
}

fn blank(text: &str) -> bool {
    text.trim().is_empty()
}

fn check_entry(id: &str, entry: &Entry) -> Vec<String> {
    let mut problems = Vec::new();
    let mut fail = |message: String| problems.push(format!("pending.toml [{id}]: {message}"));
    if !id_is_valid(id) {
        fail("the id is XR-<n> or PR-<n>".to_owned());
    }
    for (name, text) in [
        ("repository", &entry.repository),
        ("title", &entry.title),
        ("flip", &entry.flip),
        ("proposal", &entry.proposal),
    ] {
        if blank(text) {
            fail(format!("{name} is empty"));
        }
    }
    if entry.kind != Kind::External && (entry.number == 0 || !entry.repository.contains('/')) {
        fail("an issue or a pull request has an owner/name repository and a number".to_owned());
    }
    if let Some(number) = id.strip_prefix("PR-")
        && (entry.kind != Kind::PullRequest || number != entry.number.to_string())
    {
        fail("a PR-<n> entry is the pull request <n>".to_owned());
    }
    if entry.blocks.is_empty() {
        fail("blocks no scenario".to_owned());
    }
    for block in entry.blocks.iter().filter(|block| !block_is_valid(block)) {
        fail(format!(
            "blocks `{block}`, which is neither S<n> nor part:<name>"
        ));
    }
    let anchor = format!("cross-repo-dependencies.md#{}", id.to_ascii_lowercase());
    if !id.starts_with("PR-") && entry.proposal != anchor {
        fail(format!("the proposal is the anchor `{anchor}`"));
    }
    if id.starts_with("PR-") && !entry.proposal.starts_with("none") {
        fail("a pull request of this repository has no proposal: write `none: <why>`".to_owned());
    }
    problems
}

impl Register {
    /// Parses and checks the text of a register.
    pub(crate) fn parse(text: &str) -> Result<Self, Vec<String>> {
        let entries: BTreeMap<String, Entry> =
            toml::from_str(text).map_err(|error| vec![format!("pending.toml: {error}")])?;
        let problems: Vec<String> = entries
            .iter()
            .flat_map(|(id, entry)| check_entry(id, entry))
            .collect();
        if problems.is_empty() {
            Ok(Self { entries })
        } else {
            Err(problems)
        }
    }

    /// The register of the repository.
    pub(crate) fn standard() -> Result<Self, Vec<String>> {
        Self::parse(REGISTER)
    }

    pub(crate) fn get(&self, id: &str) -> Option<&Entry> {
        self.entries.get(id)
    }

    pub(crate) fn ids(&self) -> impl Iterator<Item = &str> {
        self.entries.keys().map(String::as_str)
    }

    /// The id and the entry of a `dep_<id>` tag.
    pub(crate) fn by_tag(&self, tag: &str) -> Option<(&str, &Entry)> {
        self.entries
            .iter()
            .find(|(id, _)| dependency_tag(id) == tag)
            .map(|(id, entry)| (id.as_str(), entry))
    }

    /// The dependencies a scenario waits on, from its effective tags: the entries of its `dep_` tags.
    pub(crate) fn dependencies_of<'a>(&'a self, tags: &[String]) -> Vec<(&'a str, &'a Entry)> {
        tags.iter().filter_map(|tag| self.by_tag(tag)).collect()
    }
}

/// The effective tags: the feature's, then the rule's, then the scenario's.
fn chain(feature: &[String], rule: &[String], scenario: &[String]) -> Vec<String> {
    [feature, rule, scenario].concat()
}

/// The effective tags of a scenario as cucumber hands it to the closure of `filter_run`.
pub(crate) fn effective_tags(
    feature: &Feature,
    rule: Option<&Rule>,
    scenario: &Scenario,
) -> Vec<String> {
    let rule_tags = rule.map_or(&[][..], |rule| &rule.tags[..]);
    chain(&feature.tags, rule_tags, &scenario.tags)
}

/// Whether a scenario with these effective tags is started: never a pending one, and only one inside the expression.
pub(crate) fn runs(tags: &[String], expression: Option<&TagOperation>) -> bool {
    !tags.iter().any(|tag| tag == PENDING)
        && expression.is_none_or(|expression| expression.eval(tags.iter()))
}

/// The closure of `filter_run`: a scenario that does not run is never started.
pub(crate) fn filter(
    expression: Option<TagOperation>,
) -> impl Fn(&Feature, Option<&Rule>, &Scenario) -> bool + 'static {
    move |feature, rule, scenario| {
        runs(
            &effective_tags(feature, rule, scenario),
            expression.as_ref(),
        )
    }
}

/// The tag expression of the run (`ORG_E2E_TAGS`), or `None` for every scenario. A malformed one fails the run.
pub(crate) fn expression(
    lookup: impl Fn(&str) -> Option<String>,
) -> Result<Option<TagOperation>, String> {
    lookup(TAGS_VARIABLE)
        .map(|text| {
            text.parse::<TagOperation>().map_err(|error| {
                format!("harness: {TAGS_VARIABLE} is not a tag expression: {error}")
            })
        })
        .transpose()
}

/// Cucumber's `--tags` and `--name` (and its variable) replace the closure of `filter_run`, so a pending scenario
/// would start. The runner refuses them and takes its filter from `ORG_E2E_TAGS` only.
pub(crate) fn refuse_overrides(
    arguments: impl IntoIterator<Item = String>,
    lookup: impl Fn(&str) -> Option<String>,
) -> Result<(), String> {
    let named = |argument: &str| {
        ["--tags", "--name", "--scenario-name", "-t", "-n"]
            .iter()
            .any(|option| {
                argument == *option
                    || argument
                        .strip_prefix(option)
                        .is_some_and(|rest| rest.starts_with('=') || !option.starts_with("--"))
            })
    };
    let refused = arguments
        .into_iter()
        .skip(1)
        .take_while(|argument| argument != "--")
        .find(|argument| named(argument))
        .or_else(|| lookup(CUCUMBER_TAGS).map(|_| CUCUMBER_TAGS.to_owned()));
    refused.map_or(Ok(()), |option| {
        Err(format!(
            "harness: {option} would replace the filter that drops pending scenarios; select scenarios with {TAGS_VARIABLE}"
        ))
    })
}

/// One scenario found in a feature file.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct Found {
    pub(crate) file: String,
    pub(crate) line: usize,
    pub(crate) name: String,
    /// The effective tags, without the `@`.
    pub(crate) tags: Vec<String>,
}

/// The tags of a tag line, without the `@` and without a trailing comment.
fn tags_of(line: &str) -> Vec<String> {
    let code = line.split(" #").next().unwrap_or(line);
    code.split_whitespace()
        .filter_map(|word| word.strip_prefix('@'))
        .map(str::to_owned)
        .collect()
}

/// The text after `Keyword:` when the line starts with it.
fn after<'a>(line: &'a str, keyword: &str) -> Option<&'a str> {
    line.strip_prefix(keyword)?.strip_prefix(':').map(str::trim)
}

/// What a line of a feature file is, as far as the scanner cares.
enum Line {
    Ignored,
    Quote,
    Tags(Vec<String>),
    Feature,
    Rule,
    Outline,
    Scenario(String),
    Other,
}

fn classify(line: &str) -> Line {
    if line.starts_with("\"\"\"") || line.starts_with("```") {
        Line::Quote
    } else if line.is_empty() || line.starts_with('#') || line.starts_with('|') {
        Line::Ignored
    } else if line.starts_with('@') {
        Line::Tags(tags_of(line))
    } else if after(line, "Feature").is_some() {
        Line::Feature
    } else if after(line, "Rule").is_some() {
        Line::Rule
    } else if ["Scenario Outline", "Scenario Template", "Examples"]
        .iter()
        .any(|keyword| after(line, keyword).is_some())
    {
        Line::Outline
    } else if let Some(name) = after(line, "Scenario").or_else(|| after(line, "Example")) {
        Line::Scenario(name.to_owned())
    } else {
        Line::Other
    }
}

/// Reads the scenarios of one feature file the way cucumber chains their tags. `Scenario Outline` is refused: the
/// suite does not use outlines, and the expanded scenarios would not be countable by a line scanner.
pub(crate) fn scan_text(file: &str, text: &str) -> Result<Vec<Found>, String> {
    let mut found = Vec::new();
    let (mut feature, mut rule, mut waiting) = (Vec::new(), Vec::new(), Vec::new());
    let mut quoted = false;
    for (index, raw) in text.lines().enumerate() {
        let number = index.saturating_add(1);
        let kind = classify(raw.trim());
        if quoted && !matches!(kind, Line::Quote) {
            continue;
        }
        match kind {
            Line::Quote => quoted = !quoted,
            Line::Tags(tags) => waiting.extend(tags),
            Line::Feature => feature = std::mem::take(&mut waiting),
            Line::Rule => rule = std::mem::take(&mut waiting),
            Line::Outline => {
                return Err(format!(
                    "{file}:{number}: a scenario outline is not supported by the suite"
                ));
            }
            Line::Scenario(name) => found.push(Found {
                file: file.to_owned(),
                line: number,
                name,
                tags: chain(&feature, &rule, &std::mem::take(&mut waiting)),
            }),
            Line::Other if !waiting.is_empty() => {
                return Err(format!(
                    "{file}:{number}: a tag line is not followed by a Feature, Rule or Scenario"
                ));
            }
            Line::Ignored | Line::Other => {}
        }
    }
    Ok(found)
}

/// The feature files of a directory in the order the runner takes them (path order).
pub(crate) fn feature_files(dir: &Path) -> Result<Vec<PathBuf>, String> {
    let mut files: Vec<PathBuf> = fs::read_dir(dir)
        .map_err(|error| format!("{}: {error}", dir.display()))?
        .filter_map(Result::ok)
        .map(|entry| entry.path())
        .filter(|path| {
            path.extension()
                .is_some_and(|extension| extension == "feature")
        })
        .collect();
    files.sort();
    Ok(files)
}

/// Every scenario of the feature files of `dir`, file by file in run order.
pub(crate) fn scan(dir: &Path) -> Result<Vec<Found>, String> {
    let mut all = Vec::new();
    for path in feature_files(dir)? {
        let name = path
            .file_name()
            .map_or_else(String::new, |name| name.to_string_lossy().into_owned());
        let text = fs::read_to_string(&path).map_err(|error| format!("{name}: {error}"))?;
        all.extend(scan_text(&name, &text)?);
    }
    Ok(all)
}

/// What a scenario that the run did not start is: pending on a dependency, or filtered out (story 3.3b renders it).
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum NotStarted {
    Pending { dependencies: Vec<String> },
    Filtered,
}

/// Classifies the scenarios that the filter drops, in run order. A scenario that is not listed was started.
pub(crate) fn not_started(
    scenarios: &[Found],
    register: &Register,
    expression: Option<&TagOperation>,
) -> Vec<(Found, NotStarted)> {
    scenarios
        .iter()
        .filter(|found| !runs(&found.tags, expression))
        .map(|found| {
            let status = if found.tags.iter().any(|tag| tag == PENDING) {
                NotStarted::Pending {
                    dependencies: register
                        .dependencies_of(&found.tags)
                        .iter()
                        .map(|(id, _)| (*id).to_owned())
                        .collect(),
                }
            } else {
                NotStarted::Filtered
            };
            (found.clone(), status)
        })
        .collect()
}

/// The harness check of the tags: the register is valid, every `dep_` tag is in it, a `@pending` scenario has a
/// `dep_` tag, every scenario carries `@S<n>` and `@org`, and only the last feature is `@destructive`.
pub(crate) fn check(register: &Register, scenarios: &[Found]) -> Vec<String> {
    let mut problems = Vec::new();
    for found in scenarios {
        let at = format!("{}:{} ({})", found.file, found.line, found.name);
        for tag in found.tags.iter().filter(|tag| tag.starts_with("dep_")) {
            if register.by_tag(tag).is_none() {
                problems.push(format!("{at}: @{tag} is not an id of pending.toml"));
            }
        }
        let pending = found.tags.iter().any(|tag| tag == PENDING);
        if pending && register.dependencies_of(&found.tags).is_empty() {
            problems.push(format!("{at}: @pending without a @dep_<id> tag"));
        }
        if !found.tags.iter().any(|tag| tag == "org") {
            problems.push(format!("{at}: no @org tag"));
        }
        if !found.tags.iter().any(|tag| is_scenario_tag(tag)) {
            problems.push(format!("{at}: no @S<n> tag"));
        }
    }
    problems
}

/// The feature order: a two-digit prefix on every file, and the `@destructive` feature (if there is one) last.
pub(crate) fn check_order(dir: &Path) -> Result<Vec<String>, String> {
    let files = feature_files(dir)?;
    let mut problems = Vec::new();
    let mut destructive = Vec::new();
    for (position, path) in files.iter().enumerate() {
        let name = path
            .file_name()
            .map_or_else(String::new, |name| name.to_string_lossy().into_owned());
        let prefixed = name.as_bytes().get(..3).is_some_and(|head| {
            head[0].is_ascii_digit() && head[1].is_ascii_digit() && head[2] == b'_'
        });
        if !prefixed {
            problems.push(format!(
                "{name}: a feature file starts with a two-digit order prefix and `_`"
            ));
        }
        let text = fs::read_to_string(path).map_err(|error| format!("{name}: {error}"))?;
        if scan_text(&name, &text)?
            .iter()
            .any(|found| found.tags.iter().any(|tag| tag == DESTRUCTIVE))
        {
            destructive.push((position, name));
        }
    }
    let last = files.len().saturating_sub(1);
    for (position, name) in &destructive {
        if *position != last || destructive.len() > 1 {
            problems.push(format!(
                "{name}: a @destructive feature runs last, and only one does"
            ));
        }
    }
    Ok(problems)
}

/// The whole check of a directory of features against the register of the repository (the runner runs it first).
pub(crate) fn check_directory(org: &Path) -> Result<(), Vec<String>> {
    let register = Register::standard()?;
    let features = org.join("features");
    let scenarios = scan(&features).map_err(|error| vec![error])?;
    let mut problems = check(&register, &scenarios);
    problems.extend(check_order(&features).map_err(|error| vec![error])?);
    if problems.is_empty() {
        Ok(())
    } else {
        Err(problems)
    }
}
