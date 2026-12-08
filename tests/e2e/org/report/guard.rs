//! The guard of the report (story 3.3b, D11 and D27): it asks GitHub, read-only, whether the dependency of a pending
//! scenario is resolved and how far the lock is behind the `main` of each repository that it pins.
//!
//! The guard never fails a run: a question that cannot be answered (no `gh`, no token, no network, an unexpected
//! answer) becomes the warning "state unknown" or "lag unknown". It reads through `gh api`, which is REST and takes
//! its token from `GH_TOKEN` or `GITHUB_TOKEN`, so it works in the workflow with the token of the job and on a
//! developer machine with `gh auth login`. The unit tests use a fake `Gh` and a fake `gh` script; none touches the
//! network.

use std::collections::{BTreeMap, BTreeSet};
use std::path::PathBuf;
use std::process::Stdio;
use std::time::Duration;

use tokio::process::Command;

use crate::pending::{Entry, Kind, Register};

/// How long one `gh` call may take.
pub(crate) const CALL_LIMIT: Duration = Duration::from_secs(20);

/// A way to ask GitHub for one value of its REST API.
pub(crate) trait Gh: Sync {
    /// The output of `gh api <path> --jq <jq>`, or why it failed.
    fn api(&self, path: &str, jq: &str) -> impl Future<Output = Result<String, String>> + Send;
}

/// The real `gh` command.
#[derive(Debug, Clone)]
pub(crate) struct GhCli {
    program: PathBuf,
}

impl GhCli {
    /// The command `program` (`gh`, found through `PATH`).
    pub(crate) fn new(program: impl Into<PathBuf>) -> Self {
        Self {
            program: program.into(),
        }
    }
}

impl Gh for GhCli {
    async fn api(&self, path: &str, jq: &str) -> Result<String, String> {
        let mut command = Command::new(&self.program);
        command
            .args(["api", path, "--jq", jq])
            .stdin(Stdio::null())
            .kill_on_drop(true);
        let output = tokio::time::timeout(CALL_LIMIT, command.output())
            .await
            .map_err(|_elapsed| format!("no answer within {CALL_LIMIT:?}"))?
            .map_err(|error| format!("could not run {}: {error}", self.program.display()))?;
        if output.status.success() {
            Ok(String::from_utf8_lossy(&output.stdout).trim().to_owned())
        } else {
            let stderr = String::from_utf8_lossy(&output.stderr);
            Err(format!(
                "{} api {path} failed: {}",
                self.program.display(),
                stderr.lines().next().unwrap_or("no message").trim()
            ))
        }
    }
}

/// What GitHub says about a dependency.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum State {
    Open,
    Merged,
    Closed,
    /// An issue closed as `not_planned`, or a pull request closed without a merge: the work was not done, so the
    /// dependency is not resolved.
    NotPlanned,
    Unknown(String),
    /// An external item that nobody has filed: there is nothing to ask.
    NotFiled,
}

/// A source of the lock: a repository pinned at a commit.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct Source {
    pub(crate) name: String,
    /// `owner/name`.
    pub(crate) repository: String,
    pub(crate) commit: String,
}

/// The answers of the guard.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub(crate) struct Guard {
    pub(crate) states: BTreeMap<String, State>,
    pub(crate) warnings: Vec<String>,
    pub(crate) lag: Vec<String>,
}

impl Guard {
    /// Whether the dependency is resolved: `None` when the state is not known.
    pub(crate) fn resolved(&self, id: &str) -> Option<bool> {
        match self.states.get(id)? {
            State::Merged | State::Closed => Some(true),
            State::Open | State::NotPlanned => Some(false),
            State::Unknown(_) | State::NotFiled => None,
        }
    }
}

/// The REST path and the `jq` filter that answer `open`, `closed` or `merged` for an entry.
fn question(entry: &Entry) -> (String, &'static str) {
    match entry.kind {
        Kind::PullRequest => (
            format!("repos/{}/pulls/{}", entry.repository, entry.number),
            // A pull request that was closed without a merge is not a resolved dependency either.
            "if .merged then \"merged\" elif .state == \"closed\" then \"not_planned\" else .state end",
        ),
        Kind::Issue | Kind::External => (
            format!("repos/{}/issues/{}", entry.repository, entry.number),
            // An issue closed as `not_planned` is not a resolved dependency.
            "if .state == \"closed\" and .state_reason == \"not_planned\" then \"not_planned\" else .state end",
        ),
    }
}

/// The state of one entry.
pub(crate) async fn state_of(gh: &impl Gh, entry: &Entry) -> State {
    if entry.number == 0 {
        return State::NotFiled;
    }
    let (path, jq) = question(entry);
    match gh.api(&path, jq).await {
        Ok(answer) => match answer.trim() {
            "open" => State::Open,
            "merged" => State::Merged,
            "closed" => State::Closed,
            "not_planned" => State::NotPlanned,
            other => State::Unknown(format!("unexpected answer `{other}`")),
        },
        Err(reason) => State::Unknown(reason),
    }
}

fn warning_of(id: &str, entry: &Entry, state: &State) -> Option<String> {
    match state {
        State::Merged | State::Closed => Some(format!(
            "{id} ({}#{}) is {}: dependency resolved, remove the tag {}",
            entry.repository,
            entry.number,
            if *state == State::Merged {
                "merged"
            } else {
                "closed"
            },
            entry.flip
        )),
        State::NotPlanned => Some(format!(
            "{id} ({}#{}) was closed as not planned: the dependency is not resolved and the tag stays; decide whether the scenario still has a future",
            entry.repository, entry.number
        )),
        State::Unknown(reason) => Some(format!(
            "{id} ({}#{}): state unknown ({reason})",
            entry.repository, entry.number
        )),
        State::Open | State::NotFiled => None,
    }
}

/// The `owner/name` of a Git URL such as `https://github.com/Owner/name.git`.
pub(crate) fn repository_of(url: &str) -> Option<String> {
    let rest = url.split("github.com").nth(1)?;
    let path = rest
        .trim_start_matches([':', '/'])
        .trim_end_matches('/')
        .trim_end_matches(".git");
    let mut parts = path.split('/');
    let (owner, name) = (parts.next()?, parts.next()?);
    (!owner.is_empty() && !name.is_empty() && parts.next().is_none())
        .then(|| format!("{owner}/{name}"))
}

/// One line about how far a source is behind `main`, or the warning that says why not.
async fn lag_of(gh: &impl Gh, source: &Source) -> Result<String, String> {
    let path = format!(
        "repos/{}/compare/{}...main",
        source.repository, source.commit
    );
    let answer = gh
        .api(&path, ".ahead_by")
        .await
        .map_err(|reason| format!("lag unknown for {}: {reason}", source.repository))?;
    let behind: u64 = answer.trim().parse().map_err(|_error| {
        format!(
            "lag unknown for {}: unexpected answer `{}`",
            source.repository,
            answer.trim()
        )
    })?;
    Ok(format!(
        "lock is {behind} commits behind {} main",
        source.repository
    ))
}

/// Asks about every dependency in `waiting` (the ids that a pending scenario waits on) and every source.
pub(crate) async fn run(
    gh: &impl Gh,
    register: &Register,
    waiting: &BTreeSet<String>,
    sources: &[Source],
) -> Guard {
    let mut guard = Guard::default();
    for id in waiting {
        let Some(entry) = register.get(id) else {
            continue;
        };
        let state = state_of(gh, entry).await;
        guard.warnings.extend(warning_of(id, entry, &state));
        guard.states.insert(id.clone(), state);
    }
    for source in sources {
        match lag_of(gh, source).await {
            Ok(line) => guard.lag.push(line),
            Err(warning) => guard.warnings.push(warning),
        }
    }
    guard
}
