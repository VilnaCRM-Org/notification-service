//! The stack driver: compose commands, health waits and the pause of a service (story 3.1).
//!
//! Every command runs `docker compose -p <project> -f <file>...` in the directory of the compose files and ends
//! within a time limit. A failure names the component that the report blames (D15) and the command with its exit
//! status.

use std::fmt;
use std::path::{Path, PathBuf};
use std::process::Stdio;
use std::sync::mpsc::{Receiver, channel};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use serde_json::Value;
use tokio::io::{AsyncBufReadExt as _, AsyncReadExt as _, BufReader};
use tokio::process::Command;

/// The compose files of the project, in the order of the command line.
pub(crate) const FILES: [&str; 4] = [
    "compose.base.yml",
    "compose.kafka.yml",
    "compose.service.yml",
    "compose.iam.yml",
];

/// The file of the profile of the real producers.
const REAL_PRODUCERS: &str = "compose.real-producers.yml";

/// How long one compose command may take.
const COMMAND_LIMIT: Duration = Duration::from_secs(120);
/// How long a command of the blocking paths (the drop guard, the inspection of a network) may take: they run where no
/// runtime time is available, so a hung `docker` would otherwise block them until the limit of the job.
pub(crate) const BLOCKING_LIMIT: Duration = Duration::from_secs(30);
/// How often a blocking command is looked at.
const BLOCKING_POLL: Duration = Duration::from_millis(20);

/// How long the output of a command that was killed is waited for: a child of the command (the compose plugin of
/// `docker`) may hold the pipes after the command is gone, and the reader would not end.
const DRAIN_LIMIT: Duration = Duration::from_secs(2);

/// Reads `pipe` to its end on a thread of its own; the bytes arrive on the channel.
fn drain<R: std::io::Read + Send + 'static>(pipe: Option<R>) -> Receiver<Vec<u8>> {
    let (sender, receiver) = channel();
    std::thread::spawn(move || {
        let mut bytes = Vec::new();
        if let Some(mut pipe) = pipe {
            drop(pipe.read_to_end(&mut bytes));
        }
        drop(sender.send(bytes));
    });
    receiver
}

/// Runs `command` and returns its output, or `None` after killing it when it has not ended within `limit`. It needs no
/// runtime: the output is read on two threads so that a full pipe cannot stop the command, and the end is looked for
/// every [`BLOCKING_POLL`].
pub(crate) fn output_within(
    command: &mut std::process::Command,
    limit: Duration,
) -> std::io::Result<Option<std::process::Output>> {
    let mut child = command
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()?;
    let stdout = drain(child.stdout.take());
    let stderr = drain(child.stderr.take());
    let polls = limit
        .as_millis()
        .checked_div(BLOCKING_POLL.as_millis())
        .unwrap_or(0);
    let mut status = None;
    for _poll in 0..=polls {
        if let Some(done) = child.try_wait()? {
            status = Some(done);
            break;
        }
        std::thread::sleep(BLOCKING_POLL);
    }
    if status.is_none() {
        drop(child.kill());
        drop(child.wait());
    }
    // A command that ended has closed its pipes; one that was killed may not have (see DRAIN_LIMIT), and its output
    // is then lost rather than waited for.
    let out = stdout.recv_timeout(DRAIN_LIMIT).unwrap_or_default();
    let err = stderr.recv_timeout(DRAIN_LIMIT).unwrap_or_default();
    Ok(status.map(|status| std::process::Output {
        status,
        stdout: out,
        stderr: err,
    }))
}

/// The one-shot jobs of the project: the only services that are ready by having exited 0 (`is_job` of
/// `scripts/e2e-org.sh`). A long-running service that exited 0 has stopped.
pub(crate) fn is_job(service: &str) -> bool {
    matches!(
        service,
        "kafka-tls-setup" | "kafka-init" | "iam-migrate" | "iam-endpoints"
    )
}

/// The component that a compose service belongs to (D15).
pub(crate) fn component_of(service: &str) -> &'static str {
    match service {
        "kafka-tls" | "kafka-tls-setup" | "kafka-init" => "kafka",
        "notification-service" => "notification-service",
        "iam-gateway" => "gateway",
        "iam-control" | "iam-migrate" | "iam-endpoints" | "database" | "iam-valkey" | "loki" => {
            "iam"
        }
        name if name.starts_with("valkey-") => "valkey",
        _ => "harness",
    }
}

/// A command that failed or a service that did not come up.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct StackError {
    /// The component that failed.
    pub(crate) component: &'static str,
    /// The command, or what was waited for.
    pub(crate) command: String,
    /// The exit status, when the command ran to its end.
    pub(crate) status: Option<i32>,
    /// The standard error of the command, or the last status of the service.
    pub(crate) detail: String,
}

impl fmt::Display for StackError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(formatter, "{}: `{}`", self.component, self.command)?;
        match self.status {
            Some(status) => write!(formatter, " exited with status {status}")?,
            None => write!(formatter, " failed")?,
        }
        write!(formatter, ": {}", self.detail.trim())
    }
}

impl std::error::Error for StackError {}

/// The state of one service as `docker compose ps` reports it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct ServiceState {
    /// The compose service.
    pub(crate) service: String,
    /// `running`, `exited`, `restarting`, `paused`, ...
    pub(crate) state: String,
    /// `healthy`, `unhealthy`, `starting` or empty without a health check.
    pub(crate) health: String,
    /// The exit code of an exited container.
    pub(crate) exit_code: i64,
}

impl ServiceState {
    /// Whether the service is up (healthy or without a check) or a one-shot job that ended well.
    pub(crate) fn is_ready(&self) -> bool {
        match self.state.as_str() {
            "running" => self.health.is_empty() || self.health == "healthy",
            "exited" => self.exit_code == 0 && is_job(&self.service),
            _ => false,
        }
    }

    fn describe(&self) -> String {
        format!(
            "{} is {} ({})",
            self.service,
            self.state,
            if self.health.is_empty() {
                "no health check"
            } else {
                &self.health
            }
        )
    }
}

/// Reads the output of `docker compose ps --all --format json`: one JSON object per line, or one array.
pub(crate) fn parse_ps(text: &str) -> Result<Vec<ServiceState>, String> {
    let trimmed = text.trim();
    let objects: Vec<Value> = if trimmed.starts_with('[') {
        serde_json::from_str(trimmed).map_err(|error| error.to_string())?
    } else {
        trimmed
            .lines()
            .filter(|line| !line.trim().is_empty())
            .map(|line| serde_json::from_str(line).map_err(|error| error.to_string()))
            .collect::<Result<_, _>>()?
    };
    objects
        .iter()
        .map(|object| {
            let text = |key: &str| object.get(key).and_then(Value::as_str).map(str::to_owned);
            Ok(ServiceState {
                service: text("Service").ok_or("an entry has no `Service`")?,
                state: text("State").ok_or("an entry has no `State`")?,
                health: text("Health").unwrap_or_default(),
                exit_code: object.get("ExitCode").and_then(Value::as_i64).unwrap_or(0),
            })
        })
        .collect()
}

/// What `docker inspect` says of the gateway container: its state and the times of its last start and last end.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct GatewayState {
    /// `State.Status` (`running`, `exited`, `dead`, `restarting`, `paused`...).
    pub(crate) status: String,
    /// `State.StartedAt`, when it is a time.
    pub(crate) started_at: Option<jiff::Timestamp>,
    /// `State.FinishedAt`, when it is a time (a container that never ended has year 1).
    pub(crate) finished_at: Option<jiff::Timestamp>,
}

/// Reads the `State` object of `docker inspect --format '{{json .State}}'`.
pub(crate) fn parse_gateway_state(text: &str) -> Result<GatewayState, String> {
    let state: Value = serde_json::from_str(text.trim()).map_err(|error| error.to_string())?;
    let time = |key: &str| {
        state
            .get(key)
            .and_then(Value::as_str)
            .and_then(|text| text.parse::<jiff::Timestamp>().ok())
    };
    Ok(GatewayState {
        status: state
            .get("Status")
            .and_then(Value::as_str)
            .ok_or("the state has no `Status`")?
            .to_owned(),
        started_at: time("StartedAt"),
        finished_at: time("FinishedAt"),
    })
}

/// One stop (`die`) or start of the gateway container, from `docker events`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct GatewayEvent {
    /// `true` for a start, `false` for a stop (`die`).
    pub(crate) started: bool,
    /// When Docker recorded it.
    pub(crate) at: jiff::Timestamp,
}

/// Reads the lines of `docker events --format '{{json .}}'`: the `die` and `start` of a container, in time order. A
/// line that is no such event is left out; a line that is not JSON is an error.
pub(crate) fn parse_gateway_events(text: &str) -> Result<Vec<GatewayEvent>, String> {
    let mut events = Vec::new();
    for line in text.lines().map(str::trim).filter(|line| !line.is_empty()) {
        let event: Value = serde_json::from_str(line).map_err(|error| error.to_string())?;
        let action = event
            .get("Action")
            .or_else(|| event.get("status"))
            .and_then(Value::as_str)
            .unwrap_or_default();
        let started = match action {
            "start" => true,
            "die" => false,
            _ => continue,
        };
        let at = event
            .get("timeNano")
            .and_then(Value::as_i64)
            .and_then(|nanos| jiff::Timestamp::from_nanosecond(i128::from(nanos)).ok())
            .or_else(|| {
                event
                    .get("time")
                    .and_then(Value::as_i64)
                    .and_then(|seconds| jiff::Timestamp::from_second(seconds).ok())
            })
            .ok_or("an event has no time")?;
        events.push(GatewayEvent { started, at });
    }
    events.sort_by_key(|event| event.at);
    Ok(events)
}

/// How long a new subscription is watched for an end at once.
const WATCH_START_CHECK: Duration = Duration::from_millis(300);
/// How long the end of the stream of a stopped subscription is waited for.
const WATCH_DRAIN_LIMIT: Duration = Duration::from_secs(5);

/// Adds the event of one line of the stream of `docker events` to `events`. A line that is no `die` or `start`, or is
/// not JSON (a daemon message, a cut line), adds nothing.
pub(crate) fn collect_gateway_event(events: &Mutex<Vec<GatewayEvent>>, line: &str) {
    if let Ok(found) = parse_gateway_events(line)
        && let Ok(mut all) = events.lock()
    {
        all.extend(found);
        all.sort_by_key(|event| event.at);
    }
}

/// The child process of a subscription.
type WatchChild = Arc<Mutex<Option<tokio::process::Child>>>;

/// Kills the process of a subscription (at once, with no wait: it may run where no runtime is left).
fn kill_watch(child: &WatchChild) {
    if let Ok(mut guard) = child.lock()
        && let Some(process) = guard.as_mut()
    {
        drop(process.start_kill());
    }
}

/// The shell that runs `docker events` for a subscription: it ends the command when its standard input closes, which
/// happens when the runner ends for any reason (a signal or a kill included), so that no `docker events` outlives it.
const WATCH_SHELL: &str = r#"exec 3<&0; "$@" 3<&- & watched=$!; { cat <&3 >/dev/null; kill "$watched" 2>/dev/null; } & wait "$watched""#;

/// A live subscription to the stops and starts of the gateway container (`docker events` with no end). The daemon
/// keeps only its last 256 events for all containers, so a replay at report time loses the first outage of a busy
/// daemon (B31); the subscription keeps every event from the moment it starts.
#[derive(Debug)]
pub(crate) struct GatewayWatch {
    child: WatchChild,
    /// The standard input of the shell: it closes when the runner ends, and the shell then ends the command.
    held: Option<tokio::process::ChildStdin>,
    events: Arc<Mutex<Vec<GatewayEvent>>>,
    reader: tokio::task::JoinHandle<()>,
    errors: tokio::task::JoinHandle<()>,
}

impl GatewayWatch {
    /// Ends the subscription and returns every event that it collected, in time order.
    pub(crate) async fn stop(mut self) -> Vec<GatewayEvent> {
        // The shell ends `docker events` when its input closes; the shell itself is killed here.
        drop(self.held.take());
        kill_watch(&self.child);
        let waited = self.child.lock().ok().and_then(|mut guard| guard.take());
        if let Some(mut process) = waited {
            drop(tokio::time::timeout(WATCH_DRAIN_LIMIT, process.wait()).await);
        }
        drop(tokio::time::timeout(WATCH_DRAIN_LIMIT, &mut self.reader).await);
        self.errors.abort();
        self.events.lock().map_or_default(|events| events.clone())
    }
}

impl Drop for GatewayWatch {
    fn drop(&mut self) {
        kill_watch(&self.child);
        self.reader.abort();
        self.errors.abort();
    }
}

/// A compose project that the harness drives.
#[derive(Debug, Clone)]
pub(crate) struct Stack {
    docker: PathBuf,
    project: String,
    directory: PathBuf,
    environment: Vec<(String, String)>,
    blocking_limit: Duration,
    real_producers: bool,
}

impl Stack {
    /// The project `project` of the compose files in `directory`, driven with the command `docker`; `environment`
    /// holds the variables that the files need (`ORG_E2E_RUN_DIR` and the others).
    pub(crate) fn new(
        docker: &Path,
        project: &str,
        directory: &Path,
        environment: Vec<(String, String)>,
    ) -> Self {
        Self {
            docker: docker.to_path_buf(),
            project: project.to_owned(),
            directory: directory.to_path_buf(),
            environment,
            blocking_limit: BLOCKING_LIMIT,
            real_producers: false,
        }
    }

    /// The same project with the file and the profile of the real producers (`ORG_E2E_REAL_PRODUCERS=1`), as
    /// `scripts/e2e-org.sh` starts it, so that the services of the profile can be named.
    pub(crate) const fn with_real_producers(mut self, enabled: bool) -> Self {
        self.real_producers = enabled;
        self
    }

    /// The same project with another limit for the commands of the blocking paths.
    pub(crate) const fn with_blocking_limit(mut self, limit: Duration) -> Self {
        self.blocking_limit = limit;
        self
    }

    fn arguments(&self, tail: &[&str]) -> Vec<String> {
        let mut arguments = vec!["compose".to_owned(), "-p".to_owned(), self.project.clone()];
        for file in FILES {
            arguments.push("-f".to_owned());
            arguments.push(file.to_owned());
        }
        if self.real_producers {
            arguments
                .extend(["-f", REAL_PRODUCERS, "--profile", "real-producers"].map(str::to_owned));
        }
        arguments.extend(tail.iter().map(|word| (*word).to_owned()));
        arguments
    }

    /// Runs one compose command; `component` is the one that a failure blames.
    async fn compose(&self, tail: &[&str], component: &'static str) -> Result<String, StackError> {
        self.exec(self.arguments(tail), component).await
    }

    /// Runs `docker` with `arguments` in the directory of the compose files.
    async fn exec(
        &self,
        arguments: Vec<String>,
        component: &'static str,
    ) -> Result<String, StackError> {
        let command = format!("docker {}", arguments.join(" "));
        let failure = |status: Option<i32>, detail: String| StackError {
            component,
            command: command.clone(),
            status,
            detail,
        };
        let mut process = Command::new(&self.docker);
        process
            .args(&arguments)
            .current_dir(&self.directory)
            .envs(self.environment.iter().map(|(key, value)| (key, value)))
            .stdin(Stdio::null())
            .kill_on_drop(true);
        let output = tokio::time::timeout(COMMAND_LIMIT, process.output())
            .await
            .map_err(|_elapsed| failure(None, format!("no end within {COMMAND_LIMIT:?}")))?
            .map_err(|error| failure(None, format!("could not start: {error}")))?;
        if output.status.success() {
            Ok(String::from_utf8_lossy(&output.stdout).into_owned())
        } else {
            Err(failure(
                output.status.code(),
                String::from_utf8_lossy(&output.stderr).into_owned(),
            ))
        }
    }

    /// Pauses a service (scenario 7 pauses the broker).
    pub(crate) async fn pause(&self, service: &str) -> Result<(), StackError> {
        self.compose(&["pause", service], component_of(service))
            .await
            .map(drop)
    }

    /// Unpauses a service.
    pub(crate) async fn unpause(&self, service: &str) -> Result<(), StackError> {
        self.compose(&["unpause", service], component_of(service))
            .await
            .map(drop)
    }

    /// Unpauses `service` and waits until it is ready, for a drop guard: no runtime is needed, so it also runs while a
    /// panic unwinds. A service that is not paused is not an error (the unpause says so and the health is read
    /// anyway); `attempts` looks, `interval` apart, are made at the state of the service.
    pub(crate) fn recover_blocking(
        &self,
        service: &str,
        attempts: u32,
        interval: Duration,
    ) -> Result<(), StackError> {
        // A service that is not paused answers an error here, and the health below decides.
        drop(self.compose_blocking(&["unpause", service], component_of(service)));
        let mut last = format!("{service} was not looked at");
        for _attempt in 0..attempts {
            match self
                .ps_blocking()
                .map(|states| states.into_iter().find(|state| state.service == service))
            {
                Ok(Some(state)) if state.is_ready() => return Ok(()),
                Ok(Some(state)) => last = state.describe(),
                Ok(None) => last = format!("{service} is not in the project"),
                Err(error) => last = error.to_string(),
            }
            std::thread::sleep(interval);
        }
        Err(StackError {
            component: component_of(service),
            command: format!("wait for {service} after an unpause"),
            status: None,
            detail: last,
        })
    }

    fn ps_blocking(&self) -> Result<Vec<ServiceState>, StackError> {
        let text = self.compose_blocking(&["ps", "--all", "--format", "json"], "harness")?;
        parse_ps(&text).map_err(|reason| StackError {
            component: "harness",
            command: "docker compose ps".to_owned(),
            status: Some(0),
            detail: format!("the output is not JSON: {reason}"),
        })
    }

    fn compose_blocking(
        &self,
        tail: &[&str],
        component: &'static str,
    ) -> Result<String, StackError> {
        let arguments = self.arguments(tail);
        let command = format!("docker {}", arguments.join(" "));
        let mut process = std::process::Command::new(&self.docker);
        process
            .args(&arguments)
            .current_dir(&self.directory)
            .envs(self.environment.iter().map(|(key, value)| (key, value)));
        let output = output_within(&mut process, self.blocking_limit)
            .map_err(|error| StackError {
                component,
                command: command.clone(),
                status: None,
                detail: format!("could not start: {error}"),
            })?
            .ok_or_else(|| StackError {
                component,
                command: command.clone(),
                status: None,
                detail: format!("no end within {:?}; it was killed", self.blocking_limit),
            })?;
        if output.status.success() {
            Ok(String::from_utf8_lossy(&output.stdout).into_owned())
        } else {
            Err(StackError {
                component,
                command,
                status: output.status.code(),
                detail: String::from_utf8_lossy(&output.stderr).into_owned(),
            })
        }
    }

    /// The state of every service of the project, stopped ones included.
    pub(crate) async fn states(&self) -> Result<Vec<ServiceState>, StackError> {
        let text = self
            .compose(&["ps", "--all", "--format", "json"], "harness")
            .await?;
        parse_ps(&text).map_err(|reason| StackError {
            component: "harness",
            command: "docker compose ps".to_owned(),
            status: Some(0),
            detail: format!("the output is not JSON: {reason}"),
        })
    }

    /// The state of the gateway container as `docker inspect` reports it, or `None` when the project has no container
    /// of the gateway.
    pub(crate) async fn gateway_state(&self) -> Result<Option<GatewayState>, StackError> {
        let listed = self
            .compose(&["ps", "--all", "--quiet", "iam-gateway"], "harness")
            .await?;
        let Some(id) = listed.lines().map(str::trim).find(|line| !line.is_empty()) else {
            return Ok(None);
        };
        let text = self
            .exec(
                vec![
                    "inspect".to_owned(),
                    "--format".to_owned(),
                    "{{json .State}}".to_owned(),
                    id.to_owned(),
                ],
                "harness",
            )
            .await?;
        parse_gateway_state(&text)
            .map(Some)
            .map_err(|reason| StackError {
                component: "harness",
                command: "docker inspect".to_owned(),
                status: Some(0),
                detail: format!("the output is not a state: {reason}"),
            })
    }

    /// Every stop and start of the gateway container between `since` and `until` (`docker events`, so that a gateway
    /// that was restarted twice shows both outages, B27r2), or `None` when the project has no container of the
    /// gateway.
    pub(crate) async fn gateway_events(
        &self,
        since: jiff::Timestamp,
        until: jiff::Timestamp,
    ) -> Result<Option<Vec<GatewayEvent>>, StackError> {
        let listed = self
            .compose(&["ps", "--all", "--quiet", "iam-gateway"], "harness")
            .await?;
        let Some(id) = listed.lines().map(str::trim).find(|line| !line.is_empty()) else {
            return Ok(None);
        };
        let text = self
            .exec(
                vec![
                    "events".to_owned(),
                    "--since".to_owned(),
                    since.to_string(),
                    "--until".to_owned(),
                    until.to_string(),
                    "--filter".to_owned(),
                    format!("container={id}"),
                    "--filter".to_owned(),
                    "event=die".to_owned(),
                    "--filter".to_owned(),
                    "event=start".to_owned(),
                    "--format".to_owned(),
                    "{{json .}}".to_owned(),
                ],
                "harness",
            )
            .await?;
        parse_gateway_events(&text)
            .map(Some)
            .map_err(|reason| StackError {
                component: "harness",
                command: "docker events".to_owned(),
                status: Some(0),
                detail: format!("the output is not events: {reason}"),
            })
    }

    /// Subscribes to the stops and starts of the gateway container from now on (`docker events` with no end, killed
    /// with the handle). `Ok(None)` when the project has no container of the gateway; an error when the subscription
    /// cannot start, so that the caller falls back to the replay.
    pub(crate) async fn watch_gateway(&self) -> Result<Option<GatewayWatch>, StackError> {
        let listed = self
            .compose(&["ps", "--all", "--quiet", "iam-gateway"], "harness")
            .await?;
        let Some(id) = listed.lines().map(str::trim).find(|line| !line.is_empty()) else {
            return Ok(None);
        };
        let arguments = [
            "events",
            "--filter",
            &format!("container={id}"),
            "--filter",
            "event=die",
            "--filter",
            "event=start",
            "--format",
            "{{json .}}",
        ];
        let command = format!("docker {}", arguments.join(" "));
        let failure = |detail: String| StackError {
            component: "harness",
            command: command.clone(),
            status: None,
            detail,
        };
        let mut process = Command::new("sh");
        process
            .args(["-c", WATCH_SHELL, "docker-events"])
            .arg(&self.docker)
            .args(arguments)
            .current_dir(&self.directory)
            .envs(self.environment.iter().map(|(key, value)| (key, value)))
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .kill_on_drop(true);
        let mut child = process
            .spawn()
            .map_err(|error| failure(format!("could not start: {error}")))?;
        // `wait` closes the standard input of the child, which would end the command: the pipe stays open here.
        let held = child.stdin.take();
        let (Some(stdout), Some(mut stderr)) = (child.stdout.take(), child.stderr.take()) else {
            drop(child.start_kill());
            return Err(failure("no pipe to read".to_owned()));
        };
        // A command that ends at once with a failure (no daemon, a refused filter) is no subscription: the caller
        // falls back to the replay.
        if let Ok(Ok(status)) = tokio::time::timeout(WATCH_START_CHECK, child.wait()).await
            && !status.success()
        {
            // The shell keeps the pipe open until its input closes, so only what was written is read.
            let mut buffer = [0_u8; 2048];
            let read = tokio::time::timeout(WATCH_START_CHECK, stderr.read(&mut buffer))
                .await
                .ok()
                .and_then(Result::ok)
                .unwrap_or(0);
            let detail = String::from_utf8_lossy(&buffer[..read]).into_owned();
            return Err(StackError {
                component: "harness",
                command: command.clone(),
                status: status.code(),
                detail,
            });
        }
        let events = Arc::new(Mutex::new(Vec::new()));
        let sink = Arc::clone(&events);
        let reader = tokio::spawn(async move {
            let mut lines = BufReader::new(stdout).lines();
            while let Ok(Some(line)) = lines.next_line().await {
                collect_gateway_event(&sink, &line);
            }
        });
        // The pipe of the errors is read so that it never fills and stops the command.
        let errors = tokio::spawn(async move {
            let mut pipe = BufReader::new(stderr);
            let mut buffer = [0_u8; 1024];
            while matches!(pipe.read(&mut buffer).await, Ok(read) if read > 0) {}
        });
        Ok(Some(GatewayWatch {
            child: Arc::new(Mutex::new(Some(child))),
            held,
            events,
            reader,
            errors,
        }))
    }

    /// The last `lines` lines of the log of a service.
    pub(crate) async fn logs(&self, service: &str, lines: usize) -> Result<String, StackError> {
        let tail = lines.to_string();
        self.compose(
            &["logs", "--no-color", "--tail", &tail, service],
            component_of(service),
        )
        .await
    }
}
