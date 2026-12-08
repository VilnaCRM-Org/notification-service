//! The stack driver: compose commands, health waits and the pause of a service (story 3.1).
//!
//! Every command runs `docker compose -p <project> -f <file>...` in the directory of the compose files and ends
//! within a time limit. A failure names the component that the report blames (D15) and the command with its exit
//! status.

use std::fmt;
use std::path::{Path, PathBuf};
use std::process::Stdio;
use std::time::Duration;

use serde_json::Value;
use tokio::process::Command;
use tokio::time::Instant;

/// The compose files of the project, in the order of the command line.
pub(crate) const FILES: [&str; 4] = [
    "compose.base.yml",
    "compose.kafka.yml",
    "compose.service.yml",
    "compose.iam.yml",
];

/// How long one compose command may take.
const COMMAND_LIMIT: Duration = Duration::from_secs(120);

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
            "exited" => self.exit_code == 0,
            _ => false,
        }
    }

    /// Whether the service can no longer become ready: a job that failed or a dead container.
    pub(crate) fn is_failed(&self) -> bool {
        (self.state == "exited" && self.exit_code != 0) || self.state == "dead"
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

/// A compose project that the harness drives.
#[derive(Debug, Clone)]
pub(crate) struct Stack {
    docker: PathBuf,
    project: String,
    directory: PathBuf,
    environment: Vec<(String, String)>,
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
        }
    }

    fn arguments(&self, tail: &[&str]) -> Vec<String> {
        let mut arguments = vec!["compose".to_owned(), "-p".to_owned(), self.project.clone()];
        for file in FILES {
            arguments.push("-f".to_owned());
            arguments.push(file.to_owned());
        }
        arguments.extend(tail.iter().map(|word| (*word).to_owned()));
        arguments
    }

    /// Runs one compose command; `component` is the one that a failure blames.
    async fn compose(&self, tail: &[&str], component: &'static str) -> Result<String, StackError> {
        let arguments = self.arguments(tail);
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

    /// The state of every container of the project, ended ones included.
    pub(crate) async fn ps(&self) -> Result<Vec<ServiceState>, StackError> {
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

    /// Waits until every service is ready, or fails at `deadline` with the component of the first service that is
    /// not, or at once when a job failed.
    pub(crate) async fn wait_healthy(
        &self,
        deadline: Duration,
        interval: Duration,
    ) -> Result<(), StackError> {
        let started = Instant::now();
        loop {
            let states = self.ps().await?;
            if let Some(failed) = states.iter().find(|state| state.is_failed()) {
                return Err(waited(failed));
            }
            let waiting = states.iter().find(|state| !state.is_ready());
            match waiting {
                None if !states.is_empty() => return Ok(()),
                Some(state) if started.elapsed() >= deadline => return Err(waited(state)),
                None if started.elapsed() >= deadline => {
                    return Err(StackError {
                        component: "harness",
                        command: "wait for the services".to_owned(),
                        status: None,
                        detail: "the project has no container".to_owned(),
                    });
                }
                _ => tokio::time::sleep(interval).await,
            }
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
        let output = std::process::Command::new(&self.docker)
            .args(&arguments)
            .current_dir(&self.directory)
            .envs(self.environment.iter().map(|(key, value)| (key, value)))
            .stdin(Stdio::null())
            .output()
            .map_err(|error| StackError {
                component,
                command: command.clone(),
                status: None,
                detail: format!("could not start: {error}"),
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

fn waited(state: &ServiceState) -> StackError {
    StackError {
        component: component_of(&state.service),
        command: format!("wait for {}", state.service),
        status: None,
        detail: state.describe(),
    }
}
