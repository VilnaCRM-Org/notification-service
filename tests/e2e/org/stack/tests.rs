//! Tests of the stack driver (story 3.1) with a fake `docker` binary. Only the target `org_harness` includes this
//! file.

use std::fs;
use std::os::unix::fs::PermissionsExt as _;
use std::path::PathBuf;
use std::sync::atomic::{AtomicU32, Ordering};
use std::time::Duration;

use crate::stack::{ServiceState, Stack, component_of, parse_ps};

/// Awaits `future` within a limit, so that a test that waits for ever fails (the time rule of the repository).
async fn within<F: Future>(future: F) -> F::Output {
    tokio::time::timeout(Duration::from_secs(60), future)
        .await
        .expect("the call ends within the time limit")
}

const FAKE: &str = r#"#!/usr/bin/env bash
dir="$(dirname "$0")"
echo "$PWD | $FAKE_MARK | $*" >> "$dir/calls"
if [ -f "$dir/fail" ] && [[ "$*" == *"$(cat "$dir/fail")"* ]]; then
  echo "boom: $(cat "$dir/fail")" >&2
  exit 7
fi
case "$*" in
  *" ps "*) cat "$dir/ps.json" ;;
  *" logs "*) echo "last line" ;;
esac
exit 0
"#;

struct Fixture {
    dir: PathBuf,
}

impl Fixture {
    fn new() -> Self {
        static NEXT: AtomicU32 = AtomicU32::new(0);
        let dir = PathBuf::from(env!("CARGO_TARGET_TMPDIR")).join(format!(
            "stack-{}-{}",
            std::process::id(),
            NEXT.fetch_add(1, Ordering::Relaxed)
        ));
        drop(fs::remove_dir_all(&dir));
        fs::create_dir_all(&dir).expect("a directory");
        let docker = dir.join("docker");
        fs::write(&docker, FAKE).expect("the fake");
        fs::set_permissions(&docker, fs::Permissions::from_mode(0o755)).expect("executable");
        fs::write(dir.join("ps.json"), "").expect("ps");
        Self { dir }
    }

    fn stack(&self) -> Stack {
        Stack::new(
            &self.dir.join("docker"),
            "notification-org-e2e",
            &self.dir,
            vec![("FAKE_MARK".to_owned(), "marked".to_owned())],
        )
    }

    fn ps(&self, text: &str) {
        fs::write(self.dir.join("ps.json"), text).expect("ps");
    }

    fn fail(&self, verb: &str) {
        fs::write(self.dir.join("fail"), verb).expect("fail");
    }

    fn calls(&self) -> String {
        fs::read_to_string(self.dir.join("calls")).unwrap_or_default()
    }
}

fn line(service: &str, state: &str, health: &str, exit: i64) -> String {
    format!(r#"{{"Service":"{service}","State":"{state}","Health":"{health}","ExitCode":{exit}}}"#)
}

const QUICK: Duration = Duration::from_millis(400);
const TICK: Duration = Duration::from_millis(40);

#[test]
fn the_components_follow_the_names_of_the_services() {
    for (service, component) in [
        ("kafka-tls", "kafka"),
        ("kafka-tls-setup", "kafka"),
        ("kafka-init", "kafka"),
        ("notification-service", "notification-service"),
        ("iam-gateway", "gateway"),
        ("iam-control", "iam"),
        ("iam-migrate", "iam"),
        ("iam-endpoints", "iam"),
        ("database", "iam"),
        ("iam-valkey", "iam"),
        ("loki", "iam"),
        ("valkey-1", "valkey"),
        ("valkey-3", "valkey"),
        ("other", "harness"),
        ("valkey", "harness"),
    ] {
        assert_eq!(component_of(service), component, "{service}");
    }
}

#[test]
fn ps_is_read_as_lines_or_as_an_array_and_a_bad_entry_is_named() {
    let lines = format!(
        "{}\n\n{}\n",
        line("a", "running", "healthy", 0),
        line("b", "exited", "", 3)
    );
    let states = parse_ps(&lines).expect("lines");
    assert_eq!(states.len(), 2);
    assert_eq!((states[1].service.as_str(), states[1].exit_code), ("b", 3));
    let array = format!(
        "[{},{}]",
        line("a", "running", "", 0),
        line("b", "paused", "", 0)
    );
    assert_eq!(parse_ps(&array).expect("array").len(), 2);
    assert_eq!(parse_ps("").expect("empty"), Vec::new());
    assert!(parse_ps("not json").is_err());
    assert!(
        parse_ps("[{}]")
            .expect_err("no service")
            .contains("Service")
    );
    assert!(
        parse_ps(r#"[{"Service":"a"}]"#)
            .expect_err("no state")
            .contains("State")
    );
    let bare = parse_ps(r#"{"Service":"a","State":"running"}"#).expect("a bare entry");
    assert_eq!((bare[0].health.as_str(), bare[0].exit_code), ("", 0));
}

fn state(state: &str, health: &str, exit_code: i64) -> ServiceState {
    ServiceState {
        service: "s".to_owned(),
        state: state.to_owned(),
        health: health.to_owned(),
        exit_code,
    }
}

#[test]
fn readiness_and_failure_follow_the_state() {
    assert!(state("running", "healthy", 0).is_ready());
    assert!(state("running", "", 0).is_ready());
    assert!(!state("running", "starting", 0).is_ready());
    assert!(!state("running", "unhealthy", 0).is_ready());
    assert!(state("exited", "", 0).is_ready());
    assert!(!state("exited", "", 1).is_ready());
    assert!(!state("paused", "", 0).is_ready());
    assert!(!state("restarting", "", 0).is_ready());
    assert!(state("exited", "", 1).is_failed());
    assert!(!state("exited", "", 0).is_failed());
    assert!(state("dead", "", 0).is_failed());
    assert!(!state("running", "unhealthy", 0).is_failed());
}

#[tokio::test]
async fn wait_healthy_returns_when_every_service_is_ready() {
    let fixture = Fixture::new();
    fixture.ps(&format!(
        "{}\n{}\n",
        line("kafka-tls", "running", "healthy", 0),
        line("kafka-init", "exited", "", 0)
    ));
    fixture
        .stack()
        .wait_healthy(QUICK, TICK)
        .await
        .expect("ready");
}

#[tokio::test]
async fn wait_healthy_fails_at_the_deadline_with_the_component_and_the_last_status() {
    for (service, component) in [
        ("kafka-tls", "kafka"),
        ("notification-service", "notification-service"),
        ("iam-gateway", "gateway"),
        ("iam-control", "iam"),
        ("valkey-2", "valkey"),
    ] {
        let fixture = Fixture::new();
        fixture.ps(&format!(
            "{}\n{}\n",
            line("loki", "running", "healthy", 0),
            line(service, "running", "unhealthy", 0)
        ));
        let started = tokio::time::Instant::now();
        let error = fixture
            .stack()
            .wait_healthy(QUICK, TICK)
            .await
            .expect_err("unhealthy");
        assert!(
            started.elapsed() >= QUICK,
            "{service} waited for the deadline"
        );
        assert_eq!(error.component, component);
        assert!(
            error
                .detail
                .contains(&format!("{service} is running (unhealthy)")),
            "{error}"
        );
    }
}

#[tokio::test]
async fn wait_healthy_fails_at_once_for_a_job_that_failed() {
    let fixture = Fixture::new();
    fixture.ps(&format!("{}\n", line("kafka-init", "exited", "", 2)));
    let started = tokio::time::Instant::now();
    let error = fixture
        .stack()
        .wait_healthy(Duration::from_secs(30), TICK)
        .await
        .expect_err("failed");
    assert!(started.elapsed() < Duration::from_secs(10));
    assert_eq!(error.component, "kafka");
    assert!(error.to_string().contains("kafka-init is exited"));
}

#[tokio::test]
async fn wait_healthy_sees_a_service_that_becomes_ready_before_the_deadline() {
    let fixture = Fixture::new();
    fixture.ps(&format!(
        "{}\n",
        line("iam-control", "running", "starting", 0)
    ));
    let dir = fixture.dir.clone();
    tokio::spawn(async move {
        tokio::time::sleep(Duration::from_millis(150)).await;
        fs::write(
            dir.join("ps.json"),
            format!("{}\n", line("iam-control", "running", "healthy", 0)),
        )
        .expect("ps");
    });
    fixture
        .stack()
        .wait_healthy(Duration::from_secs(5), TICK)
        .await
        .expect("ready in time");
}

#[tokio::test]
async fn a_project_without_a_container_is_not_healthy() {
    let fixture = Fixture::new();
    let error = fixture
        .stack()
        .wait_healthy(Duration::from_millis(100), TICK)
        .await
        .expect_err("empty");
    assert_eq!(error.component, "harness");
    assert!(error.detail.contains("no container"));
}

#[tokio::test]
async fn pause_unpause_and_logs_call_compose_with_the_project_the_files_and_the_environment() {
    let fixture = Fixture::new();
    let stack = fixture.stack();
    within(stack.pause("kafka-tls")).await.expect("pause");
    within(stack.unpause("kafka-tls")).await.expect("unpause");
    let text = within(stack.logs("iam-gateway", 60)).await.expect("logs");
    assert_eq!(text.trim(), "last line");
    let calls = fixture.calls();
    let prefix = "compose -p notification-org-e2e -f compose.base.yml -f compose.kafka.yml -f compose.service.yml -f compose.iam.yml";
    for tail in [
        "pause kafka-tls",
        "unpause kafka-tls",
        "logs --no-color --tail 60 iam-gateway",
    ] {
        assert!(
            calls.contains(&format!("| marked | {prefix} {tail}")),
            "{tail}: {calls}"
        );
    }
    assert!(
        calls.contains(fixture.dir.to_str().expect("text")),
        "the commands run in the directory of the files"
    );
}

#[tokio::test]
async fn a_failed_command_names_the_component_the_command_and_its_status() {
    let fixture = Fixture::new();
    fixture.fail("pause");
    let error = within(fixture.stack().pause("kafka-tls"))
        .await
        .expect_err("fails");
    assert_eq!((error.component, error.status), ("kafka", Some(7)));
    let text = error.to_string();
    assert!(
        text.contains("docker compose -p notification-org-e2e"),
        "{text}"
    );
    assert!(
        text.contains("pause kafka-tls") && text.contains("status 7") && text.contains("boom"),
        "{text}"
    );
    fixture.fail("unpause");
    assert_eq!(
        fixture
            .stack()
            .unpause("valkey-1")
            .await
            .expect_err("fails")
            .component,
        "valkey"
    );
    fixture.fail("logs");
    assert_eq!(
        fixture
            .stack()
            .logs("iam-control", 5)
            .await
            .expect_err("fails")
            .component,
        "iam"
    );
}

#[tokio::test]
async fn a_docker_that_cannot_start_is_a_failure_without_a_status() {
    let fixture = Fixture::new();
    let stack = Stack::new(&fixture.dir.join("missing"), "p", &fixture.dir, Vec::new());
    let error = within(stack.pause("kafka-tls")).await.expect_err("fails");
    assert_eq!(error.status, None);
    assert!(
        error.to_string().contains("failed") && error.detail.contains("could not start"),
        "{error}"
    );
}

#[tokio::test]
async fn output_that_is_not_json_is_a_failure_of_the_harness() {
    let fixture = Fixture::new();
    fixture.ps("garbage");
    let error = within(fixture.stack().ps()).await.expect_err("fails");
    assert_eq!(error.component, "harness");
    assert!(error.detail.contains("not JSON"));
}

#[test]
fn the_blocking_recovery_unpauses_and_returns_when_the_service_is_ready() {
    let fixture = Fixture::new();
    fixture.ps(&line("kafka-tls", "running", "healthy", 0));
    fixture
        .stack()
        .recover_blocking("kafka-tls", 3, TICK)
        .expect("ready");
    let calls = fixture.calls();
    assert!(calls.contains("unpause kafka-tls"), "{calls}");
    assert!(calls.contains("ps --all --format json"), "{calls}");
}

#[test]
fn the_blocking_recovery_reads_the_health_even_when_the_unpause_fails() {
    let fixture = Fixture::new();
    fixture.fail("unpause");
    fixture.ps(&line("kafka-tls", "running", "healthy", 0));
    assert!(
        fixture
            .stack()
            .recover_blocking("kafka-tls", 2, TICK)
            .is_ok()
    );
}

#[test]
fn the_blocking_recovery_fails_with_the_last_state_when_the_service_never_is_ready() {
    let fixture = Fixture::new();
    fixture.ps(&line("kafka-tls", "running", "starting", 0));
    let error = fixture
        .stack()
        .recover_blocking("kafka-tls", 2, TICK)
        .expect_err("not ready");
    assert_eq!(error.component, "kafka");
    assert!(error.detail.contains("starting"), "{error}");
    let missing = fixture.stack().recover_blocking("other", 1, TICK);
    assert!(
        missing
            .expect_err("absent")
            .detail
            .contains("not in the project")
    );
}

#[test]
fn the_blocking_recovery_names_a_ps_that_fails_and_a_docker_that_cannot_start() {
    let fixture = Fixture::new();
    fixture.fail(" ps ");
    let error = fixture
        .stack()
        .recover_blocking("kafka-tls", 1, TICK)
        .expect_err("ps fails");
    assert!(error.detail.contains("boom"), "{error}");
    fixture.ps("garbage");
    fs::remove_file(fixture.dir.join("fail")).expect("no failure");
    let error = fixture
        .stack()
        .recover_blocking("kafka-tls", 1, TICK)
        .expect_err("not JSON");
    assert!(error.detail.contains("not JSON"), "{error}");
    let stack = Stack::new(&fixture.dir.join("missing"), "p", &fixture.dir, Vec::new());
    let error = stack
        .recover_blocking("kafka-tls", 1, TICK)
        .expect_err("cannot start");
    assert!(error.detail.contains("could not start"), "{error}");
}
