//! Tests of the stack driver (story 3.1) with a fake `docker` binary. Only the target `org_harness` includes this
//! file.

use std::fs;
use std::os::unix::fs::PermissionsExt as _;
use std::path::PathBuf;
use std::sync::atomic::{AtomicU32, Ordering};
use std::time::Duration;

use crate::stack::{
    GatewayEvent, ServiceState, Stack, collect_gateway_event, component_of, parse_gateway_events,
    parse_gateway_state, parse_ps,
};

/// Awaits `future` within a limit, so that a test that waits for ever fails (the time rule of the repository).
async fn within<F: Future>(future: F) -> F::Output {
    tokio::time::timeout(Duration::from_secs(60), future)
        .await
        .expect("the call ends within the time limit")
}

const FAKE: &str = r#"#!/usr/bin/env bash
dir="$(dirname "$0")"
echo "$PWD | $FAKE_MARK | $*" >> "$dir/calls"
if [ -f "$dir/hang" ] && [[ "$*" == *"$(cat "$dir/hang")"* ]]; then
  exec sleep 60
fi
if [ -f "$dir/fail" ] && [[ "$*" == *"$(cat "$dir/fail")"* ]]; then
  echo "boom: $(cat "$dir/fail")" >&2
  exit 7
fi
case "$*" in
  *" ps "*) cat "$dir/ps.json" ;;
  "inspect "*) cat "$dir/inspect.json" ;;
  "events "*) cat "$dir/events.json" ;;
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

    fn inspect(&self, text: &str) {
        fs::write(self.dir.join("inspect.json"), text).expect("inspect");
    }

    fn events(&self, text: &str) {
        fs::write(self.dir.join("events.json"), text).expect("events");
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
fn readiness_follows_the_state() {
    assert!(state("running", "healthy", 0).is_ready());
    assert!(state("running", "", 0).is_ready());
    assert!(!state("running", "starting", 0).is_ready());
    assert!(!state("running", "unhealthy", 0).is_ready());
    // Only a one-shot job is ready by having exited 0; a service that exited 0 has stopped.
    let mut job = state("exited", "", 0);
    job.service = "kafka-tls-setup".to_owned();
    assert!(job.is_ready());
    assert!(!state("exited", "", 0).is_ready());
    job.exit_code = 1;
    assert!(!job.is_ready());
    assert!(!state("paused", "", 0).is_ready());
    assert!(!state("restarting", "", 0).is_ready());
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

#[test]
fn a_hung_docker_is_killed_at_the_limit_and_the_guard_goes_on_to_name_it() {
    let fixture = Fixture::new();
    fs::write(fixture.dir.join("hang"), " ps ").expect("hang");
    let stack = fixture
        .stack()
        .with_blocking_limit(Duration::from_millis(300));
    let started = tokio::time::Instant::now();
    let error = stack
        .recover_blocking("kafka-tls", 1, TICK)
        .expect_err("a ps that never ends");
    assert!(error.detail.contains("no end within 300ms"), "{error}");
    assert!(
        started.elapsed() < Duration::from_secs(20),
        "the hung command was killed, not waited for"
    );
    let calls = fixture.calls();
    assert!(
        calls.contains("unpause kafka-tls"),
        "the unpause ran first: {calls}"
    );
}

#[test]
fn the_output_of_a_command_that_ends_in_time_is_kept_whole() {
    let mut command = std::process::Command::new("bash");
    command.args(["-c", "head -c 300000 /dev/zero | tr '\\0' x; echo oops >&2"]);
    let output = crate::stack::output_within(&mut command, Duration::from_secs(20))
        .expect("started")
        .expect("ended in time");
    assert!(output.status.success());
    assert_eq!(
        output.stdout.len(),
        300_000,
        "a full pipe does not stop the command"
    );
    assert_eq!(String::from_utf8_lossy(&output.stderr), "oops\n");
    let mut slow = std::process::Command::new("sleep");
    slow.arg("30");
    assert!(
        crate::stack::output_within(&mut slow, Duration::from_millis(100))
            .expect("started")
            .is_none()
    );
}

#[test]
fn a_killed_command_whose_child_holds_the_pipes_does_not_hold_the_caller() {
    // `docker` is killed at the limit while `docker-compose`, its child, still has the pipes: the call returns anyway.
    let mut command = std::process::Command::new("bash");
    command.args(["-c", "sleep 8 & sleep 8"]);
    let began = tokio::time::Instant::now();
    let output =
        crate::stack::output_within(&mut command, Duration::from_millis(100)).expect("started");
    assert!(output.is_none());
    assert!(
        began.elapsed() < Duration::from_secs(5),
        "{:?}",
        began.elapsed()
    );
}

#[tokio::test]
async fn the_real_producers_file_and_profile_are_passed_only_when_asked() {
    let fixture = Fixture::new();
    within(fixture.stack().pause("kafka-tls"))
        .await
        .expect("pause");
    let plain = fixture.calls();
    assert!(!plain.contains("compose.real-producers.yml"), "{plain}");
    let fixture = Fixture::new();
    within(fixture.stack().with_real_producers(true).pause("kafka-tls"))
        .await
        .expect("pause");
    let calls = fixture.calls();
    assert!(
        calls.contains("-f compose.iam.yml -f compose.real-producers.yml --profile real-producers pause kafka-tls"),
        "{calls}"
    );
}

#[test]
fn the_state_of_the_gateway_is_read_from_docker_inspect_and_a_bad_answer_is_named() {
    let state = parse_gateway_state(
        r#"{"Status":"running","StartedAt":"2026-12-08T13:48:05.123456789Z","FinishedAt":"2026-12-08T13:48:04.5Z","Pid":7}"#,
    )
    .expect("a state");
    assert_eq!(state.status, "running");
    assert_eq!(
        state.started_at,
        "2026-12-08T13:48:05.123456789Z".parse().ok()
    );
    assert_eq!(state.finished_at, "2026-12-08T13:48:04.5Z".parse().ok());
    // A container that never ended has year 1 (still a time) and an unreadable time is none.
    let never = parse_gateway_state(
        r#"{"Status":"running","StartedAt":"junk","FinishedAt":"0001-01-01T00:00:00Z"}"#,
    )
    .expect("a state");
    assert_eq!(never.started_at, None);
    assert!(never.finished_at.is_some());
    assert!(parse_gateway_state(r#"{"Pid":1}"#).is_err());
    assert!(parse_gateway_state("not json").is_err());
}

#[tokio::test]
async fn the_gateway_state_is_inspected_by_container_and_a_project_without_one_has_none() {
    let fixture = Fixture::new();
    fixture.ps("abc123\n");
    fixture.inspect(r#"{"Status":"exited","StartedAt":"2026-12-08T13:00:00Z","FinishedAt":"2026-12-08T13:48:04Z"}"#);
    let state = within(fixture.stack().gateway_state())
        .await
        .expect("a state")
        .expect("a gateway");
    assert_eq!(state.status, "exited");
    let calls = fixture.calls();
    assert!(calls.contains("ps --all --quiet iam-gateway"), "{calls}");
    assert!(
        calls.contains("inspect --format {{json .State}} abc123"),
        "{calls}"
    );
    // No container: no state, and no inspect.
    fixture.ps("");
    assert_eq!(
        within(fixture.stack().gateway_state()).await.expect("ok"),
        None
    );
    fixture.inspect("not json");
    fixture.ps("abc123");
    let error = within(fixture.stack().gateway_state())
        .await
        .expect_err("bad");
    assert_eq!(error.component, "harness");
    fixture.fail("inspect");
    assert!(within(fixture.stack().gateway_state()).await.is_err());
}

#[tokio::test]
async fn the_states_of_the_project_are_read_with_the_stopped_services_and_a_bad_answer_is_the_harness()
 {
    let fixture = Fixture::new();
    fixture.ps(&format!(
        "{}\n{}",
        line("iam-gateway", "exited", "", 137),
        line("kafka-tls", "running", "healthy", 0)
    ));
    let states = within(fixture.stack().states()).await.expect("states");
    assert_eq!(states.len(), 2);
    assert!(fixture.calls().contains("ps --all --format json"));
    fixture.ps("not json");
    let error = within(fixture.stack().states()).await.expect_err("bad");
    assert_eq!(error.component, "harness");
    fixture.fail("ps");
    assert!(within(fixture.stack().states()).await.is_err());
}

#[test]
fn the_events_of_the_gateway_are_its_stops_and_starts_in_time_order() {
    let text = concat!(
        r#"{"status":"start","Type":"container","Action":"start","timeNano":1796737210000000000}"#,
        "\n\n",
        r#"{"status":"die","Type":"container","Action":"die","timeNano":1796737205000000000}"#,
        "\n",
        r#"{"Action":"kill","timeNano":1796737204000000000}"#,
        "\n",
        r#"{"status":"die","time":1796737100}"#,
    );
    let events = parse_gateway_events(text).expect("events");
    let seconds: Vec<(bool, i64)> = events
        .iter()
        .map(|event| (event.started, event.at.as_second()))
        .collect();
    assert_eq!(
        seconds,
        vec![
            (false, 1_796_737_100),
            (false, 1_796_737_205),
            (true, 1_796_737_210)
        ]
    );
    assert_eq!(
        parse_gateway_events("").expect("none"),
        Vec::<GatewayEvent>::new()
    );
    assert!(parse_gateway_events("not json").is_err());
    assert!(parse_gateway_events(r#"{"Action":"die"}"#).is_err());
}

#[tokio::test]
async fn the_events_of_the_gateway_are_asked_by_container_and_bounded_in_time() {
    let fixture = Fixture::new();
    fixture.ps("abc123\n");
    fixture.events(r#"{"Action":"die","timeNano":1796737205000000000}"#);
    let since = "2026-12-08T13:40:00Z".parse().expect("a time");
    let until = "2026-12-08T13:50:00Z".parse().expect("a time");
    let events = within(fixture.stack().gateway_events(since, until))
        .await
        .expect("events")
        .expect("a gateway");
    assert_eq!(events.len(), 1);
    let calls = fixture.calls();
    assert!(
        calls.contains(
            "events --since 2026-12-08T13:40:00Z --until 2026-12-08T13:50:00Z --filter container=abc123 --filter event=die --filter event=start --format {{json .}}"
        ),
        "{calls}"
    );
    fixture.ps("");
    assert_eq!(
        within(fixture.stack().gateway_events(since, until))
            .await
            .expect("ok"),
        None
    );
    fixture.ps("abc123");
    fixture.events("not json");
    let error = within(fixture.stack().gateway_events(since, until))
        .await
        .expect_err("bad");
    assert_eq!(error.component, "harness");
    fixture.fail("events");
    assert!(
        within(fixture.stack().gateway_events(since, until))
            .await
            .is_err()
    );
}

#[test]
fn the_collector_adds_the_events_of_the_streamed_lines_and_skips_the_others() {
    let events = std::sync::Mutex::new(Vec::new());
    for line in [
        r#"{"Action":"die","timeNano":1796737205000000000}"#,
        "",
        "Error response from daemon",
        r#"{"Action":"exec_start","timeNano":1796737206000000000}"#,
        r#"{"Action":"start","timeNano":1796737204000000000}"#,
    ] {
        collect_gateway_event(&events, line);
    }
    let seconds: Vec<(bool, i64)> = events
        .lock()
        .expect("lock")
        .iter()
        .map(|event| (event.started, event.at.as_second()))
        .collect();
    assert_eq!(seconds, vec![(true, 1_796_737_204), (false, 1_796_737_205)]);
}

#[tokio::test]
async fn the_subscription_to_the_gateway_has_no_end_and_keeps_what_it_streamed() {
    let fixture = Fixture::new();
    fixture.ps("abc123\n");
    fixture.events(concat!(
        r#"{"Action":"die","timeNano":1796737205000000000}"#,
        "\n",
        r#"{"Action":"start","timeNano":1796737210000000000}"#,
        "\n",
    ));
    let watch = within(fixture.stack().watch_gateway())
        .await
        .expect("started")
        .expect("a gateway");
    // The fake ends its stream at once; the events stay. It is given the time to print before `stop` kills it.
    within(async {
        while !fixture.calls().contains("events --filter") {
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        tokio::time::sleep(Duration::from_millis(500)).await;
    })
    .await;
    let events = within(watch.stop()).await;
    assert_eq!(events.len(), 2);
    let calls = fixture.calls();
    assert!(
        calls.contains(
            "events --filter container=abc123 --filter event=die --filter event=start --format {{json .}}"
        ),
        "{calls}"
    );
    assert!(!calls.contains("--until"), "{calls}");
    fixture.ps("");
    assert!(
        within(fixture.stack().watch_gateway())
            .await
            .expect("ok")
            .is_none()
    );
}

#[tokio::test]
async fn a_subscription_that_cannot_start_is_an_error_and_one_that_hangs_is_killed_on_stop() {
    let fixture = Fixture::new();
    fixture.ps("abc123");
    let missing = Stack::new(
        &fixture.dir.join("absent"),
        "notification-org-e2e",
        &fixture.dir,
        Vec::new(),
    );
    let error = within(missing.watch_gateway())
        .await
        .expect_err("no docker");
    assert_eq!(error.component, "harness");
    // A command that ends at once with a failure is no subscription either.
    fixture.fail("events");
    let error = within(fixture.stack().watch_gateway())
        .await
        .expect_err("refused");
    assert_eq!(error.status, Some(7));
    assert!(error.detail.contains("boom"), "{}", error.detail);
    fs::remove_file(fixture.dir.join("fail")).expect("no failure");
    // A command that never ends is killed by `stop`, and the events that it printed stay.
    fs::write(fixture.dir.join("hang"), "events").expect("hang");
    let watch = within(fixture.stack().watch_gateway())
        .await
        .expect("started")
        .expect("a gateway");
    assert_eq!(within(watch.stop()).await, Vec::<GatewayEvent>::new());
}
